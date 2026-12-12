"""SQLite for what xcrawl owns: who is tracked, the posts it has seen, cached profiles.

One long-lived connection in WAL mode; every write is a single short statement so the poller is
never stuck behind an API read. That connection runs one statement at a time, the tracker's save_post
included: a read that scans every post (authors, media_stats, media_missing) runs on a connection of
its own (reader()), which WAL lets read beside it.
"""
import asyncio
import contextlib
import json
import time

import aiosqlite

from . import config

SCHEMA = """
CREATE TABLE IF NOT EXISTS tracked (
  handle      TEXT PRIMARY KEY,           -- lowercased
  user_id     TEXT,
  name        TEXT,
  avatar      TEXT,
  added_at    INTEGER NOT NULL,
  tags        TEXT NOT NULL DEFAULT '[]'
);
-- every pool account owns one private list holding every tracked account; private lists send no
-- "added you to a list" notification, and only their owner can read them
CREATE TABLE IF NOT EXISTS lists (
  list_id     TEXT PRIMARY KEY,
  owner       TEXT NOT NULL UNIQUE,       -- pool account username
  created_at  INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS list_members (
  list_id     TEXT NOT NULL,
  user_id     TEXT NOT NULL,
  added_at    INTEGER NOT NULL,
  PRIMARY KEY (list_id, user_id)
);
CREATE TABLE IF NOT EXISTS posts (
  id          TEXT PRIMARY KEY,
  author      TEXT NOT NULL,              -- lowercased handle
  created_ms  INTEGER NOT NULL,           -- from the snowflake, so exact to the millisecond
  seen_ms     INTEGER NOT NULL,           -- when xcrawl first saw it: seen_ms - created_ms is the lag
  kind        TEXT NOT NULL,
  has_ca      INTEGER NOT NULL,
  has_ticker  INTEGER NOT NULL,
  body        TEXT NOT NULL               -- the full normalised post as JSON
);
CREATE INDEX IF NOT EXISTS posts_author ON posts(author, created_ms DESC);
CREATE INDEX IF NOT EXISTS posts_ca ON posts(has_ca, created_ms DESC);
-- the history pull (history.py) makes the table ten times what it was, and these two read on the tracker's own
-- connection: lag_stats and the media saver's start-up look (seen in the last hour / 48 h), and /feed with no author
-- and no only_ca (newest first). Without them each scans every post: measured 2026-12-08 on a copy grown to 100,000
-- posts, 342 ms a /health and 881 ms a /feed, a save_post sent meanwhile waiting as long
CREATE INDEX IF NOT EXISTS posts_seen ON posts(seen_ms);
CREATE INDEX IF NOT EXISTS posts_created ON posts(created_ms DESC);
-- every time a feed shows a tracked post: which feed was first, and each feed's lag
CREATE TABLE IF NOT EXISTS sightings (
  post_id     TEXT NOT NULL,
  feed        TEXT NOT NULL,              -- bell | following | list | timeline | refetch | history (no live feed: no lag)
  seen_ms     INTEGER NOT NULL,
  lag_ms      INTEGER NOT NULL,
  PRIMARY KEY (post_id, feed)
);
CREATE INDEX IF NOT EXISTS sightings_seen ON sightings(seen_ms);
-- follows and unfollows each burner made: the per-day caps are counted from here
CREATE TABLE IF NOT EXISTS follow_log (
  account     TEXT NOT NULL,
  user_id     TEXT NOT NULL,
  action      TEXT NOT NULL,              -- follow | unfollow | error
  at          INTEGER NOT NULL,
  detail      TEXT
);
CREATE INDEX IF NOT EXISTS follow_log_acct ON follow_log(account, at);
CREATE TABLE IF NOT EXISTS profiles (
  handle      TEXT PRIMARY KEY,
  user_id     TEXT,
  fetched_at  INTEGER NOT NULL,
  status      TEXT NOT NULL,              -- live | protected | suspended | unavailable | not_found
  body        TEXT
);
-- what each pool account is for; no row = tracker (every account imported before roles existed)
CREATE TABLE IF NOT EXISTS roles (
  username    TEXT PRIMARY KEY,
  role        TEXT NOT NULL               -- tracker | lookup | follows
);
-- the following tracker (follows.py): the ids a watched account was seen following (its newest page at first sight,
-- then every new one), and each new follow as it was alerted
CREATE TABLE IF NOT EXISTS following (
  user_id     TEXT NOT NULL,              -- the watched account
  followed_id TEXT NOT NULL,
  seen_ms     INTEGER NOT NULL,
  PRIMARY KEY (user_id, followed_id)
);
CREATE TABLE IF NOT EXISTS follow_events (
  id          INTEGER PRIMARY KEY AUTOINCREMENT,
  user_id     TEXT NOT NULL,
  handle      TEXT NOT NULL,
  followed_id TEXT NOT NULL,
  at_ms       INTEGER NOT NULL,
  body        TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS follow_events_at ON follow_events(at_ms);
-- each account's lookup pace (lookup.py): the current hour's budget and use, and when it may read next
CREATE TABLE IF NOT EXISTS lookup_pace (
  username    TEXT PRIMARY KEY,
  hour        INTEGER NOT NULL,           -- unix hour (epoch seconds // 3600)
  budget      INTEGER NOT NULL,
  used        INTEGER NOT NULL,
  next_at     REAL NOT NULL,              -- epoch seconds
  total       INTEGER NOT NULL DEFAULT 0
);
-- API keys (keys.py): one row per client; the key itself is never stored, only its SHA-256
CREATE TABLE IF NOT EXISTS api_keys (
  id          TEXT PRIMARY KEY,           -- the key's middle part: xk_<id>_...
  name        TEXT NOT NULL UNIQUE,
  kind        TEXT NOT NULL,              -- admin | service | agent
  key_hash    TEXT NOT NULL UNIQUE,
  quota_day   INTEGER,                    -- reads a day; NULL = no cap
  note        TEXT,
  created_at  INTEGER NOT NULL,
  revoked_at  INTEGER,
  last_used_at INTEGER
);
-- reads (requests to X) each client made, per UTC hour; 'owner' is the XCRAWL_TOKEN
CREATE TABLE IF NOT EXISTS api_usage (
  key_id      TEXT NOT NULL,
  hour        INTEGER NOT NULL,           -- unix hour (epoch seconds // 3600)
  reads       INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (key_id, hour)
);
-- a tracker burner X locked, suspended or logged out (poller.retire): what the follow brake counts
CREATE TABLE IF NOT EXISTS burner_losses (
  account     TEXT NOT NULL,
  at          INTEGER NOT NULL,
  why         TEXT
);
CREATE TABLE IF NOT EXISTS kv (
  k           TEXT PRIMARY KEY,
  v           TEXT
);
-- pictures and videos saved on our side (media.py): one row per file of a post, from its own media and its quoted or
-- retweeted post's. The file is <XCRAWL_MEDIA>/<last two digits of post_id>/<post_id>/<name>
CREATE TABLE IF NOT EXISTS media (
  post_id     TEXT NOT NULL,
  name        TEXT NOT NULL,              -- 0.jpg, 1.mp4, 1.thumb.jpg; q0.jpg in the quoted post, r0.jpg in the retweeted
  kind        TEXT NOT NULL,              -- photo | video | gif | thumb
  src         TEXT NOT NULL,              -- X's link to it, as stored in the post
  bytes       INTEGER,
  status      TEXT NOT NULL,              -- saved | gone (403/404/410: final) | error (tried `tries` times)
  tries       INTEGER NOT NULL DEFAULT 0,
  at_ms       INTEGER NOT NULL,           -- the last try
  PRIMARY KEY (post_id, name)
);
-- post authors' avatars saved on our side (media.py): one row per account and avatar link, whichever post showed it
-- first. The file is <XCRAWL_MEDIA>/avatars/<last two digits of author_id>/<author_id>/<name>
CREATE TABLE IF NOT EXISTS avatars (
  author_id   TEXT NOT NULL,
  src         TEXT NOT NULL,              -- X's link, as stored in the posts' author.avatar
  name        TEXT NOT NULL,              -- 16 hex digits of the link's sha256 and its extension: 3f2a9c0d1e4b5a67.jpg
  bytes       INTEGER,
  status      TEXT NOT NULL,              -- saved | gone (403/404/410: final) | error (tried `tries` times)
  tries       INTEGER NOT NULL DEFAULT 0,
  at_ms       INTEGER NOT NULL,           -- the last try
  PRIMARY KEY (author_id, src)
);
-- a tracked account's older posts, pulled backwards from its own timeline (history.py): one row per account, kept as a
-- record after the account is untracked
CREATE TABLE IF NOT EXISTS history (
  user_id     TEXT PRIMARY KEY,
  handle      TEXT NOT NULL,
  status      TEXT NOT NULL,              -- queued | running | done | gone | off
  prio        INTEGER NOT NULL DEFAULT 1, -- 0: added or asked for (first in line), 1: queued at start-up (oldest added first)
  cursor      TEXT,                       -- X's cursor of the next page; NULL: from the newest post
  pages       INTEGER NOT NULL DEFAULT 0, -- pages this pull read
  posts_new   INTEGER NOT NULL DEFAULT 0, -- posts this pull stored that were not stored before
  oldest_ms   INTEGER,                    -- the oldest post this pull reached, the pinned one aside
  queued_ms   INTEGER NOT NULL,
  at_ms       INTEGER NOT NULL,           -- the last change
  why         TEXT                        -- why it stopped: end | pages | age | error | no timeline | untracked
);
"""

db: aiosqlite.Connection | None = None
# held across the read and the write of a post body changed in place (update_post, patch_post): the media saver adds
# local links to a body while the tracker may be swapping a cut post's text, and neither may undo the other's change
body_lock = asyncio.Lock()

# columns added after a table shipped (CREATE TABLE IF NOT EXISTS never adds a column): (table, column, definition)
MIGRATIONS = [
    ("tracked", "posts", "INTEGER NOT NULL DEFAULT 1"),          # the live tracker watches its posts
    ("tracked", "follows", "INTEGER NOT NULL DEFAULT 0"),        # the following tracker watches who it follows
    ("tracked", "following_count", "INTEGER"),                   # its following counter at the last read
    ("tracked", "follows_read_ms", "INTEGER"),                   # when the counter was last read
    ("tracked", "follows_swept_ms", "INTEGER"),                  # when its Following page was last read
    ("posts", "author_id", "TEXT"),                              # the account's id: a handle can change owner, an id never
]


db_path: str | None = None


@contextlib.asynccontextmanager
async def reader():
    """A connection of its own for one long read, closed after it. `db` runs one statement at a time, and a read that
    scans every post's body would hold the tracker's next save_post (and the alert after it) for its whole length:
    measured 2026-12-08 on a copy shaped like production grown by the history pull to 100,000 posts, media_stats 3.5 s,
    authors 1.1 s, media_missing 1.1 s, each a stall of as long for a save_post sent meanwhile. WAL lets this one read
    beside the writer (it sees what was committed when it began); query_only: it never writes."""
    if not db_path or db_path == ":memory:" or db_path.startswith("file:"):
        yield db
        return
    async with aiosqlite.connect(db_path) as r:
        r.row_factory = aiosqlite.Row
        await r.execute("PRAGMA query_only = 1")
        yield r


async def open_db(path: str = config.STORE_DB):
    global db, body_lock, db_path
    db_path = path
    db = await aiosqlite.connect(path)
    db.row_factory = aiosqlite.Row
    body_lock = asyncio.Lock()
    await db.execute("PRAGMA journal_mode=WAL")
    await db.execute("PRAGMA synchronous=NORMAL")
    await db.executescript(SCHEMA)
    for table, col, ddl in MIGRATIONS:
        have = {r["name"] for r in await (await db.execute(f"PRAGMA table_info({table})")).fetchall()}
        if col not in have:
            await db.execute(f"ALTER TABLE {table} ADD COLUMN {col} {ddl}")
    # posts.author_id (2026-12-08): until then the account id was only inside the body, and posts were kept by handle.
    # a tracked handle was recorded from one account (8 posts, one with a CA) and registered again on 2026-12-08 by
    # another account: by handle, the two read as one. The id is in the body of
    # all 7,962 rows stored by then. Every open fills what is missing (a no-op scan once done), then the index, which
    # cannot sit in SCHEMA: on an old database the column does not exist yet when SCHEMA runs
    await db.execute("UPDATE posts SET author_id = json_extract(body, '$.author.id') WHERE author_id IS NULL")
    await db.execute("CREATE INDEX IF NOT EXISTS posts_author_id ON posts(author_id, created_ms DESC)")
    await db.commit()
    return db


def now_ms() -> int:
    return int(time.time() * 1000)


# ---------------------------------------------------------------- tracked
async def track(handle: str, user_id: str | None, name: str | None, avatar: str | None, tags: list[str] = (),
                posts: bool | None = None, follows: bool | None = None):
    """Add or refresh a tracked account. A flag left None keeps what the row has (a new row: posts on, follows off)."""
    await db.execute(
        """INSERT INTO tracked (handle, user_id, name, avatar, added_at, tags, posts, follows) VALUES (?,?,?,?,?,?,?,?)
           ON CONFLICT(handle) DO UPDATE SET user_id = COALESCE(excluded.user_id, user_id),
             name = COALESCE(excluded.name, name), avatar = COALESCE(excluded.avatar, avatar),
             posts = COALESCE(?, posts), follows = COALESCE(?, follows)""",
        (handle.lower(), user_id, name, avatar, now_ms(), json.dumps(list(tags)),
         1 if posts is None else int(posts), 0 if follows is None else int(follows),
         None if posts is None else int(posts), None if follows is None else int(follows)))
    await db.commit()


async def set_tracking(handle: str, posts: bool | None = None, follows: bool | None = None) -> dict | None:
    """Turn a tracked account's lanes on or off; None leaves one as it is. Returns the row, or None if not tracked."""
    cur = await db.execute("UPDATE tracked SET posts = COALESCE(?, posts), follows = COALESCE(?, follows) WHERE handle = ?",
                           (None if posts is None else int(posts), None if follows is None else int(follows), handle.lower()))
    await db.commit()
    if not cur.rowcount:
        return None
    row = await (await db.execute("SELECT * FROM tracked WHERE handle = ?", (handle.lower(),))).fetchone()
    return _tracked_row(row)


def _tracked_row(r) -> dict:
    return {**dict(r), "tags": json.loads(r["tags"]), "posts": bool(r["posts"]), "follows": bool(r["follows"])}


async def untrack(handle: str) -> dict | None:
    row = await (await db.execute("SELECT * FROM tracked WHERE handle = ?", (handle.lower(),))).fetchone()
    await db.execute("DELETE FROM tracked WHERE handle = ?", (handle.lower(),))
    if row and row["user_id"]:
        await db.execute("DELETE FROM following WHERE user_id = ?", (row["user_id"],))
    await db.commit()
    return dict(row) if row else None


async def tracked() -> list[dict]:
    rows = await (await db.execute("SELECT * FROM tracked ORDER BY added_at DESC")).fetchall()
    return [_tracked_row(r) for r in rows]


async def tracked_row(handle: str) -> dict | None:
    r = await (await db.execute("SELECT * FROM tracked WHERE handle = ?", (handle.lower(),))).fetchone()
    return _tracked_row(r) if r else None


# ---------------------------------------------------------------- the following tracker (follows.py)
async def follows_watched() -> list[dict]:
    rows = await (await db.execute("SELECT * FROM tracked WHERE follows = 1 AND user_id IS NOT NULL ORDER BY added_at")).fetchall()
    return [_tracked_row(r) for r in rows]


async def following_known(user_id: str) -> set[str]:
    return {r["followed_id"] for r in await (await db.execute("SELECT followed_id FROM following WHERE user_id = ?", (user_id,))).fetchall()}


async def following_add(user_id: str, followed_ids: list[str], seen_ms: int):
    if followed_ids:
        await db.executemany("INSERT OR IGNORE INTO following (user_id, followed_id, seen_ms) VALUES (?,?,?)",
                             [(user_id, f, seen_ms) for f in followed_ids])
        await db.commit()


async def save_follows_state(user_id: str, count: int | None, read_ms: int, swept_ms: int | None = None):
    await db.execute("UPDATE tracked SET following_count = ?, follows_read_ms = ?, follows_swept_ms = COALESCE(?, follows_swept_ms) WHERE user_id = ?",
                     (count, read_ms, swept_ms, user_id))
    await db.commit()


async def add_follow_event(ev: dict):
    await db.execute("INSERT INTO follow_events (user_id, handle, followed_id, at_ms, body) VALUES (?,?,?,?,?)",
                     (ev["by"]["id"], ev["by"]["handle"], ev["user"]["id"], ev["at_ms"], json.dumps(ev)))
    await db.commit()


async def follow_events(author: str | None = None, before_ms: int | None = None, limit: int = 50) -> list[dict]:
    q, a = "SELECT body FROM follow_events WHERE 1=1", []
    if author:
        q += " AND handle = ?"; a.append(author.lower())
    if before_ms:
        q += " AND at_ms < ?"; a.append(before_ms)
    q += " ORDER BY at_ms DESC, id DESC LIMIT ?"; a.append(min(limit, 200))
    return [json.loads(r["body"]) for r in await (await db.execute(q, a)).fetchall()]


async def follow_events_since(since_ms: int) -> int:
    return (await (await db.execute("SELECT count(*) AS n FROM follow_events WHERE at_ms >= ?", (since_ms,))).fetchone())["n"]


async def lists() -> list[dict]:
    return [dict(r) for r in await (await db.execute(
        "SELECT l.*, (SELECT COUNT(*) FROM list_members m WHERE m.list_id = l.list_id) members FROM lists l")).fetchall()]


async def add_list(list_id: str, owner: str):
    await db.execute("INSERT INTO lists (list_id, owner, created_at) VALUES (?,?,?)", (list_id, owner, now_ms()))
    await db.commit()


async def drop_list(list_id: str):
    await db.execute("DELETE FROM list_members WHERE list_id = ?", (list_id,))
    await db.execute("DELETE FROM lists WHERE list_id = ?", (list_id,))
    await db.commit()


async def members(list_id: str) -> set[str]:
    return {r[0] for r in await (await db.execute("SELECT user_id FROM list_members WHERE list_id = ?", (list_id,))).fetchall()}


async def member_added(list_id: str, user_id: str):
    await db.execute("INSERT OR IGNORE INTO list_members (list_id, user_id, added_at) VALUES (?,?,?)", (list_id, user_id, now_ms()))
    await db.commit()


async def member_removed(list_id: str, user_id: str):
    await db.execute("DELETE FROM list_members WHERE list_id = ? AND user_id = ?", (list_id, user_id))
    await db.commit()


# ---------------------------------------------------------------- posts
async def save_post(p: dict) -> bool:
    """True when the post is new."""
    cur = await db.execute(
        "INSERT OR IGNORE INTO posts (id, author, author_id, created_ms, seen_ms, kind, has_ca, has_ticker, body) VALUES (?,?,?,?,?,?,?,?,?)",
        (p["id"], p["author"]["handle"].lower(), p["author"].get("id"), p["created_ms"], p["seen_ms"], p["kind"],
         int(p["detect"]["has_ca"]), int(p["detect"]["has_ticker"]), json.dumps(p)))
    await db.commit()
    return cur.rowcount == 1


async def get_post(post_id: str) -> dict | None:
    r = await (await db.execute("SELECT body FROM posts WHERE id = ?", (post_id,))).fetchone()
    return json.loads(r["body"]) if r else None


async def posts(author: str | None = None, only_ca: bool = False, before_ms: int | None = None, limit: int = 50,
                author_id: str | None = None) -> list[dict]:
    """Stored posts, newest first. `author` is a handle (whoever held it), `author_id` one account."""
    q, a = "SELECT body FROM posts WHERE 1=1", []
    if author:
        q += " AND author = ?"; a.append(author.lower())
    if author_id:
        q += " AND author_id = ?"; a.append(author_id)
    if only_ca:
        # with an author, `+` keeps SQLite on that author's index: on posts_ca it walks every post with a CA, newest
        # first, until it has `limit` of the author's (2026-12-08, 100,000 posts: 35-40 ms against 3 ms, and longer for
        # an author with few CA posts), on the connection the tracker's save_post waits for
        q += " AND +has_ca = 1" if author or author_id else " AND has_ca = 1"
    if before_ms:
        q += " AND created_ms < ?"; a.append(before_ms)
    q += " ORDER BY created_ms DESC LIMIT ?"; a.append(min(limit, 200))
    return [json.loads(r["body"]) for r in await (await db.execute(q, a)).fetchall()]


async def sighting(post_id: str, feed: str, seen_ms: int, created_ms: int):
    await db.execute("INSERT OR IGNORE INTO sightings (post_id, feed, seen_ms, lag_ms) VALUES (?,?,?,?)",
                     (post_id, feed, seen_ms, seen_ms - created_ms))


LOCAL_KEYS = ("local", "local_thumb")  # what media.py writes into a stored post's media dicts


def avatar_link(author_id: str, name: str) -> str:
    """A saved avatar's link on this API (server.media_avatar): what media.py writes as the author's avatar_local."""
    return f"/media/avatar/{author_id}/{name}"


def _media_lists(p: dict) -> list:
    return [p.get("media"), (p.get("quoted") or {}).get("media"), (p.get("retweeted") or {}).get("media")]


def keep_local(old: dict | None, new: dict) -> dict:
    """A copy of new with the local / local_thumb links media.py wrote into old's media, item by item (the same place,
    type and links), and old's author.avatar_local while the avatar link is the same: the media saver patches the
    stored row, and a caller holding the post from before would wipe them."""
    new = json.loads(json.dumps(new))
    for om, nm in zip(_media_lists(old or {}), _media_lists(new)):
        for o, n in zip(om or [], nm or []):
            if isinstance(o, dict) and isinstance(n, dict) and all(o.get(k) == n.get(k) for k in ("type", "url", "thumb")):
                n.update({k: o[k] for k in LOCAL_KEYS if k in o and k not in n})
    oa, na = (old or {}).get("author"), new.get("author")
    if isinstance(oa, dict) and isinstance(na, dict) and "avatar_local" in oa and "avatar_local" not in na and oa.get("avatar") == na.get("avatar"):
        na["avatar_local"] = oa["avatar_local"]
    return new


async def update_post(p: dict) -> dict:
    """Rewrite a stored post (a cut post's full text, poller.complete) and return what was written. p is the dict held
    in memory since the post was first seen; the row's local media links and avatar_local (media.py, added since) are
    kept."""
    async with body_lock:
        r = await (await db.execute("SELECT body FROM posts WHERE id = ?", (p["id"],))).fetchone()
        p = keep_local(json.loads(r["body"]) if r else None, p)
        await db.execute("UPDATE posts SET has_ca = ?, has_ticker = ?, body = ? WHERE id = ?",
                         (int(p["detect"]["has_ca"]), int(p["detect"]["has_ticker"]), json.dumps(p), p["id"]))
        await db.commit()
    return p


async def patch_post(post_id: str, fn) -> dict | None:
    """Change a stored post's body in place: fn gets the row's current body and returns True when it changed it.
    Returns the new body, or None when nothing changed (or there is no such post)."""
    async with body_lock:
        r = await (await db.execute("SELECT body FROM posts WHERE id = ?", (post_id,))).fetchone()
        if not r:
            return None
        p = json.loads(r["body"])
        if not fn(p):
            return None
        await db.execute("UPDATE posts SET body = ? WHERE id = ?", (json.dumps(p), post_id))
        await db.commit()
    return p


# the stored posts per account and handle: one grouping scan of the posts (7,962 rows, 181 authors on 2026-12-08), then
# the newest post of each group, one step down posts_author; json_extract runs on those bodies only. authors() merges
# the groups per account (a few hundred rows) in Python
AUTHORS_SQL = """
WITH g AS (
  SELECT author, author_id, COUNT(*) AS posts, SUM(has_ca) AS calls, MIN(created_ms) AS first_ms, MAX(created_ms) AS last_ms
  FROM posts GROUP BY author, author_id
), b AS (
  SELECT g.*, (SELECT p.body FROM posts p WHERE p.author = g.author AND p.author_id IS g.author_id
               ORDER BY p.created_ms DESC LIMIT 1) AS body
  FROM g
)
SELECT author, author_id, posts, calls, first_ms, last_ms, json_extract(body, '$.author.handle') AS handle,
       json_extract(body, '$.author.name') AS name, json_extract(body, '$.author.avatar') AS avatar
FROM b
"""
# a tracked account's handle as X writes it, from its cached profile (same id), for one with no stored post
TRACKED_SQL = """
SELECT t.handle, t.user_id, t.name, t.avatar,
       (SELECT json_extract(pr.body, '$.handle') FROM profiles pr WHERE pr.handle = t.handle AND pr.user_id IS t.user_id) AS display
FROM tracked t
"""


async def authors(q: str | None = None, limit: int = 100, offset: int = 0) -> list[dict]:
    """One row per account the tracker ever stored a post from, newest post first, then the tracked accounts with none:
    {id, handle, handles, name, avatar, avatar_local, posts, calls, first_ms, last_ms, tracked}.

    A handle can change owner (one account until it was given up, another since it registered the handle again), so
    the row is the account id, and such a handle is two rows. handle, name and avatar are from the
    account's newest stored post; handles every handle it posted under (as X writes it), newest first; avatar_local our
    saved copy of that avatar, else None; calls the posts with a contract address. A post stored with no account id (none
    of the 7,962 on 2026-12-08) makes a row per handle with id None. tracked: the id is tracked now (with no id: the
    handle). q: a substring of any of the handles or of the name, in any case."""
    groups: dict[str, list] = {}
    async with reader() as rdb:  # AUTHORS_SQL reads every post (author_id sits after the body): never on `db`
        for r in await (await rdb.execute(AUTHORS_SQL)).fetchall():
            groups.setdefault(r["author_id"] or "@" + r["author"], []).append(r)
        saved = {(r["author_id"], r["src"]): avatar_link(r["author_id"], r["name"])
                 for r in await (await rdb.execute("SELECT author_id, src, name FROM avatars WHERE status = 'saved'")).fetchall()}
        tracked = await (await rdb.execute(TRACKED_SQL)).fetchall()
    t_ids, t_handles = {t["user_id"] for t in tracked if t["user_id"]}, {t["handle"] for t in tracked}
    out = []
    for gs in groups.values():
        gs.sort(key=lambda r: (-r["last_ms"], r["author"]))
        top = gs[0]
        uid = top["author_id"]
        handles = [r["handle"] or r["author"] for r in gs]
        out.append({"id": uid, "handle": handles[0], "handles": handles, "name": top["name"], "avatar": top["avatar"],
                    "avatar_local": saved.get((uid, top["avatar"])), "posts": sum(r["posts"] for r in gs),
                    "calls": sum(r["calls"] for r in gs), "first_ms": min(r["first_ms"] for r in gs), "last_ms": top["last_ms"],
                    "tracked": uid in t_ids if uid else top["author"] in t_handles})
    for t in tracked:
        if (t["user_id"] or "@" + t["handle"]) not in groups:
            h = t["display"] or t["handle"]
            out.append({"id": t["user_id"], "handle": h, "handles": [h], "name": t["name"], "avatar": t["avatar"],
                        "avatar_local": saved.get((t["user_id"], t["avatar"])), "posts": 0, "calls": 0,
                        "first_ms": None, "last_ms": None, "tracked": True})
    if q:
        q = q.casefold()
        out = [r for r in out if any(q in h.casefold() for h in r["handles"]) or q in (r["name"] or "").casefold()]
    out.sort(key=lambda r: (r["last_ms"] is None, -(r["last_ms"] or 0), r["handle"].lower(), r["id"] or ""))
    return out[offset:offset + limit]


async def feed_stats(since_ms: int, live_ms: int = 300_000) -> dict:
    """Per feed: how many live posts it saw, how often it was first, and its p50/p90 lag. The history pull (history.py)
    is no feed: a year-old post read today is not lag, and it is never counted, nor as the first sighting."""
    rows = await (await db.execute(
        """SELECT s.feed, s.lag_ms,
                  s.seen_ms = (SELECT MIN(seen_ms) FROM sightings x WHERE x.post_id = s.post_id AND x.feed <> 'history') first
           FROM sightings s WHERE s.seen_ms > ? AND s.lag_ms < ? AND s.feed <> 'history' ORDER BY s.feed, s.lag_ms""",
        (since_ms, live_ms))).fetchall()
    out = {}
    for feed in {r[0] for r in rows}:
        lags = [r[1] for r in rows if r[0] == feed]
        pct = lambda q: lags[min(len(lags) - 1, int(q * len(lags)))]  # noqa: E731
        out[feed] = {"n": len(lags), "first": sum(r[2] for r in rows if r[0] == feed), "p50": pct(0.5), "p90": pct(0.9), "max": lags[-1]}
    return out


async def follows_today(account: str) -> int:
    r = await (await db.execute("SELECT COUNT(*) FROM follow_log WHERE account = ? AND action IN ('follow','unfollow') AND at > ?",
                                (account, now_ms() - 86_400_000))).fetchone()
    return r[0]


async def follow_times(since_ms: int, account: str | None = None) -> list[float]:
    """When (epoch s) the pool, or one burner, followed or unfollowed since then."""
    sql, args = "SELECT at FROM follow_log WHERE action IN ('follow','unfollow') AND at > ?", [since_ms]
    if account:
        sql, args = sql + " AND account = ?", [since_ms, account]
    return [r[0] / 1000 for r in await (await db.execute(sql + " ORDER BY at", args)).fetchall()]


async def log_loss(account: str, why: str | None = None):
    await db.execute("INSERT INTO burner_losses (account, at, why) VALUES (?,?,?)", (account, now_ms(), why))
    await db.commit()


async def losses(since_ms: int) -> list[dict]:
    rows = await (await db.execute("SELECT account, at, why FROM burner_losses WHERE at > ? ORDER BY at", (since_ms,))).fetchall()
    return [dict(r) for r in rows]


async def kv_get(k: str) -> str | None:
    r = await (await db.execute("SELECT v FROM kv WHERE k = ?", (k,))).fetchone()
    return r[0] if r else None


async def kv_set(k: str, v: str):
    await db.execute("INSERT INTO kv (k, v) VALUES (?,?) ON CONFLICT(k) DO UPDATE SET v = excluded.v", (k, v))
    await db.commit()


async def followed_by(account: str) -> set[str]:
    """Accounts this burner followed through xcrawl and has not unfollowed since."""
    rows = await (await db.execute(
        """SELECT user_id, action FROM follow_log WHERE account = ? AND action IN ('follow','unfollow') ORDER BY at""",
        (account,))).fetchall()
    state = {}
    for uid, action in rows:
        state[uid] = action == "follow"
    return {u for u, on in state.items() if on}


async def log_follow(account: str, user_id: str, action: str, detail: str | None = None):
    await db.execute("INSERT INTO follow_log (account, user_id, action, at, detail) VALUES (?,?,?,?,?)",
                     (account, user_id, action, now_ms(), detail))
    await db.commit()


async def lag_stats(since_ms: int, live_ms: int = 300_000) -> dict:
    """Lag of posts caught live. A backlog post (a new list's first page, a new member's history) is
    seen hours or days after it was made, and would swamp the number that matters. A post the history pull stored
    (via history, history.py) is left out whatever its age."""
    rows = [r[0] for r in await (await db.execute(
        """SELECT seen_ms - created_ms FROM posts WHERE seen_ms > ? AND seen_ms - created_ms < ?
           AND json_extract(body, '$.via') IS NOT 'history' ORDER BY 1""",
        (since_ms, live_ms))).fetchall()]
    if not rows:
        return {"n": 0}
    pct = lambda q: rows[min(len(rows) - 1, int(q * len(rows)))]  # noqa: E731
    return {"n": len(rows), "p50": pct(0.5), "p90": pct(0.9), "max": rows[-1]}


# ---------------------------------------------------------------- media (media.py)
# a post that carries media, its own or its quoted or retweeted post's (json_array_length is NULL where there is none)
HAS_MEDIA = ("(json_array_length(body, '$.media') > 0 OR json_array_length(body, '$.quoted.media') > 0 "
             "OR json_array_length(body, '$.retweeted.media') > 0)")
# a post whose author has an avatar of its own to save (media.avatar takes the same posts; GLOB is case-sensitive)
HAS_AVATAR = "(p.author_id <> '' AND json_extract(p.body, '$.author.avatar') GLOB 'https://pbs.twimg.com/*')"
# ... still to do for this post: never tried for this account and link, or saved and not yet written into the post
AVATAR_TODO = f"""({HAS_AVATAR} AND json_extract(p.body, '$.author.avatar_local') IS NULL AND NOT EXISTS (
  SELECT 1 FROM avatars a WHERE a.author_id = p.author_id AND a.src = json_extract(p.body, '$.author.avatar') AND a.status <> 'saved'))"""


def _todo(avatars: bool = True) -> str:
    """Posts (aliased p) with work for the media saver: media never tried, and with `avatars` an avatar still to do."""
    media = f"({HAS_MEDIA} AND NOT EXISTS (SELECT 1 FROM media m WHERE m.post_id = p.id))"
    return f"({media} OR {AVATAR_TODO})" if avatars else media


async def media_rows(post_id: str) -> dict[str, dict]:
    return {r["name"]: dict(r) for r in await (await db.execute("SELECT * FROM media WHERE post_id = ?", (post_id,))).fetchall()}


async def save_media(rows: list[dict]):
    """One pass over a post, in one commit: a post with media rows has been tried, and a backfill leaves it alone."""
    await db.executemany(
        """INSERT INTO media (post_id, name, kind, src, bytes, status, tries, at_ms) VALUES (:post_id,:name,:kind,:src,:bytes,:status,:tries,:at_ms)
           ON CONFLICT(post_id, name) DO UPDATE SET kind = excluded.kind, src = excluded.src, bytes = excluded.bytes,
             status = excluded.status, tries = excluded.tries, at_ms = excluded.at_ms""", rows)
    await db.commit()


async def media_missing(since_ms: int | None = None, avatars: bool = True, live_ms: int | None = None) -> list[str]:
    """Posts with work for the media saver, oldest first: media and no media row (never tried), or (with `avatars`)
    an author's avatar never tried for that account and link, or saved and not yet in the post (AVATAR_TODO);
    since_ms: only those seen since; live_ms: only those seen less than live_ms after they were made (what the live
    tracker alerts, poller.ALERT_MAX_AGE_MS), never one the history pull stored. Read on a connection of its own: with
    no since_ms this looks into every post's body."""
    where, args = [], []
    if since_ms:
        where.append("seen_ms > ?"); args.append(since_ms)
    if live_ms:
        where.append("seen_ms - created_ms < ? AND json_extract(body, '$.via') IS NOT 'history'"); args.append(live_ms)
    async with reader() as rdb:
        rows = await (await rdb.execute(
            f"""SELECT id FROM posts p WHERE {''.join(w + ' AND ' for w in where)}{_todo(avatars)} ORDER BY created_ms, id""",
            args)).fetchall()
    return [r["id"] for r in rows]


async def media_retry(tries: int) -> list[str]:
    """Posts with a file that failed and has tries left (fewer than `tries`), then for each avatar that failed with tries
    left the newest post that shows it (one is enough: once saved, set_avatar_local writes it into the others)."""
    rows = await (await db.execute("SELECT post_id FROM media WHERE status = 'error' AND tries < ? GROUP BY post_id ORDER BY MIN(at_ms)",
                                   (tries,))).fetchall()
    avs = await (await db.execute(
        """SELECT (SELECT p.id FROM posts p WHERE p.author_id = a.author_id AND json_extract(p.body, '$.author.avatar') = a.src
                   ORDER BY p.created_ms DESC LIMIT 1) AS post_id
           FROM avatars a WHERE a.status = 'error' AND a.tries < ? ORDER BY a.at_ms""", (tries,))).fetchall()
    return list(dict.fromkeys(r["post_id"] for r in [*rows, *avs] if r["post_id"]))


async def avatar_row(author_id: str, src: str) -> dict | None:
    r = await (await db.execute("SELECT * FROM avatars WHERE author_id = ? AND src = ?", (author_id, src))).fetchone()
    return dict(r) if r else None


async def save_avatar(row: dict):
    await db.execute(
        """INSERT INTO avatars (author_id, src, name, bytes, status, tries, at_ms) VALUES (:author_id,:src,:name,:bytes,:status,:tries,:at_ms)
           ON CONFLICT(author_id, src) DO UPDATE SET name = excluded.name, bytes = excluded.bytes, status = excluded.status,
             tries = excluded.tries, at_ms = excluded.at_ms""", row)
    await db.commit()


AVATAR_PATCH_ROWS = 100  # posts set_avatar_local rewrites per transaction


async def set_avatar_local(author_id: str, src: str, local: str, skip=()) -> int:
    """Write a just saved avatar's link into every stored post by this account that shows this avatar and lacks it,
    but the posts in `skip` (those the media saver has in hand: their own pass writes it). Returns how many.
    AVATAR_PATCH_ROWS posts at a time, each batch its own read, rewrite and commit under body_lock, with the event loop
    and the connection free between batches: an account with the history pull's 800 posts and more was one transaction
    (measured 2026-12-08: 843 posts held a save_post sent meanwhile 48 ms and the event loop 18 ms; 10,500 posts 1.6 s
    and 0.3 s), now a save_post waits for one batch at most."""
    ids = [r[0] for r in await (await db.execute("SELECT id FROM posts WHERE author_id = ?", (author_id,))).fetchall()]
    ids = [i for i in ids if i not in skip]
    n = 0
    for k in range(0, len(ids), AVATAR_PATCH_ROWS):
        part = ids[k:k + AVATAR_PATCH_ROWS]
        async with body_lock:
            # by id only (the account's ids, read above): an `author_id = ?` here would make SQLite walk posts_author_id,
            # every post of the account once per batch
            rows = await (await db.execute(
                f"""SELECT id, body FROM posts WHERE id IN ({','.join('?' * len(part))})
                    AND json_extract(body, '$.author.avatar') = ? AND json_extract(body, '$.author.avatar_local') IS NOT ?""",
                (*part, src, local))).fetchall()
            ups = []
            for r in rows:
                p = json.loads(r["body"])
                p["author"]["avatar_local"] = local
                ups.append((json.dumps(p), r["id"]))
            if ups:
                await db.executemany("UPDATE posts SET body = ? WHERE id = ?", ups)
                await db.commit()
        n += len(ups)
        await asyncio.sleep(0)
    return n


async def media_stats() -> dict:
    """Files and bytes by kind and status; posts that carry media, how many have every file saved, how many were never
    tried; avatars by status, one per account and link (untried: shown by a stored post, never tried); backfill_left:
    the posts a backfill would still queue (media_missing). Three of these look into every post's body: all on a
    connection of their own (reader)."""
    files: dict = {}
    async with reader() as rdb:
        for r in await (await rdb.execute("SELECT kind, status, COUNT(*) n, COALESCE(SUM(bytes), 0) b FROM media GROUP BY kind, status")).fetchall():
            files.setdefault(r["kind"], {})[r["status"]] = {"n": r["n"], "bytes": r["b"]}
        r = await (await rdb.execute(f"""SELECT COUNT(*) n, COALESCE(SUM(NOT EXISTS (SELECT 1 FROM media m WHERE m.post_id = p.id)), 0) untried
                                         FROM posts p WHERE {HAS_MEDIA}""")).fetchone()
        done = await (await rdb.execute("SELECT COUNT(*) FROM (SELECT post_id FROM media GROUP BY post_id HAVING SUM(status <> 'saved') = 0)")).fetchone()
        av = {"saved": 0, "gone": 0, "error": 0, "untried": 0, "bytes": 0}
        for x in await (await rdb.execute("SELECT status, COUNT(*) n, COALESCE(SUM(bytes), 0) b FROM avatars GROUP BY status")).fetchall():
            av[x["status"]], av["bytes"] = x["n"], av["bytes"] + x["b"]
        av["untried"] = (await (await rdb.execute(
            f"""SELECT COUNT(*) FROM (SELECT DISTINCT p.author_id AS uid, json_extract(p.body, '$.author.avatar') AS src
                                      FROM posts p WHERE {HAS_AVATAR}) x
                WHERE NOT EXISTS (SELECT 1 FROM avatars a WHERE a.author_id = x.uid AND a.src = x.src)""")).fetchone())[0]
        left = (await (await rdb.execute(f"SELECT COUNT(*) FROM posts p WHERE {_todo()}")).fetchone())[0]
    return {"files": files, "posts_with_media": r["n"], "posts_all_saved": done[0], "posts_untried": r["untried"],
            "avatars": av, "backfill_left": left}


# ---------------------------------------------------------------- the history pull (history.py)
HISTORY_COLS = ("handle", "status", "prio", "cursor", "pages", "posts_new", "oldest_ms", "why")
# the worker's order: h.prio, then this. Accounts added or asked for (prio 0) as they came, then the start-up backlog
# (prio 1), the account added first first
QUEUE_AT = """CASE h.prio WHEN 0 THEN h.queued_ms
                ELSE COALESCE((SELECT MIN(t.added_at) FROM tracked t WHERE t.user_id = h.user_id), h.queued_ms) END"""


async def history_queue(user_id: str, handle: str, prio: int = 0) -> dict:
    """Queue an account's pull from its newest post, as a new pull (its counters start again). Returns the row."""
    now = now_ms()
    await db.execute(
        """INSERT INTO history (user_id, handle, status, prio, cursor, pages, posts_new, oldest_ms, queued_ms, at_ms, why)
           VALUES (?, ?, 'queued', ?, NULL, 0, 0, NULL, ?, ?, NULL)
           ON CONFLICT(user_id) DO UPDATE SET handle = excluded.handle, status = 'queued', prio = excluded.prio, cursor = NULL,
             pages = 0, posts_new = 0, oldest_ms = NULL, queued_ms = excluded.queued_ms, at_ms = excluded.at_ms, why = NULL""",
        (user_id, handle.lower(), prio, now, now))
    await db.commit()
    return await history_row(user_id)


async def history_backlog() -> int:
    """At start: a pull a stop left running goes back in the queue (at its cursor), and every tracked account with its
    posts lane on and no history row is queued behind the accounts added. Returns how many were queued."""
    now = now_ms()
    await db.execute("UPDATE history SET status = 'queued' WHERE status = 'running'")
    cur = await db.execute(
        """INSERT OR IGNORE INTO history (user_id, handle, status, prio, pages, posts_new, queued_ms, at_ms)
           SELECT user_id, handle, 'queued', 1, 0, 0, ?, ? FROM tracked WHERE posts = 1 AND user_id IS NOT NULL ORDER BY added_at""",
        (now, now))
    await db.commit()
    return max(cur.rowcount, 0)


async def history_sweep() -> int:
    """A queued or running pull whose account is no longer tracked with its posts lane on stops: off, why untracked."""
    cur = await db.execute(
        """UPDATE history SET status = 'off', why = 'untracked', at_ms = ? WHERE status IN ('queued', 'running')
           AND user_id NOT IN (SELECT user_id FROM tracked WHERE posts = 1 AND user_id IS NOT NULL)""", (now_ms(),))
    await db.commit()
    return cur.rowcount


async def history_next() -> dict | None:
    """The pull the worker reads a page of next, or None."""
    r = await (await db.execute(
        f"""SELECT h.* FROM history h WHERE h.status IN ('queued', 'running')
            AND h.user_id IN (SELECT user_id FROM tracked WHERE posts = 1) ORDER BY h.prio, {QUEUE_AT}, h.user_id LIMIT 1""")).fetchone()
    return dict(r) if r else None


async def history_start(user_id: str):
    """The pull read now is running; another one left running (an add came first in line) goes back to the queue."""
    await db.execute("UPDATE history SET status = 'queued' WHERE status = 'running' AND user_id <> ?", (user_id,))
    await db.execute("UPDATE history SET status = 'running' WHERE user_id = ? AND status = 'queued'", (user_id,))
    await db.commit()


async def history_set(user_id: str, only_if_queued_ms: int | None = None, **cols) -> bool:
    """Change a pull's columns (HISTORY_COLS); at_ms becomes now. With only_if_queued_ms, only while the pull is still the
    one queued then (not queued again since). True when changed."""
    if set(cols) - set(HISTORY_COLS):
        raise ValueError(f"not a history column: {sorted(set(cols) - set(HISTORY_COLS))}")
    sets = "".join(f"{k} = ?, " for k in cols)
    q, a = f"UPDATE history SET {sets}at_ms = ? WHERE user_id = ?", [*cols.values(), now_ms(), user_id]
    if only_if_queued_ms is not None:
        q += " AND queued_ms = ?"; a.append(only_if_queued_ms)
    cur = await db.execute(q, a)
    await db.commit()
    return cur.rowcount == 1


async def history_row(user_id: str) -> dict | None:
    r = await (await db.execute("SELECT * FROM history WHERE user_id = ?", (user_id,))).fetchone()
    return dict(r) if r else None


def history_out(r: dict) -> dict:
    """A row as GET /history shows it."""
    return {"id": r["user_id"], "handle": r["handle"], "status": r["status"], "pages": r["pages"], "posts_new": r["posts_new"],
            "oldest_ms": r["oldest_ms"], "why": r["why"], "at_ms": r["at_ms"]}


async def history_rows() -> list[dict]:
    """Every pull, untracked accounts' too: the running one, then the queue in the worker's order, then the rest, the
    latest change first."""
    rows = await (await db.execute(
        f"""SELECT h.* FROM history h
            ORDER BY CASE h.status WHEN 'running' THEN 0 WHEN 'queued' THEN 1 ELSE 2 END,
                     CASE WHEN h.status IN ('running', 'queued') THEN h.prio ELSE 0 END,
                     CASE WHEN h.status IN ('running', 'queued') THEN {QUEUE_AT} ELSE -h.at_ms END,
                     h.user_id""")).fetchall()
    return [history_out(dict(r)) for r in rows]


async def history_counts() -> dict:
    """Pulls by status, the running one's handle, and the posts all pulls stored that were not stored before."""
    out = {s: 0 for s in ("queued", "running", "done", "gone", "off")}
    for r in await (await db.execute("SELECT status, COUNT(*) AS n FROM history GROUP BY status")).fetchall():
        out[r["status"]] = r["n"]
    r = await (await db.execute("SELECT handle FROM history WHERE status = 'running' LIMIT 1")).fetchone()
    out["running_handle"] = r["handle"] if r else None
    out["posts_new"] = (await (await db.execute("SELECT COALESCE(SUM(posts_new), 0) FROM history")).fetchone())[0]
    return out


# ---------------------------------------------------------------- profiles
async def cached_profile(handle: str, ttl_s: int) -> dict | None:
    r = await (await db.execute("SELECT * FROM profiles WHERE handle = ?", (handle.lower(),))).fetchone()
    if not r or now_ms() - r["fetched_at"] > ttl_s * 1000:
        return None
    return {"status": r["status"], "profile": json.loads(r["body"]) if r["body"] else None, "fetched_at": r["fetched_at"]}


async def save_profile(handle: str, status: str, prof: dict | None):
    await db.execute(
        "INSERT OR REPLACE INTO profiles (handle, user_id, fetched_at, status, body) VALUES (?,?,?,?,?)",
        (handle.lower(), prof["id"] if prof else None, now_ms(), status, json.dumps(prof) if prof else None))
    await db.commit()


# ---------------------------------------------------------------- roles and lookup pace
async def roles() -> dict[str, str]:
    return {r["username"]: r["role"] for r in await (await db.execute("SELECT username, role FROM roles")).fetchall()}


async def set_role(username: str, role: str):
    await db.execute("INSERT OR REPLACE INTO roles (username, role) VALUES (?, ?)", (username, role))
    await db.commit()


async def lookup_pace(usernames: list[str]) -> dict[str, dict]:
    if not usernames:
        return {}
    q = f"SELECT * FROM lookup_pace WHERE username IN ({','.join('?' * len(usernames))})"
    return {r["username"]: dict(r) for r in await (await db.execute(q, usernames)).fetchall()}


async def save_lookup_pace(username: str, hour: int, budget: int, used: int, next_at: float):
    await db.execute(
        "INSERT INTO lookup_pace (username, hour, budget, used, next_at, total) VALUES (?,?,?,?,?,1) "
        "ON CONFLICT (username) DO UPDATE SET hour = excluded.hour, budget = excluded.budget, used = excluded.used, "
        "next_at = excluded.next_at, total = lookup_pace.total + 1",
        (username, hour, budget, used, next_at))
    await db.commit()


# ---------------------------------------------------------------- API keys and their reads
async def api_key(kid: str, key_hash: str) -> dict | None:
    r = await (await db.execute("SELECT * FROM api_keys WHERE id = ? AND key_hash = ?", (kid, key_hash))).fetchone()
    return dict(r) if r else None


async def add_api_key(kid: str, name: str, kind: str, key_hash: str, quota_day: int | None, note: str | None):
    await db.execute("INSERT INTO api_keys (id, name, kind, key_hash, quota_day, note, created_at) VALUES (?,?,?,?,?,?,?)",
                     (kid, name, kind, key_hash, quota_day, note, now_ms()))
    await db.commit()


async def revoke_api_key(name: str) -> bool:
    cur = await db.execute("UPDATE api_keys SET revoked_at = ? WHERE name = ? AND revoked_at IS NULL", (now_ms(), name))
    await db.commit()
    return cur.rowcount == 1


async def set_api_key_quota(name: str, quota_day: int | None) -> bool:
    cur = await db.execute("UPDATE api_keys SET quota_day = ? WHERE name = ?", (quota_day, name))
    await db.commit()
    return cur.rowcount == 1


async def touch_api_key(kid: str):
    await db.execute("UPDATE api_keys SET last_used_at = ? WHERE id = ?", (now_ms(), kid))
    await db.commit()


def _today_hour() -> int:
    """The unix hour at 00:00 UTC today."""
    return int(time.time() // 86400) * 24


async def charge_api_usage(kid: str, hour: int):
    await db.execute("INSERT INTO api_usage (key_id, hour, reads) VALUES (?,?,1) ON CONFLICT(key_id, hour) DO UPDATE SET reads = reads + 1", (kid, hour))
    await db.commit()


async def api_usage_hour(kid: str, hour: int) -> int:
    r = await (await db.execute("SELECT COALESCE(SUM(reads), 0) FROM api_usage WHERE key_id = ? AND hour = ?", (kid, hour))).fetchone()
    return r[0]


async def api_usage_today(kid: str) -> int:
    r = await (await db.execute("SELECT COALESCE(SUM(reads), 0) FROM api_usage WHERE key_id = ? AND hour >= ?", (kid, _today_hour()))).fetchone()
    return r[0]


async def api_usage_kind_hour(kind: str, hour: int) -> int:
    r = await (await db.execute("SELECT COALESCE(SUM(u.reads), 0) FROM api_usage u JOIN api_keys k ON k.id = u.key_id WHERE k.kind = ? AND u.hour = ?",
                                (kind, hour))).fetchone()
    return r[0]


async def api_keys() -> list[dict]:
    """Every key without its hash, with today's reads."""
    rows = await (await db.execute(
        """SELECT id, name, kind, quota_day, note, created_at, revoked_at, last_used_at,
             (SELECT COALESCE(SUM(reads), 0) FROM api_usage u WHERE u.key_id = k.id AND u.hour >= ?) AS used_today
           FROM api_keys k ORDER BY created_at""", (_today_hour(),))).fetchall()
    return [dict(r) for r in rows]


async def api_usage_report(days: int = 7) -> list[dict]:
    """Reads per client per UTC day over the last `days` days, the owner included."""
    since = _today_hour() - 24 * (days - 1)
    rows = await (await db.execute(
        """SELECT COALESCE(k.name, u.key_id) AS name, date(u.hour * 3600, 'unixepoch') AS day, SUM(u.reads) AS reads
           FROM api_usage u LEFT JOIN api_keys k ON k.id = u.key_id WHERE u.hour >= ? GROUP BY 1, 2 ORDER BY 2, 1""", (since,))).fetchall()
    return [dict(r) for r in rows]
