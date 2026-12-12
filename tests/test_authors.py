import json
import sqlite3

import httpx
import pytest

from xcrawl import config, server, store

OLD = "1900000000000000001"   # who held @Acme_finance until it was given up
NEW = "1900000000000000002"   # who registered it again later


def post(pid, handle, uid, created_ms, name="Name", ca=False, media=()):
    return {"id": pid, "url": f"https://x.com/{handle}/status/{pid}", "kind": "post", "created_ms": created_ms,
            "seen_ms": created_ms + 2000, "author": {"id": uid, "handle": handle, "name": name, "avatar": None},
            "text": "gm", "links": [], "media": list(media), "quoted": None, "retweeted": None,
            "detect": {"cas": [{"address": "x"}] if ca else [], "tickers": [], "has_ca": ca, "has_ticker": False}}


@pytest.fixture
async def db(tmp_path):
    await store.open_db(str(tmp_path / "x.db"))
    yield store.db
    await store.db.close()


async def test_an_old_database_gains_author_id_filled_from_the_body_and_its_index(tmp_path):
    path = str(tmp_path / "old.db")
    # the posts table as it shipped, before author_id
    c = sqlite3.connect(path)
    c.executescript("""CREATE TABLE posts (id TEXT PRIMARY KEY, author TEXT NOT NULL, created_ms INTEGER NOT NULL,
                         seen_ms INTEGER NOT NULL, kind TEXT NOT NULL, has_ca INTEGER NOT NULL, has_ticker INTEGER NOT NULL,
                         body TEXT NOT NULL);
                       CREATE INDEX posts_author ON posts(author, created_ms DESC);""")
    for p in (post("1", "Acme_finance", OLD, 1000, ca=True), post("2", "Acme_finance", OLD, 2000), post("3", "other", "77", 3000)):
        c.execute("INSERT INTO posts VALUES (?,?,?,?,?,?,?,?)", (p["id"], p["author"]["handle"].lower(), p["created_ms"], p["seen_ms"],
                                                                 p["kind"], int(p["detect"]["has_ca"]), 0, json.dumps(p)))
    c.commit()
    c.close()

    async def look():
        cols = {r["name"] for r in await (await store.db.execute("PRAGMA table_info(posts)")).fetchall()}
        idx = {r["name"] for r in await (await store.db.execute("PRAGMA index_list(posts)")).fetchall()}
        ids = {r["id"]: r["author_id"] for r in await (await store.db.execute("SELECT id, author_id FROM posts")).fetchall()}
        return "author_id" in cols and "posts_author_id" in idx, ids

    await store.open_db(path)
    assert await look() == (True, {"1": OLD, "2": OLD, "3": "77"})
    assert [p["id"] for p in await store.posts(author_id=OLD)] == ["2", "1"]
    assert await store.save_post(post("4", "Acme_finance", NEW, 4000))     # a new post writes its id itself
    await store.db.close()
    await store.open_db(path)                                                  # and the next open has nothing to add
    assert await look() == (True, {"1": OLD, "2": OLD, "3": "77", "4": NEW})
    await store.db.close()


# the posts table and its statements as fd674bd (the code before media, authors and history) ran them: a rollback
# deploys it onto a database the new code migrated
OLD_POSTS_COLUMNS = {"id", "author", "created_ms", "seen_ms", "kind", "has_ca", "has_ticker", "body"}
OLD_STATEMENTS = [
    ("INSERT OR IGNORE INTO posts (id, author, created_ms, seen_ms, kind, has_ca, has_ticker, body) VALUES (?,?,?,?,?,?,?,?)",
     ("9", "old_code", 9000, 9500, "post", 1, 0, json.dumps(post("9", "old_code", "99", 9000, ca=True)))),
    ("UPDATE posts SET has_ca = ?, has_ticker = ?, body = ? WHERE id = ?", (1, 0, json.dumps(post("9", "old_code", "99", 9000, ca=True)), "9")),
    ("SELECT body FROM posts WHERE 1=1 AND author = ? AND has_ca = 1 AND created_ms < ? ORDER BY created_ms DESC LIMIT ?", ("old_code", 10**13, 50)),
    ("SELECT seen_ms - created_ms FROM posts WHERE seen_ms > ? AND seen_ms - created_ms < ? ORDER BY 1", (0, 300_000)),
    ("INSERT OR IGNORE INTO sightings (post_id, feed, seen_ms, lag_ms) VALUES (?,?,?,?)", ("9", "bell", 9500, 500)),
]


async def test_a_second_open_changes_nothing_and_the_old_codes_statements_run_on_a_migrated_database(tmp_path):
    path = str(tmp_path / "x.db")
    await store.open_db(path)
    await store.save_post(post("1", "caller", "77", 1000))
    await store.history_queue("77", "caller")
    schema = "SELECT type, name, tbl_name, sql FROM sqlite_master ORDER BY type, name"
    before = [tuple(r) for r in await (await store.db.execute(schema)).fetchall()]
    await store.db.close()
    await store.open_db(path)
    assert [tuple(r) for r in await (await store.db.execute(schema)).fetchall()] == before
    # every column the new code added to a table the old code writes is nullable or has a default
    for r in await (await store.db.execute("PRAGMA table_info(posts)")).fetchall():
        if r["name"] not in OLD_POSTS_COLUMNS:
            assert not r["notnull"] or r["dflt_value"] is not None, r["name"]
    await store.db.close()
    c = sqlite3.connect(path)
    try:
        for sql, args in OLD_STATEMENTS:
            c.execute(sql, args).fetchall()
        c.commit()
        assert c.execute("SELECT author_id FROM posts WHERE id = '9'").fetchone() == (None,)
    finally:
        c.close()
    await store.open_db(path)                                                  # back on the new code: the id is filled in
    assert (await (await store.db.execute("SELECT author_id FROM posts WHERE id = '9'")).fetchone())[0] == "99"
    await store.db.close()


async def test_the_reads_on_the_trackers_connection_walk_an_index_not_every_post(db, monkeypatch):
    """The history pull makes the posts table ten times what it was; /feed and /health read on the connection the
    tracker's save_post uses, so none of them may scan the table (measured at 100,000 posts: 881 ms a /feed, 342 ms a
    /health before posts_created and posts_seen)."""
    plans, orig = [], store.db.execute

    async def explain(sql, args=()):
        plans.append(" ".join(r[3] for r in await (await orig("EXPLAIN QUERY PLAN " + sql, args)).fetchall()))
        return await orig(sql, args)
    monkeypatch.setattr(store.db, "execute", explain)
    await store.posts()
    await store.posts(before_ms=5000)
    await store.posts(only_ca=True)
    await store.posts(author_id=OLD, only_ca=True)
    await store.posts(author="acme_finance", only_ca=True, before_ms=5000)
    await store.lag_stats(0)
    assert ["posts_created" in plans[0], "posts_created" in plans[1], "posts_ca" in plans[2], "posts_author_id" in plans[3],
            "posts_author " in plans[4] + " ", "posts_seen" in plans[5]] == [True] * 6, plans
    assert not any(p.startswith("SCAN posts") and "USING" not in p for p in plans), plans


async def test_one_row_per_account_id_a_reused_handle_is_two_rows_a_renamed_account_one(db):
    for i, ms in enumerate((1000, 2000, 3000)):
        await store.save_post(post(f"10{i}", "Acme_finance", OLD, ms, name="Acme", ca=i == 1))
    await store.save_post(post("200", "Acme_Finance", NEW, 5000, name="Acme Finance"))
    # one account, renamed twice: one row, its handles newest first, each once (in any case: a handle is one handle)
    await store.save_post(post("300", "someone", "7", 1500, name="Some One", ca=True))
    await store.save_post(post("301", "SomeOne_v2", "7", 3500, name="Some One v2", ca=True))
    await store.save_post(post("303", "SomeOne_New", "7", 3800, name="Some One New"))
    await store.save_post(post("302", "someone_new", "7", 4000, name="Some One New"))
    await store.track("acme_finance", NEW, "Acme Finance", None)
    await store.track("fresh", "9", "Fresh Account", "https://pbs.twimg.com/profile_images/9/f_normal.jpg")  # no post yet
    await store.save_profile("fresh", "live", {"id": "9", "handle": "Fresh"})

    rows = await store.authors()
    assert [(r["id"], r["handle"]) for r in rows] == [(NEW, "Acme_Finance"), ("7", "someone_new"), (OLD, "Acme_finance"), ("9", "Fresh")]
    new, some, old, fresh = rows
    assert old == {"id": OLD, "handle": "Acme_finance", "handles": ["Acme_finance"], "name": "Acme", "avatar": None,
                   "avatar_local": None, "posts": 3, "calls": 1, "first_ms": 1000, "last_ms": 3000, "tracked": False}
    assert new["tracked"] and new["posts"] == 1 and new["calls"] == 0 and new["name"] == "Acme Finance"
    assert some == {"id": "7", "handle": "someone_new", "handles": ["someone_new", "SomeOne_v2", "someone"], "name": "Some One New",
                    "avatar": None, "avatar_local": None, "posts": 4, "calls": 2, "first_ms": 1500, "last_ms": 4000, "tracked": False}
    assert fresh == {"id": "9", "handle": "Fresh", "handles": ["Fresh"], "name": "Fresh Account",
                     "avatar": "https://pbs.twimg.com/profile_images/9/f_normal.jpg", "avatar_local": None, "posts": 0, "calls": 0,
                     "first_ms": None, "last_ms": None, "tracked": True}
    assert set(rows[0]) == {"id", "handle", "handles", "name", "avatar", "avatar_local", "posts", "calls", "first_ms", "last_ms", "tracked"}

    # by handle as before: both owners' posts; by id: one account's
    assert [p["id"] for p in await store.posts(author="Acme_finance")] == ["200", "102", "101", "100"]
    assert [p["id"] for p in await store.posts(author_id=OLD)] == ["102", "101", "100"]
    assert [p["id"] for p in await store.posts(author_id=NEW)] == ["200"]
    assert [p["id"] for p in await store.posts(author_id=OLD, only_ca=True)] == ["101"]
    assert await store.posts(author_id=NEW, only_ca=True) == []
    assert [p["id"] for p in await store.posts(author_id=OLD, before_ms=3000, limit=1)] == ["101"]

    # tracked follows the id, whatever the handle: the old account tracked again under its handle, the new one no longer
    await store.untrack("acme_finance")
    await store.track("acme_finance", OLD, "Acme", None)
    flags = {r["id"]: r["tracked"] for r in await store.authors("acme")}
    assert flags == {OLD: True, NEW: False}
    await store.track("someone_new", "7", "Some One New", None)
    assert [r["tracked"] for r in await store.authors("someone")] == [True]
    assert [r["id"] for r in await store.authors(limit=2, offset=1)] == ["7", OLD]
    assert [r["id"] for r in await store.authors(limit=10, offset=3)] == ["9"]


async def test_a_post_with_no_account_id_is_a_row_per_handle_tracked_by_handle(db):
    await store.save_post(post("1", "Legacy", None, 1000, name="Old Row"))
    await store.save_post(post("2", "legacy", None, 2000, name="Old Row 2"))
    await store.save_post(post("3", "legacy", "5", 3000, name="With Id"))       # the same handle, an account with an id
    await store.track("legacy", None, "Old Row 2", None)
    rows = await store.authors()
    assert [(r["id"], r["handle"], r["posts"], r["tracked"]) for r in rows] == [("5", "legacy", 1, False), (None, "legacy", 2, True)]
    assert rows[1]["handles"] == ["legacy"] and rows[1]["first_ms"] == 1000   # one handle, as the newest post writes it


async def test_avatar_and_avatar_local_come_from_the_newest_post_and_the_saved_copy(db):
    a1, a2 = "https://pbs.twimg.com/profile_images/1/one_normal.jpg", "https://pbs.twimg.com/profile_images/2/two_normal.png"
    for pid, ms, av in (("1", 1000, a1), ("2", 2000, a2)):
        p = post(pid, "caller", "42", ms)
        p["author"]["avatar"] = av
        await store.save_post(p)
    row = lambda: next(r for r in rows if r["id"] == "42")  # noqa: E731
    rows = await store.authors()
    assert row()["avatar"] == a2 and row()["avatar_local"] is None
    await store.save_avatar({"author_id": "42", "src": a1, "name": "00000000000000aa.jpg", "bytes": 9, "status": "saved", "tries": 1, "at_ms": 1})
    rows = await store.authors()
    assert row()["avatar_local"] is None                                   # the old avatar's copy is not this one
    await store.save_avatar({"author_id": "42", "src": a2, "name": "00000000000000bb.png", "bytes": None, "status": "gone", "tries": 1, "at_ms": 1})
    rows = await store.authors()
    assert row()["avatar_local"] is None
    await store.save_avatar({"author_id": "42", "src": a2, "name": "00000000000000bb.png", "bytes": 9, "status": "saved", "tries": 2, "at_ms": 2})
    rows = await store.authors()
    assert row()["avatar_local"] == "/media/avatar/42/00000000000000bb.png"


async def test_q_matches_any_handle_or_the_name_in_any_case_and_takes_wildcards_literally(db):
    await store.save_post(post("1", "a_b", "1", 1000, name="Alpha"))
    await store.save_post(post("2", "axb", "2", 2000, name="100% real"))
    await store.save_post(post("3", "plain", "3", 3000, name="Under_score guy"))
    await store.save_post(post("4", "zed", "4", 4000, name="Zed"))
    await store.save_post(post("5", "OldName", "5", 4500, name="Renamed"))
    await store.save_post(post("6", "newname", "5", 5000, name="Ünïcode Ärger"))
    await store.track("fresh", "9", "Fresh Account", None)                    # no post: q still finds its handle
    names = lambda rows: sorted(r["handle"] for r in rows)  # noqa: E731
    assert names(await store.authors("_")) == ["a_b", "plain"]          # not every one-character handle
    assert names(await store.authors("%")) == ["axb"]
    assert names(await store.authors("ALP")) == ["a_b"]
    assert names(await store.authors("Axb")) == ["axb"]
    assert names(await store.authors("a%b")) == [] and names(await store.authors("\\")) == []
    assert names(await store.authors("oldn")) == ["newname"]            # a handle the account no longer uses
    assert names(await store.authors("äRGER")) == ["newname"]           # any case, not only ASCII
    assert names(await store.authors("FRESH")) == ["fresh"]
    assert names(await store.authors("")) == ["a_b", "axb", "fresh", "newname", "plain", "zed"]


async def test_the_routes_check_author_id_and_the_page_size(db, monkeypatch):
    monkeypatch.setattr(config, "TOKEN", "owner-token")
    await store.save_post(post("1", "Acme_finance", OLD, 1000))
    await store.save_post(post("2", "Acme_finance", NEW, 2000))
    h = {"X-API-Key": "owner-token"}
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=server.app), base_url="http://xcrawl") as c:
        assert [p["id"] for p in (await c.get("/feed", params={"author_id": OLD}, headers=h)).json()] == ["1"]
        assert len((await c.get("/feed", params={"author": "acme_finance"}, headers=h)).json()) == 2
        for bad in ("abc", "1" * 21, "12 34", "-1"):
            assert (await c.get("/feed", params={"author_id": bad}, headers=h)).status_code == 422
        assert (await c.get("/authors", params={"limit": 501}, headers=h)).status_code == 422
        rows = (await c.get("/authors", params={"q": "acme"}, headers=h)).json()
        assert [(r["id"], r["handle"], r["handles"], r["posts"]) for r in rows] == [(NEW, "Acme_finance", ["Acme_finance"], 1),
                                                                                  (OLD, "Acme_finance", ["Acme_finance"], 1)]
        assert (await c.get("/authors", params={"q": "x" * 101}, headers=h)).status_code == 422
        assert (await c.get("/authors", params={"offset": -1}, headers=h)).status_code == 422
        assert (await c.get("/authors")).status_code == 401
