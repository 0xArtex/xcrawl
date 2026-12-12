"""Pictures and videos of stored posts, saved on our side.

Until 2026-12-08 a stored post kept only X's links to its media, and a post deleted on X takes its media along (the
CDN answers 404). That day 3,235 of the 7,962 stored posts carried media: 2,357 photos, 1,203 videos and 97 gifs of
their own, and 2,831 more inside the posts they quoted or retweeted. A video was stored as its thumb only, so those
1,203 can never be saved whole: their pictures are. engine._media and legacy._media now keep a video's or gif's file
(`video`, the best mp4) next to `thumb`; `url` stays a picture's link only, because pages draw it as one.

What: a post's own media and, one level down, its quoted and retweeted post's (items()). A photo at its original size,
a video's or gif's mp4 and its thumb. Where: <XCRAWL_MEDIA>/<last two digits of the post id>/<post id>/<name>, served
by GET /media/{post_id}/{name}; once a post's files are done its stored body says where, `"local": "/media/<id>/<name>"`
on each saved item (`local_thumb` for a video's or gif's thumb), and for a post just seen /stream says
{"type": "media", "post": ...}. Downloads wait while the disk has less than MEDIA_MIN_FREE_GB free.

The post author's avatar too (avatar()), since a suspended account's picture goes the way of a deleted post's media:
<XCRAWL_MEDIA>/avatars/<last two digits of the account id>/<account id>/<16 hex digits of the link's sha256>.<ext>,
served by GET /media/avatar/{author_id}/{name}; once saved the stored post's author says where, `"avatar_local":
"/media/avatar/<id>/<name>"`, next to X's `avatar` link. One file and one row (store table avatars) per account and
link: the first post that shows a link downloads it, every later one reuses the file with no request, and a changed
avatar is a new link, so a new file beside the old one, which older posts keep pointing at. When a link is saved,
every stored post that shows it gets its avatar_local at once (store.set_avatar_local). Only pbs.twimg.com, at
400x400: an account with no picture of its own shows X's default from abs.twimg.com, which is nothing to save.

How: every link here comes from X's answers, which is outside data. fetch() asks only https://pbs.twimg.com/ and
https://video.twimg.com/ (checked right where the request is made), follows no redirect, sends no cookie and no
credential, ignores the proxy environment, takes only image/* and video/* and streams to <name>.part, renamed when the
file is whole and deleted past MEDIA_MAX_MB. It never uses an X account, a cookie or a pool proxy: the CDN is public
(41 of 41 stored links sampled on 2026-12-08 answered, photos 175 KB on average, the largest 1.9 MB).

The tracker never waits on any of this: poller.Tracker.ingest only queues the post id (enqueue is no coroutine), and
MEDIA_WORKERS tasks download, a post just seen before any backfill's, each at most RECV_MAX_BPS. A 403/404/410 is final
(`gone`); any other failure is an `error`, tried again after RETRY_S up to MEDIA_TRIES tries in all (an avatar's too,
whichever post of the account asks). The store's reads that look into every post (media_missing, media_stats) run on a
connection of their own (store.reader), and a saved avatar is written into the account's other posts a batch at a time
(store.set_avatar_local): neither holds the tracker's save_post.
"""
import asyncio
import contextlib
import hashlib
import logging
import os
import re
import shutil
from urllib.parse import urlsplit

from . import config, store

log = logging.getLogger("xcrawl.media")

HOSTS = ("pbs.twimg.com", "video.twimg.com")
EXTS = ("jpg", "jpeg", "png", "webp", "gif", "mp4")
MIME = {"jpg": "image/jpeg", "jpeg": "image/jpeg", "png": "image/png", "webp": "image/webp", "gif": "image/gif", "mp4": "video/mp4"}
# re.ASCII: \d would take any script's digits ("٣" too) and put them in a path
NAME_RE = re.compile(r"[qr]?\d{1,2}(\.thumb)?\.(jpg|jpeg|png|webp|gif|mp4)", re.ASCII)
POST_RE = re.compile(r"\d{1,20}", re.ASCII)
PHOTO_RE = re.compile(r"https://pbs\.twimg\.com/media/([A-Za-z0-9_-]+)\.(jpg|jpeg|png|webp)", re.ASCII)
# avatars: pbs.twimg.com only. X's link is the small `_normal` size; the same name with `_400x400` is the big one
AVATAR_HOSTS = ("pbs.twimg.com",)
AVATAR_EXTS = ("jpg", "jpeg", "png", "webp", "gif")
ACCOUNT_RE = re.compile(r"\d{1,20}", re.ASCII)
AVATAR_NAME_RE = re.compile(r"[0-9a-f]{16}\.(jpg|jpeg|png|webp|gif)", re.ASCII)
AVATAR_NORMAL_RE = re.compile(r"(https://pbs\.twimg\.com/profile_images/\d+/[^/?#]+)_normal(\.[A-Za-z0-9]+)?", re.ASCII)
AVATAR_MAX_BYTES = 5 << 20          # one avatar file: a 400x400 picture is tens of KB, this only stops a runaway answer
GONE = (403, 404, 410)
NEW, LOW = 0, 1                     # queue priorities: a post just seen, a backfill's or an old failure's
RETRY_S = (30, 120, 600, 1800)      # the wait after the 1st, 2nd, 3rd, ... failed try of a post's file
FETCH_DEADLINE_S = 900              # one file, whole: a CDN that drips must not hold a worker for good
WRITE_STEP = 1 << 20                # bytes written to disk at a time, off the event loop
# one download's speed cap. curl_cffi hands every received chunk (16 KB at most) to a Python callback on the event loop
# the live tracker runs on, and the history pull's backlog is mostly videos: three downloads at full line speed would
# keep that loop busy with chunks. 8 MB/s a file, 24 MB/s for MEDIA_WORKERS=3; the largest file (MEDIA_MAX_MB, 300)
# takes under 40 s, well inside FETCH_DEADLINE_S
RECV_MAX_BPS = 8 << 20
PAUSE_AFTER, PAUSE_S = 10, 60       # failed tries in a row (no answer, 5xx) after which each worker rests between posts:
#                                     with X's CDN or our network down, a backfill would spend every post's tries in minutes


class Gone(Exception):
    """403, 404 or 410: X has no such file (any more). Final."""

    def __init__(self, status: int):
        super().__init__(f"http {status}")
        self.status = status


class Refused(Exception):
    """Not ours to fetch, or not what was asked for: a link off the allowlist, a redirect, a body that is no picture or
    video, a file past MEDIA_MAX_MB. Final: the next try would get the same."""


class Failed(Exception):
    """Anything else (no answer, a timeout, 5xx, 429): tried again later."""


# ---------------------------------------------------------------- what a post has, and where it goes
def ext_of(url: str, default: str) -> str:
    last = urlsplit(url).path.rsplit("/", 1)[-1]
    ext = last.rsplit(".", 1)[-1].lower() if "." in last else ""
    return ext if ext in EXTS else default


def _entries(prefix: str, i: int, m: dict) -> list[tuple[str, str, str, str]]:
    """(key it sets in the media dict, file name, kind, X's link) for one media dict."""
    film = m.get("type") in ("video", "gif")
    # a video's or gif's file link is `video`, never `url`: a page that draws `url || thumb` as an <img> must keep working
    url, thumb = (v if isinstance(v, str) and v else None for v in (m.get("video" if film else "url"), m.get("thumb")))
    if film:
        out = [("local", f"{prefix}{i}.{ext_of(url, 'mp4')}", m["type"], url)] if url else []
        if thumb:
            out.append(("local_thumb", f"{prefix}{i}.thumb.{ext_of(thumb, 'jpg')}", "thumb", thumb))
        return out
    return [("local", f"{prefix}{i}.{ext_of(url, 'jpg')}", "photo", url)] if url else []


def _walk(post: dict):
    """(where, media dict, its entries) for the post's own media, then its quoted and its retweeted post's."""
    # a post the older-posts pull stored (via "history") keeps its pictures and each video's thumb, not the video's file,
    # unless MEDIA_HISTORY_VIDEOS: up to 40 pages for each of 129 accounts is a backlog nobody has sized in GB, and the
    # backup copy of the media folder needs room as well (2026-12-08). A post seen live keeps its video as before.
    films = post.get("via") != "history" or config.MEDIA_HISTORY_VIDEOS
    for prefix, where in (("", "post"), ("q", "quoted"), ("r", "retweeted")):
        p = post if where == "post" else post.get(where)
        for i, m in enumerate(((p or {}).get("media") or [])[:100]):  # names hold two digits; X allows four media
            if isinstance(m, dict):
                yield where, m, [e for e in _entries(prefix, i, m) if films or e[2] != "video"]


def items(post: dict) -> list[dict]:
    """[{name, kind, src, where}]: names 0.jpg, 1.mp4 + 1.thumb.jpg for the post's own media, q0.jpg... for its quoted
    post's, r0.jpg... for its retweeted post's; kind photo | video | gif | thumb; where post | quoted | retweeted."""
    return [{"name": n, "kind": k, "src": s, "where": w} for w, _, es in _walk(post) for _, n, k, s in es]


def apply_local(post: dict, saved: set[str]) -> bool:
    """Write local / local_thumb into the post's media dicts for the files in `saved`. True if anything changed."""
    changed = False
    for _, m, es in _walk(post):
        for key, name, _, _ in es:
            url = f"/media/{post['id']}/{name}"
            if name in saved and m.get(key) != url:
                m[key], changed = url, True
    return changed


def file_path(post_id: str, name: str) -> str | None:
    """Where a post's file lives, or None unless post_id is digits and name one this module makes. The path is built
    from these two checked parts only and must still resolve inside MEDIA_DIR (GET /media/... serves what this says)."""
    if not (isinstance(post_id, str) and isinstance(name, str) and POST_RE.fullmatch(post_id) and NAME_RE.fullmatch(name)):
        return None
    root = os.path.realpath(config.MEDIA_DIR)
    return _inside(root, os.path.realpath(os.path.join(root, post_id[-2:], post_id, name)))


def _inside(root: str, path: str) -> str | None:
    """path, when it lies under root; both are resolved (realpath) by the caller, so a MEDIA_DIR that is itself a symlink
    to another disk (data/media linked to a folder on a bigger disk, say) compares its target with paths under that target.
    commonpath raises on paths it cannot compare (two Windows drives): not inside."""
    try:
        return path if os.path.commonpath([root, path]) == root and path != root else None
    except ValueError:
        return None


def mime(name: str) -> str:
    return MIME.get(name.rsplit(".", 1)[-1], "application/octet-stream")


def orig(url: str) -> str | None:
    """A stored photo link at its original size (X serves a smaller one by default); None for any other link."""
    m = PHOTO_RE.fullmatch(url or "")
    return f"https://pbs.twimg.com/media/{m[1]}?format={m[2]}&name=orig" if m else None


# ---------------------------------------------------------------- the author's avatar
def avatar(post: dict) -> dict | None:
    """The post author's avatar to save: {author_id, src, name, local}, or None when there is none of the account's own
    (no account id, no link, or a link off pbs.twimg.com: X's default avatars sit on abs.twimg.com). store.HAS_AVATAR
    picks the same posts. name: 16 hex digits of the link's sha256 and its extension, one file per account and link."""
    a = post.get("author") if isinstance(post, dict) else None
    uid, src = (a.get("id"), a.get("avatar")) if isinstance(a, dict) else (None, None)
    if not (isinstance(uid, str) and uid and isinstance(src, str) and src.startswith("https://pbs.twimg.com/")):
        return None
    ext = ext_of(src, "jpg")
    name = f"{hashlib.sha256(src.encode('utf-8', 'surrogatepass')).hexdigest()[:16]}.{ext if ext in AVATAR_EXTS else 'jpg'}"
    return {"author_id": uid, "src": src, "name": name, "local": store.avatar_link(uid, name)}


def avatar_big(src: str) -> str | None:
    """X's `_normal` avatar link at 400x400; None for a link without that suffix (it is fetched as it is)."""
    m = AVATAR_NORMAL_RE.fullmatch(src or "")
    return f"{m[1]}_400x400{m[2] or ''}" if m else None


def avatar_path(author_id: str, name: str) -> str | None:
    """Where an account's saved avatar lives, or None unless author_id is digits and name one avatar() makes. Like
    file_path: built from these two checked parts only, and it must still resolve inside MEDIA_DIR (GET /media/avatar/...
    serves what this says)."""
    if not (isinstance(author_id, str) and isinstance(name, str) and ACCOUNT_RE.fullmatch(author_id) and AVATAR_NAME_RE.fullmatch(name)):
        return None
    root = os.path.realpath(config.MEDIA_DIR)
    return _inside(root, os.path.realpath(os.path.join(root, "avatars", author_id[-2:], author_id, name)))


def apply_avatar(post: dict, av: dict, local: str | None) -> bool:
    """Write avatar_local into the post's author when it shows the avatar `av` was made from. True if it changed."""
    a = post.get("author")
    if local and isinstance(a, dict) and a.get("avatar") == av["src"] and a.get("avatar_local") != local:
        a["avatar_local"] = local
        return True
    return False


# ---------------------------------------------------------------- one download
def check_url(url: str, hosts: tuple[str, ...] = HOSTS) -> str:
    """url, if it may be fetched: https, host exactly one of `hosts` (pbs.twimg.com or video.twimg.com; an avatar
    pbs.twimg.com only), the default port, no user info, and nothing two URL parsers could read two ways (a backslash,
    '@', '#', a space, anything outside printable ASCII). The prefix test is what rules out pbs.twimg.com.evil.com and
    https://pbs.twimg.com@evil.com/. Raises Refused."""
    ok = isinstance(url, str) and any(url.startswith(f"https://{h}/") for h in hosts) and not re.search(r"[\\@#]|[^\x21-\x7e]", url)
    if ok:
        u = urlsplit(url)
        ok = u.scheme == "https" and u.netloc in hosts and u.hostname in hosts and u.port is None and not (u.username or u.password)
    if not ok:
        raise Refused(f"not a link to X's media CDN: {str(url)[:160]!r}")
    return url


def _session():
    """A fresh curl_cffi session per file: no cookie jar shared with anything, no account, no pool proxy. PROXY "" and
    NOPROXY "*" because libcurl otherwise takes HTTPS_PROXY / ALL_PROXY from the environment (checked 2026-12-08: a
    plain AsyncSession sent CONNECT to a local listener named in HTTPS_PROXY, this one did not); https only."""
    from curl_cffi import CurlOpt
    from curl_cffi.requests import AsyncSession
    # timeout in stream mode: 30 s to connect, then the transfer is cut once under 1 byte/s for 30 s (no total cap:
    # FETCH_DEADLINE_S is that). MAX_RECV_SPEED_LARGE: see RECV_MAX_BPS
    return AsyncSession(impersonate="chrome", timeout=30, allow_redirects=False, max_redirects=0,
                        curl_options={CurlOpt.PROXY: "", CurlOpt.NOPROXY: "*", CurlOpt.PROTOCOLS_STR: "https",
                                      CurlOpt.MAX_RECV_SPEED_LARGE: RECV_MAX_BPS})


async def fetch(url: str, dest: str, max_bytes: int, hosts: tuple[str, ...] = HOSTS) -> int:
    """Download one file to dest and return its size; raises Gone, Refused or Failed. The body streams to dest.part
    (curl_cffi AsyncSession.stream + Response.aiter_content), is written to disk off the event loop and renamed only
    when whole; a failed or cut download leaves neither file behind. `hosts`: the allowlist check_url applies."""
    part, size = dest + ".part", 0
    try:
        async with asyncio.timeout(FETCH_DEADLINE_S):
            async with _session() as s, s.stream("GET", check_url(url, hosts), allow_redirects=False) as r:
                st = r.status_code
                if st in GONE:
                    raise Gone(st)
                if 300 <= st < 400:
                    raise Refused(f"http {st}: a redirect (to {str(r.headers.get('location'))[:120]!r}) is not followed")
                if st != 200:
                    raise Failed(f"http {st}")
                ctype = (r.headers.get("content-type") or "").strip().lower()
                if not ctype.startswith(("image/", "video/")):
                    raise Refused(f"content-type {ctype or 'none'!r} is no picture or video")
                if int(r.headers.get("content-length") or 0) > max_bytes:
                    raise Refused(f"{r.headers.get('content-length')} bytes, over the cap of {max_bytes}")
                os.makedirs(os.path.dirname(dest), exist_ok=True)
                with open(part, "wb") as f:
                    buf = bytearray()
                    async for chunk in r.aiter_content():
                        size += len(chunk)
                        if size > max_bytes:
                            raise Refused(f"over the cap of {max_bytes} bytes")
                        buf += chunk
                        if len(buf) >= WRITE_STEP:
                            await asyncio.to_thread(f.write, bytes(buf))
                            buf.clear()
                    if buf:
                        await asyncio.to_thread(f.write, bytes(buf))
        os.replace(part, dest)
        return size
    except (Gone, Refused, Failed):
        raise
    except TimeoutError:
        raise Failed(f"not whole after {FETCH_DEADLINE_S} s") from None
    except Exception as e:  # noqa: BLE001 -- curl errors, a full disk: tried again later
        raise Failed(f"{type(e).__name__}: {str(e)[:200]}") from None
    finally:
        with contextlib.suppress(OSError):
            os.remove(part)  # gone already when the file was renamed


async def _fetch_item(it: dict, dest: str, max_bytes: int) -> int:
    """A photo at its original size first, its stored link when X has no such size (404)."""
    big = orig(it["src"]) if it["kind"] == "photo" else None
    if big:
        try:
            return await fetch(big, dest, max_bytes)
        except Gone as e:
            if e.status != 404:
                raise
    return await fetch(it["src"], dest, max_bytes)


async def _fetch_avatar(src: str, dest: str) -> int:
    """At 400x400 first, the link as stored when it has no `_normal` suffix or X has no such size (404); pbs.twimg.com
    only, AVATAR_MAX_BYTES at most."""
    big = avatar_big(src)
    if big:
        try:
            return await fetch(big, dest, AVATAR_MAX_BYTES, AVATAR_HOSTS)
        except Gone as e:
            if e.status != 404:
                raise
    return await fetch(src, dest, AVATAR_MAX_BYTES, AVATAR_HOSTS)


def _publish(msg: dict):
    from .poller import hub  # poller imports this module
    hub.publish(msg)


# ---------------------------------------------------------------- the queue and its workers
class Saver:
    def __init__(self):
        self.q: asyncio.PriorityQueue = asyncio.PriorityQueue()  # (priority, seq, post id); unbounded
        self.prio: dict[str, int] = {}   # post id -> its priority, while it waits (a stale entry in q is skipped)
        self.running: set[str] = set()   # post ids a worker has now
        self.later: set[asyncio.Task] = set()  # failed files waiting out RETRY_S; each task is named after its post id
        self.tasks: list[asyncio.Task] = []
        self.seq = 0
        self.saved = self.gone = self.errors = 0  # files, since start
        self.av = {"saved": 0, "gone": 0, "errors": 0}  # avatars downloaded (or found whole on disk), since start
        self.av_busy: dict[tuple[str, str], asyncio.Event] = {}  # (account id, link) a pass has in hand now
        self.failing = 0                          # tries in a row that got no usable answer
        self.paused: str | None = None            # why downloads wait (low_disk)
        self.last_error: str | None = None
        self.last_error_ms: int | None = None

    def enqueue(self, post: dict | str, prio: int = NEW) -> bool:
        """Queue a stored post's media and its author's avatar; never waits and never raises (the tracker calls it in
        the middle of a read, and a read that raises counts against its burner). A post dict with neither media nor an
        avatar to save, a post already waiting (at this priority or a better one) or being saved is left alone. True
        when queued."""
        if not config.MEDIA_ON:
            return False
        try:
            if isinstance(post, dict):
                if not items(post) and not avatar(post):
                    return False
                post = post["id"]
        except Exception as e:  # noqa: BLE001
            log.warning("media: not queued, unreadable post %s: %s", str(post.get("id") if isinstance(post, dict) else post)[:40], e)
            return False
        if post in self.running or self.prio.get(post, LOW + 1) <= prio:
            return False
        self.prio[post] = prio
        self.seq += 1
        self.q.put_nowait((prio, self.seq, post))
        return True

    def retry(self, post_id: str, prio: int, delay: float):
        async def later():
            await asyncio.sleep(delay)
            self.enqueue(post_id, prio)
        t = asyncio.create_task(later(), name=post_id)
        self.later.add(t)
        t.add_done_callback(self.later.discard)

    async def save(self, post_id: str, prio: int = NEW) -> dict | None:
        """One pass over a stored post's files and its author's avatar: each one not saved, gone or given up on is tried
        once, and the pass's file rows are written in one commit. A file that failed with tries left brings the post back
        after RETRY_S. When none is left to try, the post's body gets its local links and avatar_local in one patch
        (re-read under store.body_lock, only those keys change) and, for a post just seen (NEW), one {"type": "media"}
        goes out. A backfill's old posts are not announced: thousands of them would crowd the live stream, whose
        subscriber queues hold 500 messages and drop the rest, alerts included. Returns the patched post, or None."""
        post = await store.get_post(post_id)
        its, av = (items(post), avatar(post)) if post else ([], None)
        if not its and not av:
            return None
        have = await store.media_rows(post_id)
        cap = int(config.MEDIA_MAX_MB * 1024 * 1024)
        rows, wait = [], 0
        for it in its:
            row = have.get(it["name"])
            if row and (row["status"] != "error" or row["tries"] >= config.MEDIA_TRIES):
                continue  # saved, gone, or given up on
            tries, size, status = (row["tries"] if row else 0) + 1, None, "error"
            dest = file_path(post_id, it["name"])
            try:
                if dest is None:
                    raise Refused(f"no file name for post {post_id!r}")
                if os.path.isfile(dest):  # whole on disk: the process stopped before its row was written
                    size = os.path.getsize(dest)
                else:
                    size = await _fetch_item(it, dest, cap)
                status, self.saved, self.failing = "saved", self.saved + 1, 0
            except Gone:
                status, self.gone, self.failing = "gone", self.gone + 1, 0
            except (Refused, Failed) as e:
                self.errors += 1
                self.last_error, self.last_error_ms = f"{post_id}/{it['name']}: {str(e)[:200]}", store.now_ms()
                if isinstance(e, Refused):
                    tries = max(tries, config.MEDIA_TRIES)
                else:
                    self.failing += 1
                log.warning("media %s/%s, try %d of %d: %s", post_id, it["name"], tries, config.MEDIA_TRIES, e)
            rows.append({"post_id": post_id, "name": it["name"], "kind": it["kind"], "src": it["src"], "bytes": size,
                         "status": status, "tries": tries, "at_ms": store.now_ms()})
            if status == "error" and tries < config.MEDIA_TRIES:
                wait = max(wait, tries)
        if rows:
            await store.save_media(rows)
        local, delay = await self._avatar(post_id, av) if av else (None, 0)
        if wait or delay:
            self.retry(post_id, prio, max(RETRY_S[min(wait, len(RETRY_S)) - 1] if wait else 0, delay))
            return None
        saved = {n for n, r in (await store.media_rows(post_id)).items() if r["status"] == "saved"} if its else set()

        def patch(p: dict) -> bool:
            changed = apply_local(p, saved)
            return apply_avatar(p, av, local) or changed

        patched = await store.patch_post(post_id, patch) if saved or local else None
        if patched and prio == NEW:
            _publish({"type": "media", "post": patched})
        return patched

    async def _avatar(self, post_id: str, av: dict) -> tuple[str | None, float]:
        """The post author's avatar: its avatar_local once saved (else None), and how long in seconds the post waits
        before it is tried again (0: nothing left to try). One download per account and link: a saved one is reused
        with no request, one that failed waits out its RETRY_S whichever post of the account asks, and posts asking for
        the same one at once take turns (the second finds the first one's row). When a download lands, every other
        stored post showing that link gets avatar_local too, but those the saver has in hand: their own pass writes it,
        and announces it for a post just seen."""
        key = (av["author_id"], av["src"])
        while (busy := self.av_busy.get(key)) is not None:
            await busy.wait()
        self.av_busy[key] = done = asyncio.Event()
        try:
            row = await store.avatar_row(*key)
            if row and row["status"] == "saved":
                return av["local"], 0
            if row and (row["status"] != "error" or row["tries"] >= config.MEDIA_TRIES):
                return None, 0  # gone, or given up on
            if row and (left := row["at_ms"] / 1000 + RETRY_S[min(row["tries"], len(RETRY_S)) - 1] - store.now_ms() / 1000) > 0:
                return None, left
            tries, size, status = (row["tries"] if row else 0) + 1, None, "error"
            dest = avatar_path(av["author_id"], av["name"])
            try:
                if dest is None:
                    raise Refused(f"no avatar file for account {av['author_id']!r}")
                if os.path.isfile(dest):  # whole on disk: the process stopped before its row was written
                    size = os.path.getsize(dest)
                else:
                    size = await _fetch_avatar(av["src"], dest)
                status, self.failing = "saved", 0
                self.av["saved"] += 1
            except Gone:
                status, self.failing = "gone", 0
                self.av["gone"] += 1
            except (Refused, Failed) as e:
                self.av["errors"] += 1
                self.last_error, self.last_error_ms = f"avatar {av['author_id']}/{av['name']}: {str(e)[:200]}", store.now_ms()
                if isinstance(e, Refused):
                    tries = max(tries, config.MEDIA_TRIES)
                else:
                    self.failing += 1
                log.warning("media: avatar of %s (%s), try %d of %d: %s", av["author_id"], av["src"][:120], tries, config.MEDIA_TRIES, e)
            await store.save_avatar({"author_id": av["author_id"], "src": av["src"], "name": av["name"], "bytes": size,
                                     "status": status, "tries": tries, "at_ms": store.now_ms()})
            if status == "saved":
                skip = {post_id, *self.running, *self.prio, *(t.get_name() for t in self.later)}
                await store.set_avatar_local(av["author_id"], av["src"], av["local"], skip)
                return av["local"], 0
            return None, RETRY_S[min(tries, len(RETRY_S)) - 1] if status == "error" and tries < config.MEDIA_TRIES else 0
        finally:
            del self.av_busy[key]
            done.set()

    def low_disk(self) -> str | None:
        """Why downloads wait, when the disk under MEDIA_DIR has less than MEDIA_MIN_FREE_GB free. disk_usage follows a
        symlinked MEDIA_DIR (data/media linked to another disk, say), so it is the disk the files land on. A
        MEDIA_DIR it cannot read (a symlink to a disk not mounted) waits too: a download would otherwise make the
        folders again on whatever disk is under the link's target, often the root disk."""
        try:
            free = shutil.disk_usage(config.MEDIA_DIR).free
        except OSError as e:
            return f"XCRAWL_MEDIA cannot be read: {e}"
        if free >= config.MEDIA_MIN_FREE_GB * 1e9:
            return None
        return f"{free / 1e9:.1f} GB free under XCRAWL_MEDIA, under XCRAWL_MEDIA_MIN_FREE_GB ({config.MEDIA_MIN_FREE_GB:g})"

    async def worker(self):
        while True:
            if self.failing >= PAUSE_AFTER:
                await asyncio.sleep(PAUSE_S)
            prio, _, pid = await self.q.get()
            if self.prio.get(pid) != prio:
                continue  # queued again at a better priority since, and taken from there
            del self.prio[pid]
            self.running.add(pid)
            try:
                while why := self.low_disk():  # the post waits, its tries untouched
                    if why != self.paused:
                        log.warning("media: downloads wait: %s", why)
                    self.paused = why
                    await asyncio.sleep(PAUSE_S)
                self.paused = None
                await self.save(pid, prio)
            except asyncio.CancelledError:
                raise
            except Exception as e:  # noqa: BLE001 -- one bad post must not stop the worker
                self.last_error, self.last_error_ms = f"{pid}: {str(e)[:200]}", store.now_ms()
                log.warning("media %s: %s", pid, e)
            finally:
                self.running.discard(pid)

    async def requeue(self) -> int:
        """At start, what a stop left half done: posts seen in the last 48 h that carry media and were never tried (the
        process stopped between storing the post and its download; the process manager restarts it on every deploy), first and announced
        as before the stop, but only those the live tracker could have alerted (seen within poller.ALERT_MAX_AGE_MS of
        being made, never the history pull's): the history pull stores up to 2,400 old posts an hour, and as NEW each
        would be one {"type": "media"} on /stream, whose subscriber queues hold 500 and drop the rest, alerts included.
        Then, behind new posts and unannounced, the other posts of those 48 h with media or an avatar still to do (the
        first start with avatars finds every post of the 48 h so), and posts with a failed file or avatar that has
        tries left (a CDN outage in a backfill leaves thousands)."""
        from .poller import ALERT_MAX_AGE_MS  # poller imports this module
        n, since = 0, store.now_ms() - 48 * 3600_000
        for pid in await store.media_missing(since_ms=since, avatars=False, live_ms=ALERT_MAX_AGE_MS):
            n += self.enqueue(pid, NEW)
        for pid in [*await store.media_missing(since_ms=since), *await store.media_retry(config.MEDIA_TRIES)]:
            n += self.enqueue(pid, LOW)
        if n:
            log.info("media: %d posts queued again at start", n)
        return n

    async def backfill(self, limit: int) -> dict:
        """Queue up to `limit` stored posts with work left, oldest first, behind every new post: media never tried, or
        an author's avatar never tried for that account and link (or saved, and not yet written into the post)."""
        ids = await store.media_missing()
        busy = sum(1 for i in ids if i in self.prio or i in self.running)
        queued = 0
        for i in ids:
            if queued >= limit:
                break
            if i not in self.prio and i not in self.running:
                queued += self.enqueue(i, LOW)
        return {"on": config.MEDIA_ON, "queued": queued, "already_queued": busy, "remaining": len(ids) - busy - queued}

    async def _requeue_logged(self):
        try:
            await self.requeue()
        except Exception as e:  # noqa: BLE001 -- the workers still serve new posts
            log.warning("media: the start-up re-queue failed: %s", e)

    def start(self):
        if not config.MEDIA_ON:
            log.info("media: saving is off (XCRAWL_MEDIA_ON)")
            return
        try:
            os.makedirs(config.MEDIA_DIR, exist_ok=True)
        except OSError as e:  # each download fails and says so; the service itself starts
            log.error("media: cannot make XCRAWL_MEDIA: %s", e)
        self.tasks = [asyncio.create_task(self.worker()) for _ in range(max(1, config.MEDIA_WORKERS))]
        self.tasks.append(asyncio.create_task(self._requeue_logged()))

    async def stop(self):
        ts = [*self.tasks, *self.later]
        for t in ts:
            t.cancel()
        await asyncio.gather(*ts, return_exceptions=True)
        self.tasks = []

    def status(self) -> dict:
        """For /health: files and avatars since start (an avatar reused from an earlier post is no download, and not
        counted), and what waits."""
        return {"on": config.MEDIA_ON, "queue": len(self.prio), "running": len(self.running), "retrying": len(self.later),
                "saved": self.saved, "gone": self.gone, "errors": self.errors, "avatars": dict(self.av),
                "last_error": self.last_error, "last_error_ms": self.last_error_ms, "paused": self.paused}

    async def stats(self) -> dict:
        """For /media-stats: the store's counts (all time) and the queue."""
        s = await store.media_stats()
        left = s.pop("backfill_left")
        return {**s, "queue": len(self.prio), "running": len(self.running), "retrying": len(self.later),
                "backfill": {"queued": sum(1 for p in self.prio.values() if p == LOW), "left": left}}


saver = Saver()
