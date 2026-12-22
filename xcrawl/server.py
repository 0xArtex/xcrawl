"""HTTP + websocket API. Every X read of the owner's own services and of the agents goes through here.

Auth is the owner's token (XCRAWL_TOKEN) or an API key (keys.py), as `X-API-Key` or `Authorization: Bearer`; the
websocket takes it as ?token= because browsers cannot set headers on a websocket. The routes under /twitter/ are
twitterapi.io's (twapi.py); the rest are xcrawl's own. docs/API.md is the contract, served at GET /docs/api.md.
"""
import asyncio
import contextlib
import logging
import os
import time

from fastapi import Depends, FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, JSONResponse, PlainTextResponse
from pydantic import BaseModel
from twscrape.accounts_pool import NoAccountError

from . import compat, config, engine, follows, history, keys, lookup, media, ops, poller, store, twapi, twpatch

log = logging.getLogger("xcrawl")


@contextlib.asynccontextmanager
async def lifespan(app):
    await store.open_db()
    poller.tracker.start()
    history.worker.start()
    follows.tracker.start()
    media.saver.start()
    yield
    await media.saver.stop()  # a download cut here leaves no file: it is tried again at the next start
    await history.worker.stop()  # before the tracker closes the sessions it reads with; a page cut here is read again
    await follows.tracker.stop()
    await poller.tracker.stop()
    await store.db.close()


# no Swagger page: the public port shows nothing without a key, docs/API.md is the documentation
app = FastAPI(title="xcrawl", lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
A = [Depends(keys.reader)]      # any live key within its quota; the owner too
ADMIN = [Depends(keys.admin)]   # the owner's token or an admin key
app.include_router(twapi.router)


@app.exception_handler(compat.UserNotFound)
async def user_not_found(_req, _e):
    # twitterapi.io's answer for an unknown handle: HTTP 200 with status error
    return JSONResponse(compat.error("user not found"), status_code=200)


@app.exception_handler(engine.Unavailable)
@app.exception_handler(NoAccountError)
async def unavailable(_req, e):
    # Retry-After: when lookup.py expects the next account to be free (asleep, resting, hour spent)
    at = engine.api.pool.next_free_at
    wait = max(5, min(3600, round(at - time.time()))) if at else 5
    return JSONResponse({"error": "pool_unavailable", "detail": str(e), "retry_after_s": wait}, status_code=503, headers={"retry-after": str(wait)})


@app.exception_handler(twpatch.XRefused)
async def x_refused(_req, e):
    # X answered with errors and no data: no answer about the account, so nothing may be stored from it
    return JSONResponse({"error": "x_refused", "detail": str(e)}, status_code=502)


# ---------------------------------------------------------------- health
@app.get("/health", dependencies=A)
async def health():
    pool = await engine.api.pool.stats()
    since = store.now_ms() - 3600_000
    return {"pool": pool, "tracker": poller.tracker.status(), "lag_last_hour_ms": await store.lag_stats(since),
            "feeds_last_hour": await store.feed_stats(since), "subscribers": len(poller.hub.subs),
            "follows": {**follows.tracker.status(), "events_last_hour": await store.follow_events_since(since)},
            "parse_failures": twpatch.failure_counts(), "signers_borrowed": twpatch.signers_borrowed(),
            "x_refused": twpatch.refusals(),
            "media": media.saver.status(), "history": await history.worker.status(), "ops": ops.status()}


@app.get("/accounts", dependencies=ADMIN)
async def accounts():
    # username, active, last use, request count, error, role and lookup pace; never cookies or proxies
    pace = {p["username"]: p for p in await engine.api.pool.lookup_status()}
    return [{**a, **pace.get(a["username"], {})} for a in await engine.api.pool.accounts_info()]


@app.get("/me", dependencies=A)
async def me(client: keys.Client = Depends(keys.reader)):
    """The caller's key: its kind, quota and what is left of it today."""
    return await keys.me(client)


@app.get("/docs/api.md", dependencies=A, response_class=PlainTextResponse)
async def api_docs():
    with open(os.path.join(config.ROOT, "docs", "API.md"), encoding="utf-8") as f:
        return f.read()


# ---------------------------------------------------------------- reads
@app.get("/profile/{handle}", dependencies=A)
async def profile(handle: str, fresh: bool = False):
    return await engine.cached_profile(handle, fresh)


_by_ids = {"lock": asyncio.Lock(), "at": 0.0}  # one read at a time, BY_IDS_GAP_S apart, by ids and by names together


async def _batch(read, want: list[str]) -> dict:
    if len(want) > config.BATCH_MAX:
        raise HTTPException(400, f"at most {config.BATCH_MAX} a call")
    lookup.FOLLOWS.set(True)  # this request's own context: nothing else reads through it
    lookup.BATCH.set(True)
    async with _by_ids["lock"]:
        wait = _by_ids["at"] + config.BY_IDS_GAP_S - time.monotonic()
        if _by_ids["at"] and wait > 0:
            await asyncio.sleep(wait)
        try:
            found = await read(want)
        finally:
            _by_ids["at"] = time.monotonic()
    for u in found:
        if u["profile"]:
            u["profile"].pop("_tw", None)
    return {"fetched_at": store.now_ms(), "users": found}


@app.get("/profiles/by_ids", dependencies=ADMIN)
async def profiles_by_ids(ids: str = Query(..., pattern=r"^\d{1,20}(,\d{1,20})*$")):
    """Up to BATCH_MAX accounts in ONE read, the request the following tracker makes, through the follows and batch
    accounts and never a lookup account. Every id is answered, in the order asked: {id, status, profile}; status "unknown" is an id X
    left empty. One read at a time, BY_IDS_GAP_S apart: a caller that comes sooner waits."""
    return await _batch(engine.users_by_ids, list(dict.fromkeys(ids.split(","))))


@app.get("/profiles/by_names", dependencies=ADMIN)
async def profiles_by_names(names: str = Query(..., pattern=r"^[A-Za-z0-9_]{1,15}(,[A-Za-z0-9_]{1,15})*$")):
    """Up to BATCH_MAX accounts by handle in ONE read, for accounts whose id is not known yet; the lane and the spacing of
    /profiles/by_ids. Every handle is answered, in the order asked and lower-cased: {handle, status, profile}."""
    return await _batch(engine.users_by_names, list(dict.fromkeys(names.lower().split(","))))


async def _uid(handle: str) -> str:
    p = await engine.cached_profile(handle)
    if not p["profile"]:
        raise HTTPException(404, f"no such account @{handle}")
    return p["profile"]["id"]


@app.get("/user/{handle}/tweets", dependencies=A)
async def user_tweets(handle: str, limit: int = Query(20, le=100), replies: bool = False):
    return await engine.user_tweets(await _uid(handle), limit=limit, replies=replies)


@app.get("/user/{handle}/last", dependencies=A)
async def last_post(handle: str, uid: str | None = Query(None, pattern=r"^\d{1,20}$")):
    """The newest own post: no retweets, no replies. What a caller shows as an account's latest activity.
    With ?uid= (the account's id, which never changes) it is one X request instead of two."""
    posts = await engine.user_tweets(uid or await _uid(handle), limit=20)
    own = [p for p in posts if p["kind"] in ("post", "quote")]
    own.sort(key=lambda p: p["created_ms"], reverse=True)  # a pinned post comes first in the timeline
    return own[0] if own else None


@app.get("/tweet/{tid}", dependencies=A)
async def tweet(tid: str):
    t = await engine.tweet(tid)
    if not t:
        raise HTTPException(404, "not found or deleted")
    return t


@app.get("/search", dependencies=A)
async def search(q: str, limit: int = Query(20, le=200), product: str = "Latest"):
    return await engine.search(q, limit=limit, product=product)


# ---------------------------------------------------------------- tracker
class TrackReq(BaseModel):
    handles: list[str]
    tags: list[str] = []
    posts: bool = True      # the live tracker: posts, CAs, launches
    follows: bool = False   # the following tracker: who they start following


NO_BURNER = ("the posts tracker has no working X account (X locked or logged out all of them), so nothing can be added "
             "until one is unlocked or replaced")


class TrackFlags(BaseModel):
    posts: bool | None = None
    follows: bool | None = None


@app.get("/tracked", dependencies=A)
async def tracked():
    """Tracked accounts with their lanes (posts, follows), their live coverage (how many of their assigned burners have
    the bell on) and, when follows is on, the following counter at the last read."""
    rows = await store.tracked()
    cover = poller.tracker.coverage()
    for r in rows:
        r["bell"] = cover.get(r["user_id"], 0)
        r["bell_target"] = poller.config.BELL_REPLICAS
    return rows


@app.post("/tracked", dependencies=ADMIN)
async def track(req: TrackReq):
    """Bulk add. Each handle is resolved to its user id first, so a typo fails here, not silently later. An already
    tracked handle takes the flags sent (posts / follows).

    The posts lane needs a live burner: with none (2026-11-18: X locked all ten) the add is refused in plain words
    rather than stored for a tracker that watches nothing. A follows-only add is then resolved by a follows account."""
    handles = list(dict.fromkeys(h.strip().lstrip("@").lower() for h in req.handles if h.strip()))
    sem = asyncio.Semaphore(4)
    roles = await store.roles()
    burners = sum(1 for a in await engine.api.pool.get_all() if a.active and roles.get(a.username, "tracker") == "tracker")
    if not burners and req.posts:
        return [{"handle": h, "ok": False, "error": NO_BURNER} for h in handles]

    async def one(h):
        # this task's reads are the tracker's own: its burners answer them, unqueued
        (lookup.TRACKER if burners else lookup.FOLLOWS).set(True)
        async with sem:
            try:
                p = (await profile(h))["profile"]
                if not p:
                    return {"handle": h, "ok": False, "error": "not found"}
                before = await store.tracked_row(h)
                await store.track(h, p["id"], p["name"], p["avatar"], req.tags, posts=req.posts, follows=req.follows)
                if req.posts and not (before and before["posts"]):  # its older posts, first in line (history.py)
                    await history.worker.added(p["id"], h)
                return {"handle": h, "ok": True}
            except (NoAccountError, engine.Unavailable):
                return {"handle": h, "ok": False, "error": "the tracker's X accounts are all busy or cannot reach X right now: try again in a minute"}
            except Exception as e:  # noqa: BLE001
                return {"handle": h, "ok": False, "error": str(e)[:200]}

    return await asyncio.gather(*(one(h) for h in handles))


@app.patch("/tracked/{handle}", dependencies=ADMIN)
async def set_tracking(handle: str, req: TrackFlags):
    """Turn a tracked account's lanes on or off. The live tracker drops or takes it within 15 s, the following
    tracker on its next tick. Posts turned on queues the account's older posts first in line (history.py)."""
    before = await store.tracked_row(handle.lstrip("@"))
    row = await store.set_tracking(handle.lstrip("@"), req.posts, req.follows)
    if not row:
        raise HTTPException(404, "not tracked")
    if req.posts and before and not before["posts"]:
        await history.worker.added(row["user_id"], row["handle"])
    return row


@app.get("/follows", dependencies=A)
async def follow_feed(author: str | None = None, before_ms: int | None = None, limit: int = Query(50, le=200)):
    """New follows the following tracker alerted (newest first): {id, at_ms, by: {id, handle, name, avatar},
    user: profile, following_count, via}. `author` is the watched handle."""
    return await store.follow_events(author=author, before_ms=before_ms, limit=limit)


@app.delete("/tracked/{handle}", dependencies=ADMIN)
async def untrack(handle: str):
    row = await store.untrack(handle.lstrip("@"))
    if not row:
        raise HTTPException(404, "not tracked")
    return {"ok": True}


@app.get("/feed", dependencies=A)
async def feed(only_ca: bool = False, author: str | None = None, author_id: str | None = Query(None, pattern=r"^\d{1,20}$"),
               before_ms: int | None = None, limit: int = Query(50, le=200)):
    """Stored posts, newest first. `author` is a handle, whoever held it; `author_id` one account. A handle can change
    owner (seen 2026-12-08), so a page that has the id passes it."""
    return await store.posts(author=author, author_id=author_id, only_ca=only_ca, before_ms=before_ms, limit=limit)


@app.get("/authors", dependencies=A)
async def authors(q: str | None = Query(None, max_length=100), limit: int = Query(100, ge=1, le=500), offset: int = Query(0, ge=0)):
    """Every account the tracker ever stored a post from, one row per account id, and the tracked ones with no post yet:
    {id, handle, handles, name, avatar, avatar_local, posts, calls, first_ms, last_ms, tracked}, newest post first.
    On 2026-12-08: 181 recorded authors, 66 of them no longer tracked."""
    return await store.authors(q, limit, offset)


# ---------------------------------------------------------------- older posts of tracked accounts (history.py)
@app.get("/history", dependencies=A)
async def history_list():
    """Every account's pull of its older posts, untracked accounts' too: {id, handle, status (queued | running | done |
    gone | off), pages, posts_new, oldest_ms, why (end | pages | age | error | no timeline | untracked), at_ms}; the
    running one first, then the queue in the order it is read, then the rest, the latest change first. Local only: the
    public port does not forward it (deploy/nginx-xcrawl-api.conf), nor /authors, /media/... and /media-stats."""
    return await store.history_rows()


@app.post("/history/{handle}", dependencies=ADMIN)
async def history_pull(handle: str):
    """Pull a tracked account's older posts again from its newest post, first in line. With XCRAWL_HISTORY_ON=0 the pull
    is queued and nothing reads it (`on` says so)."""
    row = await store.tracked_row(handle.strip().lstrip("@"))
    if not row or not row["user_id"]:
        raise HTTPException(404, "not tracked")
    if not row["posts"]:
        raise HTTPException(409, "its posts lane is off: turn it on first (PATCH /tracked/{handle} {\"posts\": true})")
    return {"on": config.HISTORY_ON, **store.history_out(await history.worker.requeue(row["user_id"], row["handle"]))}


# ---------------------------------------------------------------- media saved on our side (media.py)
@app.get("/media-stats", dependencies=A)
async def media_stats():
    return await media.saver.stats()


@app.post("/media/backfill", dependencies=ADMIN)
async def media_backfill(limit: int = Query(500, ge=1, le=20000)):
    """Queue stored posts with media or an author's avatar never tried, oldest first, behind every new post:
    {queued, already_queued, remaining}."""
    return await media.saver.backfill(limit)


FILE_HEADERS = {"Cache-Control": "private, max-age=31536000, immutable", "X-Content-Type-Options": "nosniff"}


# registered before /media/{post_id}/{name}, though the two never take the same path: this one has four parts and the
# literal "avatar", the other three, and "avatar" is no post id (media.file_path wants digits)
@app.get("/media/avatar/{author_id}/{name}", dependencies=A)
async def media_avatar(author_id: str, name: str):
    """A saved avatar, the file a post's author.avatar_local points to. media.avatar_path takes only an account id of
    digits and a name media.py makes (16 hex digits and an image extension), and the path must resolve inside
    XCRAWL_MEDIA; anything else is a 404 like a file not saved."""
    path = media.avatar_path(author_id, name)
    if not path or not os.path.isfile(path):
        raise HTTPException(404, "no such file")
    return FileResponse(path, media_type=media.mime(name), headers=FILE_HEADERS)


@app.get("/media/{post_id}/{name}", dependencies=A)
async def media_file(post_id: str, name: str):
    """A saved file. media.file_path takes only a post id of digits and a name media.py makes (0.jpg, 1.thumb.jpg,
    q0.mp4...), and the path must resolve inside XCRAWL_MEDIA; anything else is a 404 like a file not saved."""
    path = media.file_path(post_id, name)
    if not path or not os.path.isfile(path):
        raise HTTPException(404, "no such file")
    return FileResponse(path, media_type=media.mime(name), headers=FILE_HEADERS)


@app.websocket("/stream")
async def stream(ws: WebSocket, token: str = ""):
    if not await keys.from_token(token):
        await ws.close(code=4401)
        return
    await ws.accept()
    q = poller.hub.subscribe()
    try:
        while True:
            try:
                msg = await asyncio.wait_for(q.get(), timeout=20)
            except asyncio.TimeoutError:
                msg = {"type": "ping", "ms": store.now_ms()}
            await ws.send_json(msg)
    except (WebSocketDisconnect, RuntimeError):
        pass
    finally:
        poller.hub.unsubscribe(q)
