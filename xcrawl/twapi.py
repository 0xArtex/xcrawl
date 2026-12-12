"""/twitter/... : twitterapi.io's read endpoints over the pool. compat.py has the shapes, docs/API.md the contract.

Every handler costs the reads it says in the docs: one request to X per page, however many items the page holds.
Handles are resolved through the profile cache (XCRAWL_PROFILE_TTL), so a client that passes userId where the docs
allow it saves that read.
"""
from fastapi import APIRouter, Depends, HTTPException, Query

from . import compat, config, engine, keys, store

router = APIRouter(prefix="/twitter", dependencies=[Depends(keys.reader), Depends(engine.need_pool)])
PAGE = config.PAGE_MAX
Cursor = Query("", max_length=2000)


def _digits(s: str | None, what: str) -> str:
    s = (s or "").strip()
    if not s.isdigit() or len(s) > 20:
        raise HTTPException(400, f"{what} must be a numeric id")
    return s


def _ids(s: str, cap: int, what: str) -> list[str]:
    ids = [x.strip() for x in (s or "").split(",") if x.strip()]
    if not ids:
        raise HTTPException(400, f"{what} required")
    if len(ids) > cap:
        raise HTTPException(400, f"at most {cap} {what} per call")
    return [_digits(x, what) for x in ids]


def _handle(user_name: str | None) -> str:
    h = (user_name or "").strip().lstrip("@")
    if not h or len(h) > 15 or not all(c.isalnum() or c == "_" for c in h):
        raise HTTPException(400, "userName must be an X handle")
    return h


async def _uid(user_name: str | None, user_id: str | None) -> str:
    """The numeric id for a handle, from the profile cache when it is fresh. An unknown handle is twitterapi.io's
    HTTP 200 {"status": "error", "msg": "user not found"}, raised here and shaped in server.py."""
    if user_id:
        return _digits(user_id, "userId")
    h = _handle(user_name)
    p = await engine.cached_profile(h)
    if not p["profile"]:
        raise compat.UserNotFound(h)
    return p["profile"]["id"]


def _since_until(since: int | None, until: int | None) -> str:
    q = ""
    if since:
        q += f" since_time:{int(since)}"
    if until:
        q += f" until_time:{int(until)}"
    return q


def _in_window(t, since: int | None, until: int | None) -> bool:
    ts = t.date.timestamp()
    return (not since or ts >= since) and (not until or ts < until)


# ---------------------------------------------------------------- users
@router.get("/user/info")
async def user_info(userName: str | None = None, userId: str | None = None, fresh: bool = False):
    """One read, or none within XCRAWL_PROFILE_TTL of the last one for the same handle (fresh=1 forces it)."""
    if userId and not userName:
        u = await engine.api.user_by_id(int(_digits(userId, "userId")))
        if not u:
            raise compat.UserNotFound(userId)
        return compat.ok(data=compat.user_info(u, "iso"))
    h = _handle(userName)
    p = await engine.cached_profile(h, fresh)
    if p["status"] == "not_found":
        raise compat.UserNotFound(h)
    if not p["profile"]:
        return compat.ok(data=compat.unavailable_user(h, p["status"]))
    return compat.ok(data=p["profile"]["_tw"], cached=p["cached"])


@router.get("/user/batch_info_by_ids")
async def batch_info(userIds: str):
    """ONE read for up to XCRAWL_BATCH_MAX (100) ids, X's UsersByRestIds. Users come in the order asked; an id X does
    not describe (deactivated, suspended, or one it hides from this read) is left out, so match by id."""
    found = await engine.users_by_ids(_ids(userIds, config.BATCH_MAX, "userIds"))
    return compat.ok(users=[u["profile"]["_tw"] for u in found if u["profile"]])


@router.get("/user/about")
async def user_about(userName: str):
    """Where X says the account is based, its username changes and verification; one read."""
    a = await engine.api.user_about(_handle(userName))
    if not a:
        raise compat.UserNotFound(userName)
    return compat.ok(data=compat.about(a))


@router.get("/user/search")
async def user_search(query: str = Query(..., min_length=1, max_length=500), cursor: str = Cursor):
    users, nxt = await compat.users_page(engine.api.search_raw(query, kv=compat.with_cursor(cursor, product="People")))
    return compat.page_of("users", [compat.user_info(u) for u in users], nxt)


@router.get("/user/last_tweets")
async def last_tweets(userName: str | None = None, userId: str | None = None, cursor: str = Cursor, includeReplies: bool = False):
    """The account's timeline, newest first, the pinned post apart; about 20-40 a page, one read a page (plus one to
    resolve userName when its profile is not cached: pass userId to avoid it)."""
    uid = await _uid(userName, userId)
    kv = compat.with_cursor(cursor)
    gen = engine.api.user_tweets_and_replies_raw(int(uid), kv=kv) if includeReplies else engine.api.user_tweets_raw(int(uid), kv=kv)
    tweets, nxt = await compat.tweets_page(gen)
    pinned = next((t for t in tweets if t.user.id_str == uid and t.id in (t.user.pinnedIds or [])), None)
    rest = sorted((t for t in tweets if t is not pinned), key=lambda t: t.id, reverse=True)
    return {"status": "success", "code": 0, "msg": "",
            "data": {"pin_tweet": compat.tweet(pinned) if pinned else None, "tweets": [compat.tweet(t) for t in rest]},
            "has_next_page": bool(nxt), "next_cursor": nxt or ""}


@router.get("/user/media")
async def user_media(userName: str | None = None, userId: str | None = None, cursor: str = Cursor):
    uid = await _uid(userName, userId)
    tweets, nxt = await compat.tweets_page(engine.api.user_media_raw(int(uid), kv=compat.with_cursor(cursor)))
    has = [t for t in tweets if t.media and (t.media.photos or t.media.videos or t.media.animated)]
    return compat.page_of("tweets", [compat.tweet(t) for t in has], nxt)


@router.get("/user/mentions")
async def user_mentions(userName: str, sinceTime: int | None = None, untilTime: int | None = None, cursor: str = Cursor):
    """Posts mentioning the account: X's search for @handle, newest first, one read a page."""
    q = f"@{_handle(userName)}" + _since_until(sinceTime, untilTime)
    tweets, nxt = await compat.tweets_page(engine.api.search_raw(q, kv=compat.with_cursor(cursor, product="Latest")))
    return compat.page_of("tweets", [compat.tweet(t) for t in tweets], nxt)


async def _users_of(gen, key: str) -> dict:
    users, nxt = await compat.users_page(gen)
    return compat.page_of(key, [compat.user_info(u) for u in users], nxt)


@router.get("/user/followers")
async def followers(userName: str | None = None, userId: str | None = None, cursor: str = Cursor, pageSize: int = Query(20, ge=20, le=PAGE)):
    """Newest followers first, one read a page; X decides the page it gives back (pageSize is asked, not promised)."""
    uid = await _uid(userName, userId)
    return await _users_of(engine.api.followers_raw(int(uid), kv=compat.with_cursor(cursor, count=pageSize)), "followers")


@router.get("/user/followings")
async def followings(userName: str | None = None, userId: str | None = None, cursor: str = Cursor, pageSize: int = Query(20, ge=20, le=PAGE)):
    uid = await _uid(userName, userId)
    return await _users_of(engine.api.following_raw(int(uid), kv=compat.with_cursor(cursor, count=pageSize)), "followings")


@router.get("/user/verified_followers")
async def verified_followers(userName: str | None = None, userId: str | None = None, cursor: str = Cursor, pageSize: int = Query(20, ge=20, le=PAGE)):
    uid = await _uid(userName, userId)
    return await _users_of(engine.api.verified_followers_raw(int(uid), kv=compat.with_cursor(cursor, count=pageSize)), "users")


# ---------------------------------------------------------------- tweets
@router.get("/tweets")
async def tweets(tweet_ids: str):
    """One read per id, 20 ids at most; a deleted or withheld post is left out, so match by id."""
    out = []
    for i in _ids(tweet_ids, 20, "tweet_ids"):
        t = await engine.api.tweet_details(int(i))
        if t:
            out.append(compat.tweet(t))
    return compat.ok(tweets=out)


@router.get("/tweet/advanced_search")
async def advanced_search(query: str = Query(..., min_length=1, max_length=500), queryType: str = "Latest", cursor: str = Cursor):
    """X's search operators work as on x.com (from:, since:, until:, min_faves:, -word, "phrase", since_time:)."""
    product = "Top" if queryType.lower() == "top" else "Latest"
    tweets, nxt = await compat.tweets_page(engine.api.search_raw(query, kv=compat.with_cursor(cursor, product=product)))
    return compat.page_of("tweets", [compat.tweet(t) for t in tweets], nxt)


@router.get("/tweet/replies")
async def tweet_replies(tweetId: str, sinceTime: int | None = None, untilTime: int | None = None, cursor: str = Cursor):
    tid = int(_digits(tweetId, "tweetId"))
    tweets, nxt = await compat.tweets_page(engine.api.tweet_replies_raw(tid, kv=compat.with_cursor(cursor)), "ShowMoreThreads")
    out = [t for t in tweets if t.inReplyToTweetId == tid and _in_window(t, sinceTime, untilTime)]
    return compat.page_of("tweets", [compat.tweet(t) for t in out], nxt)


@router.get("/tweet/quotes")
async def tweet_quotes(tweetId: str, sinceTime: int | None = None, untilTime: int | None = None, cursor: str = Cursor):
    q = f"quoted_tweet_id:{_digits(tweetId, 'tweetId')}" + _since_until(sinceTime, untilTime)
    tweets, nxt = await compat.tweets_page(engine.api.search_raw(q, kv=compat.with_cursor(cursor, product="Latest")))
    return compat.page_of("tweets", [compat.tweet(t) for t in tweets], nxt)


@router.get("/tweet/retweeters")
async def tweet_retweeters(tweetId: str, cursor: str = Cursor):
    return await _users_of(engine.api.retweeters_raw(int(_digits(tweetId, "tweetId")), kv=compat.with_cursor(cursor)), "users")


@router.get("/tweet/thread_context")
async def thread_context(tweetId: str, cursor: str = Cursor):
    """The conversation the post belongs to (its thread), one read a page."""
    tid = int(_digits(tweetId, "tweetId"))
    tweets, nxt = await compat.tweets_page(engine.api.tweet_thread_raw(tid, kv=compat.with_cursor(cursor)))
    return compat.page_of("tweets", [compat.tweet(t) for t in tweets if t.conversationId == tid], nxt)


# ---------------------------------------------------------------- lists, communities, trends
@router.get("/list/tweets")
async def list_tweets(listId: str, cursor: str = Cursor):
    tweets, nxt = await compat.tweets_page(engine.api.list_timeline_raw(int(_digits(listId, "listId")), kv=compat.with_cursor(cursor)))
    return compat.page_of("tweets", [compat.tweet(t) for t in tweets], nxt)


@router.get("/list/members")
async def list_members(listId: str, cursor: str = Cursor):
    return await _users_of(engine.api.list_members_raw(int(_digits(listId, "listId")), kv=compat.with_cursor(cursor)), "members")


@router.get("/community/info")
async def community_info(communityId: str):
    c = await engine.api.community_info(int(_digits(communityId, "communityId")))
    if not c:
        return compat.error("community not found")
    return compat.ok(data=compat.community(c))


@router.get("/community/members")
async def community_members(communityId: str, cursor: str = Cursor):
    return await _users_of(engine.api.community_members_raw(int(_digits(communityId, "communityId")), kv=compat.with_cursor(cursor)), "members")


@router.get("/community/moderators")
async def community_moderators(communityId: str, cursor: str = Cursor):
    return await _users_of(engine.api.community_moderators_raw(int(_digits(communityId, "communityId")), kv=compat.with_cursor(cursor)), "moderators")


@router.get("/community/tweets")
async def community_tweets(communityId: str, cursor: str = Cursor):
    tweets, nxt = await compat.tweets_page(engine.api.community_tweets_raw(int(_digits(communityId, "communityId")), kv=compat.with_cursor(cursor)))
    return compat.page_of("tweets", [compat.tweet(t) for t in tweets], nxt)


@router.get("/trends")
async def trends(woeid: int | None = None, count: int = Query(30, ge=1, le=50)):
    """X's Trending tab as the pool account sees it (its own locale); woeid is accepted and not applied. One read.
    X answered the timeline twscrape 0.20.1 asks for with "Internal server error" on 2026-10-20, so this may come
    back as status error with no trends until twscrape catches up; a client should not treat that as "no trends"."""
    items, _ = await compat.trends_page(engine.api.trends_raw("trending"))
    meta = {"timestamp": store.now_ms(), "refresh_interval_millis": 300_000, "woeid": {"requested": woeid, "applied": False}, "context_mode": "trending"}
    if not items:
        return {**compat.error("trends unavailable: X did not serve the trending timeline"), "trends": [], "metadata": meta}
    return {"trends": [compat.trend(t) for t in items[:count]], "status": "success", "msg": "", "code": 0, "metadata": meta}
