"""The X side: twscrape does the transport (account rotation, per-endpoint rate-limit locks, ban
detection, x-client-transaction-id, Chrome TLS fingerprint through curl_cffi). This module turns its
models into plain dicts and adds the few things it does not do (ct0 bootstrap).

Telemetry in twscrape is off: config.py sets DO_NOT_TRACK before twscrape is imported.
"""
import html
from datetime import timezone

from twscrape import API

from . import compat, config, store, twpatch  # noqa: F401 -- twpatch fixes twscrape's parser on import
from .detect import detect
from .lookup import LookupPool

# lookups go to accounts chosen and paced by lookup.py. A request waits at most 20s for a free account, then
# raises NoAccountError (a 503): without the raise, twscrape answers "no account" as an empty timeline or a
# missing post, which a caller would store as "never posted" or "deleted"
api = API(LookupPool(config.ACCOUNTS_DB, raise_when_no_account=True, wait_timeout=20))


def snowflake_ms(tid: int | str) -> int:
    return (int(tid) >> 22) + 1288834974657


def user_dict(u) -> dict | None:
    if u is None:
        return None
    return {
        "id": u.id_str, "handle": u.username, "name": u.displayname, "bio": u.rawDescription,
        "avatar": u.profileImageUrl, "banner": u.profileBannerUrl, "followers": u.followersCount,
        "following": u.friendsCount, "posts": u.statusesCount, "listed": u.listedCount,
        "created_at": u.created.astimezone(timezone.utc).isoformat() if u.created else None,
        "verified": bool(u.verified), "blue": bool(u.blue), "protected": bool(u.protected),
        "location": u.location, "links": [l.url for l in (u.descriptionLinks or [])],
        "pinned_ids": [str(x) for x in (u.pinnedIds or [])],
        "_tw": compat.user_info(u, "iso"),  # twitterapi.io's UserInfo, so /twitter/user/info shares this cache
    }


def best_mp4(variants) -> str | None:
    """The mp4 with the highest bitrate from (content type, bitrate, url) triples. X lists each size of a video as an
    mp4 and adds an HLS playlist (application/x-mpegURL), which is no file to keep; a gif is one mp4 at bitrate 0."""
    mp4 = [(b or 0, u) for ct, b, u in variants if u and (ct or "").lower() == "video/mp4"]
    return max(mp4, key=lambda x: x[0])[1] if mp4 else None


def _media(t) -> list[dict]:
    """A video or gif carries `video`, its file (media.py saves it), next to `thumb`. Until 2026-12-08 only the thumb was
    kept: the 1,203 videos stored by then can never be saved, only their pictures. The key is not `url`: that is a
    picture's link, and a page that draws `url || thumb` as an <img> must keep working."""
    m = t.media
    if not m:
        return []
    out = [{"type": "photo", "url": p.url} for p in m.photos]
    for v in m.videos:
        url = best_mp4([(x.contentType, x.bitrate, x.url) for x in v.variants or []])
        out.append({"type": "video", "thumb": v.thumbnailUrl, **({"video": url} if url else {})})
    out += [{"type": "gif", "thumb": a.thumbnailUrl, **({"video": a.videoUrl} if a.videoUrl else {})} for a in m.animated if a]
    return out


def tweet_dict(t, depth: int = 0) -> dict:
    links = [l.url for l in (t.links or [])]
    kind = "retweet" if t.retweetedTweet else "reply" if t.inReplyToTweetId else "quote" if t.quotedTweet else "post"
    d = {
        "id": t.id_str, "url": t.url, "kind": kind,
        "created_at": t.date.astimezone(timezone.utc).isoformat(), "created_ms": snowflake_ms(t.id),
        "author": {"id": t.user.id_str, "handle": t.user.username, "name": t.user.displayname,
                   "avatar": t.user.profileImageUrl, "followers": t.user.followersCount, "blue": bool(t.user.blue)},
        "text": html.unescape(t.rawContent), "lang": t.lang, "links": links, "media": _media(t),
        "reply_to": {"id": t.inReplyToTweetIdStr, "handle": t.inReplyToUser.username if t.inReplyToUser else None} if t.inReplyToTweetId else None,
        "metrics": {"replies": t.replyCount, "reposts": t.retweetCount, "likes": t.likeCount, "quotes": t.quoteCount, "views": t.viewCount},
    }
    if depth == 0:
        q = t.quotedTweet
        r = t.retweetedTweet
        d["quoted"] = tweet_dict(q, 1) if q else None
        d["retweeted"] = tweet_dict(r, 1) if r else None
        # a retweet's content is the original's; a quote adds the quoted post as a second source
        src = r or t
        d["detect"] = detect(html.unescape(src.rawContent), [l.url for l in (src.links or [])],
                             html.unescape(q.rawContent) if q else None, [l.url for l in (q.links or [])] if q else (),
                             src.cashtags or [])
    return d


class Unavailable(Exception):
    """No pool account could answer (none active, all rate-limited, or the request was aborted).
    Distinct from "no such user": that one may be cached, this one must not be."""


def profile_status(j: dict) -> str:
    """live | protected | suspended | unavailable | not_found, the vocabulary the API's callers store.

    not_found is X's own answer for a handle nobody has: HTTP 200 and {"data": {}}. An answer with no data at all is
    no answer about the account (2026-12-10: a suspended lookup account's 403 errors read as not_found for a day), so
    it raises; twpatch already fails such a read before it gets here."""
    if not isinstance(j, dict) or not isinstance(j.get("data"), dict):
        raise Unavailable(f"X answered without data: {str((j or {}).get('errors') if isinstance(j, dict) else j)[:160]}")
    res = (j["data"].get("user") or {}).get("result")
    if not res:
        return "not_found"
    if res.get("__typename") == "UserUnavailable":
        return "suspended" if "suspend" in str(res.get("reason") or res.get("message") or "").lower() else "unavailable"
    legacy = res.get("legacy") or {}
    prot = legacy.get("protected") or (res.get("privacy") or {}).get("protected")
    return "protected" if prot else "live"


async def profile(handle: str) -> tuple[str, dict | None]:
    from twscrape.models import parse_user
    rep = await api.user_by_login_raw(handle.lstrip("@"))
    if rep is None:
        raise Unavailable("no pool account answered")
    status = profile_status(rep.json())
    return status, user_dict(parse_user(rep)) if status in ("live", "protected") else None


async def cached_profile(handle: str, fresh: bool = False) -> dict:
    """{status, profile, fetched_at, cached}: the stored profile while it is younger than XCRAWL_PROFILE_TTL, else one
    read. A row stored before the twitterapi.io shape existed (no _tw) is read again."""
    handle = handle.lstrip("@")
    if not fresh:
        hit = await store.cached_profile(handle, config.PROFILE_TTL_S)
        if hit and (not hit["profile"] or "_tw" in hit["profile"]):
            return {**hit, "cached": True}
    status, prof = await profile(handle)
    await store.save_profile(handle, status, prof)
    return {"status": status, "profile": prof, "fetched_at": store.now_ms(), "cached": False}


async def profile_by_id(uid: int | str) -> dict | None:
    return user_dict(await api.user_by_id(int(uid)))


# X's batch profile read (UsersByRestIds, what its web app uses for list members): up to config.BATCH_MAX ids in ONE
# read, answered in the order asked with a User, a UserUnavailable (no rest_id, so the order is what names it) or {}
# for an account X will not describe this way (elonmusk, 2026-10-28). twscrape 0.20.1 has no method for it; the
# query id is the 2023 one and still answers (200 ids in one read verified 2026-10-28).
OP_UsersByRestIds = "OJBgJQIrij6e3cjqQ3Zu1Q/UsersByRestIds"
USER_FT = {  # twscrape's user_by_id features
    "highlights_tweets_tab_ui_enabled": True, "hidden_profile_likes_enabled": True,
    "creator_subscriptions_tweet_preview_api_enabled": True, "hidden_profile_subscriptions_enabled": True,
    "subscriptions_verification_info_verified_since_enabled": True,
    "subscriptions_verification_info_is_identity_verified_enabled": False,
    "responsive_web_twitter_article_notes_tab_enabled": False, "subscriptions_feature_can_gift_premium": False,
    "profile_label_improvements_pcf_label_in_post_enabled": False,
}


async def users_by_ids(ids: list[int | str]) -> list[dict]:
    """One read per config.BATCH_MAX ids. [{id, status, profile}] in the order asked: status is profile_status's
    vocabulary plus "unknown" for an id X left empty; profile is user_dict() for live and protected accounts, else None.
    A following count that moved between two reads is the cheap sign of a new follow (one read covers the whole list)."""
    from twscrape.models import parse_users
    out = []
    ids = [str(i) for i in ids]
    for at in range(0, len(ids), config.BATCH_MAX):
        chunk = ids[at:at + config.BATCH_MAX]
        rep = await api._gql_item(OP_UsersByRestIds, {"userIds": chunk}, USER_FT)
        if rep is None:
            raise Unavailable("no pool account answered")
        j = rep.json()
        entries = (j.get("data") or {}).get("users") or []
        users = {u.id_str: u for u in parse_users(j)}
        if len(entries) != len(chunk):  # never seen; without the positions only the Users can be named
            entries = [{"result": {"__typename": "User", "rest_id": i}} if i in users else {} for i in chunk]
        for i, entry in zip(chunk, entries):
            status = profile_status({"data": {"user": entry}}) if (entry or {}).get("result") else "unknown"
            u = users.get(i)
            out.append({"id": i, "status": status, "profile": user_dict(u) if u and status in ("live", "protected") else None})
    return out


# The same by handle (UsersByScreenNames, in X's web app too): the way to read an account whose id is not known yet.
# Checked 2026-12-22: 83 of 83 live accounts came back as the account their id gives, all of the 100 biggest we know
# answered (elonmusk too, which the read by ids leaves empty), and the handles left empty were renamed or gone.
OP_UsersByScreenNames = "cACg_kWQkzNQ74lcK5rksQ/UsersByScreenNames"


async def users_by_names(names: list[str]) -> list[dict]:
    """One read for up to config.BATCH_MAX handles. [{handle, status, profile}] in the order asked, handle as asked: status
    is profile_status's vocabulary, not_found for a handle nobody has, "unknown" where X named another account."""
    from twscrape.models import parse_users
    rep = await api._gql_item(OP_UsersByScreenNames, {"screen_names": list(names)}, USER_FT)
    if rep is None:
        raise Unavailable("no pool account answered")
    j = rep.json()
    entries = (j.get("data") or {}).get("users")
    if not isinstance(entries, list) or len(entries) != len(names):  # only the position names an empty answer
        raise Unavailable(f"X answered {len(entries) if isinstance(entries, list) else 'no'} entries for {len(names)} handles")
    users = {u.username.lower(): u for u in parse_users(j)}
    out = []
    for name, entry in zip(names, entries):
        status, u = profile_status({"data": {"user": entry or {}}}), users.get(name.lower())
        if status in ("live", "protected") and not u:
            status = "unknown"
        out.append({"handle": name, "status": status, "profile": user_dict(u) if u and status in ("live", "protected") else None})
    return out


async def need_pool():
    if not any(a.active for a in await api.pool.get_all()):
        raise Unavailable("no active pool accounts")


async def user_tweets(uid: int | str, limit: int = 20, replies: bool = False) -> list[dict]:
    await need_pool()
    gen = api.user_tweets_and_replies(int(uid), limit=limit) if replies else api.user_tweets(int(uid), limit=limit)
    return [tweet_dict(t) async for t in gen][:limit]  # twscrape stops at a page boundary, not at limit


async def tweet(tid: int | str) -> dict | None:
    await need_pool()
    t = await api.tweet_details(int(tid))
    return tweet_dict(t) if t else None


async def search(q: str, limit: int = 20, product: str = "Latest") -> list[dict]:
    await need_pool()
    return [tweet_dict(t) async for t in api.search(q, limit=limit, kv={"product": product})][:limit]


async def fetch_ct0(auth_token: str, proxy: str) -> str:
    """X sets ct0 (the CSRF cookie) on the first logged-in page load; sellers often ship only auth_token."""
    from curl_cffi.requests import AsyncSession
    async with AsyncSession(impersonate="chrome", proxy=proxy, timeout=30) as s:
        s.cookies.set("auth_token", auth_token, domain=".x.com")
        await s.get("https://x.com/home")
        ct0 = s.cookies.get("ct0", domain=".x.com") or s.cookies.get("ct0")
        if not ct0:
            raise RuntimeError("no ct0 issued: the auth_token is probably dead or the IP is blocked")
        return ct0
