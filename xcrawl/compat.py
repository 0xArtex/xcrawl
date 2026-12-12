"""twitterapi.io's shapes over xcrawl's pool (twapi.py mounts them under /twitter/...), so a script or an agent written
for api.twitterapi.io switches by base URL and key: same paths, same query parameters, same field names (docs/API.md).

Only the read side exists: a pool of lookup accounts can read profiles, timelines, posts, searches, followers, lists and
communities; it cannot post, like, follow, DM, or run twitterapi.io's webhook filters. Each page asked from X is one read
of one pool account, whatever the page size, and that is what a key's quota counts.

The converters below take twscrape's models and give twitterapi.io's objects. A few of its fields have no source in the
GraphQL replies twscrape parses (canDm, isAutomated, withheldInCountries); they are present with their empty values so
a client never trips on a missing key.
"""
import html
from contextlib import aclosing
from datetime import timezone
from urllib.parse import parse_qs, urlparse

from twscrape.models import parse_tweets, parse_trends, parse_users

CLASSIC = "%a %b %d %H:%M:%S +0000 %Y"   # "Tue Dec 10 07:00:30 +0000 2024": tweets and tweet authors
ISO = "%Y-%m-%dT%H:%M:%S.000000Z"        # /twitter/user/info


class UserNotFound(Exception):
    """twitterapi.io answers an unknown handle with HTTP 200 {"status": "error", "msg": "user not found"}."""


def classic(dt) -> str:
    return dt.astimezone(timezone.utc).strftime(CLASSIC) if dt else ""


def iso(dt) -> str:
    return dt.astimezone(timezone.utc).strftime(ISO) if dt else ""


def _indices(text: str, needle: str | None) -> list[int]:
    if not needle:
        return []
    i = text.find(needle)
    return [i, i + len(needle)] if i >= 0 else []


def user_info(u, created: str = "classic") -> dict:
    """twitterapi.io's UserInfo from a twscrape User. `created` is "classic" inside tweets and "iso" on /user/info,
    which is how twitterapi.io itself formats the two."""
    bio = u.rawDescription or ""
    links = [{"display_url": l.text or l.url, "expanded_url": l.url, "url": l.tcourl or l.url, "indices": _indices(bio, l.tcourl or l.text)}
             for l in (u.descriptionLinks or [])]
    return {
        "type": "user", "userName": u.username, "url": u.url or f"https://x.com/{u.username}", "id": u.id_str, "name": u.displayname,
        "isBlueVerified": bool(u.blue), "verifiedType": u.blueType or "", "profilePicture": u.profileImageUrl or "",
        "coverPicture": u.profileBannerUrl or "", "description": bio, "location": u.location or "",
        "followers": u.followersCount or 0, "following": u.friendsCount or 0, "canDm": False,
        "createdAt": classic(u.created) if created == "classic" else iso(u.created),
        "favouritesCount": u.favouritesCount or 0, "hasCustomTimelines": False, "isTranslator": False,
        "mediaCount": u.mediaCount or 0, "statusesCount": u.statusesCount or 0, "withheldInCountries": [],
        "affiliatesHighlightedLabel": {}, "possiblySensitive": False, "pinnedTweetIds": [str(x) for x in (u.pinnedIds or [])],
        "isAutomated": False, "automatedBy": "", "unavailable": False, "message": "", "unavailableReason": "",
        "profile_bio": {"description": bio, "entities": {"description": {"urls": links}, "url": {"urls": []}}},
        # not in twitterapi.io's object; cheap and useful
        "protected": bool(u.protected), "listedCount": u.listedCount or 0,
    }


def unavailable_user(handle: str, status: str) -> dict:
    """What twitterapi.io puts in `data` for a suspended or otherwise withheld account."""
    reason = "suspended" if status == "suspended" else "unavailable"
    msg = "This account has been suspended." if status == "suspended" else "This account is unavailable."
    return {"type": "user", "userName": handle, "unavailable": True, "unavailableReason": reason, "message": msg}


def _media(t) -> list[dict]:
    m = t.media
    if not m:
        return []
    out = [{"type": "photo", "media_url_https": p.url, "url": p.url} for p in (m.photos or [])]
    out += [{"type": "video", "media_url_https": v.thumbnailUrl, "url": v.thumbnailUrl, "duration_millis": v.duration,
             "video_info": {"variants": [{"content_type": x.contentType, "bitrate": x.bitrate, "url": x.url} for x in (v.variants or [])]}}
            for v in (m.videos or [])]
    out += [{"type": "animated_gif", "media_url_https": a.thumbnailUrl, "url": a.thumbnailUrl,
             "video_info": {"variants": [{"content_type": "video/mp4", "bitrate": 0, "url": a.videoUrl}]}}
            for a in (m.animated or []) if a]
    return out


def entities(t, text: str) -> dict:
    return {
        "hashtags": [{"text": h, "indices": _indices(text, "#" + h)} for h in (t.hashtags or [])],
        "symbols": [{"text": c, "indices": _indices(text, "$" + c)} for c in (t.cashtags or [])],
        "urls": [{"url": l.tcourl or l.url, "expanded_url": l.url, "display_url": l.text or l.url, "indices": _indices(text, l.tcourl)}
                 for l in (t.links or [])],
        "user_mentions": [{"id_str": m.id_str, "name": m.displayname, "screen_name": m.username, "indices": _indices(text, "@" + m.username)}
                          for m in (t.mentionedUsers or [])],
    }


def tweet(t, depth: int = 0) -> dict:
    """twitterapi.io's Tweet from a twscrape Tweet. A quoted or retweeted post is carried one level deep, as there."""
    text = html.unescape(t.rawContent or "")
    reply_user = t.inReplyToUser
    d = {
        "type": "tweet", "id": t.id_str, "url": t.url, "twitterUrl": t.url, "text": text, "source": t.sourceLabel or "",
        "retweetCount": t.retweetCount or 0, "replyCount": t.replyCount or 0, "likeCount": t.likeCount or 0,
        "quoteCount": t.quoteCount or 0, "viewCount": t.viewCount or 0, "createdAt": classic(t.date), "lang": t.lang or "",
        "bookmarkCount": t.bookmarkedCount or 0, "isReply": bool(t.inReplyToTweetId), "inReplyToId": t.inReplyToTweetIdStr or "",
        "conversationId": t.conversationIdStr or "", "displayTextRange": list(t.displayTextRange or [0, len(text)]),
        "inReplyToUserId": reply_user.id_str if reply_user else "",
        "inReplyToUsername": (reply_user.username if reply_user else t.inReplyToScreenName) or "",
        "author": user_info(t.user), "entities": entities(t, text), "extendedEntities": {"media": _media(t)},
        "quoted_tweet": None, "retweeted_tweet": None, "isLimitedReply": False,
        "possiblySensitive": bool(t.possibly_sensitive), "isQuoteStatus": bool(t.isQuoteStatus),
    }
    if depth == 0:
        d["quoted_tweet"] = tweet(t.quotedTweet, 1) if t.quotedTweet else None
        d["retweeted_tweet"] = tweet(t.retweetedTweet, 1) if t.retweetedTweet else None
    return d


def trend(tr) -> dict:
    """twitterapi.io wraps each trend: {"trend": {"name", "target": {"query"}, "rank"}}. The query comes out of X's
    trend link (twitter://search/?query=...)."""
    q = None
    try:
        q = (parse_qs(urlparse(tr.trend_url.url).query).get("query") or [None])[0]
    except Exception:  # noqa: BLE001
        pass
    meta = getattr(tr, "trend_metadata", None)
    return {"trend": {"name": tr.name, "target": {"query": q or tr.name}, "rank": tr.rank,
                      "domain_context": getattr(meta, "domain_context", None),
                      "meta_description": getattr(meta, "meta_description", None)}}


def about(a) -> dict:
    return {"screen_name": a.screen_name, "name": a.name, "id": str(a.rest_id) if a.rest_id else "",
            "account_based_in": a.account_based_in, "location_accurate": a.location_accurate,
            "affiliate_username": a.affiliate_username, "source": a.source, "username_changes": a.username_changes,
            "username_last_changed_at": a.username_last_changed_at, "is_identity_verified": a.is_identity_verified,
            "verified_since_msec": a.verified_since_msec}


def community(c) -> dict:
    return {"id": c.id_str, "name": c.name, "description": c.description, "memberCount": c.memberCount,
            "moderatorCount": c.moderatorCount, "topicName": c.topicName, "isNsfw": c.isNsfw,
            "rules": [{"id": r.id_str, "name": r.name, "description": r.description} for r in (c.rules or [])]}


# ---------------------------------------------------------------- envelopes
def ok(**fields) -> dict:
    return {**fields, "status": "success", "msg": "", "code": 0}


def page_of(key: str, items: list, cursor: str | None) -> dict:
    """One page the way twitterapi.io returns one: the items under `key`, then has_next_page / next_cursor."""
    return ok(**{key: items, "has_next_page": bool(cursor), "next_cursor": cursor or ""})


def error(msg: str) -> dict:
    return {"status": "error", "msg": msg, "code": 1}


# ---------------------------------------------------------------- one page from a twscrape raw generator
async def page(gen, parse, cursor_type: str = "Bottom") -> tuple[list, str | None]:
    """The first page of a twscrape *_raw generator: (parsed items, the cursor of the next page). The generator is closed
    after that page, so the call costs one X request. twscrape skips up to three empty pages on its own (a timeline
    whose first page is only promoted entries), which can make it two or three; rare.

    `parse` is one of twscrape's parse_* functions, or anything that takes the reply's JSON and returns an iterable."""
    from . import engine
    async with aclosing(gen) as g:
        async for rep in g:
            obj = rep.json()
            return list(parse(obj)), engine.api._get_cursor(obj, cursor_type)
    return [], None


def with_cursor(cursor: str | None, **kv) -> dict:
    """twscrape's kv for a page: the cursor only when the client sent one (an empty string is the first page)."""
    return {**kv, **({"cursor": cursor} if cursor else {})}


tweets_page = (lambda gen, cursor_type="Bottom": page(gen, parse_tweets, cursor_type))
users_page = (lambda gen, cursor_type="Bottom": page(gen, parse_users, cursor_type))
trends_page = (lambda gen: page(gen, parse_trends))
