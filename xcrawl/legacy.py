"""Posts in X's v1.1/v2 REST format, which is what the bell (device_follow) stream speaks.

twscrape's parser expects GraphQL-era user objects and fails on these (no media_count), and the
posts carry no reply or quote counts. This builds the same dict as engine.tweet_dict from them.

The stream also cuts posts longer than ~280 characters: the visible text (display_text_range) ends
in an ellipsis. `truncated` is always false, so the ellipsis is the only tell. A CA at the end of a
long post would be lost, so such posts are marked and fetched in full afterwards.
"""
import email.utils
import html
from datetime import timezone

from .detect import detect
from .engine import best_mp4, snowflake_ms


def _visible(t: dict) -> str:
    text = t.get("full_text") or t.get("text") or ""
    a, b = (t.get("display_text_range") or [0, len(text)])[:2]
    # display_text_range counts code points; Python indexes code points too
    return text[a:b]


def is_cut(t: dict) -> bool:
    return _visible(t).rstrip().endswith("…")


def _links(t: dict) -> list[str]:
    return [u.get("expanded_url") for u in (t.get("entities") or {}).get("urls", []) if u.get("expanded_url")]


def _user(u: dict | None) -> dict:
    u = u or {}
    return {"id": u.get("id_str"), "handle": u.get("screen_name"), "name": u.get("name"),
            "avatar": u.get("profile_image_url_https"), "followers": u.get("followers_count"),
            "blue": bool(u.get("ext_is_blue_verified"))}


def _media(t: dict) -> list[dict]:
    """engine._media's shape: a video or gif whose object has video_info.variants also carries `video`, its best mp4."""
    out = []
    for m in ((t.get("extended_entities") or t.get("entities") or {}).get("media") or []):
        kind = {"photo": "photo", "video": "video", "animated_gif": "gif"}.get(m.get("type"), "photo")
        d = {"type": kind, "url" if kind == "photo" else "thumb": m.get("media_url_https")}
        if kind != "photo":
            vs = (m.get("video_info") or {}).get("variants") or []
            if url := best_mp4([(v.get("content_type"), v.get("bitrate"), v.get("url")) for v in vs if isinstance(v, dict)]):
                d["video"] = url
        out.append(d)
    return out


def _created_iso(t: dict) -> str:
    return email.utils.parsedate_to_datetime(t["created_at"]).astimezone(timezone.utc).isoformat()


def _text(t: dict) -> str:
    # X sends & < > as entities. display_text_range counts the encoded text (checked on a live post:
    # its end lands before the trailing media link in full_text, not in the decoded string), so cut
    # first, then decode.
    return html.unescape(_visible(t))


def tweet_dict(t: dict, g: dict, depth: int = 0) -> dict:
    """t: one entry of globalObjects.tweets; g: globalObjects (tweets + users by id)."""
    tweets, users = g.get("tweets") or {}, g.get("users") or {}
    rt = tweets.get(t.get("retweeted_status_id_str") or "")
    qt = tweets.get(t.get("quoted_status_id_str") or "")
    kind = "retweet" if rt else "reply" if t.get("in_reply_to_status_id_str") else "quote" if t.get("is_quote_status") else "post"
    user = _user(users.get(t.get("user_id_str")))
    d = {
        "id": t["id_str"], "url": f"https://x.com/{user['handle']}/status/{t['id_str']}", "kind": kind,
        "created_at": _created_iso(t), "created_ms": snowflake_ms(t["id_str"]),
        "author": user, "text": _text(t), "lang": t.get("lang"), "links": _links(t), "media": _media(t),
        "reply_to": {"id": t.get("in_reply_to_status_id_str"), "handle": t.get("in_reply_to_screen_name")} if t.get("in_reply_to_status_id_str") else None,
        "metrics": {"replies": t.get("reply_count"), "reposts": t.get("retweet_count"), "likes": t.get("favorite_count"),
                    "quotes": t.get("quote_count"), "views": None},
        "cut": is_cut(t),
    }
    if depth == 0:
        d["quoted"] = tweet_dict(qt, g, 1) if qt else None
        d["retweeted"] = tweet_dict(rt, g, 1) if rt else None
        src = rt or t
        d["detect"] = detect(_text(src), _links(src), _text(qt) if qt else None, _links(qt) if qt else (),
                             [s.get("text") for s in (src.get("entities") or {}).get("symbols", [])])
        d["cut"] = is_cut(src) or bool(qt and is_cut(qt))
    return d


def parse_bell(j: dict) -> list[dict]:
    """Every post in a device_follow reply, retweet/quote originals nested rather than listed."""
    g = j.get("globalObjects") or {}
    tweets = g.get("tweets") or {}
    nested = {t.get("retweeted_status_id_str") for t in tweets.values()} | {t.get("quoted_status_id_str") for t in tweets.values()}
    return [tweet_dict(t, g) for tid, t in tweets.items() if tid not in nested]
