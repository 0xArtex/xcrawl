"""Private X lists, driven as one specific account.

twscrape's pool hands each request to whichever account is free, which is right for reads anyone can
make. A private list can only be read and edited by its owner, so this module talks to X as a named
account: signed requests (x-client-transaction-id) through that account's own proxy, with the
rate-limit window tracked from X's own response headers.
"""
import asyncio
import json
import logging
import re
import time
from urllib.parse import urlparse

from twscrape.api import GQL_FEATURES, GQL_URL
from twscrape.models import parse_tweets
from twscrape.queue_client import XClIdGenStore

from . import ops
from .engine import tweet_dict

log = logging.getLogger("xcrawl.lists")
MISSING_RE = re.compile(r"The following features cannot be null: ([^;]+)")


def parse_missing_features(msg: str) -> list[str]:
    """X names the feature flags it wants in a (336) error: "...cannot be null: a, b"."""
    m = MISSING_RE.search(msg)
    return [x.strip() for x in m.group(1).split(",") if x.strip()] if m else []


ENTRY_RE = re.compile(r"tweet-(\d+)$")


def timeline_ids(j) -> set[str]:
    """Post ids of a timeline's own entries (list, Following feed): 'tweet-<id>' entries and the items of
    conversation modules. Promoted entries ('promoted-tweet-<id>') and cursors are not posts we track."""
    ids = set()

    def walk(o):
        if isinstance(o, dict):
            eid = o.get("entryId")
            if isinstance(eid, str) and not eid.startswith("promoted"):
                m = ENTRY_RE.search(eid)
                if m:
                    ids.add(m.group(1))
            for v in o.values():
                walk(v)
        elif isinstance(o, list):
            for v in o:
                walk(v)
    walk(j)
    return ids


def bottom_cursor(j) -> str | None:
    """X's cursor for the page after this one (cursorType Bottom), or None."""
    if isinstance(j, dict):
        if j.get("cursorType") == "Bottom" and isinstance(j.get("value"), str):
            return j["value"]
        j = list(j.values())
    if isinstance(j, list):
        for v in j:
            if (c := bottom_cursor(v)) is not None:
                return c
    return None


def pinned_ids(j) -> set[str]:
    """Post ids of a profile timeline's pinned entry (TimelinePinEntry): X puts the pinned post on the first page
    whatever its age."""
    ids = set()

    def walk(o):
        if isinstance(o, dict):
            if o.get("type") == "TimelinePinEntry":
                m = ENTRY_RE.search(str((o.get("entry") or {}).get("entryId") or ""))
                if m:
                    ids.add(m.group(1))
            for v in o.values():
                walk(v)
        elif isinstance(o, list):
            for v in o:
                walk(v)
    walk(j)
    return ids


# X error codes that mean the session itself is unusable: bad auth (32), suspended (64),
# locked for verification (326), logged out (89)
SESSION_DEAD = {32, 64, 89, 326}


class AccountGone(Exception):
    """X refused the session itself (logged out, locked, suspended). The account needs a human.
    A suspended account is not always refused: it can still log in and only fail its reads (http 404), which
    poller.Tracker.suspect finds out from its public profile (2026-11-18)."""


class NoSuchUser(Exception):
    """X has no timeline for this user id (UserUnavailable: suspended, deleted, or an id X cannot find)."""


class RateLimited(Exception):
    def __init__(self, reset_at: float):
        super().__init__(f"rate limited until {time.strftime('%H:%M:%S', time.localtime(reset_at))}")
        self.reset_at = reset_at


class Session:
    def __init__(self, acc):
        self.acc = acc
        self.username = acc.username
        self.clt = acc.make_client()
        self.limits: dict[str, tuple[int, int, float]] = {}  # op -> (remaining, limit, reset_at)

    async def close(self):
        await self.clt.aclose()

    async def _send(self, method: str, url: str, headers: dict | None = None, **kw):
        for attempt in range(3):
            gen = await XClIdGenStore.get(self.username, proxy=self.acc.proxy, cookies=self.acc.cookies, fresh=attempt > 0)
            hdr = {**(headers or {}), "x-client-transaction-id": gen.calc(method, urlparse(url).path)}
            rep = await self.clt.request(method, url, headers=hdr, **kw)
            if rep.status_code != 404:
                return rep
            await asyncio.sleep(1)  # a stale signing key reads as 404; regenerate and retry
        return rep

    async def gql(self, name: str, variables: dict, features: dict | None = None, mutation: bool = False, toggles: dict | None = None):
        feats = {**GQL_FEATURES, **(features or {})}
        for healed in (False, True):
            path = ops.op(name)
            url = f"{GQL_URL}/{path}"
            if mutation:
                body = {"variables": variables, "features": feats, "queryId": path.split("/")[0]}
                rep = await self._send("POST", url, json=body)
            else:
                params = {"variables": json.dumps(variables, separators=(",", ":")), "features": json.dumps(feats, separators=(",", ":"))}
                if toggles:
                    params["fieldToggles"] = json.dumps(toggles, separators=(",", ":"))
                rep = await self._send("GET", url, params=params)
            self._note_limit(name, rep)
            try:
                j = rep.json()
            except ValueError:
                # an empty or HTML body (a cut connection, a proxy error page) is not an X answer
                raise RuntimeError(f"{name} http {rep.status_code}: not JSON ({len(rep.text)} bytes) {rep.text[:80]!r}") from None
            errs = [f"({e.get('code', -1)}) {e.get('message', '')}" for e in (j.get("errors") or [])]
            missing = next((parse_missing_features(e) for e in errs if e.startswith("(336)")), None)
            if missing and not healed:
                feats.update(dict.fromkeys(missing, True))
                continue
            if rep.status_code == 429:
                raise RateLimited(self.limits.get(name, (0, 0, time.time() + 60))[2])
            if rep.status_code in (401, 403) or any(e.startswith(("(32)", "(326)", "(64)")) for e in errs):
                raise AccountGone(f"@{self.username}: http {rep.status_code} {'; '.join(errs)[:200]}")
            if rep.status_code >= 400:
                raise RuntimeError(f"{name} http {rep.status_code}: {'; '.join(errs) or rep.text[:200]}")
            if errs and not j.get("data"):
                raise RuntimeError(f"{name}: {'; '.join(errs)[:200]}")
            return rep, j
        raise RuntimeError(f"{name}: features still missing after one heal")

    def _note_limit(self, name, rep):
        try:
            self.limits[name] = (int(rep.headers["x-rate-limit-remaining"]), int(rep.headers["x-rate-limit-limit"]),
                                 float(rep.headers["x-rate-limit-reset"]))
        except (KeyError, ValueError, TypeError):
            pass

    # ------------------------------------------------------------ lists
    async def create_list(self, name: str, private: bool = True) -> str:
        _, j = await self.gql("CreateList", {"isPrivate": private, "name": name, "description": ""}, mutation=True)
        lid = (((j.get("data") or {}).get("list") or {}).get("id_str")) or ((j.get("data") or {}).get("list") or {}).get("rest_id")
        if not lid:
            raise RuntimeError(f"CreateList: no list id in {str(j)[:200]}")
        return str(lid)

    async def add_member(self, list_id: str, user_id: str):
        await self.gql("ListAddMember", {"listId": list_id, "userId": user_id}, mutation=True)

    async def remove_member(self, list_id: str, user_id: str):
        await self.gql("ListRemoveMember", {"listId": list_id, "userId": user_id}, mutation=True)

    async def latest(self, list_id: str, count: int = 20) -> list[dict]:
        rep, j = await self.gql("ListLatestTweetsTimeline", {"listId": list_id, "count": count},
                                toggles={"withArticleRichContentState": True})
        ids = timeline_ids(j)
        # parse_tweets yields every tweet object in the payload, quoted and retweeted originals
        # included; only the timeline's own entries are posts by list members
        return [tweet_dict(t) for t in parse_tweets(rep) if t.id_str in ids]

    async def rest(self, method: str, path: str, form: dict | None = None, params: dict | None = None, name: str | None = None):
        """X's v1.1/v2 REST endpoints, which the web app still uses for follows and notifications."""
        url = f"https://x.com/i/api/{path}"
        kw = {"params": params} if params else {}
        if form is not None:
            kw = {**kw, "data": form, "headers": {"content-type": "application/x-www-form-urlencoded"}}
        rep = await self._send(method, url, **kw)
        self._note_limit(name or path, rep)
        if rep.status_code == 429:
            raise RateLimited(self.limits.get(name or path, (0, 0, time.time() + 60))[2])
        try:
            j = rep.json()
        except ValueError:
            if rep.status_code == 401:
                raise AccountGone(f"@{self.username}: http 401") from None
            raise RuntimeError(f"{path} http {rep.status_code}: not JSON {rep.text[:80]!r}") from None
        codes = {e.get("code") for e in (j.get("errors") or [])} if isinstance(j, dict) else set()
        # 403 alone is not a dead account: X refuses a follow with 403 + 161 (daily follow limit) or
        # 162 (blocked by that user). Only these mean the session itself is gone.
        if rep.status_code == 401 or codes & SESSION_DEAD:
            raise AccountGone(f"@{self.username}: http {rep.status_code} {str(j)[:200]}")
        if rep.status_code >= 400:
            raise RuntimeError(f"{path} http {rep.status_code}: {str(j)[:200]}")
        return rep, j

    async def follow(self, user_id: str, notify: bool = False):
        await self.rest("POST", "1.1/friendships/create.json", form={"user_id": user_id, "include_profile_interstitial_type": "1", "skip_status": "1"})
        if notify:
            await self.rest("POST", "1.1/friendships/update.json", form={"id": user_id, "device": "true", "include_profile_interstitial_type": "1"})

    async def unfollow(self, user_id: str):
        await self.rest("POST", "1.1/friendships/destroy.json", form={"user_id": user_id, "skip_status": "1"})

    # ------------------------------------------------------------ feeds
    async def bell(self, count: int = 40) -> list[dict]:
        """Posts from accounts this burner follows with notifications on: X's own push stream."""
        from .legacy import parse_bell
        _, j = await self.rest("GET", "2/notifications/device_follow.json", name="bell",
                               params={"include_entities": "true", "tweet_mode": "extended", "count": str(count),
                                       "include_ext_is_blue_verified": "true"})
        return parse_bell(j)

    async def user_tweets(self, user_id: str, count: int = 20) -> list[dict]:
        """One account's own latest posts and reposts, read as this burner. A read: it needs no follow and no list, so
        it covers a tracked account that is on no burner's list and followed by none (poller.Tracker.find_unread).
        X answers 50 of these per account per 15 minutes."""
        # the live timeline feed's read: the request, the checks and the extraction it made before user_tweets_page
        # existed (fd674bd), and no more work (no cursor or pinned-post walk, no history.py checks)
        return (await self._user_tweets(user_id, None, count, strict=False))[2]

    async def _user_tweets(self, user_id: str, cursor: str | None, count: int, strict: bool):
        """The UserTweets read: (rep, j, the account's posts). strict (history.py): an answer that carries X's errors and
        no post, or no timeline at all, raises RuntimeError instead of reading as an empty page or as NoSuchUser: a
        partial answer ({"data": ..., "errors": [...]}, which gql returns) must not end a pull or mark an account gone."""
        v = {"userId": str(user_id), "count": count, "includePromotedContent": False,
             "withQuickPromoteEligibilityTweetFields": True, "withVoice": True, "withV2Timeline": True}
        if cursor:
            v["cursor"] = cursor
        rep, j = await self.gql("UserTweets", v)
        res = ((j.get("data") or {}).get("user") or {}).get("result") or {}
        errs = j.get("errors") if strict else None
        if res.get("__typename") != "User":  # 2026-11-24: {"data":{"user":{"result":{"__typename":"UserUnavailable"}}}}
            if errs:
                raise RuntimeError(f"UserTweets {user_id}: {res.get('__typename') or 'no result'}, with errors {str(errs)[:200]}")
            raise NoSuchUser(f"UserTweets {user_id}: {res.get('__typename') or 'no result'}")
        ids = timeline_ids(j)
        posts = [tweet_dict(t) for t in parse_tweets(rep) if t.id_str in ids]
        if strict:
            tl = res.get("timeline_v2") or res.get("timeline")
            tl = tl.get("timeline") if isinstance(tl, dict) else None
            if not (isinstance(tl, dict) and isinstance(tl.get("instructions"), list)):
                raise RuntimeError(f"UserTweets {user_id}: no timeline in X's answer {str(j)[:200]}")
            if errs and not posts:
                raise RuntimeError(f"UserTweets {user_id}: no post, and errors {str(errs)[:200]}")
        return rep, j, posts

    async def user_tweets_page(self, user_id: str, cursor: str | None = None, count: int = 20) -> tuple[list[dict], str | None, set[str]]:
        """One page of an account's timeline for history.py, the newest without a cursor (the request user_tweets makes)
        and older ones with X's Bottom cursor: (posts, the cursor of the page after it or None, the pinned post's id if
        this page carries it). Raises NoSuchUser when X has no timeline for the account, RuntimeError on an answer with
        X's errors and no post or with no timeline (strict, _user_tweets): only a clean answer with no post is an end."""
        _, j, posts = await self._user_tweets(user_id, cursor, count, strict=True)
        return posts, bottom_cursor(j), pinned_ids(j)

    async def following_feed(self, count: int = 40) -> list[dict]:
        """The 'Following' tab: posts of every account this burner follows, newest first."""
        rep, j = await self.gql("HomeLatestTimeline", {"count": count, "includePromotedContent": False,
                                                       "latestControlAvailable": True, "requestContext": "launch"})
        ids = timeline_ids(j)
        return [tweet_dict(t) for t in parse_tweets(rep) if t.id_str in ids]

    # ------------------------------------------------------------ who this burner follows
    async def me(self) -> str:
        if not getattr(self, "_me", None):
            _, j = await self.gql("UserByScreenName", {"screen_name": self.username, "withSafetyModeUserFields": True})
            self._me = j["data"]["user"]["result"]["rest_id"]
        return self._me

    async def follows(self) -> dict[str, bool]:
        """user_id -> notifications on, for everyone this burner follows, read from X itself."""
        out, cursor = {}, None
        for _ in range(60):  # 60 pages x ~50: far past any tracked set
            v = {"userId": await self.me(), "count": 100, "includePromotedContent": False}
            if cursor:
                v["cursor"] = cursor
            _, j = await self.gql("Following", v)
            got, cursor = 0, None

            def walk(o):
                nonlocal got, cursor
                if isinstance(o, dict):
                    if o.get("__typename") == "User" and o.get("rest_id"):
                        leg = o.get("legacy") or {}
                        if leg.get("following") is not False:
                            out[o["rest_id"]] = bool(leg.get("notifications"))
                            got += 1
                        return
                    if o.get("cursorType") == "Bottom":
                        cursor = o.get("value")
                    for x in o.values():
                        walk(x)
                elif isinstance(o, list):
                    for x in o:
                        walk(x)
            walk(j)
            if not got or not cursor:
                break
        return out

    def budget(self, name: str) -> tuple[int, int, float] | None:
        return self.limits.get(name)
