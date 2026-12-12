import asyncio
import time
from types import SimpleNamespace as V

import httpx
import pytest

from xcrawl import config, engine, follows, history, media, poller, server, store, xlists
from xcrawl.xlists import AccountGone, NoSuchUser, RateLimited

DAY = 86_400_000
UID, OTHER = "4242", "777"
PHOTO = "https://pbs.twimg.com/media/GaBc123.jpg"


@pytest.fixture
async def db(tmp_path):
    await store.open_db(str(tmp_path / "x.db"))
    yield store.db
    await store.db.close()


@pytest.fixture(autouse=True)
def settings(monkeypatch):
    monkeypatch.setattr(config, "HISTORY_ON", True)
    monkeypatch.setattr(config, "HISTORY_PAGES", 40)
    monkeypatch.setattr(config, "HISTORY_DAYS", 365.0)
    monkeypatch.setattr(config, "HISTORY_GAP_S", 30.0)
    monkeypatch.setattr(config, "MEDIA_ON", True)
    monkeypatch.setattr(media, "saver", media.Saver())   # never started: what is queued stays in the queue
    monkeypatch.setattr(engine.api, "pool", FakePool())


def post(pid, age_ms, uid=UID, handle="caller", kind="post", ca=False, media_=()):
    return {"id": pid, "url": f"https://x.com/{handle}/status/{pid}", "kind": kind, "created_ms": store.now_ms() - age_ms,
            "author": {"id": uid, "handle": handle, "name": "Caller", "avatar": None}, "text": "gm", "links": [],
            "media": list(media_), "quoted": None, "retweeted": None,
            "detect": {"cas": [{"address": "x"}] if ca else [], "tickers": [], "has_ca": ca, "has_ticker": False}}


class FakePool:
    def __init__(self):
        self.inactive = []

    async def set_active(self, name, on):
        self.inactive.append(name)

    async def get_all(self):
        return [V(active=True, username="burner1")]

    async def stats(self):
        return {}


class PageSession:
    """Session.user_tweets_page as X answers it: pages[(user id, cursor)] = (posts, next cursor, pinned ids), or an
    exception it raises. Every ask lands in `asked`; budget() is what X's headers last said."""

    def __init__(self, pages, asked=None, limits=None):
        self.pages, self.asked, self.limits, self.closed = pages, asked if asked is not None else [], limits or {}, 0

    async def user_tweets_page(self, uid, cursor=None, count=20):
        self.asked.append((uid, cursor))
        a = self.pages[(uid, cursor)]
        if isinstance(a, Exception):
            raise a
        posts, nxt, pinned = a
        return [dict(p) for p in posts], nxt, set(pinned)

    def budget(self, name):
        return self.limits.get(name)

    async def close(self):
        self.closed += 1


def burner(name, session):
    b = poller.Burner.__new__(poller.Burner)
    b.username, b.session, b.follow_task, b.list_id = name, session, None, f"list-{name}"
    b.x_state, b.x_state_at, b.skip, b.follow_pause_until = {}, 0.0, {}, 0.0
    b.busy, b.next_ok, b.paused_until = set(), {}, {}
    b.reads, b.errors = {f: 0 for f in poller.FEEDS}, {f: 0 for f in poller.FEEDS}
    b.last_error, b.last_ok, b.last_error_at = None, time.time(), 0.0   # a good live read just now
    b.streak, b.checked_at, b.check_gap = 0, 0.0, config.SUSPECT_GAP_S
    b.quiet_until, b.list_skip = 0.0, {}
    return b


class Clock:
    def __init__(self):
        self.t = float(int(time.time()))   # whole seconds: the gaps below add up exactly

    def __call__(self):
        return self.t


def setup(pages, names=("a", "b")):
    sess = PageSession(pages)
    t = poller.Tracker()
    t.burners = {n: burner(n, sess) for n in names}
    clock = Clock()
    return t, history.History(t, clock=clock), sess, clock


async def steps(h, clock, n, gap=30):
    for _ in range(n):
        await h.step()
        clock.t += gap


def untouched(b) -> bool:
    """None of the burner's live counters moved: /health's failing, blind_s and the suspect check read these."""
    zero = {f: 0 for f in poller.FEEDS}
    return b.reads == zero and b.errors == zero and b.streak == 0 and b.last_error is None and b.last_error_at == 0.0


# ---------------------------------------------------------------- reading X's answer
def gql_user(uid, handle):
    return {"__typename": "User", "rest_id": uid,
            "legacy": {"screen_name": handle, "name": handle.title(), "created_at": "Mon Jan 01 00:00:00 +0000 2024"}}


def gql_tweet(tid, uid, handle, rt=None, reply_to=None):
    legacy = {"full_text": f"post {tid}", "created_at": "Mon Dec 01 12:00:00 +0000 2025", "lang": "en", "user_id_str": uid,
              "conversation_id_str": reply_to or tid, "reply_count": 0, "retweet_count": 0, "favorite_count": 0,
              "quote_count": 0, "entities": {}}
    if rt:
        legacy["retweeted_status_result"] = {"result": rt}
    if reply_to:
        legacy.update(in_reply_to_status_id_str=reply_to, in_reply_to_user_id_str=uid, in_reply_to_screen_name=handle)
    return {"__typename": "Tweet", "rest_id": tid, "core": {"user_results": {"result": gql_user(uid, handle)}}, "legacy": legacy}


def item(t):
    return {"itemType": "TimelineTweet", "__typename": "TimelineTweet", "tweet_results": {"result": t}}


def entry(eid, t):
    return {"entryId": eid, "content": {"entryType": "TimelineTimelineItem", "__typename": "TimelineTimelineItem", "itemContent": item(t)}}


def user_tweets_payload(bottom="CUR-2"):
    """A first page of UserTweets as X shapes it: the pinned post apart, a post, a retweet of another account's post, a
    thread the account continued (a conversation module), a promoted post, the Top and Bottom cursors."""
    mod = {"entryId": "profile-conversation-400", "content": {
        "entryType": "TimelineTimelineModule", "__typename": "TimelineTimelineModule",
        "items": [{"entryId": "profile-conversation-400-tweet-401", "item": {"itemContent": item(gql_tweet("401", UID, "caller"))}},
                  {"entryId": "profile-conversation-400-tweet-402", "item": {"itemContent": item(gql_tweet("402", UID, "caller", reply_to="401"))}}]}}
    entries = [entry("tweet-200", gql_tweet("200", UID, "caller")),
               entry("tweet-300", gql_tweet("300", UID, "caller", rt=gql_tweet("301", OTHER, "other"))),
               mod,
               entry("promoted-tweet-500", gql_tweet("500", "9", "advertiser")),
               {"entryId": "cursor-top-1", "content": {"entryType": "TimelineTimelineCursor", "value": "CUR-0", "cursorType": "Top"}}]
    if bottom:
        entries.append({"entryId": "cursor-bottom-1", "content": {"entryType": "TimelineTimelineCursor", "value": bottom, "cursorType": "Bottom"}})
    pin = {"type": "TimelinePinEntry", "entry": {**entry("tweet-100", gql_tweet("100", UID, "caller")), "sortIndex": "1"}}
    pin["entry"]["content"]["itemContent"]["socialContext"] = {"type": "TimelineGeneralContext", "contextType": "Pin", "text": "Pinned"}
    return {"data": {"user": {"result": {"__typename": "User", "timeline": {"timeline": {"instructions": [
        {"type": "TimelineClearCache"}, pin, {"type": "TimelineAddEntries", "entries": entries}]}}}}}}


async def test_a_page_of_user_tweets_has_the_accounts_posts_the_next_cursor_and_the_pinned_post():
    s = xlists.Session.__new__(xlists.Session)
    s.username, s.limits, calls, answer = "a", {}, [], {"j": user_tweets_payload()}

    async def gql(name, variables, **kw):
        calls.append((name, dict(variables)))
        return answer["j"], answer["j"]
    s.gql = gql
    posts, cursor, pinned = await s.user_tweets_page(UID)
    by = {p["id"]: p for p in posts}
    assert sorted(by) == ["100", "200", "300", "401", "402"]           # no retweeted original apart, no promoted post
    assert by["300"]["kind"] == "retweet" and by["300"]["author"]["id"] == UID and by["300"]["retweeted"]["id"] == "301"
    assert by["402"]["kind"] == "reply" and {p["author"]["id"] for p in posts} == {UID}
    assert cursor == "CUR-2" and pinned == {"100"}
    first = calls[0][1]
    await s.user_tweets_page(UID, "CUR-2")
    assert calls[1][1] == {**first, "cursor": "CUR-2"}                  # the same request with X's cursor
    assert sorted(p["id"] for p in await s.user_tweets(UID)) == sorted(by)
    assert calls[2] == ("UserTweets", first)                            # user_tweets: the very request it always made
    answer["j"] = user_tweets_payload(bottom=None)
    assert (await s.user_tweets_page(UID))[1] is None
    answer["j"] = {"data": {"user": {"result": {"__typename": "UserUnavailable"}}}}
    with pytest.raises(NoSuchUser):
        await s.user_tweets_page(UID, "CUR-2")


def session_answering(j):
    s = xlists.Session.__new__(xlists.Session)
    s.username, s.limits = "a", {}

    async def gql(name, variables, **kw):
        return j, j
    s.gql = gql
    return s


def timeline(entries, key="timeline"):
    return {"__typename": "User", key: {"timeline": {"instructions": [{"type": "TimelineAddEntries", "entries": entries}]}}}


CURSORS = [{"entryId": "cursor-top-9", "content": {"entryType": "TimelineTimelineCursor", "value": "CUR-8", "cursorType": "Top"}},
           {"entryId": "cursor-bottom-9", "content": {"entryType": "TimelineTimelineCursor", "value": "CUR-9", "cursorType": "Bottom"}}]
TIMEOUT = [{"message": "Timeout: Unspecified", "code": 29, "path": ["user", "result", "timeline"]}]


async def test_only_a_clean_answer_with_no_post_is_an_end_and_the_live_read_answers_as_it_always_did():
    """gql returns X's partial answers ({"data": ..., "errors": [...]}). For history.py such an answer with no post, or
    with no timeline, is a failed read (RuntimeError: the pull keeps its cursor), never the end of the timeline and never
    an account X has no timeline for. The live timeline feed's user_tweets answers each one as fd674bd did."""
    end = {"data": {"user": {"result": timeline(CURSORS)}}}                                  # X's real end: cursors only
    assert await session_answering(end).user_tweets_page(UID, "CUR-2") == ([], "CUR-9", set())
    v2 = {"data": {"user": {"result": timeline(CURSORS, key="timeline_v2")}}}                # the older shape
    assert await session_answering(v2).user_tweets_page(UID, "CUR-2") == ([], "CUR-9", set())
    for j in ({"data": {"user": {"result": timeline([])}}, "errors": TIMEOUT},                # errors and no post
              {"data": {"user": {"result": timeline(CURSORS)}}, "errors": TIMEOUT},
              {"data": {"user": {"result": {"__typename": "User"}}}},                          # no timeline at all
              {"data": {"user": {"result": {"__typename": "User", "timeline": None}}}},
              {"data": {"user": {"result": None}}, "errors": TIMEOUT},                         # no user, with errors
              {"data": {"user": {}}, "errors": TIMEOUT}):
        with pytest.raises(RuntimeError):
            await session_answering(j).user_tweets_page(UID, "CUR-2")
        if j["data"]["user"].get("result"):                                                     # the live read: as before
            assert await session_answering(j).user_tweets(UID) == []
        else:
            with pytest.raises(NoSuchUser):
                await session_answering(j).user_tweets(UID)
    # errors beside posts (a retweet of a suspended account's post, say): the posts are a page like any other
    partial = user_tweets_payload()
    partial["errors"] = [{"message": "Authorization: Denied by access control", "code": 37}]
    posts, cursor, pinned = await session_answering(partial).user_tweets_page(UID)
    assert len(posts) == 5 and cursor == "CUR-2" and pinned == {"100"}
    with pytest.raises(NoSuchUser):                                                             # X's own verdict stands
        await session_answering({"data": {"user": {"result": {"__typename": "UserUnavailable"}}}}).user_tweets_page(UID)


async def test_the_live_read_does_no_history_work(monkeypatch):
    """user_tweets (the timeline feed) walks no cursor and no pinned post: its work is what it was before history.py."""
    def boom(j):
        raise AssertionError("not on the live path")
    monkeypatch.setattr(xlists, "bottom_cursor", boom)
    monkeypatch.setattr(xlists, "pinned_ids", boom)
    assert sorted(p["id"] for p in await session_answering(user_tweets_payload()).user_tweets(UID)) == ["100", "200", "300", "401", "402"]


# ---------------------------------------------------------------- a pull
async def test_a_pull_walks_back_page_by_page_stores_quietly_and_ends_with_the_timeline(db):
    pages = {(UID, None): ([post("10", 10 * 60_000, ca=True, media_=[{"type": "photo", "url": PHOTO}]), post("9", 2 * DAY),
                            post("8", 60_000)], "c1", set()),                   # 8 is a minute old: the live feeds' to alert
             (UID, "c1"): ([post("7", 3 * DAY), post("6", 3 * DAY, uid=OTHER, handle="other")], "c2", set()),
             (UID, "c2"): ([], "c3", set())}                                    # X's cursor goes on, the posts do not
    t, h, sess, clock = setup(pages)
    await store.track("caller", UID, "Caller", None)
    known = post("9", 2 * DAY)
    known["seen_ms"] = known["created_ms"] + 2000
    await store.save_post(known)                                                # recorded live before
    q = poller.hub.subscribe()
    try:
        assert await store.history_backlog() == 1
        await steps(h, clock, 4)
        assert q.empty()                                                        # nothing at all went out on /stream
    finally:
        poller.hub.unsubscribe(q)
    assert sess.asked == [(UID, None), (UID, "c1"), (UID, "c2")]
    row = await store.history_row(UID)
    assert (row["status"], row["why"], row["pages"], row["posts_new"]) == ("done", "end", 3, 2)
    assert row["oldest_ms"] == pages[(UID, "c1")][0][0]["created_ms"]
    assert (await store.get_post("10"))["via"] == "history" and "via" not in await store.get_post("9")   # kept as stored
    assert await store.get_post("8") is None and await store.get_post("6") is None
    seen = {tuple(r) for r in await (await store.db.execute("SELECT post_id, feed FROM sightings")).fetchall()}
    assert seen == {("10", "history"), ("9", "history"), ("7", "history")}
    assert media.saver.prio == {"10": media.LOW}                                # behind every new post's
    assert all(untouched(b) for b in t.burners.values()) and t.reads == 0 and t.last_ok == 0.0
    st = await h.status()
    assert st == {"on": True, "queued": 0, "running": None, "done": 1, "gone": 0, "pages_last_hour": 3, "posts_new_total": 2,
                  "paused": None}


async def test_a_pull_stops_at_the_page_cap_and_at_old_posts_but_not_at_an_old_pinned_post_or_thread(db, monkeypatch):
    monkeypatch.setattr(config, "HISTORY_PAGES", 3)
    B = "5151"
    pages = {(UID, None): ([post("a1", DAY)], "a2", set()), (UID, "a2"): ([post("a2", 2 * DAY)], "a3", set()),
             (UID, "a3"): ([post("a3", 3 * DAY)], "a4", set()),
             # the pinned post is three years old, and an old thread the account continued yesterday: neither ends it
             (B, None): ([post("p", 1100 * DAY, uid=B), post("b1", DAY, uid=B), post("b2", 2 * DAY, uid=B),
                          post("root", 1000 * DAY, uid=B)], "b2", {"p"}),
             (B, "b2"): ([post("b3", 400 * DAY, uid=B), post("b4", 401 * DAY, uid=B), post("b5", 10 * DAY, uid=B)], "b3", set())}
    t, h, sess, clock = setup(pages)
    await store.track("caller", UID, "Caller", None)
    await store.track("second", B, "Second", None)
    await h.added(UID, "caller")
    await h.added(B, "second")
    await steps(h, clock, 6)
    assert sess.asked == [(UID, None), (UID, "a2"), (UID, "a3"), (B, None), (B, "b2")]
    a, b = await store.history_row(UID), await store.history_row(B)
    assert (a["status"], a["why"], a["pages"], a["cursor"]) == ("done", "pages", 3, "a4")
    assert (b["status"], b["why"], b["pages"], b["posts_new"]) == ("done", "age", 2, 7)    # that page's posts are stored
    assert await store.get_post("b4") is not None and await store.get_post("p") is not None
    assert b["oldest_ms"] == pages[(B, None)][0][3]["created_ms"]                           # the old thread's start; never the pinned


async def test_a_restart_goes_on_from_the_stored_cursor(db):
    pages = {(UID, None): ([post("10", DAY)], "c1", set()), (UID, "c1"): ([post("9", 2 * DAY)], "c2", set()),
             (UID, "c2"): ([post("8", 3 * DAY)], None, set())}
    t, h, sess, clock = setup(pages)
    await store.track("caller", UID, "Caller", None)
    await store.history_backlog()
    await h.step()
    row = await store.history_row(UID)
    assert (row["status"], row["cursor"], row["pages"]) == ("running", "c1", 1)
    # the process stops here; at the next start the pull is queued again where it was, and nothing new is queued
    assert await store.history_backlog() == 0 and (await store.history_row(UID))["status"] == "queued"
    h2 = history.History(t, clock=clock)
    await steps(h2, clock, 3)
    assert sess.asked == [(UID, None), (UID, "c1"), (UID, "c2")]
    row = await store.history_row(UID)
    assert (row["status"], row["why"], row["pages"], row["posts_new"]) == ("done", "end", 3, 3)


# ---------------------------------------------------------------- the queue
async def test_start_up_queues_posts_accounts_with_no_row_oldest_added_first_and_an_add_goes_first(db, monkeypatch):
    for handle, uid, kw in (("old", "1", {}), ("new", "2", {}), ("followsonly", "3", {"posts": False, "follows": True}),
                            ("pulled", "4", {}), ("noid", None, {})):
        await store.track(handle, uid, handle, None, **kw)
    for handle, at in (("old", 1000), ("new", 3000), ("pulled", 500)):
        await store.db.execute("UPDATE tracked SET added_at = ? WHERE handle = ?", (at, handle))
    await store.history_queue("4", "pulled", prio=1)
    await store.history_set("4", status="done", why="end")
    assert await store.history_backlog() == 2
    assert [(r["handle"], r["status"]) for r in await store.history_rows()] == [("old", "queued"), ("new", "queued"), ("pulled", "done")]
    await store.history_start("1")                                     # "old" is being pulled
    await store.track("fresh", "9", "fresh", None)
    w = history.History(poller.Tracker())
    await w.added("9", "fresh")
    assert (await store.history_next())["user_id"] == "9"              # first in line, ahead of the one running
    assert [r["handle"] for r in await store.history_rows()] == ["old", "fresh", "new", "pulled"]
    await store.history_start("9")
    assert [(r["handle"], r["status"]) for r in await store.history_rows()][:3] == [("fresh", "running"), ("old", "queued"), ("new", "queued")]
    await store.untrack("new")                                         # untracked: its pull stops, its row stays
    assert await store.history_sweep() == 1
    assert (await store.history_row("2"))["status"] == "off" and (await store.history_row("2"))["why"] == "untracked"
    monkeypatch.setattr(config, "HISTORY_ON", False)
    await store.track("later", "10", "later", None)
    await w.added("10", "later")
    assert await store.history_row("10") is None


async def test_the_add_and_patch_routes_queue_an_account_only_when_its_posts_lane_turns_on(db, monkeypatch):
    monkeypatch.setattr(config, "TOKEN", "owner-token")

    async def fake_profile(handle, fresh=False):
        return {"status": "live", "profile": {"id": {"alpha": "11", "beta": "12"}[handle], "name": handle, "avatar": None},
                "fetched_at": 0, "cached": True}
    monkeypatch.setattr(engine, "cached_profile", fake_profile)
    h = {"X-API-Key": "owner-token"}
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=server.app), base_url="http://xcrawl") as c:
        assert (await c.post("/tracked", json={"handles": ["alpha"]}, headers=h)).json() == [{"handle": "alpha", "ok": True}]
        row = await store.history_row("11")
        assert (row["status"], row["prio"]) == ("queued", 0)
        await store.history_set("11", status="done", why="end", pages=7)
        await c.post("/tracked", json={"handles": ["alpha"], "tags": ["x"]}, headers=h)          # already tracked: left alone
        await c.post("/tracked", json={"handles": ["beta"], "posts": False, "follows": True}, headers=h)
        await c.patch("/tracked/beta", json={"follows": False}, headers=h)
        assert (await store.history_row("11"))["status"] == "done" and await store.history_row("12") is None
        await c.patch("/tracked/beta", json={"posts": True}, headers=h)
        assert (await store.history_row("12"))["status"] == "queued"
        rows = (await c.get("/history", headers=h)).json()
        assert [(r["id"], r["handle"], r["status"]) for r in rows] == [("12", "beta", "queued"), ("11", "alpha", "done")]
        assert set(rows[0]) == {"id", "handle", "status", "pages", "posts_new", "oldest_ms", "why", "at_ms"}
        await asyncio.sleep(0.01)                                                              # a later queued_ms than beta's
        r = (await c.post("/history/@Alpha", headers=h)).json()                                # a manual re-pull: from the start
        assert (r["on"], r["status"], r["pages"], r["why"]) == (True, "queued", 0, None)
        assert (await store.history_next())["user_id"] == "12"                                 # behind the one asked before
        assert (await c.post("/history/nobody", headers=h)).status_code == 404
        await c.patch("/tracked/alpha", json={"posts": False}, headers=h)
        assert (await c.post("/history/alpha", headers=h)).status_code == 409
        assert (await c.get("/history")).status_code == 401 and (await c.post("/history/beta")).status_code == 401


# ---------------------------------------------------------------- pace and safety
async def test_no_second_page_inside_the_gap_across_the_whole_pool(db):
    pages = {(u, c): ([post(f"{u}-{c}", DAY, uid=u)], f"{c or 0}+", set()) for u in (UID, "5")
             for c in (None, "0+", "0++", "0+++", "0++++")}
    t, h, sess, clock = setup(pages)
    await store.track("caller", UID, "Caller", None)
    await store.track("five", "5", "Five", None)
    await store.history_backlog()
    assert await h.step() == 30 and len(sess.asked) == 1
    assert await h.step() == 30 and len(sess.asked) == 1                # another login is free: still nothing
    clock.t += 29
    assert await h.step() == 1 and len(sess.asked) == 1
    clock.t += 1
    await h.step()
    assert len(sess.asked) == 2
    waits = []

    async def fake_sleep(s):                                            # the worker's own loop sleeps out the gap
        waits.append(s)
        clock.t += s
        if len(waits) >= 3:
            raise asyncio.CancelledError
    h.sleep = fake_sleep
    with pytest.raises(asyncio.CancelledError):
        await h.run()                                                   # its first look is inside the gap: no read
    assert waits == [30, 30, 30] and len(sess.asked) == 4


async def test_the_login_with_the_most_usertweets_left_reads_and_no_low_busy_paused_failing_or_quiet_one(db):
    asked, pages = [], {(UID, None): ([post("1", DAY)], "c1", set()), (UID, "c1"): ([post("2", DAY)], "c2", set())}
    now = time.time()

    def login(name, left, **kw):
        b = burner(name, PageSession(pages, asked, {"UserTweets": (left, 50, now + 600)} if left is not None else {}))
        for k, v in kw.items():
            setattr(b, k, v)
        return b
    bs = [login("low", 24), login("busy", 50, busy={"timeline"}), login("paused", 50, paused_until={"timeline": now + 60}),
          login("streak", 50, streak=1), login("quiet", 50, quiet_until=now + 3600), login("mid", 30), login("best", 40)]
    bs.append(login("unread", 50, last_ok=0.0))                         # no good live read since the start
    t = poller.Tracker()
    t.burners = {b.username: b for b in bs}
    clock = Clock()
    h = history.History(t, clock=clock)
    assert h.pick().username == "best"
    t.burners["best"].session.limits["UserTweets"] = (5, 50, now - 10)  # X's window was reset since: whole again
    t.burners["mid"].session.limits["UserTweets"] = (45, 50, now + 600)
    assert h.pick().username == "best"
    t.burners["best"].session.limits["UserTweets"] = (40, 50, now + 600)
    t.burners["fresh"] = login("fresh", None)                           # never read UserTweets: a whole window, as period() takes it
    assert h.pick().username == "fresh"
    for name in ("best", "mid", "fresh"):
        t.burners[name].session.limits["UserTweets"] = (24, 50, now + 600)
    assert h.pick() is None
    await store.track("caller", UID, "Caller", None)
    await store.history_backlog()
    await h.step()
    assert asked == [] and "half its UserTweets window" in h.paused
    t.burners["mid"].session.limits["UserTweets"] = (25, 50, now + 600)
    await h.step()
    assert asked == [(UID, None)] and h.paused is None and h.used_at == {"mid": clock.t}


async def test_a_hold_a_failing_burner_or_too_few_healthy_burners_stop_every_page(db, monkeypatch):
    pages = {(UID, c): ([post(f"p{c}", DAY)], f"{c or ''}+", set()) for c in (None, "+", "++", "+++")}
    t, h, sess, clock = setup(pages)
    await store.track("caller", UID, "Caller", None)
    await store.history_backlog()
    await store.log_loss("x", "@x: http 403 (326) locked")
    await steps(h, clock, 1)
    assert sess.asked == [] and "on hold" in h.paused and (await h.status())["paused"] == h.paused
    await store.kv_set("follows_released_at", str(time.time() + 1))   # python -m xcrawl follows resume
    await steps(h, clock, 1)
    assert len(sess.asked) == 1 and h.paused is None
    a = t.burners["a"]
    a.last_error_at = a.last_ok + 1                                     # a live read failed just now
    await steps(h, clock, 1)
    assert len(sess.asked) == 1 and h.paused == "1 tracker burners failing: @a"
    a.last_ok = a.last_error_at + 1
    del t.burners["b"]
    await steps(h, clock, 1)
    assert len(sess.asked) == 1 and h.paused == "1 healthy tracker burners, fewer than 2"
    t.burners["b"] = burner("b", sess)
    await steps(h, clock, 1)
    assert len(sess.asked) == 2


async def test_a_429_pauses_that_logins_timeline_feed_and_the_worker_until_xs_reset(db):
    reset = time.time() + 600
    pages = {(UID, None): RateLimited(reset)}
    t, h, sess, clock = setup(pages)
    await store.track("caller", UID, "Caller", None)
    await store.history_backlog()
    await h.step()
    a = t.burners["a"]
    assert a.paused_until == {"timeline": reset} and h.next_at == reset and "UserTweets limit" in h.paused
    assert a.errors["timeline"] == 0 and a.streak == 0 and a.last_error is None and a.last_error_at == 0.0
    row = await store.history_row(UID)
    assert (row["cursor"], row["pages"], row["status"]) == (None, 0, "running")
    clock.t = reset - 1
    await h.step()
    assert len(sess.asked) == 1
    pages[(UID, None)] = ([post("1", DAY)], None, set())
    clock.t = reset
    await h.step()                                                      # X's window is new: the page is read
    assert sess.asked == [(UID, None), (UID, None)] and (await store.history_row(UID))["status"] == "done"


async def test_an_account_x_has_no_timeline_for_is_gone_and_the_next_one_is_read(db):
    pages = {(UID, None): NoSuchUser("UserTweets 4242: UserUnavailable"), ("5", None): ([post("1", DAY, uid="5")], None, set())}
    t, h, sess, clock = setup(pages)
    await store.track("caller", UID, "Caller", None)
    await store.track("five", "5", "Five", None)
    await h.added(UID, "caller")
    await h.added("5", "five")
    await steps(h, clock, 2)
    row = await store.history_row(UID)
    assert (row["status"], row["why"]) == ("gone", "no timeline") and sess.asked == [(UID, None), ("5", None)]
    assert all(b.errors["timeline"] == 0 and b.streak == 0 for b in t.burners.values())
    assert (await h.status())["gone"] == 1


async def test_any_other_error_backs_off_from_a_minute_to_half_an_hour_keeps_the_cursor_and_stops_a_pull_after_five(db):
    pages = {(UID, None): ([post("1", DAY)], "c1", set()), (UID, "c1"): RuntimeError("UserTweets http 502: proxy error"),
             ("5", None): RuntimeError("UserTweets 5: no post, and errors [{'message': 'Timeout'}]")}
    t, h, sess, clock = setup(pages)
    await store.track("caller", UID, "Caller", None)
    await store.track("five", "5", "Five", None)
    await store.db.execute("UPDATE tracked SET added_at = CASE handle WHEN 'caller' THEN 1 ELSE 2 END")
    await store.db.commit()
    await store.history_backlog()
    await h.step()
    waits = []
    for _ in range(7):
        clock.t = h.next_at
        start = clock.t
        await h.step()
        waits.append(h.next_at - start)
    # one page failing five times in a row stops its pull, cursor kept, and the queue behind it moves; the waits go on
    # doubling across pulls up to half an hour
    assert waits == [60, 120, 240, 480, 960, 1800, 1800] and len(sess.asked) == 8
    assert sess.asked[1:] == [(UID, "c1")] * 5 + [("5", None)] * 2
    row = await store.history_row(UID)
    assert (row["status"], row["why"], row["cursor"], row["pages"]) == ("done", "error", "c1", 1)
    assert "failed (7 in a row)" in h.paused and "Timeout" in h.paused
    assert all(untouched(b) for b in t.burners.values())
    assert (await store.history_row("5"))["status"] == "running"                   # two failures: not stopped
    pages[("5", None)] = ([post("2", 2 * DAY, uid="5")], None, set())
    clock.t = h.next_at
    await h.step()
    assert h.fails == 0 and h.paused is None and (await store.history_row("5"))["status"] == "done"
    assert h.pull_fails == ((), 0)


async def test_a_session_x_refuses_is_never_retired_from_here_that_login_is_left_out_6_h_and_the_worker_waits_15_min(db, caplog):
    now = time.time()
    refused = PageSession({(UID, None): AccountGone("@a: http 403 (326) locked")}, limits={"UserTweets": (50, 50, now + 600)})
    fine = PageSession({(UID, None): ([post("1", DAY)], "c1", set()), (UID, "c1"): ([post("2", 2 * DAY)], None, set())},
                       limits={"UserTweets": (40, 50, now + 600)})
    t = poller.Tracker()
    t.burners = {"a": burner("a", refused), "b": burner("b", fine), "c": burner("c", fine)}

    async def never(*a, **kw):
        raise AssertionError("the history worker must never retire a login or ask whether it is suspended")
    t.retire, t.suspect = never, never
    clock = Clock()
    h = history.History(t, clock=clock)
    await store.track("caller", UID, "Caller", None)
    await store.history_backlog()
    start = clock.t
    assert h.pick().username == "a"                                     # the most UserTweets left
    with caplog.at_level("WARNING", logger="xcrawl.history"):
        await h.step()
    assert refused.asked == [(UID, None)] and fine.asked == []
    assert set(t.burners) == {"a", "b", "c"} and engine.api.pool.inactive == [] and refused.closed == 0
    assert await store.losses(0) == [] and t.hold is None and await t.read_hold() is None   # no loss, no hold on follows
    assert all(untouched(b) for b in t.burners.values()) and t.burners["a"].paused_until == {}
    assert h.next_at == start + 900 and "refused @a" in h.paused and h.refused == {"a": start + 6 * 3600}
    warned = [r for r in caplog.records if r.levelname == "WARNING"]
    assert len(warned) == 1 and "@a" in warned[0].getMessage() and "live feeds" in warned[0].getMessage()
    row = await store.history_row(UID)
    assert (row["cursor"], row["pages"], row["status"]) == (None, 0, "running")
    # 15 minutes on: the page is read with another login, and the refused one is not asked again for 6 h
    clock.t = h.next_at
    await h.step()
    clock.t = h.next_at
    await h.step()
    assert refused.asked == [(UID, None)] and fine.asked == [(UID, None), (UID, "c1")]
    assert (await store.history_row(UID))["status"] == "done"
    clock.t = start + 6 * 3600 + 1
    assert h.pick().username == "a"                                     # its 6 h are over


# ---------------------------------------------------------------- the numbers that matter stay the live feeds'
async def test_history_sightings_change_neither_lag_nor_feed_stats(db):
    now = store.now_ms()
    live = post("1", 0)
    live["created_ms"], live["seen_ms"] = now - 10_000, now - 8_000
    await store.save_post(live)
    await store.sighting("1", "bell", now - 8_000, live["created_ms"])
    await store.sighting("1", "list", now - 5_000, live["created_ms"])
    await store.db.commit()
    since = now - 3600_000
    before = (await store.lag_stats(since), await store.feed_stats(since))
    assert before[0]["n"] == 1 and set(before[1]) == {"bell", "list"} and before[1]["bell"]["first"] == 1
    # a post the history pull stored a minute after it was made (under the live window), and a history sighting of the
    # live post earlier than the bell's: neither is lag, nor a first sighting
    young = post("2", 0)
    young["created_ms"], young["seen_ms"], young["via"] = now - 70_000, now - 10_000, "history"
    await store.save_post(young)
    await store.sighting("2", "history", now - 10_000, young["created_ms"])
    await store.sighting("1", "history", now - 9_000, live["created_ms"])
    await store.db.commit()
    t, h, sess, clock = setup({})
    assert await h.store_posts([post("3", 30 * DAY), post("4", 6 * 60_000)]) == 2   # through the worker's own path
    assert (await store.lag_stats(since), await store.feed_stats(since)) == before


async def test_the_off_switch_queues_and_reads_nothing_and_the_routes_still_answer(db, monkeypatch):
    monkeypatch.setattr(config, "HISTORY_ON", False)
    monkeypatch.setattr(config, "TOKEN", "owner-token")
    pages = {(UID, None): ([post("1", DAY)], None, set())}
    t, h, sess, clock = setup(pages)
    await store.track("caller", UID, "Caller", None)
    h.start()
    assert h.task is None
    await h.added(UID, "caller")
    assert await store.history_row(UID) is None
    await store.history_queue(UID, "caller")                            # queued by hand: still nothing reads it
    assert await h.step() == history.IDLE_S and sess.asked == []
    assert (await h.status())["on"] is False and (await h.status())["paused"] == history.OFF
    monkeypatch.setattr(history, "worker", h)
    monkeypatch.setattr(follows.tracker, "status", lambda: {})
    hd = {"X-API-Key": "owner-token"}
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=server.app), base_url="http://xcrawl") as c:
        assert [r["handle"] for r in (await c.get("/history", headers=hd)).json()] == ["caller"]
        r = (await c.post("/history/caller", headers=hd)).json()
        assert r["on"] is False and r["status"] == "queued"
        st = (await c.get("/health", headers=hd)).json()["history"]
        assert st == {"on": False, "queued": 1, "running": None, "done": 0, "gone": 0, "pages_last_hour": 0, "posts_new_total": 0,
                      "paused": history.OFF}
    assert sess.asked == []
