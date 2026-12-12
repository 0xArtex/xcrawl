"""A tracked account's older posts, pulled backwards from its own timeline.

The live tracker records an account's posts from the moment it is added, plus whatever the first page of a feed
happens to carry. A post with a contract address made before that is on no record, and once X suspends the account it
can never be read again. This reads each tracked account's own timeline (UserTweets, the timeline feed's read) a page
at a time with X's Bottom cursor, newest to oldest, and stores what it finds the way the live tracker does: the same
post shape, detection, author_id, media and avatar. Three things differ. Nothing is ever sent on /stream for it. Its
sightings are feed `history` and its posts say `"via": "history"`, which store.lag_stats and store.feed_stats leave out
(a year-old post read today is no lag). Its media wait behind every new post's (media.LOW).

What it reads: UserTweets holds an account's posts and reposts (a repost is stored as the account's post, kind
retweet, with the original inside) and the replies in a thread of its own it continues; replies to others are only in
UserTweetsAndReplies, which this does not read. X decides how far back a timeline goes, and an account suspended or
deleted before its pull has none to read (status gone, why "no timeline").

When: an account added with its posts lane on (POST /tracked, or a PATCH that turns the lane on) is queued first in
line; at start every tracked account with its posts lane on and no history row is queued behind those, the one added
first first; POST /history/{handle} pulls one again from its newest post. A pull ends at the first of: X's timeline
ends (no next cursor, or a page with no post of the account), XCRAWL_HISTORY_PAGES pages, or a page whose median post
(the pinned one left out) is older than XCRAWL_HISTORY_DAYS. That page's posts are stored. One old post on a page (the
pinned one, or the start of an old thread the account continued) does not end it. Each page's cursor is stored, so a
restart goes on where it stopped. An account untracked, or whose posts lane is turned off, stops (status off, why
untracked) and its row stays.

The tracker is the live alert path and comes first:
  - one worker, one page at a time, at most one every XCRAWL_HISTORY_GAP_S across the whole pool;
  - on a tracker login only (never the lookup pool, never search, never a paid API): the one with the most UserTweets
    left in X's window, and never one with under half of it left, busy or paused on the timeline feed, failing (its
    live reads or its follow rounds), back from a loss (quiet), or with no good live read since the start;
  - no page at all while follows or list changes are held after a lost burner (Tracker.read_hold), while any burner is
    failing, or with fewer than MIN_HEALTHY healthy burners;
  - a post younger than the alert window (poller.ALERT_MAX_AGE_MS) is left to the live feeds: stored here first, the
    live feed would find it stored and send no alert;
  - its reads touch none of a burner's live counters (reads, errors, streak, last_ok, last_error): /health's blind_s,
    burners_failing and read_every_ms, and an external watchdog's alarms on them, stay the live feeds' own;
  - X's 429: that login's timeline feed pauses until X's reset, as Tracker.read does, and the worker waits as long.
    X refusing the session (AccountGone: 401, 403, 32, 64, 326): this worker never retires a login, and never asks
    Tracker.suspect. It leaves that login out of its own reads for REFUSED_S, logs one warning and waits GONE_WAIT_S;
    retiring is the live feeds' call, on their own reads. A 403 on a deep page of someone's timeline is no proof the
    session is dead, and a retire costs a burner and a hold on every follow and list change.
  - Any other error (an X error body with no post, an answer with no timeline, a proxy page, a cut connection): the
    worker waits ERROR_WAIT_S[0], doubling up to ERROR_WAIT_S[1], and the pull keeps its cursor. Only a clean answer
    with no post of the account ends a pull (Session.user_tweets_page raises on the others). A pull whose page failed
    PULL_FAILS times in a row stops (done, why "error") so that the queue behind it moves; POST /history/{handle}
    starts it again.
"""
import asyncio
import collections
import logging
import time

from . import config, media, poller, store
from .xlists import AccountGone, NoSuchUser, RateLimited

log = logging.getLogger("xcrawl.history")
FEED = "history"                 # the sightings' feed and the posts' via
IDLE_S = 30.0                    # the next look when nothing is queued or something holds the worker
GONE_WAIT_S = 900.0              # after X refused a login's session
REFUSED_S = 6 * 3600.0           # ... that login is left out of this worker's reads this long
ERROR_WAIT_S = (60.0, 1800.0)    # after any other failed read: from, doubling up to
PULL_FAILS = 5                   # failed reads in a row of one pull's page (about 31 min of waits) before it stops
MIN_HEALTHY = 2                  # healthy burners the pool needs before a page is read
OFF = "off (XCRAWL_HISTORY_ON=0)"


def hhmm(t: float) -> str:
    return time.strftime("%Y-%m-%d %H:%M UTC", time.gmtime(t))


def healthy(b) -> bool:
    """A burner with a good live read since the start, not failing now and with no failure in a row since."""
    return b.last_ok > 0 and b.last_error_at <= b.last_ok and b.streak == 0


class History:
    def __init__(self, tracker=None, clock=time.time, sleep=asyncio.sleep):
        self.tracker = tracker or poller.tracker
        self.clock, self.sleep = clock, sleep    # injectable for tests
        self.task: asyncio.Task | None = None
        self.next_at = 0.0                       # no page before this (the gap, or a wait after an error)
        self.fails = 0                           # failed reads in a row (not a 429, not a refused session)
        self.paused: str | None = None           # why no page is read now, for /health
        self.pages_at: collections.deque = collections.deque()  # when each page of the last hour was read
        self.used_at: dict[str, float] = {}      # login -> when this last read with it (a tie goes to the other)
        self.refused: dict[str, float] = {}      # login -> no read with it before then (X refused its session to us)
        self.pull_fails: tuple[tuple, int] = ((), 0)  # ((user id, queued_ms) of a pull, its failed reads in a row)

    # ------------------------------------------------------------ queueing
    async def added(self, user_id: str | None, handle: str):
        """An account just added with its posts lane on, or turned on: its pull, first in line. Never raises: the add
        it follows is done whatever happens here."""
        if not config.HISTORY_ON or not user_id:
            return
        try:
            await store.history_queue(user_id, handle, prio=0)
        except Exception as e:  # noqa: BLE001
            log.warning("history: @%s not queued: %s", handle, e)

    async def requeue(self, user_id: str, handle: str) -> dict:
        """POST /history/{handle}: the account's pull again from its newest post, first in line."""
        return await store.history_queue(user_id, handle, prio=0)

    # ------------------------------------------------------------ what may read
    async def blocked(self) -> str | None:
        """Why no page may be read now, whichever account and login, or None."""
        t = self.tracker
        hold = await t.read_hold()
        if hold:
            return f"follows are on hold after a lost tracker account, until {hhmm(hold['until'])}"
        if t.list_hold_until > self.clock():
            return f"list changes are on hold after a lost tracker account, until {hhmm(t.list_hold_until)}"
        bs = list(t.burners.values())
        failing = sorted(b.username for b in bs if b.last_error_at > b.last_ok)
        if failing:
            return f"{len(failing)} tracker burners failing: {', '.join('@' + n for n in failing)}"
        n = sum(1 for b in bs if healthy(b))
        if n < MIN_HEALTHY:
            return f"{n} healthy tracker burners, fewer than {MIN_HEALTHY}"
        return None

    def left(self, b, now: float) -> tuple[int, int]:
        """(UserTweets left in X's window, the window's size) for a login; a window never read or past its reset is whole,
        as Burner.period takes it."""
        bucket, default = poller.FEEDS["timeline"]
        got = b.session.budget(bucket)
        if not got:
            return default, default
        remaining, limit, reset_at = got
        return (limit, limit) if reset_at <= now else (remaining, limit)

    def pick(self):
        """The login to read the next page with, or None: the most UserTweets left, never under half the window, and
        none busy or paused on the timeline feed, failing, back from a loss, or whose session X refused this worker."""
        now = self.clock()
        best, best_key = None, None
        for b in list(self.tracker.burners.values()):
            if (not healthy(b) or "timeline" in b.busy or b.paused_until.get("timeline", 0) > now
                    or getattr(b, "quiet_until", 0.0) > now or self.refused.get(b.username, 0.0) > now):
                continue
            left, limit = self.left(b, now)
            if left * 2 < limit:
                continue
            key = (left, -self.used_at.get(b.username, 0.0))
            if best_key is None or key > best_key:
                best, best_key = b, key
        return best

    # ------------------------------------------------------------ reading
    async def step(self) -> float:
        """One look: a page of the next pull if nothing holds it. Returns the seconds until the next look."""
        if not config.HISTORY_ON:
            self.paused = OFF
            return IDLE_S
        now = self.clock()
        if now < self.next_at:
            return self.next_at - now
        await store.history_sweep()
        row = await store.history_next()
        if row is None:
            self.paused = None
            return IDLE_S
        why = await self.blocked()
        b = None if why else self.pick()
        if not why and b is None:
            why = "no tracker login has half its UserTweets window left and is free on the timeline feed"
        if why:
            if why != self.paused:
                log.info("history waits: %s", why)
            self.paused = why
            return IDLE_S
        self.paused = None
        await self.page(row, b)
        return max(0.0, self.next_at - self.clock())

    async def page(self, row: dict, b):
        """Read one page of a pull with login b, store it, and move the pull on."""
        uid, handle = row["user_id"], row["handle"]
        await store.history_start(uid)
        now = self.clock()
        self.next_at = now + config.HISTORY_GAP_S
        self.used_at[b.username] = now
        try:
            posts, cursor, pinned = await b.session.user_tweets_page(uid, row["cursor"])
        except RateLimited as e:
            b.paused_until["timeline"] = e.reset_at  # as Tracker.read: the live timeline feed would meet the same 429
            self.next_at = max(self.next_at, e.reset_at)
            self.paused = f"@{b.username} met X's UserTweets limit: no page until {hhmm(self.next_at)}"
            log.warning("history: %s", self.paused)
            return
        except AccountGone as e:
            # never Tracker.retire and never Tracker.suspect from here: the live feeds' own reads decide that
            self.refused[b.username] = self.clock() + REFUSED_S
            self.next_at = max(self.next_at, self.clock() + GONE_WAIT_S)
            self.paused = f"X refused @{b.username}'s session to a history read: no page until {hhmm(self.next_at)}"
            log.warning("history: X refused @%s's session (%s): left out of history reads until %s; retiring it is the live "
                        "feeds' call", b.username, str(e)[:200], hhmm(self.refused[b.username]))
            return
        except NoSuchUser as e:  # the account's own state, not the login's
            self.fails, self.pull_fails = 0, ((), 0)
            await store.history_set(uid, only_if_queued_ms=row["queued_ms"], status="gone", why="no timeline")
            log.warning("history: @%s has no timeline on X: %s", handle, e)
            return
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001 -- the worker outlives any one bad answer; none of it is the live feeds'
            self.fails += 1
            wait = min(ERROR_WAIT_S[1], ERROR_WAIT_S[0] * 2 ** (self.fails - 1))
            self.next_at = max(self.next_at, self.clock() + wait)
            self.paused = f"a page read failed ({self.fails} in a row), no page until {hhmm(self.next_at)}: {str(e)[:160]}"
            log.warning("history: @%s via @%s: %s", handle, b.username, self.paused)
            key = (uid, row["queued_ms"])
            n = self.pull_fails[1] + 1 if self.pull_fails[0] == key else 1
            self.pull_fails = (key, n)
            if n >= PULL_FAILS:  # this page, not the pool: the queue behind it moves on
                self.pull_fails = ((), 0)
                await store.history_set(uid, only_if_queued_ms=row["queued_ms"], status="done", why="error")
                log.warning("history: @%s stopped after %d failed reads of one page in a row (POST /history/%s starts it "
                            "again)", handle, n, handle)
            return
        self.fails, self.pull_fails = 0, ((), 0)
        self.pages_at.append(self.clock())
        await self.save(row, posts, cursor, pinned)

    async def save(self, row: dict, posts: list[dict], cursor: str | None, pinned: set[str]):
        """Store a page's posts by the account and move the pull on, or end it (end, age, pages)."""
        uid, handle = row["user_id"], row["handle"]
        mine = [p for p in posts if (p.get("author") or {}).get("id") == uid]
        cols = {"pages": row["pages"] + 1}
        if not mine:
            cols.update(status="done", why="end")
        else:
            new = await self.store_posts(mine)
            dated = sorted(p["created_ms"] for p in mine if p["id"] not in pinned)
            oldest = min(dated[:1] + ([row["oldest_ms"]] if row["oldest_ms"] else []), default=None)
            cols.update(posts_new=row["posts_new"] + new, oldest_ms=oldest, cursor=cursor)
            if not cursor or cursor == row["cursor"]:  # the same cursor again would read the same page for good
                cols.update(status="done", why="end")
            elif dated and dated[len(dated) // 2] < store.now_ms() - config.HISTORY_DAYS * 86_400_000:
                cols.update(status="done", why="age")
            elif cols["pages"] >= config.HISTORY_PAGES:
                cols.update(status="done", why="pages")
        # a pull asked for again while this page was read started over: this page's posts are stored, its counts are not
        await store.history_set(uid, only_if_queued_ms=row["queued_ms"], **cols)
        if cols.get("status") == "done":
            oldest = cols.get("oldest_ms", row["oldest_ms"])
            log.info("history: @%s done (%s) after %d pages, %d posts new, back to %s", handle, cols["why"], cols["pages"],
                     cols.get("posts_new", row["posts_new"]), hhmm(oldest / 1000) if oldest else "no post")

    async def store_posts(self, posts: list[dict]) -> int:
        """Tracker.ingest's storing without its alert: the sighting (feed history), the post, its media behind every new
        post's. Returns how many were not stored before."""
        now = store.now_ms()
        new = 0
        for p in posts:
            if now - p["created_ms"] < poller.ALERT_MAX_AGE_MS:
                continue  # the live feeds' to alert: stored here first, it would never be
            await store.sighting(p["id"], FEED, now, p["created_ms"])
            p["seen_ms"], p["via"] = now, FEED
            if await store.save_post(p):
                new += 1
                media.saver.enqueue(p, media.LOW)
        return new

    # ------------------------------------------------------------ running
    async def run(self):
        try:
            n = await store.history_backlog() if config.HISTORY_ON else 0
            if n:
                log.info("history: %d tracked accounts queued at start", n)
        except Exception as e:  # noqa: BLE001 -- what is queued already still goes
            log.warning("history: the start-up queue failed: %s", e)
        while True:
            try:
                wait = await self.step()
            except asyncio.CancelledError:
                raise
            except Exception as e:  # noqa: BLE001 -- the store, or a bug: the worker must outlive it
                log.warning("history: %s", e)
                wait = IDLE_S
            await self.sleep(min(max(wait, 1.0), IDLE_S))

    def start(self):
        if not config.HISTORY_ON:
            log.info("history: %s", OFF)
            return
        self.task = asyncio.create_task(self.run())

    async def stop(self):
        if self.task:
            self.task.cancel()
            await asyncio.gather(self.task, return_exceptions=True)
            self.task = None

    async def status(self) -> dict:
        """For /health."""
        c = await store.history_counts()
        hour_ago = self.clock() - 3600
        while self.pages_at and self.pages_at[0] <= hour_ago:
            self.pages_at.popleft()
        return {"on": config.HISTORY_ON, "queued": c["queued"], "running": c["running_handle"], "done": c["done"],
                "gone": c["gone"], "pages_last_hour": len(self.pages_at), "posts_new_total": c["posts_new"],
                "paused": OFF if not config.HISTORY_ON else self.paused}


worker = History()
