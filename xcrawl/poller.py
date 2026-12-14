"""The live tracker.

Four feeds, all watched at once; a post is alerted the first time any of them shows it.

  bell       X's post-notification stream (device_follow). Measured 2026-10-06 with 10 burners in
             rotation: p50 2.0s, p90 ~3s from posting. The main feed.
  following  the 'Following' tab. ~6s. Backup for the bell's occasional held notification (one post
             took 65s) and for replies, which X does not notify.
  list       each burner's private list of every tracked account. ~8s. Covers an account from the
             minute it is added, while the paced follows that put it on the bell are still landing.
  timeline   the account's own posts, read directly (UserTweets), for a tracked account that is on no
             burner's list and followed by none. It needs no follow and no list change, so it is what
             reads an account added while those are stopped (a hold after a loss, or XCRAWL_READ_ONLY:
             2026-11-24). One account per read, the burners taking turns; idle while every account is
             on a list or followed.

An account's older posts are no feed: history.py reads them with the timeline feed's call (UserTweets) on these same
logins, a page at a time behind the feeds, and never alerts. It moves none of a burner's counters below.

Each tracked account is followed with notifications on by BELL_REPLICAS burners, chosen by
rendezvous hashing so a burner joining or leaving moves as few follows as possible. A bell read is
limited per burner (180 / 15 min) and returns everyone that burner follows, so the number of
watchers per account, not the size of the tracked set, decides how often an account is checked.

Follows are the risky action for a fresh account: they are capped per burner per day, spaced
minutes apart, and the burner's real state (following? notifications on?) is read back from X, so a
follow that silently failed is retried and nothing drifts.

The pool has a brake of its own on top (loss_hold, pace_wait): when X locks a burner, rendezvous hashing hands its
accounts to the others, and each of them following at its own pace is a burst X sees as one. On 2026-11-18 one lock
became 101 follows in 35 minutes and all ten burners were locked. Now a lost burner stops every follow and unfollow
for hours (two lost in a day: for a day, or until `python -m xcrawl follows resume`), one follow happens at a time,
and the pool and each burner have an hourly cap. Reading goes on: the accounts a lost burner watched keep their other
watchers and every burner's list.

A burner is lost (retired: deactivated in the pool, logged as a loss) when X refuses its session (32, 64, 89, 326:
xlists.AccountGone), or when it keeps failing and its public profile says X suspended it (Tracker.suspect). A suspended
account still logs in and is never refused that way: on 2026-11-18 four of them failed every read for four days while
the tracker counted them as live burners.
"""
import asyncio
import hashlib
import logging
import random
import re
import time

from twscrape.models import parse_tweets

from . import config, engine, media, ops, store
from .xlists import AccountGone, NoSuchUser, RateLimited, Session

log = logging.getLogger("xcrawl.poller")
ALERT_MAX_AGE_MS = 5 * 60_000
FEEDS = {  # feed -> (rate-limit bucket name in Session.limits, X's per-account limit if headers are missing)
    "bell": ("bell", 180),
    "following": ("HomeLatestTimeline", 500),
    "list": ("ListLatestTweetsTimeline", 500),
    "timeline": ("UserTweets", 50),
}
# follow errors (X v1.1 codes) that mean "do not try this account again soon"
SKIP_CODES = {"50", "63", "108", "160", "162"}  # not found, suspended, no user, request pending, blocked
LIMIT_CODES = {"161"}                           # follow limit reached (a locked account is AccountGone)
LIST_RETRY_S = 3600                             # a list add/remove X refused is tried again after this


class Hub:
    """Fan-out to websocket subscribers. A slow subscriber drops posts, it never holds up the poller."""

    def __init__(self):
        self.subs: set[asyncio.Queue] = set()

    def subscribe(self) -> asyncio.Queue:
        q = asyncio.Queue(maxsize=500)
        self.subs.add(q)
        return q

    def unsubscribe(self, q):
        self.subs.discard(q)

    def publish(self, msg: dict):
        for q in list(self.subs):
            try:
                q.put_nowait(msg)
            except asyncio.QueueFull:
                pass


hub = Hub()


def assign(user_id: str, burners: list[str], k: int) -> set[str]:
    """The k burners that watch user_id. Rendezvous hashing: stable, and a burner joining or leaving
    only moves the accounts it gains or loses."""
    score = lambda b: hashlib.sha256(f"{b}:{user_id}".encode()).digest()  # noqa: E731
    return set(sorted(burners, key=score, reverse=True)[:k])


def loss_hold(now: float, losses: list[float], released_at: float = 0.0) -> dict | None:
    """The hold on every follow after burners were lost (epoch s each), or None. One loss: LOSS_HOLD_S from it.
    LOSS_TRIP or more inside LOSS_WINDOW_S: until LOSS_WINDOW_S after the last. Losses before released_at (the
    operator's `follows resume`) no longer count."""
    recent = sorted(t for t in losses if t > released_at and now - t < config.LOSS_WINDOW_S)
    if not recent:
        return None
    tripped = len(recent) >= config.LOSS_TRIP
    until = recent[-1] + (config.LOSS_WINDOW_S if tripped else config.LOSS_HOLD_S)
    if until <= now:
        return None
    why = f"{len(recent)} tracker accounts lost within {config.LOSS_WINDOW_S / 3600:g} h" if tripped else "a tracker account was lost"
    return {"until": until, "lost": len(recent), "tripped": tripped,
            "why": f"{why}: no follows or unfollows until then (python -m xcrawl follows resume ends it early)"}


def loss_kind(why: str | None) -> str:
    """suspended | locked | lost, from a stored loss's why. The owner's next step differs: X lifts a lock (326) once the
    account is unlocked at x.com through its own proxy, a suspended account needs a replacement. 326 as a whole number:
    a why starts with the account's @name, which may have those digits in it."""
    w = (why or "").lower()
    return "suspended" if "suspend" in w else "locked" if re.search(r"\b326\b", w) or "locked" in w else "lost"


def pace_wait(now: float, times: list[float], cap: int) -> float:
    """Seconds until one more action fits under `cap` an hour, given when the last ones happened. 0 = now."""
    if cap <= 0:
        return 3600.0
    last = sorted(t for t in times if now - t < 3600)
    return max(0.0, last[-cap] + 3600 - now) if len(last) >= cap else 0.0


class Burner:
    def __init__(self, acc, list_id: str):
        self.acc = acc
        self.username = acc.username
        self.list_id = list_id
        self.session = Session(acc)
        self.busy: set[str] = set()
        self.next_ok: dict[str, float] = {}
        self.paused_until: dict[str, float] = {}
        self.reads: dict[str, int] = {f: 0 for f in FEEDS}
        self.errors: dict[str, int] = {f: 0 for f in FEEDS}
        self.last_error: str | None = None
        self.last_ok = 0.0        # when a feed read last succeeded (epoch s); an external watchdog reads it through /health
        self.last_error_at = 0.0  # when one last failed: later than last_ok means this burner cannot reach X right now
        self.streak = 0           # feed reads and follow rounds failed in a row; a successful feed read ends it
        self.checked_at = 0.0     # when its public profile was last read to see whether X suspended it (Tracker.suspect)
        self.check_gap = config.SUSPECT_GAP_S  # the least time between two of those reads; doubles while it is live, and
        #                                        goes back to the start once no check was needed for SUSPECT_GAP_MAX_S
        self.x_state: dict[str, tuple[bool, bool]] = {}  # user_id -> (following, notifications), from X
        self.x_state_at = 0.0
        self.state_gap = 0.0      # seconds between two failed reads of x_state (follow_worker); 0 = the last one worked
        self.state_retry_at = 0.0
        self.skip: dict[str, float] = {}                 # user_id -> retry after (follow refused)
        self.list_skip: dict[str, float] = {}            # user_id -> retry after (list add/remove refused)
        self.follow_pause_until = 0.0
        self.quiet_until = 0.0    # a burner that came back from a loss only reads until then (Tracker.came_back)
        self.follow_task: asyncio.Task | None = None

    def period(self, feed: str) -> float:
        """Seconds between this burner's reads of a feed: X's window, scaled down to the feed's share."""
        bucket, default_limit = FEEDS[feed]
        b = self.session.budget(bucket)
        limit = b[1] if b else default_limit
        base = 900 / (max(limit, 1) * config.FEED_UTIL[feed])
        if b:  # never faster than what is left of the current window allows
            remaining, _, reset_at = b
            base = max(base, (reset_at - time.time()) / max(remaining - 5, 1))
        return base

    def ready(self, feed: str) -> bool:
        now = time.time()
        return feed not in self.busy and now >= self.paused_until.get(feed, 0) and now >= self.next_ok.get(feed, 0)

    def watching(self) -> int:
        return sum(1 for f, n in self.x_state.values() if f and n)

    def following_any(self) -> bool:
        return any(f for f, _ in self.x_state.values())

    def status(self) -> dict:
        return {"burner": self.username, "list_id": self.list_id, "reads": self.reads, "errors": self.errors,
                "bell_on": self.watching(), "following": sum(1 for f, _ in self.x_state.values() if f),
                "follow_paused_until": self.follow_pause_until or None, "last_error": self.last_error,
                "quiet_until_ms": int(self.quiet_until * 1000) if self.quiet_until > time.time() else None,
                "last_ok_ms": int(self.last_ok * 1000) or None, "failing": self.last_error_at > self.last_ok,
                "budgets": {f: (self.session.budget(FEEDS[f][0]) or [None])[0] for f in FEEDS}}


class Tracker:
    def __init__(self):
        self.burners: dict[str, Burner] = {}
        self.tasks: list[asyncio.Task] = []
        self.inflight: set[asyncio.Task] = set()
        self.tracked_ids: dict[str, str] = {}  # user_id -> handle
        self.cut: dict[str, dict] = {}         # post id -> stored post whose text the bell cut short
        self.added_at: dict[str, int] = {}     # user_id -> when tracking began (ms)
        self.follow_lock = asyncio.Lock()      # one follow or unfollow at a time in the whole pool
        self.hold: dict | None = None          # loss_hold() at the last look, for /health
        self.list_refused: dict[str, float] = {}  # account -> when to ask X for its list again
        self.list_write_ok = 0.0               # the next list add or remove by any burner waits until then (sync_list)
        self.list_hold_until = 0.0             # no list add or remove by any burner until then: a burner was lost (read_hold)
        self.direct_ids: list[str] = []        # tracked accounts on no list and followed by none: read directly (timeline feed)
        self.direct: list[str] = []            # their handles, for /health
        self.unread: list[str] = []            # those of them X has no timeline for: nothing reads them (find_unread)
        self.timeline_gone: dict[str, float] = {}  # user_id -> ask X for its timeline again after
        self.direct_turn = 0                   # whose turn it is among direct_ids
        self.reads = 0
        self.last_ok = 0.0        # the last successful feed read by any burner; while it stands still the tracker is blind
        self.started = time.time()

    def spawn(self, coro):
        t = asyncio.create_task(coro)
        self.inflight.add(t)
        t.add_done_callback(self.inflight.discard)
        return t

    # ------------------------------------------------------------ burners
    async def refresh_burners(self):
        roles = await store.roles()  # lookup accounts never follow, list or poll: they only read (lookup.py)
        active = [a for a in await engine.api.pool.get_all() if a.active]
        accs = {a.username: a for a in active if roles.get(a.username, "tracker") == "tracker"}
        # 2026-12-11: X serves its new web client (no usable ids) to most accounts, so the refresh is given every active
        # one, tracker accounts first; a lookup or follows account only reads its home page here. due() holds off for an
        # hour after a round in which none worked: one failing account was asked every ~16 s from 2026-12-10
        if active and ops.due():
            try:
                await ops.refresh(list(accs.values()) + [a for a in active if a.username not in accs])
            except Exception as e:  # noqa: BLE001 -- the ids kept (or the snapshot) still work; next try after the wait
                log.warning("ops refresh failed: %s", e)
        known = {l["owner"]: l["list_id"] for l in await store.lists()}
        for name, acc in accs.items():
            if name in self.burners:
                continue
            lid = known.get(name)
            if not lid:
                if config.READ_ONLY:  # making a list is a write: an account without one is no burner while this is set
                    continue
                # refresh_burners runs every 15 s: an account X will not let create a list (85 "You cannot create
                # lists", a restricted account, 2026-11-18) is asked again after LIST_RETRY_S, not seven times in 90 s
                if self.list_refused.get(name, 0) > time.time():
                    continue
                s = Session(acc)
                try:
                    lid = await s.create_list("watch", private=True)
                    await store.add_list(lid, name)
                    log.info("@%s created private list %s", name, lid)
                except Exception as e:  # noqa: BLE001
                    self.list_refused[name] = time.time() + LIST_RETRY_S
                    log.warning("@%s could not create a list (it is no burner until it can; next try in %d min): %s", name, LIST_RETRY_S // 60, e)
                    continue
                finally:
                    await s.close()
            b = Burner(acc, lid)
            b.quiet_until = await self.came_back(name)
            if b.quiet_until > time.time():
                log.info("@%s is back after a loss: it only reads until %s (no list changes, no follows)", name,
                         time.strftime("%Y-%m-%d %H:%M UTC", time.gmtime(b.quiet_until)))
            self.burners[name] = b
            b.follow_task = asyncio.create_task(self.follow_worker(b))
        for name in list(self.burners):
            if name not in accs:
                await self.drop(self.burners[name])

    async def drop(self, b: Burner):
        self.burners.pop(b.username, None)
        if b.follow_task and b.follow_task is not asyncio.current_task():
            b.follow_task.cancel()
        try:
            await b.session.close()
        except Exception as e:  # noqa: BLE001 -- curl_cffi raises TypeError on a session closed twice
            log.warning("@%s session close: %s", b.username, e)

    async def retire(self, b: Burner, why: str):
        # two reads of one burner both meet the lock: the first one retires it
        if self.burners.pop(b.username, None) is not b:
            return
        log.error("@%s retired: %s", b.username, why)
        await engine.api.pool.set_active(b.username, False)
        await store.log_loss(b.username, why[:300])
        await self.read_hold()
        await self.drop(b)

    async def suspect(self, b: Burner, strong: bool = False, error: str | None = None) -> bool:
        """Ask X's public profile whether a failing burner is suspended, and retire it if so. True = retired.
        A suspended account still logs in, so X never answers it 64 or 326 (AccountGone): on 2026-11-18 four burners X had
        suspended answered their list read with an empty 404 (now and then an empty 200) and users/lookup with 404 (34)
        every time, and the tracker counted them as live for four days. Asked after config.SUSPECT_AFTER failures in a
        row, or at once on strong evidence (that 404 from users/lookup), but never sooner than the burner's gap since the
        last check; the gap doubles after each check that found it not suspended, up to SUSPECT_GAP_MAX_S, so a dead proxy
        (which fails every read too) costs the lookup pool a handful of reads a day."""
        now = time.time()
        if self.burners.get(b.username) is not b or not (strong or b.streak >= config.SUSPECT_AFTER) or now - b.checked_at < b.check_gap:
            return False
        b.checked_at = now  # before the read: the burner's other reads failing meanwhile do not ask again
        try:
            status, _ = await engine.profile(b.username)
        except Exception as e:  # noqa: BLE001 -- no lookup account free, or the network: asked again after the same gap
            log.warning("@%s keeps failing and its public profile could not be read (next try in %d min): %s", b.username, b.check_gap // 60, e)
            return False
        if status != "suspended":
            b.check_gap = min(b.check_gap * 2, config.SUSPECT_GAP_MAX_S)
            log.info("@%s keeps failing but X shows it %s (next check in %d min)", b.username, status, b.check_gap // 60)
            return False
        last = str(error or b.last_error or "none recorded")
        await self.retire(b, f"X shows @{b.username} as suspended; it still logs in, so X never refused its session. Last error: {last[:200]}")
        return True

    async def read_hold(self) -> dict | None:
        """The hold on follows in force now (loss_hold), from the stored losses; logs when one begins or ends."""
        now = time.time()
        released = float(await store.kv_get("follows_released_at") or 0)
        rows = await store.losses(int((now - config.LOSS_WINDOW_S) * 1000))
        hold = loss_hold(now, [r["at"] / 1000 for r in rows], released)
        if hold:
            lost = [r for r in rows if r["at"] / 1000 > released]
            hold["accounts"] = [r["account"] for r in lost]
            hold["reasons"] = {r["account"]: loss_kind(r["why"]) for r in lost}  # what the owner can do differs per kind
        if hold and (not self.hold or hold["until"] != self.hold["until"]):
            log.error("follows on hold until %s: %s", time.strftime("%Y-%m-%d %H:%M UTC", time.gmtime(hold["until"])), hold["why"])
        elif self.hold and not hold:
            log.info("the hold on follows is over")
        self.hold = hold
        # a loss stops list changes too, for LIST_HOLD_S after the latest one (sync_list): on 2026-11-23 X locked a burner
        # on its second list add and the next seven went on to make theirs, each locked in turn
        latest = max((r["at"] / 1000 for r in rows if r["at"] / 1000 > released), default=0.0)
        self.list_hold_until = latest + config.LIST_HOLD_S if latest else 0.0
        return hold

    async def follow_wait(self, b: Burner) -> float:
        """Seconds this burner must wait before a follow or unfollow: a hold after a loss, else the pool's and its own
        hourly pace. 0 = go."""
        hold = await self.read_hold()
        now = time.time()
        if hold:
            return hold["until"] - now
        since = int((now - 3600) * 1000)
        return max(pace_wait(now, await store.follow_times(since), config.FOLLOWS_POOL_HOURLY),
                   pace_wait(now, await store.follow_times(since, b.username), config.FOLLOWS_BURNER_HOURLY))

    def wanted(self, b: Burner) -> set[str]:
        names = sorted(self.burners)
        return {uid for uid in self.tracked_ids if b.username in assign(uid, names, config.BELL_REPLICAS)}

    # ------------------------------------------------------------ follows
    async def read_x_state(self, b: Burner, ids: set[str]):
        """Whom the burner follows, and with the bell on, from X: users/lookup, up to 100 ids a read.
        X answers a read in which it finds none of the ids with 404 (17) "No user matches for specified terms". Those are
        accounts X no longer has, which nobody follows, so the other reads still count. Until this was handled, such a
        read threw the whole state away: a burner whose ids came to 101 asked the last one, an untracked account X had
        deleted, on its own, failed every minute for days, and its bell and Following feeds (read only for a burner
        known to follow someone) were never read. The ids are also split evenly, so no read is a lone straggler."""
        state = {}
        ids = sorted(ids)
        size = -(-len(ids) // -(-len(ids) // 100)) if ids else 100  # 101 ids = 51 + 50, not 100 + 1
        for i in range(0, len(ids), size):
            try:
                _, j = await b.session.rest("GET", "1.1/users/lookup.json", name="lookup",
                                            params={"user_id": ",".join(ids[i:i + size]), "include_entities": "false"})
            except RuntimeError as e:
                if "http 404" in str(e) and "'code': 17" in str(e):
                    continue
                raise
            for u in j if isinstance(j, list) else []:
                state[u["id_str"]] = (bool(u.get("following")), bool(u.get("notifications")))
        b.x_state, b.x_state_at = state, time.time()

    async def follow_worker(self, b: Burner):
        """One action at a time, spaced minutes apart, capped per day; X's own state is the truth."""
        await asyncio.sleep(random.uniform(5, 60))
        while True:
            try:
                want = self.wanted(b)
                mine = await store.followed_by(b.username)  # everyone this burner ever followed through us
                if time.time() - b.x_state_at > 600 or not b.x_state:
                    if time.time() < b.state_retry_at:  # the last read failed: nothing is done on a state not read
                        await asyncio.sleep(min(30, b.state_retry_at - time.time()))
                        continue
                    try:
                        await self.read_x_state(b, want | mine)
                    except Exception:
                        b.state_gap = min(b.state_gap * 2 or 60.0, config.STATE_RETRY_MAX_S)
                        b.state_retry_at = time.time() + b.state_gap
                        raise
                    b.state_gap = 0.0
                now = time.time()
                todo = [u for u in sorted(want) if b.x_state.get(u, (False, False)) != (True, True) and b.skip.get(u, 0) < now]
                drop = [u for u in sorted(mine - want) if b.x_state.get(u, (False, False))[0]]
                # a burner that came back from a loss only reads for RETURN_QUIET_S (came_back); its state above is still
                # read, because the bell and the Following feed are only read for a burner known to follow someone
                if config.READ_ONLY or now < b.quiet_until or now < b.follow_pause_until or (not todo and not drop):
                    await asyncio.sleep(30)
                    continue
                if await store.follows_today(b.username) >= config.FOLLOWS_PER_DAY:
                    await asyncio.sleep(600)
                    continue
                uid = (todo or drop)[0]
                async with self.follow_lock:  # the brake's counts are exact only with one action at a time
                    wait = await self.follow_wait(b)
                    if not wait:
                        await self.follow_one(b, uid, bool(todo))
                if wait:
                    await asyncio.sleep(min(wait, 300))  # short enough to notice `follows resume`
                    continue
                await asyncio.sleep(random.uniform(*config.FOLLOW_GAP_S))
            except asyncio.CancelledError:
                raise
            except AccountGone as e:
                await self.retire(b, str(e))
                return
            except RateLimited as e:
                await asyncio.sleep(max(30, e.reset_at - time.time()))
            except Exception as e:  # noqa: BLE001
                log.warning("@%s follow worker: %s", b.username, e)
                b.streak += 1
                # users/lookup answers a suspended account 404 (34) every time and a live one 200 (2026-11-18): checked at once
                if await self.suspect(b, strong="http 404" in str(e), error=f"follow: {e}"):
                    return  # retired; retire -> drop left this task running so that it ends here
                await asyncio.sleep(60)

    async def follow_one(self, b: Burner, uid: str, follow: bool):
        if config.READ_ONLY:  # the worker does not get here while this is set; nothing else may either
            return
        try:
            if follow:
                following, _ = b.x_state.get(uid, (False, False))
                if not following:
                    await b.session.follow(uid, notify=True)
                else:  # followed, bell off: just turn notifications on
                    await b.session.rest("POST", "1.1/friendships/update.json", form={"id": uid, "device": "true"})
                b.x_state[uid] = (True, True)
                await store.log_follow(b.username, uid, "follow")
            else:
                await b.session.unfollow(uid)
                b.x_state[uid] = (False, False)
                await store.log_follow(b.username, uid, "unfollow")
        except RuntimeError as e:
            code = next((c for c in SKIP_CODES | LIMIT_CODES if f"'code': {c}" in str(e) or f'"code":{c}' in str(e)), None)
            await store.log_follow(b.username, uid, "error", str(e)[:300])
            if code in LIMIT_CODES:
                b.follow_pause_until = time.time() + 86_400
                log.warning("@%s hit X's follow limit, pausing follows 24h: %s", b.username, str(e)[:160])
            else:
                b.skip[uid] = time.time() + (86_400 if code in SKIP_CODES else 3600)
                log.warning("@%s follow %s failed: %s", b.username, self.tracked_ids.get(uid, uid), str(e)[:160])

    # ------------------------------------------------------------ list membership (the immediate backup)
    async def came_back(self, name: str) -> float:
        """Until when an account that was lost and is a burner again only reads (epoch s; 0 = it was never lost).
        On 2026-11-23 nine burners X had locked were unlocked by hand and switched on 20 s apart: each at once added the
        members its list lacked, and X locked eight of them again on their second list add. A list change is a write
        like a follow, and the hold after a loss (loss_hold) only stops follows. The moment it came back is kept in the
        store, so a restart does not start the day again and does not end it early."""
        lost = [r["at"] / 1000 for r in await store.losses(0) if r["account"] == name]
        if not lost:
            return 0.0
        back = float(await store.kv_get(f"back:{name}") or 0)
        if back < max(lost):  # lost since it last came back: it comes back now
            back = time.time()
            await store.kv_set(f"back:{name}", str(back))
        return back + config.RETURN_QUIET_S

    async def sync_list(self, b: Burner):
        # maintain() runs every 15 s on every burner: a change X keeps refusing waits LIST_RETRY_S before the next try.
        # Until 2026-10-12 an untracked account that had been deleted was retried on all ten burners every 15 s
        # (172k failed ListRemoveMember calls in 3.5 days).
        # One list change per round for the whole pool, LIST_WRITE_GAP_S apart, and none by a burner that came back from
        # a loss less than RETURN_QUIET_S ago (came_back): until 2026-11-23 every burner made all its changes at once,
        # 1.5 s apart, the same members on every list within seconds.
        now = time.time()
        if config.READ_ONLY or now < getattr(b, "quiet_until", 0.0) or now < self.list_hold_until:
            return
        want = set(self.tracked_ids)
        have = await store.members(b.list_id)
        skip = b.list_skip
        todo = [(True, u) for u in sorted(want - have) if skip.get(u, 0) <= now] + [(False, u) for u in sorted(have - want) if skip.get(u, 0) <= now]
        if not todo or b.username not in self.burners or time.time() < self.list_write_ok:
            return
        self.list_write_ok = time.time() + random.uniform(*config.LIST_WRITE_GAP_S)  # no await since the check: one burner wins the round
        add, uid = todo[0]
        try:
            if add:
                await b.session.add_member(b.list_id, uid)
                await store.member_added(b.list_id, uid)
            else:
                await b.session.remove_member(b.list_id, uid)
                await store.member_removed(b.list_id, uid)
        except RateLimited as e:
            b.paused_until["list"] = max(b.paused_until.get("list", 0), e.reset_at)
        except AccountGone as e:
            await self.retire(b, str(e))
        except Exception as e:  # noqa: BLE001 -- one bad id must not stop the rest
            gone = "(108)" in str(e)  # X has no such user any more
            if gone and not add:
                await store.member_removed(b.list_id, uid)  # it is on no list: done
            else:  # a user X cannot find is asked again after a day, any other refusal after LIST_RETRY_S
                skip[uid] = time.time() + (86_400 if gone else LIST_RETRY_S)
            log.warning("@%s list %s %s failed: %s", b.username, "add" if add else "remove", uid, e)

    async def maintain(self):
        while True:
            try:
                await self.refresh_burners()
                await self.read_hold()
                rows =[t for t in await store.tracked() if t["user_id"] and t["posts"]]  # follows-only rows: no burner follows them
                self.tracked_ids = {t["user_id"]: t["handle"] for t in rows}
                self.added_at = {t["user_id"]: t["added_at"] for t in rows}
                await asyncio.gather(*(self.sync_list(b) for b in list(self.burners.values())))
                await self.find_unread()
            except Exception as e:  # noqa: BLE001
                log.warning("maintain failed: %s", e)
            await asyncio.sleep(15)

    async def find_unread(self) -> list[str]:
        """Finds the tracked accounts on no burner's list (by our record) and followed by none: the timeline feed reads
        those directly (direct_ids). Returns the handles nothing reads at all: the ones X has no timeline for.
        While follows and list changes are stopped (a hold, or XCRAWL_READ_ONLY) an account added now is on no list
        and no bell; until 2026-11-24 nothing read it and nothing said so. /health carries both lists."""
        listed: set[str] = set()
        for b in list(self.burners.values()):
            listed |= await store.members(b.list_id)
        followed = {u for b in self.burners.values() for u, (f, _) in b.x_state.items() if f}
        now = time.time()
        self.direct_ids = sorted(u for u in self.tracked_ids if u not in listed and u not in followed)
        self.timeline_gone = {u: t for u, t in self.timeline_gone.items() if t > now and u in self.direct_ids}
        self.direct = sorted(self.tracked_ids[u] for u in self.direct_ids if u not in self.timeline_gone)
        self.unread = sorted(self.tracked_ids[u] for u in self.direct_ids if u in self.timeline_gone)
        return self.unread

    def next_direct(self) -> str | None:
        """The account whose timeline is read next: each in turn, leaving out those X has no timeline for."""
        ids = [u for u in self.direct_ids if self.timeline_gone.get(u, 0) <= time.time()]
        if not ids:
            return None
        self.direct_turn = (self.direct_turn + 1) % len(ids)
        return ids[self.direct_turn]

    # ------------------------------------------------------------ reading
    async def ingest(self, posts: list[dict], feed: str):
        now = store.now_ms()
        for p in posts:
            if p["author"]["id"] not in self.tracked_ids:
                continue  # a reply-thread parent, or someone untracked but not yet unfollowed
            await store.sighting(p["id"], feed, now, p["created_ms"])
            p["seen_ms"], p["via"] = now, feed
            if await store.save_post(p):
                if p.get("cut"):
                    self.cut[p["id"]] = p
                # a newly added account's recent history is not news: it was posted before tracking began
                alert = now - p["created_ms"] < ALERT_MAX_AGE_MS and p["created_ms"] >= self.added_at.get(p["author"]["id"], 0)
                if alert:
                    hub.publish({"type": "post", "post": p})
                # the post id only, after the alert: no download is ever awaited here. A post not alerted waits behind
                # the new ones and its saving is not announced either: every post now gains its author's avatar_local,
                # and a new account's history would be one {"type": "media"} per post in a burst
                media.saver.enqueue(p, media.NEW if alert else media.LOW)
            elif p["id"] in self.cut and not p.get("cut"):
                await self.complete(self.cut.pop(p["id"]), p)  # a GraphQL feed brought the full text

    async def complete(self, stored: dict, full: dict):
        """Swap a cut post's text for the full one; tell subscribers only if detection changed."""
        before = stored["detect"]
        upd = {**stored, "text": full["text"], "links": full["links"], "detect": full["detect"], "cut": False}
        # stored is the dict held since the post was first seen: the local media links the saver wrote into the row
        # since are not in it, and update_post keeps them (it returns what it wrote, which is what goes out)
        upd = await store.update_post(upd)
        if full["detect"]["cas"] != before["cas"] or full["detect"]["tickers"] != before["tickers"]:
            hub.publish({"type": "update", "post": upd})

    async def read(self, b: Burner, feed: str):
        b.busy.add(feed)
        uid = None
        try:
            if feed == "bell":
                posts = await b.session.bell()
            elif feed == "following":
                posts = await b.session.following_feed()
            elif feed == "timeline":
                uid = self.next_direct()
                if uid is None:  # the last one was put on a list or followed since this read was scheduled
                    return
                posts = await b.session.user_tweets(uid)
            else:
                posts = await b.session.latest(b.list_id)
            b.reads[feed] += 1
            self.reads += 1
            b.last_ok = self.last_ok = time.time()
            b.streak = 0
            # the gap between suspension checks shrinks back only after a quiet stretch, not on every good read: were X
            # to drop users/lookup for everyone, each healthy burner would otherwise spend a lookup read every ten minutes
            if b.last_ok - b.checked_at > config.SUSPECT_GAP_MAX_S:
                b.check_gap = config.SUSPECT_GAP_S
            await self.ingest(posts, feed)
        except RateLimited as e:
            b.paused_until[feed] = e.reset_at
        except AccountGone as e:
            await self.retire(b, str(e))
        except NoSuchUser as e:  # the tracked account's fault, not the burner's: nothing reads it until X has it again
            self.timeline_gone[uid] = time.time() + config.TIMELINE_GONE_S
            b.last_ok = self.last_ok = time.time()
            log.warning("@%s has no timeline on X (asked again in %d h): %s", self.tracked_ids.get(uid, uid), config.TIMELINE_GONE_S // 3600, e)
        except Exception as e:  # noqa: BLE001 -- a reader must outlive any one bad response
            b.errors[feed] += 1
            b.last_error = f"{feed}: {str(e)[:200]}"
            b.last_error_at = time.time()
            b.streak += 1
            b.paused_until[feed] = time.time() + min(60, 2 ** min(b.errors[feed], 6))
            log.warning("@%s %s read failed: %s", b.username, feed, e)
            await self.suspect(b)  # a suspended burner fails here for good (list: an empty 404) without ever being refused
        finally:
            b.next_ok[feed] = time.time() + b.period(feed)
            b.busy.discard(feed)

    def eligible(self, feed: str) -> list[Burner]:
        bs = list(self.burners.values())
        if feed == "bell":
            return [b for b in bs if b.watching()]
        if feed == "following":
            return [b for b in bs if b.following_any()]
        if feed == "timeline":  # nobody, while every tracked account is on a list or followed
            return bs if any(self.timeline_gone.get(u, 0) <= time.time() for u in self.direct_ids) else []
        return bs

    async def schedule(self, feed: str):
        while True:
            bs = self.eligible(feed)
            if not bs or not self.tracked_ids:
                await asyncio.sleep(1)
                continue
            period = sum(b.period(feed) for b in bs) / len(bs)
            step = max(config.MIN_POLL_STEP_S, period / len(bs))
            ready = [b for b in bs if b.ready(feed)]
            if ready:
                self.spawn(self.read(min(ready, key=lambda x: x.next_ok.get(feed, 0)), feed))
            await asyncio.sleep(step)

    async def refetch_cut(self):
        """Bell posts over ~280 characters arrive cut; fetch them whole in batches."""
        while True:
            await asyncio.sleep(1.0)
            ids = list(self.cut)[:20]
            bs = list(self.burners.values())
            if not ids or not bs:
                continue
            b = random.choice(bs)
            try:
                rep, _ = await b.session.gql("TweetResultsByRestIds", {"tweetIds": ids, "withCommunity": False,
                                                                       "includePromotedContent": False, "withVoice": False})
                got = {t.id_str: engine.tweet_dict(t) for t in parse_tweets(rep)}
                for tid in ids:
                    stored = self.cut.pop(tid, None)
                    if stored and tid in got:
                        await self.complete(stored, got[tid])
                        await store.sighting(tid, "refetch", store.now_ms(), stored["created_ms"])
            except RateLimited:
                await asyncio.sleep(30)
            except Exception as e:  # noqa: BLE001
                log.warning("refetch of %d cut posts failed: %s", len(ids), e)
                for tid in ids:  # give up on these rather than retry them forever
                    self.cut.pop(tid, None)

    def start(self):
        if config.READ_ONLY:
            log.warning("read-only (XCRAWL_READ_ONLY): no burner follows, unfollows or changes a list; a tracked account on no list and no bell is read directly, by its own timeline")
        self.tasks = [asyncio.create_task(self.maintain()), asyncio.create_task(self.refetch_cut())]
        self.tasks += [asyncio.create_task(self.schedule(f)) for f in FEEDS]

    async def stop(self):
        # readers first: closing a session under a running read cut its response off mid-body
        follow = [b.follow_task for b in self.burners.values() if b.follow_task]
        for t in [*self.tasks, *self.inflight, *follow]:
            t.cancel()
        await asyncio.gather(*self.tasks, *self.inflight, *follow, return_exceptions=True)
        for b in self.burners.values():
            await b.session.close()

    def coverage(self) -> dict[str, int]:
        """user_id -> how many of its assigned burners follow it with notifications on, per X."""
        names = sorted(self.burners)
        return {uid: sum(1 for n in assign(uid, names, config.BELL_REPLICAS) if self.burners[n].x_state.get(uid) == (True, True))
                for uid in self.tracked_ids}

    def status(self) -> dict:
        """Also what an external watchdog alerts on: no successful feed read for 10 min (blind_s) and the
        burners failing. On 2026-11-05 the five tracker proxies expired at 02:00 UTC; every read failed for 7 h while the
        process manager said online and nothing told the owner."""
        bs = list(self.burners.values())
        cover = self.coverage()
        now = time.time()
        return {"burners": len(bs), "tracked": len(self.tracked_ids), "reads": self.reads,
                "up_s": round(now - self.started), "last_ok_ms": int(self.last_ok * 1000) or None,
                "blind_s": round(now - self.last_ok) if self.last_ok else None,
                "burners_failing": sum(1 for b in bs if b.last_error_at > b.last_ok),
                "bell_replicas": config.BELL_REPLICAS,
                # follows stopped after burners were lost (loss_hold): an external watchdog tells the owner, and from reasons
                # (account -> suspended | locked | lost, loss_kind) whether to unlock an account or replace it
                "follow_hold": {"until_ms": int(self.hold["until"] * 1000), "lost": self.hold["lost"], "tripped": self.hold["tripped"],
                                "accounts": self.hold.get("accounts", []), "reasons": self.hold.get("reasons", {}),
                                "why": self.hold["why"]} if self.hold else None,
                "list_hold_until_ms": int(self.list_hold_until * 1000) if self.list_hold_until > now else None,
                # XCRAWL_READ_ONLY: no burner follows or changes a list. direct = tracked accounts on no list and no bell,
                # read by the timeline feed; unread = those of them X has no timeline for, which nothing reads
                "read_only": config.READ_ONLY, "direct": self.direct, "unread": self.unread,
                "bell_coverage": {"full": sum(1 for c in cover.values() if c >= config.BELL_REPLICAS),
                                  "partial": sum(1 for c in cover.values() if 0 < c < config.BELL_REPLICAS),
                                  "none": sum(1 for c in cover.values() if c == 0)},
                "read_every_ms": {f: (round(1000 * max(config.MIN_POLL_STEP_S, (sum(b.period(f) for b in e) / len(e)) / len(e)))
                                      if (e := self.eligible(f)) else None) for f in FEEDS},
                "cut_pending": len(self.cut), "burner_detail": [b.status() for b in bs]}


tracker = Tracker()
