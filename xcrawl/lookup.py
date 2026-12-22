"""Which pool account answers a lookup (a profile, a timeline, a post), and when.

twscrape hands every request to the alphabetically first free account (ORDER BY username): on 2026-10-10
one account made 197 of the pool's 204 lookups and seven made none. One account reading all day while
the rest sit idle is the pattern X bans. Here every account keeps a human day of its own instead:

  roles   the live tracker's burners and the lookup accounts are kept apart (`python -m xcrawl role`).
          The tracker comes first: API lookups never touch a burner (a ban from bulk reading would take
          the alert feed down), even while the pool has no lookup account; they wait as 503s until one
          is imported (XCRAWL_LOOKUP_FALLBACK=1 lends them the burners). The tracker's own reads (the
          handle it is asked to track) go the other way: straight to a free burner, unpaced, never
          queued behind the API's lookups.
  sleep   each account sleeps XCRAWL_LOOKUP_SLEEP_H (6-8) hours a day around a bedtime of its own,
          moved up to 1.5 h either way each day, so the pool is never all awake or all asleep.
  hourly  each account-hour draws its own budget from XCRAWL_LOOKUP_HOURLY (15-40); XCRAWL_LOOKUP_QUIET
          (0.15) of the hours are quiet, three requests at most.
  gap     after each request the account rests: mostly a log-normal gap sized so an hour uses about
          XCRAWL_LOOKUP_FILL (0.85) of its budget, sometimes a quick follow-up (1.5-6 s, a few profiles
          opened in a row), sometimes a 5-20 min break.
  choice  one of the longest-rested accounts that are free right now, at random.
  keys    a read made with an agent key (keys.py) never takes one of the last XCRAWL_AGENT_RESERVE free accounts and
          never waits for one; every read is charged to the key that asked (CLIENT) as the account is taken.
  follows the following tracker's reads (follows.py, FOLLOWS set) go to the accounts in role "follows" the way the
          tracker's go to its burners: any free one, unpaced, never a lookup account. With no such account they go
          nowhere, unless XCRAWL_FOLLOWS_ON_BURNERS=1 lends them the burners.
  batch   an account in role "batch" answers GET /profiles/by_ids and /profiles/by_names only (BATCH set), beside the
          follows accounts: any free one at random. The following tracker and the API's lookups never use it.

A lookup that finds no account free waits up to 20 s (twscrape's wait_timeout), then fails as a 503 whose
Retry-After says when the next account frees up. It is never answered as "not found" or "no posts".
State is one row per account in xcrawl.db (lookup_pace); sleep windows are derived from the name and date.
"""
import asyncio
import contextvars
import hashlib
import math
import random
import time
from datetime import date, datetime, timedelta, timezone

from twscrape.accounts_pool import AccountsPool, NoAccountError
from twscrape.db import fetchall

from . import config, store

# the twscrape queues engine.py reads through; anything else keeps twscrape's own choice
LOOKUP_QUEUES = {"UserByScreenName", "UserByRestId", "UsersByRestIds", "UsersByScreenNames", "UserTweets", "UserTweetsAndReplies", "TweetDetail", "SearchTimeline",
                 # the twitterapi.io-compatible routes (twapi.py); the tracker reads lists through its own clients, not these
                 "Followers", "Following", "BlueVerifiedFollowers", "UserCreatorSubscriptions", "Retweeters", "UserMedia",
                 "ListLatestTweetsTimeline", "ListMembers", "GenericTimelineById", "AboutAccountQuery", "CommunityQuery",
                 "CommunityTweetsTimeline", "membersSliceTimeline_Query", "moderatorsSliceTimeline_Query"}
# set for a read the tracker itself needs (server.track resolving a handle): it goes to the burners at once
TRACKER = contextvars.ContextVar("xcrawl_tracker_read", default=False)
# set by the following tracker's task (follows.py): its reads go to the follows accounts, unpaced
FOLLOWS = contextvars.ContextVar("xcrawl_follows_read", default=False)
# set beside FOLLOWS by the owner's batch profile reads (server._batch): the batch accounts may answer too
BATCH = contextvars.ContextVar("xcrawl_batch_read", default=False)
# the API client a read is for (keys.py): its id, charged per request to X; True when it is an agent key
CLIENT = contextvars.ContextVar("xcrawl_api_client_id", default=None)
AGENT = contextvars.ContextVar("xcrawl_agent_read", default=False)


def unit(s: str) -> float:
    """0..1 from a string, stable across restarts."""
    return int.from_bytes(hashlib.sha256(s.encode()).digest()[:8], "big") / 2**64


def sleep_window(username: str, day: date) -> tuple[float, float]:
    """(start, end) epoch seconds of the sleep that begins around `day`'s bedtime."""
    midnight = datetime(day.year, day.month, day.day, tzinfo=timezone.utc).timestamp()
    lo, hi = config.LOOKUP_SLEEP_H
    start = midnight + unit(f"{username}|bedtime") * 86400 + (unit(f"{username}|{day}|jitter") - 0.5) * 3 * 3600
    return start, start + (lo + unit(f"{username}|{day}|length") * (hi - lo)) * 3600


def wakes_at(username: str, t: float) -> float | None:
    """When the account wakes, if it is asleep at t."""
    day = datetime.fromtimestamp(t, timezone.utc).date()
    for d in (day - timedelta(days=1), day, day + timedelta(days=1)):
        s, e = sleep_window(username, d)
        if s <= t < e:
            return e
    return None


def hour_budget(rng=random) -> int:
    if rng.random() < config.LOOKUP_QUIET:
        return 1 + int(rng.random() * 3)
    lo, hi = config.LOOKUP_HOURLY
    return max(1, round(lo + rng.random() * (hi - lo)))


def next_gap(budget: int, rng=random) -> float:
    """Seconds the account rests after a request, in an hour with this budget."""
    r = rng.random()
    if r < config.LOOKUP_BURST:
        return 1.5 + rng.random() * 4.5
    if r < config.LOOKUP_BURST + config.LOOKUP_BREAK:
        return 300 + rng.random() * 900
    # E[gap] = burst*3.75 + break*750 + rest*mean, solved for the mean that fills `fill` of the budget
    target = 3600 / max(1.0, budget * config.LOOKUP_FILL)
    rest = 1 - config.LOOKUP_BURST - config.LOOKUP_BREAK
    mean = max(4.0, (target - config.LOOKUP_BURST * 3.75 - config.LOOKUP_BREAK * 750) / max(0.05, rest))
    sigma = 0.6
    return min(mean * 6, mean * math.exp(sigma * rng.gauss(0, 1) - sigma * sigma / 2))


def ready_at(username: str, row: dict | None, now: float) -> float:
    """The earliest time this account may read again."""
    at = wakes_at(username, now) or now
    if row:
        at = max(at, row["next_at"])
        hour = int(now // 3600)
        if row["hour"] == hour and row["used"] >= row["budget"]:
            at = max(at, (hour + 1) * 3600)
    return at


def choose(names: list[str], rows: dict[str, dict], now: float, rng=random) -> tuple[str | None, float | None]:
    """(account to read with now, or None; when the next one frees up, if none is free)."""
    ready, soonest = [], None
    for u in names:
        at = ready_at(u, rows.get(u), now)
        if at <= now:
            ready.append(u)
        else:
            soonest = at if soonest is None else min(soonest, at)
    if not ready:
        return None, soonest
    ready.sort(key=lambda u: rows[u]["next_at"] if u in rows else 0.0)  # longest rested first
    return ready[int(rng.random() * min(3, len(ready)))], None


def ready_count(names: list[str], rows: dict[str, dict], now: float) -> int:
    """How many of these accounts may read right now."""
    return sum(1 for u in names if ready_at(u, rows.get(u), now) <= now)


def charge(row: dict | None, now: float, rng=random) -> tuple[int, int, int, float]:
    """(hour, budget, used, next_at) after one more request."""
    hour = int(now // 3600)
    same = bool(row) and row["hour"] == hour
    budget = row["budget"] if same else hour_budget(rng)
    used = (row["used"] if same else 0) + 1
    return hour, budget, used, now + next_gap(budget, rng)


async def lookup_names(active: list[str]) -> list[str]:
    """The active accounts a read may use. The tracker's own reads: its burners. API lookups: the lookup accounts,
    never the burners (only with XCRAWL_LOOKUP_FALLBACK=1 while the pool has never had a lookup account). Lookup
    accounts that all got banned do not hand their reading to the burners: that is how both would go."""
    roles = await store.roles()
    if TRACKER.get():
        return [u for u in active if roles.get(u, "tracker") == "tracker"]
    if FOLLOWS.get():
        own = [u for u in active if roles.get(u) == "follows" or (BATCH.get() and roles.get(u) == "batch")]
        if own or not config.FOLLOWS_ON_BURNERS:
            return own
        return [u for u in active if roles.get(u, "tracker") == "tracker"]
    if any(r == "lookup" for r in roles.values()):
        return [u for u in active if roles.get(u) == "lookup"]
    return active if config.LOOKUP_FALLBACK else []


class LookupPool(AccountsPool):
    def __init__(self, *a, **kw):
        super().__init__(*a, **kw)
        self._pick = asyncio.Lock()
        self.next_free_at: float | None = None  # when the last refused lookup could have been served
        # (account, queue) mid-request: twscrape locks it for a placeholder 15 min until it answers, which is not
        # when it is free again (its rest is), so a refusal must not quote that lock as the wait
        self._busy: set[tuple[str, str]] = set()

    async def unlock(self, username: str, queue: str, req_count=0):
        self._busy.discard((username, queue))
        return await super().unlock(username, queue, req_count)

    async def lock_until(self, username: str, queue: str, unlock_at: int, req_count=0):
        self._busy.discard((username, queue))
        return await super().lock_until(username, queue, unlock_at, req_count)

    async def _take(self, queue: str, name: str):
        acc = await self._get_and_lock(queue, name)
        if acc:
            self._busy.add((name, queue))
        return acc

    async def get_for_queue(self, queue: str):
        if queue not in LOOKUP_QUEUES:
            return await super().get_for_queue(queue)
        async with self._pick:  # one choice at a time, so two lookups never take the same account's slot
            rows = await fetchall(self._db_file, f"""
                SELECT username, COALESCE(json_extract(locks, '$.{queue}') >= datetime('now'), 0) AS locked
                FROM accounts WHERE active = true""")
            names = await lookup_names([r["username"] for r in rows])
            locked = {r["username"] for r in rows if r["locked"]}
            free = [u for u in names if u not in locked]
            now = time.time()
            if TRACKER.get() or FOLLOWS.get():  # the trackers' own reads: any free account of theirs, no human-day pacing
                if not free:
                    self.next_free_at = now + 60
                    return None
                return await self._get_and_lock(queue, random.choice(free))
            busy = [u for u in names if (u, queue) in self._busy]
            pace = await store.lookup_pace(free + busy)
            if AGENT.get() and ready_count(free, pace, now) <= config.AGENT_RESERVE:
                # an agent's read never takes one of the last free accounts: those are for the owner's own services
                self.next_free_at = now + 30
                return None
            name, soonest = choose(free, pace, now)
            if name is None:
                # one mid-request is due again when it has answered and rested; every account locked by X: twscrape
                # knows when, we guess a minute
                due = [t for t in [soonest, *(max(now + 5, ready_at(u, pace.get(u), now)) for u in busy)] if t]
                self.next_free_at = min(due) if due else now + 60
                return None
            await store.save_lookup_pace(name, *charge(pace.get(name), now))
            if CLIENT.get():
                await store.charge_api_usage(CLIENT.get(), int(now // 3600))
            return await self._take(queue, name)

    async def get_for_queue_or_wait(self, queue: str):
        if AGENT.get() and queue in LOOKUP_QUEUES:
            # an agent does not wait: a 503 with Retry-After at once, the slot stays for the owner's own services
            acc = await self.get_for_queue(queue)
            if acc is None:
                raise NoAccountError(f"no lookup account free for an agent read ({queue})")
            return acc
        return await super().get_for_queue_or_wait(queue)

    async def lookup_status(self) -> list[dict]:
        """Per account: role, awake or when it wakes, this hour's use, when it may read next."""
        accs = await self.get_all()
        roles = await store.roles()
        names = await lookup_names([a.username for a in accs if a.active])
        pace = await store.lookup_pace([a.username for a in accs])
        now, hour = time.time(), int(time.time() // 3600)
        out = []
        for a in accs:
            row, wake = pace.get(a.username), wakes_at(a.username, now)
            out.append({
                "username": a.username, "role": roles.get(a.username, "tracker"), "active": a.active,
                "answers_lookups": a.username in names,
                "asleep_until": datetime.fromtimestamp(wake, timezone.utc).isoformat() if wake else None,
                "this_hour": {"used": row["used"], "budget": row["budget"]} if row and row["hour"] == hour else {"used": 0, "budget": None},
                "next_ok_in_s": max(0, round(ready_at(a.username, row, now) - now)),
                "lookups_total": row["total"] if row else 0,
            })
        return out
