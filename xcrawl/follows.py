"""The following tracker: who a watched account starts following, within seconds.

X has no notification for "A followed B", so this is polling, made cheap by X's batch profile read
(engine.users_by_ids): ONE read returns the following counters of up to BATCH_MAX watched accounts. A
counter that moved earns a read of that account's Following page (newest first); the ids there that
were never seen are the new follows, alerted on the stream as {"type": "follow"} and stored. Every
FOLLOWS_SWEEP_S an account gets a page read anyway: a follow and an unfollow between two counter reads
cancel out, and the sweep catches what the counter missed.

Accounts: role "follows" (python -m xcrawl import ... --role follows), any free one at random, unpaced
(X's own per-endpoint limits apply through twscrape's locks). Each may spend FOLLOWS_READS_PER_HOUR, so
the tick between batch reads is 3600 / (accounts * that), at least FOLLOWS_MIN_TICK_S: three accounts at
240/h check a 100-account list every 5 s, twelve every 1.25 s. With no follows account the tracker
idles, unless FOLLOWS_ON_BURNERS=1 lends it the live tracker's burners.

An account's first page read is its baseline (its newest FOLLOWS_PAGE follows): nothing there is news,
only ids that appear later are. More than FOLLOWS_PAGE new follows between two reads lose the oldest.
"""
import asyncio
import logging

from twscrape.accounts_pool import NoAccountError
from twscrape.models import parse_users

from . import config, engine, lookup, store
from .poller import hub

log = logging.getLogger("xcrawl.follows")


def page_ids(j: dict) -> list[str]:
    """User ids of a Following page in X's order (newest follow first)."""
    out = []
    try:
        ins = j["data"]["user"]["result"]["timeline"]["timeline"]["instructions"]
    except (KeyError, TypeError):
        return out
    for i in ins:
        for e in i.get("entries") or []:
            if not str(e.get("entryId", "")).startswith("user-"):
                continue
            r = (((e.get("content") or {}).get("itemContent") or {}).get("user_results") or {}).get("result") or {}
            if r.get("rest_id"):
                out.append(str(r["rest_id"]))
    return out


def new_follows(known: set[str], page: list[str]) -> list[str]:
    """Ids on the page that were never seen, newest first."""
    return [i for i in page if i not in known]


class FollowsTracker:
    def __init__(self):
        self.task: asyncio.Task | None = None
        self.reads = {"counts": 0, "pages": 0}
        self.events = 0
        self.last_tick_ms = 0
        self.tick_s: float | None = None
        self.accounts = 0
        self.on_burners = False
        self.watched = 0
        self.baseline_pending = 0
        self.last_error: str | None = None
        self.use_lookup_pool = False  # a one-off test run: read through the lookup accounts, paced, instead

    async def account_names(self) -> list[str]:
        roles = await store.roles()
        active = [a.username for a in await engine.api.pool.get_all() if a.active]
        own = [u for u in active if roles.get(u) == "follows"]
        self.on_burners = not own and config.FOLLOWS_ON_BURNERS
        if own or not config.FOLLOWS_ON_BURNERS:
            return own
        return [u for u in active if roles.get(u, "tracker") == "tracker"]

    async def read_page(self, uid: str) -> tuple[list[str], dict[str, dict]]:
        """One read: the newest FOLLOWS_PAGE follows of uid, as (ids in X's order, id -> profile dict)."""
        rep = None
        gen = engine.api.following_raw(int(uid), kv={"count": config.FOLLOWS_PAGE})
        try:
            async for rep in gen:
                break
        finally:
            await gen.aclose()
        if rep is None:
            raise engine.Unavailable("no pool account answered")
        self.reads["pages"] += 1
        j = rep.json()
        users = {u.id_str: engine.user_dict(u) for u in parse_users(j)}
        return page_ids(j), users

    async def check(self, row: dict, count: int, now: int):
        """One watched account against its last known counter: a page read when it moved or the sweep is due."""
        uid, prev = row["user_id"], row.get("following_count")
        swept = row.get("follows_swept_ms") or 0
        if prev is not None and count == prev and now - swept < config.FOLLOWS_SWEEP_S * 1000:
            await store.save_follows_state(uid, count, now)
            return []
        ids, users = await self.read_page(uid)
        at = store.now_ms()  # the alert's time is when the page answered, not when the tick began
        known = await store.following_known(uid)
        fresh = new_follows(known, ids)
        await store.following_add(uid, ids, at)
        await store.save_follows_state(uid, count, now, swept_ms=now)
        if prev is None or not known:  # first sight: the baseline, nothing on it is news
            log.info("@%s follows baseline: %d of %s", row["handle"], len(ids), count)
            return []
        out = []
        for fid in reversed(fresh):  # oldest of the new ones first, so the stream reads in order
            ev = {"id": f"{uid}:{fid}:{at}", "at_ms": at,
                  "by": {"id": uid, "handle": row["handle"], "name": row.get("name"), "avatar": row.get("avatar")},
                  "user": users.get(fid) or {"id": fid}, "following_count": count,
                  "via": "count" if count != prev else "sweep"}
            await store.add_follow_event(ev)
            hub.publish({"type": "follow", "follow": ev})
            self.events += 1
            out.append(ev)
            log.info("@%s followed @%s", row["handle"], (users.get(fid) or {}).get("handle", fid))
        return out

    async def tick(self) -> int:
        """One pass over the watched accounts: their counters in one read per BATCH_MAX, pages where due.
        Returns the batch reads made (0 with nothing to watch)."""
        rows = await store.follows_watched()
        self.watched = len(rows)
        self.baseline_pending = sum(1 for r in rows if r.get("following_count") is None)
        if not rows:
            return 0
        by_id = {r["user_id"]: r for r in rows}
        ids = list(by_id)
        now = store.now_ms()
        res = await engine.users_by_ids(ids)
        reads = (len(ids) + config.BATCH_MAX - 1) // config.BATCH_MAX
        self.reads["counts"] += reads
        for r in res:
            prof = r.get("profile")
            if not prof or prof.get("following") is None:
                continue  # suspended, unavailable, or an id X leaves empty: the counter is unknown this round
            try:
                await self.check(by_id[r["id"]], prof["following"], now)
            except (engine.Unavailable, NoAccountError) as e:
                self.last_error = str(e)[:160]
                break
            except Exception as e:  # noqa: BLE001 -- one account's page must not stop the rest
                self.last_error = str(e)[:160]
                log.warning("follows check @%s: %s", by_id[r["id"]]["handle"], e)
        self.last_tick_ms = store.now_ms()
        return reads

    async def run(self):
        if not self.use_lookup_pool:
            lookup.FOLLOWS.set(True)  # this task's reads go to the follows accounts (lookup.py)
        idle_logged = False
        while True:
            try:
                names = await self.account_names()
                self.accounts = len(names)
                if not names and not self.use_lookup_pool:
                    if not idle_logged:
                        log.info("follows tracker idle: no account in role follows (XCRAWL_FOLLOWS_ON_BURNERS=1 lends the burners)")
                        idle_logged = True
                    self.tick_s = None
                    await asyncio.sleep(15)
                    continue
                idle_logged = False
                self.tick_s = max(config.FOLLOWS_MIN_TICK_S, 3600 / (max(1, len(names)) * config.FOLLOWS_READS_PER_HOUR))
                reads = await self.tick()
                await asyncio.sleep(self.tick_s * reads if reads else 15)
            except asyncio.CancelledError:
                raise
            except (engine.Unavailable, NoAccountError) as e:
                self.last_error = str(e)[:160]
                await asyncio.sleep(10)
            except Exception as e:  # noqa: BLE001
                self.last_error = str(e)[:160]
                log.warning("follows tracker: %s", e)
                await asyncio.sleep(5)

    def start(self):
        self.task = asyncio.create_task(self.run())

    async def stop(self):
        if self.task:
            self.task.cancel()
            await asyncio.gather(self.task, return_exceptions=True)

    def status(self) -> dict:
        return {"accounts": self.accounts, "on_burners": self.on_burners, "watched": self.watched,
                "baseline_pending": self.baseline_pending, "tick_s": round(self.tick_s, 2) if self.tick_s else None,
                "reads": dict(self.reads), "events": self.events, "last_tick_ms": self.last_tick_ms, "last_error": self.last_error}


tracker = FollowsTracker()
