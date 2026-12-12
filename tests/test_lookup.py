import asyncio
import random
import time
from collections import Counter
from datetime import datetime, timezone

from xcrawl import config, lookup
from xcrawl.accounts import pair

DAY = 86400
T0 = datetime(2026, 10, 10, tzinfo=timezone.utc).timestamp()


def test_each_account_sleeps_its_hours_and_the_pool_never_sleeps_at_once():
    names = [f"acc{i}" for i in range(20)]
    lo, hi = config.LOOKUP_SLEEP_H
    minutes = range(0, 3 * DAY, 60)
    asleep = {u: [lookup.wakes_at(u, T0 + m) is not None for m in minutes] for u in names}
    for u in names:
        day2 = sum(asleep[u][1440:2880]) / 60  # a whole day in the middle: no edge effects
        assert lo - 3 <= day2 <= hi + 3  # a window can straddle midnight, so a calendar day sees part of two
    assert all(any(not asleep[u][i] for u in names) for i in range(len(minutes)))
    assert len({round(lookup.sleep_window(u, lookup.date(2026, 10, 10))[0] % DAY / 3600) for u in names}) >= 8  # bedtimes spread


def test_choose_skips_resting_spent_and_sleeping_accounts():
    now = T0 + 12 * 3600
    hour = int(now // 3600)
    sleeping = next(u for u in (f"s{i}" for i in range(500)) if lookup.wakes_at(u, now))
    awake = [u for u in (f"a{i}" for i in range(50)) if not lookup.wakes_at(u, now)][:4]
    rows = {u: {"hour": hour, "budget": 30, "used": 30 if u == awake[0] else 1, "next_at": now + (100 if u == awake[1] else -1), "total": 1} for u in awake}
    picks = Counter(lookup.choose(awake + [sleeping], rows, now, random.Random(i))[0] for i in range(200))
    assert set(picks) == set(awake[2:])  # awake[0] spent its hour, awake[1] is resting, the sleeper sleeps
    # nobody free: the soonest is the resting one, 100 s out
    u, at = lookup.choose(awake[:2], rows, now)
    assert u is None and at == now + 100


def test_charge_starts_each_hour_fresh():
    rng = random.Random(1)
    now = T0 + 5 * 3600 + 10
    h, budget, used, nxt = lookup.charge(None, now, rng)
    assert h == int(now // 3600) and used == 1 and 1 <= budget <= config.LOOKUP_HOURLY[1] and nxt > now
    row = {"hour": h, "budget": budget, "used": used, "next_at": nxt}
    assert lookup.charge(row, now + 60, rng)[1:3] == (budget, 2)
    assert lookup.charge(row, now + 3600, rng)[2] == 1


def test_gaps_fill_about_the_budget():
    rng = random.Random(7)
    for budget in (15, 30, 40):
        gaps = [lookup.next_gap(budget, rng) for _ in range(20000)]
        per_hour = 3600 / (sum(gaps) / len(gaps))
        assert 0.75 * budget <= per_hour <= 0.95 * budget


def test_a_day_of_demand_is_spread_over_every_account_and_no_hour_overdrawn():
    rng = random.Random(3)
    names = [f"acc{i}" for i in range(10)]
    rows, served, refused, per_hour = {}, Counter(), 0, Counter()
    t = T0
    while t < T0 + DAY:
        t += rng.expovariate(1 / 60)  # a lookup a minute; 10 accounts serve ~2,300 a day flat out (~9-10 per account-hour)
        u, _ = lookup.choose(names, rows, t, rng)
        if not u:
            refused += 1
            continue
        h, b, used, nxt = lookup.charge(rows.get(u), t, rng)
        rows[u] = {"hour": h, "budget": b, "used": used, "next_at": nxt}
        served[u] += 1
        per_hour[(u, h)] += 1
        assert used <= b
    assert len(served) == 10 and max(served.values()) < 2 * min(served.values())
    assert sum(served.values()) > 0.9 * (sum(served.values()) + refused)


def test_api_lookups_never_reach_the_burners_and_the_tracker_reads_never_wait_for_them(tmp_path, monkeypatch):
    from xcrawl import store

    async def tracker_read(active):
        lookup.TRACKER.set(True)  # in its own task, as server.track runs each handle
        return await lookup.lookup_names(active)

    async def run():
        await store.open_db(str(tmp_path / "x.db"))
        assert await lookup.lookup_names(["b1", "b2"]) == []  # no lookup account yet: the API waits, the burners stay the tracker's
        monkeypatch.setattr(config, "LOOKUP_FALLBACK", True)
        assert await lookup.lookup_names(["b1", "b2"]) == ["b1", "b2"]  # lent on purpose
        monkeypatch.setattr(config, "LOOKUP_FALLBACK", False)
        await store.set_role("l1", "lookup")
        await store.set_role("l2", "lookup")
        assert await lookup.lookup_names(["b1", "b2", "l1", "l2"]) == ["l1", "l2"]
        assert await lookup.lookup_names(["b1", "b2"]) == []  # lookup accounts banned: never back onto the burners
        assert await asyncio.create_task(tracker_read(["b1", "b2", "l1", "l2"])) == ["b1", "b2"]  # the tracker's own read
        assert await lookup.lookup_names(["b1", "b2", "l1", "l2"]) == ["l1", "l2"]  # the flag stayed in that task
        await store.db.close()
    asyncio.run(run())


def test_pairing_counts_accounts_already_on_a_proxy():
    accs = [{"username": str(i)} for i in range(3)]
    assert [p for _, p in pair(accs[:2], ["p0", "p1", "p2", "p3"], 1, {"p0": 1, "p2": 2})] == ["p1", "p3"]
    assert [p for _, p in pair(accs, ["p0", "p1"], 2, {"p0": 1})] == ["p0", "p1", "p1"]
    import pytest
    with pytest.raises(ValueError, match="taken by accounts already in the pool"):
        pair(accs, ["p0", "p1", "p2", "p3"], 1, {"p0": 1, "p2": 2})


def test_a_refusal_quotes_when_an_account_mid_request_is_due_not_its_15_min_lock(tmp_path, monkeypatch):
    from xcrawl import store
    monkeypatch.setattr(lookup, "wakes_at", lambda u, t: None)  # both awake, whatever the hour the test runs
    q = "UserByScreenName"

    async def run():
        await store.open_db(str(tmp_path / "x.db"))
        try:  # an open aiosqlite thread keeps a failed run from exiting
            pool = lookup.LookupPool(str(tmp_path / "accounts.db"))
            for u in ("l1", "l2"):
                await pool.add_account(u, "p", f"{u}@e.x", "ep", cookies="auth_token=a; ct0=b")
                await store.set_role(u, "lookup")
            took = (await pool.get_for_queue(q)).username
            other = "l2" if took == "l1" else "l1"
            now, hour = time.time(), int(time.time() // 3600)
            await store.save_lookup_pace(took, hour, 30, 1, now + 100)    # answers, then rests 100 s
            await store.save_lookup_pace(other, hour, 30, 1, now + 600)   # on a 10 min break
            assert await pool.get_for_queue(q) is None
            assert now + 90 < pool.next_free_at < now + 110             # not the break, not twscrape's 15 min lock
            await pool.unlock(took, q)                                    # it answered: free of the lock, still resting
            assert await pool.get_for_queue(q) is None and now + 90 < pool.next_free_at < now + 110
        finally:
            await store.db.close()
    asyncio.run(run())
