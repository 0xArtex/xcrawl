import asyncio
import time

from xcrawl import config, engine, poller, store
from xcrawl.poller import loss_hold, pace_wait

H = 3600.0


def test_one_lost_burner_holds_follows_for_hours_and_two_for_a_day(monkeypatch):
    monkeypatch.setattr(config, "LOSS_HOLD_S", 6 * H)
    monkeypatch.setattr(config, "LOSS_WINDOW_S", 24 * H)
    monkeypatch.setattr(config, "LOSS_TRIP", 2)
    now = 1_000_000.0
    assert loss_hold(now, []) is None
    one = loss_hold(now, [now - 60])
    assert one["until"] == now - 60 + 6 * H and one["lost"] == 1 and not one["tripped"]
    assert loss_hold(now, [now - 7 * H]) is None                     # the hold after one loss has run out
    two = loss_hold(now, [now - 7 * H, now - 60])                    # 2026-11-18: the second lock came 8 minutes later
    assert two["tripped"] and two["until"] == now - 60 + 24 * H and two["lost"] == 2
    assert loss_hold(now, [now - 25 * H, now - 7 * H]) is None       # a loss older than the window no longer counts
    # `follows resume`: what was lost before it is forgiven, a loss after it holds again
    assert loss_hold(now, [now - 120, now - 60], released_at=now - 30) is None
    assert loss_hold(now, [now - 120, now - 60, now - 10], released_at=now - 30)["lost"] == 1


def test_pace_wait_frees_a_slot_an_hour_after_the_oldest_action_in_the_cap():
    now = 1_000_000.0
    assert pace_wait(now, [], 20) == 0
    assert pace_wait(now, [now - 100, now - 50], 3) == 0
    assert pace_wait(now, [now - 3000, now - 100, now - 50], 3) == 600   # full: the oldest of the three leaves in 600 s
    assert pace_wait(now, [now - 4000, now - 100, now - 50], 3) == 0     # older than an hour: not counted
    assert pace_wait(now, [now - 3000, now - 2000, now - 100, now - 50], 3) == 1600
    assert pace_wait(now, [], 0) == 3600


class FakeSession:
    def __init__(self):
        self.followed, self.closed = [], 0
        self.answers = []  # what the list read answers, in turn: posts, or an exception it raises

    async def follow(self, uid, notify=False):
        self.followed.append(uid)

    async def latest(self, list_id):
        a = self.answers.pop(0) if self.answers else []
        if isinstance(a, Exception):
            raise a
        return a

    async def rest(self, method, path, **kw):  # users/lookup as X answered a suspended burner on 2026-11-18
        raise RuntimeError(f"{path} http 404: {{'errors': [{{'message': 'Sorry, that page does not exist', 'code': 34}}]}}")

    def budget(self, name):
        return None

    async def close(self):
        self.closed += 1
        if self.closed > 1:
            raise TypeError("closed twice")


class FakePool:
    def __init__(self):
        self.inactive = []

    async def set_active(self, name, on):
        self.inactive.append(name)


def burner(name):
    b = poller.Burner.__new__(poller.Burner)
    b.username, b.session, b.follow_task, b.list_id = name, FakeSession(), None, f"list-{name}"
    b.x_state, b.x_state_at, b.skip, b.follow_pause_until = {}, 0.0, {}, 0.0
    b.busy, b.next_ok, b.paused_until = set(), {}, {}
    b.reads, b.errors = {f: 0 for f in poller.FEEDS}, {f: 0 for f in poller.FEEDS}
    b.last_error, b.last_ok, b.last_error_at = None, 0.0, 0.0
    b.streak, b.checked_at, b.check_gap = 0, 0.0, config.SUSPECT_GAP_S
    b.quiet_until, b.list_skip = 0.0, {}
    b.state_gap, b.state_retry_at = 0.0, 0.0
    return b


class LookupSession(FakeSession):
    """users/lookup as X answers it: the ids it finds, following with the bell on, and 404 (17) for a read in which it
    finds none of them. `fail` makes every read answer what a suspended burner got instead."""

    def __init__(self, gone=(), fail=False):
        super().__init__()
        self.gone, self.fail, self.asked = set(gone), fail, []

    async def rest(self, method, path, params=None, **kw):
        ids = params["user_id"].split(",")
        self.asked.append((time.time(), len(ids)))
        if self.fail:
            return await super().rest(method, path)
        found = [{"id_str": u, "following": True, "notifications": True} for u in ids if u not in self.gone]
        if not found:
            raise RuntimeError(f"{path} http 404: {{'errors': [{{'code': 17, 'message': 'No user matches for specified terms.'}}]}}")
        return None, found


def test_a_lookup_read_x_finds_nobody_in_leaves_those_accounts_unfollowed_and_keeps_the_rest():
    t, a = poller.Tracker(), burner("a")
    ids = {f"{i:03d}" for i in range(101)}

    async def run():
        # 101 ids are read as 51 + 50, so the last id is never asked on its own
        a.session = LookupSession(gone={"100"})
        await t.read_x_state(a, ids)
        assert [n for _, n in a.session.asked] == [51, 50] and len(a.x_state) == 100 and "100" not in a.x_state
        # a whole read of accounts X no longer has: the other read still counts
        a.session = LookupSession(gone={f"{i:03d}" for i in range(51, 101)})
        await t.read_x_state(a, ids)
        assert len(a.x_state) == 51 and a.watching() == 51 and a.x_state_at > 0
        # 200 ids are still two reads of 100
        a.session = LookupSession()
        await t.read_x_state(a, {f"{i:03d}" for i in range(200)})
        assert [n for _, n in a.session.asked] == [100, 100]
    asyncio.run(run())


def test_a_follow_state_that_cannot_be_read_is_asked_again_after_a_wait_that_doubles(tmp_path, monkeypatch):
    t, a, prof = suspect_setup(monkeypatch, "live")
    t.tracked_ids = {"1": "someone"}
    a.session = LookupSession(fail=True)
    clock = [1000.0]
    slept = []

    async def sleep(s):
        slept.append(s)
        clock[0] += s
        if len(a.session.asked) >= 8:
            raise asyncio.CancelledError
    monkeypatch.setattr(poller.time, "time", lambda: clock[0])
    monkeypatch.setattr(poller.asyncio, "sleep", sleep)
    monkeypatch.setattr(poller.random, "uniform", lambda lo, hi: 0)

    async def run():
        await store.open_db(str(tmp_path / "x.db"))
        try:
            await t.follow_worker(a)
        except asyncio.CancelledError:
            pass
        at = [w for w, _ in a.session.asked]
        assert [b - a_ for a_, b in zip(at, at[1:])] == [60, 120, 240, 480, 960, 1800, 1800]
        assert "a" in t.burners and a.state_gap == 1800 and a.x_state == {}
        # one good read starts the wait over
        a.session = LookupSession()
        a.state_retry_at = 0.0
        a.session.asked = []
        try:
            await t.follow_worker(a)
        except asyncio.CancelledError:
            pass
        assert a.state_gap == 0 and a.x_state == {"1": (True, True)}
        await store.db.close()
    asyncio.run(run())


def test_a_retired_burner_stops_the_others_following_and_the_caps_pace_them_after(tmp_path, monkeypatch):
    monkeypatch.setattr(engine.api, "pool", FakePool())
    monkeypatch.setattr(config, "FOLLOWS_POOL_HOURLY", 3)
    monkeypatch.setattr(config, "FOLLOWS_BURNER_HOURLY", 2)
    t = poller.Tracker()
    a, b, c = burner("a"), burner("b"), burner("c")
    t.burners = {"a": a, "b": b, "c": c}

    async def run():
        await store.open_db(str(tmp_path / "x.db"))
        assert await t.follow_wait(a) == 0
        # the pace: one burner 2 an hour, the pool 3
        await t.follow_one(a, "1", True)
        await t.follow_one(a, "2", True)
        assert 3500 < await t.follow_wait(a) <= 3600 and await t.follow_wait(b) == 0
        await t.follow_one(b, "3", True)
        assert 3500 < await t.follow_wait(b) <= 3600 and 3500 < await t.follow_wait(c) <= 3600
        # X locks c: retired once however many reads report it, and nobody follows for LOSS_HOLD_S
        await asyncio.gather(t.retire(c, "@c: http 403 (326) locked"), t.retire(c, "@c: http 403 (326) locked"))
        assert engine.api.pool.inactive == ["c"] and c.session.closed == 1 and "c" not in t.burners
        assert len(await store.losses(0)) == 1
        assert config.LOSS_HOLD_S - 60 < await t.follow_wait(a) <= config.LOSS_HOLD_S
        assert t.hold["accounts"] == ["c"] and not t.hold["tripped"]
        await t.retire(b, "@b: http 403 (326) locked")
        assert t.hold["tripped"] and await t.follow_wait(a) > config.LOSS_HOLD_S
        # the operator ends the hold: the hourly caps are what is left
        await store.kv_set("follows_released_at", str(store.now_ms() / 1000 + 1))
        assert 3500 < await t.follow_wait(a) <= 3600 and t.hold is None
        await store.db.close()
    asyncio.run(run())


# what a suspended burner's list read answered about 90% of the time on 2026-11-18 (the rest: an empty 200)
LIST_404 = "ListLatestTweetsTimeline http 404: not JSON (0 bytes) ''"


class FakeProfile:
    """engine.profile: (status, profile), or raises what it was given."""

    def __init__(self, status):
        self.status, self.asked = status, []

    async def __call__(self, handle):
        self.asked.append(handle)
        if isinstance(self.status, Exception):
            raise self.status
        return self.status, None


def suspect_setup(monkeypatch, status):
    monkeypatch.setattr(engine.api, "pool", FakePool())
    monkeypatch.setattr(config, "SUSPECT_AFTER", 3)
    monkeypatch.setattr(config, "SUSPECT_GAP_S", 600.0)
    monkeypatch.setattr(config, "SUSPECT_GAP_MAX_S", 6 * H)
    prof = FakeProfile(status)
    monkeypatch.setattr(engine, "profile", prof)
    t = poller.Tracker()
    a = burner("a")
    t.burners = {"a": a}
    return t, a, prof


def fails(n, text="ListLatestTweetsTimeline http 502: proxy error"):
    return [RuntimeError(text) for _ in range(n)]


def test_a_burner_x_suspended_is_retired_after_three_failed_reads_in_a_row(tmp_path, monkeypatch):
    t, a, prof = suspect_setup(monkeypatch, "suspended")
    a.session.answers = fails(3, LIST_404)

    async def run():
        await store.open_db(str(tmp_path / "x.db"))
        await t.read(a, "list")
        await t.read(a, "list")
        assert prof.asked == [] and "a" in t.burners and a.streak == 2
        await t.read(a, "list")
        assert prof.asked == ["a"] and "a" not in t.burners and engine.api.pool.inactive == ["a"] and a.session.closed == 1
        (loss,) = await store.losses(0)
        assert loss["account"] == "a" and "suspended" in loss["why"] and LIST_404 in loss["why"] and len(loss["why"]) < 300
        assert t.hold["accounts"] == ["a"] and t.hold["reasons"] == {"a": "suspended"}
        await store.db.close()
    asyncio.run(run())


def test_a_live_burner_stays_and_is_asked_again_only_after_a_gap_that_doubles(monkeypatch):
    t, a, prof = suspect_setup(monkeypatch, "live")

    async def run():
        a.session.answers = fails(4)
        for _ in range(4):
            await t.read(a, "list")
        assert prof.asked == ["a"] and a.check_gap == 1200   # the third failure asked, the fourth came inside the gap
        a.checked_at -= 1200                                  # the gap has passed
        a.session.answers = fails(1)
        await t.read(a, "list")
        assert prof.asked == ["a", "a"] and a.check_gap == 2400
        a.session.answers = [[]]                              # a successful read ends the streak, but not yet the doubling:
        await t.read(a, "list")                               # a burner that reads fine while users/lookup keeps failing
        assert a.streak == 0 and a.check_gap == 2400          # must not be looked up every ten minutes
        a.checked_at -= 7 * H                                 # no check was needed for longer than SUSPECT_GAP_MAX_S
        a.session.answers = [[]]
        await t.read(a, "list")
        assert a.check_gap == 600
        a.checked_at = 0.0
        a.session.answers = fails(2)
        for _ in range(2):
            await t.read(a, "list")
        assert len(prof.asked) == 2                           # two in a row is not enough
        a.check_gap = 5 * H                                   # the gap never grows past SUSPECT_GAP_MAX_S
        a.session.answers = fails(1)
        await t.read(a, "list")
        assert len(prof.asked) == 3 and a.check_gap == 6 * H
        assert "a" in t.burners and engine.api.pool.inactive == []
    asyncio.run(run())


def test_a_profile_read_that_fails_retires_nothing_and_keeps_the_gap(monkeypatch, caplog):
    t, a, prof = suspect_setup(monkeypatch, engine.Unavailable("no pool account answered"))

    async def run():
        a.session.answers = fails(4, LIST_404)
        for _ in range(4):
            await t.read(a, "list")                           # nothing escapes the reader
        assert prof.asked == ["a"] and "a" in t.burners and a.check_gap == 600 and engine.api.pool.inactive == []
        assert sum("could not be read" in r.getMessage() for r in caplog.records) == 1
        a.checked_at -= 600
        a.session.answers = fails(1, LIST_404)
        await t.read(a, "list")
        assert prof.asked == ["a", "a"] and a.check_gap == 600
    asyncio.run(run())


def test_a_404_from_users_lookup_in_the_follow_worker_checks_at_once(tmp_path, monkeypatch):
    t, a, prof = suspect_setup(monkeypatch, "suspended")
    monkeypatch.setattr(poller.random, "uniform", lambda lo, hi: 0)
    b = burner("b")
    t.burners["b"], t.tracked_ids = b, {"1": "someone"}

    async def run():
        await store.open_db(str(tmp_path / "x.db"))
        b.streak = 1                                          # any other follow failure waits for the streak
        assert not await t.suspect(b, error="follow: database is locked") and prof.asked == []
        a.follow_task = asyncio.create_task(t.follow_worker(a))
        await asyncio.wait_for(a.follow_task, 5)              # it returns, no 60 s sleep after the retire
        assert a.streak == 1 and prof.asked == ["a"] and "a" not in t.burners and engine.api.pool.inactive == ["a"]
        (loss,) = await store.losses(0)
        assert "suspended" in loss["why"] and "users/lookup.json http 404" in loss["why"]
        await store.db.close()
    asyncio.run(run())


def test_the_hold_says_which_lost_accounts_x_suspended_and_which_it_locked(tmp_path):
    assert poller.loss_kind("X shows @s as suspended; it still logs in") == "suspended"
    assert poller.loss_kind("@s: http 403 (64) Your account is Suspended and is not permitted to access this feature.") == "suspended"
    assert poller.loss_kind("@l: http 403 {'errors': [{'code': 326, 'message': 'To protect our users from spam'}]}") == "locked"
    assert poller.loss_kind("@l: account locked") == "locked"
    assert poller.loss_kind("@g: http 401") == "lost" and poller.loss_kind(None) == "lost"
    assert poller.loss_kind("@bob3261: http 401") == "lost"   # digits in a name are not the code
    t = poller.Tracker()

    async def run():
        await store.open_db(str(tmp_path / "x.db"))
        await store.log_loss("s", "X shows @s as suspended; it still logs in, so X never refused its session. Last error: list: ...")
        await store.log_loss("l", "@l: http 403 (326) To protect our users from spam and other malicious activity, this account is temporarily locked.")
        await store.log_loss("g", "@g: http 401")
        await t.read_hold()
        fh = t.status()["follow_hold"]
        assert fh["reasons"] == {"s": "suspended", "l": "locked", "g": "lost"} and sorted(fh["accounts"]) == ["g", "l", "s"]
        assert {"until_ms", "lost", "tripped", "accounts", "why"} <= set(fh) and fh["lost"] == 3
        await store.db.close()
    asyncio.run(run())


def test_a_burner_back_from_a_loss_only_reads_for_a_day_and_a_restart_keeps_the_same_day(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "RETURN_QUIET_S", 24 * H)
    t = poller.Tracker()

    async def run():
        await store.open_db(str(tmp_path / "x.db"))
        assert await t.came_back("never") == 0.0                 # never lost: nothing to wait for
        await store.log_loss("a", "@a: http 200 (326) this account is temporarily locked")
        await asyncio.sleep(0.01)
        first = await t.came_back("a")
        assert abs(first - (time.time() + 24 * H)) < 5
        assert await poller.Tracker().came_back("a") == first    # a restart: the same day goes on, no new one and no early end
        await asyncio.sleep(0.01)
        await store.log_loss("a", "@a: locked again")            # lost again and back again: a new day
        await asyncio.sleep(0.01)
        assert await t.came_back("a") > first
        await store.db.close()
    asyncio.run(run())


def test_list_changes_are_one_at_a_time_for_the_pool_and_none_by_a_burner_just_back(monkeypatch):
    # 2026-11-23: nine unlocked burners were switched on 20 s apart, each added what its list lacked at once, and X
    # locked eight of them again on their second add
    members = {"list-a": {"u1"}, "list-b": {"u1"}, "list-c": {"u1"}}
    calls = []

    class ListSession(FakeSession):
        def __init__(self, name):
            super().__init__()
            self.name = name

        async def add_member(self, list_id, uid):
            calls.append((self.name, "add", uid))

        async def remove_member(self, list_id, uid):
            calls.append((self.name, "remove", uid))

    async def fake_members(list_id):
        return set(members[list_id])

    async def fake_added(list_id, uid):
        members[list_id].add(uid)

    async def fake_removed(list_id, uid):
        members[list_id].discard(uid)

    monkeypatch.setattr(store, "members", fake_members)
    monkeypatch.setattr(store, "member_added", fake_added)
    monkeypatch.setattr(store, "member_removed", fake_removed)
    monkeypatch.setattr(config, "LIST_WRITE_GAP_S", (30.0, 30.0))
    t = poller.Tracker()
    a, b, c = burner("a"), burner("b"), burner("c")
    for x in (a, b, c):
        x.session = ListSession(x.username)
    c.quiet_until = time.time() + 3600                           # c came back from a lock: it only reads
    t.burners = {"a": a, "b": b, "c": c}
    t.tracked_ids = {"u1": "one", "u2": "two", "u3": "three"}

    async def a_round():                                         # maintain(): every burner, every 15 s
        await asyncio.gather(*(t.sync_list(x) for x in (c, a, b)))

    async def run():
        await a_round()
        assert calls == [("a", "add", "u2")]                     # one change for the whole pool; c stays quiet though asked first
        await a_round()
        assert len(calls) == 1                                   # inside the gap nobody writes
        for _ in range(5):
            t.list_write_ok = 0.0                                # the gap has passed
            await a_round()
        assert calls == [("a", "add", "u2"), ("a", "add", "u3"), ("b", "add", "u2"), ("b", "add", "u3")]
        c.quiet_until = 0.0                                      # its day is over
        t.list_write_ok = 0.0
        await a_round()
        assert calls[-1] == ("c", "add", "u2")
    asyncio.run(run())


def test_a_burner_just_back_follows_nobody_but_its_follow_state_is_still_read(monkeypatch):
    t = poller.Tracker()
    a = burner("a")
    t.burners = {"a": a}
    t.tracked_ids = {"u1": "one"}
    sleeps, state_reads = [], []

    async def fake_sleep(s):
        sleeps.append(s)
        if len(sleeps) >= 2:                                     # the start-up wait, then the first wait of the loop
            raise asyncio.CancelledError

    async def fake_state(b, ids):
        state_reads.append(sorted(ids))
        b.x_state, b.x_state_at = {"u1": (False, False)}, time.time()

    async def nobody(_name):
        return set()

    async def none_today(_name):
        return 0

    async def no_wait(_b):
        return 0

    async def no_log(*_a):
        return None

    monkeypatch.setattr(store, "followed_by", nobody)
    monkeypatch.setattr(store, "follows_today", none_today)
    monkeypatch.setattr(store, "log_follow", no_log)
    monkeypatch.setattr(t, "read_x_state", fake_state)
    monkeypatch.setattr(t, "follow_wait", no_wait)
    monkeypatch.setattr(poller.asyncio, "sleep", fake_sleep)

    async def worker():
        sleeps.clear()
        try:
            await t.follow_worker(a)
        except asyncio.CancelledError:
            pass

    async def run():
        a.quiet_until = time.time() + 3600
        await worker()
        assert a.session.followed == [] and sleeps[1] == 30      # it waits, with an account it does not follow yet
        assert state_reads == [["u1"]]                           # the bell is only read for a burner known to follow someone
        a.quiet_until = 0.0
        await worker()
        assert a.session.followed == ["u1"]
    asyncio.run(run())


def test_a_lost_burner_stops_every_list_change_for_hours_and_follows_resume_ends_it(tmp_path, monkeypatch):
    # 2026-11-23: X locked one burner on its second list add; the follow hold did not cover lists, and the next seven
    # burners went on to make the same adds, each locked in turn
    monkeypatch.setattr(config, "LIST_HOLD_S", 6 * H)
    monkeypatch.setattr(config, "LIST_WRITE_GAP_S", (0.0, 0.0))
    calls = []

    class ListSession(FakeSession):
        async def add_member(self, list_id, uid):
            calls.append(uid)

    t = poller.Tracker()
    a = burner("a")
    a.session = ListSession()
    t.burners = {"a": a}
    t.tracked_ids = {"u1": "one", "u2": "two"}

    async def run():
        await store.open_db(str(tmp_path / "x.db"))
        await store.add_list("list-a", "a")
        await t.read_hold()
        assert t.list_hold_until == 0.0 and t.status()["list_hold_until_ms"] is None
        await t.sync_list(a)
        assert calls == ["u1"]                                   # nobody was lost: a list change goes through
        await store.log_loss("b", "@b: http 200 (326) this account is temporarily locked")
        await t.read_hold()
        assert abs(t.list_hold_until - (time.time() + 6 * H)) < 5 and t.status()["list_hold_until_ms"]
        await t.sync_list(a)
        assert calls == ["u1"]                                   # a burner was lost: no burner changes a list
        await store.kv_set("follows_released_at", str(time.time() + 1))  # python -m xcrawl follows resume
        await t.read_hold()
        await t.sync_list(a)
        assert calls == ["u1", "u2"]                             # the operator ended the hold: list changes go on
        await store.db.close()
    asyncio.run(run())


def test_read_only_no_burner_follows_or_changes_a_list_and_health_names_what_nothing_reads(monkeypatch):
    # 2026-11-24: every kind of write the unlocked burners tried got accounts locked again; the owner set read-only
    monkeypatch.setattr(config, "READ_ONLY", True)
    monkeypatch.setattr(config, "LIST_WRITE_GAP_S", (0.0, 0.0))
    members = {"list-a": {"u1"}}
    writes, sleeps, state_reads = [], [], []

    class WriteSession(FakeSession):
        async def add_member(self, list_id, uid):
            writes.append(("add", uid))

        async def remove_member(self, list_id, uid):
            writes.append(("remove", uid))

        async def follow(self, uid, notify=False):
            writes.append(("follow", uid))

        async def unfollow(self, uid):
            writes.append(("unfollow", uid))

    async def fake_members(list_id):
        return set(members[list_id])

    async def fake_sleep(s):
        sleeps.append(s)
        if len(sleeps) >= 2:
            raise asyncio.CancelledError

    async def fake_state(b, ids):
        state_reads.append(sorted(ids))
        b.x_state, b.x_state_at = {"u1": (True, True), "u2": (False, False), "u3": (False, False)}, time.time()

    async def nobody(_name):
        return set()

    monkeypatch.setattr(store, "members", fake_members)
    monkeypatch.setattr(store, "followed_by", nobody)
    t = poller.Tracker()
    a = burner("a")
    a.session = WriteSession()
    t.burners = {"a": a}
    t.tracked_ids = {"u1": "one", "u2": "two", "u3": "three"}   # u2 and u3 were added after everything stopped
    monkeypatch.setattr(t, "read_x_state", fake_state)

    async def run():
        await t.sync_list(a)                                     # two members to add, nobody quiet, no hold: still nothing
        await t.follow_one(a, "u2", True)                        # and nothing else may write either
        monkeypatch.setattr(poller.asyncio, "sleep", fake_sleep)
        try:
            await t.follow_worker(a)
        except asyncio.CancelledError:
            pass
        assert writes == [] and sleeps[1] == 30
        assert state_reads == [["u1", "u2", "u3"]]               # whom it follows is still read: the bell depends on it
        assert await t.find_unread() == []                       # on no list and followed by nobody: read directly
        st = t.status()
        assert st["read_only"] is True and st["direct"] == ["three", "two"] and st["unread"] == []
        a.x_state["u2"] = (True, False)                          # followed without the bell: the Following feed reads it
        await t.find_unread()
        assert t.direct == ["three"]
    asyncio.run(run())


def test_an_account_on_no_list_and_no_bell_is_read_directly_and_one_x_has_no_timeline_for_is_named(monkeypatch):
    # 2026-11-24: read-only since 14:28 UTC; an account added ten minutes before was on no list and nothing read it
    monkeypatch.setattr(config, "TIMELINE_GONE_S", 6 * H)
    members = {"list-a": {"u1"}}
    asked, got = [], []

    class TimelineSession(FakeSession):
        async def user_tweets(self, uid):
            asked.append(uid)
            if uid == "u4":
                raise poller.NoSuchUser("UserTweets u4: UserUnavailable")
            return [{"id": f"post-{len(asked)}", "author": {"id": uid}}]

    async def fake_members(list_id):
        return set(members[list_id])

    async def fake_ingest(posts, feed):
        got.extend((p["author"]["id"], feed) for p in posts)

    monkeypatch.setattr(store, "members", fake_members)
    t = poller.Tracker()
    a = burner("a")
    a.session = TimelineSession()
    a.x_state = {"u1": (True, True)}
    t.burners = {"a": a}
    t.tracked_ids = {"u1": "one", "u2": "two", "u3": "three", "u4": "four"}
    monkeypatch.setattr(t, "ingest", fake_ingest)

    async def run():
        assert t.eligible("timeline") == []                      # before the first look nobody is known to need it
        assert await t.find_unread() == [] and t.direct == ["four", "three", "two"]
        assert t.eligible("timeline") == [a]
        for _ in range(5):
            await t.read(a, "timeline")
        assert asked.count("u4") == 1 and {"u2", "u3"} <= set(asked) and "u1" not in asked   # each in turn; u1 is on the list
        assert got == [(u, "timeline") for u in asked if u != "u4"]
        assert a.reads["timeline"] == 4 and a.errors["timeline"] == 0   # an account X does not have is not the burner failing
        assert await t.find_unread() == ["four"] and t.direct == ["three", "two"]
        st = t.status()
        assert st["direct"] == ["three", "two"] and st["unread"] == ["four"]
        members["list-a"] = {"u1", "u2", "u3", "u4"}             # writes are back and every account is on a list
        await t.find_unread()
        assert t.direct == [] and t.unread == [] and t.eligible("timeline") == []
        n = len(asked)
        await t.read(a, "timeline")                              # a read scheduled just before: nobody is left to ask about
        assert len(asked) == n
    asyncio.run(run())
