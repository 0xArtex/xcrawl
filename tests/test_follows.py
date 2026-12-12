import asyncio

from xcrawl import config, engine, follows, lookup, store
from xcrawl.poller import hub


def page(ids):
    """A Following page as X returns it: user entries in order, plus a cursor entry to skip."""
    entries = [{"entryId": f"user-{i}", "content": {"itemContent": {"user_results": {"result": {"__typename": "User", "rest_id": i}}}}} for i in ids]
    entries.append({"entryId": "cursor-bottom-1", "content": {}})
    return {"data": {"user": {"result": {"timeline": {"timeline": {"instructions": [{"type": "TimelineAddEntries", "entries": entries}]}}}}}}


def test_page_ids_keep_x_order_and_new_follows_are_the_unseen_ones():
    assert follows.page_ids(page(["3", "2", "1"])) == ["3", "2", "1"]
    assert follows.page_ids({"data": {"user": {}}}) == []
    assert follows.new_follows({"1", "2"}, ["4", "3", "2", "1"]) == ["4", "3"]


def test_first_sight_is_a_baseline_then_a_moved_counter_alerts_the_new_ids(tmp_path, monkeypatch):
    pages = {}
    reads = []

    async def read_page(self, uid):
        reads.append(uid)
        ids = pages[uid]
        return ids, {i: {"id": i, "handle": f"u{i}", "name": f"User {i}"} for i in ids}
    monkeypatch.setattr(follows.FollowsTracker, "read_page", read_page)
    monkeypatch.setattr(config, "FOLLOWS_SWEEP_S", 3600)
    t = follows.FollowsTracker()

    async def run():
        await store.open_db(str(tmp_path / "x.db"))
        await store.track("alpha", "100", "Alpha", None, follows=True)
        q = hub.subscribe()
        row = (await store.follows_watched())[0]
        pages["100"] = ["3", "2", "1"]
        assert await t.check(row, 3, 1_000) == []            # the baseline: nothing is news
        assert await store.following_known("100") == {"1", "2", "3"}
        row = (await store.follows_watched())[0]
        assert row["following_count"] == 3 and row["follows_swept_ms"] == 1_000
        assert await t.check(row, 3, 2_000) == []            # unchanged counter inside the sweep window: no page read
        assert reads == ["100"]
        pages["100"] = ["5", "4", "3", "2", "1"]
        evs = await t.check(row, 5, 3_000)                   # moved: one page read, the two new ids, oldest first
        assert [e["user"]["id"] for e in evs] == ["4", "5"] and evs[0]["via"] == "count"
        assert reads == ["100", "100"]
        assert q.get_nowait()["follow"]["user"]["handle"] == "u4"
        assert [e["user"]["id"] for e in await store.follow_events()] == ["5", "4"]  # newest first on the feed
        assert await store.follow_events(author="alpha", before_ms=3_000) == []
        row = (await store.follows_watched())[0]
        pages["100"] = ["6", "5", "4", "3", "2", "1"]
        evs = await t.check(row, 5, 3_000 + 3600 * 1000 + 1)  # the sweep: the counter never moved (a follow + an unfollow)
        assert [e["user"]["id"] for e in evs] == ["6"] and evs[0]["via"] == "sweep"
        hub.unsubscribe(q)
        await store.untrack("alpha")
        assert await store.following_known("100") == set()
        await store.db.close()
    asyncio.run(run())


def test_tick_reads_every_counter_in_one_batch_and_skips_unknown_ones(tmp_path, monkeypatch):
    asked = []

    async def users_by_ids(ids):
        asked.append(list(ids))
        return [{"id": "100", "status": "live", "profile": {"id": "100", "following": 7}},
                {"id": "200", "status": "unknown", "profile": None}]
    checked = []

    async def check(self, row, count, now):
        checked.append((row["handle"], count))
        return []
    monkeypatch.setattr(engine, "users_by_ids", users_by_ids)
    monkeypatch.setattr(follows.FollowsTracker, "check", check)
    t = follows.FollowsTracker()

    async def run():
        await store.open_db(str(tmp_path / "x.db"))
        await store.track("alpha", "100", None, None, follows=True)
        await store.track("beta", "200", None, None, follows=True)
        await store.track("gamma", "300", None, None)   # posts only: not watched
        assert await t.tick() == 1
        assert asked == [["100", "200"]] and checked == [("alpha", 7)]
        assert t.status()["watched"] == 2 and t.status()["baseline_pending"] == 2
        await store.db.close()
    asyncio.run(run())


def test_tracked_flags_and_the_migration_survive_a_reopen(tmp_path):
    async def run():
        p = str(tmp_path / "x.db")
        await store.open_db(p)
        await store.track("a", "1", None, None)
        await store.track("b", "2", None, None, posts=False, follows=True)
        rows = {r["handle"]: r for r in await store.tracked()}
        assert (rows["a"]["posts"], rows["a"]["follows"]) == (True, False)
        assert (rows["b"]["posts"], rows["b"]["follows"]) == (False, True)
        await store.track("a", "1", "A", None)          # a refresh without flags keeps them
        assert await store.set_tracking("a", follows=True) == {**rows["a"], "name": "A", "follows": True}
        assert await store.set_tracking("zzz", posts=False) is None
        assert [r["handle"] for r in await store.follows_watched()] == ["a", "b"]
        await store.db.close()
        await store.open_db(p)                           # the ALTER TABLEs are idempotent
        assert {r["handle"] for r in await store.follows_watched()} == {"a", "b"}
        await store.db.close()
    asyncio.run(run())


def test_follows_reads_go_to_the_follows_accounts_and_to_the_burners_only_when_lent(tmp_path, monkeypatch):
    async def names(active):
        lookup.FOLLOWS.set(True)  # in its own task, as the tracker's run() does
        return await lookup.lookup_names(active)

    async def run():
        await store.open_db(str(tmp_path / "x.db"))
        await store.set_role("l1", "lookup")
        await store.set_role("f1", "follows")
        assert await asyncio.create_task(names(["b1", "l1", "f1"])) == ["f1"]
        assert await lookup.lookup_names(["b1", "l1", "f1"]) == ["l1"]      # an API lookup never takes a follows account
        await store.set_role("f1", "lookup")
        monkeypatch.setattr(config, "FOLLOWS_ON_BURNERS", False)
        assert await asyncio.create_task(names(["b1", "l1", "f1"])) == []   # nothing lent: the tracker idles
        monkeypatch.setattr(config, "FOLLOWS_ON_BURNERS", True)
        assert await asyncio.create_task(names(["b1", "l1", "f1"])) == ["b1"]
        await store.db.close()
    asyncio.run(run())
