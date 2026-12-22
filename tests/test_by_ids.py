"""GET /profiles/by_ids: many profiles in one read, through the follows accounts, spaced."""
import asyncio
from types import SimpleNamespace

import httpx

from xcrawl import config, engine, follows, keys, lookup, server, store


def call(monkeypatch, paths, gap=0.0, answer=None):
    seen, naps = [], []

    async def users_by_ids(ids):
        seen.append((list(ids), lookup.FOLLOWS.get() and lookup.BATCH.get(), lookup.TRACKER.get()))
        if answer:
            raise answer
        return [{"id": i, "status": "live", "profile": {"id": i, "handle": f"u{i}", "posts": 5, "_tw": {"id": i}}} if i != "9"
                else {"id": i, "status": "unknown", "profile": None} for i in ids]

    async def nap(s):
        naps.append(s)
    monkeypatch.setattr(engine, "users_by_ids", users_by_ids)
    monkeypatch.setattr(config, "BY_IDS_GAP_S", gap)
    monkeypatch.setattr(server, "_by_ids", {"lock": asyncio.Lock(), "at": 0.0})
    monkeypatch.setattr(server.asyncio, "sleep", nap)

    async def run():
        server.app.dependency_overrides[keys.admin] = lambda: None
        try:
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=server.app), base_url="http://xcrawl") as c:
                return [await c.get(p) for p in paths]
        finally:
            server.app.dependency_overrides.clear()
    return asyncio.run(run()), seen, naps


def test_one_read_through_the_follows_accounts_answers_every_id(monkeypatch):
    (r,), seen, _ = call(monkeypatch, ["/profiles/by_ids?ids=12,9,12,34"])
    assert r.status_code == 200
    assert seen == [(["12", "9", "34"], True, False)], "one read, a repeated id once, in the follows lane"
    assert [(u["id"], u["status"]) for u in r.json()["users"]] == [("12", "live"), ("9", "unknown"), ("34", "live")]
    assert r.json()["users"][0]["profile"] == {"id": "12", "handle": "u12", "posts": 5}
    assert (lookup.FOLLOWS.get(), lookup.BATCH.get()) == (False, False), "the lane is the request's own"


def test_two_reads_are_spaced_and_bad_lists_read_nothing(monkeypatch):
    rs, seen, naps = call(monkeypatch, ["/profiles/by_ids?ids=1", "/profiles/by_ids?ids=2"], gap=15)
    assert [r.status_code for r in rs] == [200, 200] and len(seen) == 2
    assert len(naps) == 1 and 13 < naps[0] <= 15
    many = ",".join(str(i) for i in range(1, config.BATCH_MAX + 2))
    rs, seen, _ = call(monkeypatch, ["/profiles/by_ids?ids=jack", "/profiles/by_ids", f"/profiles/by_ids?ids={many}"])
    assert [r.status_code for r in rs] == [422, 422, 400] and seen == []


def test_by_names_shares_the_lane_and_the_spacing(monkeypatch):
    asked = []

    async def users_by_names(names):
        asked.append((list(names), lookup.FOLLOWS.get()))
        return [{"handle": n, "status": "live", "profile": {"id": "1", "handle": n, "_tw": {}}} for n in names]
    monkeypatch.setattr(engine, "users_by_names", users_by_names)
    rs, _, naps = call(monkeypatch, ["/profiles/by_ids?ids=1", "/profiles/by_names?names=Jack,jack,X", "/profiles/by_names?names=bad-name",
                                     "/profiles/by_names?names=" + ",".join(f"u{i}" for i in range(config.BATCH_MAX + 1))], gap=15)
    assert [r.status_code for r in rs] == [200, 200, 422, 400]
    assert asked == [(["jack", "x"], True)] and len(naps) == 1
    assert rs[1].json()["users"][0] == {"handle": "jack", "status": "live", "profile": {"id": "1", "handle": "jack"}}


def test_users_by_names_reads_each_position(monkeypatch):
    def user(i, name, **legacy):
        return {"result": {"__typename": "User", "rest_id": i, "id": i, "is_blue_verified": False, "core": {"screen_name": name, "name": name, "created_at": "Tue Mar 21 20:50:14 +0000 2006"},
                           "legacy": {"screen_name": name, "name": name, "created_at": "Tue Mar 21 20:50:14 +0000 2006", "description": "", "statuses_count": 7, "followers_count": 3, "friends_count": 1,
                                      "favourites_count": 0, "listed_count": 0, "media_count": 0, "location": "", "profile_image_url_https": "https://pbs.twimg.com/a.png", "entities": {"description": {"urls": []}}, **legacy}}}
    users = [user("12", "Jack"), {}, None, {"result": {"__typename": "UserUnavailable", "reason": "Suspended", "message": "User is suspended"}}, user("13", "other")]
    calls = []

    class Rep:
        def json(self):
            return {"data": {"users": users}}

    class FakeApi:
        async def _gql_item(self, op, kv, ft=None):
            calls.append((op, kv))
            return Rep()
    monkeypatch.setattr(engine, "api", FakeApi())
    names = ["jack", "gone", "gone2", "banned", "swapped"]
    out = asyncio.run(engine.users_by_names(names))
    assert calls == [(engine.OP_UsersByScreenNames, {"screen_names": names})]
    assert [(o["handle"], o["status"]) for o in out] == [("jack", "live"), ("gone", "not_found"), ("gone2", "not_found"), ("banned", "suspended"), ("swapped", "unknown")]
    assert out[0]["profile"]["id"] == "12" and out[0]["profile"]["posts"] == 7 and all(o["profile"] is None for o in out[1:])
    users.pop()  # a short answer cannot be matched to the handles: no answer at all, never "not found"
    try:
        asyncio.run(engine.users_by_names(names))
        raise AssertionError("a short answer was taken")
    except engine.Unavailable:
        pass


def test_the_by_names_read_is_one_of_the_pools_own_queues():
    # a queue missing there would be served by any login at all, a lookup one or a burner included
    assert engine.OP_UsersByScreenNames.split("/")[1] in lookup.LOOKUP_QUEUES


def test_a_batch_account_answers_the_batch_reads_and_nothing_else(tmp_path):
    active = ["b1", "l1", "f1", "new1"]

    async def names(*lanes):
        for lane in lanes:
            lane.set(True)
        return await lookup.lookup_names(active)

    async def run():
        await store.open_db(str(tmp_path / "x.db"))
        for name, role in (("l1", "lookup"), ("f1", "follows"), ("new1", "batch")):
            await store.set_role(name, role)
        assert await asyncio.create_task(names(lookup.FOLLOWS, lookup.BATCH)) == ["f1", "new1"]
        assert await asyncio.create_task(names(lookup.FOLLOWS)) == ["f1"], "the following tracker never uses it"
        assert await asyncio.create_task(names(lookup.TRACKER)) == ["b1"], "it is no burner"
        assert await lookup.lookup_names(active) == ["l1"], "an API lookup never uses it"
        assert await follows.tracker.account_names() == ["f1"]
        await store.db.close()

    class Pool:
        async def get_all(self):
            return [SimpleNamespace(username=u, active=True) for u in active]
    real, engine.api = engine.api, SimpleNamespace(pool=Pool())
    try:
        asyncio.run(run())
    finally:
        engine.api = real


def test_no_free_follows_account_is_a_503(monkeypatch):
    (r,), _, _ = call(monkeypatch, ["/profiles/by_ids?ids=1"], answer=engine.Unavailable("no pool account answered"))
    assert r.status_code == 503 and int(r.headers["retry-after"]) >= 5


def test_the_route_needs_the_owner(monkeypatch):
    async def run():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=server.app), base_url="http://xcrawl") as c:
            return await c.get("/profiles/by_ids?ids=1")
    assert asyncio.run(run()).status_code in (401, 403)
