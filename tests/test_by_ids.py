"""GET /profiles/by_ids: many profiles in one read, through the follows accounts, spaced."""
import asyncio

import httpx

from xcrawl import config, engine, keys, lookup, server


def call(monkeypatch, paths, gap=0.0, answer=None):
    seen, naps = [], []

    async def users_by_ids(ids):
        seen.append((list(ids), lookup.FOLLOWS.get(), lookup.TRACKER.get()))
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
    assert lookup.FOLLOWS.get() is False, "the lane is the request's own"


def test_two_reads_are_spaced_and_bad_lists_read_nothing(monkeypatch):
    rs, seen, naps = call(monkeypatch, ["/profiles/by_ids?ids=1", "/profiles/by_ids?ids=2"], gap=15)
    assert [r.status_code for r in rs] == [200, 200] and len(seen) == 2
    assert len(naps) == 1 and 13 < naps[0] <= 15
    many = ",".join(str(i) for i in range(1, config.BATCH_MAX + 2))
    rs, seen, _ = call(monkeypatch, ["/profiles/by_ids?ids=jack", "/profiles/by_ids", f"/profiles/by_ids?ids={many}"])
    assert [r.status_code for r in rs] == [422, 422, 400] and seen == []


def test_no_free_follows_account_is_a_503(monkeypatch):
    (r,), _, _ = call(monkeypatch, ["/profiles/by_ids?ids=1"], answer=engine.Unavailable("no pool account answered"))
    assert r.status_code == 503 and int(r.headers["retry-after"]) >= 5


def test_the_route_needs_the_owner(monkeypatch):
    async def run():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=server.app), base_url="http://xcrawl") as c:
            return await c.get("/profiles/by_ids?ids=1")
    assert asyncio.run(run()).status_code in (401, 403)
