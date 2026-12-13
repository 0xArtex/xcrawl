from xcrawl.engine import profile_status, snowflake_ms


def test_profile_status():
    assert profile_status({"data": {}}) == "not_found"
    assert profile_status({"data": {"user": {}}}) == "not_found"
    assert profile_status({"data": {"user": {"result": {"__typename": "UserUnavailable", "reason": "Suspended"}}}}) == "suspended"
    assert profile_status({"data": {"user": {"result": {"__typename": "UserUnavailable", "reason": "NoReason"}}}}) == "unavailable"
    assert profile_status({"data": {"user": {"result": {"__typename": "User", "legacy": {"protected": True}}}}}) == "protected"
    assert profile_status({"data": {"user": {"result": {"__typename": "User", "legacy": {}}}}}) == "live"


def test_snowflake():
    # 1975000000000000000 -> 2025-10-06
    assert snowflake_ms("1975000000000000000") == (1975000000000000000 >> 22) + 1288834974657


def test_timeline_ids_skip_nested_and_cursors():
    from xcrawl.xlists import timeline_ids
    j = {"data": {"list": {"tweets_timeline": {"timeline": {"instructions": [{"type": "TimelineAddEntries", "entries": [
        {"entryId": "tweet-111"}, {"entryId": "cursor-top-9"},
        {"entryId": "list-conversation-5", "content": {"items": [{"entryId": "list-conversation-5-tweet-222"}]}},
    ]}]}}}}}
    assert timeline_ids(j) == {"111", "222"}


def test_assign_is_stable_and_minimal():
    from xcrawl.poller import assign
    burners = [f"b{i}" for i in range(10)]
    users = [str(10**17 + i) for i in range(300)]
    before = {u: assign(u, burners, 5) for u in users}
    assert all(len(v) == 5 for v in before.values())
    load = {b: sum(b in v for v in before.values()) for b in burners}
    assert min(load.values()) > 100 and max(load.values()) < 200  # ~150 each
    after = {u: assign(u, burners[:-1], 5) for u in users}  # b9 is gone
    moved = sum(len(before[u] - after[u]) for u in users)
    assert moved == sum("b9" in v for v in before.values())  # only b9's share moves


def test_follow_refusal_is_not_a_dead_account():
    import asyncio
    import pytest
    from xcrawl.xlists import AccountGone, Session

    class Rep:
        def __init__(self, status, j):
            self.status_code, self._j, self.headers, self.text = status, j, {}, str(j)

        def json(self):
            return self._j

    def session(rep):
        s = Session.__new__(Session)
        s.username, s.limits = "b", {}

        async def send(*a, **k):
            return rep
        s._send = send
        return s

    with pytest.raises(RuntimeError, match="161"):
        asyncio.run(session(Rep(403, {"errors": [{"code": 161, "message": "unable to follow more"}]})).rest("POST", "1.1/friendships/create.json", form={}))
    with pytest.raises(AccountGone):
        asyncio.run(session(Rep(403, {"errors": [{"code": 326, "message": "locked"}]})).rest("GET", "x"))


def test_a_list_change_x_refuses_is_not_retried_every_pass(monkeypatch):
    import asyncio
    from types import SimpleNamespace
    from xcrawl import poller, store

    members = {"gone", "stale"}
    calls = []

    class FakeSession:
        async def remove_member(self, list_id, uid):
            calls.append(uid)
            raise RuntimeError("ListRemoveMember: (108) _Missing: Cannot find specified user." if uid == "gone" else "ListRemoveMember http 503")

    async def fake_members(list_id):
        return set(members)

    async def fake_removed(list_id, uid):
        members.discard(uid)

    async def no_sleep(_):
        return None

    monkeypatch.setattr(store, "members", fake_members)
    monkeypatch.setattr(store, "member_removed", fake_removed)
    monkeypatch.setattr(poller.asyncio, "sleep", no_sleep)
    monkeypatch.setattr(poller.config, "LIST_WRITE_GAP_S", (0.0, 0.0))  # one list change a round; here the rounds follow at once
    t = poller.Tracker()
    b = SimpleNamespace(username="b1", list_id="L", session=FakeSession(), list_skip={})
    t.burners = {"b1": b}

    async def run():
        for _ in range(3):  # maintain() every 15 s
            await t.sync_list(b)
    asyncio.run(run())
    assert members == {"stale"}               # a deleted user is on no list: done, not retried
    assert calls == ["gone", "stale"]         # the other refusal waits LIST_RETRY_S instead of three tries


def test_users_by_ids_is_one_read_in_the_order_asked_and_names_what_x_left_out(monkeypatch):
    import asyncio
    import json
    import pathlib
    from xcrawl import engine

    j = json.loads((pathlib.Path(__file__).parent / "fixtures" / "users_by_rest_ids.json").read_text())
    asked = ["12", "1900000000000000044", "44196", "783214"]  # jack, a deactivated account, elonmusk ({} from X), X
    calls = []

    class Rep:
        status_code = 200

        def json(self):
            return j

    class FakeApi:
        async def _gql_item(self, op, kv, ft=None):
            calls.append((op, list(kv["userIds"])))
            return Rep()
    monkeypatch.setattr(engine, "api", FakeApi())
    out = asyncio.run(engine.users_by_ids(asked))
    assert calls == [(engine.OP_UsersByRestIds, asked)], "one read for the whole batch"
    assert [o["id"] for o in out] == asked
    assert [o["status"] for o in out] == ["live", "unavailable", "unknown", "live"]
    assert out[0]["profile"]["handle"] == "jack" and out[0]["profile"]["following"] == 3
    assert out[1]["profile"] is None and out[2]["profile"] is None
    assert out[3]["profile"]["_tw"]["userName"] == "X" and out[3]["profile"]["_tw"]["id"] == "783214"


def test_users_by_ids_chunks_at_batch_max_and_survives_a_short_answer(monkeypatch):
    import asyncio
    import json
    import pathlib
    from xcrawl import config, engine

    j = json.loads((pathlib.Path(__file__).parent / "fixtures" / "users_by_rest_ids.json").read_text())
    jack, x = j["data"]["users"][0], j["data"]["users"][3]
    answers = {("12", "783214"): {"data": {"users": [jack, x]}},   # a full page
               ("999",): {"data": {"users": []}}}                  # X dropped the entry: unknown, not not_found

    class FakeApi:
        async def _gql_item(self, op, kv, ft=None):
            class Rep:
                status_code = 200

                def json(self, k=tuple(kv["userIds"])):
                    return answers[k]
            return Rep()
    monkeypatch.setattr(engine, "api", FakeApi())
    monkeypatch.setattr(config, "BATCH_MAX", 2)
    out = asyncio.run(engine.users_by_ids([12, "783214", "999"]))
    assert [(o["id"], o["status"]) for o in out] == [("12", "live"), ("783214", "live"), ("999", "unknown")]
