import time

import pytest
from fastapi import HTTPException

from xcrawl import config, keys, store


@pytest.fixture
async def db(tmp_path):
    await store.open_db(str(tmp_path / "xcrawl.db"))
    yield store.db
    await store.db.close()
    store.db = None


def test_a_key_carries_its_id_and_only_its_hash_is_kept():
    kid, key, h = keys.new_key()
    assert key.startswith(f"xk_{kid}_") and len(kid) == 8 and len(h) == 64
    assert keys.key_id(key) == kid and keys.hash_key(key) == h
    assert keys.key_id("sk_live_whatever") is None and keys.key_id("xk_short_x") is None
    assert keys.new_key()[1] != key


def test_ten_bad_keys_lock_an_address_for_ten_minutes():
    keys._bad.clear()
    t0 = 1_800_000_000.0
    for _ in range(9):
        keys.note_bad_key("1.2.3.4", t0)
    assert not keys.bad_key_blocked("1.2.3.4", t0 + 1)
    keys.note_bad_key("1.2.3.4", t0)
    assert keys.bad_key_blocked("1.2.3.4", t0 + 1) and not keys.bad_key_blocked("5.6.7.8", t0 + 1)
    assert not keys.bad_key_blocked("1.2.3.4", t0 + keys.BAD_WINDOW_S + 1), "forgotten after the window"
    assert "1.2.3.4" not in keys._bad


async def test_store_keeps_keys_and_charges_reads_by_hour(db):
    kid, key, h = keys.new_key()
    await store.add_api_key(kid, "agent-one", "agent", h, 300, "an agent session")
    row = await store.api_key(kid, h)
    assert row["name"] == "agent-one" and row["kind"] == "agent" and row["quota_day"] == 300 and row["revoked_at"] is None
    assert await store.api_key(kid, "0" * 64) is None, "the hash must match"
    with pytest.raises(Exception):
        await store.add_api_key("deadbeef", "agent-one", "agent", "x" * 64, None, None)  # names are unique

    hour = int(time.time() // 3600)
    for _ in range(3):
        await store.charge_api_usage(kid, hour)
    await store.charge_api_usage(kid, hour - 1)
    await store.charge_api_usage("owner", hour)
    assert await store.api_usage_hour(kid, hour) == 3
    assert await store.api_usage_today(kid) >= 3
    assert await store.api_usage_kind_hour("agent", hour) == 3, "the owner's read is not an agent's"

    listed = await store.api_keys()
    assert [k["name"] for k in listed] == ["agent-one"] and "key_hash" not in listed[0] and listed[0]["used_today"] >= 3
    assert await store.set_api_key_quota("agent-one", None) and (await store.api_key(kid, h))["quota_day"] is None
    assert await store.revoke_api_key("agent-one") and (await store.api_key(kid, h))["revoked_at"]
    assert not await store.revoke_api_key("nobody")


async def test_from_token_knows_the_owner_a_live_key_and_nothing_else(db, monkeypatch):
    monkeypatch.setattr(config, "TOKEN", "owner-secret")
    kid, key, h = keys.new_key()
    await store.add_api_key(kid, "svc", "service", h, None, None)
    assert (await keys.from_token("owner-secret")) is keys.OWNER
    c = await keys.from_token(key)
    assert c.name == "svc" and c.kind == "service" and not c.admin
    assert await keys.from_token("xk_deadbeef_nope") is None and await keys.from_token("") is None
    await store.revoke_api_key("svc")
    assert await keys.from_token(key) is None, "a revoked key is a bad key"


async def test_admit_refuses_a_spent_quota_and_a_spent_agent_hour(db, monkeypatch):
    kid, key, h = keys.new_key()
    await store.add_api_key(kid, "ag", "agent", h, 2, None)
    c = await keys.from_token(key)
    hour = int(time.time() // 3600)
    await keys.admit(c)
    await store.charge_api_usage(kid, hour)
    await store.charge_api_usage(kid, hour)
    with pytest.raises(HTTPException) as e:
        await keys.admit(c)
    assert e.value.status_code == 429 and e.value.detail["error"] == "quota" and "retry-after" in e.value.headers

    monkeypatch.setattr(config, "AGENT_HOURLY", 3)
    kid2, key2, h2 = keys.new_key()
    await store.add_api_key(kid2, "ag2", "agent", h2, None, None)
    c2 = await keys.from_token(key2)
    await keys.admit(c2)
    await store.charge_api_usage(kid2, hour)
    with pytest.raises(HTTPException) as e:
        await keys.admit(c2)
    assert e.value.detail["error"] == "agent_cap", "agents share the hour: 2 by ag + 1 by ag2 = the cap"

    kid3, key3, h3 = keys.new_key()
    await store.add_api_key(kid3, "svc", "service", h3, None, None)
    await keys.admit(await keys.from_token(key3))  # a service key without a quota is never refused here

    me = await keys.me(c2)
    assert me["name"] == "ag2" and me["used_today"] >= 1 and me["left_today"] is None and me["agents_this_hour"] == {"used": 3, "cap": 3}
