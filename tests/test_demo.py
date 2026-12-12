"""examples/demo.py: the seed lands as the trackers store it (posts with detect.py's own findings, follow events in
follows.py's shape with the followed account's profile), every seed pool account is inactive (nothing in xcrawl reads X
with an inactive account), a live item goes in through the same functions, and the demo never writes into a folder it
did not make."""
import importlib.util
import random
from pathlib import Path

import pytest

from xcrawl import store
from xcrawl.lookup import LookupPool

SPEC = importlib.util.spec_from_file_location("demo", Path(__file__).resolve().parents[1] / "examples" / "demo.py")
demo = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(demo)


async def test_seed_fills_feed_and_follows_with_an_inactive_pool_and_live_items_follow(tmp_path):
    pool, db = LookupPool(str(tmp_path / "accounts.db")), str(tmp_path / "xcrawl.db")
    try:
        got = await demo.seed(db, pool)
        calls = await store.posts(only_ca=True, limit=200)  # what GET /feed?only_ca=1 returns
        assert got["posts"] == len(demo.POSTS) and got["with_ca"] == len(calls) == 10
        assert {c["chain"] for p in calls for c in p["detect"]["cas"]} == {"evm", "sol", "base"}
        assert {c["source"] for p in calls for c in p["detect"]["cas"]} == {"text", "link", "quote"}
        assert calls[0]["detect"]["cas"][0]["address"] == demo.SOL and calls[0]["via"] == "bell"
        assert {p["kind"] for p in await store.posts(limit=200)} == {"post", "quote", "reply", "retweet"}

        follows = await store.follow_events(limit=200)  # what GET /follows returns
        assert len(follows) == got["follows"] == len(demo.FOLLOWS)
        f = follows[0]
        assert (f["by"]["handle"], f["user"]["handle"], f["via"], f["following_count"]) == ("acme_labs", "orbit_demo", "count", 415)
        assert f["id"] == f"{f['by']['id']}:{f['user']['id']}:{f['at_ms']}"
        assert all(f["user"][k] for k in ("name", "followers", "created_at", "bio")) and f["user"]["_tw"]["userName"] == "orbit_demo"
        watched = [t for t in await store.tracked() if t["follows"]]
        assert len(watched) == 4 and all(t["following_count"] for t in watched)
        assert [t["handle"] for t in await store.tracked()][0] == "acme_labs"

        accounts = await pool.get_all()
        assert len(accounts) == len(demo.POOL) and not any(a.active for a in accounts)
        assert await store.roles() == dict(demo.POOL)
        await store.db.close()

        # live: a post, a post with a contract address, a follow, each on a connection of its own
        rng = random.Random(1)
        assert [await demo.add_live(db, rng) for _ in range(3)] == ["post", "ca", "follow"]
        await store.open_db(db)
        assert len(await store.posts(limit=200)) == len(demo.POSTS) + 2
        assert len(await store.posts(only_ca=True, limit=200)) == 11
        newest = (await store.follow_events(limit=1))[0]
        assert newest["user"]["handle"] == demo.LIVE_FOLLOWS[0][1] and newest["following_count"] == 416
        assert (await store.tracked_row("acme_labs"))["following_count"] == 416
    finally:
        if store.db is not None:
            await store.db.close()


def test_demo_writes_only_into_a_fresh_folder_or_its_own(tmp_path):
    real = tmp_path / "real"
    real.mkdir()
    (real / "xcrawl.db").write_bytes(b"")
    with pytest.raises(SystemExit):
        demo.prepare(str(real))
    assert not (real / demo.MARK).exists()

    fresh = tmp_path / "fresh"
    demo.prepare(str(fresh))
    assert (fresh / demo.MARK).exists()
    (fresh / "xcrawl.db").write_bytes(b"")
    demo.prepare(str(fresh))  # its own folder from an earlier run: reused
