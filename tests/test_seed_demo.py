"""examples/seed_demo.py: the seed posts land as the tracker stores them, with detect.py's own findings, and every seed
pool account is inactive (nothing in xcrawl reads X with an inactive account)."""
import importlib.util
from pathlib import Path

from xcrawl import store
from xcrawl.lookup import LookupPool

SPEC = importlib.util.spec_from_file_location("seed_demo", Path(__file__).resolve().parents[1] / "examples" / "seed_demo.py")
seed_demo = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(seed_demo)


async def test_seed_fills_the_feed_with_detected_cas_and_an_inactive_pool(tmp_path):
    pool = LookupPool(str(tmp_path / "accounts.db"))
    try:
        got = await seed_demo.seed(str(tmp_path / "xcrawl.db"), pool)
        calls = await store.posts(only_ca=True, limit=200)  # what GET /feed?only_ca=1 returns
        assert got["posts"] == len(seed_demo.POSTS) and got["with_ca"] == len(calls) == 7
        assert {c["chain"] for p in calls for c in p["detect"]["cas"]} == {"evm", "sol"}
        assert calls[0]["detect"]["cas"][0]["address"] == seed_demo.SOL and calls[0]["via"] == "bell"
        accounts = await pool.get_all()
        assert len(accounts) == len(seed_demo.POOL) and not any(a.active for a in accounts)
        assert await store.roles() == dict(seed_demo.POOL)
    finally:
        await store.db.close()
