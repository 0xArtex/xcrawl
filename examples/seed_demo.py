"""Fill a fresh data folder with invented seed data, for trying xcrawl (or filming it) without X.

    uv run python examples/seed_demo.py        # into demo-data/; XCRAWL_DATA names another folder

It refuses a folder that already holds an xcrawl.db or an accounts.db, so it never writes over real data. What goes in,
through the functions xcrawl itself uses:

  pool     six accounts, two per role (tracker, follows, lookup), added as `python -m xcrawl import` adds them
           (store.set_role, then the pool's add_account), with a zero auth_token, no ct0 and a proxy in 203.0.113.0/24
           (TEST-NET-3, reserved for documentation). Without both cookies twscrape stores an account inactive, and
           mark_inactive adds a note that `python -m xcrawl pool` shows. Every part of xcrawl that reads X takes active
           accounts only (the tracker's burners, the following tracker, the history pull behind them, the API's lookups:
           those answer 503 pool_unavailable), so a server on this data sends no request to X. Do not run
           `python -m xcrawl check` on it: that command logs in as every account, active or not.
  tracked  five invented accounts, two of them with the follows lane on too
  posts    sixteen invented posts over the last six hours, built by legacy.tweet_dict (the tracker's parser of X's bell
           format) so that detect.py finds the contract addresses and $tickers, and stored as Tracker.ingest stores a
           bell post. No post carries media or an avatar, so the media saver (X's CDN) has nothing to fetch either.

The handles, ids, addresses and texts are made up: the 0x addresses are repeating hex, the Solana ones start DemoSeed or
DemoWidget. /stream stays quiet on this data: only a running tracker publishes posts there.
"""
import asyncio
import os
import random
import sys
import time

POOL = [("tracker_01", "tracker"), ("tracker_02", "tracker"), ("follows_01", "follows"), ("follows_02", "follows"),
        ("lookup_01", "lookup"), ("lookup_02", "lookup")]
TRACKED = {  # handle: (user id, name, followers, follows lane)
    "acme_labs": ("1000000000000000001", "Acme Labs", 48200, True),
    "example_dev": ("1000000000000000002", "Example Dev", 3100, False),
    "demo_token_news": ("1000000000000000003", "Demo Token News", 129000, False),
    "sample_fund": ("1000000000000000004", "Sample Fund", 22700, True),
    "test_launchpad": ("1000000000000000005", "Test Launchpad", 9600, False),
}
EVM, EVM2 = "0x" + "c0ffee" * 6 + "c0ff", "0x" + "dec0de" * 6 + "dec0"
SOL, SOL2 = "DemoSeedMinth82pJGF9p7kpzb6eU326EFZf2cDnpump", "DemoSeedMintHt3oWb8R6cKvhgyxQdDn53jFrK6wseed"
SOL3 = "DemoWidgetMintimbTFVeJtx1qtBmUNJAEqN76R7PwPf"
POSTS = [  # minutes ago, author, text, links (expanded, as X sends them)
    (4, "test_launchpad", f"Launch #42 is live: $SEED {SOL}", []),
    (11, "acme_labs", f"The only official $ACME contract: {EVM}", []),
    (26, "demo_token_news", "New listing spotted: $WIDGET, chart on the project page", [f"https://example.com/token/{SOL3}?chain=solana"]),
    (41, "example_dev", "Shipped the v2 indexer today. No token, no presale: ignore the DMs.", []),
    (58, "sample_fund", "Watching $DEMO and $SOL into the weekend.", []),
    (83, "acme_labs", f"Bridge to Base is open, same contract on every chain: {EVM}", []),
    (134, "demo_token_news", f"$DECAF migrated to its new contract: {EVM2}", []),
    (162, "example_dev", "gm. Writing docs all day.", []),
    (188, "sample_fund", "Added to $ACME on the dip, small size.", []),
    (209, "test_launchpad", "Launch #41 sold out in 3 minutes. #42 opens tonight.", []),
    (213, "test_launchpad", f"Launch #41 starts now: {SOL2} $DEMO", []),
    (245, "acme_labs", "Audit report is out, link in bio.", []),
    (281, "demo_token_news", "Weekly recap: $ACME, $SEED and $WIDGET led the demo board.", []),
    (316, "example_dev", "Reminder: never paste your seed phrase anywhere.", []),
    (342, "sample_fund", f"New position: $ACME ({EVM})", []),
    (358, "acme_labs", "Testnet is live. Mainnet date soon.", []),
]
X_EPOCH_MS = 1288834974657  # engine.snowflake_ms: a post id carries the millisecond it was made


def bell_post(seq: int, created_ms: int, handle: str, text: str, links: list[str], rng: random.Random) -> dict:
    """One post as X's bell stream sends it, read by the tracker's own parser."""
    from xcrawl import legacy
    uid, name, followers, _ = TRACKED[handle]
    tid = str(((created_ms - X_EPOCH_MS) << 22) | seq)
    t = {"id_str": tid, "user_id_str": uid, "full_text": text, "display_text_range": [0, len(text)], "lang": "en",
         "created_at": time.strftime("%a %b %d %H:%M:%S +0000 %Y", time.gmtime(created_ms / 1000)),
         "entities": {"urls": [{"expanded_url": u} for u in links]},
         "reply_count": rng.randint(0, 40), "retweet_count": rng.randint(0, 90), "favorite_count": rng.randint(5, 600),
         "quote_count": rng.randint(0, 12)}
    u = {"id_str": uid, "screen_name": handle, "name": name, "followers_count": followers}
    return legacy.parse_bell({"globalObjects": {"tweets": {tid: t}, "users": {uid: u}}})[0]


async def seed(store_path: str, pool) -> dict:
    """Seed the store at store_path and the twscrape pool `pool` (both fresh). Returns what went in."""
    from xcrawl import store
    rng = random.Random(7)
    await store.open_db(store_path)
    for i, (username, role) in enumerate(POOL):
        await store.set_role(username, role)  # the role first, as cmd_import does
        await pool.add_account(username, "_", "_", "_", proxy=f"http://203.0.113.{11 + i}:8080", cookies=f"auth_token={'0' * 40}")
        await pool.mark_inactive(username, "seed data")
    for handle, (uid, name, _, follows) in TRACKED.items():
        await store.track(handle, uid, name, None, ["demo"], posts=True, follows=follows)
    now, out = store.now_ms(), {"posts": 0, "with_ca": 0, "with_ticker": 0}
    for seq, (ago, handle, text, links) in enumerate(POSTS):
        p = bell_post(seq, now - ago * 60_000 - rng.randint(0, 59_000), handle, text, links, rng)
        seen = p["created_ms"] + rng.randint(1200, 3800)  # what the bell's lag looks like (p50 ~2 s)
        await store.sighting(p["id"], "bell", seen, p["created_ms"])
        p["seen_ms"], p["via"] = seen, "bell"
        if await store.save_post(p):
            out["posts"] += 1
            out["with_ca"] += p["detect"]["has_ca"]
            out["with_ticker"] += bool(p["detect"]["tickers"])
    return out


def main():
    data = os.environ.setdefault("XCRAWL_DATA", "demo-data")  # before xcrawl is imported: config.py reads it then
    held = [f for f in ("xcrawl.db", "accounts.db") if os.path.exists(os.path.join(data, f))]
    if held:
        sys.exit(f"{data} already holds {' and '.join(held)}: seed data only goes into a fresh folder (set XCRAWL_DATA to one)")
    from xcrawl import config, engine, store
    from twscrape import set_log_level
    set_log_level("WARNING")  # not one "account added" line per seed account

    async def run():
        try:
            return await seed(config.STORE_DB, engine.api.pool)
        finally:
            if store.db is not None:
                await store.db.close()

    n = asyncio.run(run())
    port = os.environ.get("XCRAWL_PORT", "8799")  # not the default 8788, which a real xcrawl may hold
    print(f"seeded {data}/ with invented data: nothing in it was read from X")
    print(f"  pool      {len(POOL)} accounts (tracker, follows, lookup: 2 each), all inactive: none of them sends a request")
    print(f"  tracked   {len(TRACKED)} accounts: {', '.join(TRACKED)}")
    print(f"  posts     {n['posts']} over the last 6 h, {n['with_ca']} with a contract address, {n['with_ticker']} with a $ticker")
    print("next:")
    token = "demo-token"  # not a secret: the owner's token for this throwaway folder
    print(f"  export XCRAWL_DATA={data} XCRAWL_TOKEN={token} XCRAWL_PORT={port}")
    print("  uv run python -m xcrawl serve")
    print(f'  curl -s -H "X-API-Key: {token}" "http://127.0.0.1:{port}/feed?only_ca=1&limit=3"')


if __name__ == "__main__":
    main()
