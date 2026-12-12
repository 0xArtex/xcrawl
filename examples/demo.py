"""See xcrawl working in one command, with no X account: invented data, the API server and the viewer, live.

    uv run python examples/demo.py               # seeds demo-data/, starts both, prints the address to open
    uv run python examples/demo.py --seed-only   # only seeds
    uv run python examples/demo.py --no-live     # no new item every few seconds

XCRAWL_DATA names another folder. The demo writes into a fresh folder, which it marks with a .xcrawl-demo file, or into
a folder it marked before; a folder that holds an xcrawl.db or an accounts.db without the mark is refused, so real data
is never touched. A second run reuses its folder: the seed goes in once, the live items carry on. Ctrl+C stops the
server and the viewer and leaves the folder (delete it to start over). What goes in, through xcrawl's own functions:

  pool     six accounts, two per role (tracker, follows, lookup), added as `python -m xcrawl import` adds them
           (store.set_role, then the pool's add_account), with a zero auth_token, no ct0 and a proxy in 203.0.113.0/24
           (TEST-NET-3, reserved for documentation). Without both cookies twscrape stores an account inactive, and
           mark_inactive adds a note that `python -m xcrawl pool` shows. Every part of xcrawl that reads X takes active
           accounts only, so a server on this data sends no request to X; the demo's server also runs with the media
           saver and the older-posts pull off. Do not run `python -m xcrawl check` on it: that command logs in as every
           account, active or not.
  tracked  eight invented accounts, four with the follows lane on and the following counter the following tracker
           records for them (store.save_follows_state), which /tracked shows as following_count
  posts    27 invented posts over the last six hours, built by legacy.parse_bell (the tracker's parser of X's bell
           format) so that detect.py finds the contract addresses and $tickers, and stored as Tracker.ingest stores a
           bell post: ten with a contract address (0x and Solana-style, in the text, in a link, in a quoted post), one
           quote, one reply, one repost
  follows  eleven follow events as follows.py stores them (store.add_follow_event), each with the followed account's
           profile as engine.user_dict makes it: name, handle, followers, created date, bio
  live     while it runs, one new item every 6 to 10 s, in turn a post, a post with a contract address and a follow,
           written by this process into the SQLite file the server reads (an account whose lane was turned off in the
           viewer gets none, as with the real trackers)

No post, profile or account carries an avatar or a media link, so nothing is fetched from X's CDN either: the viewer
draws initials. The handles, ids, addresses and texts are made up: the 0x addresses are repeating hex, the Solana-style
ones start with Demo, the links go to example.com, example.org and example.net.
"""
import argparse
import asyncio
import importlib.util
import os
import random
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
MARK = ".xcrawl-demo"
TOKEN = "demo-token"  # not a secret: the owner's token of this throwaway folder, on 127.0.0.1 only
API_PORT, VIEWER_PORT = 8799, 8790  # not xcrawl's default 8788, which a real xcrawl may hold
SEEDED, LIVE_N = "demo_seeded_ms", "demo_live_n"  # kv rows: when the seed went in, live items written so far

POOL = [("tracker_01", "tracker"), ("tracker_02", "tracker"), ("follows_01", "follows"), ("follows_02", "follows"),
        ("lookup_01", "lookup"), ("lookup_02", "lookup")]
TRACKED = {  # handle: (user id, name, followers, follows lane)
    "acme_labs": ("1000000000000000001", "Acme Labs", 48200, True),
    "example_dev": ("1000000000000000002", "Example Dev", 3100, False),
    "demo_token_news": ("1000000000000000003", "Demo Token News", 129000, False),
    "sample_fund": ("1000000000000000004", "Sample Fund", 22700, True),
    "test_launchpad": ("1000000000000000005", "Test Launchpad", 9600, True),
    "placeholder_dao": ("1000000000000000006", "Placeholder DAO", 15400, False),
    "mock_markets": ("1000000000000000007", "Mock Markets", 61800, True),
    "sandbox_capital": ("1000000000000000008", "Sandbox Capital", 7400, False),
}
FOLLOWING = {"acme_labs": 412, "sample_fund": 1280, "test_launchpad": 233, "mock_markets": 845}  # before the seed
EVM, EVM2, EVM3, EVM4 = ("0x" + h * 6 + h[:4] for h in ("c0ffee", "dec0de", "facade", "bada55"))
SOL, SOL2 = "DemoSeedMinth82pJGF9p7kpzb6eU326EFZf2cDnpump", "DemoSeedMintHt3oWb8R6cKvhgyxQdDn53jFrK6wseed"
SOL3, SOL4 = "DemoWidgetMintimbTFVeJtx1qtBmUNJAEqN76R7PwPf", "DemoGizmoMint4kQ7vR2xT9bPpWn3sYcHfE6aJdUq8zp"
SOL5 = "DemoNovaMint7Wq3ZkT5cRb2YhM9xGfLe4uVaN8pump"
POSTS = [  # minutes ago, author, text, links (expanded, as X sends them), quote / retweet (author, text, minutes ago) or reply_to
    (3, "test_launchpad", f"Launch #42 is live: $SEED {SOL}", [], {}),
    (9, "acme_labs", f"The only official $ACME contract: {EVM}", [], {}),
    (14, "mock_markets", "Funding flipped positive on $DEMO perps. Watching open interest into the close.", [], {}),
    (21, "demo_token_news", "New listing spotted: $WIDGET, chart on the project page", [f"https://example.com/token/{SOL3}?chain=solana"], {}),
    (27, "example_dev", "Shipped the v2 indexer today. No token, no presale: ignore the DMs.", [], {}),
    (33, "sample_fund", "Still the cleanest contract page on the demo board.", [],
     {"quote": ("acme_labs", f"Bridge to Base is open, same contract on every chain: {EVM}", 95)}),
    (40, "placeholder_dao", "Governance call in 20 minutes. Agenda: treasury report, grants round 3.", [], {}),
    (48, "sandbox_capital", "Rotating some profits into $ACME and $SEED. Not advice.", [], {}),
    (55, "acme_labs", "@example_dev yes, the docs cover the bridge limits. Page 4.", [], {"reply_to": "example_dev"}),
    (71, "mock_markets", "Volume on the demo board up 40% week on week.", [], {}),
    (84, "demo_token_news", f"$DECAF migrated to its new contract: {EVM2}", [], {}),
    (96, "example_dev", "gm. Writing docs all day.", [], {}),
    (109, "sample_fund", "Added to $ACME on the dip, small size.", [], {}),
    (121, "placeholder_dao", f"Grants round 3 token, for the record: $PLACE {EVM3}", [], {}),
    (137, "test_launchpad", "Launch #41 sold out in 3 minutes. #42 opens tonight.", [], {}),
    (150, "mock_markets", "", [], {"retweet": ("demo_token_news", "Weekly recap: $ACME, $SEED and $WIDGET led the demo board.", 152)}),
    (163, "acme_labs", "Audit report is out, link in bio.", [], {}),
    (178, "sandbox_capital", "Chart for the curious, the pool on Base:", [f"https://example.org/chart/base/{EVM4}"], {}),
    (192, "demo_token_news", "Three new launchpads on the demo board this week. Thread below.", [], {}),
    (207, "example_dev", "Reminder: never paste your seed phrase anywhere.", [], {}),
    (219, "test_launchpad", f"Launch #41 starts now: {SOL2} $DEMO", [], {}),
    (236, "sample_fund", f"New position: $ACME ({EVM})", [], {}),
    (251, "placeholder_dao", "Treasury report: runway 30 months at the current burn.", [], {}),
    (268, "mock_markets", f"Liquidity added for $GIZMO: {SOL4}", [], {}),
    (290, "acme_labs", "Testnet is live. Mainnet date soon.", [], {}),
    (318, "sandbox_capital", "Quiet week. Reading more than trading.", [], {}),
    (346, "example_dev", "Open-sourced the indexer config. PRs welcome.", [], {}),
]
PROFILES = {  # handle: (user id, name, followers, following, posts, joined (y, m, d), bio, the link in the bio)
    "orbit_demo": ("2000000000000000001", "Orbit Wallet", 66200, 310, 4120, (2021, 11, 4),
                   "Self-custody wallet for the demo chain. Docs and support: example.com/orbit", "https://example.com/orbit"),
    "nova_demo_lab": ("2000000000000000002", "Nova Research", 1040000, 880, 15300, (2019, 3, 18),
                      "Independent research on invented markets. Not financial advice.", None),
    "quill_example": ("2000000000000000003", "Quill & Ledger", 8300, 512, 960, (2026, 8, 2),
                      "Weekly notes on on-chain accounting. Formerly at @example_dev", None),
    "harbor_demo": ("2000000000000000004", "Harbor Bridge", 41700, 95, 2210, (2022, 6, 9),
                    "Move tokens between demo chains in one click.\nStatus page: example.net/harbor", "https://example.net/harbor"),
    "pixel_sample": ("2000000000000000005", "Pixel Parade", 12900, 1400, 7800, (2021, 2, 27),
                     "10,000 invented pixels. Mint closed, art open.", None),
    "kiln_test_dev": ("2000000000000000006", "Kiln Devtools", 5600, 230, 1190, (2023, 10, 12),
                      "Testing tools for smart contracts. Open source.", None),
    "lumen_demo_pad": ("2000000000000000007", "Lumen Launch", 2100, 40, 85, (2026, 10, 21),
                       "Launchpad #2 on the demo board. First sale soon: example.com/lumen", "https://example.com/lumen"),
    "tidepool_demo": ("2000000000000000008", "Tidepool Markets", 230000, 610, 22400, (2020, 7, 1),
                      "Market data for invented assets. API at example.org/tidepool", "https://example.org/tidepool"),
    "relay_test_01": ("2000000000000000009", "Relay Node 01", 980, 150, 300, (2026, 11, 3),
                      "Runs a demo validator. Uptime report every Monday.", None),
    "copper_example": ("2000000000000000010", "Copper Desk", 17400, 720, 5100, (2022, 1, 15),
                       "OTC desk for the demo board. DMs open, never for keys.", None),
    "meridian_demo": ("2000000000000000011", "Meridian Data", 52300, 300, 9100, (2021, 5, 30),
                      "Dashboards for invented chains, updated hourly.", None),
    "atlas_sample": ("2000000000000000012", "Atlas Indexer", 3400, 210, 640, (2024, 4, 8),
                     "An indexer for the demo chain, built with @acme_labs tools.", None),
    "vertex_demo": ("2000000000000000013", "Vertex Swap", 88400, 120, 3300, (2021, 9, 14),
                    "Swaps on the demo chain. Audited by nobody real.", None),
    "ember_sample": ("2000000000000000014", "Ember Grants", 6100, 340, 410, (2025, 2, 3),
                     "Small grants for demo builders. Round 4 opens soon.", None),
    "glacier_test": ("2000000000000000015", "Glacier Vaults", 27500, 90, 1500, (2022, 12, 1),
                     "Cold storage for invented assets.", None),
    "beacon_example": ("2000000000000000016", "Beacon Alerts", 14200, 60, 52000, (2023, 3, 22),
                       "Automated alerts for the demo board. Posts every block.", None),
    "prism_demo_io": ("2000000000000000017", "Prism Analytics", 340000, 410, 8800, (2020, 1, 9),
                      "Charts for every invented token. Not an oracle.", None),
    "willow_sample": ("2000000000000000018", "Willow Ventures", 9700, 1100, 260, (2024, 8, 19),
                      "Early-stage fund for demo projects. Pitch: example.com/willow", "https://example.com/willow"),
    "cobalt_demo": ("2000000000000000019", "Cobalt Labs", 3900, 75, 140, (2026, 9, 30),
                    "A new team on the demo chain. Shipping soon.", None),
    "summit_test_x": ("2000000000000000020", "Summit Conference", 21000, 530, 2900, (2019, 11, 11),
                      "The yearly gathering of the demo board. Tickets: example.org/summit", "https://example.org/summit"),
}
FOLLOWS = [  # minutes ago, watcher, followed, via (count: its following counter moved; sweep: the hourly page read)
    (6, "acme_labs", "orbit_demo", "count"), (19, "mock_markets", "nova_demo_lab", "count"),
    (37, "sample_fund", "quill_example", "count"), (52, "test_launchpad", "harbor_demo", "count"),
    (74, "acme_labs", "kiln_test_dev", "count"), (101, "mock_markets", "tidepool_demo", "sweep"),
    (128, "sample_fund", "pixel_sample", "count"), (166, "test_launchpad", "lumen_demo_pad", "count"),
    (204, "acme_labs", "atlas_sample", "count"), (247, "sample_fund", "copper_example", "count"),
    (301, "mock_markets", "meridian_demo", "count"),
]
LIVE_POSTS = [  # author, text, links
    ("mock_markets", "Spreads tightening across the demo board. Quiet but healthy.", []),
    ("example_dev", "Fixed the flaky test. It was the clock, it is always the clock.", []),
    ("placeholder_dao", "Reminder: grants round 3 closes Friday.", []),
    ("demo_token_news", "What moved on the demo board this hour: $ACME, $SEED and $WIDGET.", []),
    ("sandbox_capital", "Taking a break from the screens. Back tomorrow.", []),
    ("acme_labs", "Docs refresh is live: faster search, fewer clicks.", []),
]
LIVE_CA = [
    ("test_launchpad", f"Launch #43 is live: $NOVA {SOL5}", []),
    ("acme_labs", f"Reminder: the only $ACME contract is {EVM}", []),
    ("demo_token_news", f"Just listed: $GIZMO {SOL4}", []),
    ("sample_fund", f"Opened a small position in $DECAF ({EVM2})", []),
    ("mock_markets", "New pool for $PLACE on Base, chart here:", [f"https://example.org/chart/base/{EVM3}"]),
    ("sandbox_capital", f"Watching $WIDGET here: {SOL3}", []),
]
LIVE_FOLLOWS = [("acme_labs", "vertex_demo"), ("sample_fund", "ember_sample"), ("mock_markets", "glacier_test"),
                ("test_launchpad", "beacon_example"), ("acme_labs", "prism_demo_io"), ("mock_markets", "willow_sample"),
                ("sample_fund", "cobalt_demo"), ("test_launchpad", "summit_test_x"), ("acme_labs", "relay_test_01")]
X_EPOCH_MS = 1288834974657  # engine.snowflake_ms: a post id carries the millisecond it was made


def bell_post(seq: int, created_ms: int, handle: str, text: str, links: list[str], metrics: tuple,
              quote: tuple | None = None, retweet: tuple | None = None, reply_to: str | None = None) -> dict:
    """One post as X's bell stream sends it (a quoted or retweeted post nested beside it), read by the tracker's parser."""
    from xcrawl import legacy
    tweets, users = {}, {}

    def tweet(seq, ms, handle, text, links):
        uid, name, followers, _ = TRACKED[handle]
        tid = str(((ms - X_EPOCH_MS) << 22) | seq)
        replies, reposts, likes, quotes = metrics
        tweets[tid] = {"id_str": tid, "user_id_str": uid, "full_text": text, "display_text_range": [0, len(text)],
                       "lang": "en", "created_at": time.strftime("%a %b %d %H:%M:%S +0000 %Y", time.gmtime(ms / 1000)),
                       "entities": {"urls": [{"expanded_url": u} for u in links]}, "reply_count": replies,
                       "retweet_count": reposts, "favorite_count": likes, "quote_count": quotes}
        users[uid] = {"id_str": uid, "screen_name": handle, "name": name, "followers_count": followers}
        return tweets[tid]

    if retweet:
        text = f"RT @{retweet[0]}: {retweet[1]}"
    t = tweet(seq, created_ms, handle, text, links)
    for nested, key in ((quote, "quoted_status_id_str"), (retweet, "retweeted_status_id_str")):
        if nested:
            author, ntext, ago = nested
            t[key] = tweet(seq | 1 << 21, created_ms - ago * 60_000, author, ntext, [])["id_str"]
            t["is_quote_status"] = key == "quoted_status_id_str"
    if reply_to:
        t["in_reply_to_status_id_str"] = str(((created_ms - 3_600_000 - X_EPOCH_MS) << 22) | seq)
        t["in_reply_to_screen_name"], t["in_reply_to_user_id_str"] = reply_to, TRACKED[reply_to][0]
    return legacy.parse_bell({"globalObjects": {"tweets": tweets, "users": users}})[0]


def profile(handle: str) -> dict:
    """The followed account's profile, made as the following tracker makes it: engine.user_dict of a twscrape User."""
    from datetime import datetime, timezone

    from twscrape.models import TextLink, User

    from xcrawl import engine
    uid, name, followers, following, posts, (y, m, d), bio, link = PROFILES[handle]
    return engine.user_dict(User(
        id=int(uid), id_str=uid, url=f"https://x.com/{handle}", username=handle, displayname=name, rawDescription=bio,
        created=datetime(y, m, d, 9, 30, tzinfo=timezone.utc), followersCount=followers, friendsCount=following,
        statusesCount=posts, favouritesCount=0, listedCount=0, mediaCount=0, location="", profileImageUrl=None,
        descriptionLinks=[TextLink(url=link, text=link.split("//", 1)[1], tcourl=None)] if link else [], pinnedIds=[]))


async def put_post(p: dict, seen_ms: int) -> bool:
    """Stored as Tracker.ingest stores a bell post: its sighting (the lag /health reports), then the post."""
    from xcrawl import store
    await store.sighting(p["id"], "bell", seen_ms, p["created_ms"])
    p["seen_ms"], p["via"] = seen_ms, "bell"
    return await store.save_post(p)


async def put_follow(by: str, followed: str, at: int, count: int, via: str) -> dict:
    """A follow event as FollowsTracker.check stores it, and the followed id in what the watcher is known to follow."""
    from xcrawl import store
    uid, name, _, _ = TRACKED[by]
    user = profile(followed)
    ev = {"id": f"{uid}:{user['id']}:{at}", "at_ms": at, "by": {"id": uid, "handle": by, "name": name, "avatar": None},
          "user": user, "following_count": count, "via": via}
    await store.add_follow_event(ev)
    await store.following_add(uid, [user["id"]], at)
    return ev


async def seed(store_path: str, pool) -> dict:
    """Seed the store at store_path and the twscrape pool `pool` (both fresh). Returns what went in."""
    from xcrawl import store
    rng = random.Random(7)
    await store.open_db(store_path)
    for i, (username, role) in enumerate(POOL):
        await store.set_role(username, role)  # the role first, as cmd_import does
        await pool.add_account(username, "_", "_", "_", proxy=f"http://203.0.113.{11 + i}:8080", cookies=f"auth_token={'0' * 40}")
        await pool.mark_inactive(username, "seed data")
    for handle, (uid, name, _, follows) in reversed(TRACKED.items()):  # /tracked lists the newest first
        await store.track(handle, uid, name, None, ["demo"], posts=True, follows=follows)
        await asyncio.sleep(0.002)  # each its own added_at, so that order holds
    now, out = store.now_ms(), {"posts": 0, "with_ca": 0, "with_ticker": 0, "follows": 0}
    for seq, (ago, handle, text, links, extra) in enumerate(POSTS):
        metrics = (rng.randint(0, 40), rng.randint(0, 90), rng.randint(5, 600), rng.randint(0, 12))
        p = bell_post(seq, now - ago * 60_000 - rng.randint(0, 59_000), handle, text, links, metrics, **extra)
        if await put_post(p, p["created_ms"] + rng.randint(1200, 3800)):  # what the bell's lag looks like (p50 ~2 s)
            out["posts"] += 1
            out["with_ca"] += p["detect"]["has_ca"]
            out["with_ticker"] += p["detect"]["has_ticker"]
    counts = dict(FOLLOWING)
    for ago, by, followed, via in sorted(FOLLOWS, key=lambda f: -f[0]):  # oldest first: each count follow moves the counter
        counts[by] += via == "count"
        await put_follow(by, followed, now - ago * 60_000 - rng.randint(0, 59_000), counts[by], via)
        out["follows"] += 1
    for by, count in counts.items():
        await store.save_follows_state(TRACKED[by][0], count, now, now - rng.randint(60_000, 3_000_000))
    await store.kv_set(SEEDED, str(now))
    return out


async def add_live(db_path: str, rng: random.Random) -> str | None:
    """Write one new item now, in turn a post, a post with a contract address and a follow; returns which (None: every
    candidate account has that lane off).

    The server is another process on the same file. store.py runs SQLite in WAL mode (readers never wait, one writer
    at a time) and the server's connection waits up to sqlite's default 5 s for a busy file. This item gets a
    connection of its own, opened here with a 15 s busy timeout and closed after it, and every write below is one short
    transaction that starts with its write and commits at once (store.py commits in each function), so whichever
    process finds the file busy waits its turn instead of failing with "database is locked"."""
    import aiosqlite

    from xcrawl import store
    store.db = await aiosqlite.connect(db_path, timeout=15)
    store.db.row_factory = aiosqlite.Row
    try:
        n = int(await store.kv_get(LIVE_N) or 0)
        kind, k, now = ("post", "ca", "follow")[n % 3], n // 3, store.now_ms()
        lane = "follows" if kind == "follow" else "posts"
        todo = LIVE_FOLLOWS if kind == "follow" else LIVE_POSTS if kind == "post" else LIVE_CA
        for i in range(len(todo)):  # the next in turn whose account is still tracked with that lane on
            item = todo[(k + i) % len(todo)]
            row = await store.tracked_row(item[0])
            if row and row[lane]:
                break
        else:
            item = None
        if item and kind == "follow":
            count = (row["following_count"] or FOLLOWING[item[0]]) + 1
            await put_follow(item[0], item[1], now, count, "count")
            await store.save_follows_state(row["user_id"], count, now)
        elif item:
            author, text, links = item
            created = now - rng.randint(1200, 3800)
            await put_post(bell_post(rng.randrange(1, 1 << 20), created, author, text, links, (0, 0, rng.randint(0, 3), 0)), now)
        await store.kv_set(LIVE_N, str(n + 1))
        return kind if item else None
    finally:
        await store.db.close()
        store.db = None


def prepare(data: str):
    """Refuse a folder that holds xcrawl data this demo did not make; mark a new one as the demo's."""
    held = [f for f in ("xcrawl.db", "accounts.db") if os.path.exists(os.path.join(data, f))]
    if held and not os.path.exists(os.path.join(data, MARK)):
        sys.exit(f"{data} already holds {' and '.join(held)} and is no demo folder: the demo only writes into a folder "
                 f"it made (set XCRAWL_DATA to a new one)")
    os.makedirs(data, exist_ok=True)
    if not os.path.exists(os.path.join(data, MARK)):
        with open(os.path.join(data, MARK), "w", encoding="utf-8") as f:
            f.write("made by examples/demo.py: invented data only, safe to delete\n")


async def seed_once() -> dict | None:
    from xcrawl import config, engine, store
    try:
        await store.open_db(config.STORE_DB)
        if await store.kv_get(SEEDED):
            return None
        await store.db.close()
        return await seed(config.STORE_DB, engine.api.pool)
    finally:
        await store.db.close()


def answers(url: str, headers: dict | None = None) -> bool:
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))  # 127.0.0.1, never through a proxy
    try:
        with opener.open(urllib.request.Request(url, headers=headers or {}), timeout=2) as r:
            return r.status == 200
    except OSError:
        return False


def taken(port: int) -> bool:
    with socket.socket() as s:
        s.settimeout(0.5)
        return s.connect_ex(("127.0.0.1", port)) == 0


def stop(proc: subprocess.Popen):
    """The server child, by its own pid: Ctrl+Break (Windows) or SIGINT, which uvicorn takes as a clean stop; then kill."""
    if proc.poll() is not None:
        return
    try:
        os.kill(proc.pid, signal.CTRL_BREAK_EVENT if os.name == "nt" else signal.SIGINT)
        proc.wait(timeout=15)
    except (OSError, subprocess.TimeoutExpired):
        proc.kill()
        proc.wait(timeout=10)


def interrupted(*_):
    raise KeyboardInterrupt


def run(data: str, live: bool):
    for port in (API_PORT, VIEWER_PORT):
        if taken(port):
            sys.exit(f"port {port} on 127.0.0.1 is taken (a demo already running?): stop it and try again")
    for name in ("SIGTERM", "SIGBREAK"):  # stopped from outside: the same clean stop as Ctrl+C
        if hasattr(signal, name):
            signal.signal(getattr(signal, name), interrupted)
    log_path = os.path.join(data, "server.log")
    env = {**os.environ, "XCRAWL_DATA": data, "XCRAWL_TOKEN": TOKEN, "XCRAWL_HOST": "127.0.0.1", "XCRAWL_PORT": str(API_PORT),
           "XCRAWL_MEDIA_ON": "0", "XCRAWL_HISTORY_ON": "0"}
    # its own process group: the console's Ctrl+C reaches this process only, which then stops the server itself
    group = {"creationflags": subprocess.CREATE_NEW_PROCESS_GROUP} if os.name == "nt" else {"start_new_session": True}
    viewer = None
    with open(log_path, "ab") as log:
        server = subprocess.Popen([sys.executable, "-m", "xcrawl", "serve"], cwd=ROOT, env=env, stdin=subprocess.DEVNULL,
                                  stdout=log, stderr=subprocess.STDOUT, **group)
        try:
            spec = importlib.util.spec_from_file_location("xcrawl_viewer", os.path.join(HERE, "viewer.py"))
            mod = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(mod)
            viewer = mod.Viewer(VIEWER_PORT, f"http://127.0.0.1:{API_PORT}", TOKEN)
            threading.Thread(target=viewer.serve_forever, name="viewer", daemon=True).start()
            deadline = time.time() + 60
            while not (answers(f"http://127.0.0.1:{API_PORT}/health", {"X-API-Key": TOKEN}) and answers(f"http://127.0.0.1:{VIEWER_PORT}/")):
                if server.poll() is not None or time.time() > deadline:
                    sys.exit(f"the xcrawl server did not start: see {log_path}")
                time.sleep(0.3)
            print(f"open http://127.0.0.1:{VIEWER_PORT}", flush=True)
            print(f"invented data in {os.path.basename(data)}/, nothing here talks to X"
                  f"{'; a new item every 6-10 s' if live else ''}. Ctrl+C stops it", flush=True)
            rng, due = random.Random(), time.time() + random.uniform(6, 10)
            while server.poll() is None:
                time.sleep(0.25)
                if live and time.time() >= due:
                    asyncio.run(add_live(os.path.join(data, "xcrawl.db"), rng))
                    due = time.time() + rng.uniform(6, 10)
            print(f"the xcrawl server stopped (exit {server.returncode}): see {log_path}", file=sys.stderr)
        except KeyboardInterrupt:
            pass
        finally:
            if viewer:
                viewer.shutdown()
                viewer.server_close()
            stop(server)
    print(f"stopped; {os.path.basename(data)}/ stays (delete it to start over)", flush=True)


def main():
    ap = argparse.ArgumentParser(description="xcrawl on invented data: the API server, the viewer and new items arriving")
    ap.add_argument("--seed-only", action="store_true", help="seed the data folder and exit")
    ap.add_argument("--no-live", action="store_true", help="add no new item while it runs")
    args = ap.parse_args()
    data = os.path.abspath(os.environ.get("XCRAWL_DATA") or os.path.join(ROOT, "demo-data"))
    prepare(data)
    os.environ["XCRAWL_DATA"] = data  # before xcrawl is imported: config.py reads it then
    from twscrape import set_log_level
    set_log_level("WARNING")  # not one "account added" line per seed account
    n = asyncio.run(seed_once())
    name = os.path.basename(data)
    if args.seed_only:
        if n is None:
            print(f"{name}/ holds the demo's seed already: nothing added")
            return
        print(f"seeded {name}/ with invented data: nothing in it was read from X")
        print(f"  pool      {len(POOL)} accounts (tracker, follows, lookup: 2 each), all inactive: none of them sends a request")
        print(f"  tracked   {len(TRACKED)} accounts: {', '.join(TRACKED)}")
        print(f"  posts     {n['posts']} over the last 6 h, {n['with_ca']} with a contract address, {n['with_ticker']} with a $ticker")
        print(f"  follows   {n['follows']}, each with the followed account's profile")
        return
    run(data, live=not args.no_live)


if __name__ == "__main__":
    main()
