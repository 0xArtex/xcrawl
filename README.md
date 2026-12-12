# xcrawl

Your own X (Twitter) data layer. A pool of X accounts behind static proxies gives you:

- **a read API**: profiles, timelines, posts, search, followers, lists. Under `/twitter/` it uses twitterapi.io's paths
  and field names, so a client written for that service switches by base URL and key.
- **a live tracker**: new posts of the accounts you track arrive in 2 to 4 seconds, with contract addresses and
  `$TICKERS` already detected, on a websocket and in a stored feed.
- **a following tracker**: an alert when a watched account starts following someone.

No credits and no third party in between. It only reads: nothing here posts, likes or DMs.

![xcrawl on seed data: the pool, the tracked accounts and the feed with detected contract addresses](docs/demo.gif)

*Recorded on seed data (invented accounts and posts). Try it yourself, without any X account:*

```bash
uv sync
uv run python examples/seed_demo.py     # fills demo-data/ and prints the next three commands
```

## What you need

- Python 3.12+ and [uv](https://docs.astral.sh/uv/), on a machine that stays on (a small Linux server is enough).
- X accounts that come with their login cookies (step 1).
- Static proxies, one for every one or two accounts (step 2).

## Set it up

### 1. Get X accounts

Buy them from a marketplace that lists X accounts, for example [accsmarket.com](https://accsmarket.com/en/catalog/twitter),
or use accounts you already own. What matters is what comes with each account:

| Field | Needed? | Why |
|---|---|---|
| `auth_token` (40 hex characters) | **required** | the login cookie. xcrawl never logs in with a password: that is the step X bans for |
| `ct0` | wanted | the second cookie; fetched once through the proxy if missing |
| 2FA secret, email and its password | wanted | to unlock an account by hand when X locks it |

So pick listings that say the token or cookies are included. Aged accounts last longer than fresh ones. Buy a small
batch first: sellers' quality varies a lot, and one batch we bought was 11 of 12 suspended on arrival.

### 2. Get proxies

Each account must always come from the same IP, so buy **static** proxies (also sold as dedicated, ISP or datacenter
IPv4), HTTP or SOCKS5, with a username and password. Not rotating or per-request residential ones: an account whose IP
changes on every read gets locked.

- Plan one proxy per lookup account and one per two tracker or follows accounts (the defaults), and keep a proxy
  file per role so the roles do not share an IP.
- Note when the order ends and renew before it does: when our tracker's proxies lapsed, it was blind until they were
  renewed.

### 3. Put both in files

`secrets/` is gitignored. One account per line and one proxy per line; the formats are in [`examples/`](examples).

```
# secrets/accounts.txt  (any field order; ':' '|' or ';' between fields)
username:password:email:email_password:auth_token:ct0:2fa_secret

# secrets/proxies.txt
host:port:user:pass
```

Fields are recognised by their shape, so most sellers' lines work as they are delivered, including a base64 cookie
jar at the end of a line and a proxy seller's CSV export.

### 4. Import them, each into a role

| Role | What it does | Start with |
|---|---|---|
| `lookup` | answers the API's reads, paced like a person (about 9-10 reads an hour each) | 3 or more |
| `tracker` | watches the accounts you track: follows them with notifications on and keeps X lists of them | 2 or more |
| `follows` | polls following counters for the following tracker | 3, only if you want it |

```bash
uv sync
uv run python -m xcrawl import secrets/lookup.txt  secrets/lookup-proxies.txt                    # lookup, 1 per IP
uv run python -m xcrawl import secrets/tracker.txt secrets/tracker-proxies.txt --role tracker    # 2 per IP
uv run python -m xcrawl import secrets/follows.txt secrets/follows-proxies.txt --role follows    # 2 per IP

uv run python -m xcrawl check     # logs in as each account through its own proxy: who is alive
uv run python -m xcrawl pool      # role, requests made, asleep or awake
uv run python -m xcrawl role lookup some_account     # move an account to another role
```

An account already in the pool is skipped on import, so importing a whole file again never changes a role.

### 5. Run it

```bash
export XCRAWL_TOKEN=$(openssl rand -hex 24)     # the owner's token: keep it
uv run python -m xcrawl serve                   # API + trackers on 127.0.0.1:8788
```

```bash
x() { curl -s -H "X-API-Key: $XCRAWL_TOKEN" "http://127.0.0.1:8788$1"; }

x "/twitter/user/info?userName=solana"                       # a profile, twitterapi.io's shape
x "/user/solana/tweets?limit=20"                             # latest posts, each with detect: {cas, tickers}

curl -s -X POST -H "X-API-Key: $XCRAWL_TOKEN" -H "content-type: application/json" \
     -d '{"handles": ["solana"]}' http://127.0.0.1:8788/tracked      # track an account
x "/feed?only_ca=1"                                          # tracked accounts' posts that carry a contract address
# live: a websocket at ws://127.0.0.1:8788/stream?token=$XCRAWL_TOKEN sends {"type": "post", ...}
x "/health"                                                  # pool, tracker lag, what is failing
```

### 6. Hand out keys

Scripts and agents get their own key, with a daily quota, instead of the owner's token:

```bash
uv run python -m xcrawl keys add my-agent                           # 300 reads a day, printed once
uv run python -m xcrawl keys add my-service --kind service --quota none
uv run python -m xcrawl keys list
```

To reach it from other machines, [`deploy/nginx-xcrawl-api.conf`](deploy/nginx-xcrawl-api.conf) puts TLS and a rate
limit in front and keeps the tracker's routes local.

## What to expect

- **Accounts die.** X suspends and locks pool accounts; plan to replace them. Our lookup accounts lasted about two
  months. xcrawl retires a dead account by itself and `/health` says what is failing.
- **Writes are what get accounts locked.** The tracker follows the accounts you track and adds them to X lists. If
  your tracker accounts get locked, set `XCRAWL_READ_ONLY=1`: it then only reads, and an account not yet on a list
  is read from its own timeline, which is slower.
- **Lookups are slow on purpose.** A lookup account that reads like a script is gone in days. With no account free
  the API answers `503` with `Retry-After`, never "not found".

## More

- [`docs/API.md`](docs/API.md): every route, object, quota and error.
- [`docs/HOW-IT-WORKS.md`](docs/HOW-IT-WORKS.md): how the tracker is fast, lookup pacing, saved media, older posts.
- [`docs/SETTINGS.md`](docs/SETTINGS.md): every `XCRAWL_*` setting and its default.
- Tests: `uv run --group dev pytest -q`

Built on [twscrape](https://github.com/vladkens/twscrape) (MIT), pinned and patched in `xcrawl/twpatch.py`.

Automated reads and bought accounts are against X's terms of service. You run this at your own risk and are
responsible for how you use it.

[MIT](LICENSE)
