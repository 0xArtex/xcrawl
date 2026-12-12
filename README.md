# xcrawl

xcrawl lets you read X (Twitter) through your own pool of X accounts instead of a paid API. It is for people who
want to see what certain X accounts post the moment they post it, without paying per request. It never posts,
likes or sends DMs. It gives you:

- **A live tracker:** new posts from the accounts you track show up within seconds, with crypto contract
  addresses and `$TICKERS` already picked out.
- **Follow alerts:** see when a tracked account starts following someone.
- **A read API:** profiles, posts, search, followers and lists, in the same format as twitterapi.io (a paid X
  data service), so code written for it works here too.

![The xcrawl viewer: live cards for new posts and new follows of tracked accounts](docs/demo.gif)

## Try it in 2 minutes (no X account needed)

You type the commands below in a terminal, the window where you run commands (Terminal on macOS and Linux,
PowerShell on Windows). First install uv, the tool that installs and runs xcrawl:

```bash
# macOS or Linux
curl -LsSf https://astral.sh/uv/install.sh | sh
```
```powershell
# Windows (PowerShell)
powershell -ExecutionPolicy ByPass -c "irm https://astral.sh/uv/install.ps1 | iex"
```

Close the terminal and open a new one, so it finds uv. Then download xcrawl (this needs git), install what it
needs, and start the demo:

```bash
git clone https://github.com/0xArtex/xcrawl
cd xcrawl
uv sync
uv run python examples/demo.py
```

Open http://127.0.0.1:8790 in your browser: invented accounts and posts, with new cards arriving live. Press
Ctrl+C in the terminal to stop it.

## Set it up for real

Run every command from inside the `xcrawl` folder: xcrawl keeps its data there, in a folder named `data`.

### Step 1: Buy X accounts

Buy them on a marketplace that lists X accounts, for example
[accsmarket.com](https://accsmarket.com/en/catalog/twitter), or use your own. In a listing, look for:

- **The token (`auth_token`) or cookies included. This is a must.** A cookie is a small code a website keeps in
  your browser to remember you are logged in; `auth_token` is X's. xcrawl logs in with it, never with a password.
- **Aged accounts** (made long ago): they last longer than new ones.
- **Nice to have:** `ct0` (a second cookie), the 2FA key, the email and its password. With those you can unlock
  an account by hand if X locks it.

Buy a few first and test them (Step 5): quality varies a lot between sellers, and the authors once received a
batch where 11 of 12 were already suspended. Start with about 5: 2 for tracking and 3 for lookups (Step 4).

### Step 2: Buy proxies

A proxy is a computer your requests pass through, so X sees its internet address (IP) instead of yours. Each
account should always appear from the same address, and a proxy gives it one.

- Buy **static** proxies (sold as static, dedicated, ISP or datacenter IPv4), HTTP or SOCKS5, with a username
  and password. Not rotating ones: they keep changing address.
- How many: one per lookup account and one per two tracker accounts. For the 5 accounts above, that is 4.
- Write down when they expire and renew them in time. When they lapse, the tracker goes blind.

### Step 3: Put them in files

Make a folder named `secrets` with `mkdir secrets` (git ignores it, so it stays private). In it, make four plain
text files: `tracker.txt` and `tracker-proxies.txt` for the tracker accounts and their proxies, `lookup.txt` and
`lookup-proxies.txt` for the lookup accounts and theirs. Put one account or one proxy per line, like this (fake
values):

```
myxuser:Passw0rd:myxuser@example.com:MailPass1:0123456789abcdef0123456789abcdef01234567:fedcba9876543210fedcba9876543210fedcba9876543210:JBSWY3DPEHPK3PXP
proxy.example.com:8000:proxyuser:proxypass
```

That account line is username, password, email, email password, `auth_token` (40 characters), `ct0`, 2FA key;
only the username and `auth_token` are required. Put the username first; xcrawl recognises the rest by their
shape, in any order (keep the email's password right after the email), with `:` `|` or `;` between them, so
most sellers' lines work as they are. For a SOCKS5 proxy, write `socks5://user:pass@host:port`.

### Step 4: Import them

Each account gets one job, called its role:

- **tracker** watches the accounts you track. It follows them and puts them on X lists: that is how it is fast.
- **lookup** answers profile, post and search requests, slowly on purpose so X does not ban it.

```bash
uv run python -m xcrawl import secrets/tracker.txt secrets/tracker-proxies.txt --role tracker
uv run python -m xcrawl import secrets/lookup.txt secrets/lookup-proxies.txt --role lookup
```

You should see: a line like `2 new accounts (0 rejected), 1 proxies, role tracker, 2 per IP`, then one line
starting with `+` per account. A line it cannot read shows as `accounts line N: ...`; with too few proxies it
stops with an error whose last line says how many it needs. Importing a file again is safe: accounts it already
has are skipped.

An optional third role, `follows`, powers the follow alerts: import those accounts with `--role follows` (see
[docs/HOW-IT-WORKS.md](docs/HOW-IT-WORKS.md)).

### Step 5: Check they work

```bash
uv run python -m xcrawl check
uv run python -m xcrawl pool
```

`check` logs in as each account through its own proxy. You should see one line per account: `OK` means X
accepted it, `BAD` means X refused it (X's answer follows), `ERR` means the request failed (the error follows).
`pool` lists each account with its role and whether it is asleep (lookup accounts sleep part of each day).

### Step 6: Start xcrawl

Choose a token: a long password you make up (not the X token from Step 1). It protects your xcrawl. Set it and
start the server, then leave this terminal open (closing it forgets the token). The server runs the API and the
live tracker at http://127.0.0.1:8788, reachable from this computer only. Ctrl+C stops it.

```bash
# macOS or Linux
export XCRAWL_TOKEN="pick-a-long-password-here"
uv run python -m xcrawl serve
```
```powershell
# Windows (PowerShell)
$env:XCRAWL_TOKEN = "pick-a-long-password-here"
uv run python -m xcrawl serve
```

### Step 7: Open the viewer and track your first account

Open a second terminal, go to the `xcrawl` folder, set the same token there (on Windows, the PowerShell way from
Step 6) and start the viewer:

```bash
cd xcrawl
export XCRAWL_TOKEN="pick-a-long-password-here"
uv run python examples/viewer.py
```

Open http://127.0.0.1:8790. The button with the people count opens the tracked list: use "Add @handle" there to
start tracking an account. Each account has two switches: **posts** (its new posts arrive as cards) and
**follows** (follow alerts, which need the `follows` accounts from Step 4).

### Step 8 (optional): Use the API

Your own scripts can read X through xcrawl too, with your token in the `X-API-Key` header. These three read the
profile of @X, your tracked accounts' posts that contain a contract address, and how the accounts are doing:

```bash
curl -s -H "X-API-Key: $XCRAWL_TOKEN" "http://127.0.0.1:8788/twitter/user/info?userName=X"
curl -s -H "X-API-Key: $XCRAWL_TOKEN" "http://127.0.0.1:8788/feed?only_ca=1"
curl -s -H "X-API-Key: $XCRAWL_TOKEN" "http://127.0.0.1:8788/health"
```

In PowerShell, write `curl.exe` instead of `curl` and `$env:XCRAWL_TOKEN` instead of `$XCRAWL_TOKEN`. To give a
script its own key, run `uv run python -m xcrawl keys add my-script`: you should see the key once, after
`my-script (agent, quota 300/day):`. Save it. Every route is in [docs/API.md](docs/API.md).

## Good to know

- **Accounts wear out.** X suspends or locks them sooner or later, so plan to replace them. The authors' lookup
  accounts lasted about two months.
- **Tracker accounts keep getting locked?** Following accounts and putting them on X lists is what X locks them
  for. Stop the server, run `export XCRAWL_READ_ONLY=1` (PowerShell: `$env:XCRAWL_READ_ONLY = "1"`) and start
  it again: the tracker then only reads, and accounts that are not on a list yet are read more slowly.
- **A `503` answer with `Retry-After`** means no account is free right now. Wait that many seconds and retry.
- **Keep it on a computer that stays on**, such as a small Linux server.

## More

- [docs/API.md](docs/API.md): every API route, quota and error.
- [docs/HOW-IT-WORKS.md](docs/HOW-IT-WORKS.md): the roles, lookup pacing, follow alerts, saved media, older posts.
- [docs/SETTINGS.md](docs/SETTINGS.md): every setting and its default.
- Tests: `uv run --group dev pytest -q`
- Built on [twscrape](https://github.com/vladkens/twscrape) (MIT).

Reading X with automated tools and bought accounts is against X's terms of service: use this at your own risk.

License: [MIT](LICENSE)
