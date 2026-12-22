"""python -m xcrawl <command>

  import <accounts.txt> <proxies> [--role lookup|tracker|follows|batch] [--per-ip N]
                                        add accounts (proxies: list or provider CSV) to the pool. --role lookup
                                        (the default) only reads profiles, timelines and posts; tracker is a burner
                                        of the live tracker; follows polls the following tracker's watch list;
                                        batch answers the owner's 100-profile reads only.
                                        --per-ip: accounts per proxy, counting the ones already on it (default 1
                                        for lookup, 2 for the trackers)
  role <lookup|tracker|follows|batch> <username...>
                                        move accounts between the roles
  check [username...]                   log in as each account (default: all) through its own proxy, report who is alive
  pool                                  pool summary
  follows [resume]                      the tracker's brake on follows: burners lost in the last day and the hold
                                        they put on every follow. resume ends the hold now (the hourly caps stay)
  keys add <name> [--kind agent|service|admin] [--quota N|none] [--note text]
                                        make an API key (printed once; docs/API.md). agent (the default) never waits
                                        for an account and has a daily quota (XCRAWL_KEY_QUOTA); service waits like
                                        the owner; admin may also manage the tracker
  keys list | revoke <name> | quota <name> <N|none> | usage [days]
  serve                                 run the API and the live tracker
"""
import asyncio
import logging
import sys

from . import config  # noqa: F401 -- sets the twscrape environment before anything imports it
from .accounts import pair, parse_account, read_lines, read_proxies, redact

ROLES = ("lookup", "tracker", "follows", "batch")


async def cmd_import(acc_path: str, proxy_path: str, role: str = "lookup", per_ip: int | None = None):
    from collections import Counter
    from . import store
    from .engine import api, fetch_ct0
    await store.open_db()
    accs, bad = [], 0
    for n, line in read_lines(acc_path):
        try:
            accs.append(parse_account(line))
        except ValueError as e:
            bad += 1
            print(f"  accounts line {n}: {e}")
    proxies = read_proxies(proxy_path)
    per_ip = per_ip or (1 if role == "lookup" else 2)
    pool = await api.pool.get_all()
    used = Counter(a.proxy for a in pool if a.proxy)
    # an account already in the pool keeps its proxy and its role (`role` changes it), so re-importing a
    # whole file never turns the tracker's burners into lookup accounts
    have = {a.username.lower() for a in pool}
    for a in [a for a in accs if a["username"].lower() in have]:
        print(f"  = @{a['username']} is already in the pool, skipped")
    accs = [a for a in accs if a["username"].lower() not in have]
    print(f"{len(accs)} new accounts ({bad} rejected), {len(proxies)} proxies, role {role}, {per_ip} per IP")
    for acc, proxy in pair(accs, proxies, per_ip, used):
        try:
            if not acc["ct0"]:
                acc["ct0"] = await fetch_ct0(acc["auth_token"], proxy)
            # the role first: a running tracker (refresh_burners, every 15 s) takes an account with no role row
            # as a burner and starts following and building lists with it
            await store.set_role(acc["username"], role)
            await api.pool.add_account(
                acc["username"], acc["password"] or "_", acc["email"] or "_", acc["email_password"] or "_",
                proxy=proxy, cookies=f"auth_token={acc['auth_token']}; ct0={acc['ct0']}", mfa_code=acc["totp"])
            print(f"  + {redact(acc)} via {proxy.split('@')[-1]} as {role}")
        except Exception as e:  # noqa: BLE001
            print(f"  ! {redact(acc)}: {e}")


async def cmd_check(names: list[str] | None = None):
    """One signed request per account, through its own proxy: who X thinks we are, and where the
    account is based. X answers an unsigned request (no x-client-transaction-id) with a 404, so this
    goes through twscrape's signer exactly as a real read would."""
    from twscrape.api import GQL_URL, OP_AboutAccountQuery
    from twscrape.models import parse_about
    from twscrape.queue_client import XClIdGenStore
    from twscrape.utils import encode_params
    from urllib.parse import urlparse
    from .engine import api
    want = {n.lstrip("@").lower() for n in names or []}
    for acc in [a for a in await api.pool.get_all() if not want or a.username.lower() in want]:
        clt = acc.make_client()
        try:
            gen = await XClIdGenStore.get(acc.username, proxy=acc.proxy, cookies=acc.cookies)

            async def get(url, params=None):
                return await clt.request("GET", url, params=params, headers={"x-client-transaction-id": gen.calc("GET", urlparse(url).path)})

            rep = await get("https://x.com/i/api/1.1/account/settings.json")
            who = rep.json().get("screen_name") if rep.status_code == 200 else None
            params = encode_params({"variables": {"screenName": acc.username}, "features": {"responsive_web_graphql_timeline_navigation_enabled": True}})
            ab = await get(f"{GQL_URL}/{OP_AboutAccountQuery}", params)
            about = parse_about(ab.json()) if ab.status_code == 200 else None
            lim = f"{rep.headers.get('x-rate-limit-remaining', '?')}/{rep.headers.get('x-rate-limit-limit', '?')}"
            where = f"based in {about.account_based_in or '?'}" if about else f"about http {ab.status_code}"
            if who:
                print(f"  OK  @{acc.username:<16} as @{who:<16} {where:<24} settings limit {lim}")
            else:
                print(f"  BAD @{acc.username:<16} http {rep.status_code} {rep.text[:160]}")
        except Exception as e:  # noqa: BLE001
            print(f"  ERR @{acc.username:<16} {type(e).__name__}: {str(e)[:160]}")
        finally:
            await clt.aclose()


async def cmd_role(role: str, names: list[str]):
    from . import store
    from .engine import api
    await store.open_db()
    known = {a.username.lower(): a.username for a in await api.pool.get_all()}
    for n in names:
        u = known.get(n.lstrip("@").lower())
        if not u:
            print(f"  ! @{n.lstrip('@')}: not in the pool")
            continue
        await store.set_role(u, role)
        print(f"  @{u} -> {role}")
    print("a running server picks this up within 15 s (the tracker) and on the next lookup")


async def cmd_follows(resume: bool):
    import time
    from . import store
    from .poller import loss_hold
    await store.open_db()
    now = time.time()
    at = lambda s: time.strftime("%Y-%m-%d %H:%M UTC", time.gmtime(s))  # noqa: E731
    released = float(await store.kv_get("follows_released_at") or 0)
    rows = await store.losses(int((now - config.LOSS_WINDOW_S) * 1000))
    for r in rows:
        print(f"  lost {at(r['at'] / 1000)}  @{r['account']:<18} {(r['why'] or '')[:110]}{'  (released)' if r['at'] / 1000 <= released else ''}")
    hold = loss_hold(now, [r["at"] / 1000 for r in rows], released)
    hour = await store.follow_times(int((now - 3600) * 1000))
    print(f"{len(rows)} tracker accounts lost in the last {config.LOSS_WINDOW_S / 3600:g} h; {len(hour)} follows and unfollows in the last hour "
          f"(caps: pool {config.FOLLOWS_POOL_HOURLY}/h, one burner {config.FOLLOWS_BURNER_HOURLY}/h)")
    if not hold:
        print("no hold: follows run at the hourly caps")
    elif resume:
        await store.kv_set("follows_released_at", str(now))
        print(f"hold ended (it ran until {at(hold['until'])}); a running server resumes follows within 5 minutes, at the hourly caps")
    else:
        print(f"ON HOLD until {at(hold['until'])}: {hold['why']}")


async def cmd_pool():
    from . import store
    from .engine import api
    await store.open_db()
    print(await api.pool.stats())
    pace = {p["username"]: p for p in await api.pool.lookup_status()}
    for a in await api.pool.accounts_info():
        p = pace.get(a["username"], {})
        print(f"  @{a['username']:<20} {p.get('role', '?'):<8} active={a['active']} reqs={a['total_req']} lookups={p.get('lookups_total', 0)} "
              f"last={a['last_used']} {'asleep until ' + p['asleep_until'][11:16] + 'Z' if p.get('asleep_until') else ''} {a['error_msg'] or ''}")


async def cmd_keys(args: list[str]):
    from . import keys, store
    await store.open_db()
    sub = args[0] if args else ""
    if sub == "add" and len(args) >= 2:
        name, opt = args[1], dict(zip(args[2::2], args[3::2]))
        kind = opt.get("--kind", "agent")
        if kind not in keys.KINDS or set(opt) - {"--kind", "--quota", "--note"}:
            print(__doc__)
            sys.exit(1)
        q = opt.get("--quota", "none" if kind != "agent" else str(config.KEY_QUOTA))
        quota = None if q.lower() == "none" else int(q)
        kid, key, h = keys.new_key()
        await store.add_api_key(kid, name, kind, h, quota, opt.get("--note"))
        print(f"{name} ({kind}, quota {quota if quota is not None else 'none'}/day): {key}")
        print("this is the only time the key is shown; the store keeps its hash")
    elif sub == "list":
        for k in await store.api_keys():
            from datetime import datetime, timezone
            at = lambda ms: datetime.fromtimestamp(ms / 1000, timezone.utc).strftime('%Y-%m-%d %H:%MZ') if ms else '-'  # noqa: E731
            state = "REVOKED" if k["revoked_at"] else "active"
            print(f"  {k['name']:<20} {k['kind']:<8} {state:<8} quota {str(k['quota_day'] or 'none'):<6} today {k['used_today']:<5} "
                  f"last used {at(k['last_used_at'])}  id {k['id']}  {k['note'] or ''}")
    elif sub == "revoke" and len(args) == 2:
        print("revoked" if await store.revoke_api_key(args[1]) else "no such active key")
    elif sub == "quota" and len(args) == 3:
        quota = None if args[2].lower() == "none" else int(args[2])
        print(f"quota {quota if quota is not None else 'none'}" if await store.set_api_key_quota(args[1], quota) else "no such key")
    elif sub == "usage":
        days = int(args[1]) if len(args) > 1 else 7
        for r in await store.api_usage_report(days):
            print(f"  {r['day']}  {r['name']:<20} {r['reads']}")
    else:
        print(__doc__)
        sys.exit(1)


async def closing(coro):
    """Run a command that opens the store, then close it: aiosqlite's worker thread keeps the process alive otherwise."""
    from . import store
    try:
        return await coro
    finally:
        if store.db is not None:
            await store.db.close()


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    cmd, args = (sys.argv[1], sys.argv[2:]) if len(sys.argv) > 1 else ("", [])
    if cmd == "import" and len(args) >= 2:
        opt = dict(zip(args[2::2], args[3::2]))
        role = opt.get("--role", "lookup")
        if role not in ROLES or set(opt) - {"--role", "--per-ip"}:
            print(__doc__)
            sys.exit(1)
        asyncio.run(closing(cmd_import(args[0], args[1], role, int(opt["--per-ip"]) if "--per-ip" in opt else None)))
    elif cmd == "role" and len(args) >= 2 and args[0] in ROLES:
        asyncio.run(closing(cmd_role(args[0], args[1:])))
    elif cmd == "check":
        asyncio.run(cmd_check(args))
    elif cmd == "pool":
        asyncio.run(closing(cmd_pool()))
    elif cmd == "follows" and args in ([], ["resume"]):
        asyncio.run(closing(cmd_follows(bool(args))))
    elif cmd == "keys":
        asyncio.run(closing(cmd_keys(args)))
    elif cmd == "serve":
        import uvicorn
        # behind nginx the client address (for keys.py's bad-key lockout) is X-Forwarded-For from the proxy
        uvicorn.run("xcrawl.server:app", host=config.HOST, port=config.PORT, log_level="info",
                    proxy_headers=True, forwarded_allow_ips=config.TRUST_PROXY)
    else:
        print(__doc__)
        sys.exit(1)


if __name__ == "__main__":
    main()
