"""GraphQL operation ids, read from the logged-in web app instead of hard-coded.

X rotates query ids with web deploys. twscrape ships a snapshot; this module scans the bundles the
logged-in page loads (queryId:"...",operationName:"...") and keeps the result in data/ops.json, so a
rotation costs one refresh instead of a broken tracker. Refreshed daily, and on demand when an
operation starts answering 404/400.

2026-12-11: X is moving accounts one by one to a rewritten web client ("x-web", Vite + Relay, page links
.../x-web/x-web/entry-client-<hash>.js). Its bundles hold Relay persisted queries under other names and with other
variables (its UserTweets takes a screen name, not a userId), so none of the operations the tracker sends can take an
id from it, and from 2026-12-10 01:48 UTC the one tracker account that was asked got that client and every refresh
found 0 ids, re-fetched x.com/home every ~16 s and logged 5,400+ warnings. The old ids still work on X's servers, and
some accounts still get the legacy page (responsive-web/client-web main.<hash>.js). So refresh() is given every active
account, skips an account served x-web after its one page fetch (its bundles are never read, its ids never written),
reads the first legacy page's bundles, and starts with the account that worked last time. A round in which none worked
keeps the ids it has, logs one warning and waits FAIL_RETRY_S before the next (due()); /health shows it (status()).
"""
import asyncio
import json
import logging
import os
import re
import time

from . import config

log = logging.getLogger("xcrawl.ops")

PATH = os.path.join(config.DATA, "ops.json")
MAX_AGE_S = 24 * 3600
FAIL_RETRY_S = 3600      # after a round in which no account worked, the next waits this long (it was every ~16 s)
PAGE_TIMEOUT_S = 45      # one account's x.com/home; a dead proxy must not hold the round
MIN_OPS = 50
OP_RE = re.compile(r'queryId:"([\w-]+)",operationName:"(\w+)",operationType:"(\w+)"')
# the legacy client's scripts; a page without any is X's new client (x-web), and its bundles are not read. A script,
# not the path alone: the x-web page links an icon under the same path (icon-ios.<hash>.png, seen live 2026-12-11)
LEGACY_RE = re.compile(r"/responsive-web/client-web/[\w./-]+\.js")

_ops: dict[str, str] = {}
_loaded_at = 0.0
_by: str | None = None              # the account whose page gave the ids; tried first next time
_retry_at = 0.0                     # no refresh before then: the last round failed (resets on restart)
_failing_since: float | None = None  # the first failed round since the last success
_last_try = 0.0
_last_error: str | None = None
_tried = 0                          # accounts asked in the last round
_new_client = 0                     # of them, served X's new client
_lock = asyncio.Lock()


def _load_file():
    global _ops, _loaded_at, _by
    try:
        with open(PATH) as f:
            j = json.load(f)
        _ops, _loaded_at = j["ops"], j["at"]
        _by = j.get("by")
    except (OSError, ValueError, KeyError):
        pass


def _when(t: float) -> str:
    return time.strftime("%Y-%m-%d %H:%M UTC", time.gmtime(t)) if t else "never (twscrape's built-in ids are used)"


async def refresh(accs) -> int:
    """Scan the logged-in bundles as the first of `accs` served the legacy page. Returns the number of operations found.

    Raises RuntimeError when no account worked; the message says why, and due() is false for FAIL_RETRY_S after it."""
    from twscrape.xclid import _make_client, get_scripts_list, get_tw_page_text
    global _ops, _loaded_at, _by, _retry_at, _failing_since, _last_try, _last_error, _tried, _new_client
    if not isinstance(accs, (list, tuple)):
        accs = [accs]
    if not accs:
        raise RuntimeError("no account to read the ids with")
    if not _ops:
        _load_file()
    async with _lock:
        accs = sorted(accs, key=lambda a: a.username != _by)  # stable: the last good account first, the rest in order
        tried = new_client = few = errors = best = 0
        last_problem = ""
        found: dict[str, str] = {}
        for acc in accs:
            tried += 1
            clt = _make_client(proxy=acc.proxy, cookies=acc.cookies)
            try:
                try:
                    page = await asyncio.wait_for(get_tw_page_text("https://x.com/home", clt), PAGE_TIMEOUT_S)
                except Exception as e:  # noqa: BLE001 -- a logged-out or proxy-less account; the next may work
                    errors += 1
                    last_problem = f"@{acc.username}: {type(e).__name__}: {e}"[:200]
                    log.debug("ops refresh: @%s home page failed: %s", acc.username, e)
                    continue
                if not LEGACY_RE.search(page):
                    new_client += 1
                    log.debug("ops refresh: @%s is on X's new web app, skipped", acc.username)
                    continue
                try:
                    # x-web scripts a legacy page may also link are never read: their ids are Relay ones (see above)
                    urls = [u for u in get_scripts_list(page) if "/x-web/" not in u]
                except Exception as e:  # noqa: BLE001
                    urls, last_problem = [], f"@{acc.username}: {e}"[:200]
                sem = asyncio.Semaphore(12)

                async def body(u):
                    async with sem:
                        try:
                            return (await clt.get(u)).text
                        except Exception:  # noqa: BLE001
                            return ""

                texts = await asyncio.gather(*(body(u) for u in urls))
                # ~1,100 bundles: scanning them on the event loop stalled every API request for ~30s
                found = await asyncio.to_thread(lambda: {m.group(2): m.group(1) for t in texts for m in OP_RE.finditer(t)})
            finally:
                await clt.aclose()
            if len(found) >= MIN_OPS:
                break
            few += 1
            best = max(best, len(found))
            log.debug("ops refresh: @%s legacy page gave only %d ids", acc.username, len(found))
            found = {}
        _last_try, _tried, _new_client = time.time(), tried, new_client
        if len(found) < MIN_OPS:
            parts = [f"{tried} account{'s' if tried != 1 else ''} tried"]
            if new_client:
                parts.append(f"{new_client} got X's new web app (no request ids in it)")
            if few:
                parts.append(f"{few} legacy pages gave too few ids (at most {best})")
            if errors:
                parts.append(f"{errors} home pages failed (last: {last_problem})")
            _last_error = ", ".join(parts) + f"; keeping the ids from {_when(_loaded_at)}; next try in {FAIL_RETRY_S // 60} min"
            _retry_at = _last_try + FAIL_RETRY_S
            if _failing_since is None:
                # from when the ids went stale (the first round is tried then), not this round: a restart mid-incident
                # must not reset it, or the watchdog's alarm calls it "over" and opens again 3 h later
                _failing_since = min(_last_try, _loaded_at + MAX_AGE_S) if _loaded_at else _last_try
            raise RuntimeError(_last_error)
        _ops, _loaded_at, _by = found, time.time(), acc.username
        _retry_at, _failing_since, _last_error = 0.0, None, None
        tmp = PATH + ".tmp"
        with open(tmp, "w") as f:
            json.dump({"at": _loaded_at, "ops": found, "by": _by}, f)
        os.replace(tmp, PATH)
        log.info("ops refreshed: %d operations from @%s's page (%d accounts tried, %d on X's new web app)",
                 len(found), _by, tried, new_client)
        return len(found)


def stale() -> bool:
    if not _ops:
        _load_file()  # a restart must not count as "never refreshed"
    return time.time() - _loaded_at > MAX_AGE_S


def due() -> bool:
    """Stale, and not inside the wait after a failed round: what the poller asks before refresh()."""
    return stale() and time.time() >= _retry_at


def status() -> dict:
    """For /health. An external watchdog alarms on failing_since_ms: keep the key names."""
    if not _ops:
        _load_file()
    now = time.time()
    return {"at_ms": int(_loaded_at * 1000) or None, "age_s": round(now - _loaded_at) if _loaded_at else None,
            "count": len(_ops), "by": _by,
            "failing_since_ms": int(_failing_since * 1000) if _failing_since is not None else None,
            "last_try_ms": int(_last_try * 1000) or None, "retry_at_ms": int(_retry_at * 1000) if _retry_at > now else None,
            "last_error": _last_error, "tried": _tried, "new_client": _new_client}


def op(name: str) -> str:
    """'<queryId>/<name>' for the URL. Falls back to twscrape's snapshot when discovery has not run."""
    if not _ops:
        _load_file()
    if name in _ops:
        return f"{_ops[name]}/{name}"
    import twscrape.api as t
    fallback = getattr(t, f"OP_{name}", None)
    if fallback:
        return fallback
    raise KeyError(f"unknown GraphQL operation {name}; run an ops refresh")
