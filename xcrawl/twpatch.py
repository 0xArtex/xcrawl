"""Three fixes to the pinned twscrape (0.20.1), applied when this module is imported.

  users   A bot's "Automated by @operator" label embeds the operator as a partial User: rest_id and a
          core with only screen_name. to_old_rep keys users by id and the last copy wins, so the
          partial replaced the operator's full profile and every post by the operator (or a retweet or
          quote of one) in that response failed with KeyError 'name' and was dropped. On 2026-10-17 a
          tracked account retweeted an operator beside that operator's bot ("Automated by @operator") all
          day: every list read failed for 23 hours. Upstream #341, fixed in e83bc13d after 0.20.1 and not
          released yet. A full copy now wins over a partial one; a partial-only user stays unparseable,
          as upstream keeps it, so a bot's profile lookup still parses to the bot alone.
  dumps   Each item that fails to parse wrote the whole response (~1 MB) to /tmp/twscrape, one file
          per item, for every read: 30k files and 33 GB filled the RAM-backed /tmp on 2026-10-17. Then
          the dump's own OSError failed the read it came from. Now one dump per kind and error in an
          hour, XCRAWL_PARSE_DUMPS_PER_HOUR (10) in all, every failure counted in /health, and a dump
          that cannot be written is logged and the read goes on.
  signers Every request is signed (x-client-transaction-id) by a signer each account builds from x.com as it
          sees it. For some accounts that build fails every time ("Signing script not found (assets: 1 loaded,
          1 failed)"), and twscrape then drops the request without trying another account: on 2026-11-29 a
          follows account failed this way on every pick and two lookup accounts lost 112 lookups in 40 hours.
          A signer is not bound to its account (2026-11-24: such an account's reads answer 200 signed with
          another's), so an account whose own signer cannot be parsed borrows the one another account built
          last. It tries its own again whenever twscrape asks for a fresh one (a 404: X rotated the keys), and
          /health names each borrower and whose signer it uses (signers_borrowed). Any other error, or nothing
          to borrow, is raised as before.
  refused An answer that carries X's errors and no data was handed to the parser as is, and parsed as nothing: a
          profile read as "not found", a timeline as "no posts", a follows page as "follows nobody". On 2026-12-10
          ~20:25 UTC X suspended 10 of the 13 lookup accounts; each still logged in and answered every read with
          HTTP 403 "(64) Your account is suspended and is not permitted to access this feature.", and twscrape only
          retires an account on 326, 32 or a bare 403. In the next 19 hours a caller of the API stored 684 accounts
          as not_found, 217 of them posting that week (spacex among them). Now code 64 retires the account the way 326 does and the read moves
          to the next one; any other answer with errors and no data fails the read with XRefused (the API answers
          502), so a caller never stores it as a fact. A deleted post (200, "_Missing") passes as before.

Remove each fix once a twscrape release carries it (the users one is in upstream main since 2026-10-05; the
signers and refused ones are ours).
"""
import logging
import os
import time
from collections import Counter, defaultdict

from twscrape import models, utils
from twscrape.queue_client import GqlFeaturesOutdatedError, HandledError, QueueClient, XClIdGenStore, has_data
from twscrape.xclid import XClIdGen, XClIdParseError

log = logging.getLogger("xcrawl.twpatch")
DUMPS_PER_HOUR = int(os.environ.get("XCRAWL_PARSE_DUMPS_PER_HOUR", "10"))

_to_old_rep = utils.to_old_rep
_write_dump = models._write_dump


def _named(u: dict) -> bool:
    return bool((u.get("core") or {}).get("name") or (u.get("legacy") or {}).get("name"))


def to_old_rep(obj: dict) -> dict:
    rep = _to_old_rep(obj)
    users = rep["users"]
    partial = {uid for uid, u in users.items() if "name" not in u}
    if not partial:
        return rep
    for u in utils.get_typed_object(obj, defaultdict(list)).get("User", []):
        uid = str(u.get("rest_id") or "")
        if uid in partial and _named(u):
            # twscrape's own conversion of that one full copy; the last full copy wins, as upstream
            full = _to_old_rep({"user": u})["users"].get(uid)
            if full and "name" in full:
                users[uid] = full
    return rep


failures: Counter = Counter()  # (kind, error) -> items that failed to parse since start
_hour = {"h": -1, "dumped": set(), "count": Counter()}


def write_dump(kind: str, e: Exception, x: dict, obj: dict):
    sig = (kind, f"{type(e).__name__}: {e}"[:160])
    failures[sig] += 1
    h = int(time.time() // 3600)
    if h != _hour["h"]:
        if _hour["count"]:
            log.warning("parse failures in the hour from %s UTC: %s",
                        time.strftime("%Y-%m-%d %H:00", time.gmtime(_hour["h"] * 3600)), dict(_hour["count"]))
        _hour.update(h=h, dumped=set(), count=Counter())
    _hour["count"][f"{sig[0]} {sig[1]}"] += 1
    if sig in _hour["dumped"] or len(_hour["dumped"]) >= DUMPS_PER_HOUR:
        return
    _hour["dumped"].add(sig)
    try:
        _write_dump(kind, e, x, obj)  # still inside _parse_items' except, so the traceback is there
    except OSError as oe:
        log.warning("parse dump for %s %s not written: %s", *sig, oe)


def failure_counts() -> dict[str, int]:
    return {f"{k} {err}": n for (k, err), n in failures.most_common()}


_newest = {"gen": None, "by": None}  # the signer built last, and the account that built it
borrowed: dict[str, str] = {}  # account -> the account whose signer it uses while its own cannot be parsed


async def store_get(cls, username: str, proxy: str | None = None, cookies: dict[str, str] | None = None,
                    fresh=False) -> XClIdGen:
    # twscrape's XClIdGenStore.get in full (it does not wrap the old one, so a second import only re-binds it)
    if username in cls.items and not fresh:
        return cls.items[username]
    try:
        gen = await XClIdGen.create(proxy=proxy, cookies=cookies)
    except XClIdParseError as e:
        gen, donor = _newest["gen"], _newest["by"]
        if gen is None or donor == username:
            raise  # no other account has built one: twscrape's own error, as before
        if borrowed.get(username) != donor:  # once when it starts borrowing and each time the donor changes
            log.warning("@%s could not build its own request signer (%s); it signs with the one @%s built",
                        username, e, donor)
        borrowed[username] = donor
    else:
        if borrowed.pop(username, None):
            log.info("@%s builds its own request signer again", username)
        _newest.update(gen=gen, by=username)
    cls.items[username] = gen
    return gen


def signers_borrowed() -> dict[str, str]:
    return dict(borrowed)


class XRefused(GqlFeaturesOutdatedError):
    """X answered with errors and no data. A subclass of the one error twscrape's request loop raises to the caller
    (the others it swallows into None, which a timeline reads as its end), so the read fails instead of parsing as
    empty. The account is not blamed: the refusal may be about what was asked."""


SUSPENDED = "(64) "  # "Your account is suspended and is not permitted to access this feature.": the reading account
suspended: Counter = Counter()  # account -> reads refused with code 64 since start (it is retired on the first)
refused: Counter = Counter()    # (queue, http, first error) -> reads failed with XRefused since start

_check_rep = QueueClient._check_rep


def _errors(rep) -> tuple[object, list[str]]:
    try:
        res = rep.json()
    except Exception:  # noqa: BLE001 -- html, empty: twscrape's own check deals with it
        return None, []
    errs = res.get("errors") if isinstance(res, dict) else None
    return res, [f"({e.get('code', -1)}) {e.get('message', '')}" for e in errs or [] if isinstance(e, dict)]


async def check_rep(self, rep) -> None:
    res, errors = _errors(rep)
    if any(e.startswith(SUSPENDED) for e in errors):
        who = getattr(rep, "__username", "?")
        suspended[who] += 1
        log.warning("@%s is suspended by X (%s answered %s): taken out of the pool", who, self.queue, rep.status_code)
        await self._close_ctx(-1, inactive=True, msg="; ".join(errors)[:300])
        raise HandledError()  # twscrape's way to try the next account
    await _check_rep(self, rep)  # raises for what twscrape handles; returning means "parse it"
    if errors and not has_data(rep, res) and not (rep.status_code == 200 and any("_Missing" in e for e in errors)):
        refused[(self.queue, rep.status_code, errors[0][:120])] += 1
        raise XRefused(f"X answered {self.queue} with {rep.status_code} and no data: {'; '.join(errors)[:200]}")


def refusals() -> dict:
    return {"suspended": dict(suspended), "refused": {f"{q} {h} {e}": n for (q, h, e), n in refused.most_common(10)}}


utils.to_old_rep = models.to_old_rep = to_old_rep
models._write_dump = write_dump
XClIdGenStore.get = classmethod(store_get)
QueueClient._check_rep = check_rep
