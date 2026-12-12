"""API keys: who may read, how much, and ahead of whom.

Every caller presents a key (`X-API-Key: xk_...`, or `Authorization: Bearer xk_...`). The owner's XCRAWL_TOKEN from
secrets/env still works and is the only credential that can manage the tracker (POST/DELETE /tracked) or see the
accounts; it is not a key, it is the owner. Keys are made on the server, by the owner, with
`python -m xcrawl keys add <name>`; there is no HTTP route that creates one. The key is printed once; the store keeps
its SHA-256, so a copy of xcrawl.db gives nobody a key.

Three kinds:
  admin    everything the owner can do, no quota (a second owner credential, revocable)
  service  the owner's own services: every read route, waits up to 20 s for a pool account like the owner,
           a daily quota only if one is set
  agent    an AI agent session, a script: every read route, but it never waits for an account (a 503 with Retry-After at
           once when none is free), never takes one of the last XCRAWL_AGENT_RESERVE free accounts, shares
           XCRAWL_AGENT_HOURLY reads an hour with every other agent key, and has a daily quota (XCRAWL_KEY_QUOTA
           unless `--quota` says otherwise). So an agent can never starve the service keys' reads.

A read is one request to X (one profile, one page of a timeline or a follower list); the pool charges it to the key
that asked (lookup.py CLIENT) as the account is taken, so retries and empty pages count as what they cost.

Ten bad keys from one address in ten minutes lock that address out for ten minutes (a 429), so a key cannot be guessed
through the public port.
"""
import contextvars
import hashlib
import secrets
import time
from dataclasses import dataclass

from fastapi import HTTPException, Request

from . import config, lookup, store

KINDS = ("admin", "service", "agent")
BAD_MAX, BAD_WINDOW_S = 10, 600


@dataclass
class Client:
    id: str
    name: str
    kind: str
    quota_day: int | None

    @property
    def admin(self) -> bool:
        return self.kind == "admin"


OWNER = Client(id="owner", name="owner", kind="admin", quota_day=None)
CLIENT: contextvars.ContextVar[Client | None] = contextvars.ContextVar("xcrawl_api_client", default=None)


# ---------------------------------------------------------------- keys
def hash_key(key: str) -> str:
    return hashlib.sha256(key.encode()).hexdigest()


def new_key() -> tuple[str, str, str]:
    """(id, key, hash). The id is in the key so a presented key is matched to its row without scanning the hashes."""
    kid = secrets.token_hex(4)
    key = f"xk_{kid}_{secrets.token_urlsafe(27)}"
    return kid, key, hash_key(key)


def key_id(key: str) -> str | None:
    parts = key.split("_", 2)
    return parts[1] if len(parts) == 3 and parts[0] == "xk" and len(parts[1]) == 8 else None


def presented(request: Request) -> str:
    h = request.headers
    return (h.get("x-api-key") or h.get("authorization", "").removeprefix("Bearer ").strip() or "").strip()


async def from_token(token: str) -> Client | None:
    """The client a credential stands for: the owner's token, or a live key. None for anything else."""
    if not token:
        return None
    if config.TOKEN and secrets.compare_digest(token, config.TOKEN):
        return OWNER
    kid = key_id(token)
    row = await store.api_key(kid, hash_key(token)) if kid else None
    if not row or row["revoked_at"]:
        return None
    return Client(id=row["id"], name=row["name"], kind=row["kind"], quota_day=row["quota_day"])


# ---------------------------------------------------------------- bad keys per address
_bad: dict[str, list[float]] = {}


def bad_key_blocked(ip: str, now: float | None = None) -> bool:
    now = now or time.time()
    fails = [t for t in _bad.get(ip, ()) if t > now - BAD_WINDOW_S]
    if fails:
        _bad[ip] = fails
    else:
        _bad.pop(ip, None)
    return len(fails) >= BAD_MAX


def note_bad_key(ip: str, now: float | None = None):
    if len(_bad) > 10_000:  # a scan of the whole internet is not a memory leak
        _bad.clear()
    _bad.setdefault(ip, []).append(now or time.time())


# ---------------------------------------------------------------- authentication
async def authenticate(request: Request) -> Client:
    ip = request.client.host if request.client else "?"
    if bad_key_blocked(ip):
        raise HTTPException(429, "too many bad keys from this address, try again in ten minutes", headers={"retry-after": str(BAD_WINDOW_S)})
    got = presented(request)
    if not got:
        raise HTTPException(401, "no key: send X-API-Key: xk_... (or Authorization: Bearer xk_...)")
    c = await from_token(got)
    if not c:
        note_bad_key(ip)
        raise HTTPException(401, "bad key")
    if c is not OWNER:
        await store.touch_api_key(c.id)
    return c


def _seconds_to_next_hour() -> int:
    now = time.time()
    return max(1, int((int(now // 3600) + 1) * 3600 - now))


async def admit(client: Client):
    """A client's quota and its class's cap, checked before the read it is about to make."""
    if client.quota_day is not None:
        used = await store.api_usage_today(client.id)
        if used >= client.quota_day:
            until = max(1, int(86400 - time.time() % 86400))
            raise HTTPException(429, {"error": "quota", "message": f"key {client.name} used its {client.quota_day} reads for today; the quota resets at 00:00 UTC",
                                      "used_today": used, "quota_day": client.quota_day, "retry_after_s": until}, headers={"retry-after": str(until)})
    if client.kind == "agent" and config.AGENT_HOURLY:
        used = await store.api_usage_kind_hour("agent", int(time.time() // 3600))
        if used >= config.AGENT_HOURLY:
            until = _seconds_to_next_hour()
            raise HTTPException(429, {"error": "agent_cap", "message": f"agent keys together used their {config.AGENT_HOURLY} reads for this hour",
                                      "retry_after_s": until}, headers={"retry-after": str(until)})


def bind(c: Client):
    """The pool charges this task's reads to the client, and paces it by kind."""
    CLIENT.set(c)
    lookup.CLIENT.set(c.id)
    lookup.AGENT.set(c.kind == "agent")


async def reader(request: Request) -> Client:
    """Dependency of every read route: a valid key within its quota; the pool then charges its reads to it."""
    c = await authenticate(request)
    await admit(c)
    bind(c)
    return c


async def admin(request: Request) -> Client:
    """Dependency of the routes that change or reveal the pool: the owner's token or an admin key."""
    c = await authenticate(request)
    if not c.admin:
        raise HTTPException(403, "this route is for the owner")
    bind(c)
    return c


async def me(client: Client) -> dict:
    """What a client may ask about itself: who it is and how much of its allowance is left."""
    hour = int(time.time() // 3600)
    today = await store.api_usage_today(client.id)
    out = {"name": client.name, "kind": client.kind, "quota_day": client.quota_day, "used_today": today,
           "left_today": None if client.quota_day is None else max(0, client.quota_day - today),
           "used_this_hour": await store.api_usage_hour(client.id, hour)}
    if client.kind == "agent":
        used = await store.api_usage_kind_hour("agent", hour)
        out["agents_this_hour"] = {"used": used, "cap": config.AGENT_HOURLY}
    return out
