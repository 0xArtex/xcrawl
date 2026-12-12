"""Read the account and proxy files sellers hand out, and pair them two accounts per IP.

Sellers do not agree on a field order, so fields are recognised by shape, not position:
  auth_token  40 hex             ct0         32-160 hex (longer than auth_token)
  2FA secret  16-64 base32 chars email       has an '@'
The first field is the username and the second the password; the field after the email is its
password. Lines may be split with ':' '|' or ';'. A line without an auth_token is rejected: password
login is the most ban-prone step there is, and cookies skip it.
"""
import base64
import csv
import io
import json
import re

HEX = re.compile(r"^[0-9a-f]+$")
B32 = re.compile(r"^[A-Z2-7]{16,64}$")


def cookies_blob(p: str) -> dict | None:
    """Some sellers append the whole browser cookie jar as base64 JSON ([{name, value, domain}, ...])."""
    if len(p) < 200:
        return None
    try:
        jar = json.loads(base64.b64decode(p + "=" * (-len(p) % 4)))
        return {c["name"]: c["value"] for c in jar if isinstance(c, dict) and c.get("name")}
    except (ValueError, TypeError):
        return None


def parse_account(line: str) -> dict:
    parts = [p.strip() for p in re.split(r"[:|;]", line.strip()) if p.strip()]
    jar = {}
    for p in list(parts):
        c = cookies_blob(p)
        if c is not None:
            jar.update(c)
            parts.remove(p)
    if len(parts) < 2:
        raise ValueError("needs at least username and auth_token")
    acc = {"username": parts[0].lstrip("@"), "password": None, "email": None, "email_password": None,
           "auth_token": None, "ct0": None, "totp": None}
    rest = parts[1:]
    for i, p in enumerate(rest):
        low = p.lower()
        if "@" in p and not acc["email"]:
            acc["email"] = p
            if i + 1 < len(rest) and not _special(rest[i + 1]):
                acc["email_password"] = rest[i + 1]
        elif HEX.match(low) and len(p) == 40 and not acc["auth_token"]:
            acc["auth_token"] = low
        elif HEX.match(low) and 32 <= len(p) <= 192 and len(p) != 40 and not acc["ct0"]:
            acc["ct0"] = low
        elif B32.match(p.replace(" ", "")) and not acc["totp"]:
            acc["totp"] = p.replace(" ", "")
    if rest and not _special(rest[0]) and "@" not in rest[0]:
        acc["password"] = rest[0]
    acc["auth_token"] = acc["auth_token"] or jar.get("auth_token")
    acc["ct0"] = jar.get("ct0") or acc["ct0"]
    if not acc["auth_token"]:
        raise ValueError("no auth_token (40 hex chars) on the line")
    return acc


def _special(p: str) -> bool:
    low = p.lower()
    return "@" in p or (HEX.match(low) and len(p) >= 32) or bool(B32.match(p))


def parse_proxy(line: str) -> str:
    """host:port | host:port:user:pass | user:pass@host:port | scheme://... -> scheme://user:pass@host:port"""
    s = line.strip()
    scheme = "http"
    m = re.match(r"^(https?|socks5h?|socks4)://(.+)$", s, re.I)
    if m:
        scheme, s = m.group(1).lower(), m.group(2)
    if "@" in s:
        cred, hostport = s.rsplit("@", 1)
        host, port = hostport.rsplit(":", 1)
        user, pw = cred.split(":", 1)
    else:
        f = s.split(":")
        if len(f) == 2:
            host, port, user, pw = f[0], f[1], None, None
        elif len(f) == 4:
            host, port, user, pw = f
        else:
            raise ValueError("expected host:port or host:port:user:pass")
    if not port.isdigit():
        raise ValueError(f"bad port {port!r}")
    auth = f"{user}:{pw}@" if user else ""
    return f"{scheme}://{auth}{host}:{port}"


def read_proxies(path: str) -> list[str]:
    """A plain list, or a provider CSV with ip / port_http / username / password columns (';' or ',')."""
    with open(path, encoding="utf-8-sig") as f:
        text = f.read()
    head = text.splitlines()[0].lower() if text.strip() else ""
    if "ip" in re.split(r"[;,]", head) and "port_http" in head:
        rows = csv.DictReader(io.StringIO(text), delimiter=";" if ";" in head else ",")
        return [parse_proxy(f"{r['ip']}:{r['port_http']}:{r['username']}:{r['password']}") for r in rows if r.get("ip")]
    return [parse_proxy(l) for _, l in read_lines(path)]


def read_lines(path: str) -> list[tuple[int, str]]:
    with open(path, encoding="utf-8-sig") as f:
        return [(n, l.strip()) for n, l in enumerate(f, 1) if l.strip() and not l.lstrip().startswith("#")]


def pair(accounts: list[dict], proxies: list[str], per_proxy: int = 2, used: dict[str, int] | None = None) -> list[tuple[dict, str]]:
    """Fill each proxy up to per_proxy accounts, counting the pool accounts already on it (`used`)."""
    used = used or {}
    slots = [p for p in proxies for _ in range(max(0, per_proxy - used.get(p, 0)))]
    if len(accounts) > len(slots):
        taken = sum(min(per_proxy, used.get(p, 0)) for p in proxies)
        raise ValueError(f"{len(accounts)} accounts need {len(accounts)} free slots at {per_proxy} per IP; {len(proxies)} proxies have "
                         f"{len(slots)}" + (f" ({taken} taken by accounts already in the pool)" if taken else ""))
    return list(zip(accounts, slots))


def redact(acc: dict) -> str:
    t = acc.get("auth_token") or ""
    return f"@{acc['username']} token {t[:4]}...{t[-4:]} ct0={'yes' if acc.get('ct0') else 'no'} 2fa={'yes' if acc.get('totp') else 'no'}"
