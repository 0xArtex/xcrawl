"""Find contract addresses and tickers in a post.

Pure functions, no I/O, so the hot path costs microseconds. On-chain confirmation (is this base58
string really a mint?) is a separate, slower step and lives in chains.py.

A hit carries where it was found: `text` (the post itself), `link` (an expanded URL in the post) or
`quote` (the quoted post). A CA that only appears in a quoted post is still a CA the author pushed,
but the feed shows it differently.
"""
import re
from urllib.parse import urlparse

B58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
B58_IDX = {c: i for i, c in enumerate(B58)}

SOL_RE = re.compile(r"(?<![1-9A-HJ-NP-Za-km-z])([1-9A-HJ-NP-Za-km-z]{32,44})(?![1-9A-HJ-NP-Za-km-z])")
EVM_RE = re.compile(r"(?<![0-9A-Za-z])(0x[0-9a-fA-F]{40})(?![0-9A-Za-z])")
# $TICKER: a letter first, so "$100" and "$5k" are prices, not tickers
TICKER_RE = re.compile(r"(?<![\w$])\$([A-Za-z][A-Za-z0-9_]{0,19})(?![\w])")

# addresses that show up in posts but are never the token being called
EVM_NOISE = {
    "0x0000000000000000000000000000000000000000",
    "0x000000000000000000000000000000000000dead",
}
SOL_NOISE = {
    "So11111111111111111111111111111111111111112",  # wrapped SOL
    "11111111111111111111111111111111",  # system program
    "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",
    "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb",
    "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v",  # USDC
    "Es9vMFrzaCERmJfrF4H2FdD4ZFtSLu8CFXfuNbJ2nsaZ",  # USDT
}
# a cashtag of a major or a fiat is a market comment, not a call
MAJOR_TICKERS = {"BTC", "ETH", "SOL", "BNB", "USDC", "USDT", "USD", "XRP", "DOGE", "HYPE", "EUR", "SPX", "QQQ"}

# host -> chain hint; the address itself is still taken by regex from the URL
LINK_HOSTS = {
    "pump.fun": "sol", "bonk.fun": "sol", "letsbonk.fun": "sol", "believe.app": "sol",
    "photon-sol.tinyastro.io": "sol", "bullx.io": None, "axiom.trade": "sol", "jup.ag": "sol",
    "birdeye.so": None, "dexscreener.com": None, "gmgn.ai": None, "defined.fi": None,
    "four.meme": "bsc", "zora.co": "base", "clanker.world": "base", "flaunch.gg": "base",
    "basescan.org": "base", "bscscan.com": "bsc", "etherscan.io": "eth", "solscan.io": "sol",
}
PATH_CHAINS = {"solana": "sol", "sol": "sol", "bsc": "bsc", "base": "base", "eth": "eth", "ethereum": "eth",
               "robinhood": "robinhood", "arbitrum": "arb", "arc": "arc"}
# on these hosts the address in the path is usually a pool, not the token
PAIR_HOSTS = {"dexscreener.com", "photon-sol.tinyastro.io", "axiom.trade"}


def b58decode(s: str) -> bytes | None:
    n = 0
    for c in s:
        i = B58_IDX.get(c)
        if i is None:
            return None
        n = n * 58 + i
    body = n.to_bytes((n.bit_length() + 7) // 8, "big") if n else b""
    return b"\0" * (len(s) - len(s.lstrip("1"))) + body


def looks_like_sol(s: str) -> bool:
    """A real pubkey decodes to 32 bytes and reads as noise: mixed case, and almost always a digit.
    That rejects long base58-legal words ("Supercalifragilistic...") and hashtag runs."""
    if s in SOL_NOISE or s.isdigit():
        return False
    if not (any(c.isupper() for c in s) and any(c.islower() for c in s)):
        return False
    if not any(c.isdigit() for c in s) and len(s) < 40:
        return False
    raw = b58decode(s)
    return raw is not None and len(raw) == 32


def host_of(url: str) -> str:
    h = (urlparse(url).hostname or "").lower()
    return h[4:] if h.startswith("www.") else h


def chain_hint(url: str) -> str | None:
    host = host_of(url)
    hint = LINK_HOSTS.get(host)
    if hint:
        return hint
    for seg in urlparse(url).path.lower().split("/"):
        if seg in PATH_CHAINS:
            return PATH_CHAINS[seg]
    q = urlparse(url).query.lower()
    m = re.search(r"chain=(\w+)", q)
    return PATH_CHAINS.get(m.group(1)) if m else None


def scan_text(text: str, source: str, url: str | None = None) -> list[dict]:
    out = []
    host = host_of(url) if url else None
    hint = chain_hint(url) if url else None
    pair = host in PAIR_HOSTS if host else False
    for m in EVM_RE.finditer(text or ""):
        a = m.group(1).lower()
        if a not in EVM_NOISE:
            out.append({"address": a, "chain": hint if hint in ("bsc", "base", "eth", "robinhood", "arb", "arc") else "evm",
                        "source": source, "host": host, "maybe_pair": pair})
    for m in SOL_RE.finditer(text or ""):
        a = m.group(1)
        if looks_like_sol(a):
            out.append({"address": a, "chain": "sol", "source": source, "host": host, "maybe_pair": pair})
    return out


def tickers_in(text: str) -> list[str]:
    seen = []
    for m in TICKER_RE.finditer(text or ""):
        t = m.group(1).upper()
        if t not in seen:
            seen.append(t)
    return seen


def detect(text: str, links: list[str] = (), quoted_text: str | None = None, quoted_links: list[str] = (),
           cashtags: list[str] = ()) -> dict:
    """-> {cas: [...], tickers: [...], has_ca, has_ticker}. Duplicates collapse to the first, most direct source."""
    hits = scan_text(text, "text")
    for u in links or ():
        hits += scan_text(u, "link", u)
    if quoted_text:
        hits += scan_text(quoted_text, "quote")
    for u in quoted_links or ():
        hits += scan_text(u, "quote", u)
    cas, seen = [], set()
    for h in hits:
        k = h["address"]
        if k in seen:
            # a later link can still tell us the chain of a bare 0x in the text
            prev = next(x for x in cas if x["address"] == k)
            if prev["chain"] == "evm" and h["chain"] != "evm":
                prev["chain"] = h["chain"]
            continue
        seen.add(k)
        cas.append(h)
    tickers = tickers_in(text)
    for t in cashtags or ():
        t = t.upper().lstrip("$")
        if t and t not in tickers:
            tickers.append(t)
    calls = [t for t in tickers if t not in MAJOR_TICKERS]
    return {"cas": cas, "tickers": tickers, "has_ca": bool(cas), "has_ticker": bool(calls)}
