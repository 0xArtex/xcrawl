"""A screen for xcrawl: serves viewer.html and passes the page's /api/... calls on to an xcrawl server with the key.

    XCRAWL_TOKEN=... uv run python examples/viewer.py        # then open http://127.0.0.1:8790

The key (XCRAWL_TOKEN: the owner's token, or an API key) stays in this process; the browser never sees it. Standard
library only. It is no open proxy: it listens on 127.0.0.1 only, forwards to one base URL (XCRAWL_URL, default
http://127.0.0.1:$XCRAWL_PORT or 8788) and only the calls the page makes: GET feed, follows, tracked, health and saved
media; POST tracked; PATCH and DELETE tracked/<handle>. Anything else is a 404, and so is a request whose Host is not
this address or a write sent from another site (a page elsewhere must not drive the tracker through this key).
VIEWER_PORT moves it off 8790.
"""
import http.client
import json
import os
import re
import sys
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PAGE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "viewer.html")
HANDLE = re.compile(r"[A-Za-z0-9_]{1,15}")
ROUTES = [  # (method, what follows /api/), matched whole
    ("GET", re.compile(r"feed|follows|tracked|health")),
    ("GET", re.compile(r"media/(avatar/)?\d{1,20}/[A-Za-z0-9_][A-Za-z0-9_.-]{0,63}")),
    ("POST", re.compile(r"tracked")),
    ("PATCH", re.compile(r"tracked/[A-Za-z0-9_]{1,15}")),
    ("DELETE", re.compile(r"tracked/[A-Za-z0-9_]{1,15}")),
]
QUERY = re.compile(r"[A-Za-z0-9_.=&%-]{0,200}")  # what the page asks: only_ca=1&limit=50
MAX_BODY = 16 * 1024
PAGE_HEADERS = {"Cache-Control": "no-store", "X-Content-Type-Options": "nosniff", "Referrer-Policy": "no-referrer",
                "X-Frame-Options": "DENY"}


class Handler(BaseHTTPRequestHandler):
    server_version, sys_version = "xcrawl-viewer", ""
    timeout = 15  # a client that stops sending does not hold a thread

    def log_message(self, *_):  # a line per poll, every two seconds, would bury everything else
        pass

    def do_GET(self):
        self.route("GET")

    def do_POST(self):
        self.route("POST")

    def do_PATCH(self):
        self.route("PATCH")

    def do_DELETE(self):
        self.route("DELETE")

    def refuse(self):
        n = self.headers.get("Content-Length", "")
        if n.isdigit() and int(n) <= MAX_BODY:
            self.rfile.read(int(n))  # read, so that closing does not reset the connection before the answer is read
        self.reply(404, b'{"detail": "not here"}')

    do_HEAD = do_PUT = do_OPTIONS = do_TRACE = do_CONNECT = refuse

    def reply(self, status, body, ctype="application/json", headers=None):
        self.send_response(status)
        for k, v in {"Content-Type": ctype, "Content-Length": str(len(body)), **(headers or {})}.items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)

    def trusted(self, method) -> bool:
        """Our own page only: the Host is this address (no DNS rebinding), and a write comes from this origin."""
        host = self.headers.get("Host", "")
        if host not in self.server.hosts:
            return False
        if method == "GET":
            return True
        origin, site = self.headers.get("Origin"), self.headers.get("Sec-Fetch-Site")
        json_body = method == "DELETE" or self.headers.get("Content-Type", "").startswith("application/json")
        return json_body and origin in (None, f"http://{host}") and site in (None, "same-origin")

    def route(self, method):
        path, _, query = self.path.partition("?")
        if not self.trusted(method):
            return self.refuse()
        if path == "/" and method == "GET":
            with open(PAGE, "rb") as f:
                return self.reply(200, f.read(), "text/html; charset=utf-8", PAGE_HEADERS)
        sub = path[5:] if path.startswith("/api/") else ""
        if ".." in sub or not any(m == method and rx.fullmatch(sub) for m, rx in ROUTES):
            return self.refuse()
        if query and (method != "GET" or not QUERY.fullmatch(query)):
            return self.refuse()
        body = None
        if method in ("POST", "PATCH"):
            try:
                n = int(self.headers.get("Content-Length", ""))
            except ValueError:
                n = -1
            if not 0 <= n <= MAX_BODY or "chunked" in self.headers.get("Transfer-Encoding", "").lower():
                return self.reply(413, b'{"detail": "a body of 16 KB at most, with its Content-Length"}')
            body = self.rfile.read(n)
        if method in ("PATCH", "DELETE") and not HANDLE.fullmatch(sub.split("/", 1)[1]):
            return self.refuse()  # checked again right before the call: only a handle goes into the path
        self.forward(method, sub + (f"?{query}" if query else ""), body)

    def forward(self, method, rel, body):
        scheme, host, port, base = self.server.upstream
        conn = (http.client.HTTPSConnection if scheme == "https" else http.client.HTTPConnection)(host, port, timeout=30)
        headers = {"X-API-Key": self.server.token, "Accept": "application/json, */*"}
        if body is not None:
            headers["Content-Type"] = "application/json"
        try:
            try:
                conn.request(method, f"{base}/{rel}", body=body, headers=headers)
                res = conn.getresponse()
            except OSError as e:
                return self.reply(502, json.dumps({"detail": f"xcrawl did not answer at {self.server.upstream_url}: {e}"}).encode())
            self.send_response(res.status)
            self.send_header("Content-Type", res.getheader("Content-Type") or "application/octet-stream")
            self.send_header("Cache-Control", res.getheader("Cache-Control") or "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            if res.getheader("Content-Length"):
                self.send_header("Content-Length", res.getheader("Content-Length"))
            self.end_headers()
            while chunk := res.read(64 * 1024):  # a saved video goes through in pieces
                self.wfile.write(chunk)
        except OSError:
            pass  # the browser left before the answer was through
        finally:
            conn.close()


class Viewer(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, port: int, upstream_url: str, token: str):
        u = urllib.parse.urlsplit(upstream_url)
        if u.scheme not in ("http", "https") or not u.hostname or u.username or u.query or u.fragment:
            raise ValueError(f"XCRAWL_URL must be a plain http(s)://host:port address, not {upstream_url!r}")
        self.upstream = (u.scheme, u.hostname, u.port or (443 if u.scheme == "https" else 80), u.path.rstrip("/"))
        self.upstream_url, self.token = upstream_url, token
        super().__init__(("127.0.0.1", port), Handler)
        self.port = self.server_address[1]
        self.hosts = {f"127.0.0.1:{self.port}", f"localhost:{self.port}"}


def main():
    token = os.environ.get("XCRAWL_TOKEN", "")
    if not token:
        sys.exit("XCRAWL_TOKEN is not set: the viewer passes it to the xcrawl server for the page (set it to the token or an API key)")
    port = int(os.environ.get("VIEWER_PORT", "8790"))
    url = os.environ.get("XCRAWL_URL") or f"http://127.0.0.1:{os.environ.get('XCRAWL_PORT', '8788')}"
    try:
        srv = Viewer(port, url, token)
    except ValueError as e:
        sys.exit(str(e))
    except OSError as e:
        sys.exit(f"cannot listen on 127.0.0.1:{port}: {e}")
    print(f"open http://127.0.0.1:{srv.port}   (xcrawl at {url}; Ctrl+C stops)", flush=True)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        srv.server_close()


if __name__ == "__main__":
    main()
