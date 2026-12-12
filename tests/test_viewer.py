"""examples/viewer.py against a fake xcrawl: the page, the calls it passes on with the key, and what it refuses (it
must never be a way for anything but its own page to reach the xcrawl server, or anything else, with that key)."""
import http.client
import importlib.util
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

SPEC = importlib.util.spec_from_file_location("viewer", Path(__file__).resolve().parents[1] / "examples" / "viewer.py")
viewer = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(viewer)
KEY = "test-key"
JSON = {"Content-Type": "application/json"}


class FakeXcrawl(BaseHTTPRequestHandler):
    seen: list = []  # (method, path, X-API-Key, body) of every request that reached it

    def log_message(self, *_):
        pass

    def answer(self):
        n = int(self.headers.get("Content-Length") or 0)
        self.seen.append((self.command, self.path, self.headers.get("X-API-Key"), self.rfile.read(n) if n else b""))
        out = json.dumps({"path": self.path}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(out)))
        self.end_headers()
        self.wfile.write(out)

    do_GET = do_POST = do_PATCH = do_DELETE = answer


@pytest.fixture
def viewer_srv():
    FakeXcrawl.seen = []
    up = ThreadingHTTPServer(("127.0.0.1", 0), FakeXcrawl)
    v = viewer.Viewer(0, f"http://127.0.0.1:{up.server_address[1]}", KEY)
    for s in (up, v):
        threading.Thread(target=s.serve_forever, daemon=True).start()
    yield v
    for s in (v, up):
        s.shutdown()
        s.server_close()


def call(v, method, target, body=None, headers=None):
    c = http.client.HTTPConnection("127.0.0.1", v.port, timeout=5)
    try:
        c.request(method, target, body=body, headers=headers or {})
        r = c.getresponse()
        return r.status, r.getheader("Content-Type"), r.read()
    finally:
        c.close()


def test_page_and_the_calls_passed_on_with_the_key(viewer_srv):
    status, ctype, page = call(viewer_srv, "GET", "/?ca=1&kind=follows&q=acme")
    assert status == 200 and ctype.startswith("text/html") and b'id="feed"' in page and KEY.encode() not in page
    status, ctype, body = call(viewer_srv, "GET", "/api/feed?only_ca=1")
    assert (status, ctype, json.loads(body)) == (200, "application/json", {"path": "/feed?only_ca=1"})
    assert call(viewer_srv, "PATCH", "/api/tracked/acme_labs", b'{"follows": true}', JSON)[0] == 200
    assert call(viewer_srv, "DELETE", "/api/tracked/acme_labs")[0] == 200
    assert FakeXcrawl.seen == [("GET", "/feed?only_ca=1", KEY, b""), ("PATCH", "/tracked/acme_labs", KEY, b'{"follows": true}'),
                               ("DELETE", "/tracked/acme_labs", KEY, b"")]


def test_refuses_everything_else(viewer_srv):
    refused = [
        ("GET", "/api/accounts"), ("GET", "/api/twitter/user/info?userName=x"), ("GET", "/api/docs/api.md"), ("POST", "/api/feed"),
        ("DELETE", "/api/tracked/bad-handle"), ("DELETE", "/api/tracked/much_too_long_handle"), ("DELETE", "/api/tracked"),
        ("PATCH", "/api/tracked/a%2F..%2Faccounts"), ("GET", "/api/tracked/acme_labs"), ("PUT", "/api/tracked/acme_labs"),
        ("GET", "/api/feed/../accounts"), ("GET", "/api/media/1/../../accounts"), ("GET", "/api/%2e%2e/accounts"),
        ("GET", "/api/media/1/..%2f..%2faccounts"), ("GET", "/api//feed"), ("GET", "/api/feed?q=<x>"),
        ("GET", "http://127.0.0.2:9/api/feed"), ("GET", "http://127.0.0.1:8788/feed"), ("GET", "//127.0.0.2:9/api/feed"),
        ("GET", "/viewer.py"), ("GET", "/api"),
    ]
    for method, target in refused:
        assert call(viewer_srv, method, target, b"{}" if method in ("POST", "PATCH") else None, JSON)[0] == 404, target
    # another site's page: a DNS-rebound Host, a write from a foreign origin or as a form (no preflight), a body too big
    assert call(viewer_srv, "GET", "/api/feed", headers={"Host": "evil.example:8790"})[0] == 404
    assert call(viewer_srv, "POST", "/api/tracked", b'{"handles": ["x"]}', {**JSON, "Origin": "http://evil.example"})[0] == 404
    assert call(viewer_srv, "POST", "/api/tracked", b'{"handles": ["x"]}', {"Content-Type": "text/plain"})[0] == 404
    assert call(viewer_srv, "DELETE", "/api/tracked/acme_labs", headers={"Sec-Fetch-Site": "cross-site"})[0] == 404
    c = http.client.HTTPConnection("127.0.0.1", viewer_srv.port, timeout=5)
    c.putrequest("POST", "/api/tracked")
    c.putheader("Content-Type", "application/json")
    c.putheader("Content-Length", str(viewer.MAX_BODY + 1))
    c.endheaders()
    assert c.getresponse().status == 413
    c.close()
    assert FakeXcrawl.seen == []


class Mute(BaseHTTPRequestHandler):
    def handle(self):  # hangs up without an answer
        pass


def test_xcrawl_without_an_answer_is_a_502_with_the_reason():
    up = ThreadingHTTPServer(("127.0.0.1", 0), Mute)
    v = viewer.Viewer(0, f"http://127.0.0.1:{up.server_address[1]}", KEY)
    for s in (up, v):
        threading.Thread(target=s.serve_forever, daemon=True).start()
    try:
        status, _, body = call(v, "GET", "/api/health")
        assert status == 502 and "did not answer" in json.loads(body)["detail"]
    finally:
        for s in (v, up):
            s.shutdown()
            s.server_close()
