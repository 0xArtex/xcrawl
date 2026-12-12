import asyncio
import contextlib
import hashlib
import json
import os
from types import SimpleNamespace as V

import httpx
import pytest

from xcrawl import config, engine, legacy, media, poller, server, store

P = "2120929211204665717"  # a post whose only media is a video thumb
PHOTO = "https://pbs.twimg.com/media/GaBc123.jpg"
ORIG = "https://pbs.twimg.com/media/GaBc123?format=jpg&name=orig"
THUMB = "https://pbs.twimg.com/ext_tw_video_thumb/1/pu/img/Th.jpg"
VIDEO = "https://video.twimg.com/ext_tw_video/1/pu/vid/avc1/720x1280/Hi.mp4?tag=12"


def post(pid, media_=(), created_ms=1000, seen_ms=None, **kw):
    return {"id": pid, "url": f"https://x.com/caller/status/{pid}", "kind": "post", "created_ms": created_ms,
            "seen_ms": seen_ms if seen_ms is not None else created_ms + 2000,
            "author": {"id": "42", "handle": "caller", "name": "Caller", "avatar": None}, "text": "gm", "links": [],
            "media": list(media_), "quoted": None, "retweeted": None,
            "detect": {"cas": [], "tickers": [], "has_ca": False, "has_ticker": False}, **kw}


def photo(url=PHOTO):
    return {"type": "photo", "url": url}


def fake_fetch(answer, calls):
    """media.fetch: answer(url) is the file's bytes, or an exception to raise. The allowlist holds as in the real one."""
    async def fetch(url, dest, max_bytes, hosts=media.HOSTS):
        media.check_url(url, hosts)
        calls.append(url)
        a = answer(url)
        if isinstance(a, Exception):
            raise a
        os.makedirs(os.path.dirname(dest), exist_ok=True)
        with open(dest, "wb") as f:
            f.write(a)
        return len(a)
    return fetch


def strip_local(p):
    p = json.loads(json.dumps(p))
    for ms in store._media_lists(p):
        for m in ms or []:
            for k in store.LOCAL_KEYS:
                m.pop(k, None)
    return p


@pytest.fixture(autouse=True)
def media_dir(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "MEDIA_DIR", str(tmp_path / "media"))
    monkeypatch.setattr(config, "MEDIA_ON", True)
    monkeypatch.setattr(config, "MEDIA_TRIES", 4)
    monkeypatch.setattr(config, "MEDIA_MIN_FREE_GB", 0)
    return tmp_path / "media"


@pytest.fixture
async def db(tmp_path):
    await store.open_db(str(tmp_path / "x.db"))
    yield store.db
    await store.db.close()


# ---------------------------------------------------------------- what is saved, and its name
def test_items_name_the_posts_own_media_then_the_quoted_and_the_retweeted_posts():
    p = post(P, [photo(), {"type": "video", "thumb": THUMB, "video": VIDEO},
                 {"type": "video", "thumb": "https://pbs.twimg.com/amplify_video_thumb/2/img/Old.jpg"},   # stored before 2026-12-08
                 {"type": "gif", "thumb": "https://pbs.twimg.com/tweet_video_thumb/G.jpg", "video": "https://video.twimg.com/tweet_video/G.mp4"}],
             quoted={"id": "1", "media": [photo("https://pbs.twimg.com/media/Q.png")]},
             retweeted={"id": "2", "media": [photo("https://pbs.twimg.com/card_img/1/R")]})
    got = [(i["name"], i["kind"], i["where"]) for i in media.items(p)]
    assert got == [("0.jpg", "photo", "post"), ("1.mp4", "video", "post"), ("1.thumb.jpg", "thumb", "post"),
                   ("2.thumb.jpg", "thumb", "post"), ("3.mp4", "gif", "post"), ("3.thumb.jpg", "thumb", "post"),
                   ("q0.png", "photo", "quoted"), ("r0.jpg", "photo", "retweeted")]
    assert media.items(p)[1]["src"] == VIDEO
    assert media.items(post(P)) == [] and media.items(post(P, quoted={"id": "1", "media": None})) == []
    assert all(media.file_path(P, i["name"]) for i in media.items(p))   # every name it makes, the route serves


def test_a_post_from_the_older_posts_pull_keeps_pictures_and_thumbs_but_not_a_videos_file(monkeypatch):
    p = {**post(P, [photo(), {"type": "video", "thumb": THUMB, "video": VIDEO},
                    {"type": "gif", "thumb": "https://pbs.twimg.com/tweet_video_thumb/G.jpg", "video": "https://video.twimg.com/tweet_video/G.mp4"}]),
         "via": "history"}
    monkeypatch.setattr(config, "MEDIA_HISTORY_VIDEOS", False)
    assert [(i["name"], i["kind"]) for i in media.items(p)] == [("0.jpg", "photo"), ("1.thumb.jpg", "thumb"), ("2.mp4", "gif"), ("2.thumb.jpg", "thumb")]
    monkeypatch.setattr(config, "MEDIA_HISTORY_VIDEOS", True)
    assert ("1.mp4", "video") in [(i["name"], i["kind"]) for i in media.items(p)]
    monkeypatch.setattr(config, "MEDIA_HISTORY_VIDEOS", False)
    assert ("1.mp4", "video") in [(i["name"], i["kind"]) for i in media.items({**p, "via": "bell"})]   # seen live: kept


def test_engine_keeps_the_best_mp4_of_a_video_and_a_gifs_file():
    hi = "https://video.twimg.com/ext_tw_video/1/pu/vid/avc1/720x1280/hi.mp4?tag=12"
    t = V(media=V(photos=[V(url=PHOTO)],
                  videos=[V(thumbnailUrl=THUMB, variants=[
                      V(contentType="video/mp4", bitrate=832000, url="https://video.twimg.com/ext_tw_video/1/pu/vid/avc1/480x852/mid.mp4"),
                      V(contentType="application/x-mpegURL", bitrate=9_000_000, url="https://video.twimg.com/ext_tw_video/1/pu/pl/x.m3u8"),
                      V(contentType="video/mp4", bitrate=2176000, url=hi),
                      V(contentType="video/mp4", bitrate=256000, url="https://video.twimg.com/ext_tw_video/1/pu/vid/avc1/320x568/lo.mp4")]),
                          V(thumbnailUrl="https://pbs.twimg.com/amplify_video_thumb/2/img/U.jpg", variants=[])],
                  animated=[V(thumbnailUrl="https://pbs.twimg.com/tweet_video_thumb/G.jpg", videoUrl="https://video.twimg.com/tweet_video/G.mp4"), None]))
    assert engine._media(t) == [{"type": "photo", "url": PHOTO},
                                {"type": "video", "thumb": THUMB, "video": hi},
                                {"type": "video", "thumb": "https://pbs.twimg.com/amplify_video_thumb/2/img/U.jpg"},
                                {"type": "gif", "thumb": "https://pbs.twimg.com/tweet_video_thumb/G.jpg", "video": "https://video.twimg.com/tweet_video/G.mp4"}]
    assert engine._media(V(media=None)) == []


def test_legacy_keeps_the_best_mp4_when_the_bell_sends_the_variants():
    t = {"extended_entities": {"media": [
        {"type": "photo", "media_url_https": PHOTO},
        {"type": "video", "media_url_https": THUMB, "video_info": {"variants": [
            {"content_type": "application/x-mpegURL", "url": "https://video.twimg.com/ext_tw_video/1/pu/pl/x.m3u8"},
            {"content_type": "video/mp4", "bitrate": 632000, "url": "https://video.twimg.com/a/lo.mp4"},
            {"content_type": "video/mp4", "bitrate": 2176000, "url": "https://video.twimg.com/a/hi.mp4"}]}},
        {"type": "animated_gif", "media_url_https": "https://pbs.twimg.com/tweet_video_thumb/G.jpg",
         "video_info": {"variants": [{"content_type": "video/mp4", "bitrate": 0, "url": "https://video.twimg.com/tweet_video/G.mp4"}]}},
        {"type": "video", "media_url_https": THUMB}]}}
    assert legacy._media(t) == [{"type": "photo", "url": PHOTO},
                                {"type": "video", "thumb": THUMB, "video": "https://video.twimg.com/a/hi.mp4"},
                                {"type": "gif", "thumb": "https://pbs.twimg.com/tweet_video_thumb/G.jpg", "video": "https://video.twimg.com/tweet_video/G.mp4"},
                                {"type": "video", "thumb": THUMB}]


def test_the_file_route_takes_only_names_this_module_makes(media_dir):
    root = os.path.realpath(str(media_dir))
    assert media.file_path(P, "0.jpg") == os.path.join(root, "17", P, "0.jpg")
    for name in ("q0.thumb.jpg", "r12.mp4", "1.thumb.webp", "3.jpeg", "0.png", "0.gif"):
        assert media.file_path(P, name)
    for name in ("..", ".", "../0.jpg", "0.jpg/..", "a/0.jpg", "a\\0.jpg", "..\\0.jpg", "0.JPG", "0.exe", "123.jpg", "x0.jpg",
                 "qq0.jpg", "0.jpg\n", "0..jpg", "0.thumb.thumb.jpg", "", "0.jpg.part", "/etc/passwd", "q.jpg", "٣.jpg", None):
        assert media.file_path(P, name) is None, name
    for pid in ("12a", "../12", "", "1" * 21, "١٢", "12/34", "-1", "12\n", None):
        assert media.file_path(pid, "0.jpg") is None, pid


# ---------------------------------------------------------------- one download
GOOD = [PHOTO, ORIG, THUMB, VIDEO, "https://video.twimg.com/tweet_video/G.mp4"]
BAD = ["http://pbs.twimg.com/media/a.jpg", "https://evil.com/a.jpg", "https://pbs.twimg.com.evil.com/a.jpg",
       "https://video.twimg.com.evil.com/a.mp4", "https://pbs.twimg.com@evil.com/x.jpg", "https://user:pw@pbs.twimg.com/x.jpg",
       "https://pbs.twimg.com:8443/x.jpg", "https://pbs.twimg.com\\@evil.com/x.jpg", "https://pbs.twimg.com/x.jpg#@evil.com",
       "https://pbs.twimg.com/x .jpg", "https://pbs.twimg.com/x\n.jpg", "https://abs.twimg.com/x.png", "https://PBS.twimg.com/x.jpg",
       "https://pbs.twimg.com", "file:///etc/passwd", "//pbs.twimg.com/x.jpg", "", None]


def test_only_x_media_cdn_links_over_https_pass():
    for u in GOOD:
        assert media.check_url(u) == u
    for u in BAD:
        with pytest.raises(media.Refused):
            media.check_url(u)


class FakeResp:
    def __init__(self, status=200, headers=None, chunks=(), boom=None):
        self.status_code, self.headers, self.chunks, self.boom = status, headers or {}, chunks, boom

    async def aiter_content(self):
        for c in self.chunks:
            yield c
        if self.boom:
            raise self.boom


class FakeSession:
    """curl_cffi's AsyncSession as fetch() uses it: every stream() call is recorded."""

    def __init__(self, resp, calls):
        self.resp, self.calls = resp, calls

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return None

    @contextlib.asynccontextmanager
    async def stream(self, method, url, **kw):
        self.calls.append((method, url, kw))
        yield self.resp


def answering(monkeypatch, resp):
    calls = []
    monkeypatch.setattr(media, "_session", lambda: FakeSession(resp, calls))
    return calls


async def test_fetch_asks_nothing_for_a_link_off_the_allowlist_and_follows_no_redirect(tmp_path, monkeypatch):
    dest = str(tmp_path / "f" / "0.jpg")
    calls = answering(monkeypatch, FakeResp(200, {"content-type": "image/jpeg"}, [b"x"]))
    for u in BAD:
        with pytest.raises(media.Refused):
            await media.fetch(u, dest, 1000)
    assert calls == []
    calls = answering(monkeypatch, FakeResp(302, {"location": "https://evil.com/x.jpg"}))
    with pytest.raises(media.Refused, match="redirect"):
        await media.fetch(PHOTO, dest, 1000)
    assert calls == [("GET", PHOTO, {"allow_redirects": False})] and not os.path.exists(dest)


async def test_fetch_streams_to_a_part_file_and_keeps_nothing_it_did_not_finish(tmp_path, monkeypatch):
    dest = str(tmp_path / "f" / "1.mp4")
    gone = lambda: not os.path.exists(dest) and not os.path.exists(dest + ".part")  # noqa: E731
    answering(monkeypatch, FakeResp(200, {"content-type": "video/mp4"}, [b"a" * 400] * 3))
    assert await media.fetch(VIDEO, dest, 1200) == 1200 and open(dest, "rb").read() == b"a" * 1200
    assert not os.path.exists(dest + ".part")
    os.remove(dest)
    answering(monkeypatch, FakeResp(200, {"content-type": "video/mp4"}, [b"a" * 600] * 3))      # past the cap mid-body
    with pytest.raises(media.Refused, match="cap"):
        await media.fetch(VIDEO, dest, 1000)
    assert gone()
    answering(monkeypatch, FakeResp(200, {"content-type": "video/mp4", "content-length": "5000"}, [b"a"]))  # said so up front
    with pytest.raises(media.Refused, match="cap"):
        await media.fetch(VIDEO, dest, 1000)
    assert gone()
    answering(monkeypatch, FakeResp(200, {"content-type": "text/html"}, [b"<html>"]))
    with pytest.raises(media.Refused, match="content-type"):
        await media.fetch(PHOTO, dest, 1000)
    answering(monkeypatch, FakeResp(200, {"content-type": "image/jpeg"}, [b"a" * 10], boom=RuntimeError("curl: (56) reset")))
    with pytest.raises(media.Failed, match="reset"):
        await media.fetch(PHOTO, dest, 1000)
    assert gone()
    for st in (403, 404, 410):
        answering(monkeypatch, FakeResp(st))
        with pytest.raises(media.Gone):
            await media.fetch(PHOTO, dest, 1000)
    for st in (429, 500, 503):
        answering(monkeypatch, FakeResp(st))
        with pytest.raises(media.Failed):
            await media.fetch(PHOTO, dest, 1000)
    assert gone()


async def test_the_download_session_has_no_proxy_follows_no_redirect_and_speaks_only_https():
    from curl_cffi import CurlOpt
    s = media._session()
    try:
        assert s.allow_redirects is False and not s.proxies and not s.cookies
        assert s.curl_options == {CurlOpt.PROXY: "", CurlOpt.NOPROXY: "*", CurlOpt.PROTOCOLS_STR: "https",
                                  CurlOpt.MAX_RECV_SPEED_LARGE: media.RECV_MAX_BPS}
        assert media.RECV_MAX_BPS * 60 >= 300 << 20 and media.FETCH_DEADLINE_S >= 600   # the largest file fits in a minute
    finally:
        await s.close()


# ---------------------------------------------------------------- a post's files
async def test_a_photo_is_asked_at_its_original_size_and_its_stored_link_on_a_404(db, monkeypatch):
    calls = []
    monkeypatch.setattr(media, "fetch", fake_fetch(lambda u: media.Gone(404) if "name=orig" in u else b"small", calls))
    await store.save_post(post(P, [photo()]))
    s = media.Saver()
    patched = await s.save(P)
    assert calls == [ORIG, PHOTO] and patched["media"][0]["local"] == f"/media/{P}/0.jpg"
    assert (await store.media_rows(P))["0.jpg"]["status"] == "saved"
    calls.clear()
    monkeypatch.setattr(media, "fetch", fake_fetch(lambda u: media.Gone(403), calls))   # 403: no other size to try
    await store.save_post(post("2120929211204665718", [photo()]))
    assert await s.save("2120929211204665718") is None and calls == [ORIG]
    assert (await store.media_rows("2120929211204665718"))["0.jpg"]["status"] == "gone"
    # a backfill's post is patched like any other, but not announced on the live stream
    monkeypatch.setattr(media, "fetch", fake_fetch(lambda u: b"jpg", calls))
    await store.save_post(post("2120929211204665719", [photo()]))
    q = poller.hub.subscribe()
    try:
        assert (await s.save("2120929211204665719", media.LOW))["media"][0]["local"] and q.empty()
    finally:
        poller.hub.unsubscribe(q)


async def test_enqueue_never_raises_and_downloads_wait_while_the_disk_is_short(db, monkeypatch):
    s = media.Saver()
    assert not s.enqueue({"media": [photo()]})                               # no id: refused, not raised into a read
    assert not s.enqueue(post(P, [{"type": "photo", "url": 5}, {"type": "video", "thumb": None}]))
    assert s.prio == {}
    calls = []
    monkeypatch.setattr(media, "fetch", fake_fetch(lambda u: b"jpg", calls))
    monkeypatch.setattr(media, "PAUSE_S", 0.01)
    monkeypatch.setattr(config, "MEDIA_WORKERS", 1)
    monkeypatch.setattr(config, "MEDIA_MIN_FREE_GB", 1e12)                  # no disk has that much free
    await store.save_post(post(P, [photo()]))
    s.start()
    try:
        await asyncio.sleep(0.05)
        assert s.enqueue(await store.get_post(P))
        await asyncio.sleep(0.1)
        assert calls == [] and s.running == {P} and "XCRAWL_MEDIA_MIN_FREE_GB" in s.status()["paused"]
        assert await store.media_rows(P) == {}                                 # waiting costs the post no try
        monkeypatch.setattr(config, "MEDIA_MIN_FREE_GB", 0)
        for _ in range(100):
            if (await store.media_rows(P)).get("0.jpg"):
                break
            await asyncio.sleep(0.01)
        assert calls == [ORIG] and s.status()["paused"] is None and s.status()["saved"] == 1
    finally:
        await s.stop()


async def test_gone_is_final_an_error_is_tried_again_up_to_media_tries_and_a_refusal_at_once(db, monkeypatch):
    monkeypatch.setattr(config, "MEDIA_TRIES", 3)
    monkeypatch.setattr(media, "RETRY_S", (0.02, 0.02, 0.02))
    calls = []

    def answer(u):
        return (media.Failed("http 503") if "Fail" in u else media.Gone(404) if "Gone" in u
                else media.Refused("content-type 'text/html'") if "Odd" in u else b"jpg")
    monkeypatch.setattr(media, "fetch", fake_fetch(answer, calls))
    await store.save_post(post(P, [photo(f"https://pbs.twimg.com/media/{n}.jpg") for n in ("Fail", "Gone", "Ok", "Odd")]))
    s = media.Saver()
    q = poller.hub.subscribe()
    try:
        assert await s.save(P) is None and len(s.later) == 1 and s.prio == {}   # a file has tries left: no patch, a retry
        rows = await store.media_rows(P)
        assert {n: (r["status"], r["tries"]) for n, r in rows.items()} == {"0.jpg": ("error", 1), "1.jpg": ("gone", 1),
                                                                         "2.jpg": ("saved", 1), "3.jpg": ("error", 3)}
        await asyncio.sleep(0.1)
        assert s.prio == {P: media.NEW} and not s.later                # the retry put it back in the queue
        assert await s.save(P) is None
        assert (await store.media_rows(P))["0.jpg"]["tries"] == 2
        await asyncio.sleep(0.1)
        patched = await s.save(P)                                      # the third try is the last
        assert (await store.media_rows(P))["0.jpg"]["tries"] == 3 and not s.later
        assert [m.get("local") for m in patched["media"]] == [None, None, f"/media/{P}/2.jpg", None]
        assert q.get_nowait() == {"type": "media", "post": patched} and q.empty()
        n = len(calls)
        assert await s.save(P) is None and len(calls) == n and q.empty()   # nothing left to try, nothing new to say
        fail = f"https://pbs.twimg.com/media/Fail?format=jpg&name=orig"
        assert calls.count(fail) == 3 and calls.count("https://pbs.twimg.com/media/Gone.jpg") == 1   # Gone: orig 404, then the link
        assert s.status()["saved"] == 1 and s.status()["gone"] == 1 and s.status()["errors"] == 4
    finally:
        poller.hub.unsubscribe(q)
        await s.stop()


async def test_the_local_links_change_nothing_else_and_survive_a_later_text_completion(db, monkeypatch):
    calls = []
    monkeypatch.setattr(media, "fetch", fake_fetch(lambda u: b"bytes", calls))
    p = post(P, [photo(), {"type": "video", "thumb": THUMB, "video": VIDEO}], text="the CA is at the end, cut…", cut=True,
             quoted={"id": "9", "text": "quoted", "media": [photo("https://pbs.twimg.com/media/Q.png")]})
    await store.save_post(p)
    held = json.loads(json.dumps(p))   # what the tracker holds in memory for a cut post (Tracker.cut), with no local links
    q = poller.hub.subscribe()
    try:
        patched = await media.Saver().save(P)
        stored = await store.get_post(P)
        assert stored == patched and strip_local(stored) == p          # only the local keys are new
        assert [(m.get("local"), m.get("local_thumb")) for m in stored["media"]] == [
            (f"/media/{P}/0.jpg", None), (f"/media/{P}/1.mp4", f"/media/{P}/1.thumb.jpg")]
        assert stored["quoted"]["media"][0]["local"] == f"/media/{P}/q0.png"
        assert q.get_nowait()["type"] == "media"
        ca = "7xKXtg2CW87d97TXJSDpbD5jBkheTqA83TZRuJosgAsU"
        full = {**held, "text": f"the CA is at the end, cut short no more {ca}", "links": [],
                "detect": {"cas": [{"address": ca}], "tickers": [], "has_ca": True, "has_ticker": False}}
        await poller.Tracker().complete(held, full)
        after = await store.get_post(P)
        assert after["text"] == full["text"] and after["cut"] is False and after["detect"]["has_ca"]
        assert after["media"] == stored["media"] and after["quoted"] == stored["quoted"]
        assert [x["id"] for x in await store.posts(only_ca=True)] == [P]
        upd = q.get_nowait()
        assert upd["type"] == "update" and upd["post"] == after          # what goes out carries the links too
    finally:
        poller.hub.unsubscribe(q)


async def test_ingest_queues_new_posts_only_and_returns_before_any_download(db, monkeypatch):
    monkeypatch.setattr(config, "MEDIA_WORKERS", 1)
    s = media.Saver()
    monkeypatch.setattr(media, "saver", s)
    started, release, calls = asyncio.Event(), asyncio.Event(), []

    async def slow(url, dest, max_bytes):   # a CDN that does not answer until told to
        calls.append(url)
        started.set()
        await release.wait()
        return await fake_fetch(lambda u: b"jpg", [])(url, dest, max_bytes)
    monkeypatch.setattr(media, "fetch", slow)
    t = poller.Tracker()
    t.tracked_ids, t.added_at = {"42": "caller"}, {"42": 0}
    now = store.now_ms()
    with_media, plain = post(P, [photo()], created_ms=now), post("2120929211204665718", created_ms=now)
    s.start()
    try:
        await asyncio.sleep(0.05)                                      # the start-up re-queue: nothing yet
        await asyncio.wait_for(t.ingest([dict(with_media), dict(plain)], "bell"), 1)
        await asyncio.wait_for(started.wait(), 1)
        assert s.running == {P} and s.prio == {} and calls == [ORIG]   # downloading, and ingest long returned
        await asyncio.wait_for(t.ingest([dict(with_media), dict(plain)], "list"), 1)   # the same posts from another feed
        assert s.prio == {} and calls == [ORIG]                        # not new: not queued again
        release.set()
        for _ in range(200):
            if (await store.get_post(P))["media"][0].get("local"):
                break
            await asyncio.sleep(0.01)
        assert (await store.get_post(P))["media"][0]["local"] == f"/media/{P}/0.jpg"
        assert calls == [ORIG] and await store.media_rows("2120929211204665718") == {}
    finally:
        await s.stop()


async def test_start_queues_again_what_a_stop_left_half_done(db):
    now = store.now_ms()
    day = 86_400_000
    posts = {"101": post("101", [photo()], created_ms=now - 3600_000 - 2000, seen_ms=now - 3600_000),   # alerted an hour
             #                                                                     ago, never tried: a stop in between
             "102": post("102", [photo()], seen_ms=now - 3 * day),         # older: the backfill's, not the start's
             "103": post("103", seen_ms=now - 60_000),                     # no media
             "104": post("104", [photo()], seen_ms=now - 3 * day),         # failed twice, tries left
             "105": post("105", [photo()], seen_ms=now - 60_000),          # failed four times: given up
             "106": post("106", [photo()], seen_ms=now - 60_000),          # saved
             # stored an hour ago and never alerted: a year-old post the history pull read, and a newly added account's
             # first page (a day old when a live feed saw it). Neither may go out on /stream after a restart
             "107": post("107", [photo()], created_ms=now - 365 * day, seen_ms=now - 3600_000, via="history"),
             "108": post("108", [photo()], created_ms=now - 3600_000 - day, seen_ms=now - 3600_000, via="list")}
    for p in posts.values():
        await store.save_post(p)
    row = lambda pid, status, tries: {"post_id": pid, "name": "0.jpg", "kind": "photo", "src": PHOTO, "bytes": None,  # noqa: E731
                                      "status": status, "tries": tries, "at_ms": now}
    await store.save_media([row("104", "error", 2), row("105", "error", 4), row("106", "saved", 1)])
    s = media.Saver()
    assert await s.requeue() == 4
    assert s.prio == {"101": media.NEW, "104": media.LOW, "107": media.LOW, "108": media.LOW}


async def test_a_restart_announces_no_history_post_on_the_stream(db, monkeypatch):
    """2,400 history posts an hour, and a restart before their media were saved: none of them is a {"type": "media"}."""
    now = store.now_ms()
    monkeypatch.setattr(media, "fetch", fake_fetch(lambda u: b"jpg", []))
    for i in range(30):
        await store.save_post(post(str(5000 + i), [photo()], created_ms=now - 30 * 86_400_000 - i, seen_ms=now - 600_000,
                                   via="history"))
    live = post("6000", [photo()], created_ms=now - 600_000 - 1500, seen_ms=now - 600_000, via="bell")
    await store.save_post(live)
    s = media.Saver()
    assert await s.requeue() == 31 and s.prio["6000"] == media.NEW
    q = poller.hub.subscribe()
    try:
        while s.prio:
            prio, _, pid = s.q.get_nowait()
            del s.prio[pid]
            await s.save(pid, prio)
        got = [q.get_nowait() for _ in range(q.qsize())]
        assert [(m["type"], m["post"]["id"]) for m in got] == [("media", "6000")]
        assert (await store.get_post("5000"))["media"][0]["local"] == "/media/5000/0.jpg"     # saved all the same
    finally:
        poller.hub.unsubscribe(q)


async def test_backfill_takes_posts_with_media_never_tried_oldest_first_behind_new_posts(db):
    for pid, ms, kw in (("201", 1000, {"media_": [photo()]}), ("202", 2000, {}), ("203", 3000, {"media_": [photo()]}),
                        ("204", 4000, {"quoted": {"id": "1", "media": [photo()]}}), ("205", 5000, {"media_": [photo()]})):
        await store.save_post(post(pid, created_ms=ms, **kw))
    await store.save_media([{"post_id": "203", "name": "0.jpg", "kind": "photo", "src": PHOTO, "bytes": 3, "status": "saved",
                             "tries": 1, "at_ms": 1}])
    drain = lambda s: [s.q.get_nowait() for _ in range(s.q.qsize())]  # noqa: E731
    s = media.Saver()
    assert await s.backfill(2) == {"on": True, "queued": 2, "already_queued": 0, "remaining": 1}
    assert [(prio, pid) for prio, _, pid in drain(s)] == [(media.LOW, "201"), (media.LOW, "204")]
    s = media.Saver()
    assert s.enqueue(await store.get_post("205"))                      # a new post, queued as it was stored
    assert await s.backfill(10) == {"on": True, "queued": 2, "already_queued": 1, "remaining": 0}
    assert [(prio, pid) for prio, _, pid in drain(s)] == [(media.NEW, "205"), (media.LOW, "201"), (media.LOW, "204")]
    st = await s.stats()
    assert st["posts_with_media"] == 4 and st["posts_all_saved"] == 1 and st["posts_untried"] == 3
    assert st["files"] == {"photo": {"saved": {"n": 1, "bytes": 3}}} and st["backfill"] == {"queued": 2, "left": 3}


def link_dir(target, link):
    """A directory symlink, or on Windows without the symlink privilege a junction (realpath resolves both); else skip."""
    try:
        os.symlink(target, link, target_is_directory=True)
    except (OSError, NotImplementedError):
        if os.name != "nt":
            pytest.skip("cannot make a directory symlink here")
        import _winapi
        try:
            _winapi.CreateJunction(str(target), str(link))
        except OSError:
            pytest.skip("cannot make a directory symlink or junction here")


async def test_a_media_dir_that_is_a_link_to_another_disk_takes_and_serves_files_and_nothing_outside_it(db, tmp_path, monkeypatch):
    """A deployment may symlink the media folder to another disk. Both sides of the inside-the-folder check are resolved."""
    real = tmp_path / "data-disk" / "xcrawl-media"
    real.mkdir(parents=True)
    (tmp_path / "opt").mkdir()
    link = tmp_path / "opt" / "media"
    link_dir(real, link)
    monkeypatch.setattr(config, "MEDIA_DIR", str(link))
    monkeypatch.setattr(config, "TOKEN", "owner-token")
    root = os.path.realpath(str(real))
    assert media.file_path(P, "0.jpg") == os.path.join(root, "17", P, "0.jpg")
    av = media.avatar(by(P))
    assert media.avatar_path(UID, av["name"]) == os.path.join(root, "avatars", "71", UID, av["name"])
    monkeypatch.setattr(media, "fetch", fake_fetch(lambda u: b"\xff\xd8jpg", []))
    await store.save_post(post(P, [photo()]))
    assert (await media.Saver().save(P))["media"][0]["local"] == f"/media/{P}/0.jpg"
    assert (real / "17" / P / "0.jpg").read_bytes() == b"\xff\xd8jpg"                  # on the disk the link points to
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=server.app), base_url="http://xcrawl") as c:
        r = await c.get(f"/media/{P}/0.jpg", headers={"X-API-Key": "owner-token"})
        assert r.status_code == 200 and r.content == b"\xff\xd8jpg"
    # a link inside the folder that leads out of it is no file of ours
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "0.jpg").write_bytes(b"secret")
    (real / "18").mkdir()
    link_dir(outside, real / "18" / "2120929211204665718")
    assert media.file_path("2120929211204665718", "0.jpg") is None
    # the disk guard measures the link's target
    monkeypatch.setattr(config, "MEDIA_MIN_FREE_GB", 0)
    assert media.Saver().low_disk() is None


def test_downloads_wait_while_the_media_folder_cannot_be_read(tmp_path, monkeypatch):
    """A MEDIA_DIR on a disk not mounted: waiting, not making the folders again on whatever disk is under it."""
    monkeypatch.setattr(config, "MEDIA_MIN_FREE_GB", 0)
    monkeypatch.setattr(config, "MEDIA_DIR", str(tmp_path / "not-mounted" / "xcrawl-media"))
    assert "XCRAWL_MEDIA cannot be read" in media.Saver().low_disk()
    monkeypatch.setattr(config, "MEDIA_DIR", str(tmp_path))
    assert media.Saver().low_disk() is None


def test_the_public_port_does_not_forward_the_box_only_routes():
    """deploy/nginx-xcrawl-api.conf: the routes that say who is and was tracked answer only locally (or through an SSH tunnel)."""
    import re
    conf = open(os.path.join(os.path.dirname(__file__), "..", "deploy", "nginx-xcrawl-api.conf"), encoding="utf-8").read()
    (pattern,) = re.findall(r"location ~ (\S+) \{ return 404; \}", conf)
    blocked = re.compile(pattern)
    for path in ("/stream", "/tracked", "/tracked/abc", "/accounts", "/history", "/history/abc", "/authors", f"/media/{P}/0.jpg",
                 f"/media/avatar/{UID}/0123456789abcdef.jpg", "/media/backfill", "/media-stats"):
        assert blocked.search(path), path
    for path in ("/feed", "/health", "/me", "/docs/api.md", "/twitter/user/media", "/user/abc/tweets", "/mediax", "/follows"):
        assert not blocked.search(path), path


async def test_a_saved_avatar_is_written_into_an_accounts_posts_a_batch_at_a_time(db, monkeypatch):
    """An account with the history pull's hundreds of posts: never one transaction holding the tracker's save_post."""
    monkeypatch.setattr(store, "AVATAR_PATCH_ROWS", 2)
    for i in range(7):
        await store.save_post(by(str(3000 + i), created_ms=1000 + i))
    await store.save_post(by("3100", uid="99"))
    batches, orig = [], store.db.executemany

    def counting(sql, rows):
        rows = list(rows)
        batches.append(len(rows))
        return orig(sql, rows)
    monkeypatch.setattr(store.db, "executemany", counting)
    local = media.avatar(by("3000"))["local"]
    assert await store.set_avatar_local(UID, AV, local, skip={"3003"}) == 6
    assert batches == [2, 2, 2] and not store.body_lock.locked()
    got = {pid: (await store.get_post(pid))["author"].get("avatar_local") for pid in [str(3000 + i) for i in range(7)] + ["3100"]}
    assert got == {**{str(3000 + i): local for i in range(7)}, "3003": None, "3100": None}
    assert await store.set_avatar_local(UID, AV, local) == 1 and batches[-1] == 1         # only the one skipped before


async def test_the_reads_that_scan_every_post_never_run_on_the_trackers_connection(db, monkeypatch):
    """authors, media_stats and media_missing read every post's body: on `db` they would hold the next save_post (and
    its alert) for as long (1 to 3.5 s at 100,000 posts). They run on a connection of their own."""
    for i in range(3):
        await store.save_post(by(str(4000 + i), media_=[photo()], created_ms=1000 + i))
    await store.track("caller", UID, "Caller", None)
    seen, orig = [], store.db.execute

    def recording(sql, *a, **kw):
        seen.append(sql)
        return orig(sql, *a, **kw)
    monkeypatch.setattr(store.db, "execute", recording)
    assert [r["id"] for r in await store.authors()] == [UID]
    assert (await store.media_stats())["posts_with_media"] == 3
    assert await store.media_missing() == ["4000", "4001", "4002"]
    assert await store.media_missing(since_ms=1, avatars=False) == ["4000", "4001", "4002"]
    assert await media.Saver().backfill(10) == {"on": True, "queued": 3, "already_queued": 0, "remaining": 0}
    assert seen == []
    assert [x["id"] for x in await store.posts(author_id=UID)] == ["4002", "4001", "4000"]   # the short reads stay on db
    assert seen


async def test_the_media_routes(db, media_dir, monkeypatch):
    monkeypatch.setattr(config, "TOKEN", "owner-token")
    monkeypatch.setattr(media, "saver", media.Saver())
    await store.save_post(post(P, [photo()]))
    os.makedirs(media_dir / "17" / P)
    (media_dir / "17" / P / "0.jpg").write_bytes(b"\xff\xd8jpeg")
    h = {"X-API-Key": "owner-token"}
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=server.app), base_url="http://xcrawl") as c:
        r = await c.get(f"/media/{P}/0.jpg", headers=h)
        assert r.status_code == 200 and r.content == b"\xff\xd8jpeg" and r.headers["content-type"] == "image/jpeg"
        assert r.headers["cache-control"] == "private, max-age=31536000, immutable"
        for path in (f"/media/{P}/1.jpg", f"/media/{P}/0.exe", "/media/12a/0.jpg", f"/media/{P}/..%5C0.jpg"):
            assert (await c.get(path, headers=h)).status_code == 404, path
        assert (await c.get(f"/media/{P}/0.jpg")).status_code == 401
        assert (await c.get("/media-stats", headers=h)).json()["posts_untried"] == 1
        assert (await c.post("/media/backfill", params={"limit": 0}, headers=h)).status_code == 422
        assert (await c.post("/media/backfill", params={"limit": 5}, headers=h)).json()["queued"] == 1
        assert (await c.post("/media/backfill")).status_code == 401


# ---------------------------------------------------------------- the author's avatar
UID = "1717171717171717171"
AV = "https://pbs.twimg.com/profile_images/1866000000000000000/Ab-Cd_normal.jpg"
AV_BIG = "https://pbs.twimg.com/profile_images/1866000000000000000/Ab-Cd_400x400.jpg"
DEFAULT_AV = "https://abs.twimg.com/sticky/default_profile_images/default_profile_normal.png"


def by(pid, av=AV, uid=UID, media_=(), **kw):
    """A post whose author has the avatar link `av`."""
    p = post(pid, media_, **kw)
    p["author"] = {**p["author"], "id": uid, "avatar": av}
    return p


def strip_avatar(p):
    p = json.loads(json.dumps(p))
    p["author"].pop("avatar_local", None)
    return p


def test_an_avatar_is_named_by_its_link_and_has_its_own_folder(media_dir):
    name = hashlib.sha256(AV.encode()).hexdigest()[:16] + ".jpg"
    assert media.avatar(by(P)) == {"author_id": UID, "src": AV, "name": name, "local": f"/media/avatar/{UID}/{name}"}
    assert media.avatar_big(AV) == AV_BIG
    assert media.avatar_big("https://pbs.twimg.com/profile_images/1/x_normal") == "https://pbs.twimg.com/profile_images/1/x_400x400"
    assert media.avatar_big("https://pbs.twimg.com/profile_images/1/x.png") is None      # no `_normal`: fetched as it is
    assert media.avatar(by(P, av="https://pbs.twimg.com/profile_images/1/x.png"))["name"].endswith(".png")
    assert media.avatar(by(P, av=AV.replace("Ab-Cd", "Other")))["name"] != name          # a changed avatar: another file
    for none in (by(P, av=None), by(P, av=DEFAULT_AV), by(P, av="https://video.twimg.com/x.jpg"), by(P, uid=None),
                 by(P, uid=""), {"id": P}, {"id": P, "author": None}, None):
        assert media.avatar(none) is None, none
    root = os.path.realpath(str(media_dir))
    assert media.avatar_path(UID, name) == os.path.join(root, "avatars", "71", UID, name)
    assert media.avatar_path(UID, "0123456789abcdef.webp") and media.avatar_path("7", "0123456789abcdef.gif")
    for uid in ("12a", "../12", "", "1" * 21, "١٢", "12/34", "-1", "12\n", "avatars", None):
        assert media.avatar_path(uid, name) is None, uid
    for bad in ("..", ".", "../" + name, name.upper(), name[:-4] + ".mp4", name[1:], name + ".part", "0.jpg", "a" * 16 + ".exe",
                "g" * 16 + ".jpg", "a" * 16 + "\n.jpg", "a" * 15 + "٣.jpg", "", None):
        assert media.avatar_path(UID, bad) is None, bad
    assert media.file_path(UID, name) is None                    # the post files' route never serves an avatar


async def test_an_avatar_is_fetched_from_pbs_twimg_com_only(tmp_path, monkeypatch):
    calls = answering(monkeypatch, FakeResp(200, {"content-type": "image/jpeg"}, [b"av"]))
    dest = str(tmp_path / "a" / "x.jpg")
    for u in (VIDEO, DEFAULT_AV, *BAD):
        with pytest.raises(media.Refused):
            await media.fetch(u, dest, 1000, media.AVATAR_HOSTS)
    assert calls == []
    assert await media.fetch(AV_BIG, dest, 1000, media.AVATAR_HOSTS) == 2
    assert calls == [("GET", AV_BIG, {"allow_redirects": False})]


async def test_an_avatar_only_post_is_saved_once_and_the_next_post_reuses_it_with_no_request(db, monkeypatch):
    calls = []
    monkeypatch.setattr(media, "fetch", fake_fetch(lambda u: b"avatar", calls))
    s = media.Saver()
    p1 = by("301")
    await store.save_post(p1)
    assert s.enqueue(p1) and s.prio == {"301": media.NEW}           # no media, an avatar: queued
    assert not s.enqueue(by("399", av=DEFAULT_AV))                  # X's default avatar: nothing to save
    av = media.avatar(p1)
    q = poller.hub.subscribe()
    try:
        patched = await s.save("301")
        assert calls == [AV_BIG] and patched["author"]["avatar_local"] == av["local"] and patched["author"]["avatar"] == AV
        assert strip_avatar(patched) == p1 and await store.get_post("301") == patched   # only avatar_local is new
        assert open(media.avatar_path(UID, av["name"]), "rb").read() == b"avatar"
        assert q.get_nowait() == {"type": "media", "post": patched} and q.empty()
        row = await store.avatar_row(UID, AV)
        assert (row["name"], row["status"], row["tries"], row["bytes"]) == (av["name"], "saved", 1, 6)
        await store.save_post(by("302", created_ms=2000))           # the same account, the same link
        patched = await s.save("302")
        assert calls == [AV_BIG] and patched["author"]["avatar_local"] == av["local"]
        assert q.get_nowait() == {"type": "media", "post": patched} and q.empty()
        assert await s.save("302") is None and q.empty() and calls == [AV_BIG]   # nothing left, nothing new to say
        assert s.status()["avatars"] == {"saved": 1, "gone": 0, "errors": 0} and s.status()["saved"] == 0
    finally:
        poller.hub.unsubscribe(q)


async def test_a_post_with_media_and_an_avatar_is_patched_and_announced_once(db, monkeypatch):
    monkeypatch.setattr(config, "MEDIA_TRIES", 3)
    monkeypatch.setattr(media, "RETRY_S", (0.02, 0.02, 0.02))
    calls, fail = [], {"avatar": True}
    monkeypatch.setattr(media, "fetch", fake_fetch(lambda u: media.Failed("http 503") if "profile_images" in u and fail["avatar"] else b"x", calls))
    await store.save_post(by(P, media_=[photo()]))
    s = media.Saver()
    q = poller.hub.subscribe()
    try:
        assert await s.save(P) is None and len(s.later) == 1         # the photo is saved, the avatar waits: no patch yet
        assert calls == [ORIG, AV_BIG] and "local" not in (await store.get_post(P))["media"][0] and q.empty()
        fail["avatar"] = False
        await asyncio.sleep(0.1)
        patched = await s.save(P)
        assert calls == [ORIG, AV_BIG, AV_BIG]                       # the photo is not asked again
        assert patched["media"][0]["local"] == f"/media/{P}/0.jpg" and patched["author"]["avatar_local"].startswith(f"/media/avatar/{UID}/")
        assert q.get_nowait() == {"type": "media", "post": patched} and q.empty()
    finally:
        poller.hub.unsubscribe(q)
        await s.stop()


async def test_a_changed_avatar_is_a_new_file_beside_the_old_one(db, monkeypatch):
    new = "https://pbs.twimg.com/profile_images/1867000000000000000/Ef_normal.png"
    calls = []
    monkeypatch.setattr(media, "fetch", fake_fetch(lambda u: media.Gone(404) if "Ef_400x400" in u else u.encode(), calls))
    await store.save_post(by("401", created_ms=1000))
    await store.save_post(by("402", av=new, created_ms=2000))
    s = media.Saver()
    old_local = (await s.save("401"))["author"]["avatar_local"]
    new_local = (await s.save("402"))["author"]["avatar_local"]
    assert calls == [AV_BIG, new.replace("_normal", "_400x400"), new]   # no 400x400 of the new one: the link as stored
    o, n = media.avatar(by("401")), media.avatar(by("402", av=new))
    assert old_local == o["local"] != new_local == n["local"] and n["name"].endswith(".png")
    assert open(media.avatar_path(UID, o["name"]), "rb").read() == AV_BIG.encode()   # the old file stays
    assert open(media.avatar_path(UID, n["name"]), "rb").read() == new.encode()
    assert (await store.get_post("401"))["author"]["avatar_local"] == old_local      # and older posts keep pointing at it


async def test_an_avatar_gone_is_final_an_error_waits_out_its_retry_whichever_post_asks(db, monkeypatch):
    monkeypatch.setattr(config, "MEDIA_TRIES", 3)
    monkeypatch.setattr(media, "RETRY_S", (0.2, 0.2, 0.2))
    calls, fail = [], {"on": True}
    monkeypatch.setattr(media, "fetch", fake_fetch(lambda u: media.Failed("http 503") if fail["on"] else b"av", calls))
    await store.save_post(by("501", created_ms=1000))
    await store.save_post(by("502", created_ms=2000))
    s = media.Saver()
    try:
        assert await s.save("501") is None and len(s.later) == 1     # tries left: a retry, no patch
        assert calls == [AV_BIG] and (await store.avatar_row(UID, AV))["tries"] == 1
        assert await s.save("502") is None and len(s.later) == 2     # another post of the account: not before that retry
        assert calls == [AV_BIG] and s.status()["avatars"]["errors"] == 1
        fail["on"] = False
        await asyncio.sleep(0.35)
        assert s.prio == {"501": media.NEW, "502": media.NEW} and not s.later
        p1 = await s.save("501")
        assert calls == [AV_BIG, AV_BIG] and p1["author"]["avatar_local"]
        assert "avatar_local" not in (await store.get_post("502"))["author"]   # queued: its own pass writes it
        p2 = await s.save("502")
        assert p2["author"]["avatar_local"] == p1["author"]["avatar_local"] and len(calls) == 2
    finally:
        await s.stop()

    # 403: final for every post showing that link; the post's media are patched all the same
    calls = []
    monkeypatch.setattr(media, "fetch", fake_fetch(lambda u: media.Gone(403) if "profile_images" in u else b"x", calls))
    await store.save_post(by("601", uid="77", media_=[photo()]))
    patched = await media.Saver().save("601")
    assert "avatar_local" not in patched["author"] and patched["media"][0]["local"]
    assert calls == [ORIG, AV_BIG] and (await store.avatar_row("77", AV))["status"] == "gone"
    await store.save_post(by("602", uid="77"))
    s = media.Saver()
    assert await s.save("602") is None and len(calls) == 2 and not s.later
    # an account id that is no number: refused at once, given up, no request
    await store.save_post(by("603", uid="12a"))
    assert await s.save("603") is None and not s.later and len(calls) == 2
    assert (await store.avatar_row("12a", AV))["tries"] == config.MEDIA_TRIES


async def test_posts_asking_for_the_same_avatar_at_once_take_turns_and_it_is_downloaded_once(db, monkeypatch):
    calls, release = [], asyncio.Event()

    async def slow(url, dest, max_bytes, hosts=media.HOSTS):
        calls.append(url)
        await release.wait()
        return await fake_fetch(lambda u: b"av", [])(url, dest, max_bytes, hosts)
    monkeypatch.setattr(media, "fetch", slow)
    ids = ["700", "701", "702"]
    for i, pid in enumerate(ids):
        await store.save_post(by(pid, created_ms=1000 + i))
    s = media.Saver()
    s.running |= set(ids)                                           # as three workers would hold them
    q = poller.hub.subscribe()
    try:
        ts = [asyncio.create_task(s.save(pid)) for pid in ids]
        await asyncio.sleep(0.05)
        assert calls == [AV_BIG] and len(s.av_busy) == 1
        release.set()
        got = await asyncio.wait_for(asyncio.gather(*ts), 2)
        assert calls == [AV_BIG] and not s.av_busy and s.status()["avatars"]["saved"] == 1
        assert len({p["author"]["avatar_local"] for p in got}) == 1
        assert sorted(q.get_nowait()["post"]["id"] for _ in ids) == ids and q.empty()   # one message per post
    finally:
        poller.hub.unsubscribe(q)


async def test_a_saved_avatar_is_written_into_every_stored_post_showing_it_but_those_in_hand(db, monkeypatch):
    calls = []
    monkeypatch.setattr(media, "fetch", fake_fetch(lambda u: b"av", calls))
    for pid in ("801", "802", "803"):
        await store.save_post(by(pid))
    await store.save_post(by("804", av=AV.replace("Ab-Cd", "Other")))     # the account's other avatar
    await store.save_post(by("805", uid="99"))                           # another account
    s = media.Saver()
    s.prio["803"] = media.LOW                                           # queued: its own pass writes it
    q = poller.hub.subscribe()
    try:
        local = (await s.save("801"))["author"]["avatar_local"]
        assert calls == [AV_BIG]
        got = {pid: (await store.get_post(pid))["author"].get("avatar_local") for pid in ("801", "802", "803", "804", "805")}
        assert got == {"801": local, "802": local, "803": None, "804": None, "805": None}
        assert strip_avatar(await store.get_post("802")) == by("802")    # only avatar_local is new
        assert q.get_nowait()["post"]["id"] == "801" and q.empty()       # a post patched on the way is not announced
    finally:
        poller.hub.unsubscribe(q)


async def test_avatar_local_survives_a_later_text_completion(db, monkeypatch):
    monkeypatch.setattr(media, "fetch", fake_fetch(lambda u: b"av", []))
    p = by(P, text="the CA is at the end, cut…", cut=True)
    await store.save_post(p)
    held = json.loads(json.dumps(p))
    patched = await media.Saver().save(P)
    full = {**held, "text": "the full text", "links": [], "detect": {"cas": [], "tickers": ["X"], "has_ca": False, "has_ticker": True}}
    await poller.Tracker().complete(held, full)
    after = await store.get_post(P)
    assert after["text"] == "the full text" and after["author"] == patched["author"] and after["author"]["avatar_local"]
    # kept only while the link is the same one
    other = store.keep_local(after, {**held, "author": {**held["author"], "avatar": AV.replace("Ab-Cd", "New")}})
    assert "avatar_local" not in other["author"]


async def test_backfill_and_stats_cover_avatar_only_posts(db):
    other, now = AV.replace("Ab-Cd", "Gone"), store.now_ms()
    for pid, kw in (("901", {"av": None}),                           # nothing to save
                    ("902", {"created_ms": 2000}),                    # never tried
                    ("903", {"created_ms": 3000}),                    # the same account and link: its own patch, no request
                    ("904", {"created_ms": 4000, "av": other}),       # that link is gone
                    ("905", {"created_ms": 5000, "uid": "55"}),       # saved, and written in
                    ("906", {"created_ms": 6000, "uid": "55"}),       # saved, not yet written in
                    ("907", {"created_ms": 7000, "uid": "66", "av": DEFAULT_AV}),
                    ("908", {"created_ms": 8000, "uid": "88"}),       # failed, tries left: the retry's, not the backfill's
                    ("909", {"created_ms": 9000, "uid": "89"})):      # given up
        p = by(pid, **kw)
        if pid == "905":
            p["author"]["avatar_local"] = "/media/avatar/55/0123456789abcdef.jpg"
        await store.save_post(p)
    row = lambda uid, src, status, tries, size=None: {"author_id": uid, "src": src, "name": "0123456789abcdef.jpg",  # noqa: E731
                                                       "bytes": size, "status": status, "tries": tries, "at_ms": now}
    for r in (row(UID, other, "gone", 1), row("55", AV, "saved", 1, 40), row("88", AV, "error", 1), row("89", AV, "error", 4)):
        await store.save_avatar(r)
    s = media.Saver()
    assert await s.backfill(10) == {"on": True, "queued": 3, "already_queued": 0, "remaining": 0}
    assert [(prio, pid) for prio, _, pid in [s.q.get_nowait() for _ in range(s.q.qsize())]] == [
        (media.LOW, "902"), (media.LOW, "903"), (media.LOW, "906")]
    assert await store.media_retry(4) == ["908"]
    st = await s.stats()
    assert st["avatars"] == {"saved": 1, "gone": 1, "error": 2, "untried": 1, "bytes": 40}
    assert st["backfill"] == {"queued": 3, "left": 3} and st["posts_untried"] == 0 and st["posts_with_media"] == 0


async def test_start_queues_avatar_work_behind_new_posts_and_unannounced(db):
    now, day = store.now_ms(), 86_400_000
    await store.save_post(by("951", media_=[photo()], created_ms=now - 3600_000 - 2000, seen_ms=now - 3600_000))  # alerted,
    #                                                                              media never tried: NEW, as before
    await store.save_post(by("952", uid="52", seen_ms=now - 3600_000))           # avatar never tried: LOW
    await store.save_post(by("953", uid="53", seen_ms=now - 3 * day))            # older: the backfill's
    await store.save_post(by("954", uid="54", seen_ms=now - 3 * day))            # its avatar failed, tries left
    await store.save_avatar({"author_id": "54", "src": AV, "name": "0123456789abcdef.jpg", "bytes": None, "status": "error",
                             "tries": 1, "at_ms": now})
    s = media.Saver()
    assert await s.requeue() == 3
    assert s.prio == {"951": media.NEW, "952": media.LOW, "954": media.LOW}


async def test_ingest_queues_a_post_not_alerted_behind_new_ones(db, monkeypatch):
    s = media.Saver()
    monkeypatch.setattr(media, "saver", s)
    t = poller.Tracker()
    t.tracked_ids, t.added_at = {UID: "caller"}, {UID: 0}
    now = store.now_ms()
    await t.ingest([by("1001", created_ms=now), by("1002", created_ms=now - 3600_000)], "list")   # an hour old: not alerted
    assert s.prio == {"1001": media.NEW, "1002": media.LOW}


async def test_the_avatar_route_and_the_post_files_route_never_take_each_others_paths(db, media_dir, monkeypatch):
    monkeypatch.setattr(config, "TOKEN", "owner-token")
    name = media.avatar(by(P))["name"]
    os.makedirs(media_dir / "avatars" / "71" / UID)
    (media_dir / "avatars" / "71" / UID / name).write_bytes(b"\xff\xd8avatar")
    os.makedirs(media_dir / "17" / P)
    (media_dir / "17" / P / "0.jpg").write_bytes(b"\xff\xd8post")
    h = {"X-API-Key": "owner-token"}
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=server.app), base_url="http://xcrawl") as c:
        r = await c.get(f"/media/avatar/{UID}/{name}", headers=h)
        assert r.status_code == 200 and r.content == b"\xff\xd8avatar" and r.headers["content-type"] == "image/jpeg"
        assert r.headers["cache-control"] == "private, max-age=31536000, immutable" and r.headers["x-content-type-options"] == "nosniff"
        assert (await c.get(f"/media/{P}/0.jpg", headers=h)).content == b"\xff\xd8post"
        for path in (f"/media/avatar/{name}", f"/media/avatar/{UID}", f"/media/avatar/12a/{name}", f"/media/avatar/{UID}/0.jpg",
                     f"/media/avatar/{UID}/{name[:-4]}.mp4", f"/media/avatar/{UID}/..%2F{name}", f"/media/avatar/{P}/{name}",
                     f"/media/avatar/..%2Favatars%2F71%2F{UID}/{name}", f"/media/{UID}/{name}", f"/media/avatars/{name}",
                     f"/media/avatar/{UID}/{name}/x", f"/media/avatar/{P}/0.jpg"):
            assert (await c.get(path, headers=h)).status_code == 404, path
        assert (await c.get(f"/media/avatar/{UID}/{name}")).status_code == 401
    paths = [getattr(r, "path", "") for r in server.app.routes]
    assert paths.index("/media/avatar/{author_id}/{name}") < paths.index("/media/{post_id}/{name}")
