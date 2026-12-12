"""ops.refresh across accounts (2026-12-11): X serves most accounts its new web client (x-web, Relay), whose bundles
hold no ids the tracker can use. Synthetic pages and bundles only; twscrape's xclid fetchers are replaced, no network."""
import json
import time
from types import SimpleNamespace

import pytest
import twscrape.xclid as xclid

from xcrawl import config, engine, ops, poller, store

LEGACY_MAIN = "https://abs.twimg.com/responsive-web/client-web/main.0123abcd.js"
LEGACY_CHUNK = "https://abs.twimg.com/responsive-web/client-web/bundle.Ops.89abcdefa.js"
XWEB_ENTRY = "https://abs.twimg.com/x-web/x-web/entry-client-deadbeef.js"
LEGACY_PAGE = f'<html><script src="{LEGACY_MAIN}"></script><script src="{LEGACY_CHUNK}"></script></html>'
# the real x-web page still links an icon under the legacy path (seen live 2026-12-11): that is no legacy page
XWEB_PAGE = (f'<html><link rel="apple-touch-icon" href="https://abs.twimg.com/responsive-web/client-web/icon-ios.77d25eba.png"/>'
             f'<script type="module" src="{XWEB_ENTRY}"></script></html>')
MIXED_PAGE = f'<html><script src="{LEGACY_MAIN}"></script><script type="module" src="{XWEB_ENTRY}"></script></html>'


def legacy_bundle(n, tag="q"):
    return ",".join(f'{{queryId:"{tag}{i}",operationName:"Op{i}",operationType:"query"}}' for i in range(n))


# X's new client: Relay persisted queries, and (as a trap) one that also looks like the legacy format
RELAY = ('params:{id:`relayUT`,metadata:{},name:`UserTweets`,operationKind:`query`,text:null}'
         + "".join(f',params:{{id:`relay{i}`,metadata:{{}},name:`Rel{i}`,operationKind:`query`}}' for i in range(80))
         + "".join(f',{{queryId:"xweb{i}",operationName:"Xw{i}",operationType:"query"}}' for i in range(80)))


class FakeClient:
    def __init__(self, world, name):
        self.world, self.name = world, name

    async def get(self, url):
        self.world.fetched.append((self.name, url))
        return SimpleNamespace(text=self.world.bundles.get(url, ""))

    async def aclose(self):
        self.world.closed += 1


class World:
    """Which page each account is served, and what each bundle holds."""

    def __init__(self, monkeypatch, pages, bundles=None):
        self.pages = pages
        self.bundles = {LEGACY_MAIN: legacy_bundle(70), LEGACY_CHUNK: "", XWEB_ENTRY: RELAY} if bundles is None else bundles
        self.homes, self.fetched, self.closed = [], [], 0
        monkeypatch.setattr(xclid, "_make_client", lambda proxy=None, cookies=None: FakeClient(self, cookies["name"]))

        async def page_text(url, clt):
            self.homes.append(clt.name)
            p = self.pages[clt.name]
            if isinstance(p, Exception):
                raise p
            return p

        monkeypatch.setattr(xclid, "get_tw_page_text", page_text)


def acc(name):
    return SimpleNamespace(username=name, proxy=None, cookies={"name": name}, active=True)


@pytest.fixture(autouse=True)
def fresh(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "DATA", str(tmp_path))
    monkeypatch.setattr(ops, "PATH", str(tmp_path / "ops.json"))
    for k, v in {"_ops": {}, "_loaded_at": 0.0, "_by": None, "_retry_at": 0.0, "_failing_since": None, "_last_try": 0.0,
                 "_last_error": None, "_tried": 0, "_new_client": 0}.items():
        monkeypatch.setattr(ops, k, v)


def written():
    with open(ops.PATH) as f:
        return json.load(f)


async def test_new_client_accounts_are_skipped_after_one_page_fetch_and_a_later_legacy_account_gives_the_ids(monkeypatch):
    w = World(monkeypatch, {"a": XWEB_PAGE, "b": XWEB_PAGE, "c": LEGACY_PAGE, "d": LEGACY_PAGE})
    assert await ops.refresh([acc("a"), acc("b"), acc("c"), acc("d")]) == 70
    assert w.homes == ["a", "b", "c"]                                   # stops at the first legacy page that worked
    assert {n for n, _ in w.fetched} == {"c"}                           # no bundle read as a new-client account
    assert w.closed == 3
    j = written()
    assert j["by"] == "c" and len(j["ops"]) == 70 and j["ops"]["Op5"] == "q5" and j["at"] > 0
    assert ops.op("Op5") == "q5/Op5" and not ops.stale() and not ops.due()
    s = ops.status()
    assert s["tried"] == 3 and s["new_client"] == 2 and s["failing_since_ms"] is None and s["count"] == 70


async def test_a_round_on_the_new_client_only_fails_once_keeps_the_ids_and_waits_an_hour(monkeypatch, caplog):
    clock = [1_800_000_000.0]
    monkeypatch.setattr(time, "time", lambda: clock[0])
    old = {f"Op{i}": f"old{i}" for i in range(60)}
    with open(ops.PATH, "w") as f:
        json.dump({"at": clock[0] - 2 * 86400, "ops": old}, f)
    w = World(monkeypatch, {n: XWEB_PAGE for n in "abc"})
    assert ops.due()                                                    # two days old, loaded from the file
    with caplog.at_level("DEBUG", logger="xcrawl.ops"), pytest.raises(RuntimeError) as e:
        await ops.refresh([acc(n) for n in "abc"])
    assert "3 accounts tried, 3 got X's new web app" in str(e.value) and "keeping the ids from" in str(e.value)
    assert not [r for r in caplog.records if r.levelname == "WARNING"]  # the caller logs the one warning
    assert w.fetched == [] and w.homes == ["a", "b", "c"]
    assert written()["ops"] == old and ops.op("Op3") == "old3/Op3"     # kept, nothing of x-web written
    s = ops.status()
    # failing since the ids went stale (written two days ago, so a day ago), not since this round
    first = clock[0] - 86400
    assert s["failing_since_ms"] == int(first * 1000) and s["tried"] == 3 and s["new_client"] == 3
    assert s["last_error"] == str(e.value) and s["retry_at_ms"] == int((clock[0] + 3600) * 1000)
    monkeypatch.setattr(ops, "_failing_since", None)                    # a restart mid-incident forgets it ...
    monkeypatch.setattr(ops, "_retry_at", 0.0)
    with pytest.raises(RuntimeError):
        await ops.refresh([acc(n) for n in "abc"])
    assert ops.status()["failing_since_ms"] == int(first * 1000)        # ... and the next failed round gives it back
    clock[0] += 3599
    assert ops.stale() and not ops.due()
    clock[0] += 2
    assert ops.due()
    with pytest.raises(RuntimeError):                                   # a second failed round: the incident goes on
        await ops.refresh([acc(n) for n in "abc"])
    assert ops.status()["failing_since_ms"] == int(first * 1000)
    clock[0] += 3601
    w.pages["b"] = LEGACY_PAGE                                          # b is served the legacy page again
    assert await ops.refresh([acc(n) for n in "abc"]) == 70
    s = ops.status()
    assert s["failing_since_ms"] is None and s["last_error"] is None and s["retry_at_ms"] is None and s["by"] == "b"
    assert s["at_ms"] == int(clock[0] * 1000) and s["age_s"] == 0


async def test_relay_ids_from_the_new_client_are_never_written(monkeypatch):
    # a legacy page that also links an x-web script: the x-web script is not read, so its ids (even ones in the old
    # format) never reach ops.json
    w = World(monkeypatch, {"a": MIXED_PAGE})
    assert await ops.refresh([acc("a")]) == 70
    assert XWEB_ENTRY not in [u for _, u in w.fetched]
    j = written()
    assert not [v for v in j["ops"].values() if v.startswith(("relay", "xweb"))] and "UserTweets" not in j["ops"]
    # and a legacy page whose bundles hold only Relay queries gives too few ids: the round fails, nothing is written
    ops._ops, ops._loaded_at = {}, 0.0
    import os
    os.remove(ops.PATH)
    World(monkeypatch, {"a": LEGACY_PAGE}, bundles={LEGACY_MAIN: RELAY.split(",{queryId")[0], LEGACY_CHUNK: legacy_bundle(10)})
    with pytest.raises(RuntimeError, match="1 account tried, 1 legacy pages gave too few ids \\(at most 10\\)"):
        await ops.refresh([acc("a")])
    assert not os.path.exists(ops.PATH)


async def test_the_account_that_worked_last_time_is_asked_first_also_after_a_restart(monkeypatch):
    w = World(monkeypatch, {"a": XWEB_PAGE, "b": XWEB_PAGE, "c": LEGACY_PAGE})
    await ops.refresh([acc("a"), acc("b"), acc("c")])
    assert w.homes == ["a", "b", "c"]
    w.homes.clear()
    await ops.refresh([acc("a"), acc("b"), acc("c")])
    assert w.homes == ["c"]
    ops._ops, ops._by = {}, None                                        # a restart: read back from ops.json
    w.homes.clear()
    await ops.refresh([acc("a"), acc("b"), acc("c")])
    assert w.homes == ["c"]


async def test_a_page_that_fails_is_counted_and_the_next_account_tried(monkeypatch):
    w = World(monkeypatch, {"a": RuntimeError("http 401"), "b": XWEB_PAGE})
    with pytest.raises(RuntimeError, match="2 accounts tried, 1 got X's new web app .*1 home pages failed .*http 401"):
        await ops.refresh([acc("a"), acc("b")])
    assert w.homes == ["a", "b"] and w.closed == 2


def test_status_keys_before_any_refresh():
    s = ops.status()
    for k in ("at_ms", "age_s", "count", "failing_since_ms", "last_try_ms", "last_error", "tried", "new_client"):
        assert k in s
    assert s["at_ms"] is None and s["failing_since_ms"] is None and s["count"] == 0


async def test_refresh_burners_gives_every_active_account_tracker_first_and_backs_off_after_a_failed_round(monkeypatch, caplog):
    clock = [1_800_000_000.0]
    monkeypatch.setattr(time, "time", lambda: clock[0])
    accounts = [acc("look1"), acc("trk1"), acc("fol1"), acc("trk2"), SimpleNamespace(**{**vars(acc("off")), "active": False})]
    w = World(monkeypatch, {a.username: XWEB_PAGE for a in accounts})

    async def roles():
        return {"look1": "lookup", "fol1": "follows", "trk2": "tracker"}

    async def lists():
        return []

    async def get_all():
        return accounts

    monkeypatch.setattr(store, "roles", roles)
    monkeypatch.setattr(store, "lists", lists)
    monkeypatch.setattr(engine.api, "pool", SimpleNamespace(get_all=get_all))
    t = poller.Tracker()
    t.burners = {"trk1": object(), "trk2": object()}                    # already burners: no list is made here
    with caplog.at_level("WARNING", logger="xcrawl.poller"):
        await t.refresh_burners()
        assert w.homes == ["trk1", "trk2", "look1", "fol1"]             # tracker accounts first, the inactive one never
        for _ in range(5):                                              # the poller's next rounds, ~15 s apart
            clock[0] += 15
            await t.refresh_burners()
    assert len(w.homes) == 4
    warned = [r.getMessage() for r in caplog.records if r.levelname == "WARNING"]
    assert warned == ["ops refresh failed: 4 accounts tried, 4 got X's new web app (no request ids in it); keeping the ids "
                      "from never (twscrape's built-in ids are used); next try in 60 min"]
    clock[0] += 3600
    w.pages["fol1"] = LEGACY_PAGE
    await t.refresh_burners()
    assert written()["by"] == "fol1" and ops.status()["failing_since_ms"] is None
