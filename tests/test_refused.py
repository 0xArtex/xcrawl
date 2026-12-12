"""2026-12-10: 10 of 13 lookup accounts were suspended by X and answered every read with 403 code 64 and no data;
twscrape passed that to the parser and a caller of the API stored live accounts as not_found for a day."""
import json
from collections import Counter

import pytest
from twscrape import queue_client
from twscrape.queue_client import QueueClient

from xcrawl import engine, twpatch

URL = "https://x.com/i/api/graphql/Gb-d6r0vxPOADdG62OEBpQ/UserByScreenName"
SUSPENDED = {"errors": [{"code": 64, "message": "Your account is suspended and is not permitted to access this feature."}]}
SPACEX = {"data": {"user": {"result": {"__typename": "User", "rest_id": "34743251", "legacy": {"screen_name": "SpaceX"}}}}}


class Rep:
    def __init__(self, status, body):
        self.status_code, self._body, self.headers = status, body, {"content-type": "application/json"}
        self.text = json.dumps(body)

    def json(self):
        return self._body

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(self.status_code)


class Acc:
    def __init__(self, name):
        self.username, self.cookies = name, {"auth_token": "a", "ct0": "c"}

    def make_client(self, proxy=None):
        return Clt()

    def resolve_proxy(self, proxy):
        return None


class Clt:
    backend = "fake"

    async def aclose(self):
        pass


class Pool:
    """Hands out the accounts in order; records what twscrape does to each."""
    def __init__(self, *names):
        self.queue, self.inactive, self.locked, self.unlocked = [Acc(n) for n in names], {}, [], []

    async def get_for_queue_or_wait(self, queue):
        return self.queue.pop(0) if self.queue else None

    async def mark_inactive(self, username, msg):
        self.inactive[username] = msg

    async def lock_until(self, username, queue, unlock_at, req_count=0):
        self.locked.append(username)

    async def unlock(self, username, queue, req_count=0):
        self.unlocked.append(username)


@pytest.fixture
def x(monkeypatch):
    """X's answer per account: {username: Rep}."""
    answers = {}

    async def req(self, method, url, params=None):
        return answers[self.acc.username]

    monkeypatch.setattr(queue_client.Ctx, "req", req)
    monkeypatch.setattr(twpatch, "suspended", Counter())
    monkeypatch.setattr(twpatch, "refused", Counter())
    return answers


async def read(pool):
    async with QueueClient(pool, "UserByScreenName") as c:
        return await c.get(URL)


async def test_a_suspended_account_is_retired_and_the_read_goes_to_the_next(x):
    pool = Pool("reader_one", "reader_two")
    x["reader_one"], x["reader_two"] = Rep(403, SUSPENDED), Rep(200, SPACEX)
    rep = await read(pool)
    assert rep.json() is SPACEX and engine.profile_status(rep.json()) == "live"
    assert list(pool.inactive) == ["reader_one"] and pool.inactive["reader_one"].startswith("(64) Your account is suspended")
    assert twpatch.refusals()["suspended"] == {"reader_one": 1}


async def test_when_every_account_is_suspended_there_is_no_answer_never_not_found(x):
    pool = Pool("a1", "a2")
    x["a1"] = x["a2"] = Rep(403, SUSPENDED)
    assert await read(pool) is None  # engine.profile turns None into Unavailable: a 503, nothing stored
    assert set(pool.inactive) == {"a1", "a2"}


@pytest.mark.parametrize("status,body", [
    (403, {"errors": [{"code": 999, "message": "Something new"}]}),
    (400, {"errors": [{"code": 214, "message": "Bad request"}]}),
    (200, {"errors": [{"code": 0, "message": "Internal"}]}),
])
async def test_any_other_answer_with_errors_and_no_data_fails_the_read(x, status, body):
    pool = Pool("a1")
    x["a1"] = Rep(status, body)
    with pytest.raises(twpatch.XRefused, match=f"UserByScreenName with {status} and no data"):
        await read(pool)
    assert pool.inactive == {}  # not the account's fault as far as we know
    assert list(twpatch.refusals()["refused"]) == [f"UserByScreenName {status} {twpatch._errors(x['a1'])[1][0]}"]


async def test_clean_answers_pass_as_before(x):
    pool = Pool("a1", "a2", "a3")
    x["a1"] = Rep(200, {"data": {}})  # X's answer for a handle nobody has
    assert engine.profile_status((await read(pool)).json()) == "not_found"
    x["a2"] = Rep(200, {"data": {"tweetResult": {}}, "errors": [{"code": 144, "message": "_Missing: No status found with that ID."}]})
    assert (await read(pool)).status_code == 200  # a deleted post: twscrape's own pass, kept
    x["a3"] = Rep(200, {**SPACEX, "errors": [{"code": 37, "message": "partial"}]})  # errors beside data
    assert (await read(pool)).json()["data"] == SPACEX["data"]
    assert pool.inactive == {} and twpatch.refusals() == {"suspended": {}, "refused": {}}


def test_profile_status_never_reads_a_missing_answer_as_not_found():
    assert engine.profile_status({"data": {}}) == "not_found"
    for j in (SUSPENDED, {}, None, {"data": None}):
        with pytest.raises(engine.Unavailable):
            engine.profile_status(j)


def test_the_queue_client_checks_through_the_patch():
    assert QueueClient._check_rep is twpatch.check_rep
