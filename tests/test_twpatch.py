from collections import Counter
from types import SimpleNamespace

import pytest
from twscrape.http import NetworkError
from twscrape.models import parse_tweets, parse_user
from twscrape.queue_client import XClIdGenStore
from twscrape.xclid import XClIdAccountError, XClIdGen, XClIdParseError

from xcrawl import engine, twpatch

OP, BOT, FAN = "1964325334461140993", "2104000000000000001", "2073217814090170368"


@pytest.fixture(autouse=True)
def dumps(monkeypatch):
    """What twscrape would write to /tmp/twscrape, with the counters fresh for each test."""
    written = []
    monkeypatch.setattr(twpatch, "_write_dump", lambda kind, e, x, obj: written.append((kind, repr(e))))
    monkeypatch.setattr(twpatch, "failures", Counter())
    monkeypatch.setattr(twpatch, "_hour", {"h": -1, "dumped": set(), "count": Counter()})
    return written


def user(uid, name, handle, operator=None):
    u = {"__typename": "User", "rest_id": uid, "core": {"name": name, "screen_name": handle,
                                                        "created_at": "Thu Oct 08 08:41:04 +0000 2026"},
         "avatar": {"image_url": f"https://pbs.twimg.com/{handle}.png"}, "relationship_counts": {"followers": 10, "following": 1}}
    if operator:  # X's "Automated by @operator" label: the operator as a partial User, screen_name only
        mention = {"__typename": "User", "rest_id": operator[0], "core": {"screen_name": operator[1]}}
        u["affiliates_highlighted_label"] = {"label": {"userLabelType": "AutomatedLabel", "longDescription": {
            "text": f"Automated by @{operator[1]}", "entities": [{"ref": {"mention_results": {"result": mention}}}]}}}
    return u


def tweet(tid, author, text, **legacy):
    return {"__typename": "Tweet", "rest_id": tid, "core": {"user_results": {"result": author}},
            "legacy": {"id_str": tid, "user_id_str": author["rest_id"], "created_at": "Sat Oct 17 00:20:00 +0000 2026",
                       "full_text": text, "lang": "en", "conversation_id_str": tid, "entities": {}, "reply_count": 0,
                       "retweet_count": 0, "favorite_count": 0, "quote_count": 0, **legacy}}


def timeline(*tweets):
    entries = [{"entryId": f"tweet-{t['rest_id']}", "content": {"itemContent": {"tweet_results": {"result": t}}}} for t in tweets]
    return {"data": {"list": {"tweets_timeline": {"timeline": {"instructions": [{"type": "TimelineAddEntries", "entries": entries}]}}}}}


def test_operator_posts_survive_their_bots_label(dumps):
    # the 2026-10-17 page: a tracked account retweets the operator, then the bot posts
    op, bot, fan = user(OP, "galt", "0xgalt"), user(BOT, "Larpcheck", "Larpcheckbot", (OP, "0xgalt")), user(FAN, "fan", "provecoinlaunch")
    orig = tweet("2111140391059660803", op, "Larpcheck: @fomo users")
    rt = tweet("2111248185574482208", fan, "RT @0xgalt: Larpcheck: @fomo users", retweeted_status_result={"result": orig})
    page = timeline(tweet("2111140391059660800", op, "gm"), rt, tweet("2111221228124229701", bot, "larp check"))

    got = {t.id_str: t for t in parse_tweets(page)}
    assert set(got) == {"2111140391059660800", "2111248185574482208", "2111221228124229701"}  # an RT's original only nested
    assert got["2111140391059660800"].user.displayname == "galt"
    assert got["2111248185574482208"].retweetedTweet.user.username == "0xgalt"
    d = engine.tweet_dict(got["2111248185574482208"])
    assert d["kind"] == "retweet" and d["retweeted"]["author"]["name"] == "galt"
    assert dumps == []


def test_bot_profile_still_parses_to_the_bot_alone(dumps):
    # the operator exists only as the label's partial User: it stays unparseable, parse_user sees one user
    rep = {"data": {"user": {"result": user(BOT, "Larpcheck", "Larpcheckbot", (OP, "0xgalt"))}}}
    u = parse_user(rep)
    assert u is not None and u.username == "Larpcheckbot"
    assert dumps == [("user", "KeyError('name')")]


def test_parse_dumps_are_capped_and_never_fail_the_read(monkeypatch):
    written = []

    def disk_full(kind, e, x, obj):
        written.append(kind)
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(twpatch, "_write_dump", disk_full)
    ok = tweet("2111140391059660801", user(FAN, "fan", "provecoinlaunch"), "still here")
    gone = tweet("2111140391059660802", {"__typename": "UserUnavailable", "rest_id": "5"}, "author suspended")
    gone["legacy"]["user_id_str"] = "5"
    for _ in range(50):  # the tracker re-reads the same page every few seconds
        assert [t.id_str for t in parse_tweets(timeline(gone, ok))] == ["2111140391059660801"]
    assert written == ["tweet"]  # one dump an hour for one kind of failure, and its OSError did not escape
    assert twpatch.failure_counts() == {"tweet KeyError: 'user 5 not found in response payload'": 50}


# the 2026-11-29 failure: the account's page loads, the chunk holding the signing script does not
NO_SCRIPT = "Signing script not found (assets: 1 loaded, 1 failed). Enable TRACE logs for details"


@pytest.fixture
def signers(monkeypatch):
    """XClIdGen.create without x.com: builds lists the accounts it ran for, fails[name] is what it raises for one."""
    monkeypatch.setattr(XClIdGenStore, "items", {})
    monkeypatch.setattr(twpatch, "_newest", {"gen": None, "by": None})
    monkeypatch.setattr(twpatch, "borrowed", {})
    s = SimpleNamespace(builds=[], fails={})

    async def create(proxy=None, cookies=None):
        name = cookies["twid"]
        s.builds.append(name)
        if name in s.fails:
            raise s.fails[name]
        return XClIdGen([len(s.builds)], f"{name}-{len(s.builds)}")

    monkeypatch.setattr(XClIdGen, "create", create)
    return s


def sign(name, fresh=False):
    return XClIdGenStore.get(name, proxy=None, cookies={"twid": name}, fresh=fresh)


def warned(caplog):
    return [r.getMessage() for r in caplog.records if r.name == "xcrawl.twpatch" and r.levelname == "WARNING"]


async def test_an_account_that_builds_its_own_signer_keeps_it(signers, caplog):
    gen = await sign("lookup1")
    assert gen.anim_key == "lookup1-1" and XClIdGenStore.items["lookup1"] is gen
    assert await sign("lookup1") is gen and signers.builds == ["lookup1"]  # cached, x.com loaded once
    assert twpatch.signers_borrowed() == {} and warned(caplog) == []


async def test_an_account_whose_signer_cannot_be_parsed_borrows_the_newest(signers, caplog):
    donor = await sign("lookup1")
    signers.fails["follows1"] = XClIdParseError(NO_SCRIPT)
    assert await sign("follows1") is donor and XClIdGenStore.items["follows1"] is donor
    assert await sign("follows1") is donor and await sign("follows1") is donor
    assert signers.builds == ["lookup1", "follows1"]  # the borrowed one is cached: its page is not loaded again
    assert twpatch.signers_borrowed() == {"follows1": "lookup1"}
    assert warned(caplog) == [f"@follows1 could not build its own request signer ({NO_SCRIPT}); it signs with the one @lookup1 built"]


async def test_with_nothing_to_borrow_the_parse_error_is_raised_as_before(signers):
    e = signers.fails["follows1"] = XClIdParseError(NO_SCRIPT)
    with pytest.raises(XClIdParseError) as got:
        await sign("follows1")
    assert got.value is e and "follows1" not in XClIdGenStore.items
    # its own older signer is not another account's: a fresh build that fails is still twscrape's error
    signers.fails.clear()
    own = await sign("lookup1")
    signers.fails["lookup1"] = e
    with pytest.raises(XClIdParseError):
        await sign("lookup1", fresh=True)
    assert XClIdGenStore.items["lookup1"] is own and twpatch.signers_borrowed() == {}


@pytest.mark.parametrize("err", [XClIdAccountError("Logged-out X web app"), NetworkError("proxy refused"), ValueError("x")])
async def test_any_other_error_passes_through_and_borrows_nothing(signers, caplog, err):
    await sign("lookup1")
    signers.fails["follows1"] = err
    with pytest.raises(type(err)) as got:
        await sign("follows1")
    assert got.value is err and "follows1" not in XClIdGenStore.items
    assert twpatch.signers_borrowed() == {} and warned(caplog) == []


async def test_a_fresh_signer_tries_its_own_first_then_borrows_the_newest(signers, caplog):
    first = await sign("lookup1")
    signers.fails["follows1"] = XClIdParseError(NO_SCRIPT)
    assert await sign("follows1") is first
    newer = await sign("lookup2")  # a second healthy account builds after the borrow
    # a 404 on the first try: twscrape asks for a fresh signer, the borrower's own page is loaded again
    assert await sign("follows1", fresh=True) is newer and XClIdGenStore.items["follows1"] is newer
    assert signers.builds == ["lookup1", "follows1", "lookup2", "follows1"]
    assert twpatch.signers_borrowed() == {"follows1": "lookup2"}
    assert await sign("follows1", fresh=True) is newer  # same donor again: no new warning
    assert [m.split("; ")[1] for m in warned(caplog)] == ["it signs with the one @lookup1 built", "it signs with the one @lookup2 built"]


async def test_a_borrower_whose_own_signer_builds_again_stops_borrowing(signers):
    donor = await sign("lookup1")
    signers.fails["follows1"] = XClIdParseError(NO_SCRIPT)
    assert await sign("follows1") is donor and twpatch.signers_borrowed() == {"follows1": "lookup1"}
    del signers.fails["follows1"]
    own = await sign("follows1", fresh=True)
    assert own is not donor and own.anim_key.startswith("follows1-") and XClIdGenStore.items["follows1"] is own
    assert twpatch.signers_borrowed() == {}
    signers.fails["lookup2"] = XClIdParseError(NO_SCRIPT)
    assert await sign("lookup2") is own  # and it is now the newest one to lend


def test_the_store_signs_through_the_patch():
    # where twscrape's queue client, xlists.Session and `check` ask for a signer
    assert XClIdGenStore.get.__func__ is twpatch.store_get
