from datetime import datetime, timezone

import pytest
from twscrape.models import Media, MediaPhoto, TextLink, Tweet, User, UserRef

from xcrawl import compat


def user(**kw) -> User:
    base = dict(id=1265037073, id_str="1265037073", url="https://x.com/RobinhoodApp", username="RobinhoodApp", displayname="Robinhood",
                rawDescription="Trade. https://t.co/abc", created=datetime(2013, 3, 13, 17, 42, 6, tzinfo=timezone.utc),
                followersCount=1391455, friendsCount=33, statusesCount=16054, favouritesCount=7, listedCount=900, mediaCount=12,
                location="Menlo Park", profileImageUrl="https://pbs.twimg.com/a.png", profileBannerUrl=None, protected=False,
                verified=False, blue=True, blueType="Business",
                descriptionLinks=[TextLink(url="https://robinhood.com", text="robinhood.com", tcourl="https://t.co/abc")],
                pinnedIds=[1858000000000000000])
    return User(**{**base, **kw})


def tweet(**kw) -> Tweet:
    base = dict(id=1858000000000000001, id_str="1858000000000000001", url="https://x.com/RobinhoodApp/status/1858000000000000001",
                date=datetime(2024, 12, 10, 7, 0, 30, tzinfo=timezone.utc), user=user(), lang="en",
                rawContent="gm &amp; $HOOD #stocks @someone https://t.co/xyz", replyCount=3, retweetCount=4, likeCount=5, quoteCount=6,
                bookmarkedCount=7, conversationId=1858000000000000001, conversationIdStr="1858000000000000001",
                hashtags=["stocks"], cashtags=["HOOD"], mentionedUsers=[UserRef(id=2, id_str="2", username="someone", displayname="Some One")],
                links=[TextLink(url="https://example.com/x", text="example.com/x", tcourl="https://t.co/xyz")],
                media=Media(photos=[MediaPhoto(url="https://pbs.twimg.com/media/p.jpg")]), viewCount=90, sourceLabel="Twitter for iPhone")
    return Tweet(**{**base, **kw})


def test_user_info_has_every_twitterapi_field_with_their_names():
    d = compat.user_info(user(), "iso")
    assert d["userName"] == "RobinhoodApp" and d["id"] == "1265037073" and d["name"] == "Robinhood"
    assert d["followers"] == 1391455 and d["following"] == 33 and d["statusesCount"] == 16054
    assert d["isBlueVerified"] is True and d["verifiedType"] == "Business"
    assert d["createdAt"] == "2013-03-13T17:42:06.000000Z"
    assert d["pinnedTweetIds"] == ["1858000000000000000"]
    assert d["profile_bio"]["entities"]["description"]["urls"][0] == {"display_url": "robinhood.com", "expanded_url": "https://robinhood.com", "url": "https://t.co/abc", "indices": [7, 23]}
    for k in ("canDm", "isAutomated", "automatedBy", "unavailable", "unavailableReason", "withheldInCountries", "coverPicture", "location"):
        assert k in d
    assert compat.user_info(user())["createdAt"] == "Wed Mar 13 17:42:06 +0000 2013", "classic inside tweets"


def test_unavailable_user_is_how_twitterapi_reports_a_suspension():
    d = compat.unavailable_user("gone", "suspended")
    assert d["unavailable"] is True and d["unavailableReason"] == "suspended" and d["userName"] == "gone"


def test_tweet_shape_text_entities_media_and_the_classic_date():
    d = compat.tweet(tweet())
    assert d["id"] == "1858000000000000001" and d["url"] == d["twitterUrl"]
    assert d["text"] == "gm & $HOOD #stocks @someone https://t.co/xyz", "html entities are unescaped"
    assert d["createdAt"] == "Tue Dec 10 07:00:30 +0000 2024"
    assert (d["likeCount"], d["viewCount"], d["bookmarkCount"], d["source"]) == (5, 90, 7, "Twitter for iPhone")
    assert d["isReply"] is False and d["inReplyToId"] == "" and d["conversationId"] == "1858000000000000001"
    assert d["author"]["userName"] == "RobinhoodApp" and d["author"]["createdAt"].startswith("Wed Mar 13")
    e = d["entities"]
    assert e["hashtags"] == [{"text": "stocks", "indices": [11, 18]}]
    assert e["symbols"] == [{"text": "HOOD", "indices": [5, 10]}]
    assert e["user_mentions"][0]["screen_name"] == "someone" and e["user_mentions"][0]["indices"] == [19, 27]
    assert e["urls"][0]["expanded_url"] == "https://example.com/x" and e["urls"][0]["indices"] == [28, 44]
    assert d["extendedEntities"]["media"] == [{"type": "photo", "media_url_https": "https://pbs.twimg.com/media/p.jpg", "url": "https://pbs.twimg.com/media/p.jpg"}]
    assert d["quoted_tweet"] is None and d["retweeted_tweet"] is None


def test_a_reply_and_a_quote_carry_their_context_one_level_deep():
    inner = tweet(id=5, id_str="5", quotedTweet=None)
    outer = tweet(quotedTweet=inner, inReplyToTweetId=9, inReplyToTweetIdStr="9",
                  inReplyToUser=UserRef(id=3, id_str="3", username="parent", displayname="Parent"))
    d = compat.tweet(outer)
    assert d["isReply"] is True and d["inReplyToId"] == "9" and d["inReplyToUserId"] == "3" and d["inReplyToUsername"] == "parent"
    assert d["quoted_tweet"]["id"] == "5" and "quoted_tweet" in d["quoted_tweet"] and d["quoted_tweet"]["quoted_tweet"] is None
    deep = compat.tweet(tweet(quotedTweet=tweet(quotedTweet=inner)))
    assert deep["quoted_tweet"]["quoted_tweet"] is None, "no deeper than twitterapi.io goes"


def test_envelopes():
    assert compat.ok(data={"a": 1}) == {"data": {"a": 1}, "status": "success", "msg": "", "code": 0}
    p = compat.page_of("tweets", [1, 2], "CUR")
    assert p["tweets"] == [1, 2] and p["has_next_page"] is True and p["next_cursor"] == "CUR" and p["status"] == "success"
    assert compat.page_of("users", [], None)["has_next_page"] is False and compat.page_of("users", [], None)["next_cursor"] == ""
    assert compat.error("user not found") == {"status": "error", "msg": "user not found", "code": 1}
    assert compat.with_cursor("", product="Top") == {"product": "Top"}, "an empty cursor is the first page"
    assert compat.with_cursor("C1", count=50) == {"count": 50, "cursor": "C1"}


class _Rep:
    def __init__(self, obj):
        self._obj = obj

    def json(self):
        return self._obj


@pytest.mark.asyncio
async def test_page_takes_one_page_and_closes_the_generator(monkeypatch):
    pulled = []

    async def gen():
        for n in range(3):
            pulled.append(n)
            yield _Rep({"n": n, "cursor": f"C{n}"})

    class FakeApi:
        def _get_cursor(self, obj, cursor_type="Bottom"):
            return obj["cursor"]

    from xcrawl import engine
    monkeypatch.setattr(engine, "api", FakeApi())
    items, nxt = await compat.page(gen(), lambda obj: [obj["n"], obj["n"] + 10])
    assert items == [0, 10] and nxt == "C0"
    assert pulled == [0], "the second page was never asked from X"

    async def empty():
        if False:
            yield None

    assert await compat.page(empty(), lambda o: [o]) == ([], None)


def test_trend_query_comes_from_the_trend_link():
    class U:
        url = "twitter://search/?query=%23Solana&src=trend_click"

    class M:
        domain_context = "Trending in Crypto"
        meta_description = "12K posts"

    class T:
        name = "#Solana"
        rank = 3
        trend_url = U()
        trend_metadata = M()

    d = compat.trend(T())
    assert d == {"trend": {"name": "#Solana", "target": {"query": "#Solana"}, "rank": 3, "domain_context": "Trending in Crypto", "meta_description": "12K posts"}}
