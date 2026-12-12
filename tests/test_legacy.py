from xcrawl.legacy import is_cut, parse_bell

PUMP = "FoPDjaxotYYRRbVGcnoepWfaTrDRbc3J93mBmVxXpump"
U = {"id_str": "42", "screen_name": "caller", "name": "Caller", "profile_image_url_https": "https://pbs/x.jpg",
     "followers_count": 10, "ext_is_blue_verified": True}


def tw(tid, text, **kw):
    return {"id_str": tid, "user_id_str": "42", "created_at": "Tue Oct 06 12:00:00 +0000 2026", "full_text": text,
            "display_text_range": [0, len(text)], "entities": {"urls": [], "symbols": []}, "lang": "en",
            "retweet_count": 1, "favorite_count": 2, **kw}


def test_plain_post_with_ca():
    j = {"globalObjects": {"tweets": {"2107000000000000000": tw("2107000000000000000", f"ape {PUMP}")}, "users": {"42": U}}}
    [p] = parse_bell(j)
    assert p["author"]["handle"] == "caller" and p["kind"] == "post" and p["detect"]["has_ca"] and not p["cut"]
    assert p["created_ms"] > 0 and p["url"].endswith("/caller/status/2107000000000000000")


def test_cut_post_is_marked():
    long = "x" * 270 + " more…"
    t = tw("1", long + " https://t.co/abc")
    t["display_text_range"] = [0, len(long)]
    assert is_cut(t)
    j = {"globalObjects": {"tweets": {"2107000000000000001": {**t, "id_str": "2107000000000000001"}}, "users": {"42": U}}}
    assert parse_bell(j)[0]["cut"] is True


def test_quote_nested_not_listed():
    q = tw("2107000000000000002", f"launch {PUMP}")
    p = tw("2107000000000000003", "this one", is_quote_status=True, quoted_status_id_str="2107000000000000002")
    j = {"globalObjects": {"tweets": {q["id_str"]: q, p["id_str"]: p}, "users": {"42": U}}}
    [post] = parse_bell(j)
    assert post["kind"] == "quote" and post["quoted"]["id"] == q["id_str"] and post["detect"]["cas"][0]["source"] == "quote"


def test_entities_decoded_after_the_cut():
    raw = "S&amp;P 500 at a record https://t.co/abc"
    t = tw("2107000000000000009", raw)
    t["display_text_range"] = [0, len("S&amp;P 500 at a record")]  # X counts the encoded text
    j = {"globalObjects": {"tweets": {t["id_str"]: t}, "users": {"42": U}}}
    assert parse_bell(j)[0]["text"] == "S&P 500 at a record"
