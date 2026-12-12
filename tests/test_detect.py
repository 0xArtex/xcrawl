from xcrawl.detect import detect, looks_like_sol, tickers_in

PUMP = "FoPDjaxotYYRRbVGcnoepWfaTrDRbc3J93mBmVxXpump"
HOOKO = "0x8213a842f3e5788aeecda03787d64cacdaa0009a"


def test_solana_ca_in_text():
    r = detect(f"aping this one\n{PUMP}\nlfg")
    assert r["has_ca"] and r["cas"][0]["address"] == PUMP and r["cas"][0]["chain"] == "sol"


def test_evm_ca_lowercased_and_chain_from_link():
    r = detect(f"CA: {HOOKO.upper().replace('0X', '0x')}", links=[f"https://four.meme/token/{HOOKO}"])
    assert len(r["cas"]) == 1
    assert r["cas"][0]["address"] == HOOKO and r["cas"][0]["chain"] == "bsc"


def test_ca_only_in_link():
    r = detect("new one", links=[f"https://pump.fun/coin/{PUMP}"])
    assert r["cas"][0]["source"] == "link" and r["cas"][0]["host"] == "pump.fun"


def test_dexscreener_marked_maybe_pair():
    r = detect("chart", links=[f"https://dexscreener.com/solana/{PUMP}"])
    assert r["cas"][0]["maybe_pair"] is True and r["cas"][0]["chain"] == "sol"


def test_quoted_ca():
    r = detect("this", quoted_text=f"launching {PUMP}")
    assert r["cas"][0]["source"] == "quote"


def test_tx_hash_is_not_a_ca():
    assert not detect("tx 0x" + "ab" * 32)["has_ca"]


def test_burn_and_wsol_ignored():
    assert not detect("0x000000000000000000000000000000000000dEaD So11111111111111111111111111111111111111112")["has_ca"]


def test_long_words_are_not_addresses():
    assert not looks_like_sol("Supercalifragilisticexpialidocious")
    assert not looks_like_sol("abcdefghijkmnopqrstuvwxyzabcdefghijk")
    assert not detect("https://x.com/i/status/1975000000000000000000000000000000")["has_ca"]


def test_tickers():
    assert tickers_in("$QUOTA is not live, $100 bag, $btc up") == ["QUOTA", "BTC"]
    r = detect("$BTC and $SOL looking good")
    assert r["has_ticker"] is False and r["tickers"] == ["BTC", "SOL"]
    assert detect("buy $QUOTA")["has_ticker"]


def test_cashtag_entities_merge():
    assert detect("x", cashtags=["pepe"])["tickers"] == ["PEPE"]
