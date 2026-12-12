import pytest

from xcrawl.accounts import pair, parse_account, parse_proxy

TOK = "a" * 39 + "1"
CT0 = "b" * 160
TOTP = "JBSWY3DPEHPK3PXPJBSWY3DP"


def test_full_line():
    a = parse_account(f"bob:pw123:bob@mail.com:mailpw:{TOK}:{CT0}:{TOTP}")
    assert a == {"username": "bob", "password": "pw123", "email": "bob@mail.com", "email_password": "mailpw",
                 "auth_token": TOK, "ct0": CT0, "totp": TOTP}


def test_any_order_and_separator():
    a = parse_account(f"@bob|pw|{TOTP}|{TOK}|bob@mail.com|mailpw")
    assert a["auth_token"] == TOK and a["totp"] == TOTP and a["email_password"] == "mailpw" and a["ct0"] is None


def test_token_only():
    a = parse_account(f"bob:{TOK}")
    assert a["auth_token"] == TOK and a["password"] is None


def test_no_token_rejected():
    with pytest.raises(ValueError):
        parse_account("bob:pw:bob@mail.com:mailpw")


def test_proxy_formats():
    assert parse_proxy("1.2.3.4:8080:u:p") == "http://u:p@1.2.3.4:8080"
    assert parse_proxy("u:p@1.2.3.4:8080") == "http://u:p@1.2.3.4:8080"
    assert parse_proxy("socks5://u:p@1.2.3.4:1080") == "socks5://u:p@1.2.3.4:1080"
    assert parse_proxy("1.2.3.4:3128") == "http://1.2.3.4:3128"


def test_pairing_two_per_ip():
    accs = [{"username": str(i)} for i in range(5)]
    p = pair(accs, ["p0", "p1", "p2"])
    assert [x[1] for x in p] == ["p0", "p0", "p1", "p1", "p2"]
    with pytest.raises(ValueError):
        pair(accs, ["p0", "p1"])


def test_cookie_blob_line():
    import base64, json
    jar = [{"name": "ct0", "value": CT0, "domain": ".x.com"}, {"name": "auth_token", "value": TOK, "domain": ".x.com"}]
    blob = base64.b64encode(json.dumps(jar).encode()).decode().rstrip("=")
    a = parse_account(f"bob:pw:bob@outlook.com:mailpw:{TOTP}:{TOK}:{blob}")
    assert a["ct0"] == CT0 and a["auth_token"] == TOK and a["totp"] == TOTP and a["email_password"] == "mailpw"


def test_provider_csv(tmp_path):
    from xcrawl.accounts import read_proxies
    f = tmp_path / "p.csv"
    f.write_text("\ufeffid;ip;port_http;port_socks5;username;password;internal_ip;country\n1;1.2.3.4;8000;8001;u;p;;tr\n", encoding="utf-8")
    assert read_proxies(str(f)) == ["http://u:p@1.2.3.4:8000"]
