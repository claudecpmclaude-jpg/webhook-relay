import pytest

from webhook_relay import signing

BODY = b'{"type":"invoice.paid","data":{"id":1}}'


def test_round_trip():
    secret = signing.new_secret()
    headers = signing.headers(secret, "msg_1", BODY, now=1_700_000_000)
    signing.verify(secret, headers, BODY, now=1_700_000_010)


def test_known_vector():
    # Fixed inputs, so the format can't drift silently between versions.
    secret = "whsec_" + "MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw"
    sig = signing.sign(secret, "msg_p5jXN8AQM9LWM0D4loKWxJek", 1614265330, b'{"test": 2432232314}')
    assert sig == "v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE="


@pytest.mark.parametrize("problem", ["body", "secret", "old", "missing"])
def test_rejections(problem):
    secret = signing.new_secret()
    headers = signing.headers(secret, "msg_1", BODY, now=1_700_000_000)
    body, key, now = BODY, secret, 1_700_000_000
    if problem == "body":
        body = BODY.replace(b"1", b"2")
    elif problem == "secret":
        key = signing.new_secret()
    elif problem == "old":
        now += 301
    else:
        headers.pop("webhook-signature")
    with pytest.raises(signing.InvalidSignature):
        signing.verify(key, headers, body, now=now)


def test_any_of_several_signatures_is_accepted_during_rotation():
    old, new = signing.new_secret(), signing.new_secret()
    headers = signing.headers(new, "msg_1", BODY, now=1_700_000_000)
    old_sig = signing.sign(old, "msg_1", 1_700_000_000, BODY)
    headers["webhook-signature"] = f"{old_sig} {headers['webhook-signature']}"
    signing.verify(new, headers, BODY, now=1_700_000_000)
    signing.verify(old, headers, BODY, now=1_700_000_000)
