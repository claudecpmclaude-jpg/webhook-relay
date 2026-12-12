import pytest

from webhook_relay.urlsafety import UnsafeURL, check_resolved, check_syntax


@pytest.mark.parametrize(
    "url",
    [
        "http://example.com/hook",
        "https://localhost/hook",
        "https://api.internal/hook",
        "https://127.0.0.1/hook",
        "https://10.0.0.8/hook",
        "https://169.254.169.254/latest/meta-data/",
        "https://[::1]/hook",
        "https://[::ffff:127.0.0.1]/hook",
        "https://user:pass@example.com/hook",
    ],
)
def test_blocked_at_creation(url):
    with pytest.raises(UnsafeURL):
        check_syntax(url)


def test_public_https_is_allowed():
    assert check_syntax("https://hooks.example.com:8443/in") == ("hooks.example.com", 8443)


@pytest.mark.parametrize("addresses", [["127.0.0.1"], ["93.184.216.34", "10.1.2.3"], []])
def test_dns_is_checked_at_delivery(addresses):
    # e.g. https://2130706433/ or a name whose DNS was changed to point inside the network
    with pytest.raises(UnsafeURL):
        check_resolved("https://sneaky.example.com/", lambda h, p: addresses)


def test_public_dns_passes():
    check_resolved("https://hooks.example.com/", lambda h, p: ["93.184.216.34"])
