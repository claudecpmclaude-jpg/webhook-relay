def test_requires_a_valid_api_key(system):
    status, body, _ = system.call("GET", "/v1/endpoints", key="wr_wrong")
    assert status == 401


def test_endpoint_secret_is_shown_once(system):
    status, ep, _ = system.call("POST", "/v1/endpoints", {"url": "https://hooks.example.com/in"})
    assert status == 201 and ep["secret"].startswith("whsec_")
    status, listed, _ = system.call("GET", "/v1/endpoints")
    assert [e["id"] for e in listed["items"]] == [ep["id"]]
    assert "secret" not in listed["items"][0]


def test_endpoint_validation(system):
    for body in (
        {"url": "http://hooks.example.com"},
        {"url": "https://10.0.0.1/x"},
        {"url": "https://ok.example.com", "event_types": ["Bad Type"]},
        {},
    ):
        status, _, _ = system.call("POST", "/v1/endpoints", body)
        assert status == 422, body


def test_publish_is_idempotent(system):
    msg = {"event_type": "invoice.paid", "payload": {"id": "inv_1", "amount": 4200}}
    s1, first, _ = system.call("POST", "/v1/messages", msg, headers={"Idempotency-Key": "k1"})
    s2, again, h2 = system.call("POST", "/v1/messages", msg, headers={"Idempotency-Key": "k1"})
    assert (s1, s2) == (202, 200)
    assert again["id"] == first["id"] and h2["idempotent-replayed"] == "true"
    assert len(system.stream_inserts()["Records"]) == 1  # only one message to fan out

    changed = {**msg, "payload": {"id": "inv_1", "amount": 1}}
    status, err, _ = system.call("POST", "/v1/messages", changed, headers={"Idempotency-Key": "k1"})
    assert status == 409


def test_publish_validation(system):
    assert system.call("POST", "/v1/messages", {"event_type": "x", "payload": [1]})[0] == 422
    assert system.call("POST", "/v1/messages", {"event_type": "Bad!", "payload": {}})[0] == 422
    big = {"event_type": "x", "payload": {"blob": "a" * 300_000}}
    assert system.call("POST", "/v1/messages", big)[0] == 413


def test_tenants_are_isolated(system):
    _, msg, _ = system.call("POST", "/v1/messages", {"event_type": "a", "payload": {}})
    other = system.store.create_api_key("globex")
    assert system.call("GET", f"/v1/messages/{msg['id']}", key=other)[0] == 404
    assert system.call("GET", "/v1/endpoints", key=other)[1] == {"items": []}


def test_unknown_route(system):
    assert system.call("GET", "/v1/nothing")[0] == 404
