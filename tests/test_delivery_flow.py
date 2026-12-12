import json

import httpx

from webhook_relay import signing

URL = "https://hooks.example.com/in"


def setup(system, url=URL, event_types=None):
    _, ep, _ = system.call("POST", "/v1/endpoints", {"url": url, "event_types": event_types or []})
    return ep


def publish(system, event_type="invoice.paid", payload=None):
    _, msg, _ = system.call(
        "POST", "/v1/messages", {"event_type": event_type, "payload": payload or {"id": "inv_1"}}
    )
    system.fanout(system.stream_inserts())
    return msg["id"]


def attempts(system, message_id):
    return system.call("GET", f"/v1/messages/{message_id}")[1]["attempts"]


def test_signed_delivery_that_the_receiver_can_verify(system):
    ep = setup(system)
    msg_id = publish(system, payload={"id": "inv_1", "amount": 4200})
    system.drain()

    [request] = system.receivers.requests
    signing.verify(ep["secret"], dict(request.headers), request.content)
    body = json.loads(request.content)
    assert body["type"] == "invoice.paid" and body["data"] == {"id": "inv_1", "amount": 4200}
    assert request.headers["webhook-id"] == msg_id
    [attempt] = attempts(system, msg_id)
    assert attempt["outcome"] == "success" and attempt["status"] == 200


def test_endpoints_only_get_the_event_types_they_asked_for(system):
    setup(system, "https://a.example.com/", ["invoice.paid"])
    setup(system, "https://b.example.com/", ["user.created"])
    setup(system, "https://c.example.com/")  # everything
    publish(system, "invoice.paid")
    system.drain()
    assert sorted(r.url.host for r in system.receivers.requests) == [
        "a.example.com",
        "c.example.com",
    ]


def test_failures_are_retried_with_backoff_then_succeed(system):
    setup(system)
    system.receivers.responses[URL] = [
        httpx.Response(500),
        httpx.ConnectError("boom"),
        httpx.Response(200),
    ]
    msg_id = publish(system)
    system.drain()
    outcomes = [(a["attempt"], a["outcome"], a["status"]) for a in attempts(system, msg_id)]
    assert outcomes == [(1, "retry", 500), (2, "retry", None), (3, "success", 200)]
    assert len(system.sqs.delays) == 2
    assert 24 <= system.sqs.delays[0] <= 36 and 48 <= system.sqs.delays[1] <= 72


def test_retry_after_header_is_respected(system):
    setup(system)
    system.receivers.responses[URL] = [httpx.Response(429, headers={"Retry-After": "120"})]
    publish(system)
    system.drain()
    assert system.sqs.delays == [120]


def test_exhausted_retries_end_in_the_dead_letter_queue(small_system):
    system = small_system
    setup(system)
    system.receivers.responses[URL] = [httpx.Response(503)] * 10
    msg_id = publish(system)
    system.drain()
    assert len(attempts(system, msg_id)) == 3
    assert system.dlq_count() == 1


def test_410_gone_disables_the_endpoint_without_retrying(system):
    ep = setup(system)
    system.receivers.responses[URL] = [httpx.Response(410)]
    publish(system)
    system.drain()
    assert len(system.receivers.requests) == 1
    assert system.store.get_endpoint("acme", ep["id"]).active is False
    publish(system, payload={"id": "inv_2"})  # later messages skip it
    system.drain()
    assert len(system.receivers.requests) == 1


def test_dns_pointing_inside_the_network_is_blocked_at_delivery(system):
    ep = setup(system)
    system.dns["hooks.example.com"] = ["169.254.169.254"]  # DNS changed after creation
    msg_id = publish(system)
    system.drain()
    assert system.receivers.requests == []
    [attempt] = attempts(system, msg_id)
    assert attempt["outcome"] == "permanent" and "blocked" in attempt["error"]
    assert system.store.get_endpoint("acme", ep["id"]).active is False


def test_replay_sends_again_and_keeps_history(system):
    setup(system)
    msg_id = publish(system)
    system.drain()
    status, body, _ = system.call("POST", f"/v1/messages/{msg_id}/replay", {})
    assert (status, body) == (202, {"queued": 1})
    system.drain()
    assert len(system.receivers.requests) == 2
    assert len(attempts(system, msg_id)) == 2


def test_fanout_ignores_other_stream_records(system):
    setup(system)
    result = system.fanout(
        {
            "Records": [
                {"eventName": "MODIFY", "dynamodb": {"SequenceNumber": "1", "NewImage": {}}},
                {
                    "eventName": "INSERT",
                    "dynamodb": {
                        "SequenceNumber": "2",
                        "NewImage": {"PK": {"S": "TENANT#acme"}, "SK": {"S": "ENDPOINT#ep_x"}},
                    },
                },
            ]
        }
    )
    assert result == {"batchItemFailures": []}
    assert system.drain() == 0
