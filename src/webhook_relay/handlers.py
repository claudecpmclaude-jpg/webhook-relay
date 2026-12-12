"""Lambda entry points: the HTTP API, the DynamoDB-stream fan-out and the SQS delivery worker.

Each `make_*` function takes its dependencies, so tests can pass in mocked AWS clients;
the module-level handlers build the real ones lazily on the first invocation.
"""

from __future__ import annotations

import base64
import json
import logging
import re
from collections.abc import Callable
from decimal import Decimal
from typing import Any

import boto3
import httpx
from boto3.dynamodb.types import TypeDeserializer

from . import signing
from .config import Config
from .delivery import backoff, deliver
from .store import Conflict, Endpoint, Store, new_id
from .urlsafety import Resolver, UnsafeURL, check_syntax, system_resolver

log = logging.getLogger("webhook_relay")
log.setLevel(logging.INFO)

EVENT_TYPE = re.compile(r"^[a-z0-9][a-z0-9_.-]{0,99}$")
MAX_BODY = 256 * 1024
DISABLE_AFTER = 50  # consecutive failures before an endpoint is switched off


def _plain(value: Any) -> Any:
    if isinstance(value, Decimal):  # DynamoDB returns every number as Decimal
        return int(value) if value == value.to_integral_value() else float(value)
    raise TypeError(f"not JSON serializable: {type(value).__name__}")


def _json(status: int, body: Any, headers: dict[str, str] | None = None) -> dict[str, Any]:
    return {
        "statusCode": status,
        "headers": {"content-type": "application/json", **(headers or {})},
        "body": json.dumps(body, default=_plain),
    }


def _error(status: int, message: str) -> dict[str, Any]:
    return _json(status, {"error": message})


def _enqueue(sqs, queue_url: str, jobs: list[dict[str, str]]) -> list[str]:
    """Send in batches of 10; returns the ids that failed so the caller can retry."""
    failed = []
    for i in range(0, len(jobs), 10):
        chunk = jobs[i : i + 10]
        res = sqs.send_message_batch(
            QueueUrl=queue_url,
            Entries=[{"Id": str(n), "MessageBody": json.dumps(j)} for n, j in enumerate(chunk)],
        )
        failed += [chunk[int(f["Id"])]["endpoint_id"] for f in res.get("Failed", [])]
    return failed


# --------------------------------------------------------------------------- HTTP API
def make_api(store: Store, sqs, config: Config) -> Callable[[dict, Any], dict]:
    def handler(event: dict, context: Any = None) -> dict:
        method = event["requestContext"]["http"]["method"]
        path = event.get("rawPath", "/")
        headers = {k.lower(): v for k, v in (event.get("headers") or {}).items()}

        auth = headers.get("authorization", "")
        tenant = store.tenant_for_key(auth[7:]) if auth.startswith("Bearer ") else None
        if tenant is None:
            return _error(401, "missing or invalid API key")

        raw = event.get("body") or ""
        if event.get("isBase64Encoded"):
            raw = base64.b64decode(raw).decode()
        if len(raw.encode()) > MAX_BODY:
            return _error(413, "body larger than 256 KB")
        try:
            body = json.loads(raw) if raw else {}
        except json.JSONDecodeError:
            return _error(400, "body is not valid JSON")

        parts = [p for p in path.split("/") if p]
        try:
            match (method, parts):
                case ("POST", ["v1", "endpoints"]):
                    return create_endpoint(tenant, body)
                case ("GET", ["v1", "endpoints"]):
                    return _json(200, {"items": [e.public() for e in store.list_endpoints(tenant)]})
                case ("DELETE", ["v1", "endpoints", endpoint_id]):
                    ep = store.get_endpoint(tenant, endpoint_id)
                    if ep is None:
                        return _error(404, "endpoint not found")
                    store.disable_endpoint(ep)
                    return _json(200, {**ep.public(), "active": False})
                case ("POST", ["v1", "messages"]):
                    return publish(tenant, body, headers.get("idempotency-key"))
                case ("GET", ["v1", "messages", message_id]):
                    return get_message(tenant, message_id)
                case ("POST", ["v1", "messages", message_id, "replay"]):
                    return replay(tenant, message_id, body)
        except Conflict as exc:
            return _error(409, str(exc))
        return _error(404, "route not found")

    def create_endpoint(tenant: str, body: dict) -> dict:
        url = body.get("url")
        types = body.get("event_types", [])
        if not isinstance(url, str) or not isinstance(types, list):
            return _error(422, "url (string) is required; event_types must be a list")
        if not all(isinstance(t, str) and EVENT_TYPE.match(t) for t in types):
            return _error(422, "invalid event type")
        try:
            check_syntax(url)
        except UnsafeURL as exc:
            return _error(422, str(exc))
        ep = Endpoint(tenant, new_id("ep"), url, signing.new_secret(), types, True)
        store.put_endpoint(ep)
        # The secret is returned once so the receiver can verify signatures.
        return _json(201, {**ep.public(), "secret": ep.secret})

    def publish(tenant: str, body: dict, idempotency_key: str | None) -> dict:
        event_type, payload = body.get("event_type"), body.get("payload")
        if not isinstance(event_type, str) or not EVENT_TYPE.match(event_type):
            return _error(422, "event_type must match [a-z0-9][a-z0-9_.-]*")
        if not isinstance(payload, dict):
            return _error(422, "payload must be a JSON object")
        if idempotency_key is not None and not (0 < len(idempotency_key) <= 200):
            return _error(422, "Idempotency-Key must be 1 to 200 characters")
        message, created = store.create_message(tenant, event_type, payload, idempotency_key)
        message_id = message["SK"].removeprefix("MSG#")
        # Fan-out happens asynchronously from the DynamoDB stream (see make_fanout).
        return _json(
            202 if created else 200,
            {"id": message_id, "event_type": event_type},
            None if created else {"idempotent-replayed": "true"},
        )

    def get_message(tenant: str, message_id: str) -> dict:
        message = store.get_message(tenant, message_id)
        if message is None:
            return _error(404, "message not found")
        return _json(
            200,
            {
                "id": message_id,
                "event_type": message["event_type"],
                "payload": json.loads(message["payload"]),
                "created_at": message["created_at"],
                "attempts": store.list_attempts(message_id),
            },
        )

    def replay(tenant: str, message_id: str, body: dict) -> dict:
        if store.get_message(tenant, message_id) is None:
            return _error(404, "message not found")
        wanted = body.get("endpoint_id")
        endpoints = [e for e in store.list_endpoints(tenant) if e.active]
        if wanted:
            endpoints = [e for e in endpoints if e.endpoint_id == wanted]
            if not endpoints:
                return _error(404, "active endpoint not found")
        jobs = [
            {
                "tenant_id": tenant,
                "message_id": message_id,
                "endpoint_id": e.endpoint_id,
                "replay": True,
            }
            for e in endpoints
        ]
        failed = _enqueue(sqs, config.queue_url, jobs)
        if failed:
            return _error(503, "could not queue every delivery; try again")
        return _json(202, {"queued": len(jobs)})

    return handler


# --------------------------------------------------------------------------- fan-out
def make_fanout(store: Store, sqs, config: Config) -> Callable[[dict, Any], dict]:
    """Triggered by the table's stream on new MSG# items. Because the message is in
    DynamoDB before anything is queued, a crash can delay a delivery but never lose it
    (the stream is a built-in transactional outbox)."""
    deserialize = TypeDeserializer().deserialize

    def handler(event: dict, context: Any = None) -> dict:
        failures = []
        for record in event.get("Records", []):
            if record.get("eventName") != "INSERT":
                continue
            image = {k: deserialize(v) for k, v in record["dynamodb"]["NewImage"].items()}
            if not image["SK"].startswith("MSG#"):
                continue
            tenant = image["PK"].removeprefix("TENANT#")
            message_id = image["SK"].removeprefix("MSG#")
            jobs = [
                {"tenant_id": tenant, "message_id": message_id, "endpoint_id": e.endpoint_id}
                for e in store.list_endpoints(tenant)
                if e.wants(image["event_type"])
            ]
            if _enqueue(sqs, config.queue_url, jobs):
                failures.append({"itemIdentifier": record["dynamodb"]["SequenceNumber"]})
            log.info(json.dumps({"fanout": message_id, "endpoints": len(jobs)}))
        return {"batchItemFailures": failures}

    return handler


# --------------------------------------------------------------------------- worker
def make_worker(
    store: Store,
    sqs,
    config: Config,
    http: httpx.Client,
    resolver: Resolver = system_resolver,
) -> Callable[[dict, Any], dict]:
    def handler(event: dict, context: Any = None) -> dict:
        failures = []
        for record in event.get("Records", []):
            job = json.loads(record["body"])
            attempt = int(record["attributes"]["ApproximateReceiveCount"])
            if not process(job, attempt):
                failures.append({"itemIdentifier": record["messageId"]})
                # Push the next try into the future. On the last attempt, make the job
                # visible at once: its next receive exceeds maxReceiveCount, so SQS moves
                # it to the dead-letter queue instead of waiting out the timeout.
                delay = job.get("_delay", backoff(attempt))
                sqs.change_message_visibility(
                    QueueUrl=config.queue_url,
                    ReceiptHandle=record["receiptHandle"],
                    VisibilityTimeout=delay if attempt < config.max_attempts else 0,
                )
        return {"batchItemFailures": failures}

    def process(job: dict, attempt: int) -> bool:
        """True when the job is finished (delivered or permanently failed)."""
        tenant, message_id = job["tenant_id"], job["message_id"]
        endpoint = store.get_endpoint(tenant, job["endpoint_id"])
        message = store.get_message(tenant, message_id)
        if endpoint is None or message is None or not endpoint.active:
            log.info(json.dumps({"skip": message_id, "endpoint": job["endpoint_id"]}))
            return True
        outcome = deliver(endpoint, message_id, message, http, config.timeout_seconds, resolver)
        store.put_attempt(
            message_id,
            endpoint.endpoint_id,
            attempt,
            outcome=outcome.kind,
            status=outcome.status,
            error=outcome.error,
            duration_ms=outcome.duration_ms,
        )
        log.info(
            json.dumps(
                {
                    "deliver": message_id,
                    "endpoint": endpoint.endpoint_id,
                    "attempt": attempt,
                    "outcome": outcome.kind,
                    "status": outcome.status,
                }
            )
        )
        if outcome.disable_endpoint:
            store.disable_endpoint(endpoint)
            return True
        disabled = store.record_result(endpoint, outcome.kind == "success", DISABLE_AFTER)
        if outcome.kind != "retry" or disabled:
            return True
        if outcome.retry_after is not None:
            job["_delay"] = outcome.retry_after
        return False

    return handler


# --------------------------------------------------------------------------- Lambda wiring
_cache: dict[str, Callable] = {}


def _deps() -> tuple[Store, Any, Config]:
    config = Config.from_env()
    table = boto3.resource("dynamodb").Table(config.table_name)
    return Store(table), boto3.client("sqs"), config


def api_handler(event, context):
    if "api" not in _cache:
        _cache["api"] = make_api(*_deps())
    return _cache["api"](event, context)


def fanout_handler(event, context):
    if "fanout" not in _cache:
        _cache["fanout"] = make_fanout(*_deps())
    return _cache["fanout"](event, context)


def worker_handler(event, context):
    if "worker" not in _cache:
        store, sqs, config = _deps()
        _cache["worker"] = make_worker(store, sqs, config, httpx.Client())
    return _cache["worker"](event, context)
