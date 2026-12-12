"""One delivery attempt: sign, POST, classify the result."""

from __future__ import annotations

import json
import random
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import httpx

from . import signing
from .store import Endpoint
from .urlsafety import Resolver, UnsafeURL, check_resolved, system_resolver

MAX_DELAY = 12 * 3600  # SQS visibility timeout limit


@dataclass
class Outcome:
    kind: str  # "success" | "retry" | "permanent"
    status: int | None
    error: str | None
    duration_ms: int
    retry_after: int | None = None
    disable_endpoint: bool = False


def envelope(message: dict[str, Any]) -> bytes:
    data = {
        "type": message["event_type"],
        "timestamp": datetime.fromtimestamp(int(message["created_at"]), UTC).isoformat(),
        "data": json.loads(message["payload"]),
    }
    return json.dumps(data, separators=(",", ":")).encode()


def backoff(attempt: int, rng: random.Random | None = None) -> int:
    """30s, 1m, 2m, 4m ... capped at 12h, with +-20% jitter so retries don't arrive in waves."""
    base = min(30 * 2 ** (attempt - 1), MAX_DELAY)
    jitter = (rng or random).uniform(0.8, 1.2)
    return int(min(base * jitter, MAX_DELAY))


def _retry_after(response: httpx.Response) -> int | None:
    value = response.headers.get("retry-after")
    if value and value.isdigit():
        return min(int(value), MAX_DELAY)
    return None


def deliver(
    endpoint: Endpoint,
    message_id: str,
    message: dict[str, Any],
    http: httpx.Client,
    timeout: float,
    resolver: Resolver = system_resolver,
) -> Outcome:
    started = time.monotonic()

    def ms() -> int:
        return int((time.monotonic() - started) * 1000)

    try:
        check_resolved(endpoint.url, resolver)
    except UnsafeURL as exc:
        return Outcome("permanent", None, f"blocked: {exc}", ms(), disable_endpoint=True)

    body = envelope(message)
    headers = signing.headers(endpoint.secret, message_id, body)
    try:
        response = http.post(
            endpoint.url, content=body, headers=headers, timeout=timeout, follow_redirects=False
        )
    except httpx.TimeoutException:
        return Outcome("retry", None, "timeout", ms())
    except httpx.HTTPError as exc:
        return Outcome("retry", None, f"{type(exc).__name__}", ms())

    status = response.status_code
    if 200 <= status < 300:
        return Outcome("success", status, None, ms())
    if status == 410:  # the receiver says this endpoint is gone for good
        return Outcome(
            "permanent", status, "endpoint returned 410 Gone", ms(), disable_endpoint=True
        )
    return Outcome("retry", status, f"HTTP {status}", ms(), retry_after=_retry_after(response))
