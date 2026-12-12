# Webhook Relay

A serverless service that delivers webhooks the way payment providers do: **signed**,
**retried with backoff**, **idempotent**, with a **dead-letter queue** and protection against
**SSRF**. Runs on AWS Lambda, DynamoDB and SQS, defined as infrastructure-as-code with AWS SAM.

[![CI](https://github.com/claudecpmclaude-jpg/webhook-relay/actions/workflows/ci.yml/badge.svg)](https://github.com/claudecpmclaude-jpg/webhook-relay/actions)

Your application publishes an event once; the relay takes care of getting it to every
subscriber's URL, even when their servers are slow, down for hours or misbehaving.

## Architecture

```mermaid
flowchart LR
  App -->|POST /v1/messages| API[API Lambda]
  API -->|one transaction: message + idempotency key| DDB[(DynamoDB)]
  DDB -->|stream, new MSG# items| Fanout[Fan-out Lambda]
  Fanout -->|one job per subscribed endpoint| Q[SQS delivery queue]
  Q --> Worker[Worker Lambda]
  Worker -->|signed POST| R[Receivers]
  Worker -->|attempt log, TTL 30 days| DDB
  Q -->|after N failed attempts| DLQ[Dead-letter queue] --> Alarm[CloudWatch alarm]
```

### Design decisions

| Problem | Solution |
|---|---|
| The API crashes after saving a message but before queueing it | The API only writes to DynamoDB. A **DynamoDB stream** triggers fan-out, so the table itself is the transactional outbox: deliveries can be late, never lost |
| A client retries `POST /v1/messages` after a timeout | `Idempotency-Key`: the message and the key are written in one `TransactWriteItems`; the retry gets the same id (`200`, `idempotent-replayed: true`) and nothing is sent twice. Same key with a different body is `409` |
| A receiver is down | Retries with exponential backoff and jitter (30 s, 1 min, 2 min ... up to 12 h) using `ChangeMessageVisibility`, and **partial batch responses** so one bad endpoint doesn't retry the whole batch |
| A receiver asks us to slow down | `Retry-After` on `429`/`503` is honoured |
| A receiver is gone for good | `410 Gone` disables the endpoint immediately; 50 consecutive failures disable it too |
| Every retry failed | After `MaxAttempts` (default 8) SQS moves the job to the **DLQ** and an alarm fires |
| Receivers need to trust the request | **Standard Webhooks** signatures (HMAC-SHA256 over id, timestamp and body), checked against the spec's published test vector; timestamps stop replays; several signatures supported for secret rotation |
| Customers choose the URLs we call (SSRF) | Only `https`; private, loopback, link-local (cloud metadata) and IPv4-mapped addresses are refused when the endpoint is created **and again after DNS resolution at delivery**, since DNS can change later |
| Many tenants share one deployment | API keys are stored only as SHA-256 hashes; every key and query is scoped to the tenant's partition |

### DynamoDB single-table design

| Item | PK | SK |
|---|---|---|
| API key | `KEY#<sha256(key)>` | `META` |
| Endpoint | `TENANT#<tenant>` | `ENDPOINT#<id>` |
| Message | `TENANT#<tenant>` | `MSG#<id>` |
| Idempotency key (expires after 24 h) | `TENANT#<tenant>` | `IDEMP#<key>` |
| Delivery attempt (expires after 30 days) | `MSG#<id>` | `ATTEMPT#<endpoint>#<time>` |

Every request is a single `GetItem` or a `Query` on one partition. On-demand billing,
point-in-time recovery, encryption and TTL are enabled in the template.

## API

All routes need `Authorization: Bearer <api key>`.

| Method | Path | |
|---|---|---|
| `POST` | `/v1/endpoints` | `{"url": "https://...", "event_types": ["invoice.paid"]}`. Returns the signing secret once |
| `GET` | `/v1/endpoints` | List (without secrets) |
| `DELETE` | `/v1/endpoints/{id}` | Disable |
| `POST` | `/v1/messages` | `{"event_type": "invoice.paid", "payload": {...}}`, optional `Idempotency-Key` header. `202` |
| `GET` | `/v1/messages/{id}` | Message and every delivery attempt |
| `POST` | `/v1/messages/{id}/replay` | Send again, to all endpoints or `{"endpoint_id": "..."}` |

### Verifying on the receiving side

```python
from webhook_relay.signing import verify, InvalidSignature

try:
    verify(secret, request.headers, request.body)  # raises on a bad or old signature
except InvalidSignature:
    return 400
```

## Deploy

```bash
sam build
sam deploy --guided            # creates the stack: API, 3 functions, table, queues, alarm
python scripts/create_api_key.py <TableName output> my-company
```

The template passes `cfn-lint`; CI also runs `sam validate --lint` and `sam build`. I have
not deployed it to an AWS account as part of this repository, so there are no live
latency or cost figures.

Infrastructure notes: Graviton (`arm64`) functions with X-Ray tracing and JSON logs,
least-privilege IAM per function, reserved concurrency on the worker so a backlog can't flood
receivers, API Gateway throttling, SQS visibility timeout set to 6x the function timeout.

## Tests

```bash
pip install -e ".[dev]"
pytest -q   # 37 tests
```

The tests run the real handlers against DynamoDB and SQS emulated by
[moto](https://github.com/getmoto/moto), with fake receivers on an `httpx` mock transport.
They cover the whole path (publish, stream fan-out, delivery, retries, DLQ redrive, replay),
signatures, every SSRF case above, idempotency and tenant isolation.

## License

MIT
