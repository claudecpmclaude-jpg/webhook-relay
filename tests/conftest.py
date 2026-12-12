from __future__ import annotations

import json

import boto3
import httpx
import pytest
from boto3.dynamodb.types import TypeSerializer
from moto import mock_aws

from webhook_relay.config import Config
from webhook_relay.handlers import make_api, make_fanout, make_worker
from webhook_relay.store import Store

PUBLIC_IP = "93.184.216.34"


class SpySQS:
    """Real (moto) SQS, but records visibility changes and applies them as 0 seconds so
    tests can redeliver immediately instead of waiting for the backoff."""

    def __init__(self, client):
        self.client = client
        self.delays: list[int] = []

    def change_message_visibility(self, **kwargs):
        self.delays.append(kwargs["VisibilityTimeout"])
        return self.client.change_message_visibility(**{**kwargs, "VisibilityTimeout": 0})

    def __getattr__(self, name):
        return getattr(self.client, name)


class Receivers:
    """Fake webhook receivers: queue up responses per URL and record every request."""

    def __init__(self):
        self.responses: dict[str, list[httpx.Response | Exception]] = {}
        self.requests: list[httpx.Request] = []

    def handler(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        queue = self.responses.get(str(request.url), [])
        item = queue.pop(0) if queue else httpx.Response(200)
        if isinstance(item, Exception):
            raise item
        return item


class System:
    def __init__(self, max_attempts: int = 8):
        dynamodb = boto3.resource("dynamodb", region_name="us-east-1")
        self.table = dynamodb.create_table(
            TableName="relay",
            KeySchema=[
                {"AttributeName": "PK", "KeyType": "HASH"},
                {"AttributeName": "SK", "KeyType": "RANGE"},
            ],
            AttributeDefinitions=[
                {"AttributeName": "PK", "AttributeType": "S"},
                {"AttributeName": "SK", "AttributeType": "S"},
            ],
            BillingMode="PAY_PER_REQUEST",
        )
        sqs = boto3.client("sqs", region_name="us-east-1")
        dlq = sqs.create_queue(QueueName="relay-dlq")["QueueUrl"]
        dlq_arn = sqs.get_queue_attributes(QueueUrl=dlq, AttributeNames=["QueueArn"])["Attributes"][
            "QueueArn"
        ]
        queue = sqs.create_queue(
            QueueName="relay-delivery",
            Attributes={
                "RedrivePolicy": json.dumps(
                    {"deadLetterTargetArn": dlq_arn, "maxReceiveCount": str(max_attempts)}
                )
            },
        )["QueueUrl"]
        self.sqs = SpySQS(sqs)
        self.dlq_url = dlq
        self.config = Config(table_name="relay", queue_url=queue, max_attempts=max_attempts)
        self.store = Store(self.table)
        self.receivers = Receivers()
        self.dns = {}
        self.http = httpx.Client(transport=httpx.MockTransport(self.receivers.handler))
        self.api = make_api(self.store, self.sqs, self.config)
        self.fanout = make_fanout(self.store, self.sqs, self.config)
        self.worker = make_worker(self.store, self.sqs, self.config, self.http, self.resolve)
        self.api_key = self.store.create_api_key("acme")

    def resolve(self, host: str, port: int) -> list[str]:
        return self.dns.get(host, [PUBLIC_IP])

    def call(self, method: str, path: str, body=None, key: str | None = None, headers=None):
        event = {
            "requestContext": {"http": {"method": method}},
            "rawPath": path,
            "headers": {"Authorization": f"Bearer {key or self.api_key}", **(headers or {})},
            "body": json.dumps(body) if body is not None else None,
            "isBase64Encoded": False,
        }
        res = self.api(event)
        return res["statusCode"], json.loads(res["body"]), res["headers"]

    def stream_inserts(self) -> dict:
        """Build the DynamoDB stream event the table would emit for new MSG# items."""
        serialize = TypeSerializer().serialize
        items = self.table.scan()["Items"]
        records = [
            {
                "eventName": "INSERT",
                "dynamodb": {
                    "SequenceNumber": str(n),
                    "NewImage": {k: serialize(v) for k, v in i.items()},
                },
            }
            for n, i in enumerate(items)
            if i["SK"].startswith("MSG#")
        ]
        return {"Records": records}

    def drain(self, rounds: int = 30) -> int:
        """Feed queued jobs to the worker until the queue is empty. Returns invocations."""
        calls = 0
        for _ in range(rounds):
            msgs = self.sqs.receive_message(
                QueueUrl=self.config.queue_url,
                MaxNumberOfMessages=10,
                AttributeNames=["ApproximateReceiveCount"],
            ).get("Messages", [])
            if not msgs:
                return calls
            records = [
                {
                    "messageId": m["MessageId"],
                    "receiptHandle": m["ReceiptHandle"],
                    "body": m["Body"],
                    "attributes": m["Attributes"],
                }
                for m in msgs
            ]
            result = self.worker({"Records": records})
            calls += 1
            failed = {f["itemIdentifier"] for f in result["batchItemFailures"]}
            for m in msgs:  # Lambda deletes the successful ones for us
                if m["MessageId"] not in failed:
                    self.sqs.delete_message(
                        QueueUrl=self.config.queue_url, ReceiptHandle=m["ReceiptHandle"]
                    )
        return calls

    def dlq_count(self) -> int:
        attrs = self.sqs.get_queue_attributes(
            QueueUrl=self.dlq_url, AttributeNames=["ApproximateNumberOfMessages"]
        )
        return int(attrs["Attributes"]["ApproximateNumberOfMessages"])


@pytest.fixture
def system(monkeypatch):
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    with mock_aws():
        yield System()


@pytest.fixture
def small_system(monkeypatch):
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    with mock_aws():
        yield System(max_attempts=3)
