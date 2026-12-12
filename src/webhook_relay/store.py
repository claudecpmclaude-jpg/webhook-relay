"""DynamoDB single-table design.

| Item              | PK                 | SK                         |
|-------------------|--------------------|----------------------------|
| API key           | KEY#<sha256(key)>  | META                       |
| Endpoint          | TENANT#<tenant>    | ENDPOINT#<endpoint_id>     |
| Message           | TENANT#<tenant>    | MSG#<message_id>           |
| Idempotency key   | TENANT#<tenant>    | IDEMP#<key>                |
| Delivery attempt  | MSG#<message_id>   | ATTEMPT#<endpoint>#<time>  |

Everything a request needs is one GetItem or one Query on a partition. Attempts expire by TTL.
"""

from __future__ import annotations

import hashlib
import json
import secrets
import time
import uuid
from dataclasses import dataclass
from typing import Any

from boto3.dynamodb.conditions import Key
from botocore.exceptions import ClientError


def new_id(prefix: str) -> str:
    # Time-ordered ids sort naturally in a partition.
    return f"{prefix}_{int(time.time() * 1000):013d}{uuid.uuid4().hex[:12]}"


def key_hash(api_key: str) -> str:
    return hashlib.sha256(api_key.encode()).hexdigest()


class Conflict(Exception):
    pass


@dataclass
class Endpoint:
    tenant_id: str
    endpoint_id: str
    url: str
    secret: str
    event_types: list[str]
    active: bool
    consecutive_failures: int = 0

    def wants(self, event_type: str) -> bool:
        return self.active and (not self.event_types or event_type in self.event_types)

    def public(self) -> dict[str, Any]:
        return {
            "id": self.endpoint_id,
            "url": self.url,
            "event_types": self.event_types,
            "active": self.active,
            "consecutive_failures": self.consecutive_failures,
        }


class Store:
    def __init__(self, table):
        self.table = table

    # API keys -----------------------------------------------------------------
    def create_api_key(self, tenant_id: str) -> str:
        api_key = "wr_" + secrets.token_urlsafe(32)
        self.table.put_item(
            Item={"PK": f"KEY#{key_hash(api_key)}", "SK": "META", "tenant_id": tenant_id},
            ConditionExpression="attribute_not_exists(PK)",
        )
        return api_key  # shown once; only the hash is stored

    def tenant_for_key(self, api_key: str) -> str | None:
        item = self.table.get_item(Key={"PK": f"KEY#{key_hash(api_key)}", "SK": "META"}).get("Item")
        return item["tenant_id"] if item else None

    # Endpoints ----------------------------------------------------------------
    def put_endpoint(self, ep: Endpoint) -> None:
        self.table.put_item(
            Item={
                "PK": f"TENANT#{ep.tenant_id}",
                "SK": f"ENDPOINT#{ep.endpoint_id}",
                "url": ep.url,
                "secret": ep.secret,
                "event_types": ep.event_types,
                "active": ep.active,
                "consecutive_failures": ep.consecutive_failures,
            }
        )

    @staticmethod
    def _endpoint(tenant_id: str, item: dict[str, Any]) -> Endpoint:
        return Endpoint(
            tenant_id=tenant_id,
            endpoint_id=item["SK"].removeprefix("ENDPOINT#"),
            url=item["url"],
            secret=item["secret"],
            event_types=list(item.get("event_types", [])),
            active=bool(item["active"]),
            consecutive_failures=int(item.get("consecutive_failures", 0)),
        )

    def get_endpoint(self, tenant_id: str, endpoint_id: str) -> Endpoint | None:
        item = self.table.get_item(
            Key={"PK": f"TENANT#{tenant_id}", "SK": f"ENDPOINT#{endpoint_id}"}
        ).get("Item")
        return self._endpoint(tenant_id, item) if item else None

    def list_endpoints(self, tenant_id: str) -> list[Endpoint]:
        items = self._query(
            Key("PK").eq(f"TENANT#{tenant_id}") & Key("SK").begins_with("ENDPOINT#")
        )
        return [self._endpoint(tenant_id, i) for i in items]

    def record_result(self, ep: Endpoint, ok: bool, disable_after: int) -> bool:
        """Atomically track consecutive failures; returns True if the endpoint got disabled."""
        key = {"PK": f"TENANT#{ep.tenant_id}", "SK": f"ENDPOINT#{ep.endpoint_id}"}
        if ok:
            self.table.update_item(
                Key=key,
                UpdateExpression="SET consecutive_failures = :z",
                ExpressionAttributeValues={":z": 0},
            )
            return False
        res = self.table.update_item(
            Key=key,
            UpdateExpression="ADD consecutive_failures :one",
            ExpressionAttributeValues={":one": 1},
            ReturnValues="UPDATED_NEW",
        )
        if int(res["Attributes"]["consecutive_failures"]) >= disable_after:
            self.disable_endpoint(ep)
            return True
        return False

    def disable_endpoint(self, ep: Endpoint) -> None:
        self.table.update_item(
            Key={"PK": f"TENANT#{ep.tenant_id}", "SK": f"ENDPOINT#{ep.endpoint_id}"},
            UpdateExpression="SET active = :f",
            ExpressionAttributeValues={":f": False},
        )

    # Messages -----------------------------------------------------------------
    def create_message(
        self, tenant_id: str, event_type: str, payload: Any, idempotency_key: str | None
    ) -> tuple[dict[str, Any], bool]:
        """Returns (message, created). Writing the message and claiming the idempotency key
        happen in one DynamoDB transaction, so a retried request can never fan out twice."""
        body = json.dumps(payload, separators=(",", ":"), sort_keys=True)
        request_hash = hashlib.sha256(f"{event_type}\n{body}".encode()).hexdigest()
        message = {
            "PK": f"TENANT#{tenant_id}",
            "SK": f"MSG#{new_id('msg')}",
            "event_type": event_type,
            "payload": body,
            "created_at": int(time.time()),
        }
        if not idempotency_key:
            self.table.put_item(Item=message)
            return message, True
        idem_key = {"PK": f"TENANT#{tenant_id}", "SK": f"IDEMP#{idempotency_key}"}
        client = self.table.meta.client
        try:
            client.transact_write_items(
                TransactItems=[
                    {"Put": {"TableName": self.table.name, "Item": message}},
                    {
                        "Put": {
                            "TableName": self.table.name,
                            "Item": {
                                **idem_key,
                                "message_sk": message["SK"],
                                "request_hash": request_hash,
                                "expires_at": int(time.time()) + 24 * 3600,
                            },
                            "ConditionExpression": "attribute_not_exists(PK)",
                        }
                    },
                ]
            )
            return message, True
        except ClientError as exc:
            if exc.response["Error"]["Code"] != "TransactionCanceledException":
                raise
        existing = self.table.get_item(Key=idem_key, ConsistentRead=True)["Item"]
        if existing["request_hash"] != request_hash:
            raise Conflict("Idempotency-Key was already used with a different request")
        stored = self.table.get_item(
            Key={"PK": idem_key["PK"], "SK": existing["message_sk"]}, ConsistentRead=True
        )["Item"]
        return stored, False

    def get_message(self, tenant_id: str, message_id: str) -> dict[str, Any] | None:
        return self.table.get_item(
            Key={"PK": f"TENANT#{tenant_id}", "SK": f"MSG#{message_id}"}
        ).get("Item")

    # Attempts -----------------------------------------------------------------
    def put_attempt(self, message_id: str, endpoint_id: str, attempt: int, **fields) -> None:
        self.table.put_item(
            Item={
                "PK": f"MSG#{message_id}",
                # Time-ordered, so a replay never overwrites the history of earlier attempts.
                "SK": f"ATTEMPT#{endpoint_id}#{time.time_ns():020d}",
                "endpoint_id": endpoint_id,
                "attempt": attempt,
                "at": int(time.time()),
                "expires_at": int(time.time()) + 30 * 24 * 3600,
                **fields,
            }
        )

    def list_attempts(self, message_id: str) -> list[dict[str, Any]]:
        items = self._query(Key("PK").eq(f"MSG#{message_id}"))
        return [{k: v for k, v in i.items() if k not in ("PK", "SK", "expires_at")} for i in items]

    def _query(self, condition) -> list[dict[str, Any]]:
        items, kwargs = [], {"KeyConditionExpression": condition}
        while True:
            page = self.table.query(**kwargs)
            items += page["Items"]
            if "LastEvaluatedKey" not in page:
                return items
            kwargs["ExclusiveStartKey"] = page["LastEvaluatedKey"]
