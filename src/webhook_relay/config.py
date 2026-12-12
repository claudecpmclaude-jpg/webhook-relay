import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Config:
    table_name: str
    queue_url: str
    max_attempts: int = 8
    timeout_seconds: float = 10.0
    attempt_ttl_days: int = 30

    @classmethod
    def from_env(cls) -> "Config":
        return cls(
            table_name=os.environ["TABLE_NAME"],
            queue_url=os.environ.get("QUEUE_URL", ""),
            max_attempts=int(os.environ.get("MAX_ATTEMPTS", "8")),
            timeout_seconds=float(os.environ.get("DELIVERY_TIMEOUT_SECONDS", "10")),
        )
