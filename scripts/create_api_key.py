"""Create an API key for a tenant: python scripts/create_api_key.py <table> <tenant_id>"""

import sys

import boto3

sys.path.insert(0, "src")
from webhook_relay.store import Store  # noqa: E402

if __name__ == "__main__":
    table, tenant = sys.argv[1], sys.argv[2]
    key = Store(boto3.resource("dynamodb").Table(table)).create_api_key(tenant)
    print(key)
