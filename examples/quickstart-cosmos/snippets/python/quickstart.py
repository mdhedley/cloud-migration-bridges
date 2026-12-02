import os
import time
from typing import Any
from azure.core.credentials import AccessToken
from azure.cosmos import CosmosClient


class _BearerTokenCredential:
    def __init__(self, token: str) -> None:
        self._token = token

    def get_token(self, *scopes: str, **kwargs: Any) -> AccessToken:
        del scopes, kwargs
        return AccessToken(self._token, int(time.time()) + 3600)


endpoint = os.environ.get("COSMOS_ENDPOINT", "https://127.0.0.1:8082/")
default_key = (
    "C2y6yDjf5/R+ob0N8A7Cgv30VRDJIWEHLM+"
    "4QDU5DE2nQ9nDuVTqobD4b8mGGyPMbIZnqyMsEcaGQy67XIw/Jw=="
)
key = os.environ.get("COSMOS_KEY", default_key)
bearer_token = os.environ.get("COSMOS_BEARER_TOKEN", "").strip()
verify = os.environ.get("COSMOS_PEM_PATH") or True
doc_id = os.environ.get("QUICKSTART_RUN_ID", "qs-py-1")

credential: Any = _BearerTokenCredential(bearer_token) if bearer_token else key
client = CosmosClient(
    endpoint,
    credential=credential,
    connection_mode="Gateway",
    connection_verify=verify,
)
container = client.get_database_client("shop").get_container_client("orders")
container.upsert_item({"id": doc_id, "pk": doc_id, "msg": "hello-python"})
rows = list(
    container.query_items(
        query="SELECT * FROM c WHERE c.pk = @pk",
        parameters=[{"name": "@pk", "value": doc_id}],
    )
)
assert len(rows) == 1 and rows[0]["msg"] == "hello-python", rows
print(f"python-cosmos: ok ({rows[0]['msg']})")
