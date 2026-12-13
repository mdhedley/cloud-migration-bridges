from __future__ import annotations

import json
from pathlib import Path
import uuid
import pytest

from cloud_migration_bridges.azure.servicebus import (
    InvalidArgumentError,
    apply_sql_rule_action,
    dotnet_guid_bytes_to_uuid,
    eval_sql_filter,
    is_reserved_application_property,
    uuid_to_dotnet_guid_bytes,
)


def _load_vectors() -> dict:
    cur = Path(__file__).resolve().parent
    for _ in range(10):
        candidate = cur / "conformance" / "vectors" / "tier-a" / "azure-servicebus-queues.golden.json"
        if candidate.is_file():
            return json.loads(candidate.read_text(encoding="utf-8"))
        cur = cur.parent
    raise FileNotFoundError("azure-servicebus-queues.golden.json not found")


def test_tier_a_golden_vectors() -> None:
    vec = _load_vectors()
    assert vec["schemaVersion"] == "tier-a.vectors.v1"
    assert vec["bridgeId"] == "azure-servicebus-queues"

    for c in vec["dotnetGuid"]["roundTrip"]:
        u = uuid.UUID(c["uuid"])
        b = uuid_to_dotnet_guid_bytes(u)
        assert b.hex() == c["expectedHex"], c["name"]
        assert dotnet_guid_bytes_to_uuid(b) == u, c["name"]

    for c in vec["dotnetGuid"]["invalidBytesHex"]:
        with pytest.raises(ValueError):
            dotnet_guid_bytes_to_uuid(bytes.fromhex(c["hex"]))

    msg = vec["sqlFilter"]["message"]
    for c in vec["sqlFilter"]["cases"]:
        assert eval_sql_filter(c["expr"], msg) is c["expected"], c["name"]

    for c in vec["sqlAction"]["cases"]:
        if c["expectError"]:
            with pytest.raises(InvalidArgumentError):
                apply_sql_rule_action(c["action"], c["message"])
            continue
        updated = apply_sql_rule_action(c["action"], c["message"])
        app_props = updated.get("appProperties", {})
        for k, v in c["expectedAppProperties"].items():
            assert app_props.get(k) == v, f"{c['name']}:{k}"
        for k in c.get("removedKeys", []):
            assert k not in app_props, f"{c['name']}:removed:{k}"
        if "expectedSubject" in c:
            props = updated.get("properties", {})
            assert props.get("Subject") == c["expectedSubject"], c["name"]

    for c in vec["reservedApplicationProperties"]:
        assert is_reserved_application_property(c["key"]) is c["isReserved"], c["name"]
