from __future__ import annotations

import json
from pathlib import Path
import pytest

from cloud_migration_bridges.azure.cosmos import (
    CosmosPreconditionFailedError,
    cosmos_doc_id,
    encode_doc_key_component,
    encode_ordered_string_key,
    format_cosmos_etag,
    is_plain_safe_key,
)
from cloud_migration_bridges.azure.cosmos.codec import deterministic_rid, parse_cosmos_etag


def _load_vectors() -> dict:
    cur = Path(__file__).resolve().parent
    for _ in range(10):
        candidate = cur / "conformance" / "vectors" / "tier-a" / "azure-cosmos-nosql.golden.json"
        if candidate.is_file():
            return json.loads(candidate.read_text(encoding="utf-8"))
        cur = cur.parent
    raise FileNotFoundError("azure-cosmos-nosql.golden.json not found")


def test_tier_a_golden_vectors() -> None:
    vec = _load_vectors()
    assert vec["schemaVersion"] == "tier-a.vectors.v1"
    assert vec["bridgeId"] == "azure-cosmos-nosql"

    for c in vec["docKeyEncoding"]:
        assert is_plain_safe_key(c["partitionKey"]) is c["pkIsPlainSafe"], c["name"]
        assert encode_doc_key_component(c["partitionKey"]) == c["pkDocKey"], c["name"]
        assert encode_ordered_string_key(c["partitionKey"]) == c["pkOrderedKey"], c["name"]
        assert cosmos_doc_id(c["partitionKey"], c["itemId"]) == c["expectedCosmosDocId"], c["name"]

    for c in vec["etag"]["roundTrip"]:
        etag = format_cosmos_etag(c["tsNs"])
        assert etag == c["expectedEtag"], c["name"]
        assert parse_cosmos_etag(etag) == c["tsNs"], c["name"]
        assert parse_cosmos_etag(c["weakEtag"]) == c["tsNs"], c["name"]

    for c in vec["etag"]["invalid"]:
        with pytest.raises(CosmosPreconditionFailedError):
            parse_cosmos_etag(c["input"])

    for c in vec["deterministicRid"]:
        got = deterministic_rid("doc", c["databaseId"], c["containerId"], c["docId"])
        assert got == c["expectedStage1Rid"], c["name"]
        assert len(got) == 24, c["name"]

    for c in vec["deterministicRidHierarchy"]:
        got = deterministic_rid(*c["parts"])
        assert got == c["expectedRid"], c["name"]
