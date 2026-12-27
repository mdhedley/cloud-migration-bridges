from __future__ import annotations

import json
from pathlib import Path
import pytest

from cloud_migration_bridges.aws.dynamodb import (
    ValidationException,
    document_fields_to_item,
    encode_doc_key_component,
    encode_elen,
    encode_ordered_string_key,
    format_float_go_g,
    item_to_document_fields,
    validate_typed_item,
)
from cloud_migration_bridges.aws.dynamodb.codec import SchemaMode, is_plain_safe_key


def _load_vectors() -> dict:
    cur = Path(__file__).resolve().parent
    for _ in range(10):
        candidate = cur / "conformance" / "vectors" / "tier-a" / "aws-dynamodb.golden.json"
        if candidate.is_file():
            return json.loads(candidate.read_text(encoding="utf-8"))
        cur = cur.parent
    raise FileNotFoundError("aws-dynamodb.golden.json not found")


def test_tier_a_golden_vectors() -> None:
    vec = _load_vectors()
    assert vec["schemaVersion"] == "tier-a.vectors.v1"
    assert vec["bridgeId"] == "aws-dynamodb"

    for c in vec["docKeyEncoding"]:
        assert is_plain_safe_key(c["input"]) is c["isPlainSafe"], c["name"]
        assert encode_doc_key_component(c["input"]) == c["expectedDocKey"], c["name"]
        assert encode_ordered_string_key(c["input"]) == c["expectedOrderedKey"], c["name"]

    for c in vec["encodeElen"]:
        if c["expectError"]:
            with pytest.raises(ValidationException):
                encode_elen(c["input"])
        else:
            assert encode_elen(c["input"]) == c["expected"], c["name"]

    item = vec["itemBilingualRoundTrip"]["item"]
    validate_typed_item(item)
    for mode_name in vec["itemBilingualRoundTrip"]["modes"]:
        mode = SchemaMode(mode_name)
        fields = item_to_document_fields(item, schema_mode=mode)
        restored = document_fields_to_item(fields)
        assert restored == item, mode_name

    for c in vec["itemBilingualRoundTrip"]["invalidItems"]:
        with pytest.raises(ValidationException):
            validate_typed_item(c["item"])

    for c in vec["staleMetaCases"]:
        got = document_fields_to_item(c["fields"])
        assert got == c["expectedItem"], c["name"]

    for c in vec["setDedupCases"]:
        fields = item_to_document_fields(c["inputItem"], schema_mode=SchemaMode.BILINGUAL_NATIVE)
        got = document_fields_to_item(fields)
        assert got == c["expectedItem"], c["name"]

    for c in vec["floatFormattingCases"]:
        val = float(c["value"])
        assert format_float_go_g(val) == c["expected"], c["name"]
        assert document_fields_to_item({"v": val}) == {"v": {"N": c["expected"]}}, c["name"]

    flt_item = vec["floatRoundTripItem"]
    flt_fields = item_to_document_fields(flt_item, schema_mode=SchemaMode.BILINGUAL_NATIVE)
    assert document_fields_to_item(flt_fields) == flt_item

    for c in vec["metaPathEscapingCases"]:
        fields = item_to_document_fields(c["item"], schema_mode=SchemaMode.BILINGUAL_NATIVE)
        assert fields.get("_ddb_meta") == c["expectedMeta"], c["name"]
        assert document_fields_to_item(fields) == c["item"], c["name"]
        if "stage1Fields" in c:
            assert document_fields_to_item(c["stage1Fields"]) == c["item"], f"{c['name']}:stage1Fields"
