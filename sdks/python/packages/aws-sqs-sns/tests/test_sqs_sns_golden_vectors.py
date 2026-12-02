from __future__ import annotations

import base64
import json
from pathlib import Path
import pytest

from cloud_migration_bridges.aws.sqs_sns import (
    ReceiptCodec,
    ReceiptHandleIsInvalidException,
    ReceiptPayload,
    md5_of_message_attributes,
    md5_of_message_body,
)
from cloud_migration_bridges.aws.sqs_sns.sqs_client import (
    _decode_pubsub_attributes_to_sqs,
    _encode_sqs_attributes_to_pubsub,
)


def _load_vectors() -> dict:
    cur = Path(__file__).resolve().parent
    for _ in range(10):
        candidate = cur / "conformance" / "vectors" / "tier-a" / "aws-sqs-sns.golden.json"
        if candidate.is_file():
            return json.loads(candidate.read_text(encoding="utf-8"))
        cur = cur.parent
    raise FileNotFoundError("aws-sqs-sns.golden.json not found")


def _to_sdk_attrs(raw: dict[str, dict[str, str]]) -> dict[str, dict[str, object]]:
    out: dict[str, dict[str, object]] = {}
    for k, v in raw.items():
        entry: dict[str, object] = {"DataType": v["DataType"]}
        if "StringValue" in v:
            entry["StringValue"] = v["StringValue"]
        if "BinaryValueBase64" in v:
            entry["BinaryValue"] = base64.b64decode(v["BinaryValueBase64"])
        out[k] = entry
    return out


def test_tier_a_golden_vectors() -> None:
    vec = _load_vectors()
    assert vec["schemaVersion"] == "tier-a.vectors.v1"
    assert vec["bridgeId"] == "aws-sqs-sns"

    for c in vec["bodyMd5"]:
        assert md5_of_message_body(c["body"]) == c["expected"], c["name"]

    for c in vec["messageAttributesMd5"]:
        attrs = _to_sdk_attrs(c["attributes"])
        assert md5_of_message_attributes(attrs) == c["expected"], c["name"]

    bp = vec["bilingualPubSubAttributes"]
    in_attrs = _to_sdk_attrs(bp["inputMessageAttributes"])
    encoded = _encode_sqs_attributes_to_pubsub(in_attrs)
    for k, v in bp["expectedStage1PubSubAttributes"].items():
        assert encoded.get(k) == v, f"encoded[{k}]"
    decoded = _decode_pubsub_attributes_to_sqs(bp["inboundPubSubAttributes"])
    assert md5_of_message_attributes(decoded) == md5_of_message_attributes(in_attrs)

    rc = vec["receiptCodec"]
    codec = ReceiptCodec(rc["secret"])
    payload_dict = rc["payload"]
    payload = ReceiptPayload(
        sub_short_id=payload_dict["subShortId"],
        lease_uuid=payload_dict["leaseUuid"],
        expires_epoch_ms=payload_dict["expiresEpochMs"],
        ack_id=payload_dict["ackId"],
    )
    encoded_handle = codec.encode(payload)
    assert encoded_handle in rc["stage2VerifiedHandles"]

    for handle in rc["stage2VerifiedHandles"]:
        decoded_payload = codec.decode(handle, expected_sub_short_id=payload_dict["subShortId"])
        assert decoded_payload == payload

    for c in rc["invalidHandles"]:
        with pytest.raises(ReceiptHandleIsInvalidException):
            codec.decode(c["handle"], expected_sub_short_id=c["expectedSub"])
