from __future__ import annotations

import base64
import json
from pathlib import Path
import pytest

from cloud_migration_bridges.aws.s3 import (
    crc32_b64,
    crc32c_b64,
    crc64_nvme_s3_b64,
    decode_aws_chunked,
    strip_aws_chunked_encoding,
)


def _load_vectors() -> dict:
    cur = Path(__file__).resolve().parent
    for _ in range(10):
        candidate = cur / "conformance" / "vectors" / "tier-a" / "aws-s3-advanced.golden.json"
        if candidate.is_file():
            return json.loads(candidate.read_text(encoding="utf-8"))
        cur = cur.parent
    raise FileNotFoundError("aws-s3-advanced.golden.json not found")


def test_tier_a_golden_vectors() -> None:
    vec = _load_vectors()
    assert vec["schemaVersion"] == "tier-a.vectors.v1"
    assert vec["bridgeId"] == "aws-s3-advanced"

    for c in vec["checksums"]:
        raw = base64.b64decode(c["inputBase64"])
        assert crc32_b64(raw) == c["crc32Base64"], c["name"]
        assert crc32c_b64(raw) == c["crc32cBase64"], c["name"]
        assert crc64_nvme_s3_b64(raw) == c["crc64NvmeS3Base64"], c["name"]

    for c in vec["stripAwsChunkedEncoding"]:
        assert strip_aws_chunked_encoding(c["input"]) == c["expected"], c["name"]

    for c in vec["decodeAwsChunked"]:
        raw = c["raw"].encode("utf-8")
        if c["expectError"]:
            with pytest.raises(ValueError):
                decode_aws_chunked(raw)
        else:
            body, trailers = decode_aws_chunked(raw)
            assert body.decode("utf-8") == c["expectedBody"], c["name"]
            assert trailers == c["expectedTrailers"], c["name"]
