from __future__ import annotations

import base64
import json
from pathlib import Path
from typing import Any, cast

import pytest

from cloud_migration_bridges.azure.blob import (
    BlobServiceClient,
    InvalidPageRangeError,
    crc64_nvme_azure_b64,
    md5_b64,
    validate_range_crc64_length,
)


def _load_vectors() -> dict:
    cur = Path(__file__).resolve().parent
    for _ in range(10):
        candidate = cur / "conformance" / "vectors" / "tier-a" / "azure-blob-storage.golden.json"
        if candidate.is_file():
            return json.loads(candidate.read_text(encoding="utf-8"))
        cur = cur.parent
    raise FileNotFoundError("azure-blob-storage.golden.json not found")


def test_tier_a_golden_vectors() -> None:
    vec = _load_vectors()
    assert vec["schemaVersion"] == "tier-a.vectors.v1"
    assert vec["bridgeId"] == "azure-blob-storage"

    for c in vec["crc64NvmeAzure"]:
        raw = base64.b64decode(c["inputBase64"])
        assert crc64_nvme_azure_b64(raw) == c["expected"], c["name"]

    for c in vec["md5Base64"]:
        raw = base64.b64decode(c["inputBase64"])
        assert md5_b64(raw) == c["expected"], c["name"]

    class _DummyBucket:
        def blob(self, _name: str) -> object:
            class _DummyBlob:
                def exists(self) -> bool:
                    return False

                def download_as_bytes(self) -> bytes:
                    return b""

                def upload_from_string(self, _data: bytes, content_type: str | None = None) -> None:
                    return None

            return _DummyBlob()

    class _DummyStorageClient:
        def bucket(self, _name: str) -> _DummyBucket:
            return _DummyBucket()

    blob_client = BlobServiceClient(native_client=cast(Any, _DummyStorageClient())).get_container_client("c").get_blob_client("b")
    for c in vec["pageRangeValidation"]:
        length = c["length"]
        data = b"\x00" * length if length > 0 else b""
        if c["expectError"]:
            with pytest.raises(InvalidPageRangeError):
                blob_client.upload_pages(data, offset=c["offset"], length=length)
        else:
            blob_client.upload_pages(data, offset=c["offset"], length=length)

    for c in vec["rangeCrc64Validation"]:
        if c["expectError"]:
            with pytest.raises(ValueError):
                validate_range_crc64_length(c["length"])
        else:
            validate_range_crc64_length(c["length"])
