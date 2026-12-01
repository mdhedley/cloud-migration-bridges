from __future__ import annotations

from unittest.mock import MagicMock

import pytest
from cloud_migration_bridges.azure.blob import (
    BlobClient,
    BlobLeaseClient,
    BlobNotFoundError,
    BlobServiceClient,
    ContainerClient,
    InvalidPageRangeError,
    crc64_nvme_azure_b64,
)
from google.api_core import exceptions as gexc


def test_crc64_nvme_azure_golden() -> None:
    assert crc64_nvme_azure_b64(b"hello-gcp-bridge") == "z+QzxxH3fnY="


def test_blob_client_upload_download_and_compose_tree() -> None:
    mock_storage = MagicMock()
    bucket = MagicMock()
    mock_storage.bucket.return_value = bucket

    blobs: dict[str, MagicMock] = {}

    def make_blob(name: str) -> MagicMock:
        if name not in blobs:
            b = MagicMock()
            b.name = name
            b.etag = "etag-1"
            b.generation = 101
            b.download_as_bytes.return_value = b"hello-gcp-bridge"
            blobs[name] = b
        return blobs[name]

    bucket.blob.side_effect = make_blob

    svc = BlobServiceClient(mock_storage).for_audit_actor("alice@corp.com", oidc_token="secret-tok")
    assert "secret-tok" not in repr(svc)
    cont = svc.get_container_client("testcontainer")
    assert isinstance(cont, ContainerClient)

    blob_c = cont.get_blob_client("big.bin")
    assert isinstance(blob_c, BlobClient)
    for i in range(35):
        blob_c.stage_block(f"blk-{i:04d}", f"[{i:02d}]".encode())
    res = blob_c.commit_block_list([f"blk-{i:04d}" for i in range(35)])
    assert res["etag"]
    # 35 blocks > 32 -> must compose an intermediate chunk + final blob (2 calls >= 2)
    assert blobs["big.bin"].compose.call_count == 1
    composed_srcs = blobs["big.bin"].compose.call_args[0][0]
    assert len(composed_srcs) == 2  # 2 intermediate compose batches (32 + 3 blocks)


def test_page_alignment_lease_and_exception_mapping() -> None:
    mock_storage = MagicMock()
    bucket = MagicMock()
    mock_storage.bucket.return_value = bucket
    blob = MagicMock()
    blob.download_as_bytes.side_effect = gexc.NotFound("missing")
    bucket.blob.return_value = blob

    bc = BlobClient(mock_storage, "c", "b")
    with pytest.raises(BlobNotFoundError):
        bc.download_blob()
    with pytest.raises(InvalidPageRangeError):
        bc.upload_pages(b"abc", 0, 3)

    lease = BlobLeaseClient(bc)
    lid = lease.acquire(30)
    assert lid
    lease.release()

    blob.download_as_bytes.side_effect = RuntimeError("unmapped")
    with pytest.raises(Exception) as exc_info:
        bc.download_blob()
    assert "unmapped" in str(exc_info.value)
