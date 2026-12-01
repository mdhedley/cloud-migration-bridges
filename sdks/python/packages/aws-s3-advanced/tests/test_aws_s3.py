from __future__ import annotations

from unittest.mock import MagicMock

import pytest
from cloud_migration_bridges.aws.s3 import (
    NoSuchKeyError,
    S3Client,
    S3ClientError,
    crc32c_b64,
    crc64_nvme_s3_b64,
    decode_aws_chunked,
    strip_aws_chunked_encoding,
)
from google.api_core import exceptions as gexc


def test_s3_checksums_and_aws_chunked() -> None:
    vec = b"123456789"
    assert crc64_nvme_s3_b64(vec) == "rosUhgp5mIg="
    c32c = crc32c_b64(vec)
    framed = f"{len(vec):x}\r\n123456789\r\n0\r\nx-amz-checksum-crc32c:{c32c}\r\n\r\n".encode("ascii")
    decoded, trailers = decode_aws_chunked(framed)
    assert decoded == vec
    assert trailers["x-amz-checksum-crc32c"] == c32c
    assert strip_aws_chunked_encoding("aws-chunked, gzip") == "gzip"
    assert decode_aws_chunked(b"0\r\n\r\n") == (b"", {})

    for bad in (
        b"-6\r\nhi\r\n",
        b"-2\r\n-2\r\n",
        b"-5\r\nhello\r\n0\r\n\r\n",
        b"0x2\r\nhi\r\n0\r\n\r\n",
        b"10\r\nhi\r\n0\r\n\r\n",
        b"nothex\r\n",
        b"ffffffff\r\nhi\r\n0\r\n\r\n",
        b"0\r\n",
        b"",
    ):
        with pytest.raises(ValueError):
            decode_aws_chunked(bad)


def test_s3_client_untagged_bucket_mpu_and_errors() -> None:
    mock_storage = MagicMock()
    bucket = MagicMock()
    bucket.labels = {}
    mock_storage.get_bucket.return_value = bucket
    mock_storage.bucket.return_value = bucket
    blobs: dict[str, MagicMock] = {}

    def make_blob(name: str) -> MagicMock:
        if name not in blobs:
            b = MagicMock()
            b.name = name
            b.etag = "e1"
            blobs[name] = b
        return blobs[name]

    bucket.blob.side_effect = make_blob

    c = S3Client(mock_storage).for_audit_actor("s3user@corp.com", oidc_token="secret-jwt")
    assert "secret-jwt" not in repr(c)
    assert c.get_bucket_tagging(Bucket="b")["TagSet"] == []

    mpu = c.create_multipart_upload(Bucket="b", Key="k")
    p1 = c.upload_part(Bucket="b", Key="k", UploadId=mpu["UploadId"], PartNumber=1, Body=b"a" * 1024)
    p2 = c.upload_part(Bucket="b", Key="k", UploadId=mpu["UploadId"], PartNumber=2, Body=b"b" * 1024)
    with pytest.raises(S3ClientError) as e_ord:
        c.complete_multipart_upload(
            Bucket="b",
            Key="k",
            UploadId=mpu["UploadId"],
            MultipartUpload={"Parts": [{"PartNumber": 2, "ETag": p2["ETag"]}, {"PartNumber": 1, "ETag": p1["ETag"]}]},
        )
    assert e_ord.value.code == "InvalidPartOrder"

    with pytest.raises(S3ClientError) as e_small:
        c.complete_multipart_upload(
            Bucket="b",
            Key="k",
            UploadId=mpu["UploadId"],
            MultipartUpload={"Parts": [{"PartNumber": 1, "ETag": p1["ETag"]}, {"PartNumber": 2, "ETag": p2["ETag"]}]},
        )
    assert e_small.value.code == "EntityTooSmall"

    blobs["missing"] = MagicMock()
    blobs["missing"].download_as_bytes.side_effect = gexc.NotFound("missing")
    with pytest.raises(NoSuchKeyError):
        c.get_object(Bucket="b", Key="missing")

    blobs["ok"] = MagicMock()
    blobs["ok"].download_as_bytes.return_value = b"abcd"
    r_ok = c.get_object(Bucket="b", Key="ok", Range="bytes=0-3")
    assert r_ok["Body"] == b"abcd"
    blobs["ok"].download_as_bytes.assert_called_with(start=0, end=3)

    for bad_range in (
        "bytes=abc-def",
        "bytes=bad",
        "bytes=10-5",
        "bytes=-0",
        "bytes=0--1",
        "bytes=-",
        "items=0-3",
        "",
    ):
        with pytest.raises(S3ClientError) as e_rng:
            c.get_object(Bucket="b", Key="ok", Range=bad_range)
        assert e_rng.value.code == "InvalidRange"
