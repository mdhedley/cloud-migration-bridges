"""Stage 2 source-compatible AWS S3 Advanced wrapper backed by Cloud Storage."""

from .checksums import (
    AWS_CHUNKED_SIGNED_PAYLOAD,
    AWS_CHUNKED_SIGNED_TRAILER,
    AWS_CHUNKED_UNSIGNED_TRAILER,
    crc32_b64,
    crc32c_b64,
    crc64_nvme_s3_b64,
    decode_aws_chunked,
    strip_aws_chunked_encoding,
)
from .client import S3Client
from .exceptions import (
    NoSuchBucketError,
    NoSuchKeyError,
    PreconditionFailedError,
    S3ClientError,
    SlowDownError,
)

__all__ = [
    "AWS_CHUNKED_SIGNED_PAYLOAD",
    "AWS_CHUNKED_SIGNED_TRAILER",
    "AWS_CHUNKED_UNSIGNED_TRAILER",
    "NoSuchBucketError",
    "NoSuchKeyError",
    "PreconditionFailedError",
    "S3Client",
    "S3ClientError",
    "SlowDownError",
    "crc32_b64",
    "crc32c_b64",
    "crc64_nvme_s3_b64",
    "decode_aws_chunked",
    "strip_aws_chunked_encoding",
]
