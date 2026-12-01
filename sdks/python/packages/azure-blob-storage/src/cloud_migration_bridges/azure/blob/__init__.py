"""Stage 2 source-compatible Azure Blob Storage wrapper backed by Cloud Storage."""

from .checksums import crc64_nvme_azure_b64, crc64_nvme_u64, md5_b64
from .client import (
    BlobClient,
    BlobLeaseClient,
    BlobServiceClient,
    ContainerClient,
)
from .exceptions import (
    AzureBlobError,
    BlobNotFoundError,
    ConditionNotMetError,
    ContainerNotFoundError,
    InvalidPageRangeError,
    LeaseError,
)

__all__ = [
    "AzureBlobError",
    "BlobClient",
    "BlobLeaseClient",
    "BlobNotFoundError",
    "BlobServiceClient",
    "ConditionNotMetError",
    "ContainerClient",
    "ContainerNotFoundError",
    "InvalidPageRangeError",
    "LeaseError",
    "crc64_nvme_azure_b64",
    "crc64_nvme_u64",
    "md5_b64",
]
