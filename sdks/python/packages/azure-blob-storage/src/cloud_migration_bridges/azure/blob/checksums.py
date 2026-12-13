"""Rocksoft CRC-64/NVME (reflected poly 0x9A6C9329AC4BC9B5) Little-Endian helpers for Azure Storage."""

from __future__ import annotations

import base64
import hashlib
import hmac
import struct

_CRC64_NVME_POLY = 0x9A6C9329AC4BC9B5
MAX_RANGE_CRC64_BYTES = 4 * 1024 * 1024


def validate_range_crc64_length(length: int) -> None:
    """Validate that a range requested with x-ms-range-get-content-crc64 is in [1, 4 MiB]."""
    if length <= 0 or length > MAX_RANGE_CRC64_BYTES:
        raise ValueError(
            f"x-ms-range-get-content-crc64 requires range length in [1, {MAX_RANGE_CRC64_BYTES}], got {length}"
        )


def _build_crc64_table() -> list[int]:
    tbl: list[int] = []
    for i in range(256):
        c = i
        for _ in range(8):
            if c & 1:
                c = (c >> 1) ^ _CRC64_NVME_POLY
            else:
                c >>= 1
        tbl.append(c)
    return tbl


_CRC64_TABLE = _build_crc64_table()


def crc64_nvme_u64(data: bytes) -> int:
    crc = 0xFFFFFFFFFFFFFFFF
    tbl = _CRC64_TABLE
    for b in data:
        crc = tbl[(crc ^ b) & 0xFF] ^ (crc >> 8)
    return crc ^ 0xFFFFFFFFFFFFFFFF


def crc64_nvme_azure_b64(data: bytes) -> str:
    """Return Base64 8-byte Little-Endian Rocksoft CRC-64/NVME matching x-ms-content-crc64."""
    return base64.b64encode(struct.pack("<Q", crc64_nvme_u64(data))).decode("ascii")


def md5_b64(data: bytes) -> str:
    return base64.b64encode(hashlib.md5(data).digest()).decode("ascii")


def sign_user_delegation_sas_qs(
    *,
    account_name: str,
    container_name: str,
    blob_name: str | None,
    permissions: str,
    start: str,
    expiry: str,
    skoid: str,
    sktid: str,
    skt: str,
    ske: str,
    sks: str,
    skv: str,
    delegation_key_b64: str,
    sv: str = "2024-11-04",
    sr: str | None = None,
) -> str:
    """Generate a canonical Azure Blob User-Delegation SAS query string."""
    import urllib.parse

    if blob_name is not None:
        canon_res = f"/blob/{account_name.lower()}/{container_name}/{blob_name.lstrip('/')}"
        signed_res = sr or "b"
    else:
        canon_res = f"/blob/{account_name.lower()}/{container_name}"
        signed_res = sr or "c"
    fields = [
        permissions,
        start,
        expiry,
        canon_res,
        skoid,
        sktid,
        skt,
        ske,
        sks,
        skv,
    ]
    if sv >= "2020-02-10":
        fields.extend(["", "", ""])
    if sv >= "2025-07-05":
        fields.extend(["", ""])
    fields.extend(["", "", sv, signed_res, ""])
    if sv >= "2020-12-06":
        fields.append("")
    if sv >= "2026-02-06":
        fields.extend(["", ""])
    fields.extend(["", "", "", "", ""])
    sts = "\n".join(fields)
    sig = base64.b64encode(
        hmac.new(base64.b64decode(delegation_key_b64), sts.encode("utf-8"), hashlib.sha256).digest()
    ).decode("ascii")
    params = [
        ("sv", sv),
        ("st", start),
        ("se", expiry),
        ("sr", signed_res),
        ("sp", permissions),
        ("skoid", skoid),
        ("sktid", sktid),
        ("skt", skt),
        ("ske", ske),
        ("sks", sks),
        ("skv", skv),
        ("sig", sig),
    ]
    return urllib.parse.urlencode(params)
