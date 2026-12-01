"""AWS S3 checksums (CRC32, CRC32C, CRC64NVME Big-Endian, SHA1, SHA256) and aws-chunked helpers."""

from __future__ import annotations

import base64
import hashlib
import re
import struct
import zlib

_HEX_SIZE_RE = re.compile(r"[0-9a-fA-F]+")

AWS_CHUNKED_SIGNED_PAYLOAD = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"
AWS_CHUNKED_SIGNED_TRAILER = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER"
AWS_CHUNKED_UNSIGNED_TRAILER = "STREAMING-UNSIGNED-PAYLOAD-TRAILER"

_CRC64_NVME_POLY = 0x9A6C9329AC4BC9B5


def _build_crc64_table() -> list[int]:
    tbl: list[int] = []
    for i in range(256):
        c = i
        for _ in range(8):
            c = ((c >> 1) ^ _CRC64_NVME_POLY) if (c & 1) else (c >> 1)
        tbl.append(c)
    return tbl


_CRC64_TABLE = _build_crc64_table()


def _build_crc32c_table() -> list[int]:
    tbl: list[int] = []
    for i in range(256):
        c = i
        for _ in range(8):
            c = ((c >> 1) ^ 0x82F63B78) if (c & 1) else (c >> 1)
        tbl.append(c)
    return tbl


_CRC32C_TABLE = _build_crc32c_table()


def crc32_b64(data: bytes) -> str:
    return base64.b64encode(struct.pack(">I", zlib.crc32(data) & 0xFFFFFFFF)).decode("ascii")


def crc32c_b64(data: bytes) -> str:
    crc = 0xFFFFFFFF
    tbl = _CRC32C_TABLE
    for b in data:
        crc = tbl[(crc ^ b) & 0xFF] ^ (crc >> 8)
    return base64.b64encode(struct.pack(">I", crc ^ 0xFFFFFFFF)).decode("ascii")


def crc64_nvme_s3_b64(data: bytes) -> str:
    """Return Base64 8-byte Big-Endian Rocksoft CRC-64/NVME matching x-amz-checksum-crc64nvme."""
    crc = 0xFFFFFFFFFFFFFFFF
    tbl = _CRC64_TABLE
    for b in data:
        crc = tbl[(crc ^ b) & 0xFF] ^ (crc >> 8)
    return base64.b64encode(struct.pack(">Q", crc ^ 0xFFFFFFFFFFFFFFFF)).decode("ascii")


def sha256_b64(data: bytes) -> str:
    return base64.b64encode(hashlib.sha256(data).digest()).decode("ascii")


def strip_aws_chunked_encoding(header_val: str) -> str:
    parts = [tok.strip() for tok in header_val.split(",") if tok.strip()]
    return ", ".join(p for p in parts if p.lower() != "aws-chunked")


def decode_aws_chunked(raw: bytes) -> tuple[bytes, dict[str, str]]:
    """Decode an aws-chunked byte payload and return (decoded_bytes, trailers)."""
    pos = 0
    out = bytearray()
    n = len(raw)
    saw_terminator = False
    while pos < n:
        crlf = raw.find(b"\r\n", pos)
        if crlf < 0:
            raise ValueError("malformed aws-chunked stream: missing CRLF")
        line = raw[pos:crlf].decode("ascii")
        pos = crlf + 2
        size_part = line.split(";", 1)[0].strip()
        if not _HEX_SIZE_RE.fullmatch(size_part):
            raise ValueError("malformed aws-chunked stream: invalid chunk size")
        chunk_len = int(size_part, 16)
        if chunk_len < 0:
            raise ValueError("malformed aws-chunked stream: negative chunk size")
        if chunk_len == 0:
            saw_terminator = True
            break
        if pos + chunk_len + 2 > n:
            raise ValueError("malformed aws-chunked stream: truncated chunk")
        out.extend(raw[pos : pos + chunk_len])
        pos += chunk_len
        if raw[pos : pos + 2] != b"\r\n":
            raise ValueError("malformed aws-chunked stream: missing chunk terminator")
        pos += 2

    if not saw_terminator:
        raise ValueError("malformed aws-chunked stream: missing terminating zero chunk")

    trailers: dict[str, str] = {}
    saw_end_crlf = False
    while pos < n:
        crlf = raw.find(b"\r\n", pos)
        if crlf < 0:
            raise ValueError("malformed aws-chunked stream: missing terminating CRLF")
        tline = raw[pos:crlf].decode("utf-8", errors="replace")
        pos = crlf + 2
        if tline == "":
            saw_end_crlf = True
            break
        if ":" not in tline:
            raise ValueError("malformed aws-chunked stream: invalid trailer header")
        k, v = tline.split(":", 1)
        trailers[k.strip().lower()] = v.strip()
    if not saw_end_crlf:
        raise ValueError("malformed aws-chunked stream: missing terminating CRLF")
    if pos != n:
        raise ValueError("malformed aws-chunked stream: trailing bytes after terminator")
    return bytes(out), trailers
