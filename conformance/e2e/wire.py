"""Pure Python 3.12 stdlib wire-protocol codecs & helpers for opaque-box E2E tests.

Zero third-party pip dependencies and zero internal Go package imports.
Implements empirically verified wire encodings matching live AWS and Azure
golden vectors under ``conformance/vectors/golden/``.
"""

from __future__ import annotations

import base64
import datetime
import hashlib
import hmac
import json
import math
import os
import re
import socket
import struct
import sys
import urllib.parse
import uuid
import zlib
from dataclasses import dataclass
from typing import Any

sys.dont_write_bytecode = True

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

EMPTY_SHA256 = hashlib.sha256(b"").hexdigest()

AWS_CHUNKED_SIGNED_PAYLOAD = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"
AWS_CHUNKED_SIGNED_TRAILER = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER"
AWS_CHUNKED_UNSIGNED_TRAILER = "STREAMING-UNSIGNED-PAYLOAD-TRAILER"

AMQP_PROTO_HEADER = b"AMQP\x00\x01\x00\x00"
AMQP_SASL_HEADER = b"AMQP\x03\x01\x00\x00"
AMQP_WS_SUBPROTOCOL = "AMQPWSB10"
WS_RFC6455_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

EVENTBRIDGE_MAX_BATCH_BYTES = 262_144
EVENTBRIDGE_MAX_ENTRIES = 10

SQS_INTERNAL_ATTR_PREFIXES = (
    "_bridge_",
    "googclient_",
    "x-bridge-",
    "_t.",
    "_sqs_",
    "_dedup_id",
)
SQS_INTERNAL_ATTR_EXACT = frozenset({"ce-actorsubject"})


# ---------------------------------------------------------------------------
# 1. Checksums & Digests (Table-driven CRC32 / CRC32C / CRC64-NVME / MD5 / SHA)
# ---------------------------------------------------------------------------

def _build_crc32_table(reflected_poly: int) -> tuple[int, ...]:
    table: list[int] = []
    for i in range(256):
        c = i
        for _ in range(8):
            c = (c >> 1) ^ reflected_poly if (c & 1) else (c >> 1)
        table.append(c & 0xFFFFFFFF)
    return tuple(table)


def _build_crc64_table(reflected_poly: int) -> tuple[int, ...]:
    table: list[int] = []
    for i in range(256):
        c = i
        for _ in range(8):
            c = (c >> 1) ^ reflected_poly if (c & 1) else (c >> 1)
        table.append(c & 0xFFFFFFFFFFFFFFFF)
    return tuple(table)


_CRC32_IEEE_TABLE = _build_crc32_table(0xEDB88320)
_CRC32C_TABLE = _build_crc32_table(0x82F63B78)
# Reflected polynomial 0x9A6C9329AC4BC9B5 (CRC-64/NVME & live Azure Storage CRC64).
_CRC64_NVME_TABLE = _build_crc64_table(0x9A6C9329AC4BC9B5)
# Reflected CRC-64/ECMA-182 (utility only; live Azure Storage uses _CRC64_NVME_TABLE LE).
_CRC64_ECMA182_TABLE = _build_crc64_table(0xC96C5795D7870F42)


def crc32_ieee_table(data: bytes) -> int:
    """Pure-Python table-driven IEEE 802.3 CRC-32."""
    crc = 0xFFFFFFFF
    table = _CRC32_IEEE_TABLE
    for b in data:
        crc = table[(crc ^ b) & 0xFF] ^ (crc >> 8)
    return (crc ^ 0xFFFFFFFF) & 0xFFFFFFFF


def crc32_ieee(data: bytes) -> int:
    """IEEE 802.3 CRC-32 unsigned 32-bit integer (matches zlib.crc32 & table)."""
    return zlib.crc32(data) & 0xFFFFFFFF


def crc32_ieee_decimal(data: bytes) -> str:
    """Unsigned decimal ASCII IEEE CRC-32 for DynamoDB ``x-amz-crc32``."""
    return str(crc32_ieee(data))


def s3_crc32_b64(data: bytes) -> str:
    """Big-endian Base64 IEEE CRC-32 for S3 ``x-amz-checksum-crc32``."""
    return base64.b64encode(struct.pack(">I", crc32_ieee(data))).decode("ascii")


def crc32c(data: bytes) -> int:
    """Castagnoli CRC-32C unsigned 32-bit integer (``0xE3069283`` on ``b'123456789'``)."""
    crc = 0xFFFFFFFF
    table = _CRC32C_TABLE
    for b in data:
        crc = table[(crc ^ b) & 0xFF] ^ (crc >> 8)
    return (crc ^ 0xFFFFFFFF) & 0xFFFFFFFF


def s3_crc32c_b64(data: bytes) -> str:
    """Big-endian Base64 Castagnoli CRC-32C (``4waSgw==`` on ``b'123456789'``)."""
    return base64.b64encode(struct.pack(">I", crc32c(data))).decode("ascii")


def crc64_nvme(data: bytes) -> int:
    """Rocksoft CRC-64/NVME (reflected ``0x9A6C9329AC4BC9B5``, init=xorout=~0).

    Produces ``0xAE8B14860A799888`` on ``b"123456789"`` and
    ``0x767ef711c733e4cf`` on ``b"hello-gcp-bridge"``.
    """
    crc = 0xFFFFFFFFFFFFFFFF
    table = _CRC64_NVME_TABLE
    for b in data:
        crc = table[(crc ^ b) & 0xFF] ^ (crc >> 8)
    return (crc ^ 0xFFFFFFFFFFFFFFFF) & 0xFFFFFFFFFFFFFFFF


def s3_crc64nvme_b64(data: bytes) -> str:
    """Big-endian ``>Q`` Base64 CRC-64/NVME for AWS S3 (``rosUhgp5mIg=`` on ``b'123456789'``)."""
    return base64.b64encode(struct.pack(">Q", crc64_nvme(data))).decode("ascii")


def azure_crc64_b64(data: bytes) -> str:
    """Little-endian ``<Q`` Base64 CRC-64 for Azure Storage ``x-ms-content-crc64``.

    Empirically verified against live Azure Storage golden vector
    ``azure-blob.PUT.201.2026-10-06``: ``b"hello-gcp-bridge"`` -> ``"z+QzxxH3fnY="``.
    """
    return base64.b64encode(struct.pack("<Q", crc64_nvme(data))).decode("ascii")


def crc64_ecma182(data: bytes) -> int:
    """Standard reflected CRC-64/ECMA-182 (utility only; Azure uses ``azure_crc64_b64``)."""
    crc = 0xFFFFFFFFFFFFFFFF
    table = _CRC64_ECMA182_TABLE
    for b in data:
        crc = table[(crc ^ b) & 0xFF] ^ (crc >> 8)
    return (crc ^ 0xFFFFFFFFFFFFFFFF) & 0xFFFFFFFFFFFFFFFF


def md5_b64(data: bytes) -> str:
    """Base64 MD5 digest (``jNFT8+OvEZ6lVVfsE7+3Cg==`` on ``b'hello-gcp-bridge'``)."""
    return base64.b64encode(hashlib.md5(data).digest()).decode("ascii")


def sha1_b64(data: bytes) -> str:
    """Base64 SHA-1 digest for S3 flexible checksums."""
    return base64.b64encode(hashlib.sha1(data).digest()).decode("ascii")


def sha256_b64(data: bytes) -> str:
    """Base64 SHA-256 digest for S3 flexible checksums."""
    return base64.b64encode(hashlib.sha256(data).digest()).decode("ascii")


def sha256_hex(data: bytes) -> str:
    """Lowercase hex SHA-256 digest."""
    return hashlib.sha256(data).hexdigest()


# ---------------------------------------------------------------------------
# 2. AWS SigV4 (AWS4-HMAC-SHA256) & aws-chunked Streaming (3 Modes)
# ---------------------------------------------------------------------------

def _hmac_sha256(key: bytes, msg: str | bytes) -> bytes:
    msg_b = msg.encode("utf-8") if isinstance(msg, str) else msg
    return hmac.new(key, msg_b, hashlib.sha256).digest()


def sigv4_signing_key(secret_key: str, date_stamp: str, region: str, service: str) -> bytes:
    """Derive 32-byte AWS SigV4 signing key."""
    k_date = _hmac_sha256(("AWS4" + secret_key).encode("utf-8"), date_stamp)
    k_region = _hmac_sha256(k_date, region)
    k_service = _hmac_sha256(k_region, service)
    return _hmac_sha256(k_service, "aws4_request")


def _rfc3986_quote(value: str, safe: str = "-_.~") -> str:
    return urllib.parse.quote(value, safe=safe)


def sigv4_canonical_uri(path: str, service: str = "s3") -> str:
    """Build AWS SigV4 canonical URI."""
    if not path:
        return "/"
    if not path.startswith("/"):
        path = "/" + path
    segments = path.split("/")
    if service == "s3":
        encoded = [_rfc3986_quote(urllib.parse.unquote(seg), safe="-_.~") for seg in segments]
    else:
        encoded = [_rfc3986_quote(seg, safe="-_.~") for seg in segments]
    return "/".join(encoded) or "/"


def sigv4_canonical_query(query: str | dict[str, str] | list[tuple[str, str]]) -> str:
    """Build AWS SigV4 canonical query string sorted by encoded (name, value)."""
    pairs: list[tuple[str, str]] = []
    if isinstance(query, str):
        if query.startswith("?"):
            query = query[1:]
        if query:
            for part in query.split("&"):
                if not part:
                    continue
                if "=" in part:
                    k, v = part.split("=", 1)
                else:
                    k, v = part, ""
                pairs.append(
                    (
                        _rfc3986_quote(urllib.parse.unquote_plus(k), safe="-_.~"),
                        _rfc3986_quote(urllib.parse.unquote_plus(v), safe="-_.~"),
                    )
                )
    elif isinstance(query, dict):
        for k, v in query.items():
            pairs.append((_rfc3986_quote(str(k), safe="-_.~"), _rfc3986_quote(str(v), safe="-_.~")))
    else:
        for k, v in query:
            pairs.append((_rfc3986_quote(str(k), safe="-_.~"), _rfc3986_quote(str(v), safe="-_.~")))
    pairs.sort()
    return "&".join(f"{k}={v}" for k, v in pairs)


def _collapse_ws(value: str) -> str:
    return re.sub(r"[ \t]+", " ", value.strip())


def sigv4_sign_headers(
    method: str,
    path: str,
    query: str | dict[str, str] | list[tuple[str, str]],
    headers: dict[str, str],
    payload_hash: str,
    access_key: str,
    secret_key: str,
    region: str,
    service: str,
    amz_date: str | None = None,
    session_token: str | None = None,
    include_content_sha256: bool = True,
) -> tuple[dict[str, str], str, bytes, str]:
    """Compute AWS4-HMAC-SHA256 Authorization header and signing artifacts.

    Returns ``(signed_headers, signature_hex, signing_key, credential_scope)``.
    Verified against the official AWS S3 GetObject vector yielding
    ``f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41``.
    """
    if amz_date is None:
        amz_date = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    date_stamp = amz_date[:8]

    out_headers: dict[str, str] = dict(headers)
    lower_map: dict[str, str] = {k.lower(): k for k in out_headers}

    if "x-amz-date" not in lower_map:
        out_headers["X-Amz-Date"] = amz_date
        lower_map["x-amz-date"] = "X-Amz-Date"
    else:
        amz_date = out_headers[lower_map["x-amz-date"]]
        date_stamp = amz_date[:8]

    if include_content_sha256 and "x-amz-content-sha256" not in lower_map:
        out_headers["X-Amz-Content-Sha256"] = payload_hash
        lower_map["x-amz-content-sha256"] = "X-Amz-Content-Sha256"

    if session_token and "x-amz-security-token" not in lower_map:
        out_headers["X-Amz-Security-Token"] = session_token
        lower_map["x-amz-security-token"] = "X-Amz-Security-Token"

    # Canonical headers exclude Authorization and Connection
    canon_items: list[tuple[str, str]] = []
    for k, v in out_headers.items():
        lk = k.lower().strip()
        if lk in ("authorization", "connection"):
            continue
        canon_items.append((lk, _collapse_ws(str(v))))
    canon_items.sort(key=lambda item: item[0])

    canonical_headers = "".join(f"{k}:{v}\n" for k, v in canon_items)
    signed_headers = ";".join(k for k, _ in canon_items)

    canonical_request = "\n".join(
        [
            method.upper(),
            sigv4_canonical_uri(path, service=service),
            sigv4_canonical_query(query),
            canonical_headers,
            signed_headers,
            payload_hash,
        ]
    )

    credential_scope = f"{date_stamp}/{region}/{service}/aws4_request"
    string_to_sign = "\n".join(
        [
            "AWS4-HMAC-SHA256",
            amz_date,
            credential_scope,
            sha256_hex(canonical_request.encode("utf-8")),
        ]
    )
    k_sign = sigv4_signing_key(secret_key, date_stamp, region, service)
    signature = _hmac_sha256(k_sign, string_to_sign).hex()

    auth_header = (
        f"AWS4-HMAC-SHA256 Credential={access_key}/{credential_scope}, "
        f"SignedHeaders={signed_headers}, Signature={signature}"
    )
    out_headers["Authorization"] = auth_header
    return out_headers, signature, k_sign, credential_scope


def _canonical_trailers(trailers: dict[str, str]) -> str:
    items = sorted((k.lower().strip(), _collapse_ws(v)) for k, v in trailers.items())
    return "".join(f"{k}:{v}\n" for k, v in items)


def _sign_chunk(
    k_sign: bytes,
    amz_date: str,
    scope: str,
    prev_sig: str,
    chunk_bytes: bytes,
) -> str:
    sts = "\n".join(
        [
            "AWS4-HMAC-SHA256-PAYLOAD",
            amz_date,
            scope,
            prev_sig,
            EMPTY_SHA256,
            sha256_hex(chunk_bytes),
        ]
    )
    return _hmac_sha256(k_sign, sts).hex()


def _sign_trailers(
    k_sign: bytes,
    amz_date: str,
    scope: str,
    prev_sig: str,
    trailers: dict[str, str],
) -> str:
    canon = _canonical_trailers(trailers)
    sts = "\n".join(
        [
            "AWS4-HMAC-SHA256-TRAILER",
            amz_date,
            scope,
            prev_sig,
            sha256_hex(canon.encode("utf-8")),
        ]
    )
    return _hmac_sha256(k_sign, sts).hex()


def encode_aws_chunked(
    payload: bytes,
    chunk_size: int = 65536,
    mode: str = AWS_CHUNKED_SIGNED_PAYLOAD,
    seed_sig: str | None = None,
    k_sign: bytes | None = None,
    amz_date: str | None = None,
    scope: str | None = None,
    trailers: dict[str, str] | None = None,
) -> bytes:
    """Encode payload into any of the 3 AWS S3 ``aws-chunked`` streaming modes."""
    if chunk_size <= 0:
        raise ValueError("chunk_size must be > 0")
    if mode not in (
        AWS_CHUNKED_SIGNED_PAYLOAD,
        AWS_CHUNKED_SIGNED_TRAILER,
        AWS_CHUNKED_UNSIGNED_TRAILER,
    ):
        raise ValueError(f"Unsupported aws-chunked mode: {mode}")

    signed = mode in (AWS_CHUNKED_SIGNED_PAYLOAD, AWS_CHUNKED_SIGNED_TRAILER)
    if signed and (seed_sig is None or k_sign is None or amz_date is None or scope is None):
        raise ValueError("Signed aws-chunked mode requires seed_sig, k_sign, amz_date, and scope")

    out = bytearray()
    prev_sig = seed_sig or ""

    for offset in range(0, len(payload), chunk_size):
        chunk = payload[offset : offset + chunk_size]
        hex_len = format(len(chunk), "x").encode("ascii")
        if signed:
            assert k_sign is not None and amz_date is not None and scope is not None
            prev_sig = _sign_chunk(k_sign, amz_date, scope, prev_sig, chunk)
            out.extend(hex_len + b";chunk-signature=" + prev_sig.encode("ascii") + b"\r\n")
        else:
            out.extend(hex_len + b"\r\n")
        out.extend(chunk)
        out.extend(b"\r\n")

    # Final 0-length chunk
    if signed:
        assert k_sign is not None and amz_date is not None and scope is not None
        prev_sig = _sign_chunk(k_sign, amz_date, scope, prev_sig, b"")
        out.extend(b"0;chunk-signature=" + prev_sig.encode("ascii") + b"\r\n")
    else:
        out.extend(b"0\r\n")

    # Optional trailing headers
    if trailers and mode in (AWS_CHUNKED_SIGNED_TRAILER, AWS_CHUNKED_UNSIGNED_TRAILER):
        norm_trailers = {k.lower().strip(): _collapse_ws(v) for k, v in trailers.items()}
        for k in sorted(norm_trailers):
            out.extend(f"{k}:{norm_trailers[k]}\r\n".encode("utf-8"))
        if mode == AWS_CHUNKED_SIGNED_TRAILER:
            assert k_sign is not None and amz_date is not None and scope is not None
            t_sig = _sign_trailers(k_sign, amz_date, scope, prev_sig, norm_trailers)
            out.extend(f"x-amz-trailer-signature:{t_sig}\r\n".encode("ascii"))

    out.extend(b"\r\n")
    return bytes(out)


def decode_aws_chunked(
    framed: bytes,
    mode: str = AWS_CHUNKED_SIGNED_PAYLOAD,
    seed_sig: str | None = None,
    k_sign: bytes | None = None,
    amz_date: str | None = None,
    scope: str | None = None,
) -> tuple[bytes, dict[str, str]]:
    """Decode and cryptographically verify an ``aws-chunked`` body.

    Raises ``ValueError("SignatureDoesNotMatch")`` if any chunk or trailer signature
    is tampered or missing in signed modes.
    """
    if mode not in (
        AWS_CHUNKED_SIGNED_PAYLOAD,
        AWS_CHUNKED_SIGNED_TRAILER,
        AWS_CHUNKED_UNSIGNED_TRAILER,
    ):
        raise ValueError(f"Unsupported aws-chunked mode: {mode}")

    signed = mode in (AWS_CHUNKED_SIGNED_PAYLOAD, AWS_CHUNKED_SIGNED_TRAILER)
    if signed and (seed_sig is None or k_sign is None or amz_date is None or scope is None):
        raise ValueError("Signed aws-chunked decode requires seed_sig, k_sign, amz_date, and scope")

    pos = 0
    total = len(framed)
    decoded = bytearray()
    prev_sig = seed_sig or ""

    while True:
        crlf = framed.find(b"\r\n", pos)
        if crlf < 0:
            raise ValueError("Malformed aws-chunked frame: missing CRLF on chunk header")
        header_line = framed[pos:crlf].decode("ascii")
        pos = crlf + 2

        parts = header_line.split(";")
        try:
            chunk_len = int(parts[0].strip(), 16)
        except ValueError as exc:
            raise ValueError(f"Invalid aws-chunked length: {parts[0]!r}") from exc

        chunk_sig: str | None = None
        for ext in parts[1:]:
            if "=" in ext:
                ek, ev = ext.split("=", 1)
                if ek.strip() == "chunk-signature":
                    chunk_sig = ev.strip()

        if chunk_len == 0:
            if signed:
                assert k_sign is not None and amz_date is not None and scope is not None
                expected = _sign_chunk(k_sign, amz_date, scope, prev_sig, b"")
                if not chunk_sig or not hmac.compare_digest(chunk_sig, expected):
                    raise ValueError("SignatureDoesNotMatch")
                prev_sig = expected
            break

        if pos + chunk_len + 2 > total:
            raise ValueError("Truncated aws-chunked data block")
        chunk_data = framed[pos : pos + chunk_len]
        if framed[pos + chunk_len : pos + chunk_len + 2] != b"\r\n":
            raise ValueError("Missing trailing CRLF after aws-chunked data")
        pos += chunk_len + 2

        if signed:
            assert k_sign is not None and amz_date is not None and scope is not None
            expected = _sign_chunk(k_sign, amz_date, scope, prev_sig, chunk_data)
            if not chunk_sig or not hmac.compare_digest(chunk_sig, expected):
                raise ValueError("SignatureDoesNotMatch")
            prev_sig = expected

        decoded.extend(chunk_data)

    # Parse trailing headers until blank CRLF line
    trailers: dict[str, str] = {}
    trailer_sig: str | None = None
    while pos < total:
        crlf = framed.find(b"\r\n", pos)
        if crlf < 0:
            raise ValueError("Malformed aws-chunked trailers: missing terminating CRLF")
        line = framed[pos:crlf].decode("utf-8")
        pos = crlf + 2
        if line == "":
            break
        if ":" not in line:
            raise ValueError(f"Malformed trailer header: {line!r}")
        tk, tv = line.split(":", 1)
        lk = tk.lower().strip()
        lv = _collapse_ws(tv)
        if lk == "x-amz-trailer-signature":
            trailer_sig = lv
        else:
            trailers[lk] = lv

    if mode == AWS_CHUNKED_SIGNED_TRAILER and (trailers or trailer_sig is not None):
        assert k_sign is not None and amz_date is not None and scope is not None
        expected_tsig = _sign_trailers(k_sign, amz_date, scope, prev_sig, trailers)
        if not trailer_sig or not hmac.compare_digest(trailer_sig, expected_tsig):
            raise ValueError("SignatureDoesNotMatch")

    return bytes(decoded), trailers


# ---------------------------------------------------------------------------
# 3. Pure-Python RFC 8949 CBOR Encoder & Decoder
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class CborTag:
    """RFC 8949 CBOR semantic tag (major type 6), e.g. ``CborTag(1, epoch)``."""

    tag: int
    value: Any


def _cbor_write_head(out: bytearray, major: int, value: int) -> None:
    prefix = major << 5
    if value < 24:
        out.append(prefix | value)
    elif value < 0x100:
        out.append(prefix | 24)
        out.append(value)
    elif value < 0x10000:
        out.append(prefix | 25)
        out.extend(struct.pack(">H", value))
    elif value < 0x100000000:
        out.append(prefix | 26)
        out.extend(struct.pack(">I", value))
    elif value < 0x10000000000000000:
        out.append(prefix | 27)
        out.extend(struct.pack(">Q", value))
    else:
        raise ValueError(f"CBOR integer out of uint64 range: {value}")


def _cbor_encode_into(out: bytearray, obj: Any) -> None:
    if isinstance(obj, bool):
        out.append(0xF5 if obj else 0xF4)
    elif obj is None:
        out.append(0xF6)
    elif isinstance(obj, int):
        if obj >= 0:
            _cbor_write_head(out, 0, obj)
        else:
            _cbor_write_head(out, 1, -1 - obj)
    elif isinstance(obj, float):
        out.append(0xFB)
        out.extend(struct.pack(">d", obj))
    elif isinstance(obj, (bytes, bytearray, memoryview)):
        raw = bytes(obj)
        _cbor_write_head(out, 2, len(raw))
        out.extend(raw)
    elif isinstance(obj, str):
        raw = obj.encode("utf-8")
        _cbor_write_head(out, 3, len(raw))
        out.extend(raw)
    elif isinstance(obj, (list, tuple)):
        _cbor_write_head(out, 4, len(obj))
        for item in obj:
            _cbor_encode_into(out, item)
    elif isinstance(obj, dict):
        _cbor_write_head(out, 5, len(obj))
        for k, v in obj.items():
            _cbor_encode_into(out, k)
            _cbor_encode_into(out, v)
    elif isinstance(obj, CborTag):
        _cbor_write_head(out, 6, obj.tag)
        _cbor_encode_into(out, obj.value)
    else:
        raise TypeError(f"Unsupported CBOR type: {type(obj).__name__}")


def cbor_encode(obj: Any) -> bytes:
    """Encode Python value into RFC 8949 CBOR bytes."""
    buf = bytearray()
    _cbor_encode_into(buf, obj)
    return bytes(buf)


def _cbor_read_arg(data: bytes, pos: int, ai: int) -> tuple[int, int]:
    if ai < 24:
        return ai, pos
    if ai == 24:
        if pos + 1 > len(data):
            raise ValueError("Truncated CBOR 1-byte argument")
        return data[pos], pos + 1
    if ai == 25:
        if pos + 2 > len(data):
            raise ValueError("Truncated CBOR 2-byte argument")
        return struct.unpack_from(">H", data, pos)[0], pos + 2
    if ai == 26:
        if pos + 4 > len(data):
            raise ValueError("Truncated CBOR 4-byte argument")
        return struct.unpack_from(">I", data, pos)[0], pos + 4
    if ai == 27:
        if pos + 8 > len(data):
            raise ValueError("Truncated CBOR 8-byte argument")
        return struct.unpack_from(">Q", data, pos)[0], pos + 8
    raise ValueError(f"Invalid CBOR additional info: {ai}")


def _cbor_decode_item(data: bytes, pos: int) -> tuple[Any, int]:
    if pos >= len(data):
        raise ValueError("Unexpected end of CBOR input")
    initial = data[pos]
    pos += 1
    major = initial >> 5
    ai = initial & 0x1F

    if major == 0:
        val, pos = _cbor_read_arg(data, pos, ai)
        return val, pos
    if major == 1:
        val, pos = _cbor_read_arg(data, pos, ai)
        return -1 - val, pos
    if major == 2:
        if ai == 31:
            chunks = bytearray()
            while True:
                if pos >= len(data):
                    raise ValueError("Unterminated indefinite CBOR byte string")
                if data[pos] == 0xFF:
                    return bytes(chunks), pos + 1
                chunk, pos = _cbor_decode_item(data, pos)
                if not isinstance(chunk, bytes):
                    raise ValueError("Non-bytes chunk inside indefinite CBOR byte string")
                chunks.extend(chunk)
        length, pos = _cbor_read_arg(data, pos, ai)
        if pos + length > len(data):
            raise ValueError("Truncated CBOR byte string")
        return data[pos : pos + length], pos + length
    if major == 3:
        if ai == 31:
            parts: list[str] = []
            while True:
                if pos >= len(data):
                    raise ValueError("Unterminated indefinite CBOR text string")
                if data[pos] == 0xFF:
                    return "".join(parts), pos + 1
                chunk, pos = _cbor_decode_item(data, pos)
                if not isinstance(chunk, str):
                    raise ValueError("Non-str chunk inside indefinite CBOR text string")
                parts.append(chunk)
        length, pos = _cbor_read_arg(data, pos, ai)
        if pos + length > len(data):
            raise ValueError("Truncated CBOR text string")
        return data[pos : pos + length].decode("utf-8"), pos + length
    if major == 4:
        items: list[Any] = []
        if ai == 31:
            while True:
                if pos >= len(data):
                    raise ValueError("Unterminated indefinite CBOR array")
                if data[pos] == 0xFF:
                    return items, pos + 1
                item, pos = _cbor_decode_item(data, pos)
                items.append(item)
        length, pos = _cbor_read_arg(data, pos, ai)
        for _ in range(length):
            item, pos = _cbor_decode_item(data, pos)
            items.append(item)
        return items, pos
    if major == 5:
        mapping: dict[Any, Any] = {}
        if ai == 31:
            while True:
                if pos >= len(data):
                    raise ValueError("Unterminated indefinite CBOR map")
                if data[pos] == 0xFF:
                    return mapping, pos + 1
                k, pos = _cbor_decode_item(data, pos)
                v, pos = _cbor_decode_item(data, pos)
                mapping[k] = v
        length, pos = _cbor_read_arg(data, pos, ai)
        for _ in range(length):
            k, pos = _cbor_decode_item(data, pos)
            v, pos = _cbor_decode_item(data, pos)
            mapping[k] = v
        return mapping, pos
    if major == 6:
        tag_num, pos = _cbor_read_arg(data, pos, ai)
        inner, pos = _cbor_decode_item(data, pos)
        return CborTag(tag_num, inner), pos
    if major == 7:
        if ai == 20:
            return False, pos
        if ai == 21:
            return True, pos
        if ai == 22 or ai == 23:
            return None, pos
        if ai == 24:
            if pos + 1 > len(data):
                raise ValueError("Truncated CBOR simple value")
            return data[pos], pos + 1
        if ai == 25:
            if pos + 2 > len(data):
                raise ValueError("Truncated CBOR float16")
            return struct.unpack_from(">e", data, pos)[0], pos + 2
        if ai == 26:
            if pos + 4 > len(data):
                raise ValueError("Truncated CBOR float32")
            return struct.unpack_from(">f", data, pos)[0], pos + 4
        if ai == 27:
            if pos + 8 > len(data):
                raise ValueError("Truncated CBOR float64")
            return struct.unpack_from(">d", data, pos)[0], pos + 8
        raise ValueError(f"Unsupported CBOR major 7 additional info: {ai}")
    raise ValueError(f"Unsupported CBOR major type: {major}")


def cbor_decode(data: bytes) -> Any:
    """Decode RFC 8949 CBOR bytes into Python objects; rejects trailing garbage."""
    if not data:
        raise ValueError("Empty CBOR buffer")
    obj, pos = _cbor_decode_item(data, 0)
    if pos != len(data):
        raise ValueError(f"Trailing bytes after CBOR value: {len(data) - pos} bytes")
    return obj


# ---------------------------------------------------------------------------
# 4. AWS Binary EventStream (application/vnd.amazon.eventstream)
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class EventStreamTimestamp:
    """Typed wrapper for AWS EventStream header value type 8 (epoch ms)."""

    epoch_ms: int


def eventstream_encode(headers: dict[str, Any], payload: bytes) -> bytes:
    """Encode a single AWS Binary EventStream message frame with dual CRC-32s."""
    hdr_buf = bytearray()
    for name, val in headers.items():
        name_b = name.encode("utf-8")
        if len(name_b) > 255:
            raise ValueError(f"EventStream header name too long: {name}")
        hdr_buf.append(len(name_b))
        hdr_buf.extend(name_b)

        if isinstance(val, bool):
            hdr_buf.append(0 if val else 1)
        elif isinstance(val, EventStreamTimestamp):
            hdr_buf.append(8)
            hdr_buf.extend(struct.pack(">q", val.epoch_ms))
        elif isinstance(val, uuid.UUID):
            hdr_buf.append(9)
            hdr_buf.extend(val.bytes)
        elif isinstance(val, int):
            if -128 <= val <= 127:
                hdr_buf.append(2)
                hdr_buf.extend(struct.pack(">b", val))
            elif -32768 <= val <= 32767:
                hdr_buf.append(3)
                hdr_buf.extend(struct.pack(">h", val))
            elif -2147483648 <= val <= 2147483647:
                hdr_buf.append(4)
                hdr_buf.extend(struct.pack(">i", val))
            else:
                hdr_buf.append(5)
                hdr_buf.extend(struct.pack(">q", val))
        elif isinstance(val, (bytes, bytearray)):
            raw = bytes(val)
            hdr_buf.append(6)
            hdr_buf.extend(struct.pack(">H", len(raw)))
            hdr_buf.extend(raw)
        elif isinstance(val, str):
            raw = val.encode("utf-8")
            hdr_buf.append(7)
            hdr_buf.extend(struct.pack(">H", len(raw)))
            hdr_buf.extend(raw)
        else:
            raise TypeError(f"Unsupported EventStream header type for {name}: {type(val).__name__}")

    headers_bytes = bytes(hdr_buf)
    total_len = 12 + len(headers_bytes) + len(payload) + 4
    prelude = struct.pack(">II", total_len, len(headers_bytes))
    prelude_crc = struct.pack(">I", crc32_ieee(prelude))
    body_without_crc = prelude + prelude_crc + headers_bytes + payload
    msg_crc = struct.pack(">I", crc32_ieee(body_without_crc))
    return body_without_crc + msg_crc


def eventstream_decode(buf: bytes) -> list[tuple[dict[str, Any], bytes]]:
    """Decode one or more AWS Binary EventStream frames; verifies both CRC-32s."""
    frames: list[tuple[dict[str, Any], bytes]] = []
    pos = 0
    total_buf = len(buf)

    while pos < total_buf:
        if pos + 16 > total_buf:
            raise ValueError("Truncated EventStream frame (shorter than 16-byte minimum)")
        prelude = buf[pos : pos + 8]
        total_len, headers_len = struct.unpack(">II", prelude)
        expected_prelude_crc = struct.unpack_from(">I", buf, pos + 8)[0]
        actual_prelude_crc = crc32_ieee(prelude)
        if actual_prelude_crc != expected_prelude_crc:
            raise ValueError(
                f"EventStream prelude CRC32 mismatch: got {actual_prelude_crc:#x}, "
                f"expected {expected_prelude_crc:#x}"
            )
        if total_len < 16 or pos + total_len > total_buf:
            raise ValueError(f"Invalid or truncated EventStream total_len={total_len}")
        if 12 + headers_len + 4 > total_len:
            raise ValueError("EventStream headers_len exceeds frame bounds")

        frame = buf[pos : pos + total_len]
        expected_msg_crc = struct.unpack_from(">I", frame, total_len - 4)[0]
        actual_msg_crc = crc32_ieee(frame[:-4])
        if actual_msg_crc != expected_msg_crc:
            raise ValueError(
                f"EventStream message CRC32 mismatch: got {actual_msg_crc:#x}, "
                f"expected {expected_msg_crc:#x}"
            )

        # Decode headers
        hpos = 12
        hend = 12 + headers_len
        headers: dict[str, Any] = {}
        while hpos < hend:
            name_len = frame[hpos]
            hpos += 1
            name = frame[hpos : hpos + name_len].decode("utf-8")
            hpos += name_len
            vtype = frame[hpos]
            hpos += 1

            if vtype == 0:
                val: Any = True
            elif vtype == 1:
                val = False
            elif vtype == 2:
                val = struct.unpack_from(">b", frame, hpos)[0]
                hpos += 1
            elif vtype == 3:
                val = struct.unpack_from(">h", frame, hpos)[0]
                hpos += 2
            elif vtype == 4:
                val = struct.unpack_from(">i", frame, hpos)[0]
                hpos += 4
            elif vtype == 5:
                val = struct.unpack_from(">q", frame, hpos)[0]
                hpos += 8
            elif vtype == 6:
                blen = struct.unpack_from(">H", frame, hpos)[0]
                hpos += 2
                val = frame[hpos : hpos + blen]
                hpos += blen
            elif vtype == 7:
                slen = struct.unpack_from(">H", frame, hpos)[0]
                hpos += 2
                val = frame[hpos : hpos + slen].decode("utf-8")
                hpos += slen
            elif vtype == 8:
                val = EventStreamTimestamp(struct.unpack_from(">q", frame, hpos)[0])
                hpos += 8
            elif vtype == 9:
                val = uuid.UUID(bytes=frame[hpos : hpos + 16])
                hpos += 16
            else:
                raise ValueError(f"Unknown EventStream header value type: {vtype}")
            headers[name] = val

        payload = frame[hend : total_len - 4]
        frames.append((headers, payload))
        pos += total_len

    return frames


# ---------------------------------------------------------------------------
# 5. Domain-Specific Codecs (.NET Guid, SQS MD5, EventBridge, KMS JCS, SSE, OData)
# ---------------------------------------------------------------------------

def dotnet_guid_encode(value: str | uuid.UUID) -> bytes:
    """Encode a UUID into .NET mixed-endian 16-byte ``Guid`` layout (LE4+LE2+LE2+BE8)."""
    u = value if isinstance(value, uuid.UUID) else uuid.UUID(str(value))
    return u.bytes_le


def dotnet_guid_decode(raw: bytes) -> str:
    """Decode a 16-byte .NET mixed-endian ``Guid`` into canonical lowercase UUID string."""
    if len(raw) != 16:
        raise ValueError(f".NET Guid must be exactly 16 bytes, got {len(raw)}")
    return str(uuid.UUID(bytes_le=raw))


def sqs_md5_body(body: str) -> str:
    """Lowercase hex MD5 of UTF-8 SQS message body."""
    return hashlib.md5(body.encode("utf-8")).hexdigest()


def sqs_md5_attributes(attrs: dict[str, dict[str, Any]] | None) -> str | None:
    """Compute canonical AWS SQS ``MD5OfMessageAttributes``.

    Excludes internal bridge/Pub/Sub/CloudEvents attributes (``_bridge_*``,
    ``ce-actorsubject``, ``googclient_*``, ``x-bridge-*``, ``_t.*``, ``_sqs_*``,
    ``_dedup_id``). Returns ``None`` when no user attributes remain.
    """
    if not attrs:
        return None
    filtered: dict[str, dict[str, Any]] = {}
    for k, v in attrs.items():
        if k in SQS_INTERNAL_ATTR_EXACT or any(k.startswith(p) for p in SQS_INTERNAL_ATTR_PREFIXES):
            continue
        filtered[k] = v
    if not filtered:
        return None

    h = hashlib.md5()
    for name in sorted(filtered.keys(), key=lambda s: s.encode("utf-8")):
        entry = filtered[name]
        dtype = str(entry["DataType"])
        name_b = name.encode("utf-8")
        dtype_b = dtype.encode("utf-8")
        h.update(struct.pack(">I", len(name_b)) + name_b)
        h.update(struct.pack(">I", len(dtype_b)) + dtype_b)
        if dtype.startswith("Binary"):
            raw_val = entry["BinaryValue"]
            val_b = base64.b64decode(raw_val) if isinstance(raw_val, str) else bytes(raw_val)
            h.update(b"\x02" + struct.pack(">I", len(val_b)) + val_b)
        else:
            val_b = str(entry["StringValue"]).encode("utf-8")
            h.update(b"\x01" + struct.pack(">I", len(val_b)) + val_b)
    return h.hexdigest()


def eventbridge_entry_size(entry: dict[str, Any]) -> int:
    """Exact AWS EventBridge PutEvents entry size formula (+14 when Time is set)."""
    size = 14 if entry.get("Time") is not None else 0
    for field in ("Source", "DetailType", "Detail", "TraceHeader"):
        val = entry.get(field)
        if val:
            size += len(str(val).encode("utf-8"))
    for res in entry.get("Resources") or []:
        if res:
            size += len(str(res).encode("utf-8"))
    return size


def eventbridge_batch_size(entries: list[dict[str, Any]]) -> int:
    """Total EventBridge batch size in bytes (AWS limit: 262,144 bytes)."""
    return sum(eventbridge_entry_size(e) for e in entries)


def kms_canonical_aad(context: dict[str, str] | None) -> bytes:
    """RFC 8785 (JCS) canonical JSON bytes for KMS ``EncryptionContext`` AAD."""
    if not context:
        return b""
    ordered = {k: str(context[k]) for k in sorted(context.keys(), key=lambda s: s.encode("utf-8"))}
    return json.dumps(ordered, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def parse_sse_stream(raw: str) -> tuple[list[dict[str, Any]], bool]:
    """Parse an Azure OpenAI Server-Sent Events (``text/event-stream``) payload.

    Returns ``(parsed_json_events, saw_done_sentinel)``.
    """
    events: list[dict[str, Any]] = []
    saw_done = False
    data_lines: list[str] = []

    def _flush() -> None:
        nonlocal saw_done
        if not data_lines:
            return
        payload = "\n".join(data_lines).strip()
        data_lines.clear()
        if payload == "[DONE]":
            saw_done = True
            return
        if payload:
            events.append(json.loads(payload))

    for line in raw.replace("\r\n", "\n").split("\n"):
        if line == "":
            _flush()
        elif line.startswith(":"):
            continue
        elif line.startswith("data:"):
            val = line[5:]
            if val.startswith(" "):
                val = val[1:]
            data_lines.append(val)
    _flush()
    return events, saw_done


def odata_batch_encode(
    sub_requests: list[dict[str, Any]],
    boundary: str = "batch_e2e_001",
    changeset_boundary: str = "changeset_e2e_001",
) -> tuple[str, bytes]:
    """Encode Azure Table ``POST /$batch`` RFC 2046 ``multipart/mixed`` changeset.

    Each sub_request dict accepts ``method``, ``url``, optional ``headers`` dict,
    and optional ``body`` (dict or str/bytes).
    Returns ``(content_type_header, body_bytes)``.
    """
    cs_parts: list[bytes] = []
    for idx, req in enumerate(sub_requests, start=1):
        method = req["method"].upper()
        url = req["url"]
        req_headers = dict(req.get("headers") or {})
        raw_body = req.get("body", b"")
        if isinstance(raw_body, dict):
            body_b = json.dumps(raw_body, separators=(",", ":")).encode("utf-8")
            req_headers.setdefault("Content-Type", "application/json")
        elif isinstance(raw_body, str):
            body_b = raw_body.encode("utf-8")
        else:
            body_b = bytes(raw_body)
        req_headers.setdefault("Accept", "application/json;odata=minimalmetadata")
        req_headers.setdefault("Content-Length", str(len(body_b)))

        inner = bytearray()
        inner.extend(f"--{changeset_boundary}\r\n".encode("ascii"))
        inner.extend(b"Content-Type: application/http\r\n")
        inner.extend(b"Content-Transfer-Encoding: binary\r\n")
        inner.extend(f"Content-ID: {idx}\r\n\r\n".encode("ascii"))
        inner.extend(f"{method} {url} HTTP/1.1\r\n".encode("utf-8"))
        for hk, hv in req_headers.items():
            inner.extend(f"{hk}: {hv}\r\n".encode("utf-8"))
        inner.extend(b"\r\n")
        inner.extend(body_b)
        inner.extend(b"\r\n")
        cs_parts.append(bytes(inner))

    changeset_blob = b"".join(cs_parts) + f"--{changeset_boundary}--\r\n".encode("ascii")

    outer = bytearray()
    outer.extend(f"--{boundary}\r\n".encode("ascii"))
    outer.extend(
        f"Content-Type: multipart/mixed; boundary={changeset_boundary}\r\n\r\n".encode("ascii")
    )
    outer.extend(changeset_blob)
    outer.extend(f"--{boundary}--\r\n".encode("ascii"))

    return f"multipart/mixed; boundary={boundary}", bytes(outer)


def odata_batch_decode(content_type: str, body: bytes) -> list[dict[str, Any]]:
    """Decode Azure Table ``/$batch`` multipart response into inner HTTP status/headers/body."""
    m = re.search(r'boundary="?([^";\s]+)"?', content_type, flags=re.IGNORECASE)
    if not m:
        raise ValueError(f"Missing multipart boundary in Content-Type: {content_type!r}")
    boundary = m.group(1).encode("ascii")

    def _extract_http_parts(blob: bytes, bnd: bytes) -> list[dict[str, Any]]:
        results: list[dict[str, Any]] = []
        delim = b"--" + bnd
        for chunk in blob.split(delim)[1:]:
            if chunk.startswith(b"--"):
                break
            chunk = chunk.lstrip(b"\r\n")
            if not chunk:
                continue
            sep = chunk.find(b"\r\n\r\n")
            if sep < 0:
                continue
            part_hdr_txt = chunk[:sep].decode("utf-8", errors="replace")
            part_body = chunk[sep + 4 :]
            if part_body.endswith(b"\r\n"):
                part_body = part_body[:-2]

            nested = re.search(
                r'content-type:\s*multipart/mixed;\s*boundary="?([^";\r\n]+)"?',
                part_hdr_txt,
                flags=re.IGNORECASE,
            )
            if nested:
                results.extend(_extract_http_parts(part_body, nested.group(1).encode("ascii")))
                continue

            if "application/http" in part_hdr_txt.lower():
                http_sep = part_body.find(b"\r\n\r\n")
                head = part_body[:http_sep] if http_sep >= 0 else part_body
                resp_body = part_body[http_sep + 4 :] if http_sep >= 0 else b""
                lines = head.decode("utf-8", errors="replace").split("\r\n")
                if not lines:
                    continue
                status_match = re.match(r"HTTP/\d\.\d\s+(\d{3})", lines[0])
                status = int(status_match.group(1)) if status_match else 0
                hdrs: dict[str, str] = {}
                for hl in lines[1:]:
                    if ":" in hl:
                        hk, hv = hl.split(":", 1)
                        hdrs[hk.lower().strip()] = hv.strip()
                results.append({"status": status, "headers": hdrs, "body": resp_body})
        return results

    return _extract_http_parts(body, boundary)


# ---------------------------------------------------------------------------
# 6. AMQP 1.0 Framing & RFC 6455 WebSocket (AMQPWSB10) Helpers
# ---------------------------------------------------------------------------

def amqp_protocol_header(sasl: bool = False) -> bytes:
    """Return 8-byte AMQP 1.0 protocol header (core or SASL)."""
    return AMQP_SASL_HEADER if sasl else AMQP_PROTO_HEADER


def _amqp_encode_value(val: Any) -> bytes:
    if val is None:
        return b"\x40"
    if isinstance(val, bool):
        return b"\x41" if val else b"\x42"
    if isinstance(val, int):
        if 0 <= val <= 255:
            return bytes([0x52, val])
        if 0 <= val <= 0xFFFFFFFF:
            return b"\x70" + struct.pack(">I", val)
        return b"\x80" + struct.pack(">Q", val & 0xFFFFFFFFFFFFFFFF)
    if isinstance(val, bytes):
        if len(val) <= 255:
            return bytes([0xA0, len(val)]) + val
        return b"\xB0" + struct.pack(">I", len(val)) + val
    if isinstance(val, str):
        raw = val.encode("utf-8")
        if len(raw) <= 255:
            return bytes([0xA1, len(raw)]) + raw
        return b"\xB1" + struct.pack(">I", len(raw)) + raw
    if isinstance(val, tuple) and len(val) == 2 and val[0] == "symbol":
        raw = str(val[1]).encode("ascii")
        if len(raw) <= 255:
            return bytes([0xA3, len(raw)]) + raw
        return b"\xB3" + struct.pack(">I", len(raw)) + raw
    if isinstance(val, list):
        encoded_items = b"".join(_amqp_encode_value(x) for x in val)
        return b"\xD0" + struct.pack(">II", len(encoded_items) + 4, len(val)) + encoded_items
    if isinstance(val, dict):
        encoded_pairs = bytearray()
        for k, v in val.items():
            encoded_pairs.extend(_amqp_encode_value(k))
            encoded_pairs.extend(_amqp_encode_value(v))
        return b"\xD1" + struct.pack(">II", len(encoded_pairs) + 4, len(val) * 2) + bytes(encoded_pairs)
    raise TypeError(f"Unsupported AMQP primitive: {type(val).__name__}")


def _amqp_decode_value(buf: bytes, pos: int) -> tuple[Any, int]:
    if pos >= len(buf):
        raise ValueError("Truncated AMQP value")
    code = buf[pos]
    pos += 1
    if code == 0x00:
        desc, pos = _amqp_decode_value(buf, pos)
        val, pos = _amqp_decode_value(buf, pos)
        return ("described", desc, val), pos
    if code == 0x40:
        return None, pos
    if code == 0x41:
        return True, pos
    if code == 0x42:
        return False, pos
    if code == 0x43:
        return 0, pos
    if code == 0x44:
        return 0, pos
    if code == 0x45:
        return [], pos
    if code == 0x50:
        return buf[pos], pos + 1
    if code == 0x52 or code == 0x53:
        return buf[pos], pos + 1
    if code == 0x60:
        return struct.unpack_from(">H", buf, pos)[0], pos + 2
    if code == 0x70:
        return struct.unpack_from(">I", buf, pos)[0], pos + 4
    if code == 0x80 or code == 0x83:
        return struct.unpack_from(">Q", buf, pos)[0], pos + 8
    if code == 0xA0:
        ln = buf[pos]
        return buf[pos + 1 : pos + 1 + ln], pos + 1 + ln
    if code == 0xB0:
        ln = struct.unpack_from(">I", buf, pos)[0]
        return buf[pos + 4 : pos + 4 + ln], pos + 4 + ln
    if code == 0xA1:
        ln = buf[pos]
        return buf[pos + 1 : pos + 1 + ln].decode("utf-8"), pos + 1 + ln
    if code == 0xB1:
        ln = struct.unpack_from(">I", buf, pos)[0]
        return buf[pos + 4 : pos + 4 + ln].decode("utf-8"), pos + 4 + ln
    if code == 0xA3:
        ln = buf[pos]
        return buf[pos + 1 : pos + 1 + ln].decode("ascii"), pos + 1 + ln
    if code == 0xB3:
        ln = struct.unpack_from(">I", buf, pos)[0]
        return buf[pos + 4 : pos + 4 + ln].decode("ascii"), pos + 4 + ln
    if code == 0xC0:
        _sz, count = buf[pos], buf[pos + 1]
        pos += 2
        items: list[Any] = []
        for _ in range(count):
            item, pos = _amqp_decode_value(buf, pos)
            items.append(item)
        return items, pos
    if code == 0xD0:
        _sz, count = struct.unpack_from(">II", buf, pos)
        pos += 8
        items = []
        for _ in range(count):
            item, pos = _amqp_decode_value(buf, pos)
            items.append(item)
        return items, pos
    if code == 0xC1:
        _sz, count = buf[pos], buf[pos + 1]
        pos += 2
        d: dict[Any, Any] = {}
        for _ in range(count // 2):
            k, pos = _amqp_decode_value(buf, pos)
            v, pos = _amqp_decode_value(buf, pos)
            d[k] = v
        return d, pos
    if code == 0xD1:
        _sz, count = struct.unpack_from(">II", buf, pos)
        pos += 8
        d = {}
        for _ in range(count // 2):
            k, pos = _amqp_decode_value(buf, pos)
            v, pos = _amqp_decode_value(buf, pos)
            d[k] = v
        return d, pos
    raise ValueError(f"Unsupported AMQP type code: {code:#x}")


def amqp_encode_frame(
    descriptor: int,
    fields: list[Any],
    channel: int = 0,
    payload: bytes = b"",
    frame_type: int = 0,
) -> bytes:
    """Encode an AMQP 1.0 performative frame (8-byte header + described list + payload)."""
    described = b"\x00\x53" + bytes([descriptor & 0xFF]) + _amqp_encode_value(fields)
    body = described + payload
    size = 8 + len(body)
    return struct.pack(">IBBH", size, 2, frame_type, channel) + body


def amqp_decode_frame(buf: bytes) -> dict[str, Any]:
    """Decode a single AMQP 1.0 frame into ``size``, ``doff``, ``type``, ``channel``, ``descriptor``, ``fields``, ``payload``."""
    if len(buf) < 8:
        raise ValueError("Truncated AMQP frame header")
    size, doff, ftype, channel = struct.unpack_from(">IBBH", buf, 0)
    if size < 8 or size > len(buf):
        raise ValueError(f"Invalid AMQP frame size={size} for buffer len={len(buf)}")
    body_start = doff * 4
    body = buf[body_start:size]
    if not body:
        return {
            "size": size,
            "doff": doff,
            "type": ftype,
            "channel": channel,
            "descriptor": None,
            "fields": [],
            "payload": b"",
        }
    described, next_pos = _amqp_decode_value(body, 0)
    if not (isinstance(described, tuple) and len(described) == 3 and described[0] == "described"):
        raise ValueError("Expected AMQP described performative")
    return {
        "size": size,
        "doff": doff,
        "type": ftype,
        "channel": channel,
        "descriptor": described[1],
        "fields": described[2],
        "payload": body[next_pos:],
    }


def ws_accept_key(client_key: str) -> str:
    """Compute RFC 6455 ``Sec-WebSocket-Accept`` header value."""
    digest = hashlib.sha1((client_key + WS_RFC6455_GUID).encode("ascii")).digest()
    return base64.b64encode(digest).decode("ascii")


def ws_encode_frame(payload: bytes, opcode: int = 0x02, masked: bool = True) -> bytes:
    """Encode a single RFC 6455 WebSocket frame (default binary opcode 0x02, client-masked)."""
    out = bytearray()
    out.append(0x80 | (opcode & 0x0F))
    length = len(payload)
    mask_bit = 0x80 if masked else 0x00
    if length < 126:
        out.append(mask_bit | length)
    elif length < 65536:
        out.append(mask_bit | 126)
        out.extend(struct.pack(">H", length))
    else:
        out.append(mask_bit | 127)
        out.extend(struct.pack(">Q", length))
    if masked:
        mask = os.urandom(4)
        out.extend(mask)
        out.extend(bytes(b ^ mask[i & 3] for i, b in enumerate(payload)))
    else:
        out.extend(payload)
    return bytes(out)


def _recv_exact(sock: socket.socket, n: int) -> bytes:
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise EOFError(f"Socket closed after {len(buf)}/{n} bytes")
        buf.extend(chunk)
    return bytes(buf)


def ws_decode_frame(sock: socket.socket) -> tuple[int, bytes]:
    """Read and decode a single RFC 6455 WebSocket frame from a connected socket."""
    hdr = _recv_exact(sock, 2)
    opcode = hdr[0] & 0x0F
    masked = bool(hdr[1] & 0x80)
    length = hdr[1] & 0x7F
    if length == 126:
        length = struct.unpack(">H", _recv_exact(sock, 2))[0]
    elif length == 127:
        length = struct.unpack(">Q", _recv_exact(sock, 8))[0]
    mask = _recv_exact(sock, 4) if masked else b""
    payload = _recv_exact(sock, length) if length else b""
    if masked:
        payload = bytes(b ^ mask[i & 3] for i, b in enumerate(payload))
    return opcode, payload


def amqp_ws_handshake(
    host: str,
    port: int,
    path: str = "/$servicebus/websocket",
    subprotocol: str = AMQP_WS_SUBPROTOCOL,
    extra_headers: dict[str, str] | None = None,
    timeout: float = 5.0,
) -> tuple[socket.socket, int, dict[str, str]]:
    """Perform an RFC 6455 HTTP WebSocket upgrade handshake for ``AMQPWSB10``.

    Returns ``(connected_socket, http_status, lowercased_headers)``.
    Validates ``Sec-WebSocket-Accept`` when status is ``101``.
    Caller is responsible for closing the returned socket.
    """
    client_key = base64.b64encode(os.urandom(16)).decode("ascii")
    sock = socket.create_connection((host, port), timeout=timeout)
    sock.settimeout(timeout)
    try:
        hdrs = {
            "Host": f"{host}:{port}",
            "Upgrade": "websocket",
            "Connection": "Upgrade",
            "Sec-WebSocket-Key": client_key,
            "Sec-WebSocket-Version": "13",
            "Sec-WebSocket-Protocol": subprotocol,
        }
        if extra_headers:
            hdrs.update(extra_headers)
        lines = [f"GET {path} HTTP/1.1"] + [f"{k}: {v}" for k, v in hdrs.items()] + ["", ""]
        sock.sendall("\r\n".join(lines).encode("ascii"))

        raw = bytearray()
        while b"\r\n\r\n" not in raw:
            chunk = sock.recv(4096)
            if not chunk:
                raise EOFError("Connection closed during WebSocket handshake")
            raw.extend(chunk)
            if len(raw) > 65536:
                raise ValueError("WebSocket handshake header exceeded 64 KiB")
        head = bytes(raw[: raw.index(b"\r\n\r\n")]).decode("ascii", errors="replace")
        head_lines = head.split("\r\n")
        m = re.match(r"HTTP/\d\.\d\s+(\d{3})", head_lines[0])
        status = int(m.group(1)) if m else 0
        resp_hdrs: dict[str, str] = {}
        for line in head_lines[1:]:
            if ":" in line:
                k, v = line.split(":", 1)
                resp_hdrs[k.lower().strip()] = v.strip()
        if status == 101:
            expected_accept = ws_accept_key(client_key)
            actual_accept = resp_hdrs.get("sec-websocket-accept", "")
            if actual_accept != expected_accept:
                raise ValueError(
                    f"Invalid Sec-WebSocket-Accept: got {actual_accept!r}, expected {expected_accept!r}"
                )
        return sock, status, resp_hdrs
    except Exception:
        sock.close()
        raise


# ---------------------------------------------------------------------------
# 7. Trace Context & Synthetic Test JWT Helpers
# ---------------------------------------------------------------------------

def xray_to_w3c_trace_id(xray_header: str) -> str:
    """Convert AWS X-Ray ``Root=1-<8hex>-<24hex>`` header into 32-hex W3C trace ID."""
    m = re.search(r"Root=1-([0-9a-fA-F]{8})-([0-9a-fA-F]{24})", xray_header)
    if not m:
        raise ValueError(f"Invalid X-Amzn-Trace-Id header: {xray_header!r}")
    return (m.group(1) + m.group(2)).lower()


def diagnostic_id_to_w3c_trace_id(diagnostic_id: str) -> str:
    """Convert Azure ``Diagnostic-Id: |<32hex>.<spanId>.`` into 32-hex W3C trace ID."""
    m = re.search(r"\|([0-9a-fA-F]{32})\.", diagnostic_id)
    if not m:
        raise ValueError(f"Invalid Azure Diagnostic-Id header: {diagnostic_id!r}")
    return m.group(1).lower()


def _b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def make_test_jwt(
    claims: dict[str, Any],
    *,
    kid: str = "e2e-test-key",
    alg: str = "HS256",
    secret: bytes = b"e2e-test-hmac-secret",
) -> str:
    """Build a compact JWS/JWT for opaque-box auth boundary testing."""
    header: dict[str, Any] = {"alg": alg, "typ": "JWT"}
    if kid:
        header["kid"] = kid
    h_b64 = _b64url(json.dumps(header, separators=(",", ":")).encode("utf-8"))
    p_b64 = _b64url(json.dumps(claims, separators=(",", ":")).encode("utf-8"))
    signing_input = f"{h_b64}.{p_b64}".encode("ascii")
    if alg == "none":
        return f"{h_b64}.{p_b64}."
    if alg == "HS256":
        sig = hmac.new(secret, signing_input, hashlib.sha256).digest()
        return f"{h_b64}.{p_b64}.{_b64url(sig)}"
    # Deterministic placeholder signature bytes for negative RS256/unknown-kid probes
    sig = hashlib.sha256(signing_input + secret).digest()
    return f"{h_b64}.{p_b64}.{_b64url(sig)}"
