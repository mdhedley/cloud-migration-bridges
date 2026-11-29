"""KPL AggregatedRecord (0xF3899AC2 + protobuf + 16-byte MD5) codec."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass

from .exceptions import InvalidArgumentException

KPL_MAGIC = b"\xf3\x89\x9a\xc2"


@dataclass(frozen=True, slots=True)
class KPLInnerRecord:
    partition_key: str
    data: bytes
    explicit_hash_key: str = ""


def is_kpl_aggregated(raw: bytes) -> bool:
    return raw.startswith(KPL_MAGIC)


def _read_varint(buf: bytes, pos: int) -> tuple[int, int]:
    result = 0
    shift = 0
    while pos < len(buf):
        b = buf[pos]
        pos += 1
        result |= (b & 0x7F) << shift
        if not (b & 0x80):
            return result, pos
        shift += 7
        if shift > 63:
            raise InvalidArgumentException("KPL protobuf varint overflow")
    raise InvalidArgumentException("KPL protobuf truncated varint")


def _skip_field(buf: bytes, pos: int, wire_type: int) -> int:
    if wire_type == 0:
        _, pos = _read_varint(buf, pos)
        return pos
    if wire_type == 1:
        if pos + 8 > len(buf):
            raise InvalidArgumentException("KPL protobuf truncated 64-bit field")
        return pos + 8
    if wire_type == 2:
        length, pos = _read_varint(buf, pos)
        if pos + length > len(buf):
            raise InvalidArgumentException("KPL protobuf truncated length-delimited field")
        return pos + length
    if wire_type == 5:
        if pos + 4 > len(buf):
            raise InvalidArgumentException("KPL protobuf truncated 32-bit field")
        return pos + 4
    raise InvalidArgumentException(f"KPL protobuf unsupported wire type {wire_type}")


def _encode_varint(n: int) -> bytes:
    out = bytearray()
    val = n
    while True:
        b = val & 0x7F
        val >>= 7
        if val:
            out.append(b | 0x80)
        else:
            out.append(b)
            break
    return bytes(out)


def _encode_len_field(field_num: int, data: bytes) -> bytes:
    return _encode_varint((field_num << 3) | 2) + _encode_varint(len(data)) + data


def encode_kpl_aggregated(records: list[tuple[str, bytes]]) -> bytes:
    """Encode (partition_key, data) pairs as a valid KPL AggregatedRecord frame."""
    pk_table: list[str] = []
    pk_index: dict[str, int] = {}
    proto = bytearray()
    for pk, _ in records:
        if pk not in pk_index:
            pk_index[pk] = len(pk_table)
            pk_table.append(pk)
            proto.extend(_encode_len_field(1, pk.encode("utf-8")))
    for pk, data in records:
        inner = bytearray()
        inner.extend(_encode_varint((1 << 3) | 0))
        inner.extend(_encode_varint(pk_index[pk]))
        inner.extend(_encode_len_field(3, data))
        proto.extend(_encode_len_field(3, bytes(inner)))
    proto_bytes = bytes(proto)
    return KPL_MAGIC + proto_bytes + hashlib.md5(proto_bytes).digest()


def deaggregate_kpl(raw: bytes) -> list[KPLInnerRecord]:
    """Validate magic, length > 20, MD5 trailer, and protobuf kpl.AggregatedRecord."""
    if not is_kpl_aggregated(raw):
        raise InvalidArgumentException("Not a KPL aggregated record")
    if len(raw) <= 20:
        raise InvalidArgumentException("KPL aggregated record too short")

    proto = raw[4:-16]
    trailer = raw[-16:]
    if hashlib.md5(proto).digest() != trailer:
        raise InvalidArgumentException("KPL aggregated record MD5 checksum mismatch")

    pk_table: list[str] = []
    ehk_table: list[str] = []
    raw_records: list[bytes] = []

    pos = 0
    while pos < len(proto):
        tag, pos = _read_varint(proto, pos)
        field_num = tag >> 3
        wire_type = tag & 0x07
        if field_num == 1:
            if wire_type != 2:
                raise InvalidArgumentException("KPL partition_key_table invalid wire type")
            length, pos = _read_varint(proto, pos)
            if pos + length > len(proto):
                raise InvalidArgumentException("KPL partition_key_table truncated")
            try:
                pk_table.append(proto[pos : pos + length].decode("utf-8"))
            except UnicodeDecodeError as exc:
                raise InvalidArgumentException("KPL partition_key_table invalid UTF-8") from exc
            pos += length
        elif field_num == 2:
            if wire_type != 2:
                raise InvalidArgumentException("KPL explicit_hash_key_table invalid wire type")
            length, pos = _read_varint(proto, pos)
            if pos + length > len(proto):
                raise InvalidArgumentException("KPL explicit_hash_key_table truncated")
            try:
                ehk_table.append(proto[pos : pos + length].decode("utf-8"))
            except UnicodeDecodeError as exc:
                raise InvalidArgumentException("KPL explicit_hash_key_table invalid UTF-8") from exc
            pos += length
        elif field_num == 3:
            if wire_type != 2:
                raise InvalidArgumentException("KPL records invalid wire type")
            length, pos = _read_varint(proto, pos)
            if pos + length > len(proto):
                raise InvalidArgumentException("KPL inner record truncated")
            raw_records.append(proto[pos : pos + length])
            pos += length
        else:
            pos = _skip_field(proto, pos, wire_type)

    if not raw_records:
        raise InvalidArgumentException("KPL AggregatedRecord contains zero records")

    out: list[KPLInnerRecord] = []
    for rec in raw_records:
        rpos = 0
        pk_idx: int | None = None
        ehk_idx: int | None = None
        data = b""
        while rpos < len(rec):
            rtag, rpos = _read_varint(rec, rpos)
            fnum = rtag >> 3
            wtype = rtag & 0x07
            if fnum == 1:
                if wtype != 0:
                    raise InvalidArgumentException("KPL inner partition_key_index invalid wire type")
                pk_idx, rpos = _read_varint(rec, rpos)
            elif fnum == 2:
                if wtype != 0:
                    raise InvalidArgumentException("KPL inner explicit_hash_key_index invalid wire type")
                ehk_idx, rpos = _read_varint(rec, rpos)
            elif fnum == 3:
                if wtype != 2:
                    raise InvalidArgumentException("KPL inner data invalid wire type")
                dlen, rpos = _read_varint(rec, rpos)
                if rpos + dlen > len(rec):
                    raise InvalidArgumentException("KPL inner data truncated")
                data = rec[rpos : rpos + dlen]
                rpos += dlen
            else:
                rpos = _skip_field(rec, rpos, wtype)

        if pk_idx is None or pk_idx >= len(pk_table):
            raise InvalidArgumentException("KPL partition_key_index out of range")
        pk = pk_table[pk_idx]
        if not pk:
            raise InvalidArgumentException("KPL inner PartitionKey must be non-empty")
        ehk = ""
        if ehk_idx is not None:
            if ehk_idx >= len(ehk_table):
                raise InvalidArgumentException("KPL explicit_hash_key_index out of range")
            ehk = ehk_table[ehk_idx]
        out.append(KPLInnerRecord(partition_key=pk, data=data, explicit_hash_key=ehk))

    return out
