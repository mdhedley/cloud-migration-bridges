import { createHash } from "node:crypto";
import { InvalidArgumentException } from "./errors.js";

export const KPL_MAGIC = Buffer.from([0xf3, 0x89, 0x9a, 0xc2]);

export interface KplInnerRecord {
  readonly partitionKey: string;
  readonly data: Buffer;
  readonly explicitHashKey?: string;
}

export function isKplAggregated(raw: Uint8Array): boolean {
  return raw.byteLength >= 4 && Buffer.compare(Buffer.from(raw.subarray(0, 4)), KPL_MAGIC) === 0;
}

function readVarint(buf: Buffer, pos: number): [number, number] {
  let result = 0n;
  let shift = 0n;
  let p = pos;
  while (p < buf.length) {
    const b = BigInt(buf[p]!);
    p += 1;
    result |= (b & 0x7fn) << shift;
    if ((b & 0x80n) === 0n) {
      return [Number(result), p];
    }
    shift += 7n;
    if (shift > 63n) {
      throw new InvalidArgumentException("KPL protobuf varint overflow");
    }
  }
  throw new InvalidArgumentException("KPL protobuf truncated varint");
}

function skipField(buf: Buffer, pos: number, wireType: number): number {
  if (wireType === 0) {
    const [, next] = readVarint(buf, pos);
    return next;
  }
  if (wireType === 1) {
    if (pos + 8 > buf.length) throw new InvalidArgumentException("KPL protobuf truncated 64-bit field");
    return pos + 8;
  }
  if (wireType === 2) {
    const [len, next] = readVarint(buf, pos);
    if (next + len > buf.length) throw new InvalidArgumentException("KPL protobuf truncated bytes field");
    return next + len;
  }
  if (wireType === 5) {
    if (pos + 4 > buf.length) throw new InvalidArgumentException("KPL protobuf truncated 32-bit field");
    return pos + 4;
  }
  throw new InvalidArgumentException(`KPL protobuf unsupported wire type ${wireType}`);
}

function encodeVarint(n: number): Buffer {
  const bytes: number[] = [];
  let v = n;
  for (;;) {
    const b = v & 0x7f;
    v >>>= 7;
    if (v !== 0) {
      bytes.push(b | 0x80);
    } else {
      bytes.push(b);
      break;
    }
  }
  return Buffer.from(bytes);
}

function encodeLenField(fieldNum: number, data: Buffer): Buffer {
  return Buffer.concat([encodeVarint((fieldNum << 3) | 2), encodeVarint(data.length), data]);
}

export function encodeKplAggregated(records: ReadonlyArray<{ partitionKey: string; data: Buffer }>): Buffer {
  const pkTable: string[] = [];
  const pkIndex = new Map<string, number>();
  const parts: Buffer[] = [];
  for (const r of records) {
    if (!pkIndex.has(r.partitionKey)) {
      pkIndex.set(r.partitionKey, pkTable.length);
      pkTable.push(r.partitionKey);
      parts.push(encodeLenField(1, Buffer.from(r.partitionKey, "utf8")));
    }
  }
  for (const r of records) {
    const inner = Buffer.concat([
      encodeVarint((1 << 3) | 0),
      encodeVarint(pkIndex.get(r.partitionKey)!),
      encodeLenField(3, r.data),
    ]);
    parts.push(encodeLenField(3, inner));
  }
  const proto = Buffer.concat(parts);
  const md5 = createHash("md5").update(proto).digest();
  return Buffer.concat([KPL_MAGIC, proto, md5]);
}

export function deaggregateKpl(raw: Uint8Array): KplInnerRecord[] {
  const buf = Buffer.from(raw);
  if (!isKplAggregated(buf)) {
    throw new InvalidArgumentException("Not a KPL aggregated record");
  }
  if (buf.length <= 20) {
    throw new InvalidArgumentException("KPL aggregated record too short");
  }
  const proto = buf.subarray(4, buf.length - 16);
  const trailer = buf.subarray(buf.length - 16);
  const digest = createHash("md5").update(proto).digest();
  if (!digest.equals(trailer)) {
    throw new InvalidArgumentException("KPL aggregated record MD5 checksum mismatch");
  }

  const pkTable: string[] = [];
  const ehkTable: string[] = [];
  const rawRecs: Buffer[] = [];

  let pos = 0;
  while (pos < proto.length) {
    const [tag, next] = readVarint(proto, pos);
    pos = next;
    const fieldNum = tag >> 3;
    const wireType = tag & 0x07;
    if (fieldNum === 1) {
      if (wireType !== 2) throw new InvalidArgumentException("KPL partition_key_table invalid wire type");
      const [len, p2] = readVarint(proto, pos);
      if (p2 + len > proto.length) throw new InvalidArgumentException("KPL partition_key_table truncated");
      pkTable.push(proto.subarray(p2, p2 + len).toString("utf8"));
      pos = p2 + len;
    } else if (fieldNum === 2) {
      if (wireType !== 2) throw new InvalidArgumentException("KPL explicit_hash_key_table invalid wire type");
      const [len, p2] = readVarint(proto, pos);
      if (p2 + len > proto.length) throw new InvalidArgumentException("KPL explicit_hash_key_table truncated");
      ehkTable.push(proto.subarray(p2, p2 + len).toString("utf8"));
      pos = p2 + len;
    } else if (fieldNum === 3) {
      if (wireType !== 2) throw new InvalidArgumentException("KPL records invalid wire type");
      const [len, p2] = readVarint(proto, pos);
      if (p2 + len > proto.length) throw new InvalidArgumentException("KPL inner record truncated");
      rawRecs.push(proto.subarray(p2, p2 + len));
      pos = p2 + len;
    } else {
      pos = skipField(proto, pos, wireType);
    }
  }

  if (rawRecs.length === 0) {
    throw new InvalidArgumentException("KPL AggregatedRecord contains zero records");
  }

  return rawRecs.map((rec) => {
    let rpos = 0;
    let pkIdx: number | undefined;
    let ehkIdx: number | undefined;
    let data: Buffer = Buffer.alloc(0);
    while (rpos < rec.length) {
      const [rtag, rnext] = readVarint(rec, rpos);
      rpos = rnext;
      const fnum = rtag >> 3;
      const wtype = rtag & 0x07;
      if (fnum === 1) {
        if (wtype !== 0) throw new InvalidArgumentException("KPL inner partition_key_index invalid wire type");
        const [v, p2] = readVarint(rec, rpos);
        pkIdx = v;
        rpos = p2;
      } else if (fnum === 2) {
        if (wtype !== 0) throw new InvalidArgumentException("KPL inner explicit_hash_key_index invalid wire type");
        const [v, p2] = readVarint(rec, rpos);
        ehkIdx = v;
        rpos = p2;
      } else if (fnum === 3) {
        if (wtype !== 2) throw new InvalidArgumentException("KPL inner data invalid wire type");
        const [len, p2] = readVarint(rec, rpos);
        if (p2 + len > rec.length) throw new InvalidArgumentException("KPL inner data truncated");
        data = Buffer.from(rec.subarray(p2, p2 + len));
        rpos = p2 + len;
      } else {
        rpos = skipField(rec, rpos, wtype);
      }
    }
    if (pkIdx === undefined || pkIdx >= pkTable.length) {
      throw new InvalidArgumentException("KPL partition_key_index out of range");
    }
    const pk = pkTable[pkIdx]!;
    if (!pk) {
      throw new InvalidArgumentException("KPL inner PartitionKey must be non-empty");
    }
    if (ehkIdx !== undefined) {
      if (ehkIdx >= ehkTable.length) {
        throw new InvalidArgumentException("KPL explicit_hash_key_index out of range");
      }
      return { partitionKey: pk, data, explicitHashKey: ehkTable[ehkIdx]! };
    }
    return { partitionKey: pk, data };
  });
}
