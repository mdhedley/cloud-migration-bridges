import { createHash } from "node:crypto";

const CRC64_NVME_POLY = 0x9a6c9329ac4bc9b5n;
const CRC64_TABLE: bigint[] = (() => {
  const tbl: bigint[] = [];
  for (let i = 0; i < 256; i++) {
    let c = BigInt(i);
    for (let j = 0; j < 8; j++) c = (c & 1n) !== 0n ? (c >> 1n) ^ CRC64_NVME_POLY : c >> 1n;
    tbl.push(c);
  }
  return tbl;
})();

const CRC32_TABLE: number[] = (() => {
  const tbl: number[] = [];
  for (let i = 0; i < 256; i++) {
    let c = i;
    for (let j = 0; j < 8; j++) c = (c & 1) !== 0 ? (c >>> 1) ^ 0xedb88320 : c >>> 1;
    tbl.push(c >>> 0);
  }
  return tbl;
})();

const CRC32C_TABLE: number[] = (() => {
  const tbl: number[] = [];
  for (let i = 0; i < 256; i++) {
    let c = i;
    for (let j = 0; j < 8; j++) c = (c & 1) !== 0 ? (c >>> 1) ^ 0x82f63b78 : c >>> 1;
    tbl.push(c >>> 0);
  }
  return tbl;
})();

export function crc32B64(data: Uint8Array): string {
  let crc = 0xffffffff;
  for (const b of data) crc = CRC32_TABLE[(crc ^ b) & 0xff]! ^ (crc >>> 8);
  const buf = Buffer.alloc(4);
  buf.writeUInt32BE((crc ^ 0xffffffff) >>> 0, 0);
  return buf.toString("base64");
}

export function crc32cB64(data: Uint8Array): string {
  let crc = 0xffffffff;
  for (const b of data) crc = CRC32C_TABLE[(crc ^ b) & 0xff]! ^ (crc >>> 8);
  const buf = Buffer.alloc(4);
  buf.writeUInt32BE((crc ^ 0xffffffff) >>> 0, 0);
  return buf.toString("base64");
}

export function crc64NvmeS3B64(data: Uint8Array): string {
  let crc = 0xffffffffffffffffn;
  for (const b of data) crc = CRC64_TABLE[Number((crc ^ BigInt(b)) & 0xffn)]! ^ (crc >> 8n);
  const buf = Buffer.alloc(8);
  buf.writeBigUInt64BE(crc ^ 0xffffffffffffffffn, 0);
  return buf.toString("base64");
}

export function sha256B64(data: Uint8Array): string {
  return createHash("sha256").update(data).digest("base64");
}

export function stripAwsChunkedEncoding(headerVal: string): string {
  return headerVal
    .split(",")
    .map((s) => s.trim())
    .filter((s) => s.length > 0 && s.toLowerCase() !== "aws-chunked")
    .join(", ");
}

export function decodeAwsChunked(raw: Uint8Array): { decoded: Buffer; trailers: Record<string, string> } {
  const buf = Buffer.from(raw);
  let pos = 0;
  const chunks: Buffer[] = [];
  while (pos < buf.length) {
    const crlf = buf.indexOf("\r\n", pos);
    if (crlf < 0) throw new Error("malformed aws-chunked stream");
    const line = buf.subarray(pos, crlf).toString("ascii");
    pos = crlf + 2;
    const sizeHex = line.split(";", 1)[0]!.trim();
    const len = Number.parseInt(sizeHex, 16);
    if (len === 0) break;
    chunks.push(buf.subarray(pos, pos + len));
    pos += len + 2;
  }
  const trailers: Record<string, string> = {};
  while (pos < buf.length) {
    const crlf = buf.indexOf("\r\n", pos);
    if (crlf < 0) break;
    const tline = buf.subarray(pos, crlf).toString("utf8");
    pos = crlf + 2;
    if (!tline) break;
    const idx = tline.indexOf(":");
    if (idx > 0) trailers[tline.slice(0, idx).trim().toLowerCase()] = tline.slice(idx + 1).trim();
  }
  return { decoded: Buffer.concat(chunks), trailers };
}
