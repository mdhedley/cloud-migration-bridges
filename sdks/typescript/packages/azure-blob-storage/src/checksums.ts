import { createHash, createHmac } from "node:crypto";

const CRC64_NVME_POLY = 0x9a6c9329ac4bc9b5n;
const CRC64_TABLE: bigint[] = (() => {
  const tbl: bigint[] = [];
  for (let i = 0; i < 256; i++) {
    let c = BigInt(i);
    for (let j = 0; j < 8; j++) {
      c = (c & 1n) !== 0n ? (c >> 1n) ^ CRC64_NVME_POLY : c >> 1n;
    }
    tbl.push(c);
  }
  return tbl;
})();

export function crc64NvmeBigInt(data: Uint8Array): bigint {
  let crc = 0xffffffffffffffffn;
  for (const byte of data) {
    const idx = Number((crc ^ BigInt(byte)) & 0xffn);
    crc = CRC64_TABLE[idx]! ^ (crc >> 8n);
  }
  return crc ^ 0xffffffffffffffffn;
}

export function crc64NvmeAzureB64(data: Uint8Array): string {
  const buf = Buffer.alloc(8);
  buf.writeBigUInt64LE(crc64NvmeBigInt(data), 0);
  return buf.toString("base64");
}

export const MAX_RANGE_CRC64_BYTES = 4 * 1024 * 1024;

export function validateRangeCrc64Length(length: number): void {
  if (!Number.isInteger(length) || length <= 0 || length > MAX_RANGE_CRC64_BYTES) {
    throw new RangeError(
      `x-ms-range-get-content-crc64 requires range length in [1, ${MAX_RANGE_CRC64_BYTES}], got ${length}`,
    );
  }
}

export function md5B64(data: Uint8Array): string {
  return createHash("md5").update(data).digest("base64");
}

export interface UserDelegationSasOptions {
  readonly accountName: string;
  readonly containerName: string;
  readonly blobName?: string;
  readonly permissions: string;
  readonly start: string;
  readonly expiry: string;
  readonly skoid: string;
  readonly sktid: string;
  readonly skt: string;
  readonly ske: string;
  readonly sks: string;
  readonly skv: string;
  readonly delegationKeyB64: string;
  readonly sv?: string;
  readonly sr?: string;
}

export function signUserDelegationSasQuery(opts: UserDelegationSasOptions): string {
  const sv = opts.sv ?? "2024-11-04";
  const canonRes = opts.blobName
    ? `/blob/${opts.accountName.toLowerCase()}/${opts.containerName}/${opts.blobName.replace(/^\/+/, "")}`
    : `/blob/${opts.accountName.toLowerCase()}/${opts.containerName}`;
  const sr = opts.sr ?? (opts.blobName ? "b" : "c");

  const fields = [
    opts.permissions,
    opts.start,
    opts.expiry,
    canonRes,
    opts.skoid,
    opts.sktid,
    opts.skt,
    opts.ske,
    opts.sks,
    opts.skv,
  ];
  if (sv >= "2020-02-10") fields.push("", "", "");
  if (sv >= "2025-07-05") fields.push("", "");
  fields.push("", "", sv, sr, "");
  if (sv >= "2020-12-06") fields.push("");
  if (sv >= "2026-02-06") fields.push("", "");
  fields.push("", "", "", "", "");

  const sts = fields.join("\n");
  const sig = createHmac("sha256", Buffer.from(opts.delegationKeyB64, "base64"))
    .update(sts, "utf8")
    .digest("base64");
  const params = new URLSearchParams([
    ["sv", sv],
    ["st", opts.start],
    ["se", opts.expiry],
    ["sr", sr],
    ["sp", opts.permissions],
    ["skoid", opts.skoid],
    ["sktid", opts.sktid],
    ["skt", opts.skt],
    ["ske", opts.ske],
    ["sks", opts.sks],
    ["skv", opts.skv],
    ["sig", sig],
  ]);
  return params.toString();
}
