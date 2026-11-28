const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

export function uuidToDotNetGuidBytes(uuidStr: string): Uint8Array {
  if (!UUID_RE.test(uuidStr)) {
    throw new TypeError(`Invalid UUID string: ${uuidStr}`);
  }
  const hex = uuidStr.replaceAll("-", "");
  const rfc = Buffer.from(hex, "hex");
  const out = new Uint8Array(16);
  // Data1 (4 bytes LE)
  out[0] = rfc[3]!;
  out[1] = rfc[2]!;
  out[2] = rfc[1]!;
  out[3] = rfc[0]!;
  // Data2 (2 bytes LE)
  out[4] = rfc[5]!;
  out[5] = rfc[4]!;
  // Data3 (2 bytes LE)
  out[6] = rfc[7]!;
  out[7] = rfc[6]!;
  // Data4 (8 bytes BE)
  out.set(rfc.subarray(8, 16), 8);
  return out;
}

export function dotNetGuidBytesToUuid(raw: Uint8Array): string {
  if (raw.length !== 16) {
    throw new RangeError(`Expected 16 bytes for .NET Guid, got ${raw.length}`);
  }
  const rfc = Buffer.alloc(16);
  rfc[0] = raw[3]!;
  rfc[1] = raw[2]!;
  rfc[2] = raw[1]!;
  rfc[3] = raw[0]!;
  rfc[4] = raw[5]!;
  rfc[5] = raw[4]!;
  rfc[6] = raw[7]!;
  rfc[7] = raw[6]!;
  rfc.set(raw.subarray(8, 16), 8);
  const h = rfc.toString("hex");
  return `${h.slice(0, 8)}-${h.slice(8, 12)}-${h.slice(12, 16)}-${h.slice(16, 20)}-${h.slice(20)}`;
}
