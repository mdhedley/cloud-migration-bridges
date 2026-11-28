import { createHash } from "node:crypto";

export const SQS_INTERNAL_ATTR_PREFIXES: readonly string[] = [
  "_bridge_",
  "googclient_",
  "x-bridge-",
  "_t.",
  "_sqs_",
  "_dedup_id",
  "_dlq_",
];

export const SQS_INTERNAL_ATTR_EXACT: ReadonlySet<string> = new Set(["ce-actorsubject"]);

export interface MessageAttributeValue {
  readonly DataType: string;
  readonly StringValue?: string;
  readonly BinaryValue?: Uint8Array | string;
}

export function isInternalSqsAttribute(name: string): boolean {
  const lower = name.toLowerCase();
  if (SQS_INTERNAL_ATTR_EXACT.has(lower)) {
    return true;
  }
  return SQS_INTERNAL_ATTR_PREFIXES.some((prefix) => lower.startsWith(prefix));
}

export function stripInternalAttributes<T>(attrs: Readonly<Record<string, T>>): Record<string, T> {
  const out: Record<string, T> = {};
  for (const [k, v] of Object.entries(attrs)) {
    if (!isInternalSqsAttribute(k)) {
      out[k] = v;
    }
  }
  return out;
}

export function md5OfMessageBody(body: string): string {
  return createHash("md5").update(body, "utf8").digest("hex");
}

function writeLengthPrefixed(chunks: Buffer[], buf: Buffer): void {
  const len = Buffer.allocUnsafe(4);
  len.writeUInt32BE(buf.byteLength, 0);
  chunks.push(len, buf);
}

export function md5OfMessageAttributes(
  attrs: Readonly<Record<string, MessageAttributeValue>> | undefined,
): string {
  if (!attrs) {
    return "";
  }
  const keys = Object.keys(attrs)
    .filter((k) => !isInternalSqsAttribute(k))
    .sort();
  if (keys.length === 0) {
    return "";
  }

  const chunks: Buffer[] = [];
  for (const key of keys) {
    const val = attrs[key];
    if (!val) continue;
    const dt = val.DataType || "String";
    writeLengthPrefixed(chunks, Buffer.from(key, "utf8"));
    writeLengthPrefixed(chunks, Buffer.from(dt, "utf8"));
    if (dt.startsWith("Binary")) {
      chunks.push(Buffer.from([2]));
      const raw =
        typeof val.BinaryValue === "string"
          ? Buffer.from(val.BinaryValue, "utf8")
          : Buffer.from(val.BinaryValue ?? []);
      writeLengthPrefixed(chunks, raw);
    } else {
      chunks.push(Buffer.from([1]));
      writeLengthPrefixed(chunks, Buffer.from(val.StringValue ?? "", "utf8"));
    }
  }
  return createHash("md5").update(Buffer.concat(chunks)).digest("hex");
}
