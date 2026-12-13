import { setOwnProperty } from "./batchCodec.js";
import { trimGoSpace } from "./whitespace.js";

export const SchemaMode = {
  BILINGUAL_NATIVE: "BILINGUAL_NATIVE",
  STRICT_ENVELOPE: "STRICT_ENVELOPE",
} as const;

export type SchemaMode = (typeof SchemaMode)[keyof typeof SchemaMode];

export const ENV_SCHEMA_MODE = "SCHEMA_MODE";
export const ENV_DATA_MODE = "DATA_MODE";
export const ENV_MESSAGE_MODE = "MESSAGE_MODE";

export const META_BRIDGE_META = "_bridge_meta";
export const META_BRIDGE_TYPES = "_bridge_types";
export const META_HEADER_PREFIX = "x-bridge-";
export const META_HEADER_SCHEMA_MODE = "x-bridge-schema-mode";
export const META_HEADER_ACTOR_TOKEN = "X-Bridge-Actor-Token";
export const META_HEADER_AUDIT_ACTOR = "x-bridge-audit-actor";
export const META_HEADER_SOURCE_OP = "x-bridge-source-op";
export const META_HEADER_ENCODING = "x-bridge-encoding";
export const META_HEADER_VERSION = "x-bridge-version";

export function parseSchemaMode(raw?: string | null): SchemaMode {
  if (raw === undefined || raw === null) {
    return SchemaMode.BILINGUAL_NATIVE;
  }
  const trimmed = trimGoSpace(raw).toUpperCase();
  if (trimmed === "") {
    return SchemaMode.BILINGUAL_NATIVE;
  }
  if (trimmed === SchemaMode.BILINGUAL_NATIVE) {
    return SchemaMode.BILINGUAL_NATIVE;
  }
  if (trimmed === SchemaMode.STRICT_ENVELOPE) {
    return SchemaMode.STRICT_ENVELOPE;
  }
  throw new Error(
    `invalid schema mode "${raw}" (expected ${SchemaMode.BILINGUAL_NATIVE} or ${SchemaMode.STRICT_ENVELOPE})`,
  );
}

export function schemaModeFromEnv(
  env: Record<string, string | undefined> = process.env,
): SchemaMode {
  for (const key of [ENV_SCHEMA_MODE, ENV_DATA_MODE, ENV_MESSAGE_MODE]) {
    const raw = env[key];
    if (raw !== undefined && trimGoSpace(raw) !== "") {
      try {
        return parseSchemaMode(raw);
      } catch (err) {
        const msg = err instanceof Error ? err.message : String(err);
        throw new Error(`${key}: ${msg}`);
      }
    }
  }
  return SchemaMode.BILINGUAL_NATIVE;
}

export function isBridgeMetadataKey(key: string): boolean {
  if (key === META_BRIDGE_META || key === META_BRIDGE_TYPES) {
    return true;
  }
  return key.toLowerCase().startsWith(META_HEADER_PREFIX);
}

export function formatBridgeHeader(name: string): string {
  let lower = trimGoSpace(name).toLowerCase();
  if (lower.startsWith(META_HEADER_PREFIX)) {
    lower = lower.slice(META_HEADER_PREFIX.length);
  }
  return `${META_HEADER_PREFIX}${lower}`;
}

export function stripBridgeMetadata<V>(
  input: Readonly<Record<string, V>>,
): Record<string, V> {
  const out: Record<string, V> = {};
  for (const [k, v] of Object.entries(input)) {
    if (!isBridgeMetadataKey(k)) {
      setOwnProperty(out, k, v);
    }
  }
  return out;
}
