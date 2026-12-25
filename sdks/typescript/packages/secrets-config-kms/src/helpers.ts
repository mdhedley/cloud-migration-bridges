import { createHash, createHmac, randomBytes } from "node:crypto";

const GKMS_MAGIC = Buffer.from("GKMS\x01", "latin1");
const ARN_SUFFIX = /-[A-Za-z0-9]{6}$/;

export const MIN_RECOVERY_WINDOW_DAYS = 7;
export const MAX_RECOVERY_WINDOW_DAYS = 30;
export const DEFAULT_RECOVERY_WINDOW_DAYS = 30;

export function validateDeleteSecretWindow(
  forceDelete = false,
  recoveryWindowInDays?: number | null,
): number {
  if (forceDelete) {
    if (recoveryWindowInDays !== undefined && recoveryWindowInDays !== null) {
      throw new Error("Cannot specify both ForceDeleteWithoutRecovery and RecoveryWindowInDays");
    }
    return 0;
  }
  if (recoveryWindowInDays === undefined || recoveryWindowInDays === null) {
    return DEFAULT_RECOVERY_WINDOW_DAYS;
  }
  if (!Number.isInteger(recoveryWindowInDays)) {
    throw new Error("RecoveryWindowInDays must be an integer");
  }
  if (recoveryWindowInDays < MIN_RECOVERY_WINDOW_DAYS || recoveryWindowInDays > MAX_RECOVERY_WINDOW_DAYS) {
    throw new Error(
      `RecoveryWindowInDays must be between ${MIN_RECOVERY_WINDOW_DAYS} and ${MAX_RECOVERY_WINDOW_DAYS}`,
    );
  }
  return recoveryWindowInDays;
}

export function resolveSecretVersionRef(
  versionId = "",
  versionStage = "AWSCURRENT",
  enabledVersions: readonly string[] = [],
): string {
  const vid = versionId.trim();
  if (vid) return vid;
  const stage = versionStage.trim();
  if (!stage || stage === "AWSCURRENT") return "latest";
  if (stage === "AWSPREVIOUS") {
    const nums = new Set<number>();
    for (const raw of enabledVersions) {
      const trimmed = raw.trim();
      const slash = trimmed.lastIndexOf("/");
      const seg = slash >= 0 ? trimmed.slice(slash + 1) : trimmed;
      if (/^\d+$/.test(seg)) {
        const n = Number.parseInt(seg, 10);
        if (n > 0) nums.add(n);
      }
    }
    if (nums.size < 2) {
      throw new Error("ResourceNotFoundException: no AWSPREVIOUS version exists for secret");
    }
    const sorted = Array.from(nums).sort((a, b) => b - a);
    return String(sorted[1]);
  }
  const norm = stage.toLowerCase().replace(/[^a-z0-9_-]/g, "-");
  return `stage-${norm}`;
}

export function appConfigSecretId(key: string, label?: string): string {
  const encode = (raw: string): string => {
    let out = "";
    for (const ch of raw) {
      const code = ch.codePointAt(0)!;
      if (
        (code >= 0x30 && code <= 0x39) ||
        (code >= 0x41 && code <= 0x5a) ||
        (code >= 0x61 && code <= 0x7a) ||
        ch === "-" ||
        ch === "_"
      ) {
        out += ch;
      } else {
        out += `_${code.toString(16).padStart(2, "0")}_`;
      }
    }
    return out;
  };
  const lblPart = label ? `__lbl__${encode(label)}` : "__nolbl__";
  const sid = `appconfig_--_${encode(key)}${lblPart}`;
  if (sid.length <= 255) return sid;
  const digest = createHash("sha256")
    .update(`${key}\0${label ?? ""}`, "utf8")
    .digest("hex")
    .slice(0, 16);
  return `${sid.slice(0, 230)}__${digest}`;
}

export function normalizeSecretName(raw: string): { awsName: string; gcpId: string } {
  let s = raw.trim();
  if (s.startsWith("arn:aws:secretsmanager:") && s.includes(":secret:")) {
    s = s.split(":secret:", 2)[1]!.replace(ARN_SUFFIX, "");
  }
  const gcpId = s.replace(/^\/+/, "").replaceAll("/", "_--_");
  return { awsName: s, gcpId };
}

export function canonicalAad(ctx?: Record<string, string>): Buffer {
  if (!ctx || Object.keys(ctx).length === 0) return Buffer.alloc(0);
  const sorted = Object.entries(ctx).sort(([a], [b]) => {
    const ba = Buffer.from(a, "utf16le");
    const bb = Buffer.from(b, "utf16le");
    // UTF-16 code unit lexicographical comparison
    const len = Math.min(a.length, b.length);
    for (let i = 0; i < len; i++) {
      const diff = a.charCodeAt(i) - b.charCodeAt(i);
      if (diff !== 0) return diff;
    }
    void ba;
    void bb;
    return a.length - b.length;
  });
  const body = sorted.map(([k, v]) => `${JSON.stringify(k)}:${JSON.stringify(v)}`).join(",");
  return Buffer.from(`{${body}}`, "utf8");
}

export function wrapGkms(keyName: string, ciphertext: Uint8Array): Buffer {
  return Buffer.concat([GKMS_MAGIC, Buffer.from(`${keyName}|`, "utf8"), Buffer.from(ciphertext)]);
}

export function unwrapGkms(blob: Uint8Array): { keyName: string; ciphertext: Buffer } {
  const buf = Buffer.from(blob);
  if (!buf.subarray(0, GKMS_MAGIC.length).equals(GKMS_MAGIC)) {
    throw new Error("InvalidCiphertextException: missing GKMS header");
  }
  const rest = buf.subarray(GKMS_MAGIC.length);
  const sep = rest.indexOf(0x7c); // '|'
  if (sep <= 0 || sep >= rest.length - 1) {
    throw new Error("InvalidCiphertextException: malformed GKMS envelope");
  }
  return {
    keyName: rest.subarray(0, sep).toString("utf8"),
    ciphertext: rest.subarray(sep + 1),
  };
}

export function parseJsonObjectPayload(raw: string): Record<string, unknown> {
  const trimmed = raw.trim();
  if (trimmed.length === 0) {
    return {};
  }
  const parsed: unknown = JSON.parse(trimmed);
  if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) {
    throw new SyntaxError("JSON payload must be an object");
  }
  return parsed as Record<string, unknown>;
}

export class PrincipalCache<T = unknown> {
  private readonly bootKey: Buffer;
  private readonly ttlMs: number;
  private readonly entries = new Map<string, { expiresAt: number; value: T }>();
  private readonly byResource = new Map<string, Set<string>>();
  private readonly resourceGen = new Map<string, number>();

  constructor(options: { bootKey?: Uint8Array; ttlMs?: number } = {}) {
    this.bootKey = options.bootKey ? Buffer.from(options.bootKey) : randomBytes(32);
    this.ttlMs = options.ttlMs ?? 60_000;
  }

  private deriveKey(principal: string, namespace: string, resource: string, variant = ""): string {
    return createHmac("sha256", this.bootKey)
      .update(`${principal}\0${namespace}\0${resource}\0${variant}`)
      .digest("hex");
  }

  generation(namespace: string, resource: string): number {
    return this.resourceGen.get(`${namespace}|${resource}`) ?? 0;
  }

  trackedKeyCount(namespace: string, resource: string): number {
    return this.byResource.get(`${namespace}|${resource}`)?.size ?? 0;
  }

  get(principal: string, namespace: string, resource: string, variant = ""): T | undefined {
    const dk = this.deriveKey(principal, namespace, resource, variant);
    const entry = this.entries.get(dk);
    if (!entry) return undefined;
    if (Date.now() >= entry.expiresAt) {
      this.entries.delete(dk);
      const rk = `${namespace}|${resource}`;
      const keys = this.byResource.get(rk);
      if (keys) {
        keys.delete(dk);
        if (keys.size === 0) this.byResource.delete(rk);
      }
      return undefined;
    }
    return entry.value;
  }

  set(principal: string, namespace: string, resource: string, value: T, variant = ""): void {
    const dk = this.deriveKey(principal, namespace, resource, variant);
    this.entries.set(dk, { expiresAt: Date.now() + this.ttlMs, value });
    const rk = `${namespace}|${resource}`;
    let set = this.byResource.get(rk);
    if (!set) {
      set = new Set();
      this.byResource.set(rk, set);
    }
    set.add(dk);
  }

  setIfGeneration(
    principal: string,
    namespace: string,
    resource: string,
    value: T,
    expectedGeneration: number,
    variant = "",
  ): boolean {
    const rk = `${namespace}|${resource}`;
    if ((this.resourceGen.get(rk) ?? 0) !== expectedGeneration) {
      return false;
    }
    const dk = this.deriveKey(principal, namespace, resource, variant);
    this.entries.set(dk, { expiresAt: Date.now() + this.ttlMs, value });
    let set = this.byResource.get(rk);
    if (!set) {
      set = new Set();
      this.byResource.set(rk, set);
    }
    set.add(dk);
    return true;
  }

  invalidateResource(namespace: string, resource: string): void {
    const rk = `${namespace}|${resource}`;
    this.resourceGen.set(rk, (this.resourceGen.get(rk) ?? 0) + 1);
    const keys = this.byResource.get(rk);
    if (!keys) return;
    for (const k of keys) this.entries.delete(k);
    this.byResource.delete(rk);
  }
}

/**
 * Computes the 20-byte RFC 7515 §4.1.7 / Azure Key Vault `x5t` SHA-1 thumbprint
 * of a DER-encoded certificate payload using FIPS 180-4 directly so arbitrary
 * DER bytes match Python/Go/Java/C# without invoking `createHash("sha1")`.
 */
export function computeX5tThumbprint(cer: Uint8Array): Buffer {
  const len = cer.length;
  const paddedLen = Math.ceil((len + 9) / 64) * 64;
  const padded = new Uint8Array(paddedLen);
  padded.set(cer);
  padded[len] = 0x80;
  const view = new DataView(padded.buffer, padded.byteOffset, padded.byteLength);
  const bitLenHi = Math.floor((len * 8) / 0x1_0000_0000);
  const bitLenLo = (len * 8) >>> 0;
  view.setUint32(paddedLen - 8, bitLenHi, false);
  view.setUint32(paddedLen - 4, bitLenLo, false);

  let h0 = 0x67452301;
  let h1 = 0xefcdab89;
  let h2 = 0x98badcfe;
  let h3 = 0x10325476;
  let h4 = 0xc3d2e1f0;
  const w = new Uint32Array(80);
  const rotl = (x: number, n: number): number => ((x << n) | (x >>> (32 - n))) >>> 0;

  for (let offset = 0; offset < paddedLen; offset += 64) {
    for (let i = 0; i < 16; i++) {
      w[i] = view.getUint32(offset + i * 4, false);
    }
    for (let i = 16; i < 80; i++) {
      w[i] = rotl((w[i - 3] ?? 0) ^ (w[i - 8] ?? 0) ^ (w[i - 14] ?? 0) ^ (w[i - 16] ?? 0), 1);
    }
    let a = h0;
    let b = h1;
    let c = h2;
    let d = h3;
    let e = h4;
    for (let i = 0; i < 80; i++) {
      let f: number;
      let k: number;
      if (i < 20) {
        f = (b & c) | (~b & d);
        k = 0x5a827999;
      } else if (i < 40) {
        f = b ^ c ^ d;
        k = 0x6ed9eba1;
      } else if (i < 60) {
        f = (b & c) | (b & d) | (c & d);
        k = 0x8f1bbcdc;
      } else {
        f = b ^ c ^ d;
        k = 0xca62c1d6;
      }
      const temp = (rotl(a, 5) + f + e + k + (w[i] ?? 0)) >>> 0;
      e = d;
      d = c;
      c = rotl(b, 30);
      b = a;
      a = temp;
    }
    h0 = (h0 + a) >>> 0;
    h1 = (h1 + b) >>> 0;
    h2 = (h2 + c) >>> 0;
    h3 = (h3 + d) >>> 0;
    h4 = (h4 + e) >>> 0;
  }

  const out = Buffer.allocUnsafe(20);
  out.writeUInt32BE(h0, 0);
  out.writeUInt32BE(h1, 4);
  out.writeUInt32BE(h2, 8);
  out.writeUInt32BE(h3, 12);
  out.writeUInt32BE(h4, 16);
  return out;
}
