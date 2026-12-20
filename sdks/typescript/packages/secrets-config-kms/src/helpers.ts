import { createHash, createHmac, randomBytes } from "node:crypto";

const GKMS_MAGIC = Buffer.from("GKMS\x01", "latin1");
const ARN_SUFFIX = /-[A-Za-z0-9]{6}$/;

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
