import { type MessageAttributeValue, isInternalSqsAttribute } from "./md5.js";

const MAX_PUBSUB_FILTER_BYTES = 256;

export type FilterScope = "MessageAttributes" | "MessageBody";

const OPERATOR_KEYS = new Set([
  "exists",
  "prefix",
  "suffix",
  "anything-but",
  "numeric",
  "cidr",
  "equals-ignore-case",
  "wildcard",
]);

export function matchesFilterPolicy(
  policy: Record<string, unknown> | string | undefined,
  attributes?: Record<string, unknown>,
  options: { readonly body?: string; readonly scope?: FilterScope } = {},
): boolean {
  if (!policy) {
    return true;
  }
  let rawParsed: unknown;
  if (typeof policy === "string") {
    try {
      rawParsed = JSON.parse(policy) as unknown;
    } catch {
      return false;
    }
  } else {
    rawParsed = policy;
  }
  if (!rawParsed || typeof rawParsed !== "object" || Array.isArray(rawParsed)) {
    return false;
  }
  const parsed = rawParsed as Record<string, unknown>;
  if (Object.keys(parsed).length === 0) {
    return true;
  }
  const isBody = options.scope === "MessageBody";
  let target: Record<string, unknown>;
  if (isBody) {
    let rawTarget: unknown;
    try {
      rawTarget = options.body ? (JSON.parse(options.body) as unknown) : {};
    } catch {
      return false;
    }
    if (!rawTarget || typeof rawTarget !== "object" || Array.isArray(rawTarget)) {
      return false;
    }
    target = rawTarget as Record<string, unknown>;
  } else {
    target =
      attributes && typeof attributes === "object" && !Array.isArray(attributes)
        ? attributes
        : {};
  }
  return evalPolicyObject(parsed, target, isBody);
}

function evalPolicyObject(
  policy: Record<string, unknown>,
  target: Record<string, unknown>,
  isBody: boolean,
): boolean {
  for (const [key, rule] of Object.entries(policy)) {
    if (key === "$or") {
      if (!Array.isArray(rule) || rule.length === 0) {
        return false;
      }
      const matched = rule.some(
        (branch) =>
          typeof branch === "object" &&
          branch !== null &&
          !Array.isArray(branch) &&
          evalPolicyObject(branch as Record<string, unknown>, target, isBody),
      );
      if (!matched) {
        return false;
      }
      continue;
    }

    if (
      isBody &&
      typeof rule === "object" &&
      rule !== null &&
      !Array.isArray(rule) &&
      !Object.keys(rule).some((k) => OPERATOR_KEYS.has(k))
    ) {
      const nested = target[key];
      if (typeof nested !== "object" || nested === null || Array.isArray(nested)) {
        return false;
      }
      if (!evalPolicyObject(rule as Record<string, unknown>, nested as Record<string, unknown>, true)) {
        return false;
      }
      continue;
    }

    if (!Array.isArray(rule)) {
      return false;
    }
    if (!matchKeyRules(key, rule, target, isBody)) {
      return false;
    }
  }
  return true;
}

function extractValues(
  key: string,
  target: Record<string, unknown>,
  isBody: boolean,
): { present: boolean; values: unknown[] } {
  if (!Object.prototype.hasOwnProperty.call(target, key)) {
    return { present: false, values: [] };
  }
  const raw = target[key];
  if (isBody) {
    return { present: true, values: Array.isArray(raw) ? raw : [raw] };
  }
  if (typeof raw === "object" && raw !== null && "DataType" in raw) {
    const attr = raw as MessageAttributeValue;
    if (attr.DataType === "String.Array" && attr.StringValue) {
      try {
        const arr = JSON.parse(attr.StringValue) as unknown;
        if (Array.isArray(arr)) {
          return { present: true, values: arr };
        }
      } catch {
        // fall through
      }
    }
    return { present: true, values: [attr.StringValue ?? ""] };
  }
  return { present: true, values: [raw] };
}

function matchKeyRules(
  key: string,
  rules: unknown[],
  target: Record<string, unknown>,
  isBody: boolean,
): boolean {
  const { present, values } = extractValues(key, target, isBody);
  for (const clause of rules) {
    if (typeof clause === "object" && clause !== null && "exists" in clause) {
      const want = Boolean((clause as { exists: unknown }).exists);
      if (present === want) {
        return true;
      }
      continue;
    }
    if (!present) {
      continue;
    }
    if (values.some((v) => matchSingleClause(clause, v))) {
      return true;
    }
  }
  return false;
}

function matchSingleClause(clause: unknown, actual: unknown): boolean {
  if (clause === null) {
    return actual === null;
  }
  if (typeof clause === "boolean") {
    return typeof actual === "boolean" && actual === clause;
  }
  if (typeof clause === "number") {
    const num = Number(actual);
    return Number.isFinite(num) && num === clause;
  }
  if (typeof clause === "string") {
    return String(actual) === clause;
  }
  if (typeof clause !== "object") {
    return false;
  }
  const op = clause as Record<string, unknown>;
  if ("prefix" in op) {
    return String(actual).startsWith(String(op["prefix"]));
  }
  if ("suffix" in op) {
    return String(actual).endsWith(String(op["suffix"]));
  }
  if ("equals-ignore-case" in op) {
    return String(actual).toLowerCase() === String(op["equals-ignore-case"]).toLowerCase();
  }
  if ("wildcard" in op) {
    return typeof op["wildcard"] === "string" && wildcardMatch(op["wildcard"], String(actual));
  }
  if ("anything-but" in op) {
    const banned = op["anything-but"];
    if (typeof banned === "object" && banned !== null && !Array.isArray(banned)) {
      return !matchSingleClause(banned, actual);
    }
    if (Array.isArray(banned)) {
      return !banned.some((item) => matchSingleClause(item, actual));
    }
    return String(actual) !== String(banned);
  }
  if ("numeric" in op && Array.isArray(op["numeric"])) {
    const spec = op["numeric"] as unknown[];
    if (
      actual === null ||
      typeof actual === "boolean" ||
      (typeof actual === "string" && actual.trim() === "")
    ) {
      return false;
    }
    const num = Number(actual);
    if (!Number.isFinite(num) || spec.length < 2 || spec.length % 2 !== 0) {
      return false;
    }
    for (let i = 0; i < spec.length; i += 2) {
      const cmp = spec[i];
      const rawBound = spec[i + 1];
      if (
        typeof cmp !== "string" ||
        rawBound === null ||
        typeof rawBound === "boolean" ||
        (typeof rawBound !== "number" && (typeof rawBound !== "string" || rawBound.trim() === ""))
      ) {
        return false;
      }
      const bound = Number(rawBound);
      if (!Number.isFinite(bound)) {
        return false;
      }
      if (cmp === "=") {
        if (!(num === bound)) return false;
      } else if (cmp === ">") {
        if (!(num > bound)) return false;
      } else if (cmp === ">=") {
        if (!(num >= bound)) return false;
      } else if (cmp === "<") {
        if (!(num < bound)) return false;
      } else if (cmp === "<=") {
        if (!(num <= bound)) return false;
      } else {
        return false;
      }
    }
    return true;
  }
  if ("cidr" in op) {
    return matchCidrV4(String(op["cidr"]), String(actual));
  }
  return false;
}

function matchCidrV4(cidr: string, ip: string): boolean {
  const [netStr, prefixStr] = cidr.split("/");
  const prefix = Number(prefixStr);
  if (!netStr || !Number.isInteger(prefix) || prefix < 0 || prefix > 32) {
    return false;
  }
  const netInt = parseIpv4(netStr);
  const ipInt = parseIpv4(ip);
  if (netInt === null || ipInt === null) {
    return false;
  }
  const mask = prefix === 0 ? 0 : (0xffffffff << (32 - prefix)) >>> 0;
  return (netInt & mask) === (ipInt & mask);
}

function parseIpv4(ip: string): number | null {
  const parts = ip.split(".");
  if (parts.length !== 4) return null;
  let res = 0;
  for (const part of parts) {
    const n = Number(part);
    if (!Number.isInteger(n) || n < 0 || n > 255) return null;
    res = ((res << 8) | n) >>> 0;
  }
  return res;
}

function wildcardMatch(pat: string, s: string): boolean {
  let pi = 0;
  let si = 0;
  let starIdx = -1;
  let matchIdx = 0;
  while (si < s.length) {
    if (pi < pat.length && pat[pi] === s[si]) {
      pi++;
      si++;
    } else if (pi < pat.length && pat[pi] === "*") {
      starIdx = pi;
      matchIdx = si;
      pi++;
    } else if (starIdx !== -1) {
      pi = starIdx + 1;
      matchIdx++;
      si = matchIdx;
    } else {
      return false;
    }
  }
  while (pi < pat.length && pat[pi] === "*") {
    pi++;
  }
  return pi === pat.length;
}

function isSimplePubSubIdent(s: string): boolean {
  return /^[A-Za-z_][A-Za-z0-9_]*$/.test(s);
}

function isQuotablePubSubKey(s: string): boolean {
  if (!s) return false;
  for (let i = 0; i < s.length; i++) {
    const code = s.charCodeAt(i);
    if (code < 0x20 || code > 0x7e || code === 0x22 || code === 0x5c) {
      return false;
    }
  }
  return true;
}

function quotePubSubString(s: string): string {
  return JSON.stringify(s);
}

function formatPubSubAttrRefs(key: string): { attrRef: string; hasAttrRef: string } | undefined {
  if (isSimplePubSubIdent(key)) {
    return { attrRef: `attributes.${key}`, hasAttrRef: `attributes:${key}` };
  }
  if (!isQuotablePubSubKey(key)) {
    return undefined;
  }
  const q = `"${key}"`;
  return { attrRef: `attributes.${q}`, hasAttrRef: `attributes:${q}` };
}

export function compilePubSubFilter(
  policy: Record<string, unknown> | string | undefined,
  scope: FilterScope = "MessageAttributes",
): string {
  if (!policy || scope === "MessageBody") {
    return "";
  }
  let rawParsed: unknown;
  if (typeof policy === "string") {
    try {
      rawParsed = JSON.parse(policy) as unknown;
    } catch {
      return "";
    }
  } else {
    rawParsed = policy;
  }
  if (!rawParsed || typeof rawParsed !== "object" || Array.isArray(rawParsed)) {
    return "";
  }
  const parsed = rawParsed as Record<string, unknown>;
  const keys = Object.keys(parsed).sort();
  if (keys.length === 0) {
    return "";
  }
  const clauses: string[] = [];
  for (const key of keys) {
    const rules = parsed[key];
    if (key === "$or" || isInternalSqsAttribute(key) || !Array.isArray(rules) || rules.length === 0) {
      return "";
    }
    const refs = formatPubSubAttrRefs(key);
    if (!refs) {
      return "";
    }
    const subClauses: string[] = [];
    let needsStringArrayFallback = false;
    for (const clause of rules) {
      if (typeof clause === "string") {
        needsStringArrayFallback = true;
        subClauses.push(`${refs.attrRef} = ${quotePubSubString(clause)}`);
      } else if (typeof clause === "object" && clause !== null && !Array.isArray(clause)) {
        const cObj = clause as Record<string, unknown>;
        if ("exists" in cObj && typeof cObj["exists"] === "boolean") {
          subClauses.push(cObj["exists"] ? refs.hasAttrRef : `NOT ${refs.hasAttrRef}`);
        } else if ("prefix" in cObj && typeof cObj["prefix"] === "string") {
          needsStringArrayFallback = true;
          subClauses.push(`hasPrefix(${refs.attrRef}, ${quotePubSubString(cObj["prefix"])})`);
        } else if (
          "anything-but" in cObj &&
          Array.isArray(cObj["anything-but"]) &&
          cObj["anything-but"].length > 0
        ) {
          const ab = cObj["anything-but"] as unknown[];
          if (!ab.every((item): item is string => typeof item === "string")) {
            return "";
          }
          needsStringArrayFallback = true;
          const parts = [refs.hasAttrRef, ...ab.map((s) => `${refs.attrRef} != ${quotePubSubString(s)}`)];
          subClauses.push(`(${parts.join(" AND ")})`);
        } else {
          return "";
        }
      } else {
        return "";
      }
    }
    if (needsStringArrayFallback) {
      subClauses.push(`attributes.${quotePubSubString(`_t.${key}`)} = "String.Array"`);
    }
    if (subClauses.length === 1) {
      clauses.push(subClauses[0]!);
    } else {
      clauses.push(`(${subClauses.join(" OR ")})`);
    }
  }
  const expr = clauses.join(" AND ");
  if (Buffer.byteLength(expr, "utf8") > MAX_PUBSUB_FILTER_BYTES) {
    return "";
  }
  return expr;
}
