import type { MessageAttributeValue } from "./md5.js";

export type FilterScope = "MessageAttributes" | "MessageBody";

const OPERATOR_KEYS = new Set([
  "exists",
  "prefix",
  "suffix",
  "anything-but",
  "numeric",
  "cidr",
  "equals-ignore-case",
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
  if ("anything-but" in op) {
    const banned = op["anything-but"];
    if (typeof banned === "object" && banned !== null && !Array.isArray(banned)) {
      const bObj = banned as Record<string, unknown>;
      if ("prefix" in bObj) {
        return !String(actual).startsWith(String(bObj["prefix"]));
      }
      if ("suffix" in bObj) {
        return !String(actual).endsWith(String(bObj["suffix"]));
      }
    }
    const items = Array.isArray(banned) ? banned : [banned];
    return !items.some((item) => String(actual) === String(item));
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

export function compilePubSubFilter(policy: Record<string, unknown> | string | undefined): string {
  if (!policy) {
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
  const parts: string[] = [];
  for (const key of Object.keys(parsed).sort()) {
    const rules = parsed[key];
    if (key === "$or" || !Array.isArray(rules)) {
      return "";
    }
    const orClauses: string[] = [];
    for (const clause of rules) {
      if (typeof clause === "string") {
        orClauses.push(`attributes.${key} = "${clause.replaceAll('"', '\\"')}"`);
      } else if (
        typeof clause === "object" &&
        clause !== null &&
        "prefix" in clause &&
        typeof (clause as { prefix: unknown }).prefix === "string"
      ) {
        const p = (clause as { prefix: string }).prefix.replaceAll('"', '\\"');
        orClauses.push(`hasPrefix(attributes.${key}, "${p}")`);
      } else {
        return "";
      }
    }
    if (orClauses.length > 0) {
      const joined = orClauses.join(" OR ");
      parts.push(orClauses.length > 1 ? `(${joined})` : joined);
    }
  }
  return parts.join(" AND ");
}
