import { isIP } from "node:net";
import { InvalidEventPatternException, ValidationException } from "./errors.js";

const NUMERIC_OPS = new Set(["=", "!=", "<", "<=", ">", ">="]);

function isFiniteNum(v: unknown): v is number {
  return typeof v === "number" && Number.isFinite(v);
}

function isPlainObj(v: unknown): v is Record<string, unknown> {
  return typeof v === "object" && v !== null && !Array.isArray(v);
}

function wildcardMatch(pat: string, text: string): boolean {
  let pi = 0;
  let si = 0;
  let starIdx = -1;
  let matchIdx = 0;
  while (si < text.length) {
    if (pi < pat.length && pat[pi] === text[si]) {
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
  while (pi < pat.length && pat[pi] === "*") pi++;
  return pi === pat.length;
}

function parseIPv4(ip: string): bigint | null {
  const parts = ip.split(".");
  if (parts.length !== 4) return null;
  let val = 0n;
  for (const part of parts) {
    if (!/^(0|[1-9]\d{0,2})$/.test(part)) return null;
    const n = Number(part);
    if (n < 0 || n > 255) return null;
    val = (val << 8n) | BigInt(n);
  }
  return val;
}

function parseIPv6(ip: string): bigint | null {
  if (ip.includes("%")) return null;
  if (isIP(ip) !== 6) return null;
  const halves = ip.split("::");
  if (halves.length > 2) return null;
  const left = halves[0] ? halves[0].split(":") : [];
  const right = halves.length === 2 && halves[1] ? halves[1].split(":") : [];
  const targetArr = halves.length === 2 ? right : left;
  const last = targetArr[targetArr.length - 1];
  if (last && last.includes(".")) {
    const v4 = parseIPv4(last);
    if (v4 === null) return null;
    targetArr.pop();
    targetArr.push(((v4 >> 16n) & 0xffffn).toString(16), (v4 & 0xffffn).toString(16));
  }
  const missing = 8 - (left.length + right.length);
  if (halves.length === 1 && left.length !== 8) return null;
  if (halves.length === 2 && missing < 1) return null;
  const groups = [
    ...left,
    ...(halves.length === 2 ? Array<string>(missing).fill("0") : []),
    ...right,
  ];
  if (groups.length !== 8) return null;
  let val = 0n;
  for (const g of groups) {
    if (!/^[0-9a-fA-F]{1,4}$/.test(g)) return null;
    val = (val << 16n) | BigInt(parseInt(g, 16));
  }
  return val;
}

function parseCIDR(cidr: string): { version: 4 | 6; net: bigint; mask: bigint } | null {
  const slash = cidr.indexOf("/");
  if (slash <= 0) return null;
  const addrStr = cidr.slice(0, slash);
  const prefixStr = cidr.slice(slash + 1);
  if (!/^(0|[1-9]\d{0,2})$/.test(prefixStr)) return null;
  const prefixLen = Number(prefixStr);
  const v = isIP(addrStr);
  if (v === 4 && prefixLen >= 0 && prefixLen <= 32) {
    const addr = parseIPv4(addrStr);
    if (addr === null) return null;
    const shift = BigInt(32 - prefixLen);
    const mask = prefixLen === 0 ? 0n : (~0n << shift) & 0xffffffffn;
    return { version: 4, net: addr & mask, mask };
  }
  if (v === 6 && prefixLen >= 0 && prefixLen <= 128) {
    const addr = parseIPv6(addrStr);
    if (addr === null) return null;
    const shift = BigInt(128 - prefixLen);
    const full = (1n << 128n) - 1n;
    const mask = prefixLen === 0 ? 0n : (~0n << shift) & full;
    return { version: 6, net: addr & mask, mask };
  }
  return null;
}

function cidrContains(cidr: string, ip: string): boolean {
  const parsed = parseCIDR(cidr);
  if (!parsed) return false;
  if (parsed.version === 4) {
    const a = parseIPv4(ip);
    return a !== null && (a & parsed.mask) === parsed.net;
  }
  const a = parseIPv6(ip);
  return a !== null && (a & parsed.mask) === parsed.net;
}

function validateNumeric(arg: unknown): void {
  if (!Array.isArray(arg)) {
    throw new InvalidEventPatternException("numeric requires an array");
  }
  if (arg.length === 2) {
    if (typeof arg[0] !== "string" || !NUMERIC_OPS.has(arg[0]) || !isFiniteNum(arg[1])) {
      throw new InvalidEventPatternException("invalid numeric clause");
    }
    return;
  }
  if (arg.length === 4) {
    const [op1, n1, op2, n2] = arg as unknown[];
    if (
      (op1 !== ">" && op1 !== ">=") ||
      (op2 !== "<" && op2 !== "<=") ||
      !isFiniteNum(n1) ||
      !isFiniteNum(n2)
    ) {
      throw new InvalidEventPatternException("invalid numeric range");
    }
    if (n1 > n2 || (n1 === n2 && (op1 !== ">=" || op2 !== "<="))) {
      throw new InvalidEventPatternException("numeric lower bound exceeds upper bound");
    }
    return;
  }
  throw new InvalidEventPatternException("numeric array must have 2 or 4 elements");
}

function validateAnythingBut(arg: unknown): void {
  if (typeof arg === "string" || isFiniteNum(arg)) return;
  if (Array.isArray(arg)) {
    if (arg.length === 0) {
      throw new InvalidEventPatternException("anything-but list must not be empty");
    }
    for (const el of arg) {
      if (typeof el !== "string" && !isFiniteNum(el)) {
        throw new InvalidEventPatternException("anything-but list elements must be strings or numbers");
      }
    }
    return;
  }
  if (isPlainObj(arg)) {
    const entries = Object.entries(arg);
    if (entries.length === 1) {
      const [op, sub] = entries[0]!;
      if (
        (op === "prefix" || op === "suffix" || op === "equals-ignore-case" || op === "wildcard") &&
        typeof sub === "string"
      ) {
        return;
      }
    }
  }
  throw new InvalidEventPatternException("invalid anything-but operand");
}

function validateMatcher(item: unknown): void {
  if (item === null || typeof item === "string" || typeof item === "boolean" || isFiniteNum(item)) {
    return;
  }
  if (!isPlainObj(item)) {
    throw new InvalidEventPatternException("invalid pattern matcher element");
  }
  const entries = Object.entries(item);
  if (entries.length !== 1) {
    throw new InvalidEventPatternException("operator object must have exactly one key");
  }
  const [op, arg] = entries[0]!;
  switch (op) {
    case "prefix":
    case "suffix":
      if (typeof arg === "string") return;
      if (isPlainObj(arg) && Object.keys(arg).length === 1 && typeof arg["equals-ignore-case"] === "string") {
        return;
      }
      throw new InvalidEventPatternException(`${op} requires a string operand`);
    case "equals-ignore-case":
    case "wildcard":
      if (typeof arg !== "string") {
        throw new InvalidEventPatternException(`${op} requires a string operand`);
      }
      return;
    case "exists":
      if (typeof arg !== "boolean") {
        throw new InvalidEventPatternException("exists requires a boolean operand");
      }
      return;
    case "cidr":
      if (typeof arg !== "string" || parseCIDR(arg) === null) {
        throw new InvalidEventPatternException(`invalid cidr operand: ${String(arg)}`);
      }
      return;
    case "anything-but":
      validateAnythingBut(arg);
      return;
    case "numeric":
      validateNumeric(arg);
      return;
    default:
      throw new InvalidEventPatternException(`unknown pattern operator "${op}"`);
  }
}

function validatePatternObject(obj: unknown): Record<string, unknown> {
  if (!isPlainObj(obj) || Object.keys(obj).length === 0) {
    throw new InvalidEventPatternException("EventPattern must be a non-empty JSON object");
  }
  for (const [k, v] of Object.entries(obj)) {
    if (k === "$or") {
      if (!Array.isArray(v) || v.length === 0) {
        throw new InvalidEventPatternException("$or must be a non-empty array of pattern objects");
      }
      for (const br of v) validatePatternObject(br);
    } else if (isPlainObj(v)) {
      validatePatternObject(v);
    } else if (Array.isArray(v)) {
      if (v.length === 0) {
        throw new InvalidEventPatternException(`pattern array for "${k}" must not be empty`);
      }
      for (const m of v) validateMatcher(m);
    } else {
      throw new InvalidEventPatternException(`pattern value for "${k}" must be an array or object`);
    }
  }
  return obj;
}

function evalNumCmp(val: number, op: string, bound: number): boolean {
  switch (op) {
    case "=":
      return val === bound;
    case "!=":
      return val !== bound;
    case "<":
      return val < bound;
    case "<=":
      return val <= bound;
    case ">":
      return val > bound;
    case ">=":
      return val >= bound;
    default:
      return false;
  }
}

function matchLiteral(matcher: unknown, evVal: unknown): boolean {
  if (matcher === null) return evVal === null;
  if (typeof matcher === "boolean") return evVal === matcher;
  if (typeof matcher === "string") return evVal === matcher;
  if (isFiniteNum(matcher)) return isFiniteNum(evVal) && evVal === matcher;
  return false;
}

function matchOperator(opMap: Record<string, unknown>, evVal: unknown): boolean {
  const [op, arg] = Object.entries(opMap)[0]!;
  switch (op) {
    case "prefix":
      if (typeof evVal !== "string") return false;
      if (typeof arg === "string") return evVal.startsWith(arg);
      return evVal.toLowerCase().startsWith(String((arg as Record<string, unknown>)["equals-ignore-case"]).toLowerCase());
    case "suffix":
      if (typeof evVal !== "string") return false;
      if (typeof arg === "string") return evVal.endsWith(arg);
      return evVal.toLowerCase().endsWith(String((arg as Record<string, unknown>)["equals-ignore-case"]).toLowerCase());
    case "equals-ignore-case":
      return typeof evVal === "string" && evVal.toLowerCase() === String(arg).toLowerCase();
    case "wildcard":
      return typeof evVal === "string" && wildcardMatch(String(arg), evVal);
    case "cidr":
      return typeof evVal === "string" && cidrContains(String(arg), evVal);
    case "numeric": {
      if (!isFiniteNum(evVal)) return false;
      const arr = arg as unknown[];
      if (arr.length === 2) {
        return evalNumCmp(evVal, String(arr[0]), Number(arr[1]));
      }
      return (
        evalNumCmp(evVal, String(arr[0]), Number(arr[1])) &&
        evalNumCmp(evVal, String(arr[2]), Number(arr[3]))
      );
    }
    case "anything-but": {
      if (evVal === null || evVal === undefined) return false;
      if (typeof arg === "string") return typeof evVal === "string" && evVal !== arg;
      if (isFiniteNum(arg)) return isFiniteNum(evVal) && evVal !== arg;
      if (Array.isArray(arg)) return !arg.some((el) => matchLiteral(el, evVal));
      const [subOp, subVal] = Object.entries(arg as Record<string, unknown>)[0]!;
      if (typeof evVal !== "string") return false;
      if (subOp === "prefix") return !evVal.startsWith(String(subVal));
      if (subOp === "suffix") return !evVal.endsWith(String(subVal));
      if (subOp === "equals-ignore-case") return evVal.toLowerCase() !== String(subVal).toLowerCase();
      if (subOp === "wildcard") return !wildcardMatch(String(subVal), evVal);
      return false;
    }
    default:
      return false;
  }
}

function matchSingle(matcher: unknown, evVal: unknown, present: boolean): boolean {
  if (isPlainObj(matcher)) {
    if ("exists" in matcher) {
      return present === Boolean(matcher["exists"]);
    }
    if (!present) return false;
    if (Array.isArray(evVal)) {
      if ("anything-but" in matcher) {
        return evVal.length > 0 && evVal.every((el) => matchOperator(matcher, el));
      }
      return evVal.some((el) => matchOperator(matcher, el));
    }
    return matchOperator(matcher, evVal);
  }
  if (!present) return false;
  if (Array.isArray(evVal)) {
    return evVal.some((el) => matchLiteral(matcher, el));
  }
  return matchLiteral(matcher, evVal);
}

function matchObject(patObj: Record<string, unknown>, evObj: Record<string, unknown>): boolean {
  for (const [k, pv] of Object.entries(patObj)) {
    if (k === "$or") {
      const branches = pv as Record<string, unknown>[];
      if (!branches.some((br) => matchObject(br, evObj))) return false;
      continue;
    }
    const present = Object.prototype.hasOwnProperty.call(evObj, k);
    const evVal = evObj[k];
    if (isPlainObj(pv)) {
      if (!present) {
        if (!matchObject(pv, {})) return false;
        continue;
      }
      if (!isPlainObj(evVal) || !matchObject(pv, evVal)) return false;
    } else if (Array.isArray(pv)) {
      if (!pv.some((m) => matchSingle(m, evVal, present))) return false;
    } else {
      return false;
    }
  }
  return true;
}

export function validateEventPattern(patternJson: string): Record<string, unknown> {
  let parsed: unknown;
  try {
    parsed = JSON.parse(patternJson);
  } catch (err) {
    throw new InvalidEventPatternException(
      `invalid EventPattern JSON: ${err instanceof Error ? err.message : String(err)}`,
    );
  }
  return validatePatternObject(parsed);
}

export function matchEventPattern(patternJson: string, eventJson: string): boolean {
  const pat = validateEventPattern(patternJson);
  let ev: unknown;
  try {
    ev = JSON.parse(eventJson);
  } catch (err) {
    throw new ValidationException(
      `invalid Event JSON: ${err instanceof Error ? err.message : String(err)}`,
    );
  }
  if (!isPlainObj(ev)) {
    throw new ValidationException("Event must be a JSON object");
  }
  return matchObject(pat, ev);
}
