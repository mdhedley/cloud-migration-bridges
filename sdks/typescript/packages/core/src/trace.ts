import { createHash } from "node:crypto";
import { trimGoSpace } from "./whitespace.js";

export const HEADER_W3C_TRACEPARENT = "traceparent";
export const HEADER_W3C_TRACESTATE = "tracestate";
export const HEADER_AWS_XRAY_TRACE_ID = "X-Amzn-Trace-Id";
export const HEADER_AZURE_DIAGNOSTIC_ID = "Diagnostic-Id";
export const HEADER_AZURE_REQUEST_ID = "Request-Id";
export const HEADER_GCP_CLOUD_TRACE_CTX = "X-Cloud-Trace-Context";

const ZERO_TRACE_ID = "0".repeat(32);
const ZERO_SPAN_ID = "0".repeat(16);
const MAX_UINT64 = (1n << 64n) - 1n;
const DEC_DIGITS_RE = /^[0-9]+$/;

export interface TraceContext {
  readonly traceId: string;
  readonly spanId: string;
  readonly traceFlags: number;
}

function isLowerHex(s: string): boolean {
  for (let i = 0; i < s.length; i++) {
    const c = s.charCodeAt(i);
    const isDigit = c >= 0x30 && c <= 0x39;
    const isLower = c >= 0x61 && c <= 0x66;
    if (!isDigit && !isLower) {
      return false;
    }
  }
  return true;
}

function deriveFallbackSpanId(traceId: string): string {
  const sid = traceId.slice(16, 32);
  return sid === ZERO_SPAN_ID ? "0000000000000001" : sid;
}

export function isValidTraceContext(tc: TraceContext): boolean {
  return (
    tc.traceId.length === 32 &&
    isLowerHex(tc.traceId) &&
    tc.traceId !== ZERO_TRACE_ID &&
    tc.spanId.length === 16 &&
    isLowerHex(tc.spanId) &&
    tc.spanId !== ZERO_SPAN_ID &&
    Number.isInteger(tc.traceFlags) &&
    tc.traceFlags >= 0 &&
    tc.traceFlags <= 0xff
  );
}

export function isTraceSampled(tc: TraceContext): boolean {
  return (tc.traceFlags & 0x01) !== 0;
}

export function parseW3CTraceparent(raw: string): TraceContext {
  const s = trimGoSpace(raw);
  const parts = s.split("-");
  if (parts.length !== 4) {
    throw new Error("traceparent must have 4 dash-separated segments");
  }
  const [ver, tid, sid, flagsHex] = parts as [string, string, string, string];
  if (ver.length !== 2 || !isLowerHex(ver) || ver === "ff") {
    throw new Error(`invalid traceparent version "${ver}"`);
  }
  if (tid.length !== 32 || !isLowerHex(tid) || tid === ZERO_TRACE_ID) {
    throw new Error("invalid traceparent trace-id");
  }
  if (sid.length !== 16 || !isLowerHex(sid) || sid === ZERO_SPAN_ID) {
    throw new Error("invalid traceparent parent-id");
  }
  if (flagsHex.length !== 2 || !isLowerHex(flagsHex)) {
    throw new Error("invalid traceparent flags");
  }
  return Object.freeze({
    traceId: tid,
    spanId: sid,
    traceFlags: Number.parseInt(flagsHex, 16),
  });
}

export function formatW3CTraceparent(tc: TraceContext): string {
  if (!isValidTraceContext(tc)) {
    throw new Error("invalid trace context");
  }
  const flagsHex = tc.traceFlags.toString(16).padStart(2, "0");
  return `00-${tc.traceId}-${tc.spanId}-${flagsHex}`;
}

export function parseXRayTraceId(raw: string): TraceContext {
  const s = trimGoSpace(raw);
  if (!s) {
    throw new Error("empty X-Amzn-Trace-Id");
  }

  let rootVal = "";
  let parentVal = "";
  let sampledVal = "";
  let hasSampled = false;

  for (const rawSeg of s.split(";")) {
    const seg = trimGoSpace(rawSeg);
    if (!seg) continue;
    const eq = seg.indexOf("=");
    if (eq < 0) continue;
    const k = trimGoSpace(seg.slice(0, eq)).toLowerCase();
    const v = trimGoSpace(seg.slice(eq + 1));
    if (k === "root") {
      rootVal = v;
    } else if (k === "parent") {
      parentVal = v;
    } else if (k === "sampled") {
      sampledVal = v;
      hasSampled = true;
    }
  }

  if (!rootVal) {
    throw new Error("X-Amzn-Trace-Id missing Root");
  }
  const rootParts = rootVal.split("-");
  if (
    rootParts.length !== 3 ||
    rootParts[0] !== "1" ||
    rootParts[1]?.length !== 8 ||
    rootParts[2]?.length !== 24
  ) {
    throw new Error(`invalid X-Ray Root "${rootVal}"`);
  }
  const tid = (rootParts[1] + rootParts[2]).toLowerCase();
  if (!isLowerHex(tid) || tid === ZERO_TRACE_ID) {
    throw new Error("invalid or zero X-Ray TraceID");
  }

  let sid: string;
  if (parentVal) {
    const lowerParent = parentVal.toLowerCase();
    if (lowerParent.length !== 16 || !isLowerHex(lowerParent) || lowerParent === ZERO_SPAN_ID) {
      throw new Error(`invalid X-Ray Parent "${parentVal}"`);
    }
    sid = lowerParent;
  } else {
    sid = deriveFallbackSpanId(tid);
  }

  let flags = 0x00;
  if (hasSampled) {
    if (sampledVal === "1") {
      flags = 0x01;
    } else if (sampledVal === "0" || sampledVal === "?" || sampledVal === "") {
      flags = 0x00;
    } else {
      throw new Error(`invalid X-Ray Sampled="${sampledVal}"`);
    }
  }

  return Object.freeze({ traceId: tid, spanId: sid, traceFlags: flags });
}

export function formatXRayTraceId(tc: TraceContext): string {
  if (!isValidTraceContext(tc)) {
    throw new Error("invalid trace context");
  }
  const sampled = isTraceSampled(tc) ? 1 : 0;
  return `Root=1-${tc.traceId.slice(0, 8)}-${tc.traceId.slice(8, 32)};Parent=${tc.spanId};Sampled=${sampled}`;
}

function sha256PrefixNonZeroHex(input: string, byteLen: number): string {
  const digest = Buffer.from(createHash("sha256").update(input, "utf8").digest().subarray(0, byteLen));
  if (digest.every((b) => b === 0)) {
    digest[byteLen - 1] = 1;
  }
  return digest.toString("hex");
}

export function parseAzureDiagnosticId(raw: string): TraceContext {
  const s = trimGoSpace(raw);
  if (!s) {
    throw new Error("empty Azure Diagnostic-Id");
  }
  if (!s.startsWith("|")) {
    return parseW3CTraceparent(s);
  }

  let trimmed = s.slice(1);
  while (trimmed.endsWith(".") || trimmed.endsWith("_")) {
    trimmed = trimmed.slice(0, -1);
  }
  if (!trimmed) {
    throw new Error("empty hierarchical Azure Request-Id");
  }

  const segs = trimmed.split(".");
  const root = segs[0] ?? "";
  if (!root) {
    throw new Error("empty root in Azure Request-Id");
  }

  const lowerRoot = root.toLowerCase();
  const tid =
    lowerRoot.length === 32 && isLowerHex(lowerRoot) && lowerRoot !== ZERO_TRACE_ID
      ? lowerRoot
      : sha256PrefixNonZeroHex(root, 16);

  let sid = "";
  if (segs.length >= 2) {
    const last = segs[segs.length - 1] ?? "";
    const lowerLast = last.toLowerCase();
    if (lowerLast.length === 16 && isLowerHex(lowerLast) && lowerLast !== ZERO_SPAN_ID) {
      sid = lowerLast;
    }
  }
  if (!sid) {
    sid = sha256PrefixNonZeroHex(s, 8);
  }

  return Object.freeze({ traceId: tid, spanId: sid, traceFlags: 0x01 });
}

export function formatAzureDiagnosticId(tc: TraceContext): string {
  return formatW3CTraceparent(tc);
}

export function formatAzureLegacyRequestId(tc: TraceContext): string {
  if (!isValidTraceContext(tc)) {
    throw new Error("invalid trace context");
  }
  return `|${tc.traceId}.${tc.spanId}.`;
}

export function parseCloudTraceContext(raw: string): TraceContext {
  const s = trimGoSpace(raw);
  if (!s) {
    throw new Error("empty X-Cloud-Trace-Context");
  }

  const semi = s.indexOf(";");
  const traceAndSpan = semi >= 0 ? s.slice(0, semi) : s;
  const opts = semi >= 0 ? s.slice(semi + 1) : "";
  const hasOpts = semi >= 0;

  const slash = traceAndSpan.indexOf("/");
  if (slash < 0) {
    throw new Error("X-Cloud-Trace-Context missing '/'");
  }

  const tid = trimGoSpace(traceAndSpan.slice(0, slash)).toLowerCase();
  if (tid.length !== 32 || !isLowerHex(tid) || tid === ZERO_TRACE_ID) {
    throw new Error("invalid Cloud Trace trace-id");
  }

  const spanDec = trimGoSpace(traceAndSpan.slice(slash + 1));
  if (!DEC_DIGITS_RE.test(spanDec)) {
    throw new Error(`invalid Cloud Trace span-id "${spanDec}"`);
  }
  const spanU64 = BigInt(spanDec);
  if (spanU64 < 0n || spanU64 > MAX_UINT64) {
    throw new Error(`Cloud Trace span-id out of uint64 range: "${spanDec}"`);
  }

  const sid =
    spanU64 === 0n ? deriveFallbackSpanId(tid) : spanU64.toString(16).padStart(16, "0");

  let flags = 0x00;
  if (hasOpts) {
    for (const rawTok of opts.split(";")) {
      const tok = trimGoSpace(rawTok);
      if (tok.startsWith("o=")) {
        const val = tok.slice(2);
        if (val === "1") {
          flags = 0x01;
        } else if (val === "0") {
          flags = 0x00;
        } else {
          throw new Error(`invalid Cloud Trace option "${tok}"`);
        }
      }
    }
  }

  return Object.freeze({ traceId: tid, spanId: sid, traceFlags: flags });
}

export function formatCloudTraceContext(tc: TraceContext): string {
  if (!isValidTraceContext(tc)) {
    throw new Error("invalid trace context");
  }
  const spanU64 = BigInt(`0x${tc.spanId}`);
  const sampled = isTraceSampled(tc) ? 1 : 0;
  return `${tc.traceId}/${spanU64.toString(10)};o=${sampled}`;
}

function getHeaderFold(headers: Readonly<Record<string, string | undefined>>, target: string): string {
  const direct = headers[target];
  if (direct) return direct;
  const lowerTarget = target.toLowerCase();
  const lowerVal = headers[lowerTarget];
  if (lowerVal) return lowerVal;
  for (const [k, v] of Object.entries(headers)) {
    if (k.toLowerCase() === lowerTarget && v) {
      return v;
    }
  }
  return "";
}

export function extractTraceContext(
  headers?: Readonly<Record<string, string | undefined>> | null,
): TraceContext | undefined {
  if (!headers) {
    return undefined;
  }
  const candidates: ReadonlyArray<readonly [string, (raw: string) => TraceContext]> = [
    [HEADER_W3C_TRACEPARENT, parseW3CTraceparent],
    [HEADER_AWS_XRAY_TRACE_ID, parseXRayTraceId],
    [HEADER_AZURE_DIAGNOSTIC_ID, parseAzureDiagnosticId],
    [HEADER_AZURE_REQUEST_ID, parseAzureDiagnosticId],
    [HEADER_GCP_CLOUD_TRACE_CTX, parseCloudTraceContext],
  ];
  for (const [name, parser] of candidates) {
    const raw = getHeaderFold(headers, name);
    if (raw) {
      try {
        return parser(raw);
      } catch {
        continue;
      }
    }
  }
  return undefined;
}

export function normalizeTraceId(raw: string): string {
  const s = trimGoSpace(raw);
  if (!s) return "";
  const lower = s.toLowerCase();
  if (lower.length === 32 && isLowerHex(lower) && lower !== ZERO_TRACE_ID) {
    return lower;
  }
  for (const parser of [
    parseW3CTraceparent,
    parseXRayTraceId,
    parseAzureDiagnosticId,
    parseCloudTraceContext,
  ]) {
    try {
      return parser(s).traceId;
    } catch {
      continue;
    }
  }
  return "";
}
