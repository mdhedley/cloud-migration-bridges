import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";
import { type FilterScope, compilePubSubFilter, matchesFilterPolicy } from "../src/index.js";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = path.resolve(__dirname, "..", "..", "..", "..", "..");
const GOLDEN_PATH = path.join(
  REPO_ROOT,
  "conformance",
  "vectors",
  "queries",
  "sns-eventbridge-pattern.golden.json",
);

function encodePubSubAttributes(attrs: Record<string, unknown>): Record<string, string> {
  const out: Record<string, string> = {};
  for (const [k, av] of Object.entries(attrs)) {
    if (av && typeof av === "object" && "DataType" in av) {
      const m = av as { DataType?: string; StringValue?: string };
      out[`_t.${k}`] = String(m.DataType ?? "String");
      out[k] = String(m.StringValue ?? "");
    } else {
      out[`_t.${k}`] = "String";
      out[k] = String(av ?? "");
    }
  }
  return out;
}

type PsTok = { kind: string; lit: string };

function tokenizePubSubFilter(expr: string): PsTok[] {
  const out: PsTok[] = [];
  let i = 0;
  while (i < expr.length) {
    const c = expr[i]!;
    if (/\s/.test(c)) {
      i++;
      continue;
    }
    if ("(),:.=".includes(c)) {
      out.push({ kind: c, lit: c });
      i++;
      continue;
    }
    if (expr.slice(i, i + 2) === "!=") {
      out.push({ kind: "!=", lit: "!=" });
      i += 2;
      continue;
    }
    if (c === '"') {
      let j = i + 1;
      let esc = false;
      while (j < expr.length) {
        const ch = expr[j]!;
        if (esc) {
          esc = false;
          j++;
          continue;
        }
        if (ch === "\\") {
          esc = true;
          j++;
          continue;
        }
        if (ch === '"') {
          j++;
          break;
        }
        j++;
      }
      out.push({ kind: "STR", lit: JSON.parse(expr.slice(i, j)) as string });
      i = j;
      continue;
    }
    if (/[A-Za-z0-9_-]/.test(c)) {
      const start = i;
      while (i < expr.length && /[A-Za-z0-9_-]/.test(expr[i]!)) i++;
      out.push({ kind: "ID", lit: expr.slice(start, i) });
      continue;
    }
    throw new Error(`Unexpected char '${c}' at ${i}`);
  }
  out.push({ kind: "EOF", lit: "" });
  return out;
}

function evalPubSubFilter(expr: string, psAttrs: Record<string, string>): boolean {
  if (!expr.trim()) return true;
  const toks = tokenizePubSubFilter(expr);
  let pos = 0;
  const peek = () => toks[pos] ?? { kind: "EOF", lit: "" };
  const next = () => {
    const t = peek();
    if (pos < toks.length - 1) pos++;
    return t;
  };
  const parseOr = (): ((a: Record<string, string>) => boolean) => {
    let left = parseAnd();
    while (peek().kind === "ID" && peek().lit === "OR") {
      next();
      const right = parseAnd();
      const prev = left;
      left = (a) => prev(a) || right(a);
    }
    return left;
  };
  const parseAnd = (): ((a: Record<string, string>) => boolean) => {
    let left = parseNot();
    while (peek().kind === "ID" && peek().lit === "AND") {
      next();
      const right = parseNot();
      const prev = left;
      left = (a) => prev(a) && right(a);
    }
    return left;
  };
  const parseNot = (): ((a: Record<string, string>) => boolean) => {
    if (peek().kind === "ID" && peek().lit === "NOT") {
      next();
      const inner = parseNot();
      return (a) => !inner(a);
    }
    return parsePrimary();
  };
  const parsePrimary = (): ((a: Record<string, string>) => boolean) => {
    const t = peek();
    if (t.kind === "(") {
      next();
      const inner = parseOr();
      if (next().kind !== ")") throw new Error("Expected ')'");
      return inner;
    }
    if (t.kind === "ID" && t.lit === "hasPrefix") {
      next();
      if (next().kind !== "(") throw new Error("Expected '('");
      if (next().lit !== "attributes" || next().kind !== ".") throw new Error("Expected attributes.");
      const kt = next();
      if ((kt.kind !== "ID" && kt.kind !== "STR") || next().kind !== ",") throw new Error("Expected key,");
      const st = next();
      if (st.kind !== "STR" || next().kind !== ")") throw new Error("Expected str)");
      return (a) => kt.lit in a && a[kt.lit]!.startsWith(st.lit);
    }
    if (t.kind === "ID" && t.lit === "attributes") {
      next();
      const sep = next();
      if (sep.kind === ":") {
        const kt = next();
        return (a) => kt.lit in a;
      }
      if (sep.kind === ".") {
        const kt = next();
        const op = next();
        const st = next();
        if (op.kind === "=") return (a) => kt.lit in a && a[kt.lit] === st.lit;
        if (op.kind === "!=") return (a) => kt.lit in a && a[kt.lit] !== st.lit;
      }
    }
    throw new Error(`Unexpected token ${t.kind}:${t.lit}`);
  };
  const fn = parseOr();
  if (peek().kind !== "EOF") throw new Error("Trailing tokens");
  return fn(psAttrs);
}

describe("aws-sqs-sns Stage 2 SNS FilterPolicy & Pub/Sub compiler parity", () => {
  it("matches all 100 aws/event-ruler sns-filter golden vectors and Pub/Sub soundness", () => {
    if (!fs.existsSync(GOLDEN_PATH)) {
      return;
    }
    const golden = JSON.parse(fs.readFileSync(GOLDEN_PATH, "utf-8")) as {
      vectors: Array<{
        id: string;
        subMode: string;
        input: {
          policy: Record<string, unknown> | string;
          scope?: FilterScope;
          messageAttributes?: Record<string, unknown>;
          messageBody?: unknown;
        };
        expected: { matched: boolean };
      }>;
    };

    let executed = 0;
    for (const vec of golden.vectors) {
      if (vec.subMode !== "sns-filter") continue;
      executed++;
      const scope: FilterScope = vec.input.scope ?? "MessageAttributes";
      const bodyStr =
        typeof vec.input.messageBody === "string"
          ? vec.input.messageBody
          : vec.input.messageBody !== undefined
            ? JSON.stringify(vec.input.messageBody)
            : "";
      const attrs = vec.input.messageAttributes ?? {};
      const got = matchesFilterPolicy(vec.input.policy, attrs, { body: bodyStr, scope });
      expect(got, `[${vec.id}]`).toBe(vec.expected.matched);

      const compiled = compilePubSubFilter(vec.input.policy, scope);
      if (compiled) {
        expect(Buffer.byteLength(compiled, "utf8")).toBeLessThanOrEqual(256);
        const psMatch = evalPubSubFilter(compiled, encodePubSubAttributes(attrs));
        expect(!(got && !psMatch), `[${vec.id}] soundness violation: ${compiled}`).toBe(true);
      }
    }
    expect(executed).toBe(100);

    // Explicit checks for wildcard, anything-but wildcard, exists, key quoting, numeric, >256B
    expect(
      matchesFilterPolicy(
        { event: [{ wildcard: "order.*.created" }], sku: [{ "anything-but": { wildcard: "test-*" } }] },
        {
          event: { DataType: "String", StringValue: "order.eu.created" },
          sku: { DataType: "String", StringValue: "prod-123" },
        },
      ),
    ).toBe(true);
    expect(
      matchesFilterPolicy(
        { sku: [{ "anything-but": { wildcard: "test-*" } }] },
        { sku: { DataType: "String", StringValue: "test-999" } },
      ),
    ).toBe(false);
    expect(compilePubSubFilter({ price: [10] })).toBe("");
    expect(compilePubSubFilter({ "my-key": [{ exists: true }], status: [{ "anything-but": ["closed"] }] })).toBe(
      'attributes:"my-key" AND ((attributes:status AND attributes.status != "closed") OR attributes."_t.status" = "String.Array")',
    );
    expect(compilePubSubFilter({ k: ["a".repeat(250)] })).toBe("");
  });
});
