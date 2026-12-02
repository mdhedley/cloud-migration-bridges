import {
  type AttributeValueMap,
  type DynamoAttributeValue,
  bytesFromValue,
} from "./codec.js";
import { ValidationException } from "./errors.js";

type PathSeg = { readonly kind: "attr"; readonly name: string } | { readonly kind: "index"; readonly index: number };
type DocPath = readonly PathSeg[];

type SetExpr =
  | { readonly kind: "val"; readonly val: DynamoAttributeValue }
  | { readonly kind: "path"; readonly path: DocPath }
  | { readonly kind: "arith"; readonly op: "+" | "-"; readonly left: SetExpr; readonly right: SetExpr }
  | { readonly kind: "if_not_exists"; readonly path: DocPath; readonly fallback: SetExpr }
  | { readonly kind: "list_append"; readonly first: SetExpr; readonly second: SetExpr };

interface UpdatePlan {
  readonly sets: Array<{ readonly path: DocPath; readonly expr: SetExpr }>;
  readonly removes: DocPath[];
  readonly adds: Array<{ readonly path: DocPath; readonly val: DynamoAttributeValue }>;
  readonly deletes: Array<{ readonly path: DocPath; readonly val: DynamoAttributeValue }>;
}

type TokKind = "IDENT" | "NAME" | "VAL" | "NUM" | "SYM" | "EOF";

interface Tok {
  readonly kind: TokKind;
  readonly lit: string;
}

function tokenizeUpdate(expr: string): Tok[] {
  const toks: Tok[] = [];
  let i = 0;
  while (i < expr.length) {
    const ch = expr[i]!;
    if (/\s/.test(ch)) {
      i++;
      continue;
    }
    if (".,[]()=+-".includes(ch)) {
      toks.push({ kind: "SYM", lit: ch });
      i++;
      continue;
    }
    if (ch === "#" || ch === ":") {
      const start = i;
      i++;
      while (i < expr.length && /[A-Za-z0-9_-]/.test(expr[i]!)) {
        i++;
      }
      if (i === start + 1) {
        throw new ValidationException(`Invalid attribute placeholder at position ${start}`);
      }
      toks.push({ kind: ch === "#" ? "NAME" : "VAL", lit: expr.slice(start, i) });
      continue;
    }
    if (/[0-9]/.test(ch)) {
      const start = i;
      while (i < expr.length && /[0-9]/.test(expr[i]!)) i++;
      toks.push({ kind: "NUM", lit: expr.slice(start, i) });
      continue;
    }
    if (/[A-Za-z_]/.test(ch)) {
      const start = i;
      while (i < expr.length && /[A-Za-z0-9_-]/.test(expr[i]!)) i++;
      toks.push({ kind: "IDENT", lit: expr.slice(start, i) });
      continue;
    }
    throw new ValidationException(`Unexpected character '${ch}' in UpdateExpression`);
  }
  toks.push({ kind: "EOF", lit: "" });
  return toks;
}

const SECTION_KEYWORDS = new Set(["SET", "REMOVE", "ADD", "DELETE"]);

function isSectionKeyword(t: Tok): boolean {
  return t.kind === "IDENT" && SECTION_KEYWORDS.has(t.lit.toUpperCase());
}

function parseUpdatePlan(
  expr: string,
  names: Readonly<Record<string, string>>,
  values: Readonly<Record<string, DynamoAttributeValue>>,
): UpdatePlan {
  const trimmed = expr.trim();
  if (!trimmed) {
    throw new ValidationException("UpdateExpression cannot be empty");
  }
  const toks = tokenizeUpdate(trimmed);
  let pos = 0;
  const peek = (): Tok => toks[pos] ?? { kind: "EOF", lit: "" };
  const next = (): Tok => {
    const t = peek();
    if (pos < toks.length - 1) pos++;
    return t;
  };
  const expectSym = (sym: string): void => {
    const t = next();
    if (t.kind !== "SYM" || t.lit !== sym) {
      throw new ValidationException(`Expected '${sym}' in UpdateExpression, got '${t.lit}'`);
    }
  };
  const resolveAttr = (t: Tok): string => {
    if (t.kind === "NAME") {
      const resolved = names[t.lit];
      if (resolved === undefined) {
        throw new ValidationException(`ExpressionAttributeNames missing ${t.lit}`);
      }
      return resolved;
    }
    if (t.kind === "IDENT") {
      return t.lit;
    }
    throw new ValidationException(`Expected attribute name, got '${t.lit}'`);
  };
  const resolveVal = (t: Tok): DynamoAttributeValue => {
    if (t.kind !== "VAL") {
      throw new ValidationException(`Expected expression attribute value, got '${t.lit}'`);
    }
    const v = values[t.lit];
    if (!v) {
      throw new ValidationException(`ExpressionAttributeValues missing ${t.lit}`);
    }
    return v;
  };
  const parsePath = (): DocPath => {
    const first = resolveAttr(next());
    const segs: PathSeg[] = [{ kind: "attr", name: first }];
    while (true) {
      const p = peek();
      if (p.kind === "SYM" && p.lit === ".") {
        next();
        segs.push({ kind: "attr", name: resolveAttr(next()) });
        continue;
      }
      if (p.kind === "SYM" && p.lit === "[") {
        next();
        const idxTok = next();
        if (idxTok.kind !== "NUM") {
          throw new ValidationException(`Expected list index, got '${idxTok.lit}'`);
        }
        expectSym("]");
        segs.push({ kind: "index", index: Number.parseInt(idxTok.lit, 10) });
        continue;
      }
      break;
    }
    return segs;
  };

  const parseOperand = (): SetExpr => {
    const p = peek();
    if (p.kind === "VAL") {
      next();
      return { kind: "val", val: resolveVal(p) };
    }
    if (p.kind === "IDENT" && toks[pos + 1]?.kind === "SYM" && toks[pos + 1]?.lit === "(") {
      const fn = next().lit.toLowerCase();
      expectSym("(");
      if (fn === "if_not_exists") {
        const path = parsePath();
        expectSym(",");
        const fallback = parseOperand();
        expectSym(")");
        return { kind: "if_not_exists", path, fallback };
      }
      if (fn === "list_append") {
        const first = parseOperand();
        expectSym(",");
        const second = parseOperand();
        expectSym(")");
        return { kind: "list_append", first, second };
      }
      throw new ValidationException(`Unsupported UpdateExpression function '${fn}'`);
    }
    return { kind: "path", path: parsePath() };
  };

  const parseSetValue = (): SetExpr => {
    const left = parseOperand();
    const p = peek();
    if (p.kind === "SYM" && (p.lit === "+" || p.lit === "-")) {
      const op = next().lit as "+" | "-";
      const right = parseOperand();
      return { kind: "arith", op, left, right };
    }
    return left;
  };

  const seenSections = new Set<string>();
  const plan: UpdatePlan = { sets: [], removes: [], adds: [], deletes: [] };

  while (peek().kind !== "EOF") {
    const kwTok = next();
    if (!isSectionKeyword(kwTok)) {
      throw new ValidationException(`Invalid UpdateExpression section keyword '${kwTok.lit}'`);
    }
    const kw = kwTok.lit.toUpperCase();
    if (seenSections.has(kw)) {
      throw new ValidationException(`Duplicate ${kw} section in UpdateExpression`);
    }
    seenSections.add(kw);

    while (true) {
      if (kw === "SET") {
        const path = parsePath();
        expectSym("=");
        const exprNode = parseSetValue();
        plan.sets.push({ path, expr: exprNode });
      } else if (kw === "REMOVE") {
        plan.removes.push(parsePath());
      } else if (kw === "ADD") {
        const path = parsePath();
        const val = resolveVal(next());
        plan.adds.push({ path, val });
      } else if (kw === "DELETE") {
        const path = parsePath();
        const val = resolveVal(next());
        plan.deletes.push({ path, val });
      }
      const p = peek();
      if (p.kind === "SYM" && p.lit === ",") {
        next();
        continue;
      }
      break;
    }
  }
  return plan;
}

function getPath(item: AttributeValueMap, path: DocPath): DynamoAttributeValue | undefined {
  if (path.length === 0 || path[0]?.kind !== "attr") return undefined;
  let cur: DynamoAttributeValue | undefined = item[path[0].name];
  if (!cur) return undefined;
  for (let i = 1; i < path.length; i++) {
    const seg = path[i]!;
    if (seg.kind === "index") {
      if (!("L" in cur) || seg.index < 0 || seg.index >= cur.L.length) return undefined;
      cur = cur.L[seg.index];
    } else {
      if (!("M" in cur)) return undefined;
      cur = cur.M[seg.name];
    }
    if (!cur) return undefined;
  }
  return cur;
}

function setNested(cur: DynamoAttributeValue, rem: readonly PathSeg[], val: DynamoAttributeValue): DynamoAttributeValue {
  const seg = rem[0]!;
  if (rem.length === 1) {
    if (seg.kind === "index") {
      if (!("L" in cur)) throw new ValidationException("Path element is not a list");
      const list = [...cur.L];
      if (seg.index >= list.length) list.push(structuredClone(val));
      else list[seg.index] = structuredClone(val);
      return { L: list };
    }
    if (!("M" in cur)) throw new ValidationException("Path element is not a map");
    return { M: { ...cur.M, [seg.name]: structuredClone(val) } };
  }
  if (seg.kind === "index") {
    if (!("L" in cur) || seg.index < 0 || seg.index >= cur.L.length) {
      throw new ValidationException("List index out of bounds");
    }
    const list = [...cur.L];
    list[seg.index] = setNested(list[seg.index]!, rem.slice(1), val);
    return { L: list };
  }
  if (!("M" in cur)) throw new ValidationException("Path element is not a map");
  const child = cur.M[seg.name];
  if (!child) throw new ValidationException("Document path missing intermediate map key");
  return { M: { ...cur.M, [seg.name]: setNested(child, rem.slice(1), val) } };
}

function setPath(item: AttributeValueMap, path: DocPath, val: DynamoAttributeValue): void {
  if (path.length === 0 || path[0]?.kind !== "attr") {
    throw new ValidationException("Invalid path target");
  }
  if (path.length === 1) {
    item[path[0].name] = structuredClone(val);
    return;
  }
  const root = item[path[0].name];
  if (!root) throw new ValidationException(`Document path '${path[0].name}' does not exist`);
  item[path[0].name] = setNested(root, path.slice(1), val);
}

function removeNested(cur: DynamoAttributeValue, rem: readonly PathSeg[]): DynamoAttributeValue {
  const seg = rem[0]!;
  if (rem.length === 1) {
    if (seg.kind === "index") {
      if (!("L" in cur) || seg.index < 0 || seg.index >= cur.L.length) return cur;
      return { L: [...cur.L.slice(0, seg.index), ...cur.L.slice(seg.index + 1)] };
    }
    if (!("M" in cur)) return cur;
    const copy = { ...cur.M };
    delete copy[seg.name];
    return { M: copy };
  }
  if (seg.kind === "index") {
    if (!("L" in cur) || seg.index < 0 || seg.index >= cur.L.length) return cur;
    const list = [...cur.L];
    list[seg.index] = removeNested(list[seg.index]!, rem.slice(1));
    return { L: list };
  }
  if (!("M" in cur) || !cur.M[seg.name]) return cur;
  return { M: { ...cur.M, [seg.name]: removeNested(cur.M[seg.name]!, rem.slice(1)) } };
}

function removePath(item: AttributeValueMap, path: DocPath): void {
  if (path.length === 0 || path[0]?.kind !== "attr") return;
  if (path.length === 1) {
    delete item[path[0].name];
    return;
  }
  const root = item[path[0].name];
  if (!root) return;
  item[path[0].name] = removeNested(root, path.slice(1));
}

function addNumericStrings(a: string, b: string, sub = false): string {
  if (/^-?(?:0|[1-9]\d*)$/.test(a) && /^-?(?:0|[1-9]\d*)$/.test(b)) {
    const res = sub ? BigInt(a) - BigInt(b) : BigInt(a) + BigInt(b);
    return res.toString();
  }
  const res = sub ? Number(a) - Number(b) : Number(a) + Number(b);
  if (!Number.isFinite(res)) throw new ValidationException("Numeric arithmetic overflow");
  return String(res);
}

function evalSetExpr(expr: SetExpr, item: AttributeValueMap): DynamoAttributeValue {
  switch (expr.kind) {
    case "val":
      return expr.val;
    case "path": {
      const v = getPath(item, expr.path);
      if (!v) throw new ValidationException("Path referenced in SET RHS does not exist");
      return v;
    }
    case "if_not_exists": {
      const existing = getPath(item, expr.path);
      return existing ?? evalSetExpr(expr.fallback, item);
    }
    case "list_append": {
      const a = evalSetExpr(expr.first, item);
      const b = evalSetExpr(expr.second, item);
      if (!("L" in a) || !("L" in b)) {
        throw new ValidationException("list_append requires List operands");
      }
      return { L: [...a.L, ...b.L] };
    }
    case "arith": {
      const l = evalSetExpr(expr.left, item);
      const r = evalSetExpr(expr.right, item);
      if (!("N" in l) || !("N" in r)) {
        throw new ValidationException("Arithmetic '+'/'-' requires Number operands");
      }
      return { N: addNumericStrings(l.N, r.N, expr.op === "-") };
    }
  }
}

export function applyUpdateExpression(
  orig: AttributeValueMap,
  updateExpression: string,
  names: Readonly<Record<string, string>> = {},
  values: Readonly<Record<string, DynamoAttributeValue>> = {},
): AttributeValueMap {
  const plan = parseUpdatePlan(updateExpression, names, values);
  const next: AttributeValueMap = structuredClone(orig);

  for (const s of plan.sets) {
    const val = evalSetExpr(s.expr, next);
    setPath(next, s.path, val);
  }
  for (const r of plan.removes) {
    removePath(next, r);
  }
  for (const a of plan.adds) {
    const cur = getPath(next, a.path);
    if ("N" in a.val) {
      if (!cur) setPath(next, a.path, a.val);
      else {
        if (!("N" in cur)) throw new ValidationException("ADD numeric requires existing Number");
        setPath(next, a.path, { N: addNumericStrings(cur.N, a.val.N, false) });
      }
    } else if ("SS" in a.val) {
      if (!cur) setPath(next, a.path, a.val);
      else {
        if (!("SS" in cur)) throw new ValidationException("ADD SS requires existing SS");
        setPath(next, a.path, { SS: Array.from(new Set([...cur.SS, ...a.val.SS])).sort() });
      }
    } else if ("NS" in a.val) {
      if (!cur) setPath(next, a.path, a.val);
      else {
        if (!("NS" in cur)) throw new ValidationException("ADD NS requires existing NS");
        setPath(next, a.path, { NS: Array.from(new Set([...cur.NS, ...a.val.NS])) });
      }
    } else if ("BS" in a.val) {
      if (!cur) setPath(next, a.path, a.val);
      else {
        if (!("BS" in cur)) throw new ValidationException("ADD BS requires existing BS");
        const seen = new Set(cur.BS.map((b) => Buffer.from(bytesFromValue(b)).toString("base64")));
        for (const b of a.val.BS) {
          seen.add(Buffer.from(bytesFromValue(b)).toString("base64"));
        }
        setPath(next, a.path, { BS: Array.from(seen) });
      }
    } else {
      throw new ValidationException("ADD supports only Number or Set types");
    }
  }
  for (const d of plan.deletes) {
    const cur = getPath(next, d.path);
    if (!cur) continue;
    if ("SS" in d.val && "SS" in cur) {
      const rm = new Set(d.val.SS);
      const kept = cur.SS.filter((s) => !rm.has(s));
      if (kept.length === 0) removePath(next, d.path);
      else setPath(next, d.path, { SS: kept.sort() });
    } else if ("NS" in d.val && "NS" in cur) {
      const rm = new Set(d.val.NS);
      const kept = cur.NS.filter((n) => !rm.has(n));
      if (kept.length === 0) removePath(next, d.path);
      else setPath(next, d.path, { NS: kept });
    } else if ("BS" in d.val && "BS" in cur) {
      const rm = new Set(d.val.BS.map((b) => Buffer.from(bytesFromValue(b)).toString("base64")));
      const kept = cur.BS.filter((b) => !rm.has(Buffer.from(bytesFromValue(b)).toString("base64")));
      if (kept.length === 0) removePath(next, d.path);
      else setPath(next, d.path, { BS: kept });
    } else {
      throw new ValidationException("DELETE requires matching Set types");
    }
  }

  return next;
}
