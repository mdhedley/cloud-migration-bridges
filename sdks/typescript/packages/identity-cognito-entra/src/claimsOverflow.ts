import { InvalidParameterException, ValidationException } from "./errors.js";

export const CLAIMS_OVERFLOW_MAX_BYTES = 950;
export const HARD_CLAIMS_CEILING_BYTES = 1000;
export const CLAIMS_OVERFLOW_COLLECTION = "_bridge_idp_claims";

const RESERVED_KEYS = new Set([
  "claims_overflow",
  "claims_ref",
  "oid",
  "tid",
  "sub",
  "cognito:username",
]);

const PRIORITY_ARRAY_KEYS = ["cognito:groups", "roles", "scp"];

export function compactJsonByteLength(claims: Record<string, unknown>): number {
  return Buffer.byteLength(JSON.stringify(claims), "utf8");
}

export function deepCopyClaims<T>(val: T): T {
  return structuredClone(val);
}

function pickLargestArrayKey(claims: Record<string, unknown>): [string, unknown[]] | undefined {
  let bestKey: string | undefined;
  let bestArr: unknown[] | undefined;
  let bestBytes = -1;

  const inspect = (k: string) => {
    const v = claims[k];
    if (!Array.isArray(v) || v.length === 0) return;
    const len = Buffer.byteLength(JSON.stringify(v), "utf8");
    if (len > bestBytes) {
      bestBytes = len;
      bestKey = k;
      bestArr = v;
    }
  };

  for (const k of PRIORITY_ARRAY_KEYS) {
    inspect(k);
  }
  const others = Object.keys(claims)
    .filter((k) => !PRIORITY_ARRAY_KEYS.includes(k))
    .sort();
  for (const k of others) {
    inspect(k);
  }
  return bestKey && bestArr ? [bestKey, bestArr] : undefined;
}

export interface ClaimsBudgetResult {
  readonly trimmedClaims: Record<string, unknown>;
  readonly fullClaims: Record<string, unknown>;
  readonly overflow: boolean;
  readonly claimsRef?: string;
}

export function enforceClaimsBudget(
  uid: string,
  claims: Record<string, unknown>,
  maxBytes = CLAIMS_OVERFLOW_MAX_BYTES,
): ClaimsBudgetResult {
  if (!Number.isInteger(maxBytes) || maxBytes <= 0 || maxBytes > HARD_CLAIMS_CEILING_BYTES) {
    throw new InvalidParameterException("claims_overflow_max_bytes must be in [1, 1000]");
  }

  const normalized = deepCopyClaims(claims ?? {});
  const cleanUid = (uid ?? "").trim();
  if (cleanUid && normalized["oid"] === undefined) {
    normalized["oid"] = cleanUid;
  }

  if (compactJsonByteLength(normalized) <= maxBytes) {
    return {
      trimmedClaims: normalized,
      fullClaims: deepCopyClaims(normalized),
      overflow: false,
    };
  }

  const fullClaims = deepCopyClaims(normalized);
  const trimmed = deepCopyClaims(normalized);
  const cleanSub = typeof trimmed["sub"] === "string" ? trimmed["sub"].trim() : "";
  const cleanOid = typeof trimmed["oid"] === "string" ? trimmed["oid"].trim() : "";
  const ref = cleanUid || cleanSub || cleanOid || "unknown";

  trimmed["claims_overflow"] = true;
  trimmed["claims_ref"] = ref;

  while (compactJsonByteLength(trimmed) > maxBytes) {
    const largest = pickLargestArrayKey(trimmed);
    if (largest) {
      const [arrKey, arr] = largest;
      let lo = 0;
      let hi = arr.length - 1;
      let best = -1;
      while (lo <= hi) {
        const mid = Math.floor((lo + hi) / 2);
        trimmed[arrKey] = arr.slice(0, mid);
        if (compactJsonByteLength(trimmed) <= maxBytes) {
          best = mid;
          lo = mid + 1;
        } else {
          hi = mid - 1;
        }
      }
      if (best > 0) {
        trimmed[arrKey] = arr.slice(0, best);
        break;
      }
      if (RESERVED_KEYS.has(arrKey)) {
        trimmed[arrKey] = [];
      } else {
        delete trimmed[arrKey];
      }
      continue;
    }

    const nonReserved = Object.keys(trimmed)
      .filter((k) => !RESERVED_KEYS.has(k))
      .sort();
    const emptyArrKey = nonReserved.find((k) => Array.isArray(trimmed[k]) && (trimmed[k] as unknown[]).length === 0);
    if (emptyArrKey) {
      delete trimmed[emptyArrKey];
      continue;
    }
    if (nonReserved.length > 0) {
      delete trimmed[nonReserved[0]!];
      continue;
    }
    break;
  }

  const finalBytes = compactJsonByteLength(trimmed);
  if (finalBytes > HARD_CLAIMS_CEILING_BYTES || finalBytes > maxBytes) {
    throw new ValidationException("Reserved claims alone exceed custom claims byte ceiling");
  }

  return {
    trimmedClaims: trimmed,
    fullClaims,
    overflow: true,
    claimsRef: ref,
  };
}
