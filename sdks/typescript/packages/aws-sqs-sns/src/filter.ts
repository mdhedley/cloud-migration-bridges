import { BridgeKernelError, evalSnsFilter } from "@cloud-migration-bridges/core";
import type { MessageAttributeValue } from "./md5.js";

export const MAX_PUBSUB_FILTER_BYTES = 256;

export type { MessageAttributeValue };
export type FilterScope = "MessageAttributes" | "MessageBody";

export function matchesFilterPolicy(
  policy: Record<string, unknown> | string | undefined,
  attributes?: Record<string, unknown>,
  options: { readonly body?: string; readonly scope?: FilterScope } = {},
): boolean {
  if (!policy) {
    return true;
  }
  if (typeof policy === "object" && (Array.isArray(policy) || Object.keys(policy).length === 0)) {
    return !Array.isArray(policy);
  }
  try {
    return evalSnsFilter({
      op: "match",
      policy,
      scope: options.scope ?? "MessageAttributes",
      ...(options.body !== undefined ? { body: options.body } : {}),
      ...(attributes !== undefined ? { attributes } : {}),
    });
  } catch (err) {
    if (err instanceof BridgeKernelError) {
      return false;
    }
    throw err;
  }
}

export function matchesFilterPolicyBatch(
  policy: Record<string, unknown> | string | undefined,
  docs: readonly {
    readonly body?: string;
    readonly attributes?: Record<string, unknown>;
  }[],
  scope: FilterScope = "MessageAttributes",
): number[] {
  if (!policy) {
    return docs.map((_, idx) => idx);
  }
  return evalSnsFilter({
    op: "batch",
    policy,
    scope,
    docs,
  });
}

export function compilePubSubFilter(
  policy: Record<string, unknown> | string | undefined,
  scope: FilterScope = "MessageAttributes",
): string {
  if (!policy || scope === "MessageBody") {
    return "";
  }
  try {
    const res = evalSnsFilter({
      op: "compile",
      policy,
      scope,
    });
    return res.ok ? res.compiled : "";
  } catch (err) {
    if (err instanceof BridgeKernelError) {
      return "";
    }
    throw err;
  }
}
