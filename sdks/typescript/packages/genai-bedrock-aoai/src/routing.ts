import { createHash } from "node:crypto";
import { ValidationException } from "./errors.js";

const CLAUDE_RE = /^(?:(?:us|eu|apac)\.)?anthropic\.claude-.*$/;
const EMBED_RE = /^(?:amazon\.titan-embed-|cohere\.embed-|text-embedding-).*$/;
const FLASH_RE = /^(?:gpt-4o-mini|gpt-4\.1-mini|amazon\.nova-lite|amazon\.nova-micro).*$/;

const STRIPPED_SCHEMA_KEYS = new Set([
  "$schema",
  "$id",
  "$defs",
  "$comment",
  "additionalProperties",
  "strict",
]);

export interface ModelTarget {
  readonly sourceModel: string;
  readonly publisher: "google" | "anthropic";
  readonly modelId: string;
  readonly endpointMode: string;
  readonly resourcePath: string;
}

export function parseModelRoutingMap(raw?: string | Record<string, string>): Record<string, string> {
  if (!raw) return {};
  if (typeof raw === "object") {
    return { ...raw };
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch (err) {
    throw new ValidationException(`Invalid MODEL_ROUTING_MAP JSON: ${(err as Error).message}`);
  }
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
    throw new ValidationException("MODEL_ROUTING_MAP must be a JSON object mapping strings to strings");
  }
  const out: Record<string, string> = {};
  for (const [k, v] of Object.entries(parsed)) {
    if (typeof v !== "string") {
      throw new ValidationException("MODEL_ROUTING_MAP values must be strings");
    }
    out[k] = v;
  }
  return out;
}

export function resolveModelTarget(
  rawModelId: string,
  options: {
    projectId?: string;
    region?: string;
    routingMap?: Record<string, string>;
    forceGeminiTranslation?: boolean;
  } = {},
): ModelTarget {
  const model = decodeURIComponent(rawModelId).trim();
  if (!model) {
    throw new ValidationException("modelId / deployment must not be empty");
  }
  const projectId = options.projectId ?? "e2e-project";
  const region = options.region ?? "us-central1";

  const mapped = options.routingMap?.[model]?.trim();
  if (mapped) {
    if (mapped.startsWith("projects/")) {
      const colonIdx = mapped.lastIndexOf(":");
      const endpointMode = colonIdx >= 0 ? mapped.slice(colonIdx + 1) : "generateContent";
      const publisher = mapped.includes("/publishers/anthropic/") ? "anthropic" : "google";
      const afterModels = mapped.split("/models/").pop() ?? mapped;
      const modelId = afterModels.split(":")[0] ?? afterModels;
      return {
        sourceModel: model,
        publisher,
        modelId,
        endpointMode,
        resourcePath: mapped,
      };
    }
    return {
      sourceModel: model,
      publisher: "google",
      modelId: mapped,
      endpointMode: "generateContent",
      resourcePath: `projects/${projectId}/locations/${region}/publishers/google/models/${mapped}:generateContent`,
    };
  }

  if (CLAUDE_RE.test(model)) {
    if (options.forceGeminiTranslation) {
      return {
        sourceModel: model,
        publisher: "google",
        modelId: "gemini-2.5-pro",
        endpointMode: "generateContent",
        resourcePath: `projects/${projectId}/locations/${region}/publishers/google/models/gemini-2.5-pro:generateContent`,
      };
    }
    const bare = model.replace(/^(?:(?:us|eu|apac)\.)?(?:anthropic\.)?/, "");
    return {
      sourceModel: model,
      publisher: "anthropic",
      modelId: bare,
      endpointMode: "rawPredict",
      resourcePath: `projects/${projectId}/locations/${region}/publishers/anthropic/models/${bare}:rawPredict`,
    };
  }

  if (EMBED_RE.test(model)) {
    return {
      sourceModel: model,
      publisher: "google",
      modelId: "gemini-embedding-001",
      endpointMode: "predict",
      resourcePath: `projects/${projectId}/locations/${region}/publishers/google/models/gemini-embedding-001:predict`,
    };
  }

  const targetModel = FLASH_RE.test(model) ? "gemini-2.5-flash" : "gemini-2.5-pro";
  return {
    sourceModel: model,
    publisher: "google",
    modelId: targetModel,
    endpointMode: "generateContent",
    resourcePath: `projects/${projectId}/locations/${region}/publishers/google/models/${targetModel}:generateContent`,
  };
}

export function normalizeToolSchema(schema: unknown): unknown {
  if (Array.isArray(schema)) {
    return schema.map((item) => normalizeToolSchema(item));
  }
  if (!schema || typeof schema !== "object") {
    return schema;
  }
  const out: Record<string, unknown> = {};
  for (const [key, val] of Object.entries(schema as Record<string, unknown>)) {
    if (STRIPPED_SCHEMA_KEYS.has(key)) {
      continue;
    }
    if (key === "type" && Array.isArray(val)) {
      const nonNull = val.filter((t): t is string => t !== "null" && typeof t === "string");
      if (val.includes("null")) {
        out["nullable"] = true;
      }
      if (nonNull[0]) {
        out["type"] = nonNull[0];
      }
      continue;
    }
    out[key] = normalizeToolSchema(val);
  }
  return out;
}

export function deterministicToolUseId(
  turn: number,
  index: number,
  fnName: string,
  existingId = "",
): string {
  const trimmed = existingId.trim();
  if (trimmed) return trimmed;
  const hex = createHash("sha256")
    .update(`${turn}:${index}:${fnName}`, "utf8")
    .digest("hex")
    .slice(0, 12);
  return `call_${hex}`;
}

export function resolveEmbeddingDimensions(modelOrDeployment: string, dimensions?: number): number {
  if (dimensions !== undefined) {
    if (!Number.isInteger(dimensions) || dimensions <= 0 || dimensions > 4096) {
      throw new ValidationException("dimensions must be an integer between 1 and 4096");
    }
    return dimensions;
  }
  const lower = decodeURIComponent(modelOrDeployment).trim().toLowerCase();
  if (lower.includes("text-embedding-3-large")) return 3072;
  if (lower.includes("text-embedding-3-small") || lower.includes("text-embedding-ada-002")) return 1536;
  return 768;
}

export function rewriteAnthropicVersion(payload: Record<string, unknown>): Record<string, unknown> {
  const cloned = JSON.parse(JSON.stringify(payload)) as Record<string, unknown>;
  if ("anthropic_version" in cloned || cloned["messages"] !== undefined) {
    cloned["anthropic_version"] = "vertex-2023-10-16";
  }
  return cloned;
}
