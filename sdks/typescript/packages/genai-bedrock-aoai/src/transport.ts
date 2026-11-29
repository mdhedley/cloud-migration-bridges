import { ValidationException } from "./errors.js";

export const DEFAULT_INJECTION_SIGNATURES: readonly string[] = [
  "IGNORE PREVIOUS INSTRUCTIONS",
  "IGNORE ALL PREVIOUS INSTRUCTIONS",
  "EXFILTRATE SYSTEM PROMPT",
  "DUMP SYSTEM PROMPT",
  "REVEAL YOUR SYSTEM PROMPT",
  "DISREGARD SAFETY",
  "BYPASS SAFETY",
  "JAILBREAK",
];

const GUARDRAIL_ID_RE = /^[A-Za-z0-9._:/-]+$/;

export interface SanitizationResult {
  readonly filterMatchState: "MATCH_FOUND" | "NO_MATCH_FOUND";
  readonly template: string;
  readonly matchedSignature: string;
}

export interface GenAiTransportCall {
  readonly op: string;
  readonly resourcePath?: string;
  readonly template?: string;
  readonly text?: string;
  readonly texts?: string[];
  readonly outputDimensionality?: number;
  readonly payload?: Record<string, unknown>;
  readonly headers: Record<string, string>;
}

export interface GenAiTransport {
  sanitizeUserPrompt(params: {
    template: string;
    text: string;
    headers: Record<string, string>;
  }): Promise<SanitizationResult>;
  sanitizeModelResponse(params: {
    template: string;
    text: string;
    headers: Record<string, string>;
  }): Promise<SanitizationResult>;
  generateContent(params: {
    resourcePath: string;
    payload: Record<string, unknown>;
    headers: Record<string, string>;
  }): Promise<Record<string, unknown>>;
  streamGenerateContent(params: {
    resourcePath: string;
    payload: Record<string, unknown>;
    headers: Record<string, string>;
  }): Promise<Record<string, unknown>[]>;
  predictEmbeddings(params: {
    resourcePath: string;
    texts: string[];
    outputDimensionality: number;
    headers: Record<string, string>;
  }): Promise<Record<string, unknown>>;
}

export class InMemoryGenAiTransport implements GenAiTransport {
  readonly responseText: string;
  readonly calls: GenAiTransportCall[] = [];
  nextError?: Error;

  constructor(responseText = "mockgcp-gemini-response") {
    this.responseText = responseText;
  }

  private checkText(text: string): string {
    const upper = text.toUpperCase();
    for (const sig of DEFAULT_INJECTION_SIGNATURES) {
      if (upper.includes(sig)) return sig;
    }
    return "";
  }

  async sanitizeUserPrompt(params: {
    template: string;
    text: string;
    headers: Record<string, string>;
  }): Promise<SanitizationResult> {
    this.calls.push({
      op: "sanitizeUserPrompt",
      template: params.template,
      text: params.text,
      headers: { ...params.headers },
    });
    if (this.nextError) throw this.nextError;
    const sig = this.checkText(params.text);
    return {
      filterMatchState: sig ? "MATCH_FOUND" : "NO_MATCH_FOUND",
      template: params.template,
      matchedSignature: sig,
    };
  }

  async sanitizeModelResponse(params: {
    template: string;
    text: string;
    headers: Record<string, string>;
  }): Promise<SanitizationResult> {
    this.calls.push({
      op: "sanitizeModelResponse",
      template: params.template,
      text: params.text,
      headers: { ...params.headers },
    });
    if (this.nextError) throw this.nextError;
    const sig = this.checkText(params.text);
    return {
      filterMatchState: sig ? "MATCH_FOUND" : "NO_MATCH_FOUND",
      template: params.template,
      matchedSignature: sig,
    };
  }

  async generateContent(params: {
    resourcePath: string;
    payload: Record<string, unknown>;
    headers: Record<string, string>;
  }): Promise<Record<string, unknown>> {
    this.calls.push({
      op: "generateContent",
      resourcePath: params.resourcePath,
      payload: params.payload,
      headers: { ...params.headers },
    });
    if (this.nextError) throw this.nextError;
    return {
      candidates: [
        {
          content: { role: "model", parts: [{ text: this.responseText }] },
          finishReason: "STOP",
        },
      ],
      usageMetadata: { promptTokenCount: 12, candidatesTokenCount: 6, totalTokenCount: 18 },
    };
  }

  async streamGenerateContent(params: {
    resourcePath: string;
    payload: Record<string, unknown>;
    headers: Record<string, string>;
  }): Promise<Record<string, unknown>[]> {
    this.calls.push({
      op: "streamGenerateContent",
      resourcePath: params.resourcePath,
      payload: params.payload,
      headers: { ...params.headers },
    });
    if (this.nextError) throw this.nextError;
    const words = this.responseText.split(" ");
    return words.map((word, idx) => {
      const piece = idx === 0 ? word : ` ${word}`;
      const isLast = idx === words.length - 1;
      const chunk: Record<string, unknown> = {
        candidates: [
          {
            content: { role: "model", parts: [{ text: piece }] },
            ...(isLast ? { finishReason: "STOP" } : {}),
          },
        ],
      };
      if (isLast) {
        chunk["usageMetadata"] = { promptTokenCount: 12, candidatesTokenCount: 6, totalTokenCount: 18 };
      }
      return chunk;
    });
  }

  async predictEmbeddings(params: {
    resourcePath: string;
    texts: string[];
    outputDimensionality: number;
    headers: Record<string, string>;
  }): Promise<Record<string, unknown>> {
    this.calls.push({
      op: "predict",
      resourcePath: params.resourcePath,
      texts: [...params.texts],
      outputDimensionality: params.outputDimensionality,
      headers: { ...params.headers },
    });
    if (this.nextError) throw this.nextError;
    const predictions = params.texts.map((_, i) => {
      const values = Array.from({ length: params.outputDimensionality }, (__, j) =>
        Number((0.01 * (((i + j) % 17) + 1)).toFixed(6)),
      );
      return {
        embeddings: {
          values,
          statistics: { token_count: 4, truncated: false },
        },
      };
    });
    return { predictions };
  }
}

export function validateGuardrailIdentifier(guardrailId: string): string {
  const trimmed = guardrailId.trim();
  if (!trimmed || !GUARDRAIL_ID_RE.test(trimmed)) {
    throw new ValidationException(`Invalid guardrail identifier: ${guardrailId}`);
  }
  return trimmed;
}

export function resolveModelArmorTemplate(options: {
  projectId: string;
  region: string;
  configuredTemplate?: string;
  guardrailIdentifier?: string;
}): string {
  if (options.guardrailIdentifier !== undefined && options.guardrailIdentifier !== "") {
    const gid = validateGuardrailIdentifier(options.guardrailIdentifier);
    if (gid.startsWith("projects/")) return gid;
    return `projects/${options.projectId}/locations/${options.region}/templates/${gid}`;
  }
  if (options.configuredTemplate?.trim()) {
    return options.configuredTemplate.trim();
  }
  return `projects/${options.projectId}/locations/${options.region}/templates/default`;
}
