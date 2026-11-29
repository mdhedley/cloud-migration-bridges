import {
  type AuditActor,
  BridgeClient,
  type BridgeClientOptions,
  SchemaMode,
} from "@gcp-migration-bridges/core";
import { GoogleGenAI } from "@google/genai";
import { GenAiBridgeError, ThrottlingException, ValidationException } from "./errors.js";
import {
  deterministicToolUseId,
  normalizeToolSchema,
  parseModelRoutingMap,
  resolveEmbeddingDimensions,
  resolveModelTarget,
  rewriteAnthropicVersion,
} from "./routing.js";
import {
  type GenAiTransport,
  InMemoryGenAiTransport,
  resolveModelArmorTemplate,
  validateGuardrailIdentifier,
} from "./transport.js";

export interface GenAiBridgeClientOptions extends BridgeClientOptions {
  readonly projectId?: string;
  readonly region?: string;
  readonly modelArmorTemplate?: string;
  readonly modelArmorEnabled?: boolean;
  readonly modelArmorScanOutput?: boolean;
  readonly routingMap?: string | Record<string, string>;
  readonly forceGeminiTranslation?: boolean;
  readonly transport?: GenAiTransport;
}

export interface BedrockMessage {
  readonly role: string;
  readonly content: readonly Record<string, unknown>[];
}

export interface ConverseInput {
  readonly modelId: string;
  readonly messages: readonly BedrockMessage[];
  readonly system?: readonly Record<string, unknown>[];
  readonly inferenceConfig?: Record<string, unknown>;
  readonly toolConfig?: Record<string, unknown>;
  readonly guardrailConfig?: { readonly guardrailIdentifier?: string; readonly guardrailVersion?: string };
}

function extractBedrockPromptText(
  messages: readonly BedrockMessage[],
  system?: readonly Record<string, unknown>[],
): string {
  const parts: string[] = [];
  for (const item of system ?? []) {
    if (typeof item["text"] === "string") parts.push(item["text"]);
  }
  for (const msg of messages) {
    for (const block of msg.content) {
      if (typeof block["text"] === "string") parts.push(block["text"]);
    }
  }
  return parts.join("\n");
}

function sanitizeToolConfig(toolConfig?: Record<string, unknown>): Record<string, unknown> | undefined {
  if (!toolConfig) return undefined;
  const tools = toolConfig["tools"];
  if (!Array.isArray(tools)) return toolConfig;
  const cleaned = tools.map((t) => {
    if (!t || typeof t !== "object") return t;
    const rec = t as Record<string, unknown>;
    const spec = rec["toolSpec"];
    if (spec && typeof spec === "object") {
      const specRec = spec as Record<string, unknown>;
      const inSchema = specRec["inputSchema"];
      if (inSchema && typeof inSchema === "object" && "json" in (inSchema as Record<string, unknown>)) {
        const schemaRec = inSchema as Record<string, unknown>;
        return {
          ...rec,
          toolSpec: {
            ...specRec,
            inputSchema: { json: normalizeToolSchema(schemaRec["json"]) },
          },
        };
      }
    }
    return t;
  });
  return { ...toolConfig, tools: cleaned };
}

function mapVertexError(err: unknown): Error {
  if (err instanceof GenAiBridgeError) return err;
  const msg = err instanceof Error ? err.message : String(err);
  if (msg.includes("429") || msg.includes("RESOURCE_EXHAUSTED")) {
    return new ThrottlingException(msg);
  }
  return err instanceof Error ? err : new Error(msg);
}

export class BedrockRuntimeBridgeClient extends BridgeClient<GoogleGenAI> {
  private readonly projectId: string;
  private readonly region: string;
  private readonly modelArmorTemplate: string;
  private readonly modelArmorEnabled: boolean;
  private readonly modelArmorScanOutput: boolean;
  private readonly routingMap: Record<string, string>;
  private readonly forceGeminiTranslation: boolean;
  private readonly transport: GenAiTransport;

  constructor(nativeClient?: GoogleGenAI, options: GenAiBridgeClientOptions = {}) {
    super(
      nativeClient ?? new GoogleGenAI({ apiKey: "offline-stage2-placeholder" }),
      options,
    );
    this.projectId = options.projectId ?? "e2e-project";
    this.region = options.region ?? "us-central1";
    this.modelArmorTemplate = options.modelArmorTemplate ?? "";
    this.modelArmorEnabled = options.modelArmorEnabled ?? true;
    this.modelArmorScanOutput = options.modelArmorScanOutput ?? false;
    this.routingMap = parseModelRoutingMap(options.routingMap);
    this.forceGeminiTranslation = options.forceGeminiTranslation ?? false;
    this.transport = options.transport ?? new InMemoryGenAiTransport();
  }

  protected override cloneWithActor(actor: Readonly<AuditActor>): this {
    return new BedrockRuntimeBridgeClient(this.native, {
      schemaMode: this.schemaMode,
      boundAuditActor: actor,
      projectId: this.projectId,
      region: this.region,
      modelArmorTemplate: this.modelArmorTemplate,
      modelArmorEnabled: this.modelArmorEnabled,
      modelArmorScanOutput: this.modelArmorScanOutput,
      routingMap: this.routingMap,
      forceGeminiTranslation: this.forceGeminiTranslation,
      transport: this.transport,
    }) as this;
  }

  private outgoingHeaders(srcOp: string): Record<string, string> {
    const audit = this.buildAuditHeaders({ srcOp });
    const headers: Record<string, string> = {
      "X-Bridge-Schema-Mode": this.schemaMode,
    };
    if (audit.requestReason) {
      headers["X-Goog-Request-Reason"] = audit.requestReason;
    }
    const actor = this.effectiveAuditActor();
    if (actor?.oidcToken) {
      headers["Authorization"] = `Bearer ${actor.oidcToken}`;
    }
    return headers;
  }

  private shouldRunGuardrail(guardrailId?: string): boolean {
    if (guardrailId) {
      validateGuardrailIdentifier(guardrailId);
      return true;
    }
    return Boolean(this.modelArmorTemplate || this.modelArmorEnabled);
  }

  async converse(input: ConverseInput): Promise<Record<string, unknown>> {
    if (!input.messages.length) {
      throw new ValidationException("messages must contain at least one message");
    }
    const headers = this.outgoingHeaders("bedrock.Converse");
    const guardrailId = input.guardrailConfig?.guardrailIdentifier;
    if (this.shouldRunGuardrail(guardrailId)) {
      const tmpl = resolveModelArmorTemplate({
        projectId: this.projectId,
        region: this.region,
        configuredTemplate: this.modelArmorTemplate,
        guardrailIdentifier: guardrailId,
      });
      let san;
      try {
        san = await this.transport.sanitizeUserPrompt({
          template: tmpl,
          text: extractBedrockPromptText(input.messages, input.system),
          headers,
        });
      } catch (err) {
        throw mapVertexError(err);
      }
      if (san.filterMatchState === "MATCH_FOUND") {
        return {
          output: {
            message: {
              role: "assistant",
              content: [{ text: "Request blocked by Google Cloud Model Armor guardrail policy." }],
            },
          },
          stopReason: "guardrail_intervened",
          usage: { inputTokens: 0, outputTokens: 0, totalTokens: 0 },
          metrics: { latencyMs: 1 },
          trace: {
            guardrail: {
              action: "INTERVENED",
              inputAssessment: { modelArmor: { filterMatchState: "MATCH_FOUND" } },
            },
          },
        };
      }
    }

    const target = resolveModelTarget(input.modelId, {
      projectId: this.projectId,
      region: this.region,
      routingMap: this.routingMap,
      forceGeminiTranslation: this.forceGeminiTranslation,
    });
    const cleanedTools = sanitizeToolConfig(input.toolConfig);
    const payload: Record<string, unknown> = {
      contents: input.messages,
      generationConfig: input.inferenceConfig ?? {},
      ...(cleanedTools?.["tools"] ? { tools: cleanedTools["tools"] } : {}),
    };

    let resp: Record<string, unknown>;
    try {
      resp = await this.transport.generateContent({
        resourcePath: target.resourcePath,
        payload,
        headers,
      });
    } catch (err) {
      throw mapVertexError(err);
    }

    const cands = (resp["candidates"] as Record<string, unknown>[] | undefined) ?? [];
    const firstContent = cands[0]?.["content"] as Record<string, unknown> | undefined;
    const parts = (firstContent?.["parts"] as Record<string, unknown>[] | undefined) ?? [];
    const outContent: Record<string, unknown>[] = [];
    let stopReason = "end_turn";
    parts.forEach((p, idx) => {
      if (typeof p["text"] === "string") {
        outContent.push({ text: p["text"] });
      } else if (p["functionCall"] && typeof p["functionCall"] === "object") {
        const fc = p["functionCall"] as Record<string, unknown>;
        const name = String(fc["name"] ?? "tool");
        outContent.push({
          toolUse: {
            toolUseId: deterministicToolUseId(0, idx, name, String(fc["id"] ?? "")),
            name,
            input: fc["args"] ?? {},
          },
        });
        stopReason = "tool_use";
      }
    });

    if (this.modelArmorScanOutput) {
      const tmpl = resolveModelArmorTemplate({
        projectId: this.projectId,
        region: this.region,
        configuredTemplate: this.modelArmorTemplate,
        guardrailIdentifier: guardrailId,
      });
      const outTxt = outContent
        .map((c) => (typeof c["text"] === "string" ? c["text"] : ""))
        .filter(Boolean)
        .join("\n");
      const outSan = await this.transport.sanitizeModelResponse({
        template: tmpl,
        text: outTxt,
        headers,
      });
      if (outSan.filterMatchState === "MATCH_FOUND") {
        return {
          output: {
            message: {
              role: "assistant",
              content: [{ text: "Response blocked by Google Cloud Model Armor guardrail policy." }],
            },
          },
          stopReason: "guardrail_intervened",
          usage: { inputTokens: 0, outputTokens: 0, totalTokens: 0 },
          metrics: { latencyMs: 1 },
        };
      }
    }

    const um = (resp["usageMetadata"] as Record<string, unknown> | undefined) ?? {};
    const inTok = Number(um["promptTokenCount"] ?? 0);
    const outTok = Number(um["candidatesTokenCount"] ?? 0);
    const out: Record<string, unknown> = {
      output: { message: { role: "assistant", content: outContent } },
      stopReason,
      usage: { inputTokens: inTok, outputTokens: outTok, totalTokens: inTok + outTok },
      metrics: { latencyMs: 5 },
    };
    if (this.schemaMode === SchemaMode.STRICT_ENVELOPE) {
      out["_bridgeMeta"] = { targetResource: target.resourcePath, schemaMode: this.schemaMode };
    }
    return out;
  }

  async *converseStream(input: ConverseInput): AsyncGenerator<Record<string, unknown>> {
    if (!input.messages.length) {
      throw new ValidationException("messages must contain at least one message");
    }
    const headers = this.outgoingHeaders("bedrock.ConverseStream");
    const guardrailId = input.guardrailConfig?.guardrailIdentifier;
    if (this.shouldRunGuardrail(guardrailId)) {
      const tmpl = resolveModelArmorTemplate({
        projectId: this.projectId,
        region: this.region,
        configuredTemplate: this.modelArmorTemplate,
        guardrailIdentifier: guardrailId,
      });
      let san;
      try {
        san = await this.transport.sanitizeUserPrompt({
          template: tmpl,
          text: extractBedrockPromptText(input.messages, input.system),
          headers,
        });
      } catch (err) {
        throw mapVertexError(err);
      }
      if (san.filterMatchState === "MATCH_FOUND") {
        yield { messageStart: { role: "assistant" } };
        yield { contentBlockStart: { contentBlockIndex: 0, start: {} } };
        yield { contentBlockDelta: { contentBlockIndex: 0, delta: { text: "Request blocked by Google Cloud Model Armor guardrail policy." } } };
        yield { contentBlockStop: { contentBlockIndex: 0 } };
        yield { messageStop: { stopReason: "guardrail_intervened" } };
        yield { metadata: { usage: { inputTokens: 0, outputTokens: 0, totalTokens: 0 }, metrics: { latencyMs: 1 } } };
        return;
      }
    }

    const target = resolveModelTarget(input.modelId, {
      projectId: this.projectId,
      region: this.region,
      routingMap: this.routingMap,
      forceGeminiTranslation: this.forceGeminiTranslation,
    });
    const cleanedTools = sanitizeToolConfig(input.toolConfig);
    const payload: Record<string, unknown> = {
      contents: input.messages,
      generationConfig: input.inferenceConfig ?? {},
      ...(cleanedTools?.["tools"] ? { tools: cleanedTools["tools"] } : {}),
    };

    let chunks: Record<string, unknown>[];
    try {
      chunks = await this.transport.streamGenerateContent({
        resourcePath: target.resourcePath,
        payload,
        headers,
      });
    } catch (err) {
      throw mapVertexError(err);
    }

    yield { messageStart: { role: "assistant" } };
    yield { contentBlockStart: { contentBlockIndex: 0, start: {} } };
    let inTok = 0;
    let outTok = 0;
    for (const chunk of chunks) {
      const cands = (chunk["candidates"] as Record<string, unknown>[] | undefined) ?? [];
      const content = cands[0]?.["content"] as Record<string, unknown> | undefined;
      const parts = (content?.["parts"] as Record<string, unknown>[] | undefined) ?? [];
      for (const p of parts) {
        if (typeof p["text"] === "string") {
          yield { contentBlockDelta: { contentBlockIndex: 0, delta: { text: p["text"] } } };
        }
      }
      const um = chunk["usageMetadata"] as Record<string, unknown> | undefined;
      if (um) {
        inTok = Number(um["promptTokenCount"] ?? inTok);
        outTok = Number(um["candidatesTokenCount"] ?? outTok);
      }
    }
    yield { contentBlockStop: { contentBlockIndex: 0 } };
    yield { messageStop: { stopReason: "end_turn" } };
    yield { metadata: { usage: { inputTokens: inTok, outputTokens: outTok, totalTokens: inTok + outTok }, metrics: { latencyMs: 5 } } };
  }

  async invokeModel(params: {
    modelId: string;
    body: string | Uint8Array | Record<string, unknown>;
  }): Promise<Record<string, unknown>> {
    const headers = this.outgoingHeaders("bedrock.InvokeModel");
    let rawParsed: unknown;
    if (typeof params.body === "string") {
      try {
        rawParsed = JSON.parse(params.body) as unknown;
      } catch (err) {
        throw new ValidationException(`Invalid InvokeModel JSON: ${(err as Error).message}`);
      }
    } else if (params.body instanceof Uint8Array) {
      try {
        rawParsed = JSON.parse(Buffer.from(params.body).toString("utf8")) as unknown;
      } catch (err) {
        throw new ValidationException(`Invalid InvokeModel JSON: ${(err as Error).message}`);
      }
    } else if (params.body && typeof params.body === "object" && !Array.isArray(params.body)) {
      rawParsed = { ...params.body };
    } else {
      throw new ValidationException("InvokeModel body must be a JSON object");
    }
    if (!rawParsed || typeof rawParsed !== "object" || Array.isArray(rawParsed)) {
      throw new ValidationException("InvokeModel body must be a JSON object");
    }
    const parsed = rawParsed as Record<string, unknown>;

    const target = resolveModelTarget(params.modelId, {
      projectId: this.projectId,
      region: this.region,
      routingMap: this.routingMap,
      forceGeminiTranslation: this.forceGeminiTranslation,
    });
    if (target.endpointMode === "predict") {
      const textIn = String(parsed["inputText"] ?? parsed["texts"] ?? "");
      const dims = resolveEmbeddingDimensions(
        params.modelId,
        typeof parsed["dimensions"] === "number" ? parsed["dimensions"] : undefined,
      );
      const emb = await this.transport.predictEmbeddings({
        resourcePath: target.resourcePath,
        texts: [textIn],
        outputDimensionality: dims,
        headers,
      });
      const preds = (emb["predictions"] as Record<string, unknown>[] | undefined) ?? [];
      const firstEmb = preds[0]?.["embeddings"] as Record<string, unknown> | undefined;
      return { embedding: firstEmb?.["values"] ?? [], inputTextTokenCount: 4 };
    }

    const rewritten = rewriteAnthropicVersion(parsed);
    let resp: Record<string, unknown>;
    try {
      resp = await this.transport.generateContent({
        resourcePath: target.resourcePath,
        payload: rewritten,
        headers,
      });
    } catch (err) {
      throw mapVertexError(err);
    }
    const cands = (resp["candidates"] as Record<string, unknown>[] | undefined) ?? [];
    const content = cands[0]?.["content"] as Record<string, unknown> | undefined;
    const parts = (content?.["parts"] as Record<string, unknown>[] | undefined) ?? [];
    const txt = String(parts[0]?.["text"] ?? "");
    const um = (resp["usageMetadata"] as Record<string, unknown> | undefined) ?? {};
    return {
      id: "msg_bridge",
      type: "message",
      role: "assistant",
      content: [{ type: "text", text: txt }],
      model: target.modelId,
      stop_reason: "end_turn",
      usage: {
        input_tokens: Number(um["promptTokenCount"] ?? 0),
        output_tokens: Number(um["candidatesTokenCount"] ?? 0),
      },
      _vertexPayload: rewritten,
    };
  }

  async *invokeModelWithResponseStream(params: {
    modelId: string;
    body: string | Uint8Array | Record<string, unknown>;
  }): AsyncGenerator<Record<string, unknown>> {
    const res = await this.invokeModel(params);
    const content = (res["content"] as Record<string, unknown>[] | undefined) ?? [];
    const text = String(content[0]?.["text"] ?? "");
    const payload = JSON.stringify({
      type: "content_block_delta",
      delta: { type: "text_delta", text },
    });
    yield { chunk: { bytes: Buffer.from(payload, "utf8").toString("base64") } };
  }

  async applyGuardrail(params: {
    guardrailIdentifier: string;
    guardrailVersion?: string;
    source?: "INPUT" | "OUTPUT";
    content: readonly Record<string, unknown>[];
  }): Promise<Record<string, unknown>> {
    validateGuardrailIdentifier(params.guardrailIdentifier);
    const headers = this.outgoingHeaders("bedrock.ApplyGuardrail");
    const tmpl = resolveModelArmorTemplate({
      projectId: this.projectId,
      region: this.region,
      configuredTemplate: this.modelArmorTemplate,
      guardrailIdentifier: params.guardrailIdentifier,
    });
    const joined = params.content
      .map((item) => {
        const inner = item["text"];
        if (inner && typeof inner === "object") {
          return String((inner as Record<string, unknown>)["text"] ?? "");
        }
        return typeof inner === "string" ? inner : "";
      })
      .filter(Boolean)
      .join("\n");
    const res =
      params.source === "OUTPUT"
        ? await this.transport.sanitizeModelResponse({ template: tmpl, text: joined, headers })
        : await this.transport.sanitizeUserPrompt({ template: tmpl, text: joined, headers });
    if (res.filterMatchState === "MATCH_FOUND") {
      return {
        action: "GUARDRAIL_INTERVENED",
        outputs: [{ text: "Blocked by Google Cloud Model Armor guardrail policy." }],
        assessments: [{ modelArmor: { filterMatchState: "MATCH_FOUND", template: tmpl } }],
      };
    }
    return {
      action: "NONE",
      outputs: [],
      assessments: [{ modelArmor: { filterMatchState: "NO_MATCH_FOUND", template: tmpl } }],
    };
  }
}
