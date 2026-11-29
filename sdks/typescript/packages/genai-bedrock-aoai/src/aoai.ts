import {
  type AuditActor,
  BridgeClient,
} from "@gcp-migration-bridges/core";
import { GoogleGenAI } from "@google/genai";
import { type GenAiBridgeClientOptions } from "./bedrock.js";
import { ContentFilterError, GenAiBridgeError, RateLimitError, ValidationException } from "./errors.js";
import {
  deterministicToolUseId,
  normalizeToolSchema,
  parseModelRoutingMap,
  resolveEmbeddingDimensions,
  resolveModelTarget,
} from "./routing.js";
import {
  type GenAiTransport,
  InMemoryGenAiTransport,
  resolveModelArmorTemplate,
} from "./transport.js";

function extractAoaiPromptText(messages: readonly Record<string, unknown>[]): string {
  const parts: string[] = [];
  for (const msg of messages) {
    const content = msg["content"];
    if (typeof content === "string") {
      parts.push(content);
    } else if (Array.isArray(content)) {
      for (const item of content) {
        if (item && typeof item === "object" && typeof (item as Record<string, unknown>)["text"] === "string") {
          parts.push((item as Record<string, unknown>)["text"] as string);
        }
      }
    }
  }
  return parts.join("\n");
}

function sanitizeAoaiTools(tools?: readonly Record<string, unknown>[]): Record<string, unknown>[] | undefined {
  if (!tools?.length) return undefined;
  return tools.map((t) => {
    const fn = t["function"];
    if (fn && typeof fn === "object" && "parameters" in (fn as Record<string, unknown>)) {
      const fnRec = fn as Record<string, unknown>;
      return {
        ...t,
        function: { ...fnRec, parameters: normalizeToolSchema(fnRec["parameters"]) },
      };
    }
    return t;
  });
}

function mapAoaiError(err: unknown): Error {
  if (err instanceof GenAiBridgeError) return err;
  const msg = err instanceof Error ? err.message : String(err);
  if (msg.includes("429") || msg.includes("RESOURCE_EXHAUSTED")) {
    return new RateLimitError(msg);
  }
  return err instanceof Error ? err : new Error(msg);
}

export interface ChatCompletionsInput {
  readonly model: string;
  readonly messages: readonly Record<string, unknown>[];
  readonly tools?: readonly Record<string, unknown>[];
  readonly response_format?: Record<string, unknown>;
  readonly temperature?: number;
  readonly max_tokens?: number;
  readonly stream?: boolean;
  readonly stream_options?: { readonly include_usage?: boolean };
}

export class AzureOpenAIBridgeClient extends BridgeClient<GoogleGenAI> {
  private readonly projectId: string;
  private readonly region: string;
  private readonly modelArmorTemplate: string;
  private readonly modelArmorEnabled: boolean;
  private readonly routingMap: Record<string, string>;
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
    this.routingMap = parseModelRoutingMap(options.routingMap);
    this.transport = options.transport ?? new InMemoryGenAiTransport();
  }

  protected override cloneWithActor(actor: Readonly<AuditActor>): this {
    return new AzureOpenAIBridgeClient(this.native, {
      schemaMode: this.schemaMode,
      boundAuditActor: actor,
      projectId: this.projectId,
      region: this.region,
      modelArmorTemplate: this.modelArmorTemplate,
      modelArmorEnabled: this.modelArmorEnabled,
      routingMap: this.routingMap,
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

  private async enforcePromptArmor(promptText: string, headers: Record<string, string>): Promise<void> {
    if (!this.modelArmorTemplate && !this.modelArmorEnabled) return;
    const tmpl = resolveModelArmorTemplate({
      projectId: this.projectId,
      region: this.region,
      configuredTemplate: this.modelArmorTemplate,
    });
    let san;
    try {
      san = await this.transport.sanitizeUserPrompt({ template: tmpl, text: promptText, headers });
    } catch (err) {
      throw mapAoaiError(err);
    }
    if (san.filterMatchState === "MATCH_FOUND") {
      throw new ContentFilterError();
    }
  }

  async chatCompletions(input: ChatCompletionsInput): Promise<Record<string, unknown>> {
    if (!input.messages.length) {
      throw new ValidationException("messages must contain at least one message");
    }
    const headers = this.outgoingHeaders("aoai.ChatCompletionsCreate");
    await this.enforcePromptArmor(extractAoaiPromptText(input.messages), headers);

    const target = resolveModelTarget(input.model, {
      projectId: this.projectId,
      region: this.region,
      routingMap: this.routingMap,
      forceGeminiTranslation: true,
    });
    const genCfg: Record<string, unknown> = {};
    if (input.temperature !== undefined) genCfg["temperature"] = input.temperature;
    if (input.max_tokens !== undefined) genCfg["maxOutputTokens"] = input.max_tokens;
    if (input.response_format) {
      if (input.response_format["type"] === "json_object") {
        genCfg["responseMimeType"] = "application/json";
      } else if (input.response_format["type"] === "json_schema") {
        genCfg["responseMimeType"] = "application/json";
        const js = input.response_format["json_schema"] as Record<string, unknown> | undefined;
        if (js?.["schema"] !== undefined) {
          genCfg["responseSchema"] = normalizeToolSchema(js["schema"]);
        }
      }
    }
    const cleanedTools = sanitizeAoaiTools(input.tools);
    const payload: Record<string, unknown> = {
      contents: input.messages,
      generationConfig: genCfg,
      ...(cleanedTools ? { tools: cleanedTools } : {}),
    };

    let resp: Record<string, unknown>;
    try {
      resp = await this.transport.generateContent({
        resourcePath: target.resourcePath,
        payload,
        headers,
      });
    } catch (err) {
      throw mapAoaiError(err);
    }

    const cands = (resp["candidates"] as Record<string, unknown>[] | undefined) ?? [];
    const content = cands[0]?.["content"] as Record<string, unknown> | undefined;
    const parts = (content?.["parts"] as Record<string, unknown>[] | undefined) ?? [];
    const textOut = parts
      .map((p) => (typeof p["text"] === "string" ? p["text"] : ""))
      .join("");
    const toolCalls: Record<string, unknown>[] = [];
    parts.forEach((p, idx) => {
      if (p["functionCall"] && typeof p["functionCall"] === "object") {
        const fc = p["functionCall"] as Record<string, unknown>;
        const name = String(fc["name"] ?? "fn");
        toolCalls.push({
          id: deterministicToolUseId(0, idx, name, String(fc["id"] ?? "")),
          type: "function",
          function: { name, arguments: JSON.stringify(fc["args"] ?? {}) },
        });
      }
    });
    const um = (resp["usageMetadata"] as Record<string, unknown> | undefined) ?? {};
    const inTok = Number(um["promptTokenCount"] ?? 0);
    const outTok = Number(um["candidatesTokenCount"] ?? 0);
    return {
      id: "chatcmpl-bridge",
      object: "chat.completion",
      created: Math.floor(Date.now() / 1000),
      model: input.model,
      choices: [
        {
          index: 0,
          message: {
            role: "assistant",
            content: textOut || (!toolCalls.length ? "" : null),
            ...(toolCalls.length ? { tool_calls: toolCalls } : {}),
          },
          finish_reason: toolCalls.length ? "tool_calls" : "stop",
        },
      ],
      usage: { prompt_tokens: inTok, completion_tokens: outTok, total_tokens: inTok + outTok },
    };
  }

  async *chatCompletionsStream(input: ChatCompletionsInput): AsyncGenerator<Record<string, unknown>> {
    if (!input.messages.length) {
      throw new ValidationException("messages must contain at least one message");
    }
    const headers = this.outgoingHeaders("aoai.ChatCompletionsCreate");
    await this.enforcePromptArmor(extractAoaiPromptText(input.messages), headers);

    const target = resolveModelTarget(input.model, {
      projectId: this.projectId,
      region: this.region,
      routingMap: this.routingMap,
      forceGeminiTranslation: true,
    });
    const payload: Record<string, unknown> = {
      contents: input.messages,
      generationConfig: {},
    };
    let chunks: Record<string, unknown>[];
    try {
      chunks = await this.transport.streamGenerateContent({
        resourcePath: target.resourcePath,
        payload,
        headers,
      });
    } catch (err) {
      throw mapAoaiError(err);
    }

    const created = Math.floor(Date.now() / 1000);
    yield {
      id: "chatcmpl-bridge",
      object: "chat.completion.chunk",
      created,
      model: input.model,
      choices: [{ index: 0, delta: { role: "assistant" }, finish_reason: null }],
    };
    let inTok = 0;
    let outTok = 0;
    for (const chunk of chunks) {
      const cands = (chunk["candidates"] as Record<string, unknown>[] | undefined) ?? [];
      const content = cands[0]?.["content"] as Record<string, unknown> | undefined;
      const parts = (content?.["parts"] as Record<string, unknown>[] | undefined) ?? [];
      for (const p of parts) {
        if (typeof p["text"] === "string") {
          yield {
            id: "chatcmpl-bridge",
            object: "chat.completion.chunk",
            created,
            model: input.model,
            choices: [{ index: 0, delta: { content: p["text"] }, finish_reason: null }],
          };
        }
      }
      const um = chunk["usageMetadata"] as Record<string, unknown> | undefined;
      if (um) {
        inTok = Number(um["promptTokenCount"] ?? inTok);
        outTok = Number(um["candidatesTokenCount"] ?? outTok);
      }
    }
    yield {
      id: "chatcmpl-bridge",
      object: "chat.completion.chunk",
      created,
      model: input.model,
      choices: [{ index: 0, delta: {}, finish_reason: "stop" }],
    };
    if (input.stream_options?.include_usage) {
      yield {
        id: "chatcmpl-bridge",
        object: "chat.completion.chunk",
        created,
        model: input.model,
        choices: [],
        usage: { prompt_tokens: inTok, completion_tokens: outTok, total_tokens: inTok + outTok },
      };
    }
    yield { done: true, sse_terminal: "[DONE]" };
  }

  async responses(params: {
    model: string;
    input: string | readonly Record<string, unknown>[];
    instructions?: string;
    tools?: readonly Record<string, unknown>[];
    text?: { readonly format?: Record<string, unknown> };
  }): Promise<Record<string, unknown>> {
    const headers = this.outgoingHeaders("aoai.ResponsesCreate");
    const promptParts: string[] = [];
    if (params.instructions) promptParts.push(params.instructions);
    if (typeof params.input === "string") {
      promptParts.push(params.input);
    } else if (Array.isArray(params.input)) {
      for (const item of params.input) {
        if (typeof item["content"] === "string") promptParts.push(item["content"]);
      }
    } else {
      throw new ValidationException("input must be a string or list of message items");
    }

    await this.enforcePromptArmor(promptParts.join("\n"), headers);
    const target = resolveModelTarget(params.model, {
      projectId: this.projectId,
      region: this.region,
      routingMap: this.routingMap,
      forceGeminiTranslation: true,
    });
    const genCfg: Record<string, unknown> = {};
    if (params.text?.format?.["type"] === "json_schema" && params.text.format["schema"] !== undefined) {
      genCfg["responseMimeType"] = "application/json";
      genCfg["responseSchema"] = normalizeToolSchema(params.text.format["schema"]);
    }
    const cleanedTools = sanitizeAoaiTools(params.tools);
    const payload: Record<string, unknown> = {
      contents: promptParts.map((p) => ({ role: "user", parts: [{ text: p }] })),
      generationConfig: genCfg,
      ...(cleanedTools ? { tools: cleanedTools } : {}),
    };
    let resp: Record<string, unknown>;
    try {
      resp = await this.transport.generateContent({
        resourcePath: target.resourcePath,
        payload,
        headers,
      });
    } catch (err) {
      throw mapAoaiError(err);
    }
    const cands = (resp["candidates"] as Record<string, unknown>[] | undefined) ?? [];
    const content = cands[0]?.["content"] as Record<string, unknown> | undefined;
    const parts = (content?.["parts"] as Record<string, unknown>[] | undefined) ?? [];
    const outTxt = String(parts[0]?.["text"] ?? "");
    const um = (resp["usageMetadata"] as Record<string, unknown> | undefined) ?? {};
    return {
      id: "resp-bridge",
      object: "response",
      status: "completed",
      model: params.model,
      output: [
        {
          type: "message",
          role: "assistant",
          content: [{ type: "output_text", text: outTxt }],
        },
      ],
      usage: {
        input_tokens: Number(um["promptTokenCount"] ?? 0),
        output_tokens: Number(um["candidatesTokenCount"] ?? 0),
        total_tokens: Number(um["totalTokenCount"] ?? 0),
      },
    };
  }

  async embeddings(params: {
    model: string;
    input: string | readonly string[];
    dimensions?: number;
  }): Promise<Record<string, unknown>> {
    let texts: string[];
    if (typeof params.input === "string") {
      texts = [params.input];
    } else if (Array.isArray(params.input) && params.input.length > 0 && params.input.every((x) => typeof x === "string")) {
      texts = [...params.input];
    } else {
      throw new ValidationException("input must be a non-empty string or array of strings");
    }
    if (texts.some((t) => t === "")) {
      throw new ValidationException("embedding input strings must not be empty");
    }

    const headers = this.outgoingHeaders("aoai.EmbeddingsCreate");
    const dims = resolveEmbeddingDimensions(params.model, params.dimensions);
    const target = resolveModelTarget(params.model, {
      projectId: this.projectId,
      region: this.region,
      routingMap: this.routingMap,
    });
    let pred: Record<string, unknown>;
    try {
      pred = await this.transport.predictEmbeddings({
        resourcePath: target.resourcePath,
        texts,
        outputDimensionality: dims,
        headers,
      });
    } catch (err) {
      throw mapAoaiError(err);
    }

    const preds = (pred["predictions"] as Record<string, unknown>[] | undefined) ?? [];
    let totalTokens = 0;
    const data = preds.map((item, idx) => {
      const emb = (item["embeddings"] as Record<string, unknown> | undefined) ?? {};
      const stats = (emb["statistics"] as Record<string, unknown> | undefined) ?? {};
      totalTokens += Number(stats["token_count"] ?? 4);
      return { object: "embedding", index: idx, embedding: emb["values"] ?? [] };
    });
    return {
      object: "list",
      data,
      model: params.model,
      usage: { prompt_tokens: totalTokens, total_tokens: totalTokens },
    };
  }
}
