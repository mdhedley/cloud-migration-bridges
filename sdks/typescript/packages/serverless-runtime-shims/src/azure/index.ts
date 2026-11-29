import { randomUUID } from "node:crypto";
import {
  type AuditActor,
  type AuditActorInput,
  BridgeClient,
  SchemaMode,
  schemaModeFromEnv,
} from "@gcp-migration-bridges/core";
import type { HttpShimResponse, NativeInvocation } from "../client.js";

const STRICT_MAX_SYNC_BYTES = 6 * 1024 * 1024;

function headerCI(headers: Readonly<Record<string, string>> | undefined, key: string, fallback = ""): string {
  if (!headers) return fallback;
  const target = key.toLowerCase();
  for (const [k, v] of Object.entries(headers)) {
    if (k.toLowerCase() === target) return v;
  }
  return fallback;
}

function bodyToBuffer(body?: Buffer | Uint8Array | string): Buffer {
  if (body === undefined) return Buffer.alloc(0);
  if (Buffer.isBuffer(body)) return body;
  if (typeof body === "string") return Buffer.from(body, "utf8");
  return Buffer.from(body);
}

export interface BridgeFunctionContextOptions {
  readonly invocationId?: string;
  readonly functionName?: string;
  readonly schemaMode?: SchemaMode;
  readonly boundAuditActor?: AuditActor;
}

export class BridgeFunctionContext extends BridgeClient<NativeInvocation> {
  readonly invocationId: string;
  readonly functionName: string;
  readonly traceContext: string;

  constructor(nativeInvocation: NativeInvocation, options: BridgeFunctionContextOptions = {}) {
    super(nativeInvocation, {
      schemaMode: options.schemaMode ?? schemaModeFromEnv(),
      ...(options.boundAuditActor !== undefined ? { boundAuditActor: options.boundAuditActor } : {}),
    });
    this.invocationId = options.invocationId ?? (headerCI(nativeInvocation.headers, "ce-id") || randomUUID());
    this.functionName = options.functionName ?? "azure-function";
    this.traceContext =
      headerCI(nativeInvocation.headers, "traceparent") ||
      headerCI(nativeInvocation.headers, "X-Cloud-Trace-Context");
  }

  protected override cloneWithActor(actor: Readonly<AuditActor>): this {
    return new BridgeFunctionContext(this.native, {
      invocationId: this.invocationId,
      functionName: this.functionName,
      schemaMode: this.schemaMode,
      boundAuditActor: actor,
    }) as this;
  }
}

async function invokeWithActor<T>(
  ctx: BridgeFunctionContext,
  req: NativeInvocation,
  fn: () => T | Promise<T>,
): Promise<T> {
  const sub = headerCI(req.headers, "ce-actorsubject");
  const actor: AuditActorInput | undefined = sub ? { actor: sub } : ctx.boundAuditActor;
  if (actor !== undefined) {
    return await ctx.withAuditActor(actor, async () => await fn());
  }
  return await fn();
}

function normalizeHttpShimResponse(raw: unknown): HttpShimResponse {
  if (
    raw &&
    typeof raw === "object" &&
    !Array.isArray(raw) &&
    !Buffer.isBuffer(raw) &&
    typeof (raw as { statusCode?: unknown }).statusCode === "number" &&
    "body" in raw
  ) {
    const rec = raw as {
      statusCode: number;
      headers?: Record<string, unknown>;
      body: unknown;
      cookies?: readonly string[];
      multiValueHeaders?: Readonly<Record<string, readonly string[]>>;
    };
    const headers: Record<string, string> = {};
    if (rec.headers && typeof rec.headers === "object") {
      for (const [k, v] of Object.entries(rec.headers)) {
        headers[k] = String(v);
      }
    }
    let bodyBuf: Buffer;
    if (Buffer.isBuffer(rec.body)) {
      bodyBuf = rec.body;
    } else if (typeof rec.body === "string") {
      bodyBuf = Buffer.from(rec.body, "utf8");
    } else if (rec.body === undefined || rec.body === null) {
      bodyBuf = Buffer.alloc(0);
    } else {
      bodyBuf = Buffer.from(JSON.stringify(rec.body), "utf8");
    }
    return {
      statusCode: rec.statusCode,
      headers,
      body: bodyBuf,
      ...(rec.cookies !== undefined ? { cookies: rec.cookies } : {}),
      ...(rec.multiValueHeaders !== undefined ? { multiValueHeaders: rec.multiValueHeaders } : {}),
    };
  }
  return {
    statusCode: 200,
    headers: { "content-type": "application/json" },
    body: Buffer.from(JSON.stringify(raw ?? { status: "ok" }), "utf8"),
  };
}

function applyStrictAzureHeaders(resp: HttpShimResponse, ctx: BridgeFunctionContext): HttpShimResponse {
  if (ctx.schemaMode !== SchemaMode.STRICT_ENVELOPE) {
    return resp;
  }
  const headers: Record<string, string> = { ...resp.headers };
  if (!Object.keys(headers).some((k) => k.toLowerCase() === "x-ms-invocation-id")) {
    headers["x-ms-invocation-id"] = ctx.invocationId;
  }
  return { ...resp, headers };
}

export function adaptAzureHttp(
  handler: (req: NativeInvocation, context: BridgeFunctionContext) => unknown | Promise<unknown>,
  options: BridgeFunctionContextOptions = {},
): (req: NativeInvocation) => Promise<HttpShimResponse> {
  return async (req: NativeInvocation): Promise<HttpShimResponse> => {
    const ctx = new BridgeFunctionContext(req, options);
    const buf = bodyToBuffer(req.body);
    if (ctx.schemaMode === SchemaMode.STRICT_ENVELOPE && buf.length > STRICT_MAX_SYNC_BYTES) {
      return {
        statusCode: 413,
        headers: { "content-type": "application/json" },
        body: Buffer.from('{"error":"request payload exceeds 6 MiB strict envelope limit"}', "utf8"),
      };
    }
    try {
      const out = await invokeWithActor(ctx, req, () => handler(req, ctx));
      return applyStrictAzureHeaders(normalizeHttpShimResponse(out), ctx);
    } catch {
      return {
        statusCode: 500,
        headers: { "content-type": "application/json" },
        body: Buffer.from('{"error":"azure http handler failed"}', "utf8"),
      };
    }
  };
}

export function adaptAzureCosmos(
  handler: (docs: Record<string, unknown>[], context: BridgeFunctionContext) => unknown | Promise<unknown>,
  options: BridgeFunctionContextOptions = {},
): (req: NativeInvocation) => Promise<HttpShimResponse> {
  return async (req: NativeInvocation): Promise<HttpShimResponse> => {
    const ctx = new BridgeFunctionContext(req, options);
    const raw = bodyToBuffer(req.body).toString("utf8");
    let parsed: unknown = [];
    if (raw.trim().length > 0) {
      try {
        parsed = JSON.parse(raw) as unknown;
        if (!parsed || typeof parsed !== "object") {
          return {
            statusCode: 400,
            headers: { "content-type": "application/json" },
            body: Buffer.from('{"error":"invalid cosmos trigger JSON"}', "utf8"),
          };
        }
      } catch {
        return {
          statusCode: 400,
          headers: { "content-type": "application/json" },
          body: Buffer.from('{"error":"invalid cosmos trigger JSON"}', "utf8"),
        };
      }
    }
    let docs: Record<string, unknown>[] = [];
    if (Array.isArray(parsed)) {
      for (const item of parsed) {
        if (!item || typeof item !== "object" || Array.isArray(item)) {
          return {
            statusCode: 400,
            headers: { "content-type": "application/json" },
            body: Buffer.from('{"error":"invalid cosmos trigger JSON"}', "utf8"),
          };
        }
      }
      docs = parsed as Record<string, unknown>[];
    } else {
      const obj = parsed as Record<string, unknown>;
      if ("Documents" in obj && obj["Documents"] !== undefined && obj["Documents"] !== null) {
        if (!Array.isArray(obj["Documents"])) {
          return {
            statusCode: 400,
            headers: { "content-type": "application/json" },
            body: Buffer.from('{"error":"invalid cosmos trigger Documents"}', "utf8"),
          };
        }
        for (const item of obj["Documents"]) {
          if (!item || typeof item !== "object" || Array.isArray(item)) {
            return {
              statusCode: 400,
              headers: { "content-type": "application/json" },
              body: Buffer.from('{"error":"invalid cosmos trigger Documents"}', "utf8"),
            };
          }
        }
        docs = obj["Documents"] as Record<string, unknown>[];
      } else {
        docs = [obj];
      }
    }
    try {
      const out = await invokeWithActor(ctx, req, () => handler(docs, ctx));
      return {
        statusCode: 200,
        headers: { "content-type": "application/json" },
        body: Buffer.from(JSON.stringify(out ?? { status: "processed", documents: docs.length }), "utf8"),
      };
    } catch {
      return {
        statusCode: 500,
        headers: { "content-type": "application/json" },
        body: Buffer.from('{"error":"cosmos handler failed"}', "utf8"),
      };
    }
  };
}

export function adaptAzureEventGridWebhook(
  handler: (events: Record<string, unknown>[], context: BridgeFunctionContext) => unknown | Promise<unknown>,
  options: BridgeFunctionContextOptions = {},
): (req: NativeInvocation) => Promise<HttpShimResponse> {
  return async (req: NativeInvocation): Promise<HttpShimResponse> => {
    if ((req.method ?? "POST").toUpperCase() === "OPTIONS") {
      const origin = headerCI(req.headers, "WebHook-Request-Origin", "*");
      return {
        statusCode: 200,
        headers: { "WebHook-Allowed-Origin": origin, "WebHook-Allowed-Rate": "*" },
        body: Buffer.alloc(0),
      };
    }
    let parsed: unknown;
    try {
      parsed = JSON.parse(bodyToBuffer(req.body).toString("utf8")) as unknown;
      if (!parsed || typeof parsed !== "object") {
        return {
          statusCode: 400,
          headers: { "content-type": "application/json" },
          body: Buffer.from('{"error":"invalid webhook JSON"}', "utf8"),
        };
      }
    } catch {
      return {
        statusCode: 400,
        headers: { "content-type": "application/json" },
        body: Buffer.from('{"error":"invalid webhook JSON"}', "utf8"),
      };
    }
    const rawEvents: unknown[] = Array.isArray(parsed) ? parsed : [parsed];
    const events: Record<string, unknown>[] = [];
    const isValidationHdr = headerCI(req.headers, "aeg-event-type").toLowerCase() === "subscriptionvalidation";
    for (const rawEv of rawEvents) {
      if (!rawEv || typeof rawEv !== "object" || Array.isArray(rawEv)) {
        return {
          statusCode: 400,
          headers: { "content-type": "application/json" },
          body: Buffer.from('{"error":"invalid webhook event object"}', "utf8"),
        };
      }
      const ev = rawEv as Record<string, unknown>;
      const rawEvType = ev["eventType"];
      if (rawEvType !== undefined && rawEvType !== null && typeof rawEvType !== "string") {
        return {
          statusCode: 400,
          headers: { "content-type": "application/json" },
          body: Buffer.from('{"error":"invalid webhook eventType"}', "utf8"),
        };
      }
      const rawData = ev["data"];
      if (rawData !== undefined && rawData !== null && (typeof rawData !== "object" || Array.isArray(rawData))) {
        return {
          statusCode: 400,
          headers: { "content-type": "application/json" },
          body: Buffer.from('{"error":"invalid webhook event data"}', "utf8"),
        };
      }
      if (rawEvType === "Microsoft.EventGrid.SubscriptionValidationEvent" || isValidationHdr) {
        const dataObj =
          rawData && typeof rawData === "object" && !Array.isArray(rawData)
            ? (rawData as Record<string, unknown>)
            : undefined;
        if (dataObj && "validationCode" in dataObj && dataObj["validationCode"] !== undefined && dataObj["validationCode"] !== null) {
          const rawCode = dataObj["validationCode"];
          if (typeof rawCode !== "string") {
            return {
              statusCode: 400,
              headers: { "content-type": "application/json" },
              body: Buffer.from('{"error":"invalid webhook validationCode"}', "utf8"),
            };
          }
          if (rawCode.length > 0) {
            return {
              statusCode: 200,
              headers: { "content-type": "application/json" },
              body: Buffer.from(JSON.stringify({ validationResponse: rawCode }), "utf8"),
            };
          }
        }
      }
      events.push(ev);
    }
    const ctx = new BridgeFunctionContext(req, options);
    try {
      const out = await invokeWithActor(ctx, req, () => handler(events, ctx));
      return {
        statusCode: 200,
        headers: { "content-type": "application/json" },
        body: Buffer.from(JSON.stringify(out ?? { status: "accepted", count: events.length }), "utf8"),
      };
    } catch {
      return {
        statusCode: 500,
        headers: { "content-type": "application/json" },
        body: Buffer.from('{"error":"webhook handler failed"}', "utf8"),
      };
    }
  };
}
