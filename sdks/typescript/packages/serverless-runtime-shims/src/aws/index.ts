import { randomUUID } from "node:crypto";
import {
  type AuditActor,
  type AuditActorInput,
  BridgeClient,
  SchemaMode,
  formatXRayTraceId,
  parseCloudTraceContext,
  parseW3CTraceparent,
  schemaModeFromEnv,
} from "@gcp-migration-bridges/core";
import type { HttpShimResponse, NativeInvocation } from "../client.js";

const STRICT_MAX_SYNC_BYTES = 6 * 1024 * 1024;

const BINARY_CT_PREFIXES = [
  "application/octet-stream",
  "image/",
  "audio/",
  "video/",
  "application/protobuf",
  "application/x-protobuf",
  "multipart/form-data",
  "application/pdf",
  "application/zip",
];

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

function isBinaryPayload(contentType: string, buf: Buffer): boolean {
  const ct = contentType.toLowerCase().trim();
  if (BINARY_CT_PREFIXES.some((p) => ct.startsWith(p))) return true;
  if (buf.length === 0) return false;
  const decoded = buf.toString("utf8");
  return !Buffer.from(decoded, "utf8").equals(buf);
}

export function encodeS3ObjectKey(key: string): string {
  return key
    .split("/")
    .map((seg) => encodeURIComponent(seg).replaceAll("%20", "+"))
    .join("/");
}

function resolveXRayTrace(headers?: Readonly<Record<string, string>>): string {
  const tp = headerCI(headers, "traceparent");
  if (tp) {
    try {
      return formatXRayTraceId(parseW3CTraceparent(tp));
    } catch {
      // fall through
    }
  }
  const ct = headerCI(headers, "X-Cloud-Trace-Context");
  if (ct) {
    try {
      return formatXRayTraceId(parseCloudTraceContext(ct));
    } catch {
      // fall through
    }
  }
  return headerCI(headers, "X-Amzn-Trace-Id");
}

function firestoreValueToDdb(val: Record<string, unknown>): Record<string, unknown> | undefined {
  if ("stringValue" in val) return { S: String(val["stringValue"]) };
  if ("integerValue" in val) return { N: String(val["integerValue"]) };
  if ("doubleValue" in val) return { N: String(val["doubleValue"]) };
  if ("booleanValue" in val) return { BOOL: Boolean(val["booleanValue"]) };
  if ("nullValue" in val) return { NULL: true };
  if ("bytesValue" in val) return { B: String(val["bytesValue"]) };
  if ("timestampValue" in val) return { S: String(val["timestampValue"]) };
  if ("referenceValue" in val) return { S: String(val["referenceValue"]) };
  if ("arrayValue" in val) {
    const rawVals = (val["arrayValue"] as { values?: unknown } | undefined)?.values;
    const arr = Array.isArray(rawVals) ? rawVals : [];
    const list: Record<string, unknown>[] = [];
    for (const item of arr) {
      if (item && typeof item === "object" && !Array.isArray(item)) {
        const conv = firestoreValueToDdb(item as Record<string, unknown>);
        if (conv) list.push(conv);
      }
    }
    return { L: list };
  }
  if ("mapValue" in val) {
    const rawFields = (val["mapValue"] as { fields?: unknown } | undefined)?.fields;
    const fields =
      rawFields && typeof rawFields === "object" && !Array.isArray(rawFields)
        ? (rawFields as Record<string, unknown>)
        : {};
    return { M: firestoreFieldsToDdb(fields) };
  }
  return undefined;
}

function firestoreFieldsToDdb(fields: Record<string, unknown>): Record<string, unknown> {
  const out: Record<string, unknown> = {};
  for (const [k, raw] of Object.entries(fields)) {
    if (raw && typeof raw === "object") {
      const conv = firestoreValueToDdb(raw as Record<string, unknown>);
      if (conv) out[k] = conv;
    }
  }
  return out;
}

export interface BridgeLambdaContextOptions {
  readonly awsRequestId?: string;
  readonly invokedFunctionArn?: string;
  readonly functionName?: string;
  readonly functionVersion?: string;
  readonly awsRegion?: string;
  readonly awsAccountId?: string;
  readonly memoryLimitInMB?: number;
  readonly timeoutSeconds?: number;
  readonly schemaMode?: SchemaMode;
  readonly boundAuditActor?: AuditActor;
}

export class BridgeLambdaContext extends BridgeClient<NativeInvocation> {
  readonly awsRequestId: string;
  readonly invokedFunctionArn: string;
  readonly functionName: string;
  readonly functionVersion: string;
  readonly memoryLimitInMB: number;
  readonly xrayTraceId: string;
  private readonly deadlineEpochMs: number;

  constructor(nativeInvocation: NativeInvocation, options: BridgeLambdaContextOptions = {}) {
    super(nativeInvocation, {
      schemaMode: options.schemaMode ?? schemaModeFromEnv(),
      ...(options.boundAuditActor !== undefined ? { boundAuditActor: options.boundAuditActor } : {}),
    });
    this.awsRequestId = options.awsRequestId ?? (headerCI(nativeInvocation.headers, "ce-id") || randomUUID());
    this.invokedFunctionArn =
      options.invokedFunctionArn ?? "arn:aws:lambda:us-east-1:000000000000:function:shim:$LATEST";
    this.functionName = options.functionName ?? "shim";
    this.functionVersion = options.functionVersion ?? "$LATEST";
    this.memoryLimitInMB = options.memoryLimitInMB ?? 512;
    this.deadlineEpochMs = Date.now() + (options.timeoutSeconds ?? 300) * 1000;
    this.xrayTraceId = resolveXRayTrace(nativeInvocation.headers);
  }

  protected override cloneWithActor(actor: Readonly<AuditActor>): this {
    return new BridgeLambdaContext(this.native, {
      awsRequestId: this.awsRequestId,
      invokedFunctionArn: this.invokedFunctionArn,
      functionName: this.functionName,
      functionVersion: this.functionVersion,
      memoryLimitInMB: this.memoryLimitInMB,
      schemaMode: this.schemaMode,
      boundAuditActor: actor,
    }) as this;
  }

  getRemainingTimeInMillis(): number {
    return Math.max(0, this.deadlineEpochMs - Date.now());
  }
}

function parseApigwResponse(raw: unknown): HttpShimResponse {
  if (raw && typeof raw === "object" && !Array.isArray(raw) && "statusCode" in raw) {
    const rec = raw as Record<string, unknown>;
    const statusCode = Number(rec["statusCode"] ?? 200);
    const headers: Record<string, string> = {};
    if (rec["headers"] && typeof rec["headers"] === "object") {
      for (const [k, v] of Object.entries(rec["headers"] as Record<string, unknown>)) {
        headers[k] = String(v);
      }
    }
    const cookies = Array.isArray(rec["cookies"]) ? rec["cookies"].map((c) => String(c)) : [];
    const rawBody = rec["body"];
    let bodyBuf: Buffer;
    if (rawBody === undefined || rawBody === null) {
      bodyBuf = Buffer.alloc(0);
    } else if (typeof rawBody === "string") {
      bodyBuf = rec["isBase64Encoded"] ? Buffer.from(rawBody, "base64") : Buffer.from(rawBody, "utf8");
    } else {
      bodyBuf = Buffer.from(JSON.stringify(rawBody), "utf8");
    }
    return { statusCode, headers, body: bodyBuf, cookies };
  }
  return {
    statusCode: 200,
    headers: { "content-type": "application/json" },
    body: Buffer.from(JSON.stringify(raw ?? {}), "utf8"),
  };
}

async function invokeWithActor<T>(
  ctx: BridgeLambdaContext,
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

function applyStrictHttpHeaders(resp: HttpShimResponse, ctx: BridgeLambdaContext): HttpShimResponse {
  if (ctx.schemaMode !== SchemaMode.STRICT_ENVELOPE) {
    return resp;
  }
  const headers: Record<string, string> = { ...resp.headers };
  const lowerKeys = new Set(Object.keys(headers).map((k) => k.toLowerCase()));
  if (!lowerKeys.has("x-amzn-requestid")) {
    headers["x-amzn-requestid"] = ctx.awsRequestId;
  }
  if (ctx.xrayTraceId && !lowerKeys.has("x-amzn-trace-id")) {
    headers["x-amzn-trace-id"] = ctx.xrayTraceId;
  }
  return { ...resp, headers };
}

export function adaptLambdaHttpV2(
  handler: (event: Record<string, unknown>, context: BridgeLambdaContext) => unknown | Promise<unknown>,
  options: BridgeLambdaContextOptions = {},
): (req: NativeInvocation) => Promise<HttpShimResponse> {
  return async (req: NativeInvocation): Promise<HttpShimResponse> => {
    const ctx = new BridgeLambdaContext(req, options);
    const buf = bodyToBuffer(req.body);
    if (ctx.schemaMode === SchemaMode.STRICT_ENVELOPE && buf.length > STRICT_MAX_SYNC_BYTES) {
      return {
        statusCode: 413,
        headers: { "content-type": "application/json" },
        body: Buffer.from('{"error":"request payload exceeds 6 MiB strict envelope limit"}', "utf8"),
      };
    }
    const lowerHeaders: Record<string, string> = {};
    for (const [k, v] of Object.entries(req.headers ?? {})) {
      lowerHeaders[k.toLowerCase()] = v;
    }
    const cookieHdr = lowerHeaders["cookie"] ?? "";
    const cookies = cookieHdr
      ? cookieHdr
          .split(";")
          .map((c) => c.trim())
          .filter(Boolean)
      : [];
    const isB64 = isBinaryPayload(lowerHeaders["content-type"] ?? "", buf);
    const qsParams: Record<string, string> = {};
    if (req.queryString) {
      const sp = new URLSearchParams(req.queryString);
      for (const k of new Set(sp.keys())) {
        qsParams[k] = sp.getAll(k).join(",");
      }
    }
    const event: Record<string, unknown> = {
      version: "2.0",
      routeKey: "$default",
      rawPath: req.path ?? "/",
      rawQueryString: req.queryString ?? "",
      cookies,
      headers: lowerHeaders,
      isBase64Encoded: isB64,
      body: isB64 ? buf.toString("base64") : buf.toString("utf8"),
      ...(Object.keys(qsParams).length > 0 ? { queryStringParameters: qsParams } : {}),
      requestContext: {
        http: {
          method: req.method ?? "GET",
          path: req.path ?? "/",
          protocol: "HTTP/1.1",
          sourceIp: (lowerHeaders["x-forwarded-for"] ?? "127.0.0.1").split(",")[0]?.trim() || "127.0.0.1",
          userAgent: lowerHeaders["user-agent"] ?? "",
        },
        requestId: ctx.awsRequestId,
        routeKey: "$default",
        stage: "$default",
      },
    };
    try {
      const out = await invokeWithActor(ctx, req, () => handler(event, ctx));
      return applyStrictHttpHeaders(parseApigwResponse(out), ctx);
    } catch {
      return {
        statusCode: 502,
        headers: { "content-type": "application/json" },
        body: Buffer.from('{"error":"function invocation failed"}', "utf8"),
      };
    }
  };
}

export function adaptLambdaHttpV1(
  handler: (event: Record<string, unknown>, context: BridgeLambdaContext) => unknown | Promise<unknown>,
  options: BridgeLambdaContextOptions = {},
): (req: NativeInvocation) => Promise<HttpShimResponse> {
  return async (req: NativeInvocation): Promise<HttpShimResponse> => {
    const ctx = new BridgeLambdaContext(req, options);
    const buf = bodyToBuffer(req.body);
    if (ctx.schemaMode === SchemaMode.STRICT_ENVELOPE && buf.length > STRICT_MAX_SYNC_BYTES) {
      return {
        statusCode: 413,
        headers: { "content-type": "application/json" },
        body: Buffer.from('{"error":"request payload exceeds 6 MiB strict envelope limit"}', "utf8"),
      };
    }
    const lowerHeaders: Record<string, string> = {};
    const multiHeaders: Record<string, string[]> = {};
    for (const [k, v] of Object.entries(req.headers ?? {})) {
      const lk = k.toLowerCase();
      lowerHeaders[lk] = v;
      multiHeaders[lk] = [v];
    }
    const isB64 = isBinaryPayload(lowerHeaders["content-type"] ?? "", buf);
    const qsSingle: Record<string, string> = {};
    const qsMulti: Record<string, string[]> = {};
    if (req.queryString) {
      const sp = new URLSearchParams(req.queryString);
      for (const k of new Set(sp.keys())) {
        const vals = sp.getAll(k);
        if (vals.length > 0) {
          qsSingle[k] = vals[0] ?? "";
          qsMulti[k] = vals;
        }
      }
    }
    const event: Record<string, unknown> = {
      resource: "/{proxy+}",
      path: req.path ?? "/",
      httpMethod: req.method ?? "GET",
      headers: lowerHeaders,
      multiValueHeaders: multiHeaders,
      queryStringParameters: Object.keys(qsSingle).length > 0 ? qsSingle : null,
      multiValueQueryStringParameters: Object.keys(qsMulti).length > 0 ? qsMulti : null,
      isBase64Encoded: isB64,
      body: isB64 ? buf.toString("base64") : buf.toString("utf8"),
      requestContext: {
        requestId: ctx.awsRequestId,
        httpMethod: req.method ?? "GET",
        path: req.path ?? "/",
      },
    };
    try {
      const out = await invokeWithActor(ctx, req, () => handler(event, ctx));
      return applyStrictHttpHeaders(parseApigwResponse(out), ctx);
    } catch {
      return {
        statusCode: 502,
        headers: { "content-type": "application/json" },
        body: Buffer.from('{"error":"function invocation failed"}', "utf8"),
      };
    }
  };
}

export function adaptLambdaSqsHandler(
  handler: (event: Record<string, unknown>, context: BridgeLambdaContext) => unknown | Promise<unknown>,
  options: BridgeLambdaContextOptions = {},
): (req: NativeInvocation) => Promise<HttpShimResponse> {
  return async (req: NativeInvocation): Promise<HttpShimResponse> => {
    const ctx = new BridgeLambdaContext(req, options);
    let parsed: Record<string, unknown>;
    try {
      const rawParsed: unknown = JSON.parse(bodyToBuffer(req.body).toString("utf8"));
      if (!rawParsed || typeof rawParsed !== "object" || Array.isArray(rawParsed)) {
        return {
          statusCode: 400,
          headers: { "content-type": "application/json" },
          body: Buffer.from('{"error":"invalid Pub/Sub JSON"}', "utf8"),
        };
      }
      parsed = rawParsed as Record<string, unknown>;
    } catch {
      return {
        statusCode: 400,
        headers: { "content-type": "application/json" },
        body: Buffer.from('{"error":"invalid Pub/Sub JSON"}', "utf8"),
      };
    }
    const rawMsg = parsed["message"];
    if (rawMsg !== undefined && rawMsg !== null && (typeof rawMsg !== "object" || Array.isArray(rawMsg))) {
      return {
        statusCode: 400,
        headers: { "content-type": "application/json" },
        body: Buffer.from('{"error":"invalid Pub/Sub message"}', "utf8"),
      };
    }
    const msg = (rawMsg && typeof rawMsg === "object" ? rawMsg : {}) as Record<string, unknown>;
    let decoded = "";
    const rawData = msg["data"];
    if (rawData !== undefined && rawData !== null) {
      if (typeof rawData !== "string") {
        return {
          statusCode: 400,
          headers: { "content-type": "application/json" },
          body: Buffer.from('{"error":"invalid base64 message.data"}', "utf8"),
        };
      }
      if (rawData.length > 0) {
        if (rawData.length % 4 !== 0 || !/^[A-Za-z0-9+/]*={0,2}$/.test(rawData)) {
          return {
            statusCode: 400,
            headers: { "content-type": "application/json" },
            body: Buffer.from('{"error":"invalid base64 message.data"}', "utf8"),
          };
        }
        const rawBytes = Buffer.from(rawData, "base64");
        if (rawBytes.toString("base64") !== rawData) {
          return {
            statusCode: 400,
            headers: { "content-type": "application/json" },
            body: Buffer.from('{"error":"invalid base64 message.data"}', "utf8"),
          };
        }
        try {
          decoded = new TextDecoder("utf-8", { fatal: true }).decode(rawBytes);
        } catch {
          return {
            statusCode: 400,
            headers: { "content-type": "application/json" },
            body: Buffer.from('{"error":"invalid base64 message.data"}', "utf8"),
          };
        }
      }
    }
    const rawAttrs = msg["attributes"];
    if (rawAttrs !== undefined && rawAttrs !== null && (typeof rawAttrs !== "object" || Array.isArray(rawAttrs))) {
      return {
        statusCode: 400,
        headers: { "content-type": "application/json" },
        body: Buffer.from('{"error":"invalid Pub/Sub attributes"}', "utf8"),
      };
    }
    let deliveryAttempt = 1;
    const rawAttempt = parsed["deliveryAttempt"];
    if (rawAttempt !== undefined && rawAttempt !== null) {
      if (typeof rawAttempt !== "number" || !Number.isInteger(rawAttempt)) {
        return {
          statusCode: 400,
          headers: { "content-type": "application/json" },
          body: Buffer.from('{"error":"invalid Pub/Sub deliveryAttempt"}', "utf8"),
        };
      }
      deliveryAttempt = rawAttempt;
    }
    const msgId = typeof msg["messageId"] === "string" && msg["messageId"] ? msg["messageId"] : ctx.awsRequestId;
    const attrs: Record<string, string> = {
      ApproximateReceiveCount: String(deliveryAttempt),
    };
    if (typeof msg["orderingKey"] === "string" && msg["orderingKey"]) {
      attrs["MessageGroupId"] = msg["orderingKey"];
    }
    if (ctx.schemaMode === SchemaMode.STRICT_ENVELOPE) {
      attrs["MessageEnvelopeMode"] = "STRICT_ENVELOPE";
    } else {
      try {
        const inner = JSON.parse(decoded) as unknown;
        if (
          inner &&
          typeof inner === "object" &&
          !Array.isArray(inner) &&
          (inner as Record<string, unknown>)["Type"] === "Notification" &&
          typeof (inner as Record<string, unknown>)["Message"] === "string"
        ) {
          decoded = (inner as Record<string, string>)["Message"] ?? decoded;
        }
      } catch {
        // leave plain text/JSON untouched
      }
    }

    const event = {
      Records: [
        {
          messageId: msgId,
          receiptHandle: `pubsub-push-${msgId}`,
          body: decoded,
          attributes: attrs,
          eventSource: "aws:sqs",
        },
      ],
    };
    try {
      const res = (await invokeWithActor(ctx, req, () => handler(event, ctx))) as
        | { batchItemFailures?: unknown[] }
        | undefined;
      if (res && Array.isArray(res.batchItemFailures) && res.batchItemFailures.length > 0) {
        return {
          statusCode: 500,
          headers: { "content-type": "application/json" },
          body: Buffer.from(JSON.stringify(res), "utf8"),
        };
      }
      return {
        statusCode: 200,
        headers: { "content-type": "application/json" },
        body: Buffer.from(JSON.stringify(res ?? { status: "ok" }), "utf8"),
      };
    } catch {
      return {
        statusCode: 500,
        headers: { "content-type": "application/json" },
        body: Buffer.from('{"error":"sqs handler failed"}', "utf8"),
      };
    }
  };
}

export function adaptLambdaS3Handler(
  handler: (event: Record<string, unknown>, context: BridgeLambdaContext) => unknown | Promise<unknown>,
  options: BridgeLambdaContextOptions = {},
): (req: NativeInvocation) => Promise<HttpShimResponse> {
  return async (req: NativeInvocation): Promise<HttpShimResponse> => {
    const ctx = new BridgeLambdaContext(req, options);
    let obj: Record<string, unknown>;
    try {
      const rawParsed: unknown = JSON.parse(bodyToBuffer(req.body).toString("utf8"));
      if (!rawParsed || typeof rawParsed !== "object" || Array.isArray(rawParsed)) {
        return {
          statusCode: 400,
          headers: { "content-type": "application/json" },
          body: Buffer.from('{"error":"invalid CloudEvent JSON"}', "utf8"),
        };
      }
      obj = rawParsed as Record<string, unknown>;
    } catch {
      return {
        statusCode: 400,
        headers: { "content-type": "application/json" },
        body: Buffer.from('{"error":"invalid CloudEvent JSON"}', "utf8"),
      };
    }
    if (ctx.schemaMode === SchemaMode.STRICT_ENVELOPE && obj["Event"] === "s3:TestEvent") {
      return {
        statusCode: 200,
        headers: { "content-type": "application/json" },
        body: Buffer.from('{"event":"s3:TestEvent"}', "utf8"),
      };
    }
    const ceType = headerCI(req.headers, "ce-type", "google.cloud.storage.object.v1.finalized");
    const bucketName = obj["bucket"] === undefined || obj["bucket"] === null ? "" : String(obj["bucket"]);
    const objectName = obj["name"] === undefined || obj["name"] === null ? "" : String(obj["name"]);
    const generation = obj["generation"] === undefined || obj["generation"] === null ? "" : String(obj["generation"]);
    const rawSize = obj["size"];
    let safeSize = 0;
    if (typeof rawSize === "number") {
      safeSize = Number.isFinite(rawSize) ? Math.trunc(rawSize) : 0;
    } else if (typeof rawSize === "string" && rawSize.trim().length > 0) {
      const n = Number(rawSize.trim());
      safeSize = Number.isFinite(n) ? Math.trunc(n) : 0;
    }
    const s3Block: Record<string, unknown> = {
      bucket: { name: bucketName },
      object: {
        key: encodeS3ObjectKey(objectName),
        size: safeSize,
        versionId: generation,
      },
    };
    if (ctx.schemaMode === SchemaMode.STRICT_ENVELOPE) {
      s3Block["configurationId"] = "strict-envelope";
    }
    const event = {
      Records: [
        {
          eventSource: "aws:s3",
          eventName: ceType.endsWith(".deleted") ? "ObjectRemoved:Delete" : "ObjectCreated:Put",
          s3: s3Block,
        },
      ],
    };
    try {
      const res = await invokeWithActor(ctx, req, () => handler(event, ctx));
      return {
        statusCode: 200,
        headers: { "content-type": "application/json" },
        body: Buffer.from(JSON.stringify(res ?? {}), "utf8"),
      };
    } catch {
      return {
        statusCode: 500,
        headers: { "content-type": "application/json" },
        body: Buffer.from('{"error":"s3 handler failed"}', "utf8"),
      };
    }
  };
}

export function adaptLambdaDynamoDBHandler(
  handler: (event: Record<string, unknown>, context: BridgeLambdaContext) => unknown | Promise<unknown>,
  options: BridgeLambdaContextOptions = {},
): (req: NativeInvocation) => Promise<HttpShimResponse> {
  return async (req: NativeInvocation): Promise<HttpShimResponse> => {
    const ctx = new BridgeLambdaContext(req, options);
    let docEv: Record<string, unknown>;
    try {
      const rawDocEv: unknown = JSON.parse(bodyToBuffer(req.body).toString("utf8"));
      if (!rawDocEv || typeof rawDocEv !== "object" || Array.isArray(rawDocEv)) {
        return {
          statusCode: 400,
          headers: { "content-type": "application/json" },
          body: Buffer.from('{"error":"invalid CloudEvent JSON"}', "utf8"),
        };
      }
      docEv = rawDocEv as Record<string, unknown>;
    } catch {
      return {
        statusCode: 400,
        headers: { "content-type": "application/json" },
        body: Buffer.from('{"error":"invalid CloudEvent JSON"}', "utf8"),
      };
    }
    const rawVal = docEv["value"];
    if (rawVal !== undefined && rawVal !== null && (typeof rawVal !== "object" || Array.isArray(rawVal))) {
      return {
        statusCode: 400,
        headers: { "content-type": "application/json" },
        body: Buffer.from('{"error":"invalid CloudEvent value"}', "utf8"),
      };
    }
    const rawOld = docEv["oldValue"];
    if (rawOld !== undefined && rawOld !== null && (typeof rawOld !== "object" || Array.isArray(rawOld))) {
      return {
        statusCode: 400,
        headers: { "content-type": "application/json" },
        body: Buffer.from('{"error":"invalid CloudEvent oldValue"}', "utf8"),
      };
    }
    const valObj = rawVal && typeof rawVal === "object" ? (rawVal as Record<string, unknown>) : undefined;
    const oldObj = rawOld && typeof rawOld === "object" ? (rawOld as Record<string, unknown>) : undefined;
    const rawNewFields = valObj?.["fields"];
    if (
      rawNewFields !== undefined &&
      rawNewFields !== null &&
      (typeof rawNewFields !== "object" || Array.isArray(rawNewFields))
    ) {
      return {
        statusCode: 400,
        headers: { "content-type": "application/json" },
        body: Buffer.from('{"error":"invalid CloudEvent value.fields"}', "utf8"),
      };
    }
    const rawOldFields = oldObj?.["fields"];
    if (
      rawOldFields !== undefined &&
      rawOldFields !== null &&
      (typeof rawOldFields !== "object" || Array.isArray(rawOldFields))
    ) {
      return {
        statusCode: 400,
        headers: { "content-type": "application/json" },
        body: Buffer.from('{"error":"invalid CloudEvent oldValue.fields"}', "utf8"),
      };
    }
    const newImg =
      rawNewFields && typeof rawNewFields === "object"
        ? firestoreFieldsToDdb(rawNewFields as Record<string, unknown>)
        : undefined;
    const oldImg =
      rawOldFields && typeof rawOldFields === "object"
        ? firestoreFieldsToDdb(rawOldFields as Record<string, unknown>)
        : undefined;
    const event = {
      Records: [
        {
          eventID: ctx.awsRequestId,
          eventSource: "aws:dynamodb",
          eventName: newImg && !oldImg ? "INSERT" : oldImg && !newImg ? "REMOVE" : "MODIFY",
          dynamodb: {
            ...(newImg ? { NewImage: newImg } : {}),
            ...(oldImg ? { OldImage: oldImg } : {}),
          },
        },
      ],
    };
    try {
      const res = await invokeWithActor(ctx, req, () => handler(event, ctx));
      return {
        statusCode: 200,
        headers: { "content-type": "application/json" },
        body: Buffer.from(JSON.stringify(res ?? {}), "utf8"),
      };
    } catch {
      return {
        statusCode: 500,
        headers: { "content-type": "application/json" },
        body: Buffer.from('{"error":"dynamodb handler failed"}', "utf8"),
      };
    }
  };
}

export function adaptLambdaEventBridgeHandler(
  handler: (event: Record<string, unknown>, context: BridgeLambdaContext) => unknown | Promise<unknown>,
  options: BridgeLambdaContextOptions = {},
): (req: NativeInvocation) => Promise<HttpShimResponse> {
  return async (req: NativeInvocation): Promise<HttpShimResponse> => {
    const ctx = new BridgeLambdaContext(req, options);
    const raw = bodyToBuffer(req.body).toString("utf8");
    let detail: unknown = {};
    if (raw.trim().length > 0) {
      try {
        detail = JSON.parse(raw) as unknown;
      } catch {
        return {
          statusCode: 400,
          headers: { "content-type": "application/json" },
          body: Buffer.from('{"error":"invalid CloudEvent JSON"}', "utf8"),
        };
      }
    }
    const event: Record<string, unknown> = {
      version: "0",
      id: ctx.awsRequestId,
      "detail-type": headerCI(req.headers, "ce-type", "Scheduled Event"),
      source: headerCI(req.headers, "ce-source", "aws.events"),
      account: options.awsAccountId ?? "000000000000",
      region: options.awsRegion ?? "us-east-1",
      detail,
    };
    try {
      const res = await invokeWithActor(ctx, req, () => handler(event, ctx));
      return {
        statusCode: 200,
        headers: { "content-type": "application/json" },
        body: Buffer.from(JSON.stringify(res ?? {}), "utf8"),
      };
    } catch {
      return {
        statusCode: 500,
        headers: { "content-type": "application/json" },
        body: Buffer.from('{"error":"eventbridge handler failed"}', "utf8"),
      };
    }
  };
}
