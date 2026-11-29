import { inspect } from "node:util";
import { ATTR_CE_ACTOR_SUBJECT, AuthMode, SchemaMode } from "@gcp-migration-bridges/core";
import { describe, expect, it } from "vitest";
import {
  type NativeInvocation,
  ServerlessShimClient,
  adaptAzureCosmos,
  adaptAzureEventGridWebhook,
  adaptAzureHttp,
  adaptLambdaDynamoDBHandler,
  adaptLambdaEventBridgeHandler,
  adaptLambdaHttpV1,
  adaptLambdaHttpV2,
  adaptLambdaS3Handler,
  adaptLambdaSqsHandler,
} from "../src/index.js";
import { adaptLambdaEventBridgeHandler as adaptEbFromAws } from "../src/aws/index.js";

describe("ServerlessShimClient & Adapters (Stage 2 TypeScript)", () => {
  it("exposes .native, redacts oidcToken in JSON.stringify & util.inspect, and propagates AuditActor", () => {
    const sentinel = { kind: "native-http" };
    const secretJwt = "eyJhbGciOiJSUzI1NiJ9.ts-serverless-secret";
    const base = new ServerlessShimClient({
      nativeClient: sentinel,
      projectId: "proj-ts",
      schemaMode: SchemaMode.STRICT_ENVELOPE,
      boundAuditActor: {
        actor: "svc@corp.com",
        oidcToken: secretJwt,
        authMode: AuthMode.FEDERATED_PRINCIPAL,
      },
    });
    expect(base.native).toBe(sentinel);
    expect(JSON.stringify(base)).not.toContain(secretJwt);
    expect(inspect(base, { depth: 5 })).not.toContain(secretJwt);

    const scoped = base.forAuditActor({
      actor: "scoped@corp.com",
      oidcToken: "eyJhbGciOiJSUzI1NiJ9.scoped-secret",
    });
    expect(scoped).not.toBe(base);
    expect(scoped.native).toBe(sentinel);
    expect(JSON.stringify(scoped)).not.toContain("scoped-secret");
    expect(inspect(scoped, { depth: 5 })).not.toContain("scoped-secret");
    expect(scoped.buildAuditHeaders({ srcOp: "lambda.Invoke" }).pubsubAttributes[ATTR_CE_ACTOR_SUBJECT]).toBe(
      "scoped@corp.com",
    );
  });

  it("adapts AWS Lambda HTTP v2/v1, SQS batchItemFailures, S3 %2B, DynamoDB, and Azure triggers", async () => {
    const v2 = adaptLambdaHttpV2((ev, ctx) => ({
      isB64: ev["isBase64Encoded"],
      cookies: ev["cookies"],
      trace: ctx.xrayTraceId,
      rawPath: ctx.native.path,
    }));
    const r2 = await v2({
      method: "POST",
      path: "/bin",
      headers: {
        "content-type": "application/octet-stream",
        cookie: "s=1; t=2",
        traceparent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
      },
      body: Buffer.from([0x00, 0x01, 0xff]),
    });
    expect(r2.statusCode).toBe(200);
    const doc2 = JSON.parse(r2.body.toString("utf8")) as Record<string, unknown>;
    expect(doc2["isB64"]).toBe(true);
    expect(doc2["cookies"]).toEqual(["s=1", "t=2"]);
    expect(String(doc2["trace"])).toContain("4bf92f35");

    const v1 = adaptLambdaHttpV1((ev) => ({ statusCode: 200, body: ev["httpMethod"] }));
    const r1 = await v1({ method: "GET", path: "/v1" });
    expect(r1.body.toString("utf8")).toBe("GET");

    const sqs = adaptLambdaSqsHandler((ev) => {
      const recs = ev["Records"] as Array<{ messageId: string }>;
      return { batchItemFailures: [{ itemIdentifier: recs[0]?.messageId }] };
    });
    const rSqs = await sqs({
      body: JSON.stringify({
        message: { data: Buffer.from("order-1").toString("base64"), messageId: "m-1", orderingKey: "g" },
      }),
    });
    expect(rSqs.statusCode).toBe(500);

    let capturedKey = "";
    const s3 = adaptLambdaS3Handler((ev) => {
      const recs = ev["Records"] as Array<{ s3: { object: { key: string } } }>;
      capturedKey = recs[0]?.s3.object.key ?? "";
      return {};
    });
    const rS3 = await s3({ body: JSON.stringify({ bucket: "b", name: "dir/a+b c/café.txt", size: "12" }) });
    expect(rS3.statusCode).toBe(200);
    expect(capturedKey).toContain("%2B");
    expect(decodeURIComponent(capturedKey.replaceAll("+", " "))).toBe("dir/a+b c/café.txt");

    const ddb = adaptLambdaDynamoDBHandler((ev) => ev);
    const rDdb = await ddb({
      body: JSON.stringify({ value: { fields: { status: { stringValue: "PAID" } } } }),
    });
    expect(rDdb.statusCode).toBe(200);

    const azHttp = adaptAzureHttp((req: NativeInvocation) => ({ path: req.path }));
    expect((await azHttp({ path: "/_shim/azure/api/health" })).statusCode).toBe(200);

    const azCos = adaptAzureCosmos((docs) => ({ count: docs.length }));
    expect(JSON.parse((await azCos({ body: '[{"id":"1"}]' })).body.toString("utf8"))).toEqual({ count: 1 });

    const azWh = adaptAzureEventGridWebhook(() => ({ ok: true }));
    const rWhOpt = await azWh({ method: "OPTIONS", headers: { "WebHook-Request-Origin": "eg.net" } });
    expect(rWhOpt.headers["WebHook-Allowed-Origin"]).toBe("eg.net");
    const rWhVal = await azWh({
      method: "POST",
      headers: { "aeg-event-type": "SubscriptionValidation" },
      body: JSON.stringify([{ eventType: "Microsoft.EventGrid.SubscriptionValidationEvent", data: { validationCode: "c1" } }]),
    });
    expect(JSON.parse(rWhVal.body.toString("utf8"))).toEqual({ validationResponse: "c1" });
  });

  it("supports adaptLambdaEventBridgeHandler, malformed JSON 400 / handler 500, HttpShimResponse override, idempotent close(), ce-actorsubject, and STRICT_ENVELOPE", async () => {
    expect(adaptLambdaEventBridgeHandler).toBe(adaptEbFromAws);

    // EventBridge adapter
    const eb = adaptLambdaEventBridgeHandler((ev, ctx) => ({
      ver: ev["version"],
      dt: ev["detail-type"],
      src: ev["source"],
      detail: ev["detail"],
      actor: ctx.effectiveAuditActor()?.actor ?? "",
    }));
    const rEb = await eb({
      headers: { "ce-type": "order.created", "ce-source": "orders.svc", "ce-actorsubject": "eb@corp.com" },
      body: '{"id":42}',
    });
    expect(rEb.statusCode).toBe(200);
    expect(JSON.parse(rEb.body.toString("utf8"))).toEqual({
      ver: "0",
      dt: "order.created",
      src: "orders.svc",
      detail: { id: 42 },
      actor: "eb@corp.com",
    });
    expect((await eb({ body: "{bad" })).statusCode).toBe(400);

    // Malformed JSON -> 400 and handler throw -> 500
    const ddb = adaptLambdaDynamoDBHandler(() => {
      throw new Error("boom");
    });
    expect((await ddb({ body: "{bad-json" })).statusCode).toBe(400);
    expect((await ddb({ body: '{"value":{"fields":{}}}' })).statusCode).toBe(500);

    const s3Err = adaptLambdaS3Handler(() => {
      throw new Error("boom");
    });
    expect((await s3Err({ body: '{"bucket":"b","name":"k"}' })).statusCode).toBe(500);

    const cos = adaptAzureCosmos(() => ({ ok: true }));
    expect((await cos({ body: "{bad-json" })).statusCode).toBe(400);

    const wh = adaptAzureEventGridWebhook(() => ({ ok: true }));
    expect((await wh({ body: "{bad-json" })).statusCode).toBe(400);

    // HttpShimResponse override in adaptAzureHttp
    const azCustom = adaptAzureHttp(() => ({
      statusCode: 201,
      headers: { "x-az": "yes" },
      body: "created",
    }));
    const rAzCustom = await azCustom({ path: "/items" });
    expect(rAzCustom.statusCode).toBe(201);
    expect(rAzCustom.headers["x-az"]).toBe("yes");
    expect(rAzCustom.body.toString("utf8")).toBe("created");

    // Idempotent close() + clone non-disposal
    let closeCalls = 0;
    const client = new ServerlessShimClient({
      nativeClient: {},
      closeHook: () => {
        closeCalls += 1;
      },
    });
    const clone = client.forAuditActor({ actor: "clone@corp.com" });
    await clone.close();
    expect(closeCalls).toBe(0);
    await client.close();
    await client.close();
    expect(closeCalls).toBe(1);

    // ce-actorsubject propagation across adapters
    const v2Actor = adaptLambdaHttpV2((_ev, ctx) => ({ actor: ctx.effectiveAuditActor()?.actor ?? "" }));
    expect(JSON.parse((await v2Actor({ headers: { "ce-actorsubject": "u@corp.com" } })).body.toString("utf8"))).toEqual({
      actor: "u@corp.com",
    });
    const azActor = adaptAzureHttp((_req, ctx) => ({ actor: ctx.effectiveAuditActor()?.actor ?? "" }));
    expect(JSON.parse((await azActor({ headers: { "ce-actorsubject": "u@corp.com" } })).body.toString("utf8"))).toEqual({
      actor: "u@corp.com",
    });

    // STRICT_ENVELOPE vs BILINGUAL_NATIVE
    const v2Bi = adaptLambdaHttpV2(() => ({ ok: true }), { schemaMode: SchemaMode.BILINGUAL_NATIVE });
    const v2St = adaptLambdaHttpV2(() => ({ ok: true }), { schemaMode: SchemaMode.STRICT_ENVELOPE });
    const rBi = await v2Bi({ headers: { traceparent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01" } });
    const rSt = await v2St({ headers: { traceparent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01" } });
    expect(rBi.headers["x-amzn-requestid"]).toBeUndefined();
    expect(rSt.headers["x-amzn-requestid"]).toBeTruthy();
    expect(rSt.headers["x-amzn-trace-id"]).toBeTruthy();
    expect((await v2St({ body: Buffer.alloc(6 * 1024 * 1024 + 1) })).statusCode).toBe(413);

    const azSt = adaptAzureHttp(() => ({ ok: true }), { schemaMode: SchemaMode.STRICT_ENVELOPE });
    expect((await azSt({})).headers["x-ms-invocation-id"]).toBeTruthy();
    expect((await azSt({ body: Buffer.alloc(6 * 1024 * 1024 + 1) })).statusCode).toBe(413);

    const psSns = JSON.stringify({
      message: { data: Buffer.from(JSON.stringify({ Type: "Notification", Message: "unwrapped" })).toString("base64") },
    });
    const sqsBi = adaptLambdaSqsHandler((ev) => ({ body: (ev["Records"] as Array<{ body: string }>)[0]?.body }), {
      schemaMode: SchemaMode.BILINGUAL_NATIVE,
    });
    const sqsSt = adaptLambdaSqsHandler(
      (ev) => ({
        body: (ev["Records"] as Array<{ body: string; attributes: Record<string, string> }>)[0]?.body,
        mode: (ev["Records"] as Array<{ body: string; attributes: Record<string, string> }>)[0]?.attributes[
          "MessageEnvelopeMode"
        ],
      }),
      { schemaMode: SchemaMode.STRICT_ENVELOPE },
    );
    expect(JSON.parse((await sqsBi({ body: psSns })).body.toString("utf8"))).toEqual({ body: "unwrapped" });
    const stSqsOut = JSON.parse((await sqsSt({ body: psSns })).body.toString("utf8")) as {
      body: string;
      mode: string;
    };
    expect(JSON.parse(stSqsOut.body)).toMatchObject({ Type: "Notification" });
    expect(stSqsOut.mode).toBe("STRICT_ENVELOPE");

    const s3St = adaptLambdaS3Handler(
      (ev) => ({ cfg: (ev["Records"] as Array<{ s3: { configurationId?: string } }>)[0]?.s3.configurationId }),
      { schemaMode: SchemaMode.STRICT_ENVELOPE },
    );
    expect(JSON.parse((await s3St({ body: '{"Event":"s3:TestEvent"}' })).body.toString("utf8"))).toEqual({
      event: "s3:TestEvent",
    });
    expect(JSON.parse((await s3St({ body: '{"bucket":"b","name":"k"}' })).body.toString("utf8"))).toEqual({
      cfg: "strict-envelope",
    });

    // SQS push input validation (must return 400 JSON error, never uncaught crash)
    const sqsVal = adaptLambdaSqsHandler(() => ({ status: "ok" }));
    for (const badBody of [
      "null",
      '{"message":"bad"}',
      '{"message":{"data":1234}}',
      '{"message":{"data":"not-valid-b64!!!"}}',
      '{"message":{"data":"//4="}}',
      '{"message":{"data":"","attributes":"bad"}}',
      '{"message":{"data":""},"deliveryAttempt":{"bad":1}}',
      '{"message":{"data":""},"deliveryAttempt":true}',
      '{"message":{"data":""},"deliveryAttempt":"2"}',
    ]) {
      const resp = await sqsVal({ body: badBody });
      expect(resp.statusCode).toBe(400);
    }

    // S3, DynamoDB, Azure Cosmos, and EventGrid Webhook JSON-object & type guards (New Blocking A)
    let capturedS3Size = -1;
    const s3Val = adaptLambdaS3Handler((ev) => {
      const recs = ev["Records"] as Array<{ s3: { object: { size: number } } }>;
      capturedS3Size = recs[0]!.s3.object.size;
      return {};
    });
    for (const badBody of ["null", "[]", "123", '"str"']) {
      expect((await s3Val({ body: badBody })).statusCode).toBe(400);
    }
    const rS3Nan = await s3Val({ body: '{"bucket":"b","name":"k","size":"abc"}' });
    expect(rS3Nan.statusCode).toBe(200);
    expect(capturedS3Size).toBe(0);

    const ddbVal = adaptLambdaDynamoDBHandler(() => ({ ok: true }));
    for (const badBody of [
      "null",
      "[]",
      "123",
      '{"value":"bad"}',
      '{"oldValue":[]}',
      '{"value":{"fields":"bad"}}',
      '{"oldValue":{"fields":123}}',
    ]) {
      expect((await ddbVal({ body: badBody })).statusCode).toBe(400);
    }
    const ddbNested = adaptLambdaDynamoDBHandler((ev) => ev);
    const rDdbBadNested = await ddbNested({
      body: '{"value":{"fields":{"x":{"arrayValue":{"values":123}},"m":{"mapValue":{"fields":null}}}}}',
    });
    expect(rDdbBadNested.statusCode).toBe(200);
    const ddbNestedDoc = JSON.parse(rDdbBadNested.body.toString("utf8")) as {
      Records: Array<{ dynamodb: { NewImage: Record<string, unknown> } }>;
    };
    expect(ddbNestedDoc.Records[0]?.dynamodb.NewImage["x"]).toEqual({ L: [] });
    expect(ddbNestedDoc.Records[0]?.dynamodb.NewImage["m"]).toEqual({ M: {} });

    const cosVal = adaptAzureCosmos(() => ({ ok: true }));
    for (const badBody of ["null", "123", "[null]", '{"Documents":"bad"}', '{"Documents":[null]}']) {
      expect((await cosVal({ body: badBody })).statusCode).toBe(400);
    }

    const whVal = adaptAzureEventGridWebhook(() => ({ ok: true }));
    for (const badBody of [
      "null",
      "123",
      "[null]",
      '{"eventType":123,"data":{}}',
      '{"eventType":"t","data":"bad"}',
      '{"eventType":"Microsoft.EventGrid.SubscriptionValidationEvent","data":{"validationCode":123}}',
    ]) {
      expect((await whVal({ body: badBody })).statusCode).toBe(400);
    }
  });
});
