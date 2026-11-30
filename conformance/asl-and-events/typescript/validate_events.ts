import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import type {
  APIGatewayProxyEvent,
  APIGatewayProxyEventV2,
  DynamoDBStreamEvent,
  EventBridgeEvent,
  S3Event,
  SNSEvent,
  SQSBatchResponse,
  SQSEvent,
} from "aws-lambda";

interface EventCase {
  id: string;
  eventType: string;
  payload: unknown;
}

interface FixtureDoc {
  upstreamCases?: EventCase[];
  batchItemFailureCases?: EventCase[];
}

function asObject(val: unknown, ctx: string): Record<string, unknown> {
  assert.ok(val !== null && typeof val === "object" && !Array.isArray(val), `${ctx}: expected JSON object`);
  return val as Record<string, unknown>;
}

function assertNonEmptyString(val: unknown, ctx: string): string {
  assert.equal(typeof val, "string", `${ctx}: expected string`);
  assert.ok((val as string).length > 0, `${ctx}: expected non-empty string`);
  return val as string;
}

function validateAPIGWV1(payload: unknown, id: string): APIGatewayProxyEvent {
  const ev = asObject(payload, id) as unknown as APIGatewayProxyEvent;
  assertNonEmptyString(ev.httpMethod, `${id}.httpMethod`);
  assertNonEmptyString(ev.path, `${id}.path`);
  const rc = asObject(ev.requestContext, `${id}.requestContext`);
  assertNonEmptyString(rc.requestId, `${id}.requestContext.requestId`);
  return ev;
}

function validateAPIGWV2(payload: unknown, id: string): APIGatewayProxyEventV2 {
  const ev = asObject(payload, id) as unknown as APIGatewayProxyEventV2;
  assert.equal(ev.version, "2.0", `${id}.version`);
  assertNonEmptyString(ev.rawPath, `${id}.rawPath`);
  const rc = asObject(ev.requestContext, `${id}.requestContext`);
  const http = asObject(rc.http, `${id}.requestContext.http`);
  assertNonEmptyString(http.method, `${id}.requestContext.http.method`);
  assertNonEmptyString(http.path, `${id}.requestContext.http.path`);
  return ev;
}

function validateSQS(payload: unknown, id: string): SQSEvent {
  const ev = asObject(payload, id) as unknown as SQSEvent;
  assert.ok(Array.isArray(ev.Records) && ev.Records.length > 0, `${id}.Records must be non-empty array`);
  for (const [idx, rec] of ev.Records.entries()) {
    assertNonEmptyString(rec.messageId, `${id}.Records[${idx}].messageId`);
    assert.equal(typeof rec.body, "string", `${id}.Records[${idx}].body`);
    assert.equal(rec.eventSource, "aws:sqs", `${id}.Records[${idx}].eventSource`);
  }
  return ev;
}

function validateSNS(payload: unknown, id: string): SNSEvent {
  const ev = asObject(payload, id) as unknown as SNSEvent;
  assert.ok(Array.isArray(ev.Records) && ev.Records.length > 0, `${id}.Records must be non-empty array`);
  for (const [idx, rec] of ev.Records.entries()) {
    assert.equal(rec.EventSource, "aws:sns", `${id}.Records[${idx}].EventSource`);
    const sns = asObject(rec.Sns, `${id}.Records[${idx}].Sns`);
    assertNonEmptyString(sns.MessageId, `${id}.Records[${idx}].Sns.MessageId`);
    assert.equal(typeof sns.Message, "string", `${id}.Records[${idx}].Sns.Message`);
  }
  return ev;
}

function validateS3(payload: unknown, id: string): S3Event {
  const ev = asObject(payload, id) as unknown as S3Event;
  assert.ok(Array.isArray(ev.Records) && ev.Records.length > 0, `${id}.Records must be non-empty array`);
  for (const [idx, rec] of ev.Records.entries()) {
    assert.equal(rec.eventSource, "aws:s3", `${id}.Records[${idx}].eventSource`);
    const s3 = asObject(rec.s3, `${id}.Records[${idx}].s3`);
    const bucket = asObject(s3.bucket, `${id}.Records[${idx}].s3.bucket`);
    const object = asObject(s3.object, `${id}.Records[${idx}].s3.object`);
    assertNonEmptyString(bucket.name, `${id}.Records[${idx}].s3.bucket.name`);
    assertNonEmptyString(object.key, `${id}.Records[${idx}].s3.object.key`);
  }
  return ev;
}

function validateDynamoDB(payload: unknown, id: string): DynamoDBStreamEvent {
  const ev = asObject(payload, id) as unknown as DynamoDBStreamEvent;
  assert.ok(Array.isArray(ev.Records) && ev.Records.length > 0, `${id}.Records must be non-empty array`);
  for (const [idx, rec] of ev.Records.entries()) {
    assert.equal(rec.eventSource, "aws:dynamodb", `${id}.Records[${idx}].eventSource`);
    assertNonEmptyString(rec.eventName, `${id}.Records[${idx}].eventName`);
    asObject(rec.dynamodb, `${id}.Records[${idx}].dynamodb`);
  }
  return ev;
}

function validateEventBridge(payload: unknown, id: string): EventBridgeEvent<string, Record<string, unknown>> {
  const ev = asObject(payload, id) as unknown as EventBridgeEvent<string, Record<string, unknown>>;
  assertNonEmptyString(ev["detail-type"], `${id}["detail-type"]`);
  assertNonEmptyString(ev.source, `${id}.source`);
  assert.ok(ev.detail !== undefined && ev.detail !== null, `${id}.detail`);
  return ev;
}

function validateSQSBatchResponse(payload: unknown, id: string): SQSBatchResponse {
  const obj = asObject(payload, id);
  assert.ok(Array.isArray(obj.batchItemFailures), `${id}.batchItemFailures must be array`);
  for (const [idx, item] of obj.batchItemFailures.entries()) {
    const failure = asObject(item, `${id}.batchItemFailures[${idx}]`);
    assertNonEmptyString(failure.itemIdentifier, `${id}.batchItemFailures[${idx}].itemIdentifier`);
  }
  return obj as unknown as SQSBatchResponse;
}

function validateCase(c: EventCase): void {
  if (c.eventType.startsWith("azure_")) {
    return;
  }
  switch (c.eventType) {
    case "apigw_v1":
      validateAPIGWV1(c.payload, c.id);
      break;
    case "apigw_v2":
      validateAPIGWV2(c.payload, c.id);
      break;
    case "sqs":
      validateSQS(c.payload, c.id);
      break;
    case "sns":
      validateSNS(c.payload, c.id);
      break;
    case "s3":
      validateS3(c.payload, c.id);
      break;
    case "dynamodb":
      validateDynamoDB(c.payload, c.id);
      break;
    case "eventbridge":
      validateEventBridge(c.payload, c.id);
      break;
    case "sqs_batch_response":
      validateSQSBatchResponse(c.payload, c.id);
      break;
    default:
      throw new Error(`${c.id}: unsupported eventType ${c.eventType}`);
  }
}

function parseCliArgs(argv: string[]): { batch?: string; eventType?: string; file?: string } {
  const out: { batch?: string; eventType?: string; file?: string } = {};
  for (let i = 0; i < argv.length; i++) {
    if (argv[i] === "--batch" && i + 1 < argv.length) {
      out.batch = argv[++i];
    } else if (argv[i] === "--event-type" && i + 1 < argv.length) {
      out.eventType = argv[++i];
    } else if (argv[i] === "--file" && i + 1 < argv.length) {
      out.file = argv[++i];
    }
  }
  return out;
}

function main(): void {
  const cli = parseCliArgs(process.argv.slice(2));
  const batchFile = cli.batch || process.env.ASL_EVENTS_BATCH_FILE;
  const evType = cli.eventType || process.env.ASL_EVENT_TYPE;
  const evFile = cli.file || process.env.ASL_EVENT_FILE;

  let cases: EventCase[] = [];
  if (batchFile) {
    const batch = JSON.parse(fs.readFileSync(batchFile, "utf-8")) as { cases?: EventCase[] };
    cases = batch.cases ?? [];
  } else if (evType) {
    const raw = !evFile || evFile === "-" ? fs.readFileSync(0, "utf-8") : fs.readFileSync(evFile, "utf-8");
    cases = [{ id: `single-${evType}`, eventType: evType, payload: JSON.parse(raw) }];
  } else {
    const scriptDir = path.dirname(fileURLToPath(import.meta.url));
    const eventsDir = path.resolve(scriptDir, "..", "events");
    const files = fs.readdirSync(eventsDir).filter((f) => f.endsWith(".json")).sort();
    for (const fname of files) {
      const doc = JSON.parse(fs.readFileSync(path.join(eventsDir, fname), "utf-8")) as FixtureDoc;
      for (const c of [...(doc.upstreamCases ?? []), ...(doc.batchItemFailureCases ?? [])]) {
        if (!c.eventType.startsWith("azure_")) {
          cases.push(c);
        }
      }
    }
  }

  assert.ok(cases.length > 0, "expected at least one event case");
  for (const c of cases) {
    validateCase(c);
  }
  console.log(`typescript @types/aws-lambda validated ${cases.length} event cases.`);
}

main();
