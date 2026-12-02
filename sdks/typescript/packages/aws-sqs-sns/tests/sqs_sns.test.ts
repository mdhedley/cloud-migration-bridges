import { createHash } from "node:crypto";
import { describe, expect, it } from "vitest";
import { ATTR_CE_ACTOR_SUBJECT, AuthMode } from "@cloud-migration-bridges/core";
import { PubSub } from "@google-cloud/pubsub";
import {
  BatchEntryIdsNotDistinctException,
  BatchRequestTooLongException,
  EmptyBatchRequestException,
  InvalidParameterValueException,
  MAX_MESSAGE_BYTES,
  PurgeQueueInProgressException,
  QueueDoesNotExistException,
  ReceiptCodec,
  ReceiptHandleIsInvalidException,
  SNSClient,
  SQSClient,
  TooManyEntriesInBatchRequestException,
  TopicNotFoundException,
  TransientServiceException,
  compilePubSubFilter,
  isInternalSqsAttribute,
  matchesFilterPolicy,
  md5OfMessageAttributes,
  md5OfMessageBody,
} from "../src/index.js";

function makeFakePubSub() {
  const published: Array<{
    topic: string;
    data: Buffer;
    attributes?: Record<string, string>;
    orderingKey?: string;
  }> = [];
  let publishErr: unknown;
  let seq = 0;

  const fakePubSub = {
    topic(name: string) {
      return {
        async publishMessage(msg: {
          data: Buffer;
          attributes?: Record<string, string>;
          orderingKey?: string;
        }) {
          if (publishErr) throw publishErr;
          seq += 1;
          published.push({ topic: name, ...msg });
          return `ts-msg-${seq}`;
        },
      };
    },
    async close() {},
  } as unknown as PubSub;

  return {
    pubsub: fakePubSub,
    published,
    setError(err: unknown) {
      publishErr = err;
    },
  };
}

function makeFakeSubscriber() {
  const queued: Array<{
    ackId: string;
    deliveryAttempt?: number;
    message: { messageId: string; data: Buffer; attributes?: Record<string, string> };
  }> = [];
  const acked: string[] = [];
  let pullErr: unknown;

  const subscriberClient = {
    async pull(req: { maxMessages: number }): Promise<[{ receivedMessages: typeof queued }]> {
      if (pullErr) throw pullErr;
      const batch = queued.splice(0, req.maxMessages);
      return [{ receivedMessages: batch }];
    },
    async acknowledge(req: { ackIds: string[] }) {
      acked.push(...req.ackIds);
    },
    async modifyAckDeadline() {},
  };

  return {
    subscriberClient,
    queued,
    acked,
    setPullError(err: unknown) {
      pullErr = err;
    },
  };
}

describe("Stage 2 TypeScript SQS & SNS bridge clients", () => {
  it("constructs real PubSub native escape hatch offline", async () => {
    const sqs = new SQSClient({ projectId: "offline-proj" });
    const sns = new SNSClient({ projectId: "offline-proj" });
    expect(sqs.native).toBeInstanceOf(PubSub);
    expect(sns.native).toBeInstanceOf(PubSub);
    await sqs.close();
    await sns.close();
  });

  it("preserves concrete types on forAuditActor, stamps ce-actorsubject, and redacts oidcToken", async () => {
    const fake = makeFakePubSub();
    const sub = makeFakeSubscriber();
    const base = new SQSClient({
      projectId: "proj-1",
      pubsub: fake.pubsub,
      subscriberClient: sub.subscriberClient,
    });

    const actor = {
      actor: "arn:aws:sts::123456789012:assumed-role/app/s1",
      oidcToken: "jwt.secret.token.do-not-leak",
      authMode: AuthMode.FEDERATED_PRINCIPAL,
      reason: "checkout",
    };

    const scoped = base.forAuditActor(actor);
    expect(scoped).toBeInstanceOf(SQSClient);
    expect(scoped).not.toBe(base);

    const sent = await scoped.sendMessage({
      QueueUrl: "http://localhost:8083/000000000000/orders",
      MessageBody: '{"id":"1"}',
      MessageAttributes: {
        event_type: { DataType: "String", StringValue: "order.created" },
      },
    });
    expect(sent.MD5OfMessageBody).toBe(md5OfMessageBody('{"id":"1"}'));
    expect(sent.MD5OfMessageAttributes).toBeTruthy();
    expect(fake.published.at(-1)?.attributes?.[ATTR_CE_ACTOR_SUBJECT]).toBe(actor.actor);
    expect(JSON.stringify(fake.published)).not.toContain("do-not-leak");

    const sns = new SNSClient({ projectId: "proj-1", pubsub: fake.pubsub }).forAuditActor(actor);
    expect(sns).toBeInstanceOf(SNSClient);
    await sns.publish({
      TopicArn: "arn:aws:sns:us-east-1:000000000000:order-events",
      Message: "hello",
    });
    expect(fake.published.at(-1)?.attributes?.[ATTR_CE_ACTOR_SUBJECT]).toBe(actor.actor);
  });

  it("excludes all internal attributes from MD5 and omits MD5OfMessageAttributes when empty", async () => {
    for (const k of [
      "_bridge_meta",
      "googclient_bridge_audit_actor",
      "x-bridge-audit-actor",
      "_t.event_type",
      "_sqs_deliver_after_ms",
      "_dedup_id",
      "_dlq_source_sub",
      "ce-actorsubject",
    ]) {
      expect(isInternalSqsAttribute(k)).toBe(true);
    }
    expect(isInternalSqsAttribute("event_type")).toBe(false);

    expect(
      md5OfMessageAttributes({
        _bridge_x: { DataType: "String", StringValue: "1" },
        "ce-actorsubject": { DataType: "String", StringValue: "alice" },
        _dlq_source_sub: { DataType: "String", StringValue: "sub" },
      }),
    ).toBe("");

    const fake = makeFakePubSub();
    const sub = makeFakeSubscriber();
    sub.queued.push({
      ackId: "ack-1",
      message: {
        messageId: "m1",
        data: Buffer.from("payload", "utf8"),
        attributes: {
          "ce-actorsubject": "alice",
          googclient_bridge_audit_actor: "alice",
          _dlq_source_sub: "src",
        },
      },
    });
    const sqs = new SQSClient({
      projectId: "p",
      pubsub: fake.pubsub,
      subscriberClient: sub.subscriberClient,
    });
    const rec = await sqs.receiveMessage({ QueueUrl: "orders" });
    expect(rec.Messages).toHaveLength(1);
    expect(rec.Messages[0]?.MD5OfBody).toBe(
      createHash("md5").update("payload", "utf8").digest("hex"),
    );
    expect(rec.Messages[0]?.MD5OfMessageAttributes).toBeUndefined();
    expect(rec.Messages[0]?.MessageAttributes).toBeUndefined();
  });

  it("enforces SQS limits, FIFO orderingKey, receipt HMAC tamper detection, and purge cooldown", async () => {
    const fake = makeFakePubSub();
    const sub = makeFakeSubscriber();
    const sqs = new SQSClient({
      projectId: "p",
      pubsub: fake.pubsub,
      subscriberClient: sub.subscriberClient,
    });

    await sqs.sendMessage({ QueueUrl: "orders", MessageBody: "a".repeat(MAX_MESSAGE_BYTES) });
    await expect(
      sqs.sendMessage({ QueueUrl: "orders", MessageBody: "a".repeat(MAX_MESSAGE_BYTES + 1) }),
    ).rejects.toThrow(InvalidParameterValueException);

    await expect(
      sqs.sendMessage({ QueueUrl: "orders", MessageBody: "x", MessageGroupId: "g1" }),
    ).rejects.toThrow(InvalidParameterValueException);
    await expect(
      sqs.sendMessage({ QueueUrl: "orders.fifo", MessageBody: "x" }),
    ).rejects.toThrow(InvalidParameterValueException);

    await sqs.sendMessage({
      QueueUrl: "orders.fifo",
      MessageBody: "x",
      MessageGroupId: "grp-1",
      MessageDeduplicationId: "dedup-1",
    });
    expect(fake.published.at(-1)?.orderingKey).toBe("grp-1");

    await expect(sqs.sendMessageBatch({ QueueUrl: "orders", Entries: [] })).rejects.toThrow(
      EmptyBatchRequestException,
    );
    await expect(
      sqs.sendMessageBatch({
        QueueUrl: "orders",
        Entries: Array.from({ length: 11 }, (_, i) => ({ Id: String(i), MessageBody: "x" })),
      }),
    ).rejects.toThrow(TooManyEntriesInBatchRequestException);
    await expect(
      sqs.sendMessageBatch({
        QueueUrl: "orders",
        Entries: [
          { Id: "dup", MessageBody: "1" },
          { Id: "dup", MessageBody: "2" },
        ],
      }),
    ).rejects.toThrow(BatchEntryIdsNotDistinctException);
    await expect(
      sqs.sendMessageBatch({
        QueueUrl: "orders",
        Entries: [
          { Id: "1", MessageBody: "a".repeat(200_000) },
          { Id: "2", MessageBody: "b".repeat(70_000) },
        ],
      }),
    ).rejects.toThrow(BatchRequestTooLongException);

    const codec = new ReceiptCodec("secret");
    const rh = codec.encode({
      subShortId: "orders",
      leaseUuid: "l1",
      expiresEpochMs: 1234,
      ackId: "ack-9",
    });
    expect(rh.startsWith("AQEBv1.")).toBe(true);
    expect(codec.decode(rh, "orders").ackId).toBe("ack-9");
    expect(() =>
      codec.decode(rh.slice(0, -1) + (rh.endsWith("0") ? "1" : "0"), "orders"),
    ).toThrow(ReceiptHandleIsInvalidException);
    expect(() => codec.decode(rh, "other-queue")).toThrow(ReceiptHandleIsInvalidException);

    await sqs.purgeQueue({ QueueUrl: "purge-test" });
    await expect(sqs.purgeQueue({ QueueUrl: "purge-test" })).rejects.toThrow(
      PurgeQueueInProgressException,
    );
  });

  it("propagates transient gRPC failures instead of swallowing as NotFound", async () => {
    const fake = makeFakePubSub();
    const sub = makeFakeSubscriber();
    const sqs = new SQSClient({
      projectId: "p",
      pubsub: fake.pubsub,
      subscriberClient: sub.subscriberClient,
    });
    const sns = new SNSClient({ projectId: "p", pubsub: fake.pubsub });

    fake.setError({ code: 14, message: "UNAVAILABLE" });
    await expect(sqs.sendMessage({ QueueUrl: "orders", MessageBody: "hi" })).rejects.toThrow(
      TransientServiceException,
    );
    await expect(sns.publish({ TopicArn: "order-events", Message: "hi" })).rejects.toThrow(
      TransientServiceException,
    );

    fake.setError({ code: 5, message: "NOT_FOUND" });
    await expect(sqs.sendMessage({ QueueUrl: "orders", MessageBody: "hi" })).rejects.toThrow(
      QueueDoesNotExistException,
    );
    await expect(sns.publish({ TopicArn: "order-events", Message: "hi" })).rejects.toThrow(
      TopicNotFoundException,
    );

    sub.setPullError({ code: 4, message: "DEADLINE_EXCEEDED" });
    await expect(sqs.receiveMessage({ QueueUrl: "orders" })).rejects.toThrow(
      TransientServiceException,
    );
  });

  it("evaluates SNS FilterPolicy and compiles Pub/Sub filters", () => {
    expect(compilePubSubFilter({ event_type: ["order.created", "order.paid"] })).toBe(
      '(attributes.event_type = "order.created" OR attributes.event_type = "order.paid" OR attributes."_t.event_type" = "String.Array")',
    );
    expect(
      matchesFilterPolicy(
        {
          event_type: [{ prefix: "order." }],
          region: [{ "anything-but": "eu-west-1" }],
          amount: [{ numeric: [">=", 10, "<", 100] }],
          ip: [{ cidr: "10.0.0.0/8" }],
          tag: [{ exists: true }],
        },
        {
          event_type: { DataType: "String", StringValue: "order.created" },
          region: { DataType: "String", StringValue: "us-east-1" },
          amount: { DataType: "Number", StringValue: "42" },
          ip: { DataType: "String", StringValue: "10.1.2.3" },
          tag: { DataType: "String", StringValue: "v1" },
        },
      ),
    ).toBe(true);
    expect(
      matchesFilterPolicy(
        { nested: { kind: ["vip"] } },
        {},
        { body: '{"nested":{"kind":"vip"}}', scope: "MessageBody" },
      ),
    ).toBe(true);

    // Non-object / null / malformed JSON policy & body guards (New Blocking C)
    expect(matchesFilterPolicy("null", { a: "1" })).toBe(false);
    expect(matchesFilterPolicy("[1]", { a: "1" })).toBe(false);
    expect(matchesFilterPolicy("123", { a: "1" })).toBe(false);
    expect(matchesFilterPolicy("{bad-json", { a: "1" })).toBe(false);
    expect(matchesFilterPolicy('{"a":["1"]}', {}, { scope: "MessageBody", body: "null" })).toBe(false);
    expect(matchesFilterPolicy('{"a":["1"]}', {}, { scope: "MessageBody", body: "[1]" })).toBe(false);
    expect(compilePubSubFilter("null")).toBe("");
    expect(compilePubSubFilter("[1]")).toBe("");
    expect(compilePubSubFilter("{bad-json")).toBe("");

    // Unknown / malformed numeric comparator guards + canonical != numeric comparator
    const numAttr = { amount: { DataType: "Number", StringValue: "42" } };
    expect(matchesFilterPolicy({ amount: [{ numeric: ["!=", 10] }] }, numAttr)).toBe(true);
    expect(matchesFilterPolicy({ amount: [{ numeric: ["!=", 42] }] }, numAttr)).toBe(false);
    expect(matchesFilterPolicy({ amount: [{ numeric: ["~=", 10] }] }, numAttr)).toBe(false);
    expect(matchesFilterPolicy({ amount: [{ numeric: [">=", 10, "~=", 20] }] }, numAttr)).toBe(false);
    expect(matchesFilterPolicy({ amount: [{ numeric: [123, 10] }] }, numAttr)).toBe(false);
    expect(matchesFilterPolicy({ amount: [{ numeric: [">=", "bad-bound"] }] }, numAttr)).toBe(false);
    expect(matchesFilterPolicy({ amount: [{ numeric: [">=", true] }] }, numAttr)).toBe(false);
  });
});
