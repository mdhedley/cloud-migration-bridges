import { inspect } from "node:util";
import { ATTR_CE_ACTOR_SUBJECT, AuthMode, SchemaMode } from "@gcp-migration-bridges/core";
import { PubSub } from "@google-cloud/pubsub";
import { describe, expect, it } from "vitest";
import {
  InvalidArgumentException,
  KinesisBridgeClient,
  KinesisClient,
  PutRecordCommand,
  PutRecordsCommand,
  ResourceNotFoundException,
  ShardRing,
  SubscribeToShardCommand,
  TransientServiceException,
  ValidationException,
  deaggregateKpl,
  encodeKplAggregated,
  type PubSubPullLike,
} from "../src/index.js";

function makeFakePubSub() {
  const published: Array<{
    topic: string;
    data: Buffer;
    orderingKey?: string;
    attributes: Record<string, string>;
    gaxHeaders?: Record<string, string>;
  }> = [];
  const acked: string[] = [];
  const modAcks: Array<{ ackId: string; seconds: number }> = [];
  let nextPublishError: unknown = null;

  const pubsub = {
    topic(name: string, opts?: { gaxOpts?: { otherArgs?: { headers?: Record<string, string> } } }) {
      const gaxHeaders = opts?.gaxOpts?.otherArgs?.headers;
      return {
        async publishMessage(msg: { data: Buffer; orderingKey?: string; attributes?: Record<string, string> }) {
          if (nextPublishError) {
            const err = nextPublishError;
            nextPublishError = null;
            throw err;
          }
          published.push({
            topic: name,
            data: msg.data,
            ...(msg.orderingKey !== undefined ? { orderingKey: msg.orderingKey } : {}),
            attributes: { ...(msg.attributes ?? {}) },
            ...(gaxHeaders !== undefined ? { gaxHeaders: { ...gaxHeaders } } : {}),
          });
          return `ts-kin-${published.length}`;
        },
      };
    },
  } as unknown as PubSub;

  const subscriber: PubSubPullLike = {
    async pull(req) {
      const items = published.slice(0, req.maxMessages).map((m, idx) => ({
        ackId: `ack-ts-${idx + 1}`,
        deliveryAttempt: 1,
        message: {
          messageId: `mid-${idx + 1}`,
          data: m.data,
          ...(m.orderingKey !== undefined ? { orderingKey: m.orderingKey } : {}),
          attributes: m.attributes,
        },
      }));
      return [{ receivedMessages: items }];
    },
    async acknowledge(req) {
      acked.push(...req.ackIds);
    },
    async modifyAckDeadline(req) {
      for (const id of req.ackIds) {
        modAcks.push({ ackId: id, seconds: req.ackDeadlineSeconds });
      }
    },
  };

  return {
    pubsub,
    subscriber,
    published,
    acked,
    modAcks,
    setNextPublishError(err: unknown) {
      nextPublishError = err;
    },
  };
}

describe("AWS Kinesis Stage 2 TypeScript SDK", () => {
  it("exposes .native, redacts oidcToken in JSON.stringify & util.inspect, and handles KPL + ack-on-advance", async () => {
    const { pubsub, subscriber, published, acked, modAcks, setNextPublishError } = makeFakePubSub();
    const secretJwt = "eyJhbGciOiJSUzI1NiJ9.ts-kinesis-super-secret";
    const base = new KinesisClient({
      projectId: "proj-ts",
      pubsub,
      subscriberClient: subscriber,
      boundAuditActor: {
        actor: "alice@corp.com",
        oidcToken: secretJwt,
        authMode: AuthMode.FEDERATED_PRINCIPAL,
      },
    });
    expect(base.native).toBe(pubsub);
    expect(base).toBeInstanceOf(KinesisBridgeClient);
    expect(JSON.stringify(base)).not.toContain(secretJwt);
    expect(inspect(base, { depth: 5 })).not.toContain(secretJwt);

    const scoped = base.forAuditActor({
      actor: "scoped@corp.com",
      oidcToken: "eyJhbGciOiJSUzI1NiJ9.scoped-secret",
    });
    expect(scoped).not.toBe(base);
    expect(JSON.stringify(scoped)).not.toContain("scoped-secret");
    expect(inspect(scoped, { depth: 5 })).not.toContain("scoped-secret");

    const kpl = encodeKplAggregated([
      { partitionKey: "pk-1", data: Buffer.from("one") },
      { partitionKey: "pk-1", data: Buffer.from("two") },
    ]);
    const putResp = await scoped.send(
      new PutRecordCommand({ StreamName: "e2e-stream", PartitionKey: "pk-1", Data: kpl }),
    );
    expect(putResp.ShardId.startsWith("shardId-")).toBe(true);
    expect(/^\d{56}$/.test(putResp.SequenceNumber)).toBe(true);
    expect(published).toHaveLength(2);
    expect(published[0]!.attributes[ATTR_CE_ACTOR_SUBJECT]).toBe("scoped@corp.com");
    expect(published[0]!.gaxHeaders?.["x-goog-request-reason"]).toContain("scoped@corp.com");

    const itResp = await scoped.getShardIterator({
      StreamName: "e2e-stream",
      ShardId: putResp.ShardId,
      ShardIteratorType: "AT_SEQUENCE_NUMBER",
      StartingSequenceNumber: putResp.SequenceNumber,
    });
    const gr1 = await scoped.getRecords({ ShardIterator: itResp.ShardIterator, Limit: 10 });
    expect(gr1.Records).toHaveLength(2);
    expect(modAcks[0]?.seconds).toBe(60);

    await scoped.getRecords({ ShardIterator: gr1.NextShardIterator, Limit: 10 });
    expect(acked).toEqual(["ack-ts-1", "ack-ts-2"]);

    await expect(
      base.send(new PutRecordCommand({ StreamName: "e2e-stream", PartitionKey: "", Data: Buffer.from("x") })),
    ).rejects.toThrow(ValidationException);
    await expect(base.getRecords({ ShardIterator: "tampered-xyz" })).rejects.toThrow(InvalidArgumentException);

    setNextPublishError(Object.assign(new Error("missing"), { code: 5 }));
    await expect(
      base.send(new PutRecordsCommand({ StreamName: "e2e-stream", Records: [{ PartitionKey: "p", Data: "x" }] })),
    ).resolves.toMatchObject({ FailedRecordCount: 1 });

    setNextPublishError(Object.assign(new Error("unavailable"), { code: 14 }));
    await expect(
      base.send(new PutRecordCommand({ StreamName: "e2e-stream", PartitionKey: "p", Data: Buffer.from("x") })),
    ).rejects.toThrow(TransientServiceException);
  });

  it("constructs real PubSub & lazy v1.SubscriberClient forwarding pubsub.options, safe toJSON, and idempotent close()", async () => {
    const client = new KinesisClient({
      projectId: "proj-real-ts",
      pubsub: new PubSub({ projectId: "proj-real-ts", apiEndpoint: "127.0.0.1:8085" }),
      boundAuditActor: { actor: "real@corp.com", oidcToken: "real-secret-token" },
    });
    const serialized = JSON.stringify(client);
    expect(serialized).toContain("real@corp.com");
    expect(serialized).not.toContain("real-secret-token");

    const sub = (client as unknown as { getSubscriberClient(): PubSubPullLike }).getSubscriberClient();
    expect(typeof sub.pull).toBe("function");
    expect(typeof sub.acknowledge).toBe("function");

    const clone = client.forAuditActor({ actor: "clone@corp.com" });
    await clone.close();
    await client.close();
    await client.close();

    // STRICT_ENVELOPE preserves KPL blob & SubscribeToShard yields events
    const { pubsub, subscriber, published } = makeFakePubSub();
    const strict = new KinesisClient({
      projectId: "proj-strict",
      pubsub,
      subscriberClient: subscriber,
      schemaMode: SchemaMode.STRICT_ENVELOPE,
    });
    const kpl = encodeKplAggregated([
      { partitionKey: "pk-s", data: Buffer.from("a") },
      { partitionKey: "pk-s", data: Buffer.from("b") },
    ]);
    expect(deaggregateKpl(kpl)).toHaveLength(2);
    await strict.putRecord({ StreamName: "e2e-stream", PartitionKey: "pk-s", Data: kpl });
    expect(published).toHaveLength(1);
    expect(published[0]!.data.equals(kpl)).toBe(true);

    const ring = new ShardRing(4);
    const routed = ring.route("pk-s");
    const streamResp = await strict.send(
      new SubscribeToShardCommand({
        ConsumerARN: "arn:aws:kinesis:us-east-1:000000000000:stream/e2e-stream/consumer/default-efo:1",
        ShardId: routed.shardId,
        StartingPosition: { Type: "TRIM_HORIZON" },
        maxBatches: 1,
      }),
    );
    const events: unknown[] = [];
    for await (const ev of streamResp.EventStream) {
      events.push(ev);
    }
    expect(events).toHaveLength(1);
    expect(ResourceNotFoundException).toBeDefined();
  });
});
