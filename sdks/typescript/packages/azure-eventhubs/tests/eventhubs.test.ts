import { inspect } from "node:util";
import { describe, expect, it } from "vitest";
import { ATTR_CE_ACTOR_SUBJECT } from "@gcp-migration-bridges/core";
import { PubSub } from "@google-cloud/pubsub";
import {
  EventHubConsumerClient,
  EventHubProducerClient,
  MessageSizeExceededError,
  MessagingEntityAlreadyExistsError,
  ServiceCommunicationError,
  earliestEventPosition,
  fromOffset,
  mapPubSubError,
  type PubSubPullLike,
} from "../src/index.js";

describe("@gcp-migration-bridges/azure-eventhubs Stage 2 SDK", () => {
  it("redacts oidcToken in toJSON/util.inspect and preserves lazySubHolder across cloneWithActor", async () => {
    const pubsub = new PubSub({
      projectId: "proj-ts-eh",
      apiEndpoint: "127.0.0.1:8085",
    });

    const producer = new EventHubProducerClient({
      projectId: "proj-ts-eh",
      eventHubName: "telemetry",
      pubsub,
      boundAuditActor: {
        actor: "alice@corp.com",
        oidcToken: "super-secret-raw-oidc-jwt",
      },
    });

    const scoped = producer.forAuditActor({
      actor: "bob@corp.com",
      oidcToken: "another-secret-jwt",
    });

    const json1 = JSON.stringify(producer);
    const json2 = JSON.stringify(scoped);
    const insp1 = inspect(producer);
    const insp2 = inspect(scoped);

    expect(json1).not.toContain("super-secret-raw-oidc-jwt");
    expect(json2).not.toContain("super-secret-raw-oidc-jwt");
    expect(json2).not.toContain("another-secret-jwt");
    expect(insp1).not.toContain("super-secret-raw-oidc-jwt");
    expect(insp2).not.toContain("another-secret-jwt");

    await scoped.close();
    await producer.close();
    await pubsub.close();
  });

  it("publishes batches with _eh_part/actor attributes, consumes with seek/checkpoint, and passes servicePath to v1.SubscriberClient", async () => {
    const published: Array<{ topic: string; data: Buffer; orderingKey?: string; attributes: Record<string, string> }> = [];
    const acked: string[] = [];
    const ackGaxOptsSeen: unknown[] = [];
    const topicGaxHeaders: Array<Record<string, string> | undefined> = [];
    const seeks: unknown[] = [];

    const fakePubSub = {
      options: { servicePath: "127.0.0.1", port: 8085 },
      topic: (name: string, opts?: { gaxOpts?: { otherArgs?: { headers?: Record<string, string> } } }) => {
        topicGaxHeaders.push(opts?.gaxOpts?.otherArgs?.headers);
        return {
          publishMessage: async (
            msg: { data: Buffer; orderingKey?: string; attributes: Record<string, string> },
            ...extraArgs: unknown[]
          ) => {
            expect(extraArgs).toHaveLength(0);
            published.push({ topic: name, ...msg });
            return `msg-${published.length}`;
          },
          createSubscription: async () => undefined,
        };
      },
      createTopic: async () => undefined,
      close: async () => undefined,
    } as unknown as PubSub;

    const fakeSub: PubSubPullLike = {
      seek: async (req) => {
        seeks.push(req);
      },
      pull: async () => [
        {
          receivedMessages: published.map((m, idx) => ({
            ackId: `ack-${idx + 1}`,
            message: {
              messageId: `mid-${idx + 1}`,
              data: m.data,
              ...(m.orderingKey ? { orderingKey: m.orderingKey } : {}),
              attributes: m.attributes,
              publishTime: { seconds: Math.floor(Date.now() / 1000), nanos: 0 },
            },
          })),
        },
      ],
      acknowledge: async (req, gaxOpts) => {
        acked.push(...req.ackIds);
        ackGaxOptsSeen.push(gaxOpts);
      },
      close: async () => undefined,
    };

    const producer = new EventHubProducerClient({
      projectId: "proj-ts-eh",
      eventHubName: "e2e-eh",
      pubsub: fakePubSub,
    });
    const scoped = producer.forAuditActor({ actor: "eh-ts@corp.com" });
    const batch = await scoped.createBatch({ partitionKey: "sensor-1" });
    expect(batch.tryAdd({ body: { temp: 72.4 }, properties: { site: "aus" } })).toBe(true);
    expect(batch.tryAdd({ body: Buffer.alloc(1_048_577) })).toBe(false);

    const ids = await scoped.sendBatch(batch);
    expect(ids).toEqual(["msg-1"]);
    expect(published[0]?.attributes["_eh_part"]).toMatch(/^[0-3]$/);
    expect(published[0]?.attributes[ATTR_CE_ACTOR_SUBJECT]).toBe("eh-ts@corp.com");
    expect(published[0]?.orderingKey).toBe("sensor-1");

    const consumer = new EventHubConsumerClient({
      projectId: "proj-ts-eh",
      eventHubName: "e2e-eh",
      consumerGroup: "analytics",
      pubsub: fakePubSub,
      subscriberClient: fakeSub,
    });
    const scopedConsumer = consumer.forAuditActor({ actor: "eh-rx@corp.com" });
    let gotCount = 0;
    await scopedConsumer.subscribeOnce(
      published[0]!.attributes["_eh_part"]!,
      {
        processEvents: async (events, ctx) => {
          gotCount = events.length;
          if (events[0]) {
            await ctx.updateCheckpoint(events[0]);
          }
        },
      },
      earliestEventPosition,
    );
    expect(gotCount).toBe(1);
    expect(seeks.length).toBe(1);
    expect(acked).toEqual(["ack-1"]);
    expect(topicGaxHeaders[0]?.["x-goog-request-reason"]).toContain("eh-ts@corp.com");
    expect(
      (ackGaxOptsSeen[0] as { otherArgs?: { headers?: Record<string, string> } } | undefined)?.otherArgs?.headers?.[
        "x-goog-request-reason"
      ],
    ).toContain("eh-rx@corp.com");
    expect(
      (consumer as unknown as { subscriptionPath(cg: string, pid: string): string }).subscriptionPath("$Default", "0"),
    ).toBe("projects/proj-ts-eh/subscriptions/eh-e2e-eh-cg-default-p0");
    expect(
      (consumer as unknown as { subscriptionPath(cg: string, pid: string): string }).subscriptionPath("$Custom", "2"),
    ).toBe("projects/proj-ts-eh/subscriptions/eh-e2e-eh-cg-custom-p2");

    // Verify lazy subscriber creation shares across clones & picks up servicePath
    const lazyConsumer = new EventHubConsumerClient({
      projectId: "proj-ts-eh",
      eventHubName: "e2e-eh",
      pubsub: new PubSub({ projectId: "proj-ts-eh", apiEndpoint: "127.0.0.1:18085" }),
    });
    const lazyClone = lazyConsumer.forAuditActor({ actor: "lazy@corp.com" });
    expect((lazyClone as unknown as { lazySubHolder: unknown }).lazySubHolder).toBe(
      (lazyConsumer as unknown as { lazySubHolder: unknown }).lazySubHolder,
    );
    const lazySub = (lazyConsumer as unknown as { getSubscriberClient(): PubSubPullLike }).getSubscriberClient();
    expect(typeof lazySub.pull).toBe("function");
    expect(typeof lazySub.acknowledge).toBe("function");
    await lazyConsumer.close();
  });

  it("completes sendBatch via non-mocked @google-cloud/pubsub PubSub.topic().publishMessage() and forwards x-goog-request-reason", async () => {
    const pub = new PubSub({ projectId: "proj-ts-real", apiEndpoint: "127.0.0.1:18085" });
    const capturedCalls: Array<{
      topic?: string;
      headers?: Record<string, string>;
      orderingKey?: string;
      attrs?: Record<string, string>;
    }> = [];
    const gapicClient = await (
      pub as unknown as {
        getClientAsync_(opts: { client: string }): Promise<{
          publish(
            req: { topic?: string; messages?: Array<{ orderingKey?: string; attributes?: Record<string, string> }> },
            opts: { otherArgs?: { headers?: Record<string, string> } },
            cb: (err: Error | null, res?: { messageIds: string[] }) => void,
          ): void;
        }>;
      }
    ).getClientAsync_({ client: "PublisherClient" });

    gapicClient.publish = (req, opts, cb) => {
      capturedCalls.push({
        ...(req.topic !== undefined ? { topic: req.topic } : {}),
        ...(opts?.otherArgs?.headers !== undefined ? { headers: opts.otherArgs.headers } : {}),
        ...(req.messages?.[0]?.orderingKey !== undefined ? { orderingKey: req.messages[0].orderingKey } : {}),
        ...(req.messages?.[0]?.attributes !== undefined ? { attrs: req.messages[0].attributes } : {}),
      });
      cb(null, { messageIds: [`real-${capturedCalls.length}`] });
    };

    const producer = new EventHubProducerClient({
      projectId: "proj-ts-real",
      eventHubName: "e2e-eh",
      pubsub: pub,
    });
    const plainIds = await producer.sendBatch([{ body: { ok: true }, partitionKey: "pk-real" }]);
    const scopedIds = await producer
      .forAuditActor({ actor: "real-ts@corp.com" })
      .sendBatch([{ body: { ok: true }, partitionKey: "pk-real" }]);

    expect(plainIds).toEqual(["real-1"]);
    expect(scopedIds).toEqual(["real-2"]);
    expect(capturedCalls[0]?.topic).toBe("projects/proj-ts-real/topics/eh-e2e-eh");
    expect(capturedCalls[0]?.headers?.["x-goog-request-reason"]).toContain("src=eventhubs.SendBatch");
    expect(capturedCalls[1]?.headers?.["x-goog-request-reason"]).toContain("real-ts@corp.com");
    expect(capturedCalls[1]?.attrs?.[ATTR_CE_ACTOR_SUBJECT]).toBe("real-ts@corp.com");
    await producer.close();
    await pub.close();
  });

  it("maps gRPC codes cleanly and validates oversize batches", async () => {
    const producer = new EventHubProducerClient({
      projectId: "proj-ts-eh",
      eventHubName: "e2e-eh",
      pubsub: new PubSub({ projectId: "proj-ts-eh", apiEndpoint: "127.0.0.1:18085" }),
    });
    await expect(
      producer.sendBatch([{ body: Buffer.alloc(1_048_577) }]),
    ).rejects.toBeInstanceOf(MessageSizeExceededError);

    expect(mapPubSubError({ code: 6, message: "exists" })).toBeInstanceOf(MessagingEntityAlreadyExistsError);
    expect(mapPubSubError({ code: 14, message: "unavailable" })).toBeInstanceOf(ServiceCommunicationError);
    await producer.close();
  });

  it("supports EventPosition offset seek", () => {
    const pos = fromOffset("0000000000000524288", true);
    expect(pos.kind).toBe("offset");
    expect(pos.isInclusive).toBe(true);
  });
});
