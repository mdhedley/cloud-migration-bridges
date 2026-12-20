import util from "node:util";
import { createAuditActor } from "@cloud-migration-bridges/core";
import { PubSub } from "@google-cloud/pubsub";
import { describe, expect, it, vi } from "vitest";
import {
  InvalidArgumentError,
  MessageLockLostError,
  MessageSizeExceededError,
  PopReceiptMismatchError,
  type PubSubSubscriberLike,
  QueueClient,
  ServiceBusClient,
  ServiceBusyError,
  ServiceTimeoutError,
  UnauthorizedAccessError,
  applySqlRuleAction,
  compileCorrelationFilterToPubSub,
  compileRuleToPubSub,
  compileSqlFilterToPubSub,
  dotNetGuidBytesToUuid,
  evalSqlFilterBatch,
  matchesCorrelationFilter,
  matchesRule,
  matchesSqlFilter,
  uuidToDotNetGuidBytes,
} from "../src/index.js";

describe("azure-servicebus-queues Stage 2 TypeScript SDK", () => {
  it("exposes real PubSub native escape hatch and mixed-endian .NET Guid conversion", async () => {
    const client = new ServiceBusClient({ projectId: "demo-project" });
    expect(client.native).toBeInstanceOf(PubSub);
    await client.close();

    const u = "00112233-4455-6677-8899-aabbccddeeff";
    const guid = uuidToDotNetGuidBytes(u);
    expect(Buffer.from(guid).toString("hex")).toBe("33221100554477668899aabbccddeeff");
    expect(dotNetGuidBytesToUuid(guid)).toBe(u);
  });

  it("clamps Pub/Sub ack deadline to 600s and enforces settlement locks", async () => {
    const modifyAckDeadline = vi.fn(async () => [{}]);
    const acknowledge = vi.fn(async () => [{}]);
    const pull = vi.fn<PubSubSubscriberLike["pull"]>(async () => [
      {
        receivedMessages: [
          {
            ackId: "ack-1",
            deliveryAttempt: 2,
            message: {
              messageId: "m-1",
              data: Buffer.from("hello-sb"),
              attributes: { _sb_id: "m-1", custom: "v" },
            },
          },
        ],
      },
    ]);
    const sb = new ServiceBusClient({
      projectId: "demo-project",
      pubsub: {
        topic: vi.fn(() => ({ publishMessage: vi.fn(async () => "pub-1") })),
        close: vi.fn(async () => {}),
      } as unknown as PubSub,
      subscriberClient: {
        createSubscription: vi.fn(async () => [{}]),
        pull,
        acknowledge,
        modifyAckDeadline,
      },
    });

    const receiver = sb.createReceiver("orders", { lockDurationSeconds: 1800 });
    const msgs = await receiver.receiveMessages(1);
    expect(msgs).toHaveLength(1);
    expect(msgs[0]!.deliveryCount).toBe(2);
    expect(msgs[0]!.deliveryTag).toHaveLength(16);
    expect(dotNetGuidBytesToUuid(msgs[0]!.deliveryTag)).toBe(msgs[0]!.lockToken);
    expect(modifyAckDeadline).toHaveBeenCalledWith(
      expect.objectContaining({ ackDeadlineSeconds: 600 }),
      expect.anything(),
    );

    await receiver.renewMessageLock(msgs[0]!, 900);
    expect(modifyAckDeadline).toHaveBeenLastCalledWith(
      expect.objectContaining({ ackDeadlineSeconds: 600 }),
      expect.anything(),
    );

    await receiver.completeMessage(msgs[0]!);
    expect(acknowledge).toHaveBeenCalledTimes(1);
    await expect(receiver.completeMessage(msgs[0]!)).rejects.toThrow(MessageLockLostError);
  });

  it("propagates errors (only AlreadyExists is idempotent on create) and preserves subclass & redacts oidcToken", async () => {
    class CustomServiceBusClient extends ServiceBusClient {}

    const base = new CustomServiceBusClient({
      projectId: "demo-project",
      pubsub: {
        createTopic: vi.fn(async () => [{}]),
        topic: vi.fn(() => ({ publishMessage: vi.fn(async () => "m-1") })),
        close: vi.fn(async () => {}),
      } as unknown as PubSub,
      subscriberClient: {
        createSubscription: vi.fn(async () => {
          throw Object.assign(new Error("already exists"), { code: 6 });
        }),
        pull: vi.fn<PubSubSubscriberLike["pull"]>(async () => [{ receivedMessages: [] }]),
        acknowledge: vi.fn(async () => [{}]),
        modifyAckDeadline: vi.fn(async () => [{}]),
      },
    });

    await expect(base.ensureQueue("orders")).resolves.toContain("/topics/sb-orders");

    const scoped = base.forAuditActor({
      actor: "alice@contoso.com",
      oidcToken: "super-secret-jwt-value",
    });
    expect(scoped).toBeInstanceOf(CustomServiceBusClient);
    expect(JSON.stringify(scoped.boundAuditActor)).not.toContain("super-secret-jwt-value");

    const permDenied = new ServiceBusClient({
      projectId: "demo-project",
      pubsub: {
        createTopic: vi.fn(async () => {
          throw Object.assign(new Error("permission denied"), { code: 7 });
        }),
        close: vi.fn(async () => {}),
      } as unknown as PubSub,
    });
    await expect(permDenied.ensureQueue("orders")).rejects.toThrow(UnauthorizedAccessError);

    const unavailable = new ServiceBusClient({
      projectId: "demo-project",
      pubsub: {
        topic: vi.fn(() => ({
          publishMessage: vi.fn(async () => {
            throw Object.assign(new Error("unavailable"), { code: 14 });
          }),
        })),
        close: vi.fn(async () => {}),
      } as unknown as PubSub,
    });
    await expect(
      unavailable.createSender("orders").sendMessages({ body: "hi" }),
    ).rejects.toThrow(ServiceBusyError);

    const timeoutClient = new ServiceBusClient({
      projectId: "demo-project",
      pubsub: { close: vi.fn(async () => {}) } as unknown as PubSub,
      subscriberClient: {
        createSubscription: vi.fn(),
        pull: vi.fn(async () => {
          throw Object.assign(new Error("deadline exceeded"), { code: 4 });
        }),
        acknowledge: vi.fn(),
        modifyAckDeadline: vi.fn(),
      },
    });
    await expect(timeoutClient.createReceiver("orders").receiveMessages(1)).rejects.toThrow(
      ServiceTimeoutError,
    );
  });

  it("supports QueueClient 64KiB limit and pop receipt mismatch", async () => {
    const qc = new QueueClient({
      projectId: "demo-project",
      queueName: "work",
      pubsub: {
        topic: vi.fn(() => ({ publishMessage: vi.fn(async () => "q-1") })),
        close: vi.fn(async () => {}),
      } as unknown as PubSub,
      subscriberClient: {
        createSubscription: vi.fn(async () => [{}]),
        pull: vi.fn<PubSubSubscriberLike["pull"]>(async () => [
          {
            receivedMessages: [
              {
                ackId: "ack-q1",
                deliveryAttempt: 1,
                message: { messageId: "q-1", data: Buffer.from("job").toString("base64") },
              },
            ],
          },
        ]),
        acknowledge: vi.fn(async () => [{}]),
        modifyAckDeadline: vi.fn(async () => [{}]),
      },
    });
    const actorObj = createAuditActor({ actor: "worker@contoso.com", oidcToken: "secret-tok" });
    expect(JSON.stringify(actorObj)).not.toContain("secret-tok");
    await expect(qc.sendMessage("x".repeat(65_537))).rejects.toThrow(MessageSizeExceededError);
    const msgs = await qc.receiveMessages({ visibilityTimeout: 1000 });
    expect(msgs).toHaveLength(1);
    const upd = await qc.updateMessage(msgs[0]!.id, msgs[0]!.popReceipt, { visibilityTimeout: 1200 });
    await expect(qc.deleteMessage(msgs[0]!.id, msgs[0]!.popReceipt)).rejects.toThrow(
      PopReceiptMismatchError,
    );
    await qc.deleteMessage(msgs[0]!.id, upd.popReceipt);
  });

  it("redacts boundAuditActor oidcToken in JSON.stringify and util.inspect on client instances and maps modifyAckDeadline errors", async () => {
    const token = "INIT-SECRET-TOKEN-NEVER-LEAK";
    const sb = new ServiceBusClient({
      projectId: "demo-project",
      boundAuditActor: { actor: "init@contoso.com", oidcToken: token },
      pubsub: { close: vi.fn(async () => {}) } as unknown as PubSub,
      subscriberClient: {
        createSubscription: vi.fn(async () => [{}]),
        pull: vi.fn<PubSubSubscriberLike["pull"]>(async () => [
          {
            receivedMessages: [
              {
                ackId: "ack-mod-err",
                deliveryAttempt: 1,
                message: { messageId: "m-err", data: Buffer.from("x") },
              },
            ],
          },
        ]),
        acknowledge: vi.fn(async () => [{}]),
        modifyAckDeadline: vi.fn(async () => {
          throw Object.assign(new Error("unavailable"), { code: 14 });
        }),
      },
    });
    const qc = new QueueClient({
      projectId: "demo-project",
      queueName: "work",
      boundAuditActor: { actor: "init@contoso.com", oidcToken: token },
      pubsub: { close: vi.fn(async () => {}) } as unknown as PubSub,
      subscriberClient: {
        createSubscription: vi.fn(async () => [{}]),
        pull: vi.fn<PubSubSubscriberLike["pull"]>(async () => [
          {
            receivedMessages: [
              {
                ackId: "ack-q-err",
                deliveryAttempt: 1,
                message: { messageId: "q-err", data: Buffer.from("x") },
              },
            ],
          },
        ]),
        acknowledge: vi.fn(async () => [{}]),
        modifyAckDeadline: vi.fn(async () => {
          throw Object.assign(new Error("deadline exceeded"), { code: 4 });
        }),
      },
    });

    expect(JSON.stringify(sb)).not.toContain(token);
    expect(util.inspect(sb, { depth: 5 })).not.toContain(token);
    expect(JSON.stringify(qc)).not.toContain(token);
    expect(util.inspect(qc, { depth: 5 })).not.toContain(token);

    await expect(sb.createReceiver("orders").receiveMessages(1)).rejects.toThrow(ServiceBusyError);
    await expect(qc.receiveMessages({ numberOfMessages: 1 })).rejects.toThrow(ServiceTimeoutError);

    await sb.close();
    await qc.close();
  });

  it("evaluates SQL-92 filters, CorrelationFilter, SqlRuleAction, and Pub/Sub compilation via Wasm kernel", () => {
    const msg = {
      messageId: "msg-42",
      contentType: "application/json",
      subject: "OrderCreated",
      correlationId: "corr-99",
      sessionId: "sess-1",
      replyTo: "reply-q",
      to: "dest-q",
      applicationProperties: {
        region: "eu",
        total: 750,
        count: 5,
        name: "O'Neil",
        rate: "100%_ok",
        tag: "café",
      },
    };

    expect(matchesSqlFilter("sys.Subject = 'OrderCreated' AND total >= 500 AND region IN ('us', 'eu')", msg)).toBe(true);
    expect(matchesSqlFilter("rate LIKE '100\\%\\_ok' ESCAPE '\\' AND tag LIKE 'caf_'", msg)).toBe(true);
    expect(matchesSqlFilter("rate LIKE '100\\%\\_ok' ESCAPE '\\'", { applicationProperties: { rate: "100xxok" } })).toBe(false);
    expect(matchesSqlFilter("name = 'O''Neil' AND missing IS NULL", msg)).toBe(true);
    expect(matchesSqlFilter("1=0", msg)).toBe(false);

    expect(
      matchesCorrelationFilter(
        { subject: "OrderCreated", correlationId: "corr-99", properties: { region: "eu" } },
        msg,
      ),
    ).toBe(true);
    expect(
      matchesCorrelationFilter(
        { subject: "OrderCreated", sessionId: "other-session" },
        msg,
      ),
    ).toBe(false);

    expect(
      matchesRule(
        { filterType: "SqlFilter", sqlExpression: "sys.MessageId = 'msg-42' AND count <> 6" },
        msg,
      ),
    ).toBe(true);

    const batchIdx = evalSqlFilterBatch("priority >= 3", [
      { messageId: "m1", applicationProperties: { priority: 1 } },
      { messageId: "m2", applicationProperties: { priority: 5 } },
      { messageId: "m3", applicationProperties: { priority: 3 } },
    ]);
    expect(batchIdx).toEqual([1, 2]);

    const updated = applySqlRuleAction(
      "SET tier = 'gold'; SET score = score + 5; SET sys.Label = 'Updated'; REMOVE temp",
      {
        messageId: "m1",
        applicationProperties: { score: 10, temp: "drop" },
      },
    );
    const appProps = updated["appProperties"] as Record<string, unknown>;
    expect(appProps["tier"]).toBe("gold");
    expect(appProps["score"]).toBe(15);
    expect(appProps["temp"]).toBeUndefined();

    expect(() => applySqlRuleAction("UPSERT x = 1", msg)).toThrow(InvalidArgumentError);

    expect(compileSqlFilterToPubSub("sys.Subject = 'OrderCreated' AND region IN ('us', 'eu')")).toBe(
      'attributes._sb_subject = "OrderCreated" AND (attributes.region = "us" OR attributes.region = "eu")',
    );
    expect(compileCorrelationFilterToPubSub({ subject: "alerts", properties: { env: "prod" } })).toContain(
      'attributes._sb_subject = "alerts"',
    );
    expect(
      compileRuleToPubSub({
        filterType: "CorrelationFilter",
        correlationFilter: { subject: "alerts" },
      }),
    ).toBe('attributes._sb_subject = "alerts"');
  });

  it("rejects reserved bridge ApplicationProperties on sendMessages before publish", async () => {
    const publishMessage = vi.fn().mockResolvedValue("should-not-publish");
    const fakePubSub = {
      topic: () => ({ publishMessage }),
      close: async () => undefined,
    } as unknown as import("@google-cloud/pubsub").PubSub;
    const sb = new ServiceBusClient({ projectId: "proj-ts", pubsub: fakePubSub });
    const sender = sb.createSender("orders");
    for (const reservedKey of ["_sb_id", "_bridge_envelope", "_bridge_custom", "ce-id"]) {
      await expect(
        sender.sendMessages({
          body: "payload",
          applicationProperties: { [reservedKey]: "spoof" },
        }),
      ).rejects.toThrow(InvalidArgumentError);
    }
    expect(publishMessage).not.toHaveBeenCalled();
  });
});
