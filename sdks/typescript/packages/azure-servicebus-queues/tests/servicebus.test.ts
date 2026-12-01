import util from "node:util";
import { createAuditActor } from "@cloud-migration-bridges/core";
import { PubSub } from "@google-cloud/pubsub";
import { describe, expect, it, vi } from "vitest";
import {
  MessageLockLostError,
  MessageSizeExceededError,
  PopReceiptMismatchError,
  type PubSubSubscriberLike,
  QueueClient,
  ServiceBusClient,
  ServiceBusyError,
  ServiceTimeoutError,
  UnauthorizedAccessError,
  dotNetGuidBytesToUuid,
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
});
