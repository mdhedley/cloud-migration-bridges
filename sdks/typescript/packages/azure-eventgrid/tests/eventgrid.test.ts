import { inspect } from "node:util";
import { ATTR_CE_ACTOR_SUBJECT, AuthMode, SchemaMode } from "@gcp-migration-bridges/core";
import { PubSub } from "@google-cloud/pubsub";
import { describe, expect, it, vi } from "vitest";
import {
  EventGridNamespaceClient,
  EventGridPublisherClient,
  MAX_EVENT_BYTES,
  PayloadTooLargeException,
  ResourceNotFoundException,
  TransientServiceException,
  ValidationException,
  type EventarcPublishLike,
  type PubSubPullLike,
} from "../src/index.js";

function makeFakeEventarc() {
  const calls: Array<{ messageBus: string; jsonMessage?: string; headers: Record<string, string> }> = [];
  let nextErr: unknown = null;
  const client: EventarcPublishLike & { setError(err: unknown): void } = {
    setError(err: unknown) {
      nextErr = err;
    },
    async publish(req, opts) {
      if (nextErr) throw nextErr;
      calls.push({
        messageBus: req.messageBus,
        ...(req.jsonMessage !== undefined ? { jsonMessage: req.jsonMessage } : {}),
        headers: { ...(opts?.otherArgs?.headers ?? {}) },
      });
      return [{}];
    },
  };
  return { client, calls };
}

function makeFakePubSub() {
  const published: Array<{
    topic: string;
    data: Buffer;
    attributes: Record<string, string>;
    gaxHeaders?: Record<string, string>;
  }> = [];
  const acked: string[] = [];
  const modAcks: Array<{ ackId: string; seconds: number }> = [];
  let failNextAck = false;

  const pubsub = {
    topic(name: string, opts?: { gaxOpts?: { otherArgs?: { headers?: Record<string, string> } } }) {
      const gaxHeaders = opts?.gaxOpts?.otherArgs?.headers;
      return {
        async publishMessage(msg: { data: Buffer; attributes?: Record<string, string> }) {
          published.push({
            topic: name,
            data: msg.data,
            attributes: { ...(msg.attributes ?? {}) },
            ...(gaxHeaders !== undefined ? { gaxHeaders: { ...gaxHeaders } } : {}),
          });
          return `ts-eg-${published.length}`;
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
          attributes: m.attributes,
        },
      }));
      return [{ receivedMessages: items }];
    },
    async acknowledge(req) {
      if (failNextAck) {
        failNextAck = false;
        throw Object.assign(new Error("transient unavailable"), { code: 14 });
      }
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
    setFailNextAck(v: boolean) {
      failNextAck = v;
    },
  };
}

describe("EventGrid Stage 2 TypeScript SDK", () => {
  it("exposes .native, redacts oidcToken in JSON.stringify & util.inspect, and publishes CloudEvents", async () => {
    const { client: fakeEA, calls } = makeFakeEventarc();
    const secretJwt = "eyJhbGciOiJSUzI1NiJ9.ts-eg-super-secret";
    const base = new EventGridPublisherClient({
      projectId: "proj-ts",
      location: "us-central1",
      topicName: "orders-topic",
      eventarcClient: fakeEA,
      boundAuditActor: {
        actor: "alice@contoso.com",
        oidcToken: secretJwt,
        authMode: AuthMode.FEDERATED_PRINCIPAL,
        reason: "checkout",
      },
    });
    expect(base.native).toBe(fakeEA);

    // Verify sanitized this.opts never leaks oidcToken
    expect(JSON.stringify(base)).not.toContain(secretJwt);
    expect(inspect(base, { depth: 5 })).not.toContain(secretJwt);

    const scoped = base.forAuditActor({
      actor: "scoped@contoso.com",
      oidcToken: "eyJhbGciOiJSUzI1NiJ9.scoped-eg-secret",
    });
    expect(scoped).not.toBe(base);
    expect(JSON.stringify(scoped)).not.toContain("scoped-eg-secret");
    expect(inspect(scoped, { depth: 5 })).not.toContain("scoped-eg-secret");

    await scoped.send([
      {
        id: "eg-ts-1",
        topic: "/domains/orders-domain/topics/tenant-alpha",
        subject: "/orders/1",
        eventType: "Acme.OrderCreated",
        dataVersion: "1.0",
        data: { amount: 42 },
      },
    ]);
    expect(calls).toHaveLength(1);
    const parsed = JSON.parse(calls[0]!.jsonMessage!) as Record<string, unknown>;
    expect(parsed["specversion"]).toBe("1.0");
    expect(parsed["egdomaintopic"]).toBe("tenant-alpha");
    expect(parsed["actorsubject"]).toBe("scoped@contoso.com");
    expect(calls[0]!.headers["x-goog-request-reason"]).toContain("scoped@contoso.com");

    await base.withAuditActor({ actor: "ctx@contoso.com" }, async () => {
      await base.send({ source: "/acme", type: "com.acme.ce", data: { ok: true } });
    });
    const parsed2 = JSON.parse(calls[1]!.jsonMessage!) as Record<string, unknown>;
    expect(parsed2["actorsubject"]).toBe("ctx@contoso.com");

    await expect(
      base.send({ source: "/big", type: "com.acme.big", data: { b: "X".repeat(MAX_EVENT_BYTES + 64) } }),
    ).rejects.toThrow(PayloadTooLargeException);

    await expect(base.send([])).rejects.toThrow(ValidationException);

    fakeEA.setError(Object.assign(new Error("missing"), { code: 5 }));
    await expect(base.send({ source: "/s", type: "t" })).rejects.toThrow(ResourceNotFoundException);

    fakeEA.setError(Object.assign(new Error("unavailable"), { code: 14 }));
    await expect(base.send({ source: "/s", type: "t" })).rejects.toThrow(TransientServiceException);
  });

  it("handles Namespace Pull lifecycle, redacts actor token on clone, and rejects bogus lockTokens", async () => {
    const { pubsub, subscriber, published, acked, modAcks } = makeFakePubSub();
    const ns = new EventGridNamespaceClient({
      projectId: "proj-ts",
      topicName: "orders-ns",
      pubsub,
      subscriberClient: subscriber,
      schemaMode: SchemaMode.STRICT_ENVELOPE,
      boundAuditActor: {
        actor: "ns-base@contoso.com",
        oidcToken: "ns-base-secret",
      },
    });
    expect(ns.native.pubsub).toBe(pubsub);
    expect(JSON.stringify(ns)).not.toContain("ns-base-secret");
    expect(inspect(ns, { depth: 5 })).not.toContain("ns-base-secret");

    const scopedNs = ns.forAuditActor({
      actor: "ns-scoped@contoso.com",
      oidcToken: "ns-scoped-secret",
    });
    expect(JSON.stringify(scopedNs)).not.toContain("ns-scoped-secret");
    expect(inspect(scopedNs, { depth: 5 })).not.toContain("ns-scoped-secret");

    await scopedNs.publishCloudEvents("orders-ns", [
      { id: "ns-ts-1", source: "/ns", type: "com.acme.ns", subject: "/orders/us/1", data: { amount: 250 } },
      { id: "ns-ts-2", source: "/ns", type: "com.acme.ns", subject: "/orders/us/2", data: { amount: 300 } },
    ]);
    expect(published[0]!.attributes[ATTR_CE_ACTOR_SUBJECT]).toBe("ns-scoped@contoso.com");

    const rcv = await scopedNs.receiveCloudEvents("orders-ns", "orders-pull-sub", { maxEvents: 2 });
    expect(rcv.value).toHaveLength(2);
    const tok1 = rcv.value[0]!.brokerProperties.lockToken;
    const tok2 = rcv.value[1]!.brokerProperties.lockToken;
    expect(tok1.startsWith("EgV1.")).toBe(true);

    const ren = await scopedNs.renewCloudEventLocks("orders-ns", "orders-pull-sub", [tok1]);
    expect(ren.succeededLockTokens).toEqual([tok1]);

    const rel = await scopedNs.releaseCloudEvents("orders-ns", "orders-pull-sub", [tok1], {
      releaseDelayInSeconds: 10,
    });
    expect(rel.succeededLockTokens).toEqual([tok1]);
    expect(modAcks).toContainEqual({ ackId: "ack-ts-1", seconds: 10 });

    const rej = await scopedNs.rejectCloudEvents("orders-ns", "orders-pull-sub", [tok2, "EgV1.bogus"]);
    expect(rej.succeededLockTokens).toEqual([tok2]);
    expect(rej.failedLockTokens[0]?.error.code).toBe("TokenLost");
    expect(acked).toContain("ack-ts-2");
    expect(published[published.length - 1]!.attributes["_eg_rejected"]).toBe("true");
    expect(published[0]!.gaxHeaders?.["x-goog-request-reason"]).toContain("ns-scoped@contoso.com");
    expect(published[published.length - 1]!.gaxHeaders?.["x-goog-request-reason"]).toContain("ns-scoped@contoso.com");
  });

  it("serializes default real clients via toJSON() without circular TypeError, lazily constructs v1.SubscriberClient, and retains lockToken on transient error", async () => {
    const pub = new EventGridPublisherClient({
      boundAuditActor: { actor: "real-pub@contoso.com", oidcToken: "real-secret-pub" },
    });
    const ns = new EventGridNamespaceClient({
      boundAuditActor: { actor: "real-ns@contoso.com", oidcToken: "real-secret-ns" },
    });
    try {
      const pubJson = JSON.stringify(pub);
      const nsJson = JSON.stringify(ns);
      expect(pubJson).toContain("real-pub@contoso.com");
      expect(pubJson).not.toContain("real-secret-pub");
      expect(nsJson).toContain("real-ns@contoso.com");
      expect(nsJson).not.toContain("real-secret-ns");

      // Lazily constructs real PubSub v1.SubscriberClient (never throws "SubscriberClient not configured.")
      const subClient = (ns as unknown as { getSubscriberClient(): PubSubPullLike }).getSubscriberClient();
      expect(typeof subClient.pull).toBe("function");
      expect(typeof subClient.acknowledge).toBe("function");
    } finally {
      await pub.close();
      await ns.close();
    }

    // Transient ack failure retains lockToken for subsequent retry
    const { pubsub, subscriber, setFailNextAck } = makeFakePubSub();
    const retryNs = new EventGridNamespaceClient({
      projectId: "proj-ts",
      topicName: "orders-ns",
      pubsub,
      subscriberClient: subscriber,
    });
    await retryNs.publishCloudEvents("orders-ns", [{ source: "/ns", type: "com.acme.retry" }]);
    const rcv = await retryNs.receiveCloudEvents("orders-ns", "orders-pull-sub", { maxEvents: 1 });
    const tok = rcv.value[0]!.brokerProperties.lockToken;

    setFailNextAck(true);
    const res1 = await retryNs.acknowledgeCloudEvents("orders-ns", "orders-pull-sub", [tok]);
    expect(res1.succeededLockTokens).toEqual([]);
    expect(res1.failedLockTokens[0]?.error.code).toBe("ServiceUnavailable");

    const res2 = await retryNs.acknowledgeCloudEvents("orders-ns", "orders-pull-sub", [tok]);
    expect(res2.succeededLockTokens).toEqual([tok]);
    expect(res2.failedLockTokens).toEqual([]);
  });

  it("propagates PUBSUB_EMULATOR_HOST to lazy v1.SubscriberClient, shares it across clones, and guards double close()", async () => {
    const prevEmu = process.env["PUBSUB_EMULATOR_HOST"];
    const prevCreds = process.env["GOOGLE_APPLICATION_CREDENTIALS"];
    process.env["PUBSUB_EMULATOR_HOST"] = "127.0.0.1:49999";
    process.env["GOOGLE_APPLICATION_CREDENTIALS"] = "/nonexistent";

    try {
      const ns = new EventGridNamespaceClient({ projectId: "proj-emu", topicName: "orders-ns" });
      const scoped = ns.forAuditActor({ actor: "clone@contoso.com" });

      const scopedSub = (
        scoped as unknown as {
          getSubscriberClient(): PubSubPullLike & { _opts: Record<string, unknown>; close(): Promise<void> };
        }
      ).getSubscriberClient();
      const nsSub = (
        ns as unknown as {
          getSubscriberClient(): PubSubPullLike & { _opts: Record<string, unknown>; close(): Promise<void> };
        }
      ).getSubscriberClient();

      expect(nsSub).toBe(scopedSub);
      expect(scopedSub._opts["servicePath"]).toBe("127.0.0.1");
      expect(scopedSub._opts["port"]).toBe(49999);
      expect(scopedSub._opts["sslCreds"]).toBeTruthy();
      expect(scopedSub._opts["fallback"]).not.toBe(true);

      let pullErr: unknown;
      try {
        await scopedSub.pull({ subscription: "projects/proj-emu/subscriptions/s", maxMessages: 1 }, { timeout: 250 });
      } catch (err) {
        pullErr = err;
      }
      expect(pullErr).toBeDefined();
      const errMsg = pullErr instanceof Error ? pullErr.message : String(pullErr);
      expect(errMsg).not.toMatch(/ENOENT/i);
      expect(errMsg).toMatch(/ECONNREFUSED|127\.0\.0\.1:49999|UNAVAILABLE|Total timeout/i);

      const subCloseSpy = vi.spyOn(scopedSub, "close");
      await scoped.close();
      expect(subCloseSpy).not.toHaveBeenCalled();

      await ns.close();
      expect(subCloseSpy).toHaveBeenCalledTimes(1);

      await ns.close();
      expect(subCloseSpy).toHaveBeenCalledTimes(1);

      // Verify EventGridPublisherClient close() idempotency & clone protection
      const pub = new EventGridPublisherClient({ projectId: "proj-emu", topicName: "orders-topic" });
      const eaCloseSpy = vi.spyOn(pub.native as unknown as { close(): Promise<void> }, "close");
      const scopedPub = pub.forAuditActor({ actor: "clone@contoso.com" });
      await scopedPub.close();
      expect(eaCloseSpy).not.toHaveBeenCalled();
      await pub.close();
      expect(eaCloseSpy).toHaveBeenCalledTimes(1);
      await pub.close();
      expect(eaCloseSpy).toHaveBeenCalledTimes(1);
    } finally {
      if (prevEmu === undefined) delete process.env["PUBSUB_EMULATOR_HOST"];
      else process.env["PUBSUB_EMULATOR_HOST"] = prevEmu;
      if (prevCreds === undefined) delete process.env["GOOGLE_APPLICATION_CREDENTIALS"];
      else process.env["GOOGLE_APPLICATION_CREDENTIALS"] = prevCreds;
    }
  });

  it("propagates custom PubSub apiEndpoint and credentials without double-appending port", async () => {
    const prevEmu = process.env["PUBSUB_EMULATOR_HOST"];
    const prevCreds = process.env["GOOGLE_APPLICATION_CREDENTIALS"];
    delete process.env["PUBSUB_EMULATOR_HOST"];
    process.env["GOOGLE_APPLICATION_CREDENTIALS"] = "/nonexistent";

    const customCreds = { client_email: "a@b.c", private_key: "k" };
    const pubsub = new PubSub({
      projectId: "proj-custom",
      apiEndpoint: "127.0.0.1:49998",
      credentials: customCreds,
    });
    const ns = new EventGridNamespaceClient({
      projectId: "proj-custom",
      topicName: "orders-ns",
      pubsub,
    });

    try {
      const sub = (
        ns as unknown as {
          getSubscriberClient(): PubSubPullLike & { _opts: Record<string, unknown> };
        }
      ).getSubscriberClient();
      expect(sub._opts["servicePath"]).toBe("127.0.0.1");
      expect(sub._opts["port"]).toBe(49998);
      expect(sub._opts["apiEndpoint"]).toBeUndefined();
      expect(sub._opts["credentials"]).toEqual(customCreds);
    } finally {
      await ns.close();
      await ns.close();
      await pubsub.close();
      if (prevEmu === undefined) delete process.env["PUBSUB_EMULATOR_HOST"];
      else process.env["PUBSUB_EMULATOR_HOST"] = prevEmu;
      if (prevCreds === undefined) delete process.env["GOOGLE_APPLICATION_CREDENTIALS"];
      else process.env["GOOGLE_APPLICATION_CREDENTIALS"] = prevCreds;
    }
  });

  it("receiveCloudEvents handles null or non-object JSON message payloads without throwing TypeError", async () => {
    const { pubsub, published } = makeFakePubSub();
    published.push(
      { topic: "orders-ns", data: Buffer.from("null", "utf8"), attributes: { "ce-id": "null-msg-1" } },
      { topic: "orders-ns", data: Buffer.from("[1,2]", "utf8"), attributes: { "ce-id": "arr-msg-2" } },
    );
    const nonObjSub: PubSubPullLike = {
      async pull(req) {
        return [
          {
            receivedMessages: published.slice(0, req.maxMessages).map((m, idx) => ({
              ackId: `ack-nonobj-${idx + 1}`,
              deliveryAttempt: 1,
              message: { messageId: `mid-${idx + 1}`, data: m.data, attributes: m.attributes },
            })),
          },
        ];
      },
      async acknowledge() {},
      async modifyAckDeadline() {},
    };
    const ns = new EventGridNamespaceClient({
      projectId: "proj-ts",
      topicName: "orders-ns",
      pubsub,
      subscriberClient: nonObjSub,
    });
    const rcv = await ns.receiveCloudEvents("orders-ns", "orders-pull-sub", { maxEvents: 2 });
    expect(rcv.value).toHaveLength(2);
    expect(rcv.value[0]?.event.id).toBe("null-msg-1");
    expect(rcv.value[1]?.event.id).toBe("arr-msg-2");
  });
});
