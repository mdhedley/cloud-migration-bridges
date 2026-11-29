import { inspect } from "node:util";
import { ATTR_CE_ACTOR_SUBJECT, AuthMode, SchemaMode } from "@gcp-migration-bridges/core";
import { PubSub } from "@google-cloud/pubsub";
import { describe, expect, it } from "vitest";
import {
  CreateEventBusCommand,
  DescribeEventBusCommand,
  EventBridgeClient,
  InvalidEventPatternException,
  MAX_PUT_EVENTS_BYTES,
  PutEventsCommand,
  ResourceNotFoundException,
  TestEventPatternCommand,
  TransientServiceException,
  ValidationException,
  entryByteSize,
} from "../src/index.js";

function makeFakePubSub() {
  const published: Array<{ topic: string; data: Buffer; attributes: Record<string, string> }> = [];
  const topics = new Set<string>(["eb-default"]);
  let nextErr: unknown = null;

  const fakePubSub = {
    setError(err: unknown) {
      nextErr = err;
    },
    async createTopic(name: string) {
      if (nextErr) throw nextErr;
      if (topics.has(name)) {
        const e = new Error("already exists") as Error & { code: number };
        e.code = 6;
        throw e;
      }
      topics.add(name);
      return [{ name: `projects/proj-ts/topics/${name}` }];
    },
    async getTopics() {
      return [Array.from(topics).sort().map((n) => ({ name: `projects/proj-ts/topics/${n}` }))];
    },
    topic(name: string) {
      return {
        async exists() {
          return [topics.has(name)];
        },
        async delete() {
          if (!topics.has(name)) {
            const e = new Error("not found") as Error & { code: number };
            e.code = 5;
            throw e;
          }
          topics.delete(name);
        },
        async publishMessage(msg: { data: Buffer; attributes?: Record<string, string> }) {
          if (nextErr) throw nextErr;
          if (!topics.has(name)) {
            const e = new Error("not found") as Error & { code: number };
            e.code = 5;
            throw e;
          }
          published.push({
            topic: name,
            data: msg.data,
            attributes: { ...(msg.attributes ?? {}) },
          });
          return `ts-msg-${published.length}`;
        },
      };
    },
  };

  return { fakePubSub: fakePubSub as unknown as PubSub & { setError(e: unknown): void }, published };
}

describe("EventBridgeClient (Stage 2 TypeScript)", () => {
  it("exposes .native, redacts oidcToken in JSON.stringify & util.inspect, and stamps CloudEvents", async () => {
    const realPubSub = new PubSub({ projectId: "proj-real" });
    const realClient = new EventBridgeClient({ projectId: "proj-real", pubsub: realPubSub });
    expect(realClient.native).toBe(realPubSub);

    const { fakePubSub, published } = makeFakePubSub();
    const secretJwt = "eyJhbGciOiJSUzI1NiJ9.ts-super-secret-jwt";
    const base = new EventBridgeClient({
      projectId: "proj-ts",
      pubsub: fakePubSub,
      boundAuditActor: {
        actor: "arn:aws:sts::123456789012:assumed-role/app/ts",
        oidcToken: secretJwt,
        authMode: AuthMode.FEDERATED_PRINCIPAL,
        reason: "checkout",
      },
    });

    // Critical M2.4 check: this.opts must NOT leak raw oidcToken in JSON.stringify or util.inspect
    expect(JSON.stringify(base)).not.toContain(secretJwt);
    expect(inspect(base, { depth: 5 })).not.toContain(secretJwt);

    const scoped = base.forAuditActor({
      actor: "scoped@corp.com",
      oidcToken: "eyJhbGciOiJSUzI1NiJ9.scoped-secret-jwt",
    });
    expect(scoped).not.toBe(base);
    expect(JSON.stringify(scoped)).not.toContain("scoped-secret-jwt");
    expect(inspect(scoped, { depth: 5 })).not.toContain("scoped-secret-jwt");

    const out = await scoped.send(
      new PutEventsCommand({
        Entries: [
          {
            Source: "com.acme.checkout",
            DetailType: "Order Completed",
            Detail: JSON.stringify({ orderId: "ord-1", amount: 99 }),
            TraceHeader: "Root=1-67475e20-12a4b8c9d0e1f2a3b4c5d6e7;Parent=53995c3f42cd8ad8;Sampled=1",
            Resources: ["arn:aws:s3:::orders"],
            Time: 1764266400,
          },
        ],
      }),
    );

    expect(out.FailedEntryCount).toBe(0);
    expect(out.Entries).toHaveLength(1);
    expect(out.Entries[0]?.EventId).toBeTruthy();

    const rec = published[0]!;
    expect(rec.attributes[ATTR_CE_ACTOR_SUBJECT]).toBe("scoped@corp.com");
    expect(rec.attributes["ce-type"]).toBe("eb.com.acme.checkout.Order_Completed");
    expect(rec.attributes["ebdetailtype"]).toBe("Order Completed");
    expect(rec.attributes["traceparent"]).toContain("67475e2012a4b8c9d0e1f2a3b4c5d6e7");
    expect(JSON.parse(rec.data.toString("utf8"))).toEqual({ orderId: "ord-1", amount: 99 });

    await base.withAuditActor({ actor: "ctx@corp.com" }, async () => {
      await base.putEvents({
        Entries: [{ Source: "s", DetailType: "t", Detail: '{"ok":true}' }],
      });
    });
    expect(published[1]?.attributes[ATTR_CE_ACTOR_SUBJECT]).toBe("ctx@corp.com");
  });

  it("enforces exact 256 KiB limit, cardinality, partial failures, and STRICT_ENVELOPE", async () => {
    const { fakePubSub, published } = makeFakePubSub();
    const client = new EventBridgeClient({
      projectId: "proj-ts",
      pubsub: fakePubSub,
      schemaMode: SchemaMode.STRICT_ENVELOPE,
    });

    const baseEntry = {
      Time: 1764266400,
      Source: "com.acme.limit",
      DetailType: "SizeBoundary",
      Resources: ["arn:aws:s3:::b"],
      TraceHeader: "Root=1-67475e20-12a4b8c9d0e1f2a3b4c5d6e7",
      Detail: '{"p":""}',
      EventBusName: "default",
    };
    const pad = MAX_PUT_EVENTS_BYTES - entryByteSize(baseEntry);
    const okEntry = { ...baseEntry, Detail: `{"p":"${"A".repeat(pad)}"}` };
    expect(entryByteSize(okEntry)).toBe(262_144);
    const okOut = await client.putEvents({ Entries: [okEntry] });
    expect(okOut.FailedEntryCount).toBe(0);
    const strictDoc = JSON.parse(published[0]!.data.toString("utf8")) as Record<string, unknown>;
    expect(strictDoc["version"]).toBe("0");
    expect(strictDoc["detail-type"]).toBe("SizeBoundary");

    const overEntry = { ...baseEntry, Detail: `{"p":"${"A".repeat(pad + 1)}"}` };
    await expect(client.putEvents({ Entries: [overEntry] })).rejects.toThrow(ValidationException);
    await expect(client.putEvents({ Entries: [] })).rejects.toThrow(ValidationException);
    await expect(
      client.putEvents({
        Entries: Array.from({ length: 11 }, () => ({
          Source: "s",
          DetailType: "t",
          Detail: "{}",
        })),
      }),
    ).rejects.toThrow(ValidationException);

    const partial = await client.putEvents({
      Entries: [
        { Source: "com.acme.ok", DetailType: "Good", Detail: '{"ok":true}' },
        { Source: "com.acme.bad", DetailType: "Bad", Detail: "NOT_JSON" },
        { DetailType: "MissingSource", Detail: '{"x":1}' },
      ],
    });
    expect(partial.FailedEntryCount).toBe(2);
    expect(partial.Entries[0]?.EventId).toBeTruthy();
    expect(partial.Entries[1]?.ErrorCode).toBe("MalformedDetail");
    expect(partial.Entries[2]?.ErrorCode).toBe("InvalidArgument");
  });

  it("evaluates EventPatterns and maps bus lifecycle errors", async () => {
    const { fakePubSub } = makeFakePubSub();
    const client = new EventBridgeClient({ projectId: "proj-ts", pubsub: fakePubSub });

    const cases: Array<[Record<string, unknown>, Record<string, unknown>, Record<string, unknown>]> = [
      [{ detail: { amount: [{ numeric: [">=", 100, "<", 5000] }] } }, { detail: { amount: 250 } }, { detail: { amount: 5000 } }],
      [{ detail: { sku: [{ prefix: "PRO-" }] } }, { detail: { sku: "PRO-9" } }, { detail: { sku: "STD-9" } }],
      [{ detail: { sku: [{ suffix: "-XL" }] } }, { detail: { sku: "A-XL" } }, { detail: { sku: "A-SM" } }],
      [{ detail: { env: [{ "anything-but": ["dev", "test"] }] } }, { detail: { env: "prod" } }, { detail: { env: "dev" } }],
      [{ detail: { coupon: [{ exists: false }] } }, { detail: { x: 1 } }, { detail: { coupon: "SAVE" } }],
      [{ detail: { ip: [{ cidr: "10.0.0.0/8" }] } }, { detail: { ip: "10.1.2.3" } }, { detail: { ip: "192.168.1.1" } }],
      [{ detail: { ip: [{ cidr: "::ffff:192.0.2.0/120" }] } }, { detail: { ip: "::ffff:192.0.2.1" } }, { detail: { ip: "::ffff:192.0.3.1" } }],
      [{ detail: { path: [{ wildcard: "/api/*/v1" }] } }, { detail: { path: "/api/a/v1" } }, { detail: { path: "/api/a/v2" } }],
      [{ $or: [{ detail: { tier: ["VIP"] } }, { detail: { code: [{ "equals-ignore-case": "gold" }] } }] }, { detail: { code: "GOLD" } }, { detail: { code: "silver" } }],
    ];

    for (const [pat, pos, neg] of cases) {
      const rPos = await client.send(
        new TestEventPatternCommand({ EventPattern: JSON.stringify(pat), Event: JSON.stringify(pos) }),
      );
      expect(rPos.Result).toBe(true);
      const rNeg = await client.send(
        new TestEventPatternCommand({ EventPattern: JSON.stringify(pat), Event: JSON.stringify(neg) }),
      );
      expect(rNeg.Result).toBe(false);
    }

    for (const bad of ["{bad", '{"detail":{"x":[{"bogus-op":1}]}}', '{"detail":{"x":[{"numeric":["==","bad"]}]}}']) {
      expect(() => client.testEventPattern({ EventPattern: bad, Event: '{"detail":{"x":1}}' })).toThrow(
        InvalidEventPatternException,
      );
    }

    for (const badCidr of [
      "10.0.0.0/08",
      "10.0.0.0/00",
      "fe80::1%eth0/64",
      "192.0.2.1",
      "192.0.2.0/+24",
      "010.0.0.0/8",
      "12345/32",
      "10.1/16",
      "192.0.2.0/255.255.255.0",
    ]) {
      expect(() =>
        client.testEventPattern({
          EventPattern: JSON.stringify({ detail: { ip: [{ cidr: badCidr }] } }),
          Event: '{"detail":{"ip":"10.0.0.1"}}',
        }),
      ).toThrow(InvalidEventPatternException);
    }

    const strictRejectCands: Array<[string, string]> = [
      ["fe80::/64", "fe80::1%eth0"],
      ["10.0.0.0/8", "010.0.0.1"],
      ["8.0.0.0/8", "010.0.0.1"],
      ["10.0.0.0/8", "10.1"],
      ["0.0.0.0/8", "12345"],
    ];
    for (const [cidr, candIp] of strictRejectCands) {
      const r = await client.send(
        new TestEventPatternCommand({
          EventPattern: JSON.stringify({ detail: { ip: [{ cidr }] } }),
          Event: JSON.stringify({ detail: { ip: candIp } }),
        }),
      );
      expect(r.Result).toBe(false);
    }

    const created = await client.send(new CreateEventBusCommand({ Name: "orders-bus" }));
    expect(created.EventBusArn).toContain("event-bus/orders-bus");
    await client.createEventBus({ Name: "orders-bus" }); // idempotent on AlreadyExists
    const desc = await client.send(new DescribeEventBusCommand({ Name: "orders-bus" }));
    expect(desc.Name).toBe("orders-bus");
    const listed = await client.listEventBuses({ NamePrefix: "ord" });
    expect(listed.EventBuses).toHaveLength(1);
    await client.deleteEventBus({ Name: "orders-bus" });
    await expect(client.describeEventBus({ Name: "orders-bus" })).rejects.toThrow(ResourceNotFoundException);

    fakePubSub.setError(Object.assign(new Error("unavailable"), { code: 14 }));
    await expect(
      client.putEvents({ Entries: [{ Source: "s", DetailType: "t", Detail: "{}" }] }),
    ).rejects.toThrow(TransientServiceException);
  });
});
