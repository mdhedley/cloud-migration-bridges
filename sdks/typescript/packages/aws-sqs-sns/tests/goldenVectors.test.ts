import { readFileSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { PubSub } from "@google-cloud/pubsub";
import { describe, expect, it } from "vitest";
import {
  ReceiptCodec,
  ReceiptHandleIsInvalidException,
  SQSClient,
  md5OfMessageAttributes,
  md5OfMessageBody,
} from "../src/index.js";

type AttrVal = {
  DataType: string;
  StringValue?: string;
  BinaryValue?: Buffer;
};

type RawAttrVal = {
  DataType: string;
  StringValue?: string;
  BinaryValueBase64?: string;
};

interface AwsSqsSnsGoldenVectors {
  schemaVersion: string;
  bridgeId: string;
  bodyMd5: Array<{ name: string; body: string; expected: string }>;
  messageAttributesMd5: Array<{
    name: string;
    attributes: Record<string, RawAttrVal>;
    expected: string;
  }>;
  bilingualPubSubAttributes: {
    inputMessageAttributes: Record<string, RawAttrVal>;
    expectedStage1PubSubAttributes: Record<string, string>;
    inboundPubSubAttributes: Record<string, string>;
  };
  receiptCodec: {
    secret: string;
    payload: {
      subShortId: string;
      leaseUuid: string;
      expiresEpochMs: number;
      ackId: string;
    };
    stage2VerifiedHandles: string[];
    invalidHandles: Array<{ name: string; handle: string; expectedSub: string }>;
  };
}

function loadVectors(): AwsSqsSnsGoldenVectors {
  let cur = dirname(fileURLToPath(import.meta.url));
  for (let i = 0; i < 10; i++) {
    const candidate = join(cur, "conformance", "vectors", "tier-a", "aws-sqs-sns.golden.json");
    try {
      return JSON.parse(readFileSync(candidate, "utf8")) as AwsSqsSnsGoldenVectors;
    } catch {
      cur = resolve(cur, "..");
    }
  }
  throw new Error("aws-sqs-sns.golden.json not found");
}

function toSdkAttrs(
  raw: Record<string, { DataType: string; StringValue?: string; BinaryValueBase64?: string }>,
): Record<string, AttrVal> {
  const out: Record<string, AttrVal> = {};
  for (const [k, v] of Object.entries(raw)) {
    const entry = { DataType: v.DataType } as {
      DataType: string;
      StringValue?: string;
      BinaryValue?: Buffer;
    };
    if (v.StringValue !== undefined) entry.StringValue = v.StringValue;
    if (v.BinaryValueBase64 !== undefined) entry.BinaryValue = Buffer.from(v.BinaryValueBase64, "base64");
    out[k] = entry;
  }
  return out;
}

describe("aws-sqs-sns tier-a golden vectors", () => {
  it("matches bodyMd5, messageAttributesMd5, bilingualPubSubAttributes, and receiptCodec", async () => {
    const vec = loadVectors();
    expect(vec.schemaVersion).toBe("tier-a.vectors.v1");
    expect(vec.bridgeId).toBe("aws-sqs-sns");

    for (const c of vec.bodyMd5 as Array<{ name: string; body: string; expected: string }>) {
      expect(md5OfMessageBody(c.body), c.name).toBe(c.expected);
    }

    for (const c of vec.messageAttributesMd5 as Array<{
      name: string;
      attributes: Record<string, { DataType: string; StringValue?: string; BinaryValueBase64?: string }>;
      expected: string;
    }>) {
      expect(md5OfMessageAttributes(toSdkAttrs(c.attributes)), c.name).toBe(c.expected);
    }

    const bp = vec.bilingualPubSubAttributes;
    const inAttrs = toSdkAttrs(bp.inputMessageAttributes);
    const published: Array<{ attributes?: Record<string, string>; data: Buffer }> = [];
    const fakePubSub = {
      topic() {
        return {
          async publishMessage(msg: { data: Buffer; attributes?: Record<string, string> }) {
            published.push(msg);
            return "msg-1";
          },
        };
      },
      async close() {},
    } as unknown as PubSub;
    const fakeSubscriber = {
      async pull(): Promise<
        [
          {
            receivedMessages: Array<{
              ackId: string;
              deliveryAttempt?: number;
              message: { messageId: string; data: Buffer; attributes?: Record<string, string> };
            }>;
          },
        ]
      > {
        return [
          {
            receivedMessages: [
              {
                ackId: "ack-1",
                deliveryAttempt: 1,
                message: {
                  messageId: "msg-1",
                  data: Buffer.from("hi", "utf8"),
                  attributes: bp.inboundPubSubAttributes as Record<string, string>,
                },
              },
            ],
          },
        ];
      },
      async acknowledge() {},
      async modifyAckDeadline() {},
    };
    const sqs = new SQSClient({
      projectId: "proj-1",
      pubsub: fakePubSub,
      subscriberClient: fakeSubscriber,
      receiptSecret: vec.receiptCodec.secret,
    });
    await sqs.sendMessage({
      QueueUrl: "http://localhost:8083/000000000000/orders",
      MessageBody: "hi",
      MessageAttributes: inAttrs,
    });
    const sentAttrs = published[0]?.attributes ?? {};
    for (const [k, v] of Object.entries(bp.expectedStage1PubSubAttributes as Record<string, string>)) {
      expect(sentAttrs[k], k).toBe(v);
    }
    const received = await sqs.receiveMessage({
      QueueUrl: "http://localhost:8083/000000000000/orders",
      MessageAttributeNames: ["All"],
    });
    const decodedAttrs = received.Messages?.[0]?.MessageAttributes ?? {};
    expect(md5OfMessageAttributes(decodedAttrs)).toBe(md5OfMessageAttributes(inAttrs));

    const rc = vec.receiptCodec;
    const codec = new ReceiptCodec(rc.secret);
    const payload = rc.payload as {
      subShortId: string;
      leaseUuid: string;
      expiresEpochMs: number;
      ackId: string;
    };
    const encoded = codec.encode(payload);
    expect(rc.stage2VerifiedHandles).toContain(encoded);
    for (const handle of rc.stage2VerifiedHandles as string[]) {
      expect(codec.decode(handle, payload.subShortId)).toEqual(payload);
    }
    for (const c of rc.invalidHandles as Array<{ name: string; handle: string; expectedSub: string }>) {
      expect(() => codec.decode(c.handle, c.expectedSub), c.name).toThrow(ReceiptHandleIsInvalidException);
    }
  });
});
