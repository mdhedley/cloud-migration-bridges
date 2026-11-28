import { createHmac, timingSafeEqual } from "node:crypto";
import { ReceiptHandleIsInvalidException } from "./errors.js";

export const RECEIPT_PREFIX = "AQEBv1.";

export interface ReceiptPayload {
  readonly subShortId: string;
  readonly leaseUuid: string;
  readonly expiresEpochMs: number;
  readonly ackId: string;
}

export class ReceiptCodec {
  private readonly secret: Buffer;

  constructor(secret: Buffer | string) {
    const raw = typeof secret === "string" ? Buffer.from(secret, "utf8") : Buffer.from(secret);
    if (raw.byteLength === 0) {
      throw new Error("receipt HMAC secret must be non-empty");
    }
    this.secret = raw;
  }

  encode(payload: ReceiptPayload): string {
    const raw = JSON.stringify({
      a: payload.ackId,
      e: payload.expiresEpochMs,
      l: payload.leaseUuid,
      s: payload.subShortId,
    });
    const b64 = Buffer.from(raw, "utf8").toString("base64url");
    const sig = createHmac("sha256", this.secret).update(b64, "ascii").digest("hex").slice(0, 16);
    return `${RECEIPT_PREFIX}${b64}.${sig}`;
  }

  decode(handle: string, expectedSubShortId = ""): ReceiptPayload {
    if (!handle || !handle.startsWith(RECEIPT_PREFIX)) {
      throw new ReceiptHandleIsInvalidException("ReceiptHandle must begin with AQEBv1.");
    }
    const rest = handle.slice(RECEIPT_PREFIX.length);
    const dot = rest.indexOf(".");
    if (dot <= 0) {
      throw new ReceiptHandleIsInvalidException("Malformed ReceiptHandle.");
    }
    const b64 = rest.slice(0, dot);
    const sig = rest.slice(dot + 1);
    if (sig.length !== 16) {
      throw new ReceiptHandleIsInvalidException("Invalid ReceiptHandle signature length.");
    }
    const expectedSig = createHmac("sha256", this.secret)
      .update(b64, "ascii")
      .digest("hex")
      .slice(0, 16);
    if (!timingSafeEqual(Buffer.from(sig, "utf8"), Buffer.from(expectedSig, "utf8"))) {
      throw new ReceiptHandleIsInvalidException("ReceiptHandle signature mismatch.");
    }

    let doc: { a?: string; e?: number; l?: string; s?: string };
    try {
      doc = JSON.parse(Buffer.from(b64, "base64url").toString("utf8")) as typeof doc;
    } catch {
      throw new ReceiptHandleIsInvalidException("Corrupt ReceiptHandle payload.");
    }

    if (!doc.s || !doc.a) {
      throw new ReceiptHandleIsInvalidException("Incomplete ReceiptHandle payload.");
    }
    if (expectedSubShortId && doc.s !== expectedSubShortId) {
      throw new ReceiptHandleIsInvalidException("ReceiptHandle does not belong to this queue.");
    }
    return {
      subShortId: doc.s,
      leaseUuid: doc.l ?? "",
      expiresEpochMs: Number(doc.e ?? 0),
      ackId: doc.a,
    };
  }
}
