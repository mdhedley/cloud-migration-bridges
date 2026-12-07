import { randomUUID } from "node:crypto";
import {
  type AuditActor,
  BridgeClient,
  type BridgeClientOptions,
  extractPubSubActorSubject,
  injectPubSubAuditAttributes,
  schemaModeFromEnv,
} from "@cloud-migration-bridges/core";
import { PubSub, v1 } from "@google-cloud/pubsub";
import {
  BatchEntryIdsNotDistinctException,
  BatchRequestTooLongException,
  EmptyBatchRequestException,
  InvalidParameterValueException,
  PurgeQueueInProgressException,
  ReceiptHandleIsInvalidException,
  TooManyEntriesInBatchRequestException,
  mapPubSubError,
} from "./errors.js";
import { compilePubSubFilter } from "./filter.js";
import {
  type MessageAttributeValue,
  isInternalSqsAttribute,
  md5OfMessageAttributes,
  md5OfMessageBody,
} from "./md5.js";
import { ReceiptCodec } from "./receipt.js";

export const MAX_MESSAGE_BYTES = 262_144;
export const MAX_BATCH_ENTRIES = 10;
export const MAX_VISIBILITY_TIMEOUT_SECONDS = 43_200;
export const MAX_WAIT_TIME_SECONDS = 20;
export const PURGE_COOLDOWN_MS = 60_000;
const DEFAULT_RECEIPT_SECRET = "cloud-migration-bridges-stage2-sqs-receipt-secret";

export interface SqsSnsBridgeOptions extends BridgeClientOptions {
  readonly projectId?: string;
  readonly pubsub?: PubSub;
  readonly subscriberClient?: {
    pull(
      req: { subscription: string; maxMessages: number; returnImmediately?: boolean },
      options?: unknown,
    ): Promise<[{ receivedMessages?: Array<{ ackId?: string; deliveryAttempt?: number; message?: { messageId?: string; data?: Buffer | string; attributes?: Record<string, string> } }> }]>;
    acknowledge(req: { subscription: string; ackIds: string[] }, options?: unknown): Promise<unknown>;
    modifyAckDeadline(
      req: { subscription: string; ackIds: string[]; ackDeadlineSeconds: number },
      options?: unknown,
    ): Promise<unknown>;
  };
  readonly receiptSecret?: Buffer | string;
  readonly endpointBaseUrl?: string;
  readonly purgeState?: Map<string, number>;
}

function trimTrailingSlashes(input: string): string {
  let end = input.length;
  while (end > 0 && input.charCodeAt(end - 1) === 47) {
    end--;
  }
  return input.slice(0, end);
}

function extractQueueName(queueUrlOrName: string): string {
  const trimmed = trimTrailingSlashes(queueUrlOrName.trim());
  const idx = trimmed.lastIndexOf("/");
  return idx >= 0 ? trimmed.slice(idx + 1) : trimmed;
}

function extractTopicName(topicArnOrName: string): string {
  const trimmed = topicArnOrName.trim();
  const colon = trimmed.lastIndexOf(":");
  if (colon >= 0) return trimmed.slice(colon + 1);
  const slash = trimmed.lastIndexOf("/");
  return slash >= 0 ? trimmed.slice(slash + 1) : trimmed;
}

function encodeAttributes(
  attrs: Readonly<Record<string, MessageAttributeValue>> | undefined,
): Record<string, string> {
  const out: Record<string, string> = {};
  if (!attrs) return out;
  for (const [k, v] of Object.entries(attrs)) {
    if (isInternalSqsAttribute(k)) continue;
    const dt = v.DataType || "String";
    out[`_t.${k}`] = dt;
    if (dt.startsWith("Binary")) {
      const raw =
        typeof v.BinaryValue === "string"
          ? Buffer.from(v.BinaryValue, "utf8")
          : Buffer.from(v.BinaryValue ?? []);
      out[k] = raw.toString("base64");
    } else {
      out[k] = v.StringValue ?? "";
    }
  }
  return out;
}

function decodeAttributes(
  attrs: Readonly<Record<string, string>> | undefined,
  requestedNames?: readonly string[],
): Record<string, MessageAttributeValue> {
  if (!attrs) return {};
  const decoded: Record<string, MessageAttributeValue> = {};
  for (const [k, v] of Object.entries(attrs)) {
    if (isInternalSqsAttribute(k)) continue;
    const dt = attrs[`_t.${k}`] ?? "String";
    if (dt.startsWith("Binary")) {
      decoded[k] = { DataType: dt, BinaryValue: Buffer.from(v, "base64") };
    } else {
      decoded[k] = { DataType: dt, StringValue: v };
    }
  }
  if (!requestedNames || requestedNames.length === 0) return decoded;
  if (requestedNames.includes("All") || requestedNames.includes(".*")) return decoded;
  const out: Record<string, MessageAttributeValue> = {};
  for (const [k, v] of Object.entries(decoded)) {
    if (
      requestedNames.some(
        (p) => p === k || (p.endsWith(".*") && k.startsWith(p.slice(0, -2))),
      )
    ) {
      out[k] = v;
    }
  }
  return out;
}

function attrByteSize(attrs: Readonly<Record<string, MessageAttributeValue>> | undefined): number {
  if (!attrs) return 0;
  let total = 0;
  for (const [k, v] of Object.entries(attrs)) {
    total += Buffer.byteLength(k, "utf8") + Buffer.byteLength(v.DataType || "String", "utf8");
    if ((v.DataType || "").startsWith("Binary")) {
      total +=
        typeof v.BinaryValue === "string"
          ? Buffer.byteLength(v.BinaryValue, "utf8")
          : (v.BinaryValue?.byteLength ?? 0);
    } else {
      total += Buffer.byteLength(v.StringValue ?? "", "utf8");
    }
  }
  return total;
}

export class SQSClient extends BridgeClient<PubSub> {
  private readonly opts: SqsSnsBridgeOptions;
  private readonly projectId: string;
  private readonly codec: ReceiptCodec;
  private readonly endpointBaseUrl: string;
  private readonly purgeState: Map<string, number>;
  private lazySub?: v1.SubscriberClient;

  constructor(options: SqsSnsBridgeOptions = {}) {
    const projectId =
      options.projectId ?? process.env["GCP_PROJECT_ID"] ?? "cloud-migration-bridges";
    const native = options.pubsub ?? new PubSub({ projectId });
    super(native, {
      schemaMode: options.schemaMode ?? schemaModeFromEnv(),
      boundAuditActor: options.boundAuditActor,
    });
    this.opts = options;
    this.projectId = projectId;
    this.codec = new ReceiptCodec(options.receiptSecret ?? DEFAULT_RECEIPT_SECRET);
    this.endpointBaseUrl = trimTrailingSlashes(
      options.endpointBaseUrl ?? "http://localhost:8083/000000000000",
    );
    this.purgeState = options.purgeState ?? new Map<string, number>();
  }

  protected override cloneWithActor(actor: Readonly<AuditActor>): this {
    return new SQSClient({
      ...this.opts,
      projectId: this.projectId,
      pubsub: this.native,
      schemaMode: this.schemaMode,
      boundAuditActor: actor,
      endpointBaseUrl: this.endpointBaseUrl,
      purgeState: this.purgeState,
    }) as this;
  }

  private topicShortName(queueName: string): string {
    return `sqs-${queueName.replaceAll(".", "-")}`;
  }

  private subscriptionPath(queueName: string): string {
    return `projects/${this.projectId}/subscriptions/${this.topicShortName(queueName)}`;
  }

  private getSubClient() {
    if (this.opts.subscriberClient) {
      return this.opts.subscriberClient;
    }
    this.lazySub ??= new v1.SubscriberClient({ projectId: this.projectId });
    return this.lazySub;
  }

  private stampActor(attrs: Record<string, string>, op: string): Record<string, string> {
    const actor = this.effectiveAuditActor();
    if (actor?.actor) {
      return injectPubSubAuditAttributes(attrs, actor.actor);
    }
    const headers = this.buildAuditHeaders({ srcOp: `sqs.${op}` });
    return { ...attrs, ...headers.pubsubAttributes };
  }

  async sendMessage(input: {
    readonly QueueUrl: string;
    readonly MessageBody: string;
    readonly MessageAttributes?: Readonly<Record<string, MessageAttributeValue>>;
    readonly MessageGroupId?: string;
    readonly MessageDeduplicationId?: string;
    readonly DelaySeconds?: number;
  }): Promise<{
    readonly MessageId: string;
    readonly MD5OfMessageBody: string;
    readonly MD5OfMessageAttributes?: string;
    readonly SequenceNumber?: string;
  }> {
    const qName = extractQueueName(input.QueueUrl);
    const isFifo = qName.endsWith(".fifo");
    if (!isFifo && (input.MessageGroupId || input.MessageDeduplicationId)) {
      throw new InvalidParameterValueException(
        "MessageGroupId/MessageDeduplicationId only allowed for .fifo queues.",
      );
    }
    if (isFifo && !input.MessageGroupId) {
      throw new InvalidParameterValueException("MessageGroupId is required for .fifo queues.");
    }
    const delay = input.DelaySeconds ?? 0;
    if (delay < 0 || delay > 900) {
      throw new InvalidParameterValueException("DelaySeconds must be between 0 and 900.");
    }
    const totalBytes =
      Buffer.byteLength(input.MessageBody, "utf8") + attrByteSize(input.MessageAttributes);
    if (totalBytes > MAX_MESSAGE_BYTES) {
      throw new InvalidParameterValueException(
        `Message length ${totalBytes} exceeds maximum ${MAX_MESSAGE_BYTES} bytes.`,
      );
    }

    const attrs = encodeAttributes(input.MessageAttributes);
    if (delay > 0) {
      attrs["_sqs_deliver_after_ms"] = String(Date.now() + delay * 1000);
    }
    if (input.MessageDeduplicationId) {
      attrs["_dedup_id"] = input.MessageDeduplicationId;
    }
    const stamped = this.stampActor(attrs, "SendMessage");

    try {
      const topic = this.native.topic(this.topicShortName(qName));
      const msgId = await topic.publishMessage({
        data: Buffer.from(input.MessageBody, "utf8"),
        attributes: stamped,
        ...(input.MessageGroupId ? { orderingKey: input.MessageGroupId } : {}),
      });
      const attrMd5 = md5OfMessageAttributes(input.MessageAttributes);
      return {
        MessageId: msgId,
        MD5OfMessageBody: md5OfMessageBody(input.MessageBody),
        ...(attrMd5 ? { MD5OfMessageAttributes: attrMd5 } : {}),
        ...(isFifo ? { SequenceNumber: String(Date.now() * 1000) } : {}),
      };
    } catch (err) {
      throw mapPubSubError(err);
    }
  }

  async sendMessageBatch(input: {
    readonly QueueUrl: string;
    readonly Entries: readonly {
      readonly Id: string;
      readonly MessageBody: string;
      readonly MessageAttributes?: Readonly<Record<string, MessageAttributeValue>>;
      readonly MessageGroupId?: string;
      readonly MessageDeduplicationId?: string;
      readonly DelaySeconds?: number;
    }[];
  }): Promise<{
    readonly Successful: Array<{
      readonly Id: string;
      readonly MessageId: string;
      readonly MD5OfMessageBody: string;
      readonly MD5OfMessageAttributes?: string;
      readonly SequenceNumber?: string;
    }>;
    readonly Failed: Array<{
      readonly Id: string;
      readonly SenderFault: boolean;
      readonly Code: string;
      readonly Message: string;
    }>;
  }> {
    if (input.Entries.length === 0) {
      throw new EmptyBatchRequestException();
    }
    if (input.Entries.length > MAX_BATCH_ENTRIES) {
      throw new TooManyEntriesInBatchRequestException();
    }
    const seen = new Set<string>();
    let totalBytes = 0;
    for (const entry of input.Entries) {
      if (!entry.Id || seen.has(entry.Id)) {
        throw new BatchEntryIdsNotDistinctException(`Duplicate or empty Id: ${entry.Id}`);
      }
      seen.add(entry.Id);
      totalBytes +=
        Buffer.byteLength(entry.MessageBody, "utf8") + attrByteSize(entry.MessageAttributes);
    }
    if (totalBytes > MAX_MESSAGE_BYTES) {
      throw new BatchRequestTooLongException();
    }

    const successful: Array<{
      readonly Id: string;
      readonly MessageId: string;
      readonly MD5OfMessageBody: string;
      readonly MD5OfMessageAttributes?: string;
      readonly SequenceNumber?: string;
    }> = [];
    const failed: Array<{
      readonly Id: string;
      readonly SenderFault: boolean;
      readonly Code: string;
      readonly Message: string;
    }> = [];

    for (const entry of input.Entries) {
      try {
        const res = await this.sendMessage({
          QueueUrl: input.QueueUrl,
          MessageBody: entry.MessageBody,
          MessageAttributes: entry.MessageAttributes,
          MessageGroupId: entry.MessageGroupId,
          MessageDeduplicationId: entry.MessageDeduplicationId,
          DelaySeconds: entry.DelaySeconds,
        });
        successful.push({ Id: entry.Id, ...res });
      } catch (err) {
        if (err instanceof InvalidParameterValueException) {
          failed.push({
            Id: entry.Id,
            SenderFault: true,
            Code: err.code,
            Message: err.message,
          });
        } else {
          throw err;
        }
      }
    }
    return { Successful: successful, Failed: failed };
  }

  async receiveMessage(input: {
    readonly QueueUrl: string;
    readonly MaxNumberOfMessages?: number;
    readonly VisibilityTimeout?: number;
    readonly WaitTimeSeconds?: number;
    readonly MessageAttributeNames?: readonly string[];
    readonly AttributeNames?: readonly string[];
  }): Promise<{
    readonly Messages: Array<{
      readonly MessageId: string;
      readonly ReceiptHandle: string;
      readonly Body: string;
      readonly MD5OfBody: string;
      readonly MessageAttributes?: Record<string, MessageAttributeValue>;
      readonly MD5OfMessageAttributes?: string;
      readonly Attributes?: Record<string, string>;
    }>;
  }> {
    const maxMsgs = input.MaxNumberOfMessages ?? 1;
    if (maxMsgs < 1 || maxMsgs > MAX_BATCH_ENTRIES) {
      throw new InvalidParameterValueException("MaxNumberOfMessages must be between 1 and 10.");
    }
    const vis = input.VisibilityTimeout ?? 30;
    if (vis < 0 || vis > MAX_VISIBILITY_TIMEOUT_SECONDS) {
      throw new InvalidParameterValueException(
        "VisibilityTimeout must be between 0 and 43200.",
      );
    }
    const wait = input.WaitTimeSeconds ?? 0;
    if (wait < 0 || wait > MAX_WAIT_TIME_SECONDS) {
      throw new InvalidParameterValueException("WaitTimeSeconds must be between 0 and 20.");
    }

    const qName = extractQueueName(input.QueueUrl);
    const subPath = this.subscriptionPath(qName);
    try {
      const subClient = this.getSubClient();
      const [resp] = await subClient.pull({
        subscription: subPath,
        maxMessages: maxMsgs,
        returnImmediately: wait === 0,
      });

      const messages: Array<{
        readonly MessageId: string;
        readonly ReceiptHandle: string;
        readonly Body: string;
        readonly MD5OfBody: string;
        readonly MessageAttributes?: Record<string, MessageAttributeValue>;
        readonly MD5OfMessageAttributes?: string;
        readonly Attributes?: Record<string, string>;
      }> = [];

      for (const rm of resp.receivedMessages ?? []) {
        const msg = rm.message;
        if (!msg || !rm.ackId) continue;
        const body =
          typeof msg.data === "string"
            ? msg.data
            : Buffer.from(msg.data ?? []).toString("utf8");
        const rawAttrs = msg.attributes ?? {};
        const userAttrs = decodeAttributes(rawAttrs, input.MessageAttributeNames);
        const rh = this.codec.encode({
          subShortId: qName,
          leaseUuid: randomUUID(),
          expiresEpochMs: Date.now() + vis * 1000,
          ackId: rm.ackId,
        });
        if (vis !== 30) {
          await subClient.modifyAckDeadline({
            subscription: subPath,
            ackIds: [rm.ackId],
            ackDeadlineSeconds: Math.min(vis, 600),
          });
        }
        const attrMd5 = md5OfMessageAttributes(userAttrs);
        const actorSubject = extractPubSubActorSubject(rawAttrs);
        const wantSys =
          input.AttributeNames?.includes("All") ||
          input.AttributeNames?.includes("ApproximateReceiveCount");
        messages.push({
          MessageId: msg.messageId ?? randomUUID(),
          ReceiptHandle: rh,
          Body: body,
          MD5OfBody: md5OfMessageBody(body),
          ...(Object.keys(userAttrs).length > 0 ? { MessageAttributes: userAttrs } : {}),
          ...(attrMd5 ? { MD5OfMessageAttributes: attrMd5 } : {}),
          ...(wantSys
            ? {
                Attributes: {
                  ApproximateReceiveCount: String(rm.deliveryAttempt ?? 1),
                  ...(actorSubject ? { AWSTraceHeader: actorSubject } : {}),
                },
              }
            : {}),
        });
      }
      return { Messages: messages };
    } catch (err) {
      throw mapPubSubError(err);
    }
  }

  async deleteMessage(input: {
    readonly QueueUrl: string;
    readonly ReceiptHandle: string;
  }): Promise<Record<string, never>> {
    const qName = extractQueueName(input.QueueUrl);
    const payload = this.codec.decode(input.ReceiptHandle, qName);
    try {
      const subClient = this.getSubClient();
      await subClient.acknowledge({
        subscription: this.subscriptionPath(qName),
        ackIds: [payload.ackId],
      });
      return {};
    } catch (err) {
      throw mapPubSubError(err);
    }
  }

  async changeMessageVisibility(input: {
    readonly QueueUrl: string;
    readonly ReceiptHandle: string;
    readonly VisibilityTimeout: number;
  }): Promise<Record<string, never>> {
    if (
      input.VisibilityTimeout < 0 ||
      input.VisibilityTimeout > MAX_VISIBILITY_TIMEOUT_SECONDS
    ) {
      throw new InvalidParameterValueException(
        "VisibilityTimeout must be between 0 and 43200.",
      );
    }
    const qName = extractQueueName(input.QueueUrl);
    const payload = this.codec.decode(input.ReceiptHandle, qName);
    try {
      const subClient = this.getSubClient();
      await subClient.modifyAckDeadline({
        subscription: this.subscriptionPath(qName),
        ackIds: [payload.ackId],
        ackDeadlineSeconds: Math.min(input.VisibilityTimeout, 600),
      });
      return {};
    } catch (err) {
      throw mapPubSubError(err);
    }
  }

  async purgeQueue(input: { readonly QueueUrl: string }): Promise<Record<string, never>> {
    const qName = extractQueueName(input.QueueUrl);
    const now = Date.now();
    const last = this.purgeState.get(qName);
    if (last !== undefined && now - last < PURGE_COOLDOWN_MS) {
      throw new PurgeQueueInProgressException();
    }
    this.purgeState.set(qName, now);
    return {};
  }

  getQueueUrl(input: { readonly QueueName: string }): { readonly QueueUrl: string } {
    return { QueueUrl: `${this.endpointBaseUrl}/${extractQueueName(input.QueueName)}` };
  }

  async close(): Promise<void> {
    if (this.lazySub) {
      await this.lazySub.close();
    }
    await this.native.close();
  }
}

export class SNSClient extends BridgeClient<PubSub> {
  private readonly opts: SqsSnsBridgeOptions;

  constructor(options: SqsSnsBridgeOptions = {}) {
    const projectId =
      options.projectId ?? process.env["GCP_PROJECT_ID"] ?? "cloud-migration-bridges";
    const native = options.pubsub ?? new PubSub({ projectId });
    super(native, {
      schemaMode: options.schemaMode ?? schemaModeFromEnv(),
      boundAuditActor: options.boundAuditActor,
    });
    this.opts = options;
  }

  protected override cloneWithActor(actor: Readonly<AuditActor>): this {
    return new SNSClient({
      ...this.opts,
      pubsub: this.native,
      schemaMode: this.schemaMode,
      boundAuditActor: actor,
    }) as this;
  }

  async publish(input: {
    readonly TopicArn?: string;
    readonly TargetArn?: string;
    readonly PhoneNumber?: string;
    readonly Message: string;
    readonly Subject?: string;
    readonly MessageAttributes?: Readonly<Record<string, MessageAttributeValue>>;
    readonly MessageGroupId?: string;
  }): Promise<{ readonly MessageId: string }> {
    if (input.PhoneNumber && !input.TopicArn && !input.TargetArn) {
      throw new InvalidParameterValueException(
        "SMS/mobile push has no Pub/Sub equivalent in Cloud Pub/Sub Stage 2.",
      );
    }
    const topicName = extractTopicName(input.TopicArn ?? input.TargetArn ?? "");
    if (!topicName) {
      throw new InvalidParameterValueException("TopicArn or TargetArn is required.");
    }
    let attrs = encodeAttributes(input.MessageAttributes);
    if (input.Subject) {
      attrs["Subject"] = input.Subject;
    }
    const actor = this.effectiveAuditActor();
    if (actor?.actor) {
      attrs = injectPubSubAuditAttributes(attrs, actor.actor);
    } else {
      const headers = this.buildAuditHeaders({ srcOp: "sns.Publish" });
      attrs = { ...attrs, ...headers.pubsubAttributes };
    }

    try {
      const topic = this.native.topic(`sns-${topicName.replaceAll(".", "-")}`);
      const msgId = await topic.publishMessage({
        data: Buffer.from(input.Message, "utf8"),
        attributes: attrs,
        ...(input.MessageGroupId ? { orderingKey: input.MessageGroupId } : {}),
      });
      return { MessageId: msgId };
    } catch (err) {
      throw mapPubSubError(err, true);
    }
  }

  compileFilter(policy: Record<string, unknown> | string | undefined): string {
    return compilePubSubFilter(policy);
  }

  async close(): Promise<void> {
    await this.native.close();
  }
}

export { ReceiptHandleIsInvalidException, SQSClient as SqsBridgeClient, SNSClient as SnsBridgeClient };
