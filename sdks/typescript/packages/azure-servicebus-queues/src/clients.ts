import { randomUUID } from "node:crypto";
import {
  type AuditActor,
  BridgeClient,
  type BridgeClientOptions,
  SchemaMode,
  injectPubSubAuditAttributes,
  schemaModeFromEnv,
} from "@cloud-migration-bridges/core";
import { PubSub, v1 } from "@google-cloud/pubsub";
import {
  InvalidArgumentError,
  MessageLockLostError,
  MessageSizeExceededError,
  PopReceiptMismatchError,
  isAlreadyExistsError,
  mapPubSubError,
} from "./errors.js";
import { uuidToDotNetGuidBytes } from "./guid.js";

export const MAX_SB_MESSAGE_BYTES = 1_048_576;
export const MAX_QUEUE_MESSAGE_BYTES = 65_536;
export const MAX_PUBSUB_ACK_DEADLINE_SECONDS = 600;
export const MAX_PUBSUB_ATTR_VALUE_BYTES = 1024;
export const DEFAULT_LOCK_DURATION_SECONDS = 60;

const STRICT_BASE64_RE = /^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/;

function encodeStrictEnvelope(msg: ServiceBusMessage, raw: Buffer, messageId: string): Buffer {
  const properties: Record<string, string> = { MessageId: messageId };
  if (msg.subject) {
    properties["Subject"] = msg.subject;
    properties["Label"] = msg.subject;
  }
  if (msg.contentType) properties["ContentType"] = msg.contentType;
  if (msg.correlationId) properties["CorrelationId"] = msg.correlationId;
  if (msg.sessionId) properties["SessionId"] = msg.sessionId;
  if (msg.partitionKey) properties["PartitionKey"] = msg.partitionKey;
  if (msg.replyTo) properties["ReplyTo"] = msg.replyTo;
  if (msg.to) properties["To"] = msg.to;
  const envelope = {
    body_b64: raw.toString("base64"),
    properties,
    app_props: msg.applicationProperties ?? {},
  };
  return Buffer.from(JSON.stringify(envelope), "utf-8");
}

function decodeStrictEnvelope(raw: Buffer): {
  body: Buffer;
  properties: Record<string, unknown>;
  appProps: Record<string, unknown>;
} {
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw.toString("utf-8"));
  } catch (err) {
    throw new InvalidArgumentError(
      `Invalid STRICT_ENVELOPE payload: ${err instanceof Error ? err.message : String(err)}`,
    );
  }
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
    throw new InvalidArgumentError("Invalid STRICT_ENVELOPE payload: expected JSON object.");
  }
  const obj = parsed as Record<string, unknown>;
  const bodyB64 = obj["body_b64"];
  if (typeof bodyB64 !== "string" || !STRICT_BASE64_RE.test(bodyB64)) {
    throw new InvalidArgumentError("Invalid STRICT_ENVELOPE payload: invalid or missing body_b64.");
  }
  const body = Buffer.from(bodyB64, "base64");
  const properties =
    obj["properties"] && typeof obj["properties"] === "object" && !Array.isArray(obj["properties"])
      ? (obj["properties"] as Record<string, unknown>)
      : {};
  const appProps =
    obj["app_props"] && typeof obj["app_props"] === "object" && !Array.isArray(obj["app_props"])
      ? (obj["app_props"] as Record<string, unknown>)
      : {};
  return { body, properties, appProps };
}

export interface PubSubSubscriberLike {
  createSubscription(
    req: { name: string; topic: string; enableMessageOrdering?: boolean },
    options?: unknown,
  ): Promise<unknown>;
  pull(
    req: { subscription: string; maxMessages: number; returnImmediately?: boolean },
    options?: unknown,
  ): Promise<
    [
      {
        receivedMessages?: Array<{
          ackId?: string;
          deliveryAttempt?: number;
          message?: {
            messageId?: string;
            data?: Buffer | Uint8Array | string;
            attributes?: Record<string, string>;
            orderingKey?: string;
          };
        }>;
      },
    ]
  >;
  acknowledge(req: { subscription: string; ackIds: string[] }, options?: unknown): Promise<unknown>;
  modifyAckDeadline(
    req: { subscription: string; ackIds: string[]; ackDeadlineSeconds: number },
    options?: unknown,
  ): Promise<unknown>;
  close?(): Promise<void>;
}

export interface ServiceBusBridgeOptions extends BridgeClientOptions {
  readonly projectId?: string;
  readonly pubsub?: PubSub;
  readonly subscriberClient?: PubSubSubscriberLike;
  readonly locks?: Map<string, { subscriptionPath: string; ackId: string }>;
}

export interface ServiceBusMessage {
  readonly body: Buffer | Uint8Array | string;
  readonly messageId?: string;
  readonly subject?: string;
  readonly contentType?: string;
  readonly correlationId?: string;
  readonly sessionId?: string;
  readonly partitionKey?: string;
  readonly replyTo?: string;
  readonly to?: string;
  readonly applicationProperties?: Readonly<Record<string, unknown>>;
}

export interface ServiceBusReceivedMessage {
  readonly body: Buffer;
  readonly messageId: string;
  readonly lockToken: string;
  readonly deliveryTag: Uint8Array;
  readonly sequenceNumber: number;
  readonly deliveryCount: number;
  readonly subject?: string;
  readonly contentType?: string;
  readonly correlationId?: string;
  readonly sessionId?: string;
  readonly applicationProperties: Readonly<Record<string, string>>;
}

export interface QueueClientOptions extends BridgeClientOptions {
  readonly projectId?: string;
  readonly accountName?: string;
  readonly queueName?: string;
  readonly pubsub?: PubSub;
  readonly subscriberClient?: PubSubSubscriberLike;
  readonly popReceipts?: Map<string, { subscriptionPath: string; ackId: string }>;
}

export interface QueueMessage {
  readonly id: string;
  readonly content: string;
  readonly popReceipt: string;
  readonly dequeueCount: number;
}

export function clampAckDeadline(seconds: number): number {
  if (seconds < 10) return 10;
  if (seconds > MAX_PUBSUB_ACK_DEADLINE_SECONDS) return MAX_PUBSUB_ACK_DEADLINE_SECONDS;
  return seconds;
}

export function isReservedApplicationProperty(key: string): boolean {
  return (
    key.startsWith("_sb_") ||
    key.startsWith("_bridge_") ||
    key.startsWith("googclient_") ||
    key.startsWith("x-bridge-") ||
    key.startsWith("_t.") ||
    key.startsWith("_qs_") ||
    key === "ce-actorsubject" ||
    key === "ce-id" ||
    key === "ce-subject" ||
    key === "content-type" ||
    key === "correlation-id"
  );
}

function sanitizeId(name: string): string {
  return name.trim().toLowerCase().replaceAll(".", "-").replaceAll("/", "-").replaceAll("$", "-");
}

function messageBodyBytes(body: Buffer | Uint8Array | string): Buffer {
  if (typeof body === "string") return Buffer.from(body, "utf8");
  return Buffer.from(body);
}

export class ServiceBusSender {
  constructor(
    private readonly client: ServiceBusClient,
    private readonly entityName: string,
  ) {}

  async sendMessages(
    messages: ServiceBusMessage | readonly ServiceBusMessage[],
  ): Promise<string[]> {
    const batch = Array.isArray(messages) ? messages : [messages];
    for (const msg of batch) {
      if (msg.applicationProperties) {
        for (const k of Object.keys(msg.applicationProperties)) {
          if (isReservedApplicationProperty(k)) {
            throw new InvalidArgumentError(
              `ApplicationProperty '${k}' is reserved for internal bridge metadata.`,
            );
          }
        }
      }
    }
    const total = batch.reduce((acc, m) => acc + messageBodyBytes(m.body).byteLength, 0);
    if (total > MAX_SB_MESSAGE_BYTES) {
      throw new MessageSizeExceededError(
        `Batch payload ${total} exceeds ${MAX_SB_MESSAGE_BYTES} bytes.`,
      );
    }
    const topicPath = `projects/${this.client.projectId}/topics/sb-${sanitizeId(this.entityName)}`;
    const topic = this.client.native.topic(topicPath);
    const ids: string[] = [];
    for (const msg of batch) {
      const data = messageBodyBytes(msg.body);
      if (data.byteLength > MAX_SB_MESSAGE_BYTES) {
        throw new MessageSizeExceededError(
          `Message payload ${data.byteLength} exceeds ${MAX_SB_MESSAGE_BYTES} bytes.`,
        );
      }
      const mid = msg.messageId ?? randomUUID();
      const attrs: Record<string, string> = { "ce-id": mid, _sb_id: mid };
      if (msg.subject) {
        attrs["ce-subject"] = msg.subject;
        attrs["_sb_subject"] = msg.subject;
      }
      if (msg.contentType) attrs["content-type"] = msg.contentType;
      if (msg.correlationId) attrs["correlation-id"] = msg.correlationId;
      if (msg.sessionId) attrs["_sb_session_id"] = msg.sessionId;
      if (msg.replyTo) attrs["_sb_reply_to"] = msg.replyTo;
      if (msg.to) attrs["_sb_to"] = msg.to;
      const strictMode = this.client.schemaMode === SchemaMode.STRICT_ENVELOPE;
      if (msg.applicationProperties) {
        for (const [k, v] of Object.entries(msg.applicationProperties)) {
          const valStr = String(v);
          if (strictMode && Buffer.byteLength(valStr, "utf-8") > MAX_PUBSUB_ATTR_VALUE_BYTES) {
            continue;
          }
          attrs[k] = valStr;
        }
      }
      let payload = data;
      if (strictMode) {
        payload = encodeStrictEnvelope(msg, data, mid);
        attrs["_bridge_envelope"] = "strict";
      }
      const stamped = this.client._stampActor(attrs, "SendMessage");
      const orderingKey = msg.sessionId ?? msg.partitionKey;
      try {
        const msgId = await topic.publishMessage({
          data: payload,
          attributes: stamped,
          ...(orderingKey ? { orderingKey } : {}),
        });
        ids.push(msgId);
      } catch (err) {
        throw mapPubSubError(err);
      }
    }
    return ids;
  }

  async close(): Promise<void> {}
}

function trimSlashes(input: string): string {
  let start = 0;
  let end = input.length;
  while (start < end && input.charCodeAt(start) === 47) start++;
  while (end > start && input.charCodeAt(end - 1) === 47) end--;
  return input.slice(start, end);
}

export class ServiceBusReceiver {
  private readonly entityName: string;
  private readonly subscriptionName?: string;
  private readonly lockDurationSeconds: number;
  private readonly sessionId?: string;

  constructor(
    private readonly client: ServiceBusClient,
    entityName: string,
    subscriptionName?: string,
    options: { readonly lockDurationSeconds?: number; readonly sessionId?: string } = {},
  ) {
    this.entityName = trimSlashes(entityName);
    this.subscriptionName = subscriptionName !== undefined ? trimSlashes(subscriptionName) : undefined;
    this.lockDurationSeconds = options.lockDurationSeconds ?? DEFAULT_LOCK_DURATION_SECONDS;
    this.sessionId = options.sessionId;
  }

  private subPath(dlq = false): string {
    const base = `sb-${sanitizeId(this.entityName)}`;
    if (this.subscriptionName) {
      const name = `${base}-sub-${sanitizeId(this.subscriptionName)}${dlq ? "-dlq-sub" : ""}`;
      return `projects/${this.client.projectId}/subscriptions/${name}`;
    }
    const name = dlq ? `${base}-dlq-sub` : `${base}-sub`;
    return `projects/${this.client.projectId}/subscriptions/${name}`;
  }

  private dlqTopicPath(): string {
    const base = `sb-${sanitizeId(this.entityName)}`;
    if (this.subscriptionName) {
      return `projects/${this.client.projectId}/topics/${base}-sub-${sanitizeId(this.subscriptionName)}-dlq`;
    }
    return `projects/${this.client.projectId}/topics/${base}-dlq`;
  }

  async receiveMessages(maxMessageCount = 1): Promise<ServiceBusReceivedMessage[]> {
    if (maxMessageCount <= 0) {
      throw new InvalidArgumentError("maxMessageCount must be > 0.");
    }
    const subPath = this.subPath();
    const subClient = this.client.subscriber;
    const callOptions = this.client._grpcCallOptions("ReceiveMessages");
    let resp: Awaited<ReturnType<PubSubSubscriberLike["pull"]>>[0];
    try {
      [resp] = await subClient.pull(
        { subscription: subPath, maxMessages: maxMessageCount },
        callOptions,
      );
    } catch (err) {
      throw mapPubSubError(err);
    }

    const clamped = clampAckDeadline(this.lockDurationSeconds);
    const out: ServiceBusReceivedMessage[] = [];
    for (const rm of resp.receivedMessages ?? []) {
      const ackId = rm.ackId ?? "";
      const msg = rm.message;
      if (!msg || !ackId) continue;
      const attrs = msg.attributes ?? {};
      const rawData =
        typeof msg.data === "string"
          ? Buffer.from(msg.data, "base64")
          : Buffer.from(msg.data ?? []);
      let body: Buffer = rawData;
      let envProps: Record<string, unknown> = {};
      let envAppProps: Record<string, unknown> = {};
      if (attrs["_bridge_envelope"] === "strict") {
        const decoded = decodeStrictEnvelope(rawData);
        body = Buffer.from(decoded.body);
        envProps = decoded.properties;
        envAppProps = decoded.appProps;
      }
      const envSession = typeof envProps["SessionId"] === "string" && envProps["SessionId"] ? envProps["SessionId"] : undefined;
      const msgSession = attrs["_sb_session_id"] ?? envSession ?? msg.orderingKey;
      if (this.sessionId && msgSession !== this.sessionId) {
        try {
          await subClient.modifyAckDeadline(
            { subscription: subPath, ackIds: [ackId], ackDeadlineSeconds: 0 },
            callOptions,
          );
        } catch (err) {
          throw mapPubSubError(err);
        }
        continue;
      }
      try {
        await subClient.modifyAckDeadline(
          { subscription: subPath, ackIds: [ackId], ackDeadlineSeconds: clamped },
          callOptions,
        );
      } catch (err) {
        throw mapPubSubError(err);
      }
      const lockToken = randomUUID();
      const deliveryTag = uuidToDotNetGuidBytes(lockToken);
      this.client._registerLock(lockToken, subPath, ackId);
      const appProps: Record<string, string> = {};
      for (const [k, v] of Object.entries(envAppProps)) {
        if (isReservedApplicationProperty(k)) {
          continue;
        }
        appProps[k] = String(v);
      }
      for (const [k, v] of Object.entries(attrs)) {
        if (isReservedApplicationProperty(k)) {
          continue;
        }
        if (!(k in appProps)) {
          appProps[k] = v;
        }
      }
      const envMsgId = typeof envProps["MessageId"] === "string" && envProps["MessageId"] ? envProps["MessageId"] : undefined;
      const envSubject =
        (typeof envProps["Subject"] === "string" && envProps["Subject"] ? envProps["Subject"] : undefined) ??
        (typeof envProps["Label"] === "string" && envProps["Label"] ? envProps["Label"] : undefined);
      const envContentType = typeof envProps["ContentType"] === "string" && envProps["ContentType"] ? envProps["ContentType"] : undefined;
      const envCorrelationId = typeof envProps["CorrelationId"] === "string" && envProps["CorrelationId"] ? envProps["CorrelationId"] : undefined;
      const envSeq = typeof envProps["SequenceNumber"] === "number" && envProps["SequenceNumber"] > 0 ? envProps["SequenceNumber"] : undefined;
      const attrSeq = attrs["_sb_seq"] && /^\d+$/.test(attrs["_sb_seq"]) ? Number(attrs["_sb_seq"]) : undefined;
      out.push({
        body,
        messageId: envMsgId ?? attrs["_sb_id"] ?? attrs["ce-id"] ?? msg.messageId ?? "",
        lockToken,
        deliveryTag,
        sequenceNumber: envSeq ?? attrSeq ?? Date.now(),
        deliveryCount: Math.max(1, rm.deliveryAttempt ?? 1),
        subject: envSubject ?? attrs["_sb_subject"] ?? attrs["ce-subject"],
        contentType: envContentType ?? attrs["content-type"],
        correlationId: envCorrelationId ?? attrs["correlation-id"],
        sessionId: msgSession,
        applicationProperties: appProps,
      });
    }
    return out;
  }

  async completeMessage(message: ServiceBusReceivedMessage): Promise<void> {
    const info = this.client._consumeLock(message.lockToken);
    if (!info) throw new MessageLockLostError();
    try {
      await this.client.subscriber.acknowledge(
        { subscription: info.subscriptionPath, ackIds: [info.ackId] },
        this.client._grpcCallOptions("CompleteMessage"),
      );
    } catch (err) {
      throw mapPubSubError(err);
    }
  }

  async abandonMessage(message: ServiceBusReceivedMessage): Promise<void> {
    const info = this.client._consumeLock(message.lockToken);
    if (!info) throw new MessageLockLostError();
    try {
      await this.client.subscriber.modifyAckDeadline(
        { subscription: info.subscriptionPath, ackIds: [info.ackId], ackDeadlineSeconds: 0 },
        this.client._grpcCallOptions("AbandonMessage"),
      );
    } catch (err) {
      throw mapPubSubError(err);
    }
  }

  async deadLetterMessage(
    message: ServiceBusReceivedMessage,
    options: { readonly deadLetterReason?: string; readonly deadLetterErrorDescription?: string } = {},
  ): Promise<void> {
    const info = this.client._consumeLock(message.lockToken);
    if (!info) throw new MessageLockLostError();
    const attrs: Record<string, string> = { _sb_id: message.messageId };
    if (options.deadLetterReason) attrs["DeadLetterReason"] = options.deadLetterReason;
    if (options.deadLetterErrorDescription) {
      attrs["DeadLetterErrorDescription"] = options.deadLetterErrorDescription;
    }
    const stamped = this.client._stampActor(attrs, "DeadLetterMessage");
    try {
      await this.client.native.topic(this.dlqTopicPath()).publishMessage({
        data: message.body,
        attributes: stamped,
      });
      await this.client.subscriber.acknowledge(
        { subscription: info.subscriptionPath, ackIds: [info.ackId] },
        this.client._grpcCallOptions("DeadLetterMessage"),
      );
    } catch (err) {
      throw mapPubSubError(err);
    }
  }

  async renewMessageLock(
    message: ServiceBusReceivedMessage,
    lockDurationSeconds = DEFAULT_LOCK_DURATION_SECONDS,
  ): Promise<void> {
    const info = this.client._getLock(message.lockToken);
    if (!info) throw new MessageLockLostError();
    try {
      await this.client.subscriber.modifyAckDeadline(
        {
          subscription: info.subscriptionPath,
          ackIds: [info.ackId],
          ackDeadlineSeconds: clampAckDeadline(lockDurationSeconds),
        },
        this.client._grpcCallOptions("RenewMessageLock"),
      );
    } catch (err) {
      throw mapPubSubError(err);
    }
  }

  async close(): Promise<void> {}
}

export class ServiceBusClient extends BridgeClient<PubSub> {
  readonly projectId: string;
  private readonly opts: ServiceBusBridgeOptions;
  private lazySub?: PubSubSubscriberLike;
  private readonly locks: Map<string, { subscriptionPath: string; ackId: string }>;

  constructor(options: ServiceBusBridgeOptions = {}) {
    const projectId = options.projectId ?? "cloud-migration-bridges";
    const pubsub = options.pubsub ?? new PubSub({ projectId });
    super(pubsub, {
      schemaMode: options.schemaMode ?? schemaModeFromEnv(),
      boundAuditActor: options.boundAuditActor,
    });
    this.projectId = projectId;
    this.opts = { ...options, boundAuditActor: this.boundAuditActor };
    this.locks = options.locks ?? new Map();
  }

  protected override cloneWithActor(actor: Readonly<AuditActor>): this {
    const Ctor = this.constructor as new (options: ServiceBusBridgeOptions) => this;
    return new Ctor({
      ...this.opts,
      projectId: this.projectId,
      pubsub: this.native,
      schemaMode: this.schemaMode,
      boundAuditActor: actor,
      locks: this.locks,
    });
  }

  get subscriber(): PubSubSubscriberLike {
    if (this.opts.subscriberClient) {
      return this.opts.subscriberClient;
    }
    this.lazySub ??= new v1.SubscriberClient({ projectId: this.projectId }) as unknown as PubSubSubscriberLike;
    return this.lazySub;
  }

  /** @internal */
  _grpcCallOptions(op: string): { readonly otherArgs: { readonly headers: Record<string, string> } } {
    const headers = this.buildAuditHeaders({ srcOp: `servicebus.${op}` });
    return {
      otherArgs: {
        headers: headers.requestReason ? { "x-goog-request-reason": headers.requestReason } : {},
      },
    };
  }

  /** @internal */
  _stampActor(attrs: Record<string, string>, op: string): Record<string, string> {
    const actor = this.effectiveAuditActor();
    if (actor?.actor) {
      return injectPubSubAuditAttributes(attrs, actor.actor);
    }
    const headers = this.buildAuditHeaders({ srcOp: `servicebus.${op}` });
    return { ...attrs, ...headers.pubsubAttributes };
  }

  /** @internal */
  _registerLock(lockToken: string, subscriptionPath: string, ackId: string): void {
    this.locks.set(lockToken, { subscriptionPath, ackId });
  }

  /** @internal */
  _getLock(lockToken: string): { subscriptionPath: string; ackId: string } | undefined {
    return this.locks.get(lockToken);
  }

  /** @internal */
  _consumeLock(lockToken: string): { subscriptionPath: string; ackId: string } | undefined {
    const info = this.locks.get(lockToken);
    if (info) this.locks.delete(lockToken);
    return info;
  }

  async ensureQueue(
    queueName: string,
    options: { readonly requiresSession?: boolean } = {},
  ): Promise<string> {
    const short = `sb-${sanitizeId(queueName)}`;
    const topicPath = `projects/${this.projectId}/topics/${short}`;
    const subPath = `projects/${this.projectId}/subscriptions/${short}-sub`;
    try {
      await this.native.createTopic(topicPath);
    } catch (err) {
      if (!isAlreadyExistsError(err)) throw mapPubSubError(err);
    }
    try {
      await this.subscriber.createSubscription(
        {
          name: subPath,
          topic: topicPath,
          ...(options.requiresSession ? { enableMessageOrdering: true } : {}),
        },
        this._grpcCallOptions("CreateQueue"),
      );
    } catch (err) {
      if (!isAlreadyExistsError(err)) throw mapPubSubError(err);
    }
    return topicPath;
  }

  createSender(queueOrTopicName: string): ServiceBusSender {
    return new ServiceBusSender(this, queueOrTopicName);
  }

  createReceiver(
    queueOrTopicName: string,
    subscriptionNameOrOptions?:
      | string
      | { readonly lockDurationSeconds?: number; readonly sessionId?: string },
    options?: { readonly lockDurationSeconds?: number; readonly sessionId?: string },
  ): ServiceBusReceiver {
    if (typeof subscriptionNameOrOptions === "string") {
      return new ServiceBusReceiver(this, queueOrTopicName, subscriptionNameOrOptions, options);
    }
    return new ServiceBusReceiver(this, queueOrTopicName, undefined, subscriptionNameOrOptions);
  }

  async close(): Promise<void> {
    await this.native.close();
    if (this.lazySub?.close) {
      await this.lazySub.close();
    }
  }
}

export class QueueClient extends BridgeClient<PubSub> {
  readonly projectId: string;
  readonly accountName: string;
  readonly queueName: string;
  private readonly opts: QueueClientOptions;
  private lazySub?: PubSubSubscriberLike;
  private readonly popReceipts: Map<string, { subscriptionPath: string; ackId: string }>;

  constructor(options: QueueClientOptions = {}) {
    const projectId = options.projectId ?? "cloud-migration-bridges";
    const pubsub = options.pubsub ?? new PubSub({ projectId });
    super(pubsub, {
      schemaMode: options.schemaMode ?? schemaModeFromEnv(),
      boundAuditActor: options.boundAuditActor,
    });
    this.projectId = projectId;
    this.accountName = options.accountName ?? "devstoreaccount1";
    this.queueName = options.queueName ?? "workitems";
    this.opts = { ...options, boundAuditActor: this.boundAuditActor };
    this.popReceipts = options.popReceipts ?? new Map();
  }

  protected override cloneWithActor(actor: Readonly<AuditActor>): this {
    const Ctor = this.constructor as new (options: QueueClientOptions) => this;
    return new Ctor({
      ...this.opts,
      projectId: this.projectId,
      accountName: this.accountName,
      queueName: this.queueName,
      pubsub: this.native,
      schemaMode: this.schemaMode,
      boundAuditActor: actor,
      popReceipts: this.popReceipts,
    });
  }

  get subscriber(): PubSubSubscriberLike {
    if (this.opts.subscriberClient) return this.opts.subscriberClient;
    this.lazySub ??= new v1.SubscriberClient({ projectId: this.projectId }) as unknown as PubSubSubscriberLike;
    return this.lazySub;
  }

  private topicPath(): string {
    return `projects/${this.projectId}/topics/azq-${sanitizeId(this.accountName)}-${sanitizeId(this.queueName)}`;
  }

  private subPath(): string {
    return `projects/${this.projectId}/subscriptions/azq-${sanitizeId(this.accountName)}-${sanitizeId(this.queueName)}-sub`;
  }

  private grpcCallOptions(op: string): { readonly otherArgs: { readonly headers: Record<string, string> } } {
    const headers = this.buildAuditHeaders({ srcOp: `storagequeue.${op}` });
    return {
      otherArgs: {
        headers: headers.requestReason ? { "x-goog-request-reason": headers.requestReason } : {},
      },
    };
  }

  private stampActor(attrs: Record<string, string>, op: string): Record<string, string> {
    const actor = this.effectiveAuditActor();
    if (actor?.actor) return injectPubSubAuditAttributes(attrs, actor.actor);
    const headers = this.buildAuditHeaders({ srcOp: `storagequeue.${op}` });
    return { ...attrs, ...headers.pubsubAttributes };
  }

  async create(): Promise<void> {
    try {
      await this.native.createTopic(this.topicPath());
    } catch (err) {
      if (!isAlreadyExistsError(err)) throw mapPubSubError(err);
    }
    try {
      await this.subscriber.createSubscription(
        { name: this.subPath(), topic: this.topicPath() },
        this.grpcCallOptions("CreateQueue"),
      );
    } catch (err) {
      if (!isAlreadyExistsError(err)) throw mapPubSubError(err);
    }
  }

  async sendMessage(content: string): Promise<QueueMessage> {
    const data = Buffer.from(content, "utf8");
    if (data.byteLength > MAX_QUEUE_MESSAGE_BYTES) {
      throw new MessageSizeExceededError(
        `Queue message ${data.byteLength} exceeds ${MAX_QUEUE_MESSAGE_BYTES} bytes.`,
      );
    }
    try {
      const id = await this.native.topic(this.topicPath()).publishMessage({
        data,
        attributes: this.stampActor({ _qs_queue: this.queueName }, "SendMessage"),
      });
      return { id, content, popReceipt: `pop-${randomUUID()}`, dequeueCount: 0 };
    } catch (err) {
      throw mapPubSubError(err);
    }
  }

  async receiveMessages(
    options: { readonly numberOfMessages?: number; readonly visibilityTimeout?: number } = {},
  ): Promise<QueueMessage[]> {
    const max = options.numberOfMessages ?? 1;
    if (max < 1 || max > 32) {
      throw new InvalidArgumentError("numberOfMessages must be between 1 and 32.");
    }
    const callOptions = this.grpcCallOptions("ReceiveMessages");
    const subPath = this.subPath();
    let resp: Awaited<ReturnType<PubSubSubscriberLike["pull"]>>[0];
    try {
      [resp] = await this.subscriber.pull(
        { subscription: subPath, maxMessages: max },
        callOptions,
      );
    } catch (err) {
      throw mapPubSubError(err);
    }
    const clamped = clampAckDeadline(options.visibilityTimeout ?? 30);
    const out: QueueMessage[] = [];
    for (const rm of resp.receivedMessages ?? []) {
      const ackId = rm.ackId ?? "";
      if (!rm.message || !ackId) continue;
      try {
        await this.subscriber.modifyAckDeadline(
          { subscription: subPath, ackIds: [ackId], ackDeadlineSeconds: clamped },
          callOptions,
        );
      } catch (err) {
        throw mapPubSubError(err);
      }
      const id = rm.message.messageId ?? "";
      const popReceipt = `pop-${randomUUID()}`;
      this.popReceipts.set(`${id}:${popReceipt}`, { subscriptionPath: subPath, ackId });
      const data =
        typeof rm.message.data === "string"
          ? Buffer.from(rm.message.data, "base64").toString("utf8")
          : Buffer.from(rm.message.data ?? []).toString("utf8");
      out.push({
        id,
        content: data,
        popReceipt,
        dequeueCount: Math.max(1, rm.deliveryAttempt ?? 1),
      });
    }
    return out;
  }

  async updateMessage(
    messageId: string,
    popReceipt: string,
    options: { readonly visibilityTimeout?: number } = {},
  ): Promise<{ readonly popReceipt: string }> {
    const key = `${messageId}:${popReceipt}`;
    const info = this.popReceipts.get(key);
    if (!info) throw new PopReceiptMismatchError();
    this.popReceipts.delete(key);
    try {
      await this.subscriber.modifyAckDeadline(
        {
          subscription: info.subscriptionPath,
          ackIds: [info.ackId],
          ackDeadlineSeconds: clampAckDeadline(options.visibilityTimeout ?? 30),
        },
        this.grpcCallOptions("UpdateMessage"),
      );
    } catch (err) {
      throw mapPubSubError(err);
    }
    const newPop = `pop-${randomUUID()}`;
    this.popReceipts.set(`${messageId}:${newPop}`, info);
    return { popReceipt: newPop };
  }

  async deleteMessage(messageId: string, popReceipt: string): Promise<void> {
    const key = `${messageId}:${popReceipt}`;
    const info = this.popReceipts.get(key);
    if (!info) throw new PopReceiptMismatchError();
    this.popReceipts.delete(key);
    try {
      await this.subscriber.acknowledge(
        { subscription: info.subscriptionPath, ackIds: [info.ackId] },
        this.grpcCallOptions("DeleteMessage"),
      );
    } catch (err) {
      throw mapPubSubError(err);
    }
  }

  async close(): Promise<void> {
    await this.native.close();
    if (this.lazySub?.close) await this.lazySub.close();
  }
}
