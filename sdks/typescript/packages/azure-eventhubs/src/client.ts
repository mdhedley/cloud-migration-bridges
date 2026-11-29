import { randomUUID } from "node:crypto";
import { inspect } from "node:util";
import {
  type AuditActor,
  BridgeClient,
  type BridgeClientOptions,
  injectPubSubAuditAttributes,
  schemaModeFromEnv,
} from "@gcp-migration-bridges/core";
import { PubSub, v1 } from "@google-cloud/pubsub";
import {
  InvalidArgumentError,
  MessageSizeExceededError,
  isAlreadyExistsError,
  mapPubSubError,
} from "./errors.js";

export const MAX_EVENT_SIZE_BYTES = 1_048_576;
export const DEFAULT_PARTITION_COUNT = 4;
const EPOCH_OFFSET_MS = 1_577_836_800_000n;

export interface PubSubPullLike {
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
            orderingKey?: string;
            attributes?: Record<string, string>;
            publishTime?: { seconds?: number | string; nanos?: number };
          };
        }>;
      },
    ]
  >;
  acknowledge(req: { subscription: string; ackIds: string[] }, options?: unknown): Promise<unknown>;
  seek?(req: { subscription: string; time?: { seconds: number; nanos: number } }, options?: unknown): Promise<unknown>;
  close?(): Promise<void>;
}

export interface EventData {
  readonly body: unknown;
  readonly contentType?: string;
  readonly messageId?: string;
  readonly correlationId?: string;
  readonly properties?: Record<string, unknown>;
  readonly partitionKey?: string;
}

export interface ReceivedEventData {
  readonly body: Buffer;
  readonly offset: string;
  readonly sequenceNumber: number;
  readonly enqueuedTimeUtc: Date;
  readonly partitionId: string;
  readonly partitionKey?: string;
  readonly contentType?: string;
  readonly messageId?: string;
  readonly correlationId?: string;
  readonly properties: Record<string, unknown>;
  readonly systemProperties: Record<string, unknown>;
  readonly _ackId?: string;
}

export interface EventPosition {
  readonly kind: "earliest" | "latest" | "offset" | "sequenceNumber" | "enqueuedOn";
  readonly value?: number;
  readonly isInclusive?: boolean;
}

export const earliestEventPosition: EventPosition = { kind: "earliest" };
export const latestEventPosition: EventPosition = { kind: "latest" };

export function fromOffset(offset: string, isInclusive = false): EventPosition {
  if (offset === "-1") return earliestEventPosition;
  if (offset === "@latest") return latestEventPosition;
  const n = Number(offset);
  if (!Number.isFinite(n)) {
    throw new InvalidArgumentError(`Invalid offset: ${offset}`);
  }
  return { kind: "offset", value: n, isInclusive };
}

export function fromSequenceNumber(sequenceNumber: number, isInclusive = false): EventPosition {
  if (sequenceNumber < 0) return earliestEventPosition;
  return { kind: "sequenceNumber", value: sequenceNumber, isInclusive };
}

export function fromEnqueuedTime(enqueuedOn: Date | number, isInclusive = false): EventPosition {
  const ms = enqueuedOn instanceof Date ? enqueuedOn.getTime() : enqueuedOn;
  return { kind: "enqueuedOn", value: ms, isInclusive };
}

export interface CreateBatchOptions {
  readonly partitionKey?: string;
  readonly partitionId?: string;
  readonly maxSizeInBytes?: number;
}

export interface SendBatchOptions {
  readonly partitionKey?: string;
  readonly partitionId?: string;
}

export interface EventHubProperties {
  readonly name: string;
  readonly createdOn: Date;
  readonly partitionIds: string[];
}

export interface PartitionProperties {
  readonly eventHubName: string;
  readonly partitionId: string;
  readonly beginningSequenceNumber: number;
  readonly lastEnqueuedSequenceNumber: number;
  readonly lastEnqueuedOffset: string;
  readonly lastEnqueuedTimeUtc: Date;
  readonly isEmpty: boolean;
}

export interface EventHubClientOptions extends BridgeClientOptions {
  readonly projectId?: string;
  readonly eventHubName: string;
  readonly partitionCount?: number;
  readonly pubsub?: PubSub;
  readonly subscriberClient?: PubSubPullLike;
}

export interface EventHubConsumerOptions extends EventHubClientOptions {
  readonly consumerGroup?: string;
}

export interface PartitionContext {
  readonly fullyQualifiedNamespace: string;
  readonly eventHubName: string;
  readonly consumerGroup: string;
  readonly partitionId: string;
  updateCheckpoint(eventData: ReceivedEventData): Promise<void>;
}

export interface SubscriptionHandlers {
  processEvents(events: ReceivedEventData[], context: PartitionContext): Promise<void>;
  processError?(err: Error, context: PartitionContext): Promise<void>;
}

interface LazySubscriberHolder {
  sub?: PubSubPullLike;
}

interface SeqState {
  lastMs: bigint;
  low19: bigint;
  rr: number;
}

function sanitizeId(name: string): string {
  const res = name
    .trim()
    .toLowerCase()
    .replace(/[^a-z0-9_.-]/g, "-")
    .replace(/^-+|-+$/g, "");
  return res || "default";
}

function sanitizeConsumerGroup(cg: string): string {
  const trimmed = cg.trim();
  if (trimmed.toLowerCase() === "$default") return "default";
  return sanitizeId(trimmed.replace(/^\$+/, ""));
}

function crc32IEEE(buf: Buffer): number {
  let crc = 0xffffffff;
  for (let i = 0; i < buf.length; i++) {
    crc ^= buf[i]!;
    for (let j = 0; j < 8; j++) {
      const mask = -(crc & 1);
      crc = (crc >>> 1) ^ (0xedb88320 & mask);
    }
  }
  return (crc ^ 0xffffffff) >>> 0;
}

function hashPartitionKey(pk: string, count: number): number {
  if (count <= 1) return 0;
  return crc32IEEE(Buffer.from(pk, "utf8")) % count;
}

function encodeBodyBytes(body: unknown): Buffer {
  if (Buffer.isBuffer(body)) return body;
  if (body instanceof Uint8Array) return Buffer.from(body);
  if (typeof body === "string") return Buffer.from(body, "utf8");
  return Buffer.from(JSON.stringify(body ?? null), "utf8");
}

function formatOffset(seq: number): string {
  if (seq < 0) return "-1";
  return String(seq).padStart(19, "0");
}

function extractMsFromSeq(seq: number): number {
  if (seq <= 0) return Number(EPOCH_OFFSET_MS);
  const big = BigInt(Math.trunc(seq));
  return Number((big >> 19n) + EPOCH_OFFSET_MS);
}

function matchesPosition(ev: ReceivedEventData, pos?: EventPosition): boolean {
  if (!pos || pos.kind === "earliest" || pos.kind === "latest") return true;
  if (pos.kind === "offset" || pos.kind === "sequenceNumber") {
    const target = pos.value ?? 0;
    return pos.isInclusive ? ev.sequenceNumber >= target : ev.sequenceNumber > target;
  }
  if (pos.kind === "enqueuedOn") {
    const target = pos.value ?? 0;
    const evMs = ev.enqueuedTimeUtc.getTime();
    return pos.isInclusive ? evMs >= target : evMs > target;
  }
  return true;
}

export class EventDataBatch {
  readonly maxSizeInBytes: number;
  readonly partitionKey?: string;
  readonly partitionId?: string;
  private readonly items: EventData[] = [];
  private currentSize = 0;

  constructor(options: CreateBatchOptions = {}) {
    const maxBytes = options.maxSizeInBytes ?? MAX_EVENT_SIZE_BYTES;
    if (maxBytes <= 0 || maxBytes > 10 * 1024 * 1024) {
      throw new InvalidArgumentError(`Invalid maxSizeInBytes: ${maxBytes}`);
    }
    this.maxSizeInBytes = maxBytes;
    if (options.partitionKey !== undefined) {
      this.partitionKey = options.partitionKey;
    }
    if (options.partitionId !== undefined) {
      this.partitionId = options.partitionId;
    }
  }

  get sizeInBytes(): number {
    return this.currentSize;
  }

  get count(): number {
    return this.items.length;
  }

  get events(): ReadonlyArray<EventData> {
    return this.items;
  }

  tryAdd(eventData: EventData): boolean {
    const raw = encodeBodyBytes(eventData.body);
    if (this.currentSize + raw.length > this.maxSizeInBytes) {
      return false;
    }
    const merged: EventData =
      this.partitionKey !== undefined && eventData.partitionKey === undefined
        ? { ...eventData, partitionKey: this.partitionKey }
        : eventData;
    this.items.push(merged);
    this.currentSize += raw.length;
    return true;
  }
}

abstract class BaseEventHubClient extends BridgeClient<PubSub> {
  protected readonly opts: Omit<EventHubClientOptions, "pubsub" | "subscriberClient">;
  protected readonly projectId: string;
  protected readonly eventHubName: string;
  protected readonly partitionCount: number;
  protected readonly subscriber?: PubSubPullLike;
  protected readonly lazySubHolder: LazySubscriberHolder;
  protected readonly seqState: SeqState;
  protected readonly ownsPubSub: boolean;
  protected readonly isClone: boolean;
  private closed = false;

  constructor(
    options: EventHubClientOptions,
    sharedState?: {
      lazySubHolder?: LazySubscriberHolder;
      seqState?: SeqState;
      isClone?: boolean;
    },
  ) {
    if (!options.eventHubName || !options.eventHubName.trim()) {
      throw new InvalidArgumentError("eventHubName is required.");
    }
    const partitionCount = options.partitionCount ?? DEFAULT_PARTITION_COUNT;
    if (partitionCount <= 0 || partitionCount > 1024) {
      throw new InvalidArgumentError(`partitionCount must be 1..1024, got ${partitionCount}`);
    }
    const projectId = options.projectId ?? process.env["GCP_PROJECT_ID"] ?? "gcp-migration-bridges";
    const pubsub = options.pubsub ?? new PubSub({ projectId });
    super(pubsub, {
      schemaMode: options.schemaMode ?? schemaModeFromEnv(),
      ...(options.boundAuditActor !== undefined ? { boundAuditActor: options.boundAuditActor } : {}),
    });

    const { pubsub: _ps, subscriberClient: _sub, boundAuditActor: _rawActor, ...cleanOpts } = options;
    this.opts = {
      ...cleanOpts,
      ...(this.boundAuditActor !== undefined ? { boundAuditActor: this.boundAuditActor } : {}),
    };
    this.projectId = projectId;
    this.eventHubName = options.eventHubName.replace(/^\/+|\/+$/g, "");
    this.partitionCount = partitionCount;
    if (options.subscriberClient !== undefined) {
      this.subscriber = options.subscriberClient;
    }
    this.lazySubHolder = sharedState?.lazySubHolder ?? {};
    this.seqState = sharedState?.seqState ?? { lastMs: 0n, low19: 0n, rr: 0 };
    this.isClone = sharedState?.isClone ?? false;
    this.ownsPubSub = !this.isClone && options.pubsub === undefined;
  }

  async close(): Promise<void> {
    if (this.isClone || this.closed) return;
    this.closed = true;
    if (this.ownsPubSub) {
      await this.native.close();
    }
    const sub = this.lazySubHolder.sub;
    this.lazySubHolder.sub = undefined;
    if (sub?.close) {
      await sub.close();
    }
  }

  toJSON(): Record<string, unknown> {
    return {
      projectId: this.projectId,
      eventHubName: this.eventHubName,
      partitionCount: this.partitionCount,
      schemaMode: this.schemaMode,
      ...(this.boundAuditActor !== undefined ? { boundAuditActor: this.boundAuditActor.toJSON() } : {}),
      opts: {
        ...this.opts,
        ...(this.boundAuditActor !== undefined ? { boundAuditActor: this.boundAuditActor.toJSON() } : {}),
      },
    };
  }

  [Symbol.for("nodejs.util.inspect.custom")](): string {
    return `${this.constructor.name} ${inspect(this.toJSON(), { depth: 4, colors: false })}`;
  }

  protected getSubscriberClient(): PubSubPullLike {
    if (this.subscriber) return this.subscriber;
    if (!this.lazySubHolder.sub) {
      const opts = (
        this.native as unknown as {
          options?: {
            servicePath?: string;
            apiEndpoint?: string;
            port?: number;
            sslCreds?: unknown;
            credentials?: unknown;
          };
        }
      )?.options;
      const subOpts: Record<string, unknown> = { projectId: this.projectId };
      if (opts?.servicePath) {
        subOpts["servicePath"] = opts.servicePath;
      } else if (opts?.apiEndpoint) {
        subOpts["apiEndpoint"] = opts.apiEndpoint;
      }
      if (opts?.port !== undefined) {
        subOpts["port"] = opts.port;
      }
      if (opts?.sslCreds !== undefined) {
        subOpts["sslCreds"] = opts.sslCreds;
      }
      if (opts?.credentials !== undefined) {
        subOpts["credentials"] = opts.credentials;
      }
      this.lazySubHolder.sub = new v1.SubscriberClient(
        subOpts as ConstructorParameters<typeof v1.SubscriberClient>[0],
      ) as unknown as PubSubPullLike;
    }
    return this.lazySubHolder.sub;
  }

  protected topicPath(): string {
    return `projects/${this.projectId}/topics/eh-${sanitizeId(this.eventHubName)}`;
  }

  protected subscriptionPath(consumerGroup: string, partitionId: string): string {
    this.validatePartitionId(partitionId);
    return `projects/${this.projectId}/subscriptions/eh-${sanitizeId(this.eventHubName)}-cg-${sanitizeConsumerGroup(consumerGroup)}-p${partitionId.trim()}`;
  }

  protected validatePartitionId(partitionId: string): number {
    const s = partitionId.trim();
    if (!/^\d+$/.test(s)) {
      throw new InvalidArgumentError(`Invalid partitionId: ${partitionId}`);
    }
    const idx = Number(s);
    if (idx < 0 || idx >= this.partitionCount) {
      throw new InvalidArgumentError(`Invalid partitionId ${partitionId} for partitionCount=${this.partitionCount}`);
    }
    return idx;
  }

  protected nextSeq(): { seq: number; offset: string } {
    let ms = BigInt(Date.now());
    if (ms < EPOCH_OFFSET_MS) ms = EPOCH_OFFSET_MS;
    if (ms < this.seqState.lastMs) ms = this.seqState.lastMs;
    if (ms === this.seqState.lastMs) {
      this.seqState.low19 += 1n;
      if (this.seqState.low19 >= 1n << 19n) {
        ms += 1n;
        this.seqState.low19 = 0n;
      }
    } else {
      this.seqState.low19 = 0n;
    }
    this.seqState.lastMs = ms;
    const seqBig = ((ms - EPOCH_OFFSET_MS) << 19n) | this.seqState.low19;
    const seq = Number(seqBig);
    return { seq, offset: formatOffset(seq) };
  }

  protected nextRRPartition(): string {
    const idx = this.seqState.rr % this.partitionCount;
    this.seqState.rr += 1;
    return String(idx);
  }

  protected stampActor(attrs: Record<string, string>, op: string): Record<string, string> {
    const actor = this.effectiveAuditActor();
    if (actor?.actor) {
      return injectPubSubAuditAttributes(attrs, actor.actor);
    }
    const headers = this.buildAuditHeaders({ srcOp: `eventhubs.${op}` });
    return { ...attrs, ...headers.pubsubAttributes };
  }

  async getEventHubProperties(): Promise<EventHubProperties> {
    return {
      name: this.eventHubName,
      createdOn: new Date(),
      partitionIds: await this.getPartitionIds(),
    };
  }

  async getPartitionIds(): Promise<string[]> {
    return Array.from({ length: this.partitionCount }, (_, i) => String(i));
  }

  async getPartitionProperties(partitionId: string): Promise<PartitionProperties> {
    this.validatePartitionId(partitionId);
    return {
      eventHubName: this.eventHubName,
      partitionId: partitionId.trim(),
      beginningSequenceNumber: -1,
      lastEnqueuedSequenceNumber: -1,
      lastEnqueuedOffset: "-1",
      lastEnqueuedTimeUtc: new Date(),
      isEmpty: true,
    };
  }
}

export class EventHubProducerClient extends BaseEventHubClient {
  protected override cloneWithActor(actor: Readonly<AuditActor>): this {
    return new EventHubProducerClient(
      {
        ...this.opts,
        projectId: this.projectId,
        eventHubName: this.eventHubName,
        partitionCount: this.partitionCount,
        pubsub: this.native,
        ...(this.subscriber !== undefined ? { subscriberClient: this.subscriber } : {}),
        schemaMode: this.schemaMode,
        boundAuditActor: actor,
      },
      {
        lazySubHolder: this.lazySubHolder,
        seqState: this.seqState,
        isClone: true,
      },
    ) as this;
  }

  async createBatch(options: CreateBatchOptions = {}): Promise<EventDataBatch> {
    if (options.partitionId !== undefined) {
      this.validatePartitionId(options.partitionId);
    }
    return new EventDataBatch(options);
  }

  async sendBatch(
    batchOrEvents: EventDataBatch | ReadonlyArray<EventData>,
    options: SendBatchOptions = {},
  ): Promise<string[]> {
    const events = batchOrEvents instanceof EventDataBatch ? batchOrEvents.events : batchOrEvents;
    const effectivePk =
      options.partitionKey ?? (batchOrEvents instanceof EventDataBatch ? batchOrEvents.partitionKey : undefined);
    const effectivePid =
      options.partitionId ?? (batchOrEvents instanceof EventDataBatch ? batchOrEvents.partitionId : undefined);
    if (effectivePid !== undefined) {
      this.validatePartitionId(effectivePid);
    }
    if (events.length === 0) return [];

    const total = events.reduce((acc, ev) => acc + encodeBodyBytes(ev.body).length, 0);
    if (total > MAX_EVENT_SIZE_BYTES) {
      throw new MessageSizeExceededError(`Batch payload ${total} exceeds ${MAX_EVENT_SIZE_BYTES} bytes.`);
    }

    const batchHeaders = this.buildAuditHeaders({ srcOp: "eventhubs.SendBatch" });
    const grpcHeaders = batchHeaders.toGRPCMetadata(false);
    const topic = this.native.topic(
      this.topicPath(),
      Object.keys(grpcHeaders).length > 0
        ? { messageOrdering: true, gaxOpts: { otherArgs: { headers: grpcHeaders } } }
        : { messageOrdering: true },
    );
    let rrPart: string | undefined;
    const messageIds: string[] = [];

    for (const ev of events) {
      const data = encodeBodyBytes(ev.body);
      const pk = ev.partitionKey ?? effectivePk ?? "";
      let pid: string;
      let orderingKey = "";
      if (effectivePid !== undefined) {
        pid = effectivePid.trim();
        orderingKey = pk;
      } else if (pk) {
        pid = String(hashPartitionKey(pk, this.partitionCount));
        orderingKey = pk;
      } else {
        rrPart ??= this.nextRRPartition();
        pid = rrPart;
      }

      const { seq, offset } = this.nextSeq();
      const mid = ev.messageId ?? randomUUID();
      const attrs: Record<string, string> = {
        _eh_part: pid,
        _eh_seq: String(seq),
        _eh_offset: offset,
        "ce-id": mid,
      };
      if (pk) attrs["_eh_pk"] = pk;
      if (ev.contentType) attrs["content-type"] = ev.contentType;
      if (ev.correlationId) attrs["correlation-id"] = ev.correlationId;
      if (ev.properties) {
        for (const [k, v] of Object.entries(ev.properties)) {
          attrs[k] = String(v);
        }
      }

      const stamped = this.stampActor(attrs, "SendBatch");
      try {
        const pubMsg: { data: Buffer; attributes: Record<string, string>; orderingKey?: string } = {
          data,
          attributes: stamped,
        };
        if (orderingKey) pubMsg.orderingKey = orderingKey;
        const id = await topic.publishMessage(pubMsg);
        messageIds.push(id);
      } catch (err) {
        throw mapPubSubError(err);
      }
    }
    return messageIds;
  }
}

export class EventHubConsumerClient extends BaseEventHubClient {
  readonly consumerGroup: string;

  constructor(
    options: EventHubConsumerOptions,
    sharedState?: {
      lazySubHolder?: LazySubscriberHolder;
      seqState?: SeqState;
      isClone?: boolean;
    },
  ) {
    super(options, sharedState);
    this.consumerGroup = options.consumerGroup?.trim() || "$Default";
  }

  protected override cloneWithActor(actor: Readonly<AuditActor>): this {
    return new EventHubConsumerClient(
      {
        ...this.opts,
        projectId: this.projectId,
        eventHubName: this.eventHubName,
        partitionCount: this.partitionCount,
        consumerGroup: this.consumerGroup,
        pubsub: this.native,
        ...(this.subscriber !== undefined ? { subscriberClient: this.subscriber } : {}),
        schemaMode: this.schemaMode,
        boundAuditActor: actor,
      },
      {
        lazySubHolder: this.lazySubHolder,
        seqState: this.seqState,
        isClone: true,
      },
    ) as this;
  }

  async ensureTopology(): Promise<void> {
    const topicName = this.topicPath();
    try {
      await this.native.createTopic(topicName);
    } catch (err) {
      if (!isAlreadyExistsError(err)) throw mapPubSubError(err);
    }
    for (let i = 0; i < this.partitionCount; i++) {
      const pid = String(i);
      const subName = this.subscriptionPath(this.consumerGroup, pid);
      try {
        await this.native.topic(topicName).createSubscription(subName, {
          enableMessageOrdering: true,
          retainAckedMessages: true,
          filter: `attributes._eh_part = "${pid}"`,
        });
      } catch (err) {
        if (!isAlreadyExistsError(err)) throw mapPubSubError(err);
      }
    }
  }

  async receiveBatch(
    partitionId: string,
    maxMessageCount = 32,
    startingPosition?: EventPosition,
  ): Promise<ReceivedEventData[]> {
    if (maxMessageCount <= 0) {
      throw new InvalidArgumentError("maxMessageCount must be > 0.");
    }
    const subPath = this.subscriptionPath(this.consumerGroup, partitionId);
    const sub = this.getSubscriberClient();
    const headers = this.buildAuditHeaders({ srcOp: "eventhubs.ReceiveBatch" });
    const gaxOpts = headers.requestReason
      ? { otherArgs: { headers: { "x-goog-request-reason": headers.requestReason } } }
      : undefined;

    if (startingPosition && sub.seek) {
      const nowMs = Date.now();
      let targetMs: number | undefined;
      switch (startingPosition.kind) {
        case "earliest":
          targetMs = nowMs - 7 * 24 * 3600 * 1000;
          break;
        case "latest":
          targetMs = nowMs;
          break;
        case "offset":
        case "sequenceNumber":
          targetMs = Math.max(0, extractMsFromSeq(startingPosition.value ?? 0) - 1);
          break;
        case "enqueuedOn":
          targetMs = Math.max(0, startingPosition.value ?? nowMs);
          break;
      }
      if (targetMs !== undefined) {
        const seconds = Math.floor(targetMs / 1000);
        const nanos = (targetMs % 1000) * 1_000_000;
        try {
          await sub.seek({ subscription: subPath, time: { seconds, nanos } }, gaxOpts);
        } catch (err) {
          throw mapPubSubError(err);
        }
      }
    }

    let resp: { receivedMessages?: Array<{ ackId?: string; message?: Record<string, unknown> }> };
    try {
      const [pullResp] = await sub.pull(
        { subscription: subPath, maxMessages: maxMessageCount, returnImmediately: true },
        gaxOpts,
      );
      resp = pullResp as typeof resp;
    } catch (err) {
      if ((err as { code?: unknown })?.code === 4) {
        return [];
      }
      throw mapPubSubError(err);
    }

    const out: ReceivedEventData[] = [];
    for (const rm of resp.receivedMessages ?? []) {
      const msg = (rm.message ?? {}) as {
        messageId?: string;
        data?: Buffer | Uint8Array | string;
        orderingKey?: string;
        attributes?: Record<string, string>;
        publishTime?: { seconds?: number | string; nanos?: number };
      };
      const attrs = msg.attributes ?? {};
      const body = Buffer.isBuffer(msg.data)
        ? msg.data
        : msg.data instanceof Uint8Array
          ? Buffer.from(msg.data)
          : Buffer.from(String(msg.data ?? ""), "utf8");
      const pubSec = Number(msg.publishTime?.seconds ?? Math.floor(Date.now() / 1000));
      const pubNs = Number(msg.publishTime?.nanos ?? 0);
      const enq = new Date(pubSec * 1000 + Math.floor(pubNs / 1_000_000));
      const seqNum = attrs["_eh_seq"] ? Number(attrs["_eh_seq"]) : enq.getTime();
      const offset = attrs["_eh_offset"] ?? formatOffset(seqNum);
      const props: Record<string, unknown> = {};
      for (const [k, v] of Object.entries(attrs)) {
        if (k.startsWith("_eh_prop_")) {
          const propKey = k.slice("_eh_prop_".length);
          if (propKey) {
            props[propKey] = v;
          }
          continue;
        }
        if (
          !k.startsWith("_eh_") &&
          !k.startsWith("_bridge_") &&
          !k.startsWith("_t.") &&
          !k.startsWith("googclient_") &&
          !k.startsWith("x-bridge-") &&
          k !== "ce-id" &&
          k !== "ce-actorsubject" &&
          k !== "content-type" &&
          k !== "correlation-id"
        ) {
          props[k] = v;
        }
      }
      const contentType = attrs["content-type"] ?? attrs["_eh_ct"];
      const messageId = attrs["ce-id"] ?? attrs["_eh_mid"] ?? msg.messageId;
      const correlationId = attrs["correlation-id"] ?? attrs["_eh_cid"];
      const ev: ReceivedEventData = {
        body,
        offset,
        sequenceNumber: seqNum,
        enqueuedTimeUtc: enq,
        partitionId: attrs["_eh_part"] ?? partitionId,
        ...(attrs["_eh_pk"] || msg.orderingKey ? { partitionKey: attrs["_eh_pk"] ?? msg.orderingKey } : {}),
        ...(contentType ? { contentType } : {}),
        ...(messageId ? { messageId } : {}),
        ...(correlationId ? { correlationId } : {}),
        properties: props,
        systemProperties: {
          "x-opt-offset": offset,
          "x-opt-sequence-number": seqNum,
          "x-opt-enqueued-time": enq,
        },
        ...(rm.ackId ? { _ackId: rm.ackId } : {}),
      };
      if (matchesPosition(ev, startingPosition)) {
        out.push(ev);
      }
    }
    return out;
  }

  async subscribeOnce(
    partitionId: string,
    handlers: SubscriptionHandlers,
    startingPosition?: EventPosition,
    maxBatchSize = 32,
  ): Promise<void> {
    const subPath = this.subscriptionPath(this.consumerGroup, partitionId);
    const sub = this.getSubscriberClient();
    const ctx: PartitionContext = {
      fullyQualifiedNamespace: `${this.projectId}.pubsub.googleapis.com`,
      eventHubName: this.eventHubName,
      consumerGroup: this.consumerGroup,
      partitionId,
      updateCheckpoint: async (eventData: ReceivedEventData) => {
        if (!eventData._ackId) return;
        const ackHeaders = this.buildAuditHeaders({ srcOp: "eventhubs.Checkpoint" });
        const ackGrpc = ackHeaders.toGRPCMetadata(false);
        const ackGaxOpts =
          Object.keys(ackGrpc).length > 0 ? { otherArgs: { headers: ackGrpc } } : undefined;
        try {
          await sub.acknowledge({ subscription: subPath, ackIds: [eventData._ackId] }, ackGaxOpts);
        } catch (err) {
          throw mapPubSubError(err);
        }
      },
    };
    try {
      const events = await this.receiveBatch(partitionId, maxBatchSize, startingPosition);
      await handlers.processEvents(events, ctx);
    } catch (err) {
      if (handlers.processError) {
        await handlers.processError(err instanceof Error ? err : new Error(String(err)), ctx);
      } else {
        throw err;
      }
    }
  }
}
