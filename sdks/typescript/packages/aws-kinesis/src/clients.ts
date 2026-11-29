import { createHmac, randomUUID, timingSafeEqual } from "node:crypto";
import {
  type AuditActor,
  BridgeClient,
  type BridgeClientOptions,
  SchemaMode,
  injectPubSubAuditAttributes,
  schemaModeFromEnv,
} from "@gcp-migration-bridges/core";
import { PubSub, v1 } from "@google-cloud/pubsub";
import {
  ExpiredIteratorException,
  InvalidArgumentException,
  ValidationException,
  mapPubSubError,
} from "./errors.js";
import { deaggregateKpl, isKplAggregated } from "./kpl.js";
import {
  type ShardDescriptor,
  ShardRing,
  formatSequenceNumber,
  parseSequenceNumber,
  parseShardIndex,
} from "./shard.js";

export const DEFAULT_VIRTUAL_SHARD_COUNT = 4;
export const DEFAULT_MAX_RECORD_BYTES = 1_048_576;
export const MAX_BATCH_RECORDS = 500;
export const MAX_BATCH_BYTES = 5 * 1024 * 1024;
const ITERATOR_TTL_SECONDS = 300;
const DEFAULT_ITERATOR_SECRET = "gcp-migration-bridges-stage2-kinesis-iter-secret";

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
  modifyAckDeadline(
    req: { subscription: string; ackIds: string[]; ackDeadlineSeconds: number },
    options?: unknown,
  ): Promise<unknown>;
  seek?(req: { subscription: string; time?: { seconds: number; nanos: number } }, options?: unknown): Promise<unknown>;
  close?(): Promise<void>;
}

export interface KinesisClientOptions extends BridgeClientOptions {
  readonly projectId?: string;
  readonly awsRegion?: string;
  readonly awsAccountId?: string;
  readonly virtualShardCount?: number;
  readonly maxRecordBytes?: number;
  readonly consumerName?: string;
  readonly iteratorSecret?: Buffer | string;
  readonly pubsub?: PubSub;
  readonly subscriberClient?: PubSubPullLike;
}

export interface PutRecordInput {
  readonly StreamName?: string;
  readonly StreamARN?: string;
  readonly Data: Uint8Array | Buffer | string;
  readonly PartitionKey: string;
  readonly ExplicitHashKey?: string;
}

export interface PutRecordsInput {
  readonly StreamName?: string;
  readonly StreamARN?: string;
  readonly Records: ReadonlyArray<{
    readonly Data: Uint8Array | Buffer | string;
    readonly PartitionKey: string;
    readonly ExplicitHashKey?: string;
  }>;
}

export interface ListShardsInput {
  readonly StreamName?: string;
  readonly StreamARN?: string;
  readonly ExclusiveStartShardId?: string;
  readonly MaxResults?: number;
}

export interface DescribeStreamSummaryInput {
  readonly StreamName?: string;
  readonly StreamARN?: string;
}

export interface GetShardIteratorInput {
  readonly StreamName?: string;
  readonly StreamARN?: string;
  readonly ShardId: string;
  readonly ShardIteratorType:
    | "TRIM_HORIZON"
    | "LATEST"
    | "AT_SEQUENCE_NUMBER"
    | "AFTER_SEQUENCE_NUMBER"
    | "AT_TIMESTAMP";
  readonly StartingSequenceNumber?: string;
  readonly Timestamp?: Date | number;
  readonly ConsumerName?: string;
}

export interface GetRecordsInput {
  readonly ShardIterator: string;
  readonly Limit?: number;
}

export interface SubscribeToShardInput {
  readonly ConsumerARN: string;
  readonly ShardId: string;
  readonly StartingPosition: {
    readonly Type:
      | "TRIM_HORIZON"
      | "LATEST"
      | "AT_SEQUENCE_NUMBER"
      | "AFTER_SEQUENCE_NUMBER"
      | "AT_TIMESTAMP";
    readonly SequenceNumber?: string;
    readonly Timestamp?: Date | number;
  };
  readonly maxBatches?: number;
}

export interface KinesisWireRecord {
  readonly SequenceNumber: string;
  readonly ApproximateArrivalTimestamp: Date;
  readonly Data: Buffer;
  readonly PartitionKey: string;
  readonly EncryptionType: "KMS";
}

export class PutRecordCommand {
  constructor(readonly input: PutRecordInput) {}
}
export class PutRecordsCommand {
  constructor(readonly input: PutRecordsInput) {}
}
export class ListShardsCommand {
  constructor(readonly input: ListShardsInput) {}
}
export class DescribeStreamSummaryCommand {
  constructor(readonly input: DescribeStreamSummaryInput) {}
}
export class GetShardIteratorCommand {
  constructor(readonly input: GetShardIteratorInput) {}
}
export class GetRecordsCommand {
  constructor(readonly input: GetRecordsInput) {}
}
export class SubscribeToShardCommand {
  constructor(readonly input: SubscribeToShardInput) {}
}

export type KinesisCommand =
  | PutRecordCommand
  | PutRecordsCommand
  | ListShardsCommand
  | DescribeStreamSummaryCommand
  | GetShardIteratorCommand
  | GetRecordsCommand
  | SubscribeToShardCommand;

interface LazySubscriberHolder {
  sub?: PubSubPullLike;
}

interface PendingAck {
  readonly subPath: string;
  readonly ackIds: string[];
}

function sanitizeId(name: string): string {
  return name.trim().replace(/[^A-Za-z0-9_.-]/g, "-");
}

function extractStreamName(streamName?: string, streamArn?: string): string {
  if (streamName && streamName.trim()) {
    return streamName.trim();
  }
  if (streamArn) {
    const idx = streamArn.indexOf(":stream/");
    if (idx >= 0) {
      const rest = streamArn.slice(idx + ":stream/".length).split("/", 1)[0]?.trim();
      if (rest) return rest;
    }
  }
  throw new ValidationException("StreamName or StreamARN is required.");
}

function extractConsumerName(consumerArn: string): { streamName: string; consumerName: string } {
  const idx = consumerArn.indexOf("/consumer/");
  if (idx < 0) {
    throw new ValidationException(`Invalid ConsumerARN: ${consumerArn}`);
  }
  const streamPart = consumerArn.slice(0, idx);
  const rest = consumerArn.slice(idx + "/consumer/".length);
  const colon = rest.lastIndexOf(":");
  const consumerName = colon > 0 ? rest.slice(0, colon) : rest;
  return { streamName: extractStreamName(undefined, streamPart), consumerName };
}

function coerceBytes(data: Uint8Array | Buffer | string): Buffer {
  if (Buffer.isBuffer(data)) return data;
  if (data instanceof Uint8Array) return Buffer.from(data);
  if (typeof data === "string") return Buffer.from(data, "utf8");
  throw new ValidationException("Data must be Buffer, Uint8Array, or string.");
}

export class KinesisClient extends BridgeClient<PubSub> {
  readonly opts: KinesisClientOptions;
  private readonly projectId: string;
  private readonly awsRegion: string;
  private readonly awsAccountId: string;
  private readonly virtualShardCount: number;
  private readonly ring: ShardRing;
  private readonly maxRecordBytes: number;
  private readonly consumerName: string;
  private readonly iteratorSecret: Buffer;
  private readonly subscriber?: PubSubPullLike;
  private readonly lazySubHolder: LazySubscriberHolder;
  private readonly pendingAcks: Map<string, PendingAck>;
  private readonly seqState: { seq: number };
  private readonly ownsPubSub: boolean;
  private readonly isClone: boolean;
  private closed = false;

  constructor(
    options: KinesisClientOptions = {},
    sharedState?: {
      pendingAcks?: Map<string, PendingAck>;
      seqState?: { seq: number };
      lazySubHolder?: LazySubscriberHolder;
      isClone?: boolean;
    },
  ) {
    const projectId = options.projectId ?? process.env["GCP_PROJECT_ID"] ?? "gcp-migration-bridges";
    const pubsub = options.pubsub ?? new PubSub({ projectId });
    super(pubsub, {
      schemaMode: options.schemaMode ?? schemaModeFromEnv(),
      ...(options.boundAuditActor !== undefined ? { boundAuditActor: options.boundAuditActor } : {}),
    });

    const { subscriberClient: _subIgnored, ...cleanOpts } = options;
    this.opts = {
      ...cleanOpts,
      ...(this.boundAuditActor !== undefined ? { boundAuditActor: this.boundAuditActor } : {}),
    };
    this.projectId = projectId;
    this.awsRegion = options.awsRegion ?? "us-east-1";
    this.awsAccountId = options.awsAccountId ?? "000000000000";
    this.virtualShardCount = options.virtualShardCount ?? DEFAULT_VIRTUAL_SHARD_COUNT;
    this.ring = new ShardRing(this.virtualShardCount);
    this.maxRecordBytes = options.maxRecordBytes ?? DEFAULT_MAX_RECORD_BYTES;
    this.consumerName = options.consumerName ?? "default";
    this.iteratorSecret = Buffer.isBuffer(options.iteratorSecret)
      ? options.iteratorSecret
      : Buffer.from(options.iteratorSecret ?? DEFAULT_ITERATOR_SECRET, "utf8");
    if (options.subscriberClient !== undefined) {
      this.subscriber = options.subscriberClient;
    }
    this.lazySubHolder = sharedState?.lazySubHolder ?? {};
    this.pendingAcks = sharedState?.pendingAcks ?? new Map<string, PendingAck>();
    this.seqState = sharedState?.seqState ?? { seq: 0 };
    this.isClone = sharedState?.isClone ?? false;
    this.ownsPubSub = !this.isClone && options.pubsub === undefined;
  }

  get shardRing(): ShardRing {
    return this.ring;
  }

  protected override cloneWithActor(actor: Readonly<AuditActor>): this {
    return new KinesisClient(
      {
        ...this.opts,
        projectId: this.projectId,
        awsRegion: this.awsRegion,
        awsAccountId: this.awsAccountId,
        virtualShardCount: this.virtualShardCount,
        maxRecordBytes: this.maxRecordBytes,
        consumerName: this.consumerName,
        iteratorSecret: this.iteratorSecret,
        pubsub: this.native,
        ...(this.subscriber !== undefined ? { subscriberClient: this.subscriber } : {}),
        schemaMode: this.schemaMode,
        boundAuditActor: actor,
      },
      {
        pendingAcks: this.pendingAcks,
        seqState: this.seqState,
        lazySubHolder: this.lazySubHolder,
        isClone: true,
      },
    ) as this;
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
    const { pubsub: _ps, subscriberClient: _sub, iteratorSecret: _sec, ...safeOpts } = this.opts;
    return {
      projectId: this.projectId,
      awsRegion: this.awsRegion,
      awsAccountId: this.awsAccountId,
      virtualShardCount: this.virtualShardCount,
      schemaMode: this.schemaMode,
      ...(this.boundAuditActor !== undefined
        ? { boundAuditActor: this.boundAuditActor.toJSON() }
        : {}),
      opts: safeOpts,
    };
  }

  private getSubscriberClient(): PubSubPullLike {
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

  private topicShortName(streamName: string): string {
    return `kin-${sanitizeId(streamName)}`;
  }

  private subscriptionPath(streamName: string, consumerName: string, shardIdStr: string): string {
    const idx = parseShardIndex(shardIdStr);
    if (idx === null) {
      throw new InvalidArgumentException(`Invalid ShardId: ${shardIdStr}`);
    }
    return `projects/${this.projectId}/subscriptions/kin-${sanitizeId(streamName)}-${sanitizeId(consumerName)}-shard-${String(idx).padStart(12, "0")}`;
  }

  private streamArn(streamName: string): string {
    return `arn:aws:kinesis:${this.awsRegion}:${this.awsAccountId}:stream/${streamName}`;
  }

  private nextSequence(shardIdx: number): string {
    this.seqState.seq += 1;
    return formatSequenceNumber(shardIdx, Date.now(), this.seqState.seq);
  }

  private stampActor(attrs: Record<string, string>, op: string): Record<string, string> {
    const actor = this.effectiveAuditActor();
    if (actor?.actor) {
      return injectPubSubAuditAttributes(attrs, actor.actor);
    }
    const headers = this.buildAuditHeaders({ srcOp: `kinesis.${op}` });
    return { ...attrs, ...headers.pubsubAttributes };
  }

  private sealIterator(payload: Record<string, unknown>): string {
    const body = {
      ...payload,
      v: 1,
      exp: Math.floor(Date.now() / 1000) + ITERATOR_TTL_SECONDS,
    };
    const raw = Buffer.from(JSON.stringify(body), "utf8");
    const sig = createHmac("sha256", this.iteratorSecret).update(raw).digest();
    return `${raw.toString("base64url")}.${sig.toString("base64url")}`;
  }

  private unsealIterator(token: string): Record<string, unknown> {
    const parts = token.split(".");
    if (parts.length !== 2 || !parts[0] || !parts[1]) {
      throw new InvalidArgumentException("Invalid ShardIterator format.");
    }
    const raw = Buffer.from(parts[0], "base64url");
    const sig = Buffer.from(parts[1], "base64url");
    const expected = createHmac("sha256", this.iteratorSecret).update(raw).digest();
    if (sig.length !== expected.length || !timingSafeEqual(sig, expected)) {
      throw new InvalidArgumentException("Invalid ShardIterator signature.");
    }
    let doc: Record<string, unknown>;
    try {
      doc = JSON.parse(raw.toString("utf8")) as Record<string, unknown>;
    } catch {
      throw new InvalidArgumentException("Malformed ShardIterator payload.");
    }
    if (doc["v"] !== 1) {
      throw new InvalidArgumentException("Unsupported ShardIterator version.");
    }
    if (Date.now() / 1000 > Number(doc["exp"] ?? 0)) {
      throw new ExpiredIteratorException("ShardIterator has expired.");
    }
    return doc;
  }

  private validateAndPrepare(
    partitionKey: string,
    raw: Buffer,
    explicitHashKey?: string,
  ): Array<{ shardIdx: number; shardId: string; partitionKey: string; explicitHashKey: string; data: Buffer }> {
    if (!partitionKey || partitionKey.length > 256) {
      throw new ValidationException("PartitionKey must be between 1 and 256 characters.");
    }
    if (raw.length + Buffer.byteLength(partitionKey, "utf8") > this.maxRecordBytes) {
      throw new ValidationException(`Record size exceeds maximum ${this.maxRecordBytes} bytes.`);
    }
    if (explicitHashKey) {
      try {
        this.ring.route(partitionKey, explicitHashKey);
      } catch (err) {
        throw new InvalidArgumentException(err instanceof Error ? err.message : String(err));
      }
    }
    if (isKplAggregated(raw)) {
      const inner = deaggregateKpl(raw);
      if (this.schemaMode === SchemaMode.BILINGUAL_NATIVE) {
        return inner.map((rec) => {
          if (!rec.partitionKey || rec.partitionKey.length > 256) {
            throw new ValidationException("Inner KPL PartitionKey invalid.");
          }
          if (rec.data.length + Buffer.byteLength(rec.partitionKey, "utf8") > this.maxRecordBytes) {
            throw new ValidationException("Inner KPL record exceeds maximum size.");
          }
          const ehk = rec.explicitHashKey ?? explicitHashKey ?? "";
          const routed = this.ring.route(rec.partitionKey, ehk || undefined);
          return {
            shardIdx: routed.shardIdx,
            shardId: routed.shardId,
            partitionKey: rec.partitionKey,
            explicitHashKey: ehk,
            data: rec.data,
          };
        });
      }
    }
    const routed = this.ring.route(partitionKey, explicitHashKey);
    return [
      {
        shardIdx: routed.shardIdx,
        shardId: routed.shardId,
        partitionKey,
        explicitHashKey: explicitHashKey ?? "",
        data: raw,
      },
    ];
  }

  async send(command: PutRecordCommand): Promise<{ ShardId: string; SequenceNumber: string; EncryptionType: "KMS" }>;
  async send(command: PutRecordsCommand): Promise<{
    FailedRecordCount: number;
    Records: Array<{ ShardId?: string; SequenceNumber?: string; ErrorCode?: string; ErrorMessage?: string }>;
    EncryptionType: "KMS";
  }>;
  async send(command: ListShardsCommand): Promise<{ Shards: ShardDescriptor[] }>;
  async send(command: DescribeStreamSummaryCommand): Promise<{
    StreamDescriptionSummary: {
      StreamName: string;
      StreamARN: string;
      StreamStatus: "ACTIVE";
      RetentionPeriodHours: number;
      OpenShardCount: number;
      EncryptionType: "KMS";
    };
  }>;
  async send(command: GetShardIteratorCommand): Promise<{ ShardIterator: string }>;
  async send(command: GetRecordsCommand): Promise<{
    Records: KinesisWireRecord[];
    NextShardIterator: string;
    MillisBehindLatest: number;
  }>;
  async send(command: SubscribeToShardCommand): Promise<{
    EventStream: AsyncIterable<{ SubscribeToShardEvent: { Records: KinesisWireRecord[]; ContinuationSequenceNumber: string; MillisBehindLatest: number } }>;
  }>;
  async send(command: KinesisCommand): Promise<unknown> {
    if (command instanceof PutRecordCommand) return this.putRecord(command.input);
    if (command instanceof PutRecordsCommand) return this.putRecords(command.input);
    if (command instanceof ListShardsCommand) return this.listShards(command.input);
    if (command instanceof DescribeStreamSummaryCommand) return this.describeStreamSummary(command.input);
    if (command instanceof GetShardIteratorCommand) return this.getShardIterator(command.input);
    if (command instanceof GetRecordsCommand) return this.getRecords(command.input);
    if (command instanceof SubscribeToShardCommand) return { EventStream: this.subscribeToShard(command.input) };
    throw new ValidationException("Unsupported Kinesis command.");
  }

  async listShards(input: ListShardsInput): Promise<{ Shards: ShardDescriptor[] }> {
    extractStreamName(input.StreamName, input.StreamARN);
    let shards = this.ring.shards();
    if (input.ExclusiveStartShardId) {
      const startId = input.ExclusiveStartShardId;
      shards = shards.filter((s) => s.ShardId > startId);
    }
    if (input.MaxResults && input.MaxResults > 0) {
      shards = shards.slice(0, input.MaxResults);
    }
    return { Shards: shards };
  }

  async describeStreamSummary(input: DescribeStreamSummaryInput) {
    const name = extractStreamName(input.StreamName, input.StreamARN);
    return {
      StreamDescriptionSummary: {
        StreamName: name,
        StreamARN: this.streamArn(name),
        StreamStatus: "ACTIVE" as const,
        RetentionPeriodHours: 24,
        OpenShardCount: this.virtualShardCount,
        EncryptionType: "KMS" as const,
      },
    };
  }

  async putRecord(input: PutRecordInput): Promise<{ ShardId: string; SequenceNumber: string; EncryptionType: "KMS" }> {
    const name = extractStreamName(input.StreamName, input.StreamARN);
    const raw = coerceBytes(input.Data);
    const prepared = this.validateAndPrepare(input.PartitionKey, raw, input.ExplicitHashKey);
    const headers = this.buildAuditHeaders({ srcOp: "kinesis.PutRecord" });
    const grpcHeaders = headers.toGRPCMetadata(false);
    const topic = this.native.topic(
      this.topicShortName(name),
      Object.keys(grpcHeaders).length > 0
        ? { messageOrdering: true, gaxOpts: { otherArgs: { headers: grpcHeaders } } }
        : { messageOrdering: true },
    );

    let firstShard = "";
    let firstSeq = "";
    try {
      for (let i = 0; i < prepared.length; i++) {
        const rec = prepared[i]!;
        const seq = this.nextSequence(rec.shardIdx);
        const attrs = this.stampActor(
          {
            _kin_shard: rec.shardId,
            _kin_seq: seq,
            ...(rec.explicitHashKey ? { _kin_ehk: rec.explicitHashKey } : {}),
          },
          "PutRecord",
        );
        await topic.publishMessage({
          data: rec.data,
          attributes: attrs,
          orderingKey: rec.partitionKey,
        });
        if (i === 0) {
          firstShard = rec.shardId;
          firstSeq = seq;
        }
      }
      return { ShardId: firstShard, SequenceNumber: firstSeq, EncryptionType: "KMS" };
    } catch (err) {
      throw mapPubSubError(err);
    }
  }

  async putRecords(input: PutRecordsInput): Promise<{
    FailedRecordCount: number;
    Records: Array<{ ShardId?: string; SequenceNumber?: string; ErrorCode?: string; ErrorMessage?: string }>;
    EncryptionType: "KMS";
  }> {
    const name = extractStreamName(input.StreamName, input.StreamARN);
    if (input.Records.length === 0 || input.Records.length > MAX_BATCH_RECORDS) {
      throw new ValidationException(`PutRecords requires 1..${MAX_BATCH_RECORDS} records.`);
    }
    let totalBytes = 0;
    const preparedEntries = input.Records.map((entry) => {
      const raw = coerceBytes(entry.Data);
      totalBytes += raw.length + Buffer.byteLength(entry.PartitionKey, "utf8");
      return this.validateAndPrepare(entry.PartitionKey, raw, entry.ExplicitHashKey);
    });
    if (totalBytes > MAX_BATCH_BYTES) {
      throw new InvalidArgumentException("PutRecords total batch size exceeds 5 MiB limit.");
    }

    const headers = this.buildAuditHeaders({ srcOp: "kinesis.PutRecords" });
    const grpcHeaders = headers.toGRPCMetadata(false);
    const topic = this.native.topic(
      this.topicShortName(name),
      Object.keys(grpcHeaders).length > 0
        ? { messageOrdering: true, gaxOpts: { otherArgs: { headers: grpcHeaders } } }
        : { messageOrdering: true },
    );

    const results: Array<{ ShardId?: string; SequenceNumber?: string; ErrorCode?: string; ErrorMessage?: string }> = [];
    let failedCount = 0;
    for (const preps of preparedEntries) {
      try {
        let firstShard = "";
        let firstSeq = "";
        for (let i = 0; i < preps.length; i++) {
          const rec = preps[i]!;
          const seq = this.nextSequence(rec.shardIdx);
          const attrs = this.stampActor(
            {
              _kin_shard: rec.shardId,
              _kin_seq: seq,
              ...(rec.explicitHashKey ? { _kin_ehk: rec.explicitHashKey } : {}),
            },
            "PutRecords",
          );
          await topic.publishMessage({
            data: rec.data,
            attributes: attrs,
            orderingKey: rec.partitionKey,
          });
          if (i === 0) {
            firstShard = rec.shardId;
            firstSeq = seq;
          }
        }
        results.push({ ShardId: firstShard, SequenceNumber: firstSeq });
      } catch (err) {
        const mapped = mapPubSubError(err);
        failedCount += 1;
        results.push({ ErrorCode: mapped.code, ErrorMessage: mapped.message });
      }
    }
    return { FailedRecordCount: failedCount, Records: results, EncryptionType: "KMS" };
  }

  async getShardIterator(input: GetShardIteratorInput): Promise<{ ShardIterator: string }> {
    const name = extractStreamName(input.StreamName, input.StreamARN);
    const shIdx = parseShardIndex(input.ShardId);
    if (shIdx === null || shIdx >= this.virtualShardCount) {
      throw new InvalidArgumentException(`Invalid ShardId: ${input.ShardId}`);
    }
    const cname = input.ConsumerName ?? this.consumerName;
    const subPath = this.subscriptionPath(name, cname, input.ShardId);
    const subClient = this.getSubscriberClient();
    const headers = this.buildAuditHeaders({ srcOp: "kinesis.GetShardIterator" });
    const grpcOpts = { otherArgs: { headers: headers.toGRPCMetadata(false) } };

    let seekMs: number | undefined;
    if (input.ShardIteratorType === "LATEST") {
      seekMs = Date.now();
    } else if (input.ShardIteratorType === "TRIM_HORIZON") {
      seekMs = Date.now() - 24 * 3600 * 1000;
    } else if (input.ShardIteratorType === "AT_TIMESTAMP") {
      if (input.Timestamp === undefined) {
        throw new InvalidArgumentException("Timestamp is required for AT_TIMESTAMP.");
      }
      seekMs = input.Timestamp instanceof Date ? input.Timestamp.getTime() : input.Timestamp * 1000;
    } else {
      if (!input.StartingSequenceNumber || !/^\d+$/.test(input.StartingSequenceNumber)) {
        throw new InvalidArgumentException("StartingSequenceNumber must be numeric.");
      }
      const parsed = parseSequenceNumber(input.StartingSequenceNumber);
      if (parsed && parsed.publishEpochMs > 0) {
        seekMs = parsed.publishEpochMs - 1000;
      }
    }

    if (seekMs !== undefined && subClient.seek) {
      try {
        await subClient.seek(
          {
            subscription: subPath,
            time: { seconds: Math.floor(seekMs / 1000), nanos: Math.floor((seekMs % 1000) * 1e6) },
          },
          grpcOpts,
        );
      } catch {
        // Seek optional on emulator/test doubles
      }
    }

    return {
      ShardIterator: this.sealIterator({
        s: name,
        sh: input.ShardId,
        c: cname,
        t: input.ShardIteratorType,
        seq: input.StartingSequenceNumber ?? "",
        ts: seekMs ?? 0,
        ack: "",
      }),
    };
  }

  async getRecords(input: GetRecordsInput): Promise<{
    Records: KinesisWireRecord[];
    NextShardIterator: string;
    MillisBehindLatest: number;
  }> {
    const limit = input.Limit ?? 100;
    if (limit < 1 || limit > 10_000) {
      throw new InvalidArgumentException("Limit must be between 1 and 10000.");
    }
    const tok = this.unsealIterator(input.ShardIterator);
    const streamName = String(tok["s"]);
    const shardIdStr = String(tok["sh"]);
    const cname = String(tok["c"] ?? this.consumerName);
    const subPath = this.subscriptionPath(streamName, cname, shardIdStr);
    const subClient = this.getSubscriberClient();
    const headers = this.buildAuditHeaders({ srcOp: "kinesis.GetRecords" });
    const grpcOpts = { otherArgs: { headers: headers.toGRPCMetadata(false) } };

    const prevBatch = String(tok["ack"] ?? "");
    if (prevBatch) {
      const entry = this.pendingAcks.get(prevBatch);
      this.pendingAcks.delete(prevBatch);
      if (entry && entry.ackIds.length > 0) {
        try {
          await subClient.acknowledge({ subscription: entry.subPath, ackIds: entry.ackIds }, grpcOpts);
        } catch (err) {
          throw mapPubSubError(err);
        }
      }
    }

    let received: NonNullable<Awaited<ReturnType<PubSubPullLike["pull"]>>[0]["receivedMessages"]> = [];
    try {
      const [resp] = await subClient.pull(
        { subscription: subPath, maxMessages: limit, returnImmediately: true },
        grpcOpts,
      );
      received = resp.receivedMessages ?? [];
    } catch (err) {
      if ((err as { code?: number })?.code === 4) {
        received = [];
      } else {
        throw mapPubSubError(err);
      }
    }

    const itType = String(tok["t"] ?? "TRIM_HORIZON");
    let lastSeq = String(tok["seq"] ?? "");
    const records: KinesisWireRecord[] = [];
    const ackIds: string[] = [];

    for (const rm of received) {
      const msg = rm.message;
      if (!msg) continue;
      const attrs = msg.attributes ?? {};
      const seq = attrs["_kin_seq"] ?? msg.messageId ?? "";
      if (itType === "AT_SEQUENCE_NUMBER" && lastSeq && seq < lastSeq) continue;
      if (itType === "AFTER_SEQUENCE_NUMBER" && lastSeq && seq <= lastSeq) continue;
      const dataBuf = Buffer.isBuffer(msg.data)
        ? msg.data
        : msg.data instanceof Uint8Array
          ? Buffer.from(msg.data)
          : Buffer.from(msg.data ?? "", "utf8");
      records.push({
        SequenceNumber: seq,
        ApproximateArrivalTimestamp: new Date(),
        Data: dataBuf,
        PartitionKey: msg.orderingKey ?? "",
        EncryptionType: "KMS",
      });
      if (rm.ackId) ackIds.push(rm.ackId);
      lastSeq = seq;
    }

    let nextAck = "";
    if (ackIds.length > 0) {
      try {
        await subClient.modifyAckDeadline(
          { subscription: subPath, ackIds, ackDeadlineSeconds: 60 },
          grpcOpts,
        );
      } catch {
        // best effort lease extension
      }
      nextAck = randomUUID();
      this.pendingAcks.set(nextAck, { subPath, ackIds });
    }

    return {
      Records: records,
      NextShardIterator: this.sealIterator({
        s: streamName,
        sh: shardIdStr,
        c: cname,
        t: records.length > 0 ? "AFTER_SEQUENCE_NUMBER" : itType,
        seq: lastSeq,
        ts: tok["ts"] ?? 0,
        ack: nextAck,
      }),
      MillisBehindLatest: 0,
    };
  }

  async *subscribeToShard(input: SubscribeToShardInput) {
    const { streamName, consumerName } = extractConsumerName(input.ConsumerARN);
    const itResp = await this.getShardIterator({
      StreamName: streamName,
      ShardId: input.ShardId,
      ShardIteratorType: input.StartingPosition.Type,
      ...(input.StartingPosition.SequenceNumber !== undefined
        ? { StartingSequenceNumber: input.StartingPosition.SequenceNumber }
        : {}),
      ...(input.StartingPosition.Timestamp !== undefined
        ? { Timestamp: input.StartingPosition.Timestamp }
        : {}),
      ConsumerName: consumerName,
    });
    let iterator = itResp.ShardIterator;
    const batches = input.maxBatches ?? 1;
    for (let i = 0; i < batches; i++) {
      const batch = await this.getRecords({ ShardIterator: iterator, Limit: 100 });
      iterator = batch.NextShardIterator;
      const contSeq =
        batch.Records.length > 0
          ? batch.Records[batch.Records.length - 1]!.SequenceNumber
          : (input.StartingPosition.SequenceNumber ?? "0");
      yield {
        SubscribeToShardEvent: {
          Records: batch.Records,
          ContinuationSequenceNumber: contSeq,
          MillisBehindLatest: batch.MillisBehindLatest,
        },
      };
    }
  }
}

export { KinesisClient as KinesisBridgeClient };
