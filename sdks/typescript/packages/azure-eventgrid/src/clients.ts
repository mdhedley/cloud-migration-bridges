import { randomUUID } from "node:crypto";
import {
  type AuditActor,
  BridgeClient,
  type BridgeClientOptions,
  SchemaMode,
  injectPubSubAuditAttributes,
  schemaModeFromEnv,
} from "@gcp-migration-bridges/core";
import { v1 as eventarcPublishingV1 } from "@google-cloud/eventarc-publishing";
import { PubSub, v1 } from "@google-cloud/pubsub";
import {
  PayloadTooLargeException,
  ResourceNotFoundException,
  TokenLostException,
  ValidationException,
  mapGcpError,
} from "./errors.js";

export const MAX_EVENT_BYTES = 1_048_576;
export const MAX_LOCK_TOKENS_PER_OP = 100;
export const MAX_PUBSUB_ACK_DEADLINE_SECONDS = 600;
export const DEFAULT_LOCK_DURATION_SECONDS = 60;

export interface EventGridEventInput {
  readonly id?: string;
  readonly topic?: string;
  readonly subject: string;
  readonly eventType: string;
  readonly eventTime?: string | Date;
  readonly data: unknown;
  readonly dataVersion: string;
  readonly metadataVersion?: string;
}

export interface CloudEventInput {
  readonly specversion?: "1.0";
  readonly id?: string;
  readonly source: string;
  readonly type: string;
  readonly subject?: string;
  readonly time?: string | Date;
  readonly datacontenttype?: string;
  readonly dataschema?: string;
  readonly data?: unknown;
  readonly [extension: string]: unknown;
}

export interface BrokerProperties {
  readonly lockToken: string;
  readonly deliveryCount: number;
}

export interface ReceiveEventDetail {
  readonly brokerProperties: BrokerProperties;
  readonly event: CloudEventInput;
}

export interface ReceiveCloudEventsResult {
  readonly value: readonly ReceiveEventDetail[];
}

export interface FailedLockToken {
  readonly lockToken: string;
  readonly error: {
    readonly code: string;
    readonly message: string;
  };
}

export interface SettlementResult {
  readonly succeededLockTokens: readonly string[];
  readonly failedLockTokens: readonly FailedLockToken[];
}

export interface EventarcPublishLike {
  publish(
    request: { messageBus: string; jsonMessage?: string },
    options?: { otherArgs?: { headers?: Record<string, string> } },
  ): Promise<unknown>;
  close?(): Promise<void>;
}

export interface EventGridPublisherClientOptions extends BridgeClientOptions {
  readonly projectId?: string;
  readonly location?: string;
  readonly topicName?: string;
  readonly messageBus?: string;
  readonly maxEventBytes?: number;
  readonly eventarcClient?: EventarcPublishLike;
}

export interface EventGridNamespaceClientOptions extends BridgeClientOptions {
  readonly projectId?: string;
  readonly topicName?: string;
  readonly pubsubTopic?: string;
  readonly dlqTopic?: string;
  readonly maxEventBytes?: number;
  readonly pubsub?: PubSub;
  readonly subscriberClient?: PubSubPullLike;
}

function sanitizeId(name: string): string {
  return name
    .trim()
    .toLowerCase()
    .replaceAll(/[._/$:]/g, "-")
    .replace(/^-+|-+$/g, "");
}

function extractDomainTopic(rawTopic?: string): string {
  const t = (rawTopic ?? "").trim();
  if (!t) return "";
  const lower = t.toLowerCase();
  const idx = lower.lastIndexOf("/topics/");
  if (idx >= 0) {
    const rest = t.slice(idx + "/topics/".length).replace(/^\/+|\/+$/g, "");
    if (rest) return rest;
  }
  return t.replace(/^\/+|\/+$/g, "");
}

function toIsoTime(t?: string | Date): string {
  if (t instanceof Date) return t.toISOString();
  if (typeof t === "string" && t.trim()) return t.trim();
  return new Date().toISOString();
}

function isCloudEventInput(ev: EventGridEventInput | CloudEventInput): ev is CloudEventInput {
  return "source" in ev || "type" in ev || "specversion" in ev;
}

function normalizeEvent(
  ev: EventGridEventInput | CloudEventInput,
  defaultSource: string,
  schemaMode: SchemaMode,
  actor?: string,
): Record<string, unknown> {
  if (isCloudEventInput(ev)) {
    const spec = ev.specversion ?? "1.0";
    if (spec !== "1.0" || !ev.source || !ev.type) {
      throw new ValidationException("CloudEvent requires specversion='1.0', source, and type.");
    }
    const out: Record<string, unknown> = {
      ...ev,
      specversion: "1.0",
      id: ev.id || randomUUID(),
      time: toIsoTime(ev.time),
      datacontenttype: ev.datacontenttype ?? "application/json",
    };
    if (actor && out["actorsubject"] === undefined) {
      out["actorsubject"] = actor;
    }
    return out;
  }

  if (!ev.eventType || !ev.subject || !ev.dataVersion) {
    throw new ValidationException("EventGridEvent requires eventType, subject, and dataVersion.");
  }
  const id = ev.id || randomUUID();
  const eventTime = toIsoTime(ev.eventTime);
  const domainTopic = extractDomainTopic(ev.topic);
  const src = domainTopic ? `${defaultSource}/topics/${domainTopic}` : defaultSource;
  const dataPayload =
    schemaMode === SchemaMode.STRICT_ENVELOPE
      ? {
          schema: "gcp-bridge.eventgrid.v1",
          format: "EventGridEvent",
          raw: {
            id,
            topic: ev.topic,
            subject: ev.subject,
            eventType: ev.eventType,
            eventTime,
            data: ev.data,
            dataVersion: ev.dataVersion,
          },
        }
      : ev.data;

  const out: Record<string, unknown> = {
    specversion: "1.0",
    id,
    source: src,
    type: ev.eventType,
    subject: ev.subject,
    time: eventTime,
    datacontenttype: "application/json",
    egdataversion: ev.dataVersion,
    data: dataPayload,
  };
  if (domainTopic) out["egdomaintopic"] = domainTopic;
  if (actor) out["actorsubject"] = actor;
  return out;
}

function encodeEgV1Token(subPath: string, ackId: string): string {
  const payload = `${subPath}\0${ackId}\0${randomUUID()}`;
  return `EgV1.${Buffer.from(payload, "utf8").toString("base64url")}`;
}

export class EventGridPublisherClient extends BridgeClient<EventarcPublishLike> {
  readonly opts: EventGridPublisherClientOptions;
  private readonly projectId: string;
  private readonly location: string;
  private readonly topicName: string;
  private readonly messageBus: string;
  private readonly maxEventBytes: number;
  private readonly ownsEventarc: boolean;
  private readonly isClone: boolean;
  private closed = false;

  constructor(
    options: EventGridPublisherClientOptions = {},
    internalFlags?: { isClone?: boolean },
  ) {
    const native: EventarcPublishLike =
      options.eventarcClient ??
      (new eventarcPublishingV1.PublisherClient() as unknown as EventarcPublishLike);
    super(native, {
      schemaMode: options.schemaMode ?? schemaModeFromEnv(),
      ...(options.boundAuditActor !== undefined ? { boundAuditActor: options.boundAuditActor } : {}),
    });
    // Store sanitized opts with redacted this.boundAuditActor so JSON.stringify / util.inspect never leak oidcToken.
    this.opts = {
      ...options,
      ...(this.boundAuditActor !== undefined ? { boundAuditActor: this.boundAuditActor } : {}),
    };
    this.projectId = options.projectId ?? "gcp-migration-bridges";
    this.location = options.location ?? "us-central1";
    this.topicName = options.topicName ?? "orders-topic";
    this.messageBus = options.messageBus ?? `eg-${sanitizeId(this.topicName)}`;
    this.maxEventBytes = options.maxEventBytes ?? MAX_EVENT_BYTES;
    this.isClone = internalFlags?.isClone ?? false;
    this.ownsEventarc = !this.isClone && options.eventarcClient === undefined;
  }

  get messageBusPath(): string {
    return `projects/${this.projectId}/locations/${this.location}/messageBuses/${this.messageBus}`;
  }

  protected override cloneWithActor(actor: Readonly<AuditActor>): this {
    return new EventGridPublisherClient(
      {
        ...this.opts,
        projectId: this.projectId,
        location: this.location,
        topicName: this.topicName,
        messageBus: this.messageBus,
        maxEventBytes: this.maxEventBytes,
        eventarcClient: this.native,
        schemaMode: this.schemaMode,
        boundAuditActor: actor,
      },
      { isClone: true },
    ) as this;
  }

  async close(): Promise<void> {
    if (this.isClone || this.closed) return;
    this.closed = true;
    if (this.ownsEventarc && typeof this.native.close === "function") {
      await this.native.close();
    }
  }

  toJSON(): Record<string, unknown> {
    const { eventarcClient: _ea, ...safeOpts } = this.opts;
    return {
      projectId: this.projectId,
      location: this.location,
      topicName: this.topicName,
      messageBus: this.messageBus,
      schemaMode: this.schemaMode,
      ...(this.boundAuditActor !== undefined
        ? { boundAuditActor: this.boundAuditActor.toJSON() }
        : {}),
      opts: safeOpts,
    };
  }

  async send(
    events: EventGridEventInput | CloudEventInput | ReadonlyArray<EventGridEventInput | CloudEventInput>,
  ): Promise<void> {
    const batch = Array.isArray(events) ? events : [events];
    if (batch.length === 0) {
      throw new ValidationException("Events batch must not be empty.");
    }
    const headers = this.buildAuditHeaders({ srcOp: "eventgrid.Publish" });
    const actor = this.effectiveAuditActor();
    const actorLabel = actor?.actor || undefined;

    const normalized = batch.map((ev) =>
      normalizeEvent(ev, `/topics/${this.topicName}`, this.schemaMode, actorLabel),
    );
    const totalBytes = Buffer.byteLength(JSON.stringify(normalized), "utf8");
    if (totalBytes > this.maxEventBytes) {
      throw new PayloadTooLargeException(
        `Event batch size ${totalBytes} exceeds ${this.maxEventBytes} bytes.`,
      );
    }

    const grpcHeaders = headers.toGRPCMetadata(false);
    try {
      for (const ce of normalized) {
        await this.native.publish(
          {
            messageBus: this.messageBusPath,
            jsonMessage: JSON.stringify(ce),
          },
          { otherArgs: { headers: grpcHeaders } },
        );
      }
    } catch (err) {
      throw mapGcpError(err);
    }
  }
}

interface LockEntry {
  ackId: string;
  subPath: string;
  event: Record<string, unknown>;
  attributes: Record<string, string>;
}

export interface PubSubPullLike {
  pull(
    request: { subscription: string; maxMessages: number },
    options?: unknown,
  ): Promise<
    [
      {
        receivedMessages?: Array<{
          ackId?: string | null;
          deliveryAttempt?: number | null;
          message?: {
            messageId?: string | null;
            data?: Uint8Array | Buffer | string | null;
            attributes?: Record<string, string> | null;
          } | null;
        }> | null;
      },
    ]
  >;
  acknowledge(request: { subscription: string; ackIds: string[] }, options?: unknown): Promise<unknown>;
  modifyAckDeadline(
    request: { subscription: string; ackIds: string[]; ackDeadlineSeconds: number },
    options?: unknown,
  ): Promise<unknown>;
  close?(): Promise<void>;
}

interface LazySubscriberHolder {
  sub?: PubSubPullLike;
}

export class EventGridNamespaceClient extends BridgeClient<{
  pubsub: PubSub;
  subscriber?: PubSubPullLike;
}> {
  readonly opts: EventGridNamespaceClientOptions;
  private readonly projectId: string;
  private readonly topicName: string;
  private readonly pubsubTopic: string;
  private readonly dlqTopic?: string;
  private readonly maxEventBytes: number;
  private readonly locks: Map<string, LockEntry>;
  private readonly subscriber?: PubSubPullLike;
  private readonly lazySubHolder: LazySubscriberHolder;
  private readonly ownsPubSub: boolean;
  private readonly isClone: boolean;
  private closed = false;

  constructor(
    options: EventGridNamespaceClientOptions = {},
    sharedLocks?: Map<string, LockEntry>,
    internalFlags?: { isClone?: boolean; lazySubHolder?: LazySubscriberHolder },
  ) {
    const projectId = options.projectId ?? "gcp-migration-bridges";
    const pubsub = options.pubsub ?? new PubSub({ projectId });
    super(
      options.subscriberClient ? { pubsub, subscriber: options.subscriberClient } : { pubsub },
      {
        schemaMode: options.schemaMode ?? schemaModeFromEnv(),
        ...(options.boundAuditActor !== undefined ? { boundAuditActor: options.boundAuditActor } : {}),
      },
    );
    const { subscriberClient: _subIgnored, ...cleanOpts } = options;
    this.opts = {
      ...cleanOpts,
      ...(this.boundAuditActor !== undefined ? { boundAuditActor: this.boundAuditActor } : {}),
    };
    this.projectId = projectId;
    this.topicName = options.topicName ?? "orders-ns";
    this.pubsubTopic = options.pubsubTopic ?? `eg-${sanitizeId(this.topicName)}`;
    if (options.dlqTopic !== undefined) {
      this.dlqTopic = options.dlqTopic;
    }
    this.maxEventBytes = options.maxEventBytes ?? MAX_EVENT_BYTES;
    this.locks = sharedLocks ?? new Map<string, LockEntry>();
    if (options.subscriberClient !== undefined) {
      this.subscriber = options.subscriberClient;
    }
    this.lazySubHolder = internalFlags?.lazySubHolder ?? {};
    this.isClone = internalFlags?.isClone ?? false;
    this.ownsPubSub = !this.isClone && options.pubsub === undefined;
  }

  protected override cloneWithActor(actor: Readonly<AuditActor>): this {
    return new EventGridNamespaceClient(
      {
        ...this.opts,
        projectId: this.projectId,
        topicName: this.topicName,
        pubsubTopic: this.pubsubTopic,
        ...(this.dlqTopic !== undefined ? { dlqTopic: this.dlqTopic } : {}),
        maxEventBytes: this.maxEventBytes,
        pubsub: this.native.pubsub,
        ...(this.subscriber !== undefined ? { subscriberClient: this.subscriber } : {}),
        schemaMode: this.schemaMode,
        boundAuditActor: actor,
      },
      this.locks,
      { isClone: true, lazySubHolder: this.lazySubHolder },
    ) as this;
  }

  async close(): Promise<void> {
    if (this.isClone || this.closed) return;
    this.closed = true;
    if (this.ownsPubSub) {
      await this.native.pubsub.close();
    }
    const sub = this.lazySubHolder.sub;
    this.lazySubHolder.sub = undefined;
    if (sub?.close) {
      await sub.close();
    }
  }

  toJSON(): Record<string, unknown> {
    const { pubsub: _ps, subscriberClient: _sub, ...safeOpts } = this.opts;
    return {
      projectId: this.projectId,
      topicName: this.topicName,
      pubsubTopic: this.pubsubTopic,
      ...(this.dlqTopic !== undefined ? { dlqTopic: this.dlqTopic } : {}),
      schemaMode: this.schemaMode,
      ...(this.boundAuditActor !== undefined
        ? { boundAuditActor: this.boundAuditActor.toJSON() }
        : {}),
      opts: safeOpts,
    };
  }

  async publishCloudEvents(
    topicName: string,
    events: CloudEventInput | ReadonlyArray<CloudEventInput>,
  ): Promise<string[]> {
    const batch = Array.isArray(events) ? events : [events];
    if (batch.length === 0) {
      throw new ValidationException("Events batch must not be empty.");
    }
    const headers = this.buildAuditHeaders({ srcOp: "eventgrid.PublishNamespaceEvents" });
    const actor = this.effectiveAuditActor();
    const actorLabel = actor?.actor || undefined;
    const normalized = batch.map((ev) =>
      normalizeEvent(ev, `/topics/${topicName}`, this.schemaMode, actorLabel),
    );
    const totalBytes = Buffer.byteLength(JSON.stringify(normalized), "utf8");
    if (totalBytes > this.maxEventBytes) {
      throw new PayloadTooLargeException(
        `Event batch size ${totalBytes} exceeds ${this.maxEventBytes} bytes.`,
      );
    }

    const topicShort = topicName === this.topicName ? this.pubsubTopic : `eg-${sanitizeId(topicName)}`;
    const grpcHeaders = headers.toGRPCMetadata(false);
    const topic = this.native.pubsub.topic(
      topicShort,
      Object.keys(grpcHeaders).length > 0 ? { gaxOpts: { otherArgs: { headers: grpcHeaders } } } : undefined,
    );
    const ids: string[] = [];
    try {
      for (const ce of normalized) {
        let attrs: Record<string, string> = {
          "ce-specversion": "1.0",
          "ce-id": String(ce["id"]),
          "ce-source": String(ce["source"]),
          "ce-type": String(ce["type"]),
        };
        if (ce["subject"]) attrs["ce-subject"] = String(ce["subject"]);
        if (ce["egdomaintopic"]) attrs["egdomaintopic"] = String(ce["egdomaintopic"]);
        if (actorLabel) {
          attrs = injectPubSubAuditAttributes(attrs, actorLabel);
        } else if (Object.keys(headers.pubsubAttributes).length > 0) {
          attrs = { ...attrs, ...headers.pubsubAttributes };
        }
        const mid = await topic.publishMessage({
          data: Buffer.from(JSON.stringify(ce), "utf8"),
          attributes: attrs,
        });
        ids.push(mid);
      }
      return ids;
    } catch (err) {
      throw mapGcpError(err);
    }
  }

  async receiveCloudEvents(
    topicName: string,
    subscriptionName: string,
    options: { maxEvents?: number } = {},
  ): Promise<ReceiveCloudEventsResult> {
    const maxEvents = options.maxEvents ?? 1;
    if (maxEvents < 1 || maxEvents > 100) {
      throw new ValidationException("maxEvents must be between 1 and 100.");
    }
    const subShort = `eg-${sanitizeId(topicName)}--${sanitizeId(subscriptionName)}`;
    const subPath = `projects/${this.projectId}/subscriptions/${subShort}`;
    const subClient = this.getSubscriberClient();
    const headers = this.buildAuditHeaders({ srcOp: "eventgrid.ReceiveCloudEvents" });

    try {
      const [resp] = await subClient.pull(
        { subscription: subPath, maxMessages: maxEvents },
        { otherArgs: { headers: headers.toGRPCMetadata(false) } },
      );
      const details: ReceiveEventDetail[] = [];
      for (const rm of resp.receivedMessages ?? []) {
        const ackId = rm.ackId ?? "";
        const msg = rm.message;
        const attrs = { ...(msg?.attributes ?? {}) };
        const rawText = msg?.data
          ? Buffer.isBuffer(msg.data)
            ? msg.data.toString("utf8")
            : typeof msg.data === "string"
              ? msg.data
              : Buffer.from(msg.data).toString("utf8")
          : "{}";
        let parsed: Record<string, unknown> = {};
        try {
          const rawParsed: unknown = JSON.parse(rawText);
          if (rawParsed && typeof rawParsed === "object" && !Array.isArray(rawParsed)) {
            parsed = rawParsed as Record<string, unknown>;
          }
        } catch {
          parsed = {};
        }
        const ce: CloudEventInput = {
          specversion: "1.0",
          id: String(parsed["id"] ?? attrs["ce-id"] ?? msg?.messageId ?? randomUUID()),
          source: String(parsed["source"] ?? attrs["ce-source"] ?? "/pubsub"),
          type: String(parsed["type"] ?? attrs["ce-type"] ?? "com.google.cloud.pubsub"),
          ...(parsed["subject"] ?? attrs["ce-subject"]
            ? { subject: String(parsed["subject"] ?? attrs["ce-subject"]) }
            : {}),
          data: parsed["data"] ?? parsed,
        };
        const tok = encodeEgV1Token(subPath, ackId);
        this.locks.set(tok, { ackId, subPath, event: parsed, attributes: attrs });
        details.push({
          brokerProperties: {
            lockToken: tok,
            deliveryCount: Math.max(1, rm.deliveryAttempt ?? 1),
          },
          event: ce,
        });
      }
      return { value: details };
    } catch (err) {
      throw mapGcpError(err);
    }
  }

  async acknowledgeCloudEvents(
    topicName: string,
    subscriptionName: string,
    lockTokens: readonly string[],
  ): Promise<SettlementResult> {
    return this.settle("AcknowledgeCloudEvents", topicName, subscriptionName, lockTokens, "ack");
  }

  async releaseCloudEvents(
    topicName: string,
    subscriptionName: string,
    lockTokens: readonly string[],
    options: { releaseDelayInSeconds?: number } = {},
  ): Promise<SettlementResult> {
    const delay = options.releaseDelayInSeconds ?? 0;
    if (![0, 10, 60, 600, 3600].includes(delay)) {
      throw new ValidationException("releaseDelayInSeconds must be one of 0, 10, 60, 600, 3600.");
    }
    return this.settle(
      "ReleaseCloudEvents",
      topicName,
      subscriptionName,
      lockTokens,
      "release",
      delay,
    );
  }

  async rejectCloudEvents(
    topicName: string,
    subscriptionName: string,
    lockTokens: readonly string[],
  ): Promise<SettlementResult> {
    return this.settle("RejectCloudEvents", topicName, subscriptionName, lockTokens, "reject");
  }

  async renewCloudEventLocks(
    topicName: string,
    subscriptionName: string,
    lockTokens: readonly string[],
  ): Promise<SettlementResult> {
    return this.settle("RenewCloudEventLocks", topicName, subscriptionName, lockTokens, "renew");
  }

  private async settle(
    op: string,
    topicName: string,
    subscriptionName: string,
    lockTokens: readonly string[],
    mode: "ack" | "release" | "reject" | "renew",
    delay = 0,
  ): Promise<SettlementResult> {
    if (lockTokens.length === 0) {
      throw new ValidationException("lockTokens must contain at least one token.");
    }
    if (lockTokens.length > MAX_LOCK_TOKENS_PER_OP) {
      throw new ValidationException("At most 100 lockTokens may be settled per call.");
    }
    const subShort = `eg-${sanitizeId(topicName)}--${sanitizeId(subscriptionName)}`;
    const subPath = `projects/${this.projectId}/subscriptions/${subShort}`;
    const dlqShort = this.dlqTopic ?? `${subShort}-dlq`;
    const subClient = this.getSubscriberClient();
    const headers = this.buildAuditHeaders({ srcOp: `eventgrid.${op}` });
    const grpcOpts = { otherArgs: { headers: headers.toGRPCMetadata(false) } };

    const succeeded: string[] = [];
    const failed: FailedLockToken[] = [];

    for (const tok of lockTokens) {
      const entry = this.locks.get(tok);
      if (!entry || entry.subPath !== subPath) {
        failed.push({
          lockToken: tok,
          error: { code: "TokenLost", message: "Lock token has expired or is invalid." },
        });
        continue;
      }
      try {
        if (mode === "ack") {
          await subClient.acknowledge({ subscription: subPath, ackIds: [entry.ackId] }, grpcOpts);
        } else if (mode === "release") {
          await subClient.modifyAckDeadline(
            {
              subscription: subPath,
              ackIds: [entry.ackId],
              ackDeadlineSeconds: Math.min(delay, MAX_PUBSUB_ACK_DEADLINE_SECONDS),
            },
            grpcOpts,
          );
        } else if (mode === "renew") {
          await subClient.modifyAckDeadline(
            {
              subscription: subPath,
              ackIds: [entry.ackId],
              ackDeadlineSeconds: DEFAULT_LOCK_DURATION_SECONDS,
            },
            grpcOpts,
          );
        } else if (mode === "reject") {
          const dlqHeaders = headers.toGRPCMetadata(false);
          await this.native.pubsub
            .topic(
              dlqShort,
              Object.keys(dlqHeaders).length > 0 ? { gaxOpts: grpcOpts } : undefined,
            )
            .publishMessage({
              data: Buffer.from(JSON.stringify(entry.event), "utf8"),
              attributes: { ...entry.attributes, _eg_rejected: "true" },
            });
          await subClient.acknowledge({ subscription: subPath, ackIds: [entry.ackId] }, grpcOpts);
        }
        if (mode !== "renew") {
          this.locks.delete(tok);
        }
        succeeded.push(tok);
      } catch (err) {
        const mapped = mapGcpError(err);
        if (
          mapped instanceof ResourceNotFoundException ||
          mapped instanceof ValidationException ||
          mapped instanceof TokenLostException
        ) {
          this.locks.delete(tok);
        }
        failed.push({
          lockToken: tok,
          error: { code: mapped.code, message: mapped.message },
        });
      }
    }
    return { succeededLockTokens: succeeded, failedLockTokens: failed };
  }

  private getSubscriberClient(): PubSubPullLike {
    if (this.subscriber) return this.subscriber;
    if (!this.lazySubHolder.sub) {
      const opts = (
        this.native.pubsub as unknown as {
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
}
