import { randomUUID } from "node:crypto";
import {
  type AuditActor,
  BridgeClient,
  type BridgeClientOptions,
  SchemaMode,
  formatW3CTraceparent,
  injectPubSubAuditAttributes,
  parseW3CTraceparent,
  parseXRayTraceId,
  schemaModeFromEnv,
} from "@gcp-migration-bridges/core";
import { PubSub } from "@google-cloud/pubsub";
import {
  ResourceNotFoundException,
  ValidationException,
  isAlreadyExistsError,
  mapPubSubError,
} from "./errors.js";
import { matchEventPattern } from "./pattern.js";

export const MAX_PUT_EVENTS_ENTRIES = 10;
export const MAX_PUT_EVENTS_BYTES = 262_144;

export interface PutEventsRequestEntry {
  readonly Time?: Date | number | string;
  readonly Source?: string;
  readonly Resources?: readonly string[];
  readonly DetailType?: string;
  readonly Detail?: string;
  readonly EventBusName?: string;
  readonly TraceHeader?: string;
}

export interface PutEventsInput {
  readonly Entries: readonly PutEventsRequestEntry[];
  readonly EndpointId?: string;
}

export interface PutEventsResultEntry {
  readonly EventId?: string;
  readonly ErrorCode?: string;
  readonly ErrorMessage?: string;
}

export interface PutEventsOutput {
  readonly FailedEntryCount: number;
  readonly Entries: readonly PutEventsResultEntry[];
}

export interface TestEventPatternInput {
  readonly EventPattern: string;
  readonly Event: string;
}

export interface TestEventPatternOutput {
  readonly Result: boolean;
}

export interface DescribeEventBusInput {
  readonly Name?: string;
}

export interface DescribeEventBusOutput {
  readonly Name: string;
  readonly Arn: string;
}

export interface ListEventBusesInput {
  readonly NamePrefix?: string;
}

export interface ListEventBusesOutput {
  readonly EventBuses: readonly DescribeEventBusOutput[];
}

export interface CreateEventBusInput {
  readonly Name: string;
}

export interface CreateEventBusOutput {
  readonly EventBusArn: string;
}

export interface DeleteEventBusInput {
  readonly Name: string;
}

export interface EventBridgeCommand<TInput, TOutput> {
  readonly _commandName: string;
  readonly input: TInput;
  readonly _outputMarker?: TOutput;
}

export class PutEventsCommand implements EventBridgeCommand<PutEventsInput, PutEventsOutput> {
  readonly _commandName = "PutEvents";
  constructor(readonly input: PutEventsInput) {}
}

export class TestEventPatternCommand
  implements EventBridgeCommand<TestEventPatternInput, TestEventPatternOutput>
{
  readonly _commandName = "TestEventPattern";
  constructor(readonly input: TestEventPatternInput) {}
}

export class DescribeEventBusCommand
  implements EventBridgeCommand<DescribeEventBusInput, DescribeEventBusOutput>
{
  readonly _commandName = "DescribeEventBus";
  constructor(readonly input: DescribeEventBusInput = {}) {}
}

export class ListEventBusesCommand
  implements EventBridgeCommand<ListEventBusesInput, ListEventBusesOutput>
{
  readonly _commandName = "ListEventBuses";
  constructor(readonly input: ListEventBusesInput = {}) {}
}

export class CreateEventBusCommand
  implements EventBridgeCommand<CreateEventBusInput, CreateEventBusOutput>
{
  readonly _commandName = "CreateEventBus";
  constructor(readonly input: CreateEventBusInput) {}
}

export class DeleteEventBusCommand implements EventBridgeCommand<DeleteEventBusInput, Record<string, never>> {
  readonly _commandName = "DeleteEventBus";
  constructor(readonly input: DeleteEventBusInput) {}
}

export interface EventBridgeClientOptions extends BridgeClientOptions {
  readonly projectId?: string;
  readonly region?: string;
  readonly awsRegion?: string;
  readonly awsAccountId?: string;
  readonly topicPrefix?: string;
  readonly maxPutEventsBytes?: number;
  readonly pubsub?: PubSub;
}

export function entryByteSize(entry: PutEventsRequestEntry): number {
  let size = entry.Time !== undefined && entry.Time !== null ? 14 : 0;
  for (const field of [entry.Source, entry.DetailType, entry.Detail, entry.TraceHeader]) {
    if (field) size += Buffer.byteLength(field, "utf8");
  }
  for (const res of entry.Resources ?? []) {
    if (res) size += Buffer.byteLength(res, "utf8");
  }
  return size;
}

function normalizeBusName(nameOrArn?: string): string {
  const s = (nameOrArn ?? "").trim();
  if (!s || s === "default") return "default";
  if (s.startsWith("arn:")) {
    const idx = s.indexOf(":event-bus/");
    if (idx >= 0) {
      const rest = s.slice(idx + ":event-bus/".length);
      if (rest) return rest;
    }
  }
  return s;
}

function sanitizeCeToken(raw: string): string {
  const s = raw.trim();
  if (!s) return "unknown";
  return s.replaceAll(/[^a-zA-Z0-9._-]/g, "_");
}

function normalizeCeType(source: string, detailType: string): string {
  return `eb.${sanitizeCeToken(source)}.${sanitizeCeToken(detailType)}`;
}

function resolveTraceparent(traceHeader?: string): string {
  const raw = (traceHeader ?? "").trim();
  if (!raw) return "";
  try {
    return formatW3CTraceparent(parseXRayTraceId(raw));
  } catch {
    try {
      return formatW3CTraceparent(parseW3CTraceparent(raw));
    } catch {
      return "";
    }
  }
}

function parseEntryTime(t?: Date | number | string): Date {
  if (t instanceof Date) return t;
  if (typeof t === "number" && Number.isFinite(t)) return new Date(t * 1000);
  if (typeof t === "string" && t.trim()) {
    const d = new Date(t);
    if (!Number.isNaN(d.getTime())) return d;
  }
  return new Date();
}

export class EventBridgeClient extends BridgeClient<PubSub> {
  readonly opts: EventBridgeClientOptions;
  private readonly projectId: string;
  private readonly region: string;
  private readonly awsRegion: string;
  private readonly awsAccountId: string;
  private readonly topicPrefix: string;
  private readonly maxPutEventsBytes: number;

  constructor(options: EventBridgeClientOptions = {}) {
    const projectId = options.projectId ?? "gcp-migration-bridges";
    const native = options.pubsub ?? new PubSub({ projectId });
    super(native, {
      schemaMode: options.schemaMode ?? schemaModeFromEnv(),
      ...(options.boundAuditActor !== undefined ? { boundAuditActor: options.boundAuditActor } : {}),
    });
    // Store sanitized opts with redacted this.boundAuditActor so JSON.stringify / util.inspect never leak oidcToken.
    this.opts = {
      ...options,
      ...(this.boundAuditActor !== undefined ? { boundAuditActor: this.boundAuditActor } : {}),
    };
    this.projectId = projectId;
    this.region = options.region ?? "us-central1";
    this.awsRegion = options.awsRegion ?? "us-east-1";
    this.awsAccountId = options.awsAccountId ?? "000000000000";
    this.topicPrefix = options.topicPrefix ?? "eb-";
    this.maxPutEventsBytes = options.maxPutEventsBytes ?? MAX_PUT_EVENTS_BYTES;
  }

  protected override cloneWithActor(actor: Readonly<AuditActor>): this {
    return new EventBridgeClient({
      ...this.opts,
      projectId: this.projectId,
      region: this.region,
      awsRegion: this.awsRegion,
      awsAccountId: this.awsAccountId,
      topicPrefix: this.topicPrefix,
      maxPutEventsBytes: this.maxPutEventsBytes,
      pubsub: this.native,
      schemaMode: this.schemaMode,
      boundAuditActor: actor,
    }) as this;
  }

  private topicShortName(busName?: string): string {
    const norm = normalizeBusName(busName);
    return `${this.topicPrefix}${norm.replaceAll(".", "-").replaceAll("_", "-")}`;
  }

  private busArn(busName?: string): string {
    return `arn:aws:events:${this.awsRegion}:${this.awsAccountId}:event-bus/${normalizeBusName(busName)}`;
  }

  async send(command: PutEventsCommand): Promise<PutEventsOutput>;
  async send(command: TestEventPatternCommand): Promise<TestEventPatternOutput>;
  async send(command: DescribeEventBusCommand): Promise<DescribeEventBusOutput>;
  async send(command: ListEventBusesCommand): Promise<ListEventBusesOutput>;
  async send(command: CreateEventBusCommand): Promise<CreateEventBusOutput>;
  async send(command: DeleteEventBusCommand): Promise<Record<string, never>>;
  async send<TInput, TOutput>(command: EventBridgeCommand<TInput, TOutput>): Promise<TOutput>;
  async send<TInput, TOutput>(command: EventBridgeCommand<TInput, TOutput>): Promise<TOutput> {
    switch (command._commandName) {
      case "PutEvents":
        return (await this.putEvents(command.input as PutEventsInput)) as TOutput;
      case "TestEventPattern":
        return this.testEventPattern(command.input as TestEventPatternInput) as TOutput;
      case "DescribeEventBus":
        return (await this.describeEventBus(command.input as DescribeEventBusInput)) as TOutput;
      case "ListEventBuses":
        return (await this.listEventBuses(command.input as ListEventBusesInput)) as TOutput;
      case "CreateEventBus":
        return (await this.createEventBus(command.input as CreateEventBusInput)) as TOutput;
      case "DeleteEventBus":
        return (await this.deleteEventBus(command.input as DeleteEventBusInput)) as TOutput;
      default:
        throw new ValidationException(`Unsupported EventBridge command: ${command._commandName}`);
    }
  }

  async putEvents(input: PutEventsInput): Promise<PutEventsOutput> {
    const entries = input.Entries ?? [];
    if (entries.length === 0) {
      throw new ValidationException("Entries must contain at least 1 entry.");
    }
    if (entries.length > MAX_PUT_EVENTS_ENTRIES) {
      throw new ValidationException(`Entries must contain at most ${MAX_PUT_EVENTS_ENTRIES} entries.`);
    }
    const totalBytes = entries.reduce((sum, e) => sum + entryByteSize(e), 0);
    if (totalBytes > this.maxPutEventsBytes) {
      throw new ValidationException("Total size of the entries in the request is over the limit.");
    }

    const headers = this.buildAuditHeaders({ srcOp: "events.PutEvents" });
    const actor = this.effectiveAuditActor();
    const outEntries: PutEventsResultEntry[] = [];
    let failedCount = 0;

    for (const entry of entries) {
      const src = (entry.Source ?? "").trim();
      const dt = (entry.DetailType ?? "").trim();
      const detailRaw = entry.Detail ?? "";
      if (!src || !dt || !detailRaw.trim()) {
        failedCount++;
        outEntries.push({
          ErrorCode: "InvalidArgument",
          ErrorMessage: "Source, DetailType, and Detail are required.",
        });
        continue;
      }

      let detailObj: unknown;
      try {
        detailObj = JSON.parse(detailRaw);
      } catch {
        detailObj = null;
      }
      if (typeof detailObj !== "object" || detailObj === null || Array.isArray(detailObj)) {
        failedCount++;
        outEntries.push({
          ErrorCode: "MalformedDetail",
          ErrorMessage: "Detail is malformed: must be a valid JSON object.",
        });
        continue;
      }

      const evId = randomUUID();
      const busName = normalizeBusName(entry.EventBusName);
      const resources = [...(entry.Resources ?? [])];
      const evTime = parseEntryTime(entry.Time);

      let attrs: Record<string, string> = {
        "ce-specversion": "1.0",
        "ce-id": evId,
        "ce-source": src,
        "ce-type": normalizeCeType(src, dt),
        "ce-time": evTime.toISOString(),
        "ce-datacontenttype": "application/json",
        ebdetailtype: dt,
      };
      if (resources.length > 0) {
        attrs["ce-subject"] = resources[0]!;
        attrs["ebresources"] = JSON.stringify(resources);
      }
      const tp = resolveTraceparent(entry.TraceHeader);
      if (tp) attrs["traceparent"] = tp;
      if (entry.TraceHeader?.trim()) attrs["awstraceheader"] = entry.TraceHeader.trim();

      if (actor?.actor) {
        attrs = injectPubSubAuditAttributes(attrs, actor.actor);
      } else if (Object.keys(headers.pubsubAttributes).length > 0) {
        attrs = { ...attrs, ...headers.pubsubAttributes };
      }

      const payloadObj =
        this.schemaMode === SchemaMode.STRICT_ENVELOPE
          ? {
              version: "0",
              id: evId,
              "detail-type": dt,
              source: src,
              account: this.awsAccountId,
              time: evTime.toISOString().replace(/\.\d{3}Z$/, "Z"),
              region: this.awsRegion,
              resources,
              detail: detailObj,
            }
          : detailObj;

      try {
        const topic = this.native.topic(this.topicShortName(busName));
        await topic.publishMessage({
          data: Buffer.from(JSON.stringify(payloadObj), "utf8"),
          attributes: attrs,
        });
      } catch (err) {
        throw mapPubSubError(err);
      }

      outEntries.push({ EventId: evId });
    }

    return {
      FailedEntryCount: failedCount,
      Entries: outEntries,
    };
  }

  testEventPattern(input: TestEventPatternInput): TestEventPatternOutput {
    return { Result: matchEventPattern(input.EventPattern, input.Event) };
  }

  async describeEventBus(input: DescribeEventBusInput = {}): Promise<DescribeEventBusOutput> {
    const name = normalizeBusName(input.Name);
    try {
      const [exists] = await this.native.topic(this.topicShortName(name)).exists();
      if (!exists) {
        throw new ResourceNotFoundException(`Event bus ${name} does not exist.`);
      }
      return { Name: name, Arn: this.busArn(name) };
    } catch (err) {
      throw mapPubSubError(err);
    }
  }

  async listEventBuses(input: ListEventBusesInput = {}): Promise<ListEventBusesOutput> {
    try {
      const [topics] = await this.native.getTopics();
      const prefix = `projects/${this.projectId}/topics/${this.topicPrefix}`;
      const out: DescribeEventBusOutput[] = [];
      for (const t of topics) {
        if (!t.name.startsWith(prefix)) continue;
        const logical = t.name.slice(prefix.length);
        if (input.NamePrefix && !logical.startsWith(input.NamePrefix)) continue;
        out.push({ Name: logical, Arn: this.busArn(logical) });
      }
      return { EventBuses: out };
    } catch (err) {
      throw mapPubSubError(err);
    }
  }

  async createEventBus(input: CreateEventBusInput): Promise<CreateEventBusOutput> {
    const name = normalizeBusName(input.Name);
    if (!name || name === "default") {
      throw new ValidationException("Event bus name must be a non-empty custom bus name.");
    }
    try {
      await this.native.createTopic(this.topicShortName(name));
    } catch (err) {
      if (!isAlreadyExistsError(err)) {
        throw mapPubSubError(err);
      }
    }
    return { EventBusArn: this.busArn(name) };
  }

  async deleteEventBus(input: DeleteEventBusInput): Promise<Record<string, never>> {
    const name = normalizeBusName(input.Name);
    if (name === "default") {
      throw new ValidationException("Cannot delete default event bus.");
    }
    try {
      await this.native.topic(this.topicShortName(name)).delete();
      return {};
    } catch (err) {
      throw mapPubSubError(err);
    }
  }
}
