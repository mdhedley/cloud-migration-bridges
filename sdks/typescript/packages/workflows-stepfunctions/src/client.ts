import { createHash, randomUUID } from "node:crypto";
import {
  type AuditActor,
  BridgeClient,
  type BridgeClientOptions,
  SchemaMode,
} from "@gcp-migration-bridges/core";
import { ExecutionsClient } from "@google-cloud/workflows";
import {
  AccessDeniedException,
  ExecutionAlreadyExists,
  ExecutionDoesNotExist,
  InvalidExecutionInput,
  InvalidOutput,
  InvalidToken,
  TaskTimedOut,
  ValidationException,
} from "./errors.js";
import { InMemoryWorkflowsTransport, type WorkflowsTransport } from "./transport.js";

const IDEMPOTENCY_TTL_MS = 90 * 24 * 60 * 60 * 1000;
const VALID_STATUS_FILTERS = new Set(["RUNNING", "SUCCEEDED", "FAILED", "TIMED_OUT", "ABORTED"]);
const GCP_TO_SFN_STATUS: Record<string, string> = {
  ACTIVE: "RUNNING",
  SUCCEEDED: "SUCCEEDED",
  FAILED: "FAILED",
  CANCELLED: "ABORTED",
};

export interface SFNBridgeClientOptions extends BridgeClientOptions {
  readonly projectId?: string;
  readonly region?: string;
  readonly awsRegion?: string;
  readonly awsAccountId?: string;
  readonly autoProvisionDev?: boolean;
  readonly transport?: WorkflowsTransport;
}

interface IdempotencyEntry {
  readonly inputHash: string;
  readonly executionArn: string;
  readonly startDate: number;
  readonly createdAtMs: number;
}

function canonicalizeValue(v: unknown): unknown {
  if (Array.isArray(v)) {
    return v.map(canonicalizeValue);
  }
  if (v !== null && typeof v === "object") {
    const out: Record<string, unknown> = {};
    for (const k of Object.keys(v as Record<string, unknown>).sort()) {
      out[k] = canonicalizeValue((v as Record<string, unknown>)[k]);
    }
    return out;
  }
  return v;
}

function canonicalJsonHash(raw: string): string {
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch (err) {
    throw new InvalidExecutionInput(`Invalid State Machine Execution Input: ${String(err)}`);
  }
  const canonical = JSON.stringify(canonicalizeValue(parsed));
  return createHash("sha256").update(canonical, "utf8").digest("hex");
}

function parseIsoEpoch(raw?: string): number {
  if (!raw) return Date.now() / 1000;
  const ms = Date.parse(raw);
  return Number.isNaN(ms) ? Date.now() / 1000 : ms / 1000;
}

function b64urlEncode(buf: Buffer): string {
  return buf.toString("base64").replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
}

function b64urlDecode(tok: string): Buffer {
  if (!/^[A-Za-z0-9_-]+={0,2}$/.test(tok)) {
    throw new InvalidToken("Malformed base64url taskToken");
  }
  const std = tok.replace(/-/g, "+").replace(/_/g, "/");
  const pad = (4 - (std.length % 4)) % 4;
  return Buffer.from(std + "=".repeat(pad), "base64");
}

function makeOfflineExecutionsClient(): ExecutionsClient {
  return new ExecutionsClient({
    fallback: "rest",
    apiEndpoint: "127.0.0.1",
  });
}

export class SFNBridgeClient extends BridgeClient<ExecutionsClient> {
  private readonly projectId: string;
  private readonly region: string;
  private readonly awsRegion: string;
  private readonly awsAccountId: string;
  private readonly autoProvisionDev: boolean;
  private readonly transport: WorkflowsTransport;
  private idempotency = new Map<string, IdempotencyEntry>();

  constructor(nativeClient?: ExecutionsClient, options: SFNBridgeClientOptions = {}) {
    super(nativeClient ?? makeOfflineExecutionsClient(), options);
    this.projectId = options.projectId ?? "e2e-project";
    this.region = options.region ?? "us-central1";
    this.awsRegion = options.awsRegion ?? "us-east-1";
    this.awsAccountId = options.awsAccountId ?? "000000000000";
    this.autoProvisionDev = options.autoProvisionDev ?? false;
    this.transport = options.transport ?? new InMemoryWorkflowsTransport();
  }

  protected override cloneWithActor(actor: Readonly<AuditActor>): this {
    const cloned = new SFNBridgeClient(this.native, {
      schemaMode: this.schemaMode,
      boundAuditActor: actor,
      projectId: this.projectId,
      region: this.region,
      awsRegion: this.awsRegion,
      awsAccountId: this.awsAccountId,
      autoProvisionDev: this.autoProvisionDev,
      transport: this.transport,
    });
    cloned.idempotency = this.idempotency;
    return cloned as this;
  }

  private outgoingHeaders(srcOp: string): Record<string, string> {
    const audit = this.buildAuditHeaders({ srcOp });
    const headers: Record<string, string> = {
      "X-Bridge-Schema-Mode": this.schemaMode,
    };
    if (audit.requestReason) {
      headers["X-Goog-Request-Reason"] = audit.requestReason;
    }
    const actor = this.effectiveAuditActor();
    if (actor?.oidcToken) {
      headers["Authorization"] = `Bearer ${actor.oidcToken}`;
    }
    return headers;
  }

  private workflowIdFromSmArn(stateMachineArn: string): string {
    const s = (stateMachineArn ?? "").trim();
    if (!s) throw new ValidationException("stateMachineArn must not be empty");
    if (s.startsWith("arn:") && s.includes(":stateMachine:")) {
      return s.split(":stateMachine:", 2)[1] ?? "";
    }
    if (s.includes("/workflows/")) {
      return (s.split("/workflows/").pop() ?? "").split("/")[0] ?? "";
    }
    return s;
  }

  private smArn(workflowId: string): string {
    return `arn:aws:states:${this.awsRegion}:${this.awsAccountId}:stateMachine:${workflowId}`;
  }

  private execArn(workflowId: string, execId: string): string {
    return `arn:aws:states:${this.awsRegion}:${this.awsAccountId}:execution:${workflowId}:${execId}`;
  }

  private workflowPath(workflowId: string): string {
    return `projects/${this.projectId}/locations/${this.region}/workflows/${workflowId}`;
  }

  private execPathFromArn(executionArn: string): {
    execPath: string;
    wfId: string;
    execId: string;
    canonArn: string;
  } {
    const s = (executionArn ?? "").trim();
    if (!s) throw new ExecutionDoesNotExist("executionArn must not be empty");
    if (s.startsWith("projects/") && s.includes("/executions/")) {
      const parts = s.split("/");
      if (parts.length >= 8) {
        const wfId = parts[5] ?? "";
        const execId = parts[7] ?? "";
        return { execPath: s, wfId, execId, canonArn: this.execArn(wfId, execId) };
      }
    }
    if (s.startsWith("arn:") && s.includes(":execution:")) {
      const tail = s.split(":execution:", 2)[1] ?? "";
      const colonIdx = tail.indexOf(":");
      if (colonIdx > 0 && colonIdx < tail.length - 1) {
        const wfId = tail.slice(0, colonIdx);
        const execId = tail.slice(colonIdx + 1);
        return {
          execPath: `${this.workflowPath(wfId)}/executions/${execId}`,
          wfId,
          execId,
          canonArn: s,
        };
      }
    }
    throw new ExecutionDoesNotExist(`Invalid executionArn: ${executionArn}`);
  }

  private decodeTaskToken(taskToken: string): { execArn: string; callbackId: string } {
    const raw = (taskToken ?? "").trim();
    if (!raw) throw new InvalidToken("taskToken must not be empty");
    if (raw.startsWith("{")) {
      try {
        const obj = JSON.parse(raw) as Record<string, unknown>;
        const cbId = String(obj["callbackId"] ?? "");
        const execArn = String(obj["execArn"] ?? obj["executionArn"] ?? "");
        if (cbId || execArn) return { execArn, callbackId: cbId };
      } catch (err) {
        throw new InvalidToken(`Malformed JSON taskToken: ${String(err)}`);
      }
    }

    const decoded = b64urlDecode(raw).toString("utf8");
    if (decoded.startsWith("{")) {
      let obj: unknown;
      try {
        obj = JSON.parse(decoded);
      } catch (err) {
        throw new InvalidToken(`Malformed taskToken JSON: ${String(err)}`);
      }
      if (!obj || typeof obj !== "object" || Array.isArray(obj)) {
        throw new InvalidToken("taskToken JSON must be an object");
      }
      const rec = obj as Record<string, unknown>;
      const cbId = String(rec["callbackId"] ?? "");
      const execArn = String(rec["execArn"] ?? rec["executionArn"] ?? "");
      if (!cbId && !execArn) {
        throw new InvalidToken("taskToken missing execArn and callbackId");
      }
      return { execArn, callbackId: cbId };
    }
    if (
      (decoded.startsWith("arn:aws:states:") && decoded.includes(":execution:")) ||
      (decoded.startsWith("projects/") && decoded.includes("/executions/"))
    ) {
      return { execArn: decoded, callbackId: "" };
    }
    throw new InvalidToken("Unrecognized taskToken format");
  }

  async startExecution(params: {
    stateMachineArn: string;
    name?: string;
    input?: string;
    traceHeader?: string;
  }): Promise<Record<string, unknown>> {
    const wfId = this.workflowIdFromSmArn(params.stateMachineArn);
    const rawInput = !params.input ? "{}" : params.input;
    const inputHash = canonicalJsonHash(rawInput);
    const execName = (params.name ?? "").trim() || `exec-${randomUUID().slice(0, 12)}`;
    const nowMs = Date.now();
    const idemKey = `${this.smArn(wfId)}::${execName}`;

    const prev = this.idempotency.get(idemKey);
    if (prev && nowMs - prev.createdAtMs <= IDEMPOTENCY_TTL_MS) {
      if (prev.inputHash !== inputHash) {
        throw new ExecutionAlreadyExists(`Execution Already Exists: ${execName} with different input`);
      }
      return { executionArn: prev.executionArn, startDate: prev.startDate };
    }

    const headers = this.outgoingHeaders("sfn.StartExecution");
    const resp = await this.transport.createExecution({
      parent: this.workflowPath(wfId),
      argument: rawInput,
      callLogLevel: "CALL_LOG_LEVEL_UNSPECIFIED",
      headers,
    });
    const execId = resp.name.includes("/executions/")
      ? (resp.name.split("/executions/").pop() ?? execName)
      : execName;
    const executionArn = this.execArn(wfId, execId);
    const startDate = parseIsoEpoch(resp.startTime);

    this.idempotency.set(idemKey, {
      inputHash,
      executionArn,
      startDate,
      createdAtMs: nowMs,
    });

    const out: Record<string, unknown> = { executionArn, startDate };
    if (resp.callbackId) {
      const tokPayload = JSON.stringify({
        execArn: executionArn,
        callbackId: resp.callbackId,
        callbackUrl: resp.callbackUrl ?? "",
      });
      out["taskToken"] = b64urlEncode(Buffer.from(tokPayload, "utf8"));
    }
    if (this.schemaMode === SchemaMode.STRICT_ENVELOPE) {
      out["_bridgeMeta"] = { gcpExecutionName: resp.name, schemaMode: this.schemaMode };
    }
    return out;
  }

  async startSyncExecution(params: {
    stateMachineArn: string;
    name?: string;
    input?: string;
    traceHeader?: string;
    timeoutMs?: number;
  }): Promise<Record<string, unknown>> {
    const wfId = this.workflowIdFromSmArn(params.stateMachineArn);
    const rawInput = !params.input ? "{}" : params.input;
    canonicalJsonHash(rawInput);
    const explicitName = (params.name ?? "").trim();
    const execName = explicitName || `sync-${randomUUID().slice(0, 12)}`;

    const headers = this.outgoingHeaders("sfn.StartSyncExecution");
    let resp = await this.transport.createExecution({
      parent: this.workflowPath(wfId),
      argument: rawInput,
      callLogLevel: "LOG_ERRORS_ONLY",
      headers,
    });
    const deadline = Date.now() + (params.timeoutMs ?? 30_000);
    let backoffMs = 10;
    while (resp.state === "ACTIVE" && Date.now() < deadline) {
      await new Promise((r) => setTimeout(r, Math.min(backoffMs, Math.max(0, deadline - Date.now()))));
      backoffMs = Math.min(backoffMs * 2, 200);
      resp = await this.transport.getExecution({ name: resp.name, headers });
    }

    const execId = resp.name.includes("/executions/")
      ? (resp.name.split("/executions/").pop() ?? execName)
      : execName;
    const status = resp.state === "ACTIVE" ? "TIMED_OUT" : (GCP_TO_SFN_STATUS[resp.state] ?? "FAILED");
    const out: Record<string, unknown> = {
      executionArn: this.execArn(wfId, execId),
      stateMachineArn: this.smArn(wfId),
      name: explicitName || execId,
      status,
      startDate: parseIsoEpoch(resp.startTime),
      stopDate: parseIsoEpoch(resp.endTime),
      input: resp.argument || rawInput,
      output: resp.result ?? "",
    };
    if (resp.error) {
      out["error"] = resp.error.payload ?? "ExecutionFailed";
      out["cause"] = resp.error.context ?? "";
    }
    return out;
  }

  async describeExecution(params: { executionArn: string }): Promise<Record<string, unknown>> {
    const { execPath, wfId, execId, canonArn } = this.execPathFromArn(params.executionArn);
    const headers = this.outgoingHeaders("sfn.DescribeExecution");
    const resp = await this.transport.getExecution({ name: execPath, headers });
    const status = GCP_TO_SFN_STATUS[resp.state] ?? "FAILED";
    const out: Record<string, unknown> = {
      executionArn: canonArn,
      stateMachineArn: this.smArn(wfId),
      name: execId,
      status,
      startDate: parseIsoEpoch(resp.startTime),
      input: resp.argument || "{}",
    };
    if (resp.endTime) out["stopDate"] = parseIsoEpoch(resp.endTime);
    if (resp.result) out["output"] = resp.result;
    if (resp.error) {
      out["error"] = resp.error.payload ?? "ExecutionFailed";
      out["cause"] = resp.error.context ?? "";
    }
    if (this.schemaMode === SchemaMode.STRICT_ENVELOPE) {
      out["_bridgeMeta"] = { gcpExecutionName: resp.name, gcpState: resp.state };
    }
    return out;
  }

  async getExecutionHistory(params: {
    executionArn: string;
    maxResults?: number;
    reverseOrder?: boolean;
    includeExecutionData?: boolean;
  }): Promise<{ events: Record<string, unknown>[] }> {
    const { execPath } = this.execPathFromArn(params.executionArn);
    const headers = this.outgoingHeaders("sfn.GetExecutionHistory");
    const execDoc = await this.transport.getExecution({ name: execPath, headers });
    const steps = await this.transport.listStepEntries({ parent: execPath, headers });
    const includeData = params.includeExecutionData ?? true;

    let events: Record<string, unknown>[] = [];
    let evId = 1;
    events.push({
      id: evId,
      previousEventId: 0,
      type: "ExecutionStarted",
      timestamp: parseIsoEpoch(execDoc.startTime),
      executionStartedEventDetails: includeData ? { input: execDoc.argument || "{}" } : {},
    });

    for (const step of steps) {
      evId += 1;
      events.push({
        id: evId,
        previousEventId: evId - 1,
        type: "TaskStateEntered",
        timestamp: parseIsoEpoch(step.createTime),
        stateEnteredEventDetails: { name: step.step },
      });
      if (
        step.state === "STATE_SUCCEEDED" ||
        step.state === "STATE_FAILED" ||
        step.state === "STATE_CANCELLED"
      ) {
        evId += 1;
        events.push({
          id: evId,
          previousEventId: evId - 1,
          type: "TaskStateExited",
          timestamp: parseIsoEpoch(step.updateTime),
          stateExitedEventDetails: { name: step.step },
        });
      }
    }

    if (execDoc.state === "SUCCEEDED") {
      evId += 1;
      events.push({
        id: evId,
        previousEventId: evId - 1,
        type: "ExecutionSucceeded",
        timestamp: parseIsoEpoch(execDoc.endTime),
        executionSucceededEventDetails: includeData ? { output: execDoc.result ?? "{}" } : {},
      });
    } else if (execDoc.state === "FAILED") {
      evId += 1;
      events.push({
        id: evId,
        previousEventId: evId - 1,
        type: "ExecutionFailed",
        timestamp: parseIsoEpoch(execDoc.endTime),
        executionFailedEventDetails: {
          error: execDoc.error?.payload ?? "ExecutionFailed",
          cause: execDoc.error?.context ?? "",
        },
      });
    } else if (execDoc.state === "CANCELLED") {
      evId += 1;
      events.push({
        id: evId,
        previousEventId: evId - 1,
        type: "ExecutionAborted",
        timestamp: parseIsoEpoch(execDoc.endTime),
        executionAbortedEventDetails: {},
      });
    }

    if (params.reverseOrder) events.reverse();
    if (params.maxResults && params.maxResults > 0) events = events.slice(0, params.maxResults);
    return { events };
  }

  async listExecutions(params: {
    stateMachineArn: string;
    statusFilter?: string;
    maxResults?: number;
  }): Promise<{ executions: Record<string, unknown>[] }> {
    if (params.statusFilter && !VALID_STATUS_FILTERS.has(params.statusFilter)) {
      throw new ValidationException(`Invalid statusFilter: ${params.statusFilter}`);
    }
    const wfId = this.workflowIdFromSmArn(params.stateMachineArn);
    const headers = this.outgoingHeaders("sfn.ListExecutions");
    const raw = await this.transport.listExecutions({ parent: this.workflowPath(wfId), headers });
    let items: Record<string, unknown>[] = [];
    for (const ex of raw) {
      const status = GCP_TO_SFN_STATUS[ex.state] ?? "FAILED";
      if (params.statusFilter && status !== params.statusFilter) continue;
      const execId = ex.name.split("/executions/").pop() ?? "";
      const item: Record<string, unknown> = {
        executionArn: this.execArn(wfId, execId),
        stateMachineArn: this.smArn(wfId),
        name: execId,
        status,
        startDate: parseIsoEpoch(ex.startTime),
      };
      if (ex.endTime) item["stopDate"] = parseIsoEpoch(ex.endTime);
      items.push(item);
    }
    if (params.maxResults && params.maxResults > 0) items = items.slice(0, params.maxResults);
    return { executions: items };
  }

  async stopExecution(params: {
    executionArn: string;
    error?: string;
    cause?: string;
  }): Promise<{ stopDate: number }> {
    const { execPath } = this.execPathFromArn(params.executionArn);
    const headers = this.outgoingHeaders("sfn.StopExecution");
    const resp = await this.transport.cancelExecution({ name: execPath, headers });
    return { stopDate: parseIsoEpoch(resp.endTime) };
  }

  private async resolveCallbackId(
    taskToken: string,
    headers: Record<string, string>,
  ): Promise<{ execArn: string; callbackId: string }> {
    const { execArn, callbackId } = this.decodeTaskToken(taskToken);
    if (callbackId) {
      if (execArn) {
        const { execPath } = this.execPathFromArn(execArn);
        const ex = await this.transport.getExecution({ name: execPath, headers });
        if (ex.state !== "ACTIVE") {
          throw new TaskTimedOut(`Execution is already ${ex.state}`);
        }
      }
      return { execArn, callbackId };
    }
    const { execPath, canonArn } = this.execPathFromArn(execArn);
    const ex = await this.transport.getExecution({ name: execPath, headers });
    if (ex.state !== "ACTIVE") {
      throw new TaskTimedOut(`Execution is already ${ex.state}`);
    }
    if (!ex.callbackId) {
      throw new InvalidToken("Execution does not have an active callback");
    }
    return { execArn: canonArn, callbackId: ex.callbackId };
  }

  async sendTaskSuccess(params: { taskToken: string; output: string }): Promise<Record<string, never>> {
    try {
      JSON.parse(params.output);
    } catch (err) {
      throw new InvalidOutput(`Invalid JSON output: ${String(err)}`);
    }
    const headers = this.outgoingHeaders("sfn.SendTaskSuccess");
    const { callbackId } = await this.resolveCallbackId(params.taskToken, headers);
    await this.transport.sendCallback({
      callbackId,
      payload: { ok: true, output: params.output },
      headers,
    });
    return {};
  }

  async sendTaskFailure(params: {
    taskToken: string;
    error?: string;
    cause?: string;
  }): Promise<Record<string, never>> {
    const headers = this.outgoingHeaders("sfn.SendTaskFailure");
    const { callbackId } = await this.resolveCallbackId(params.taskToken, headers);
    await this.transport.sendCallback({
      callbackId,
      payload: { ok: false, error: params.error ?? "TaskFailed", cause: params.cause ?? "" },
      headers,
    });
    return {};
  }

  async sendTaskHeartbeat(params: { taskToken: string }): Promise<Record<string, never>> {
    const headers = this.outgoingHeaders("sfn.SendTaskHeartbeat");
    const { execArn } = this.decodeTaskToken(params.taskToken);
    if (!execArn) throw new InvalidToken("taskToken missing execution reference");
    const { execPath } = this.execPathFromArn(execArn);
    await this.transport.sendHeartbeat({ executionName: execPath, headers });
    return {};
  }

  async describeStateMachine(params: { stateMachineArn: string }): Promise<Record<string, unknown>> {
    const wfId = this.workflowIdFromSmArn(params.stateMachineArn);
    const headers = this.outgoingHeaders("sfn.DescribeStateMachine");
    const wf = await this.transport.getWorkflow({ name: this.workflowPath(wfId), headers });
    return {
      stateMachineArn: this.smArn(wfId),
      name: wfId,
      status: wf.state || "ACTIVE",
      definition: wf.sourceContents ?? "",
      roleArn: `arn:aws:iam::${this.awsAccountId}:role/workflows-bridge-role`,
      type: "STANDARD",
      creationDate: parseIsoEpoch(wf.createTime),
    };
  }

  async createStateMachine(params: {
    name: string;
    definition: string;
    roleArn: string;
    type?: string;
  }): Promise<Record<string, unknown>> {
    if (!this.autoProvisionDev) {
      throw new AccessDeniedException();
    }
    const wfName = params.name.trim();
    if (!wfName) throw new ValidationException("name must not be empty");
    try {
      JSON.parse(params.definition);
    } catch (err) {
      throw new ValidationException(`Invalid state machine definition JSON: ${String(err)}`);
    }
    const headers = this.outgoingHeaders("sfn.CreateStateMachine");
    const wf = await this.transport.createWorkflow({
      parent: `projects/${this.projectId}/locations/${this.region}`,
      workflowId: wfName,
      sourceContents: params.definition,
      description: "Dev-provisioned workflow",
      headers,
    });
    return {
      stateMachineArn: this.smArn(wfName),
      creationDate: parseIsoEpoch(wf.createTime),
    };
  }
}
