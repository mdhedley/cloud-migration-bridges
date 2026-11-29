import {
  ExecutionDoesNotExist,
  InvalidToken,
  StateMachineDoesNotExist,
  TaskTimedOut,
} from "./errors.js";

export interface WorkflowExecutionRecord {
  readonly name: string;
  readonly state: string;
  readonly argument: string;
  readonly result?: string;
  readonly startTime: string;
  readonly endTime?: string;
  readonly callLogLevel?: string;
  readonly callbackId?: string;
  readonly callbackUrl?: string;
  readonly error?: { readonly payload?: string; readonly context?: string };
}

export interface StepEntryRecord {
  readonly step: string;
  readonly routine: string;
  readonly state: string;
  readonly createTime: string;
  readonly updateTime: string;
}

export interface WorkflowDefinitionRecord {
  readonly name: string;
  readonly state: string;
  readonly revisionId?: string;
  readonly createTime: string;
  readonly updateTime: string;
  readonly description?: string;
  readonly sourceContents?: string;
}

export interface RecordedWorkflowsCall {
  readonly op: string;
  readonly target: string;
  readonly headers: Record<string, string>;
}

export interface WorkflowsTransport {
  createExecution(params: {
    parent: string;
    argument: string;
    callLogLevel: string;
    headers: Record<string, string>;
  }): Promise<WorkflowExecutionRecord>;

  getExecution(params: {
    name: string;
    headers: Record<string, string>;
  }): Promise<WorkflowExecutionRecord>;

  listExecutions(params: {
    parent: string;
    headers: Record<string, string>;
  }): Promise<WorkflowExecutionRecord[]>;

  cancelExecution(params: {
    name: string;
    headers: Record<string, string>;
  }): Promise<WorkflowExecutionRecord>;

  listStepEntries(params: {
    parent: string;
    headers: Record<string, string>;
  }): Promise<StepEntryRecord[]>;

  sendCallback(params: {
    callbackId: string;
    payload: Record<string, unknown>;
    headers: Record<string, string>;
  }): Promise<WorkflowExecutionRecord>;

  sendHeartbeat(params: {
    executionName: string;
    headers: Record<string, string>;
  }): Promise<Record<string, unknown>>;

  getWorkflow(params: {
    name: string;
    headers: Record<string, string>;
  }): Promise<WorkflowDefinitionRecord>;

  createWorkflow(params: {
    parent: string;
    workflowId: string;
    sourceContents: string;
    description: string;
    headers: Record<string, string>;
  }): Promise<WorkflowDefinitionRecord>;
}

export class InMemoryWorkflowsTransport implements WorkflowsTransport {
  private seq = 0;
  private cbSeq = 0;
  private readonly defaultResult?: string;
  readonly calls: RecordedWorkflowsCall[] = [];
  readonly workflows = new Map<string, WorkflowDefinitionRecord>();
  readonly executions = new Map<string, WorkflowExecutionRecord>();
  readonly stepEntries = new Map<string, StepEntryRecord[]>();
  readonly callbacks = new Map<string, string>();
  readonly heartbeats = new Map<string, string>();
  nextError?: Error;

  constructor(options: { readonly defaultResult?: string } = {}) {
    this.defaultResult = options.defaultResult;
  }

  private checkError(): void {
    if (this.nextError) {
      const err = this.nextError;
      this.nextError = undefined;
      throw err;
    }
  }

  registerWorkflow(params: {
    projectId: string;
    region: string;
    workflowId: string;
    sourceContents?: string;
    description?: string;
  }): WorkflowDefinitionRecord {
    const name = `projects/${params.projectId}/locations/${params.region}/workflows/${params.workflowId}`;
    const now = new Date().toISOString();
    const rec: WorkflowDefinitionRecord = {
      name,
      state: "ACTIVE",
      revisionId: "000001-a1b",
      createTime: now,
      updateTime: now,
      description: params.description ?? "",
      sourceContents:
        params.sourceContents ?? "main:\n  params: [input]\n  steps:\n    - ok:\n        return: ${input}\n",
    };
    this.workflows.set(name, rec);
    return rec;
  }

  async createExecution(params: {
    parent: string;
    argument: string;
    callLogLevel: string;
    headers: Record<string, string>;
  }): Promise<WorkflowExecutionRecord> {
    this.calls.push({ op: "createExecution", target: params.parent, headers: { ...params.headers } });
    this.checkError();

    this.seq += 1;
    const execId = `exec-${this.seq}`;
    const execName = `${params.parent}/executions/${execId}`;
    const now = new Date().toISOString();

    const wantsCallback =
      params.argument.includes("waitForCallback") ||
      params.argument.includes("callback") ||
      params.argument.includes("waitForTaskToken");

    const steps: StepEntryRecord[] = [
      {
        step: "init_state",
        routine: "main",
        state: "STATE_SUCCEEDED",
        createTime: now,
        updateTime: now,
      },
    ];

    let record: WorkflowExecutionRecord;
    if (wantsCallback) {
      this.cbSeq += 1;
      const cbId = `cb-${this.cbSeq}`;
      const cbUrl = `https://workflowexecutions.googleapis.com/v1/${execName}/callbacks/${cbId}`;
      this.callbacks.set(cbId, execName);
      steps.push({
        step: "await_task_callback",
        routine: "main",
        state: "STATE_IN_PROGRESS",
        createTime: now,
        updateTime: now,
      });
      record = {
        name: execName,
        state: "ACTIVE",
        argument: params.argument,
        result: "",
        startTime: now,
        callLogLevel: params.callLogLevel,
        callbackId: cbId,
        callbackUrl: cbUrl,
      };
    } else {
      const resultVal =
        this.defaultResult ??
        JSON.stringify({ status: "completed", input: JSON.parse(params.argument || "{}") as unknown });
      steps.push({
        step: "complete",
        routine: "main",
        state: "STATE_SUCCEEDED",
        createTime: now,
        updateTime: now,
      });
      record = {
        name: execName,
        state: "SUCCEEDED",
        argument: params.argument,
        result: resultVal,
        startTime: now,
        endTime: now,
        callLogLevel: params.callLogLevel,
      };
    }

    this.executions.set(execName, record);
    this.stepEntries.set(execName, steps);
    return { ...record };
  }

  async getExecution(params: {
    name: string;
    headers: Record<string, string>;
  }): Promise<WorkflowExecutionRecord> {
    this.calls.push({ op: "getExecution", target: params.name, headers: { ...params.headers } });
    this.checkError();
    const rec = this.executions.get(params.name);
    if (!rec) {
      throw new ExecutionDoesNotExist(`Execution not found: ${params.name}`);
    }
    return { ...rec };
  }

  async listExecutions(params: {
    parent: string;
    headers: Record<string, string>;
  }): Promise<WorkflowExecutionRecord[]> {
    this.calls.push({ op: "listExecutions", target: params.parent, headers: { ...params.headers } });
    this.checkError();
    const prefix = `${params.parent}/executions/`;
    const items: WorkflowExecutionRecord[] = [];
    for (const [k, v] of this.executions.entries()) {
      if (k.startsWith(prefix)) {
        items.push({ ...v });
      }
    }
    return items;
  }

  async cancelExecution(params: {
    name: string;
    headers: Record<string, string>;
  }): Promise<WorkflowExecutionRecord> {
    this.calls.push({ op: "cancelExecution", target: params.name, headers: { ...params.headers } });
    this.checkError();
    const rec = this.executions.get(params.name);
    if (!rec) {
      throw new ExecutionDoesNotExist(`Execution not found: ${params.name}`);
    }
    const now = new Date().toISOString();
    const updated: WorkflowExecutionRecord = {
      ...rec,
      state: "CANCELLED",
      endTime: now,
    };
    this.executions.set(params.name, updated);
    const steps = this.stepEntries.get(params.name) ?? [];
    steps.push({
      step: "cancelled",
      routine: "main",
      state: "STATE_CANCELLED",
      createTime: now,
      updateTime: now,
    });
    this.stepEntries.set(params.name, steps);
    return { ...updated };
  }

  async listStepEntries(params: {
    parent: string;
    headers: Record<string, string>;
  }): Promise<StepEntryRecord[]> {
    this.calls.push({ op: "listStepEntries", target: params.parent, headers: { ...params.headers } });
    this.checkError();
    if (!this.executions.has(params.parent)) {
      throw new ExecutionDoesNotExist(`Execution not found: ${params.parent}`);
    }
    return [...(this.stepEntries.get(params.parent) ?? [])];
  }

  async sendCallback(params: {
    callbackId: string;
    payload: Record<string, unknown>;
    headers: Record<string, string>;
  }): Promise<WorkflowExecutionRecord> {
    this.calls.push({ op: "sendCallback", target: params.callbackId, headers: { ...params.headers } });
    this.checkError();
    const execName = this.callbacks.get(params.callbackId);
    if (!execName) {
      throw new InvalidToken(`Unknown callback id: ${params.callbackId}`);
    }
    const rec = this.executions.get(execName);
    if (!rec) {
      throw new ExecutionDoesNotExist(`Execution not found: ${execName}`);
    }
    if (rec.state !== "ACTIVE") {
      throw new TaskTimedOut(`Execution ${execName} is already ${rec.state}`);
    }
    const now = new Date().toISOString();
    const steps = this.stepEntries.get(execName) ?? [];
    let updated: WorkflowExecutionRecord;
    if (params.payload["ok"] === false) {
      const errCode = String(params.payload["error"] ?? "TaskFailed");
      const cause = String(params.payload["cause"] ?? "");
      updated = {
        ...rec,
        state: "FAILED",
        endTime: now,
        error: {
          context: cause,
          payload: JSON.stringify({ error: errCode, cause }),
        },
      };
      steps.push({
        step: "await_task_callback",
        routine: "main",
        state: "STATE_FAILED",
        createTime: now,
        updateTime: now,
      });
    } else {
      const rawOut = params.payload["output"];
      updated = {
        ...rec,
        state: "SUCCEEDED",
        endTime: now,
        result: typeof rawOut === "string" ? rawOut : JSON.stringify(rawOut),
      };
      steps.push({
        step: "await_task_callback",
        routine: "main",
        state: "STATE_SUCCEEDED",
        createTime: now,
        updateTime: now,
      });
    }
    this.executions.set(execName, updated);
    this.stepEntries.set(execName, steps);
    return { ...updated };
  }

  async sendHeartbeat(params: {
    executionName: string;
    headers: Record<string, string>;
  }): Promise<Record<string, unknown>> {
    this.calls.push({ op: "sendHeartbeat", target: params.executionName, headers: { ...params.headers } });
    this.checkError();
    const rec = this.executions.get(params.executionName);
    if (!rec) {
      throw new ExecutionDoesNotExist(`Execution not found: ${params.executionName}`);
    }
    if (rec.state !== "ACTIVE") {
      throw new TaskTimedOut(`Execution ${params.executionName} is not ACTIVE (${rec.state})`);
    }
    const ts = new Date().toISOString();
    this.heartbeats.set(params.executionName, ts);
    return { execution: params.executionName, heartbeatTime: ts };
  }

  async getWorkflow(params: {
    name: string;
    headers: Record<string, string>;
  }): Promise<WorkflowDefinitionRecord> {
    this.calls.push({ op: "getWorkflow", target: params.name, headers: { ...params.headers } });
    this.checkError();
    const wf = this.workflows.get(params.name);
    if (!wf) {
      throw new StateMachineDoesNotExist(`Workflow not found: ${params.name}`);
    }
    return { ...wf };
  }

  async createWorkflow(params: {
    parent: string;
    workflowId: string;
    sourceContents: string;
    description: string;
    headers: Record<string, string>;
  }): Promise<WorkflowDefinitionRecord> {
    this.calls.push({
      op: "createWorkflow",
      target: `${params.parent}/workflows/${params.workflowId}`,
      headers: { ...params.headers },
    });
    this.checkError();
    const name = `${params.parent}/workflows/${params.workflowId}`;
    const now = new Date().toISOString();
    const rec: WorkflowDefinitionRecord = {
      name,
      state: "ACTIVE",
      revisionId: "000001-dev",
      createTime: now,
      updateTime: now,
      description: params.description,
      sourceContents: params.sourceContents,
    };
    this.workflows.set(name, rec);
    return { ...rec };
  }
}
