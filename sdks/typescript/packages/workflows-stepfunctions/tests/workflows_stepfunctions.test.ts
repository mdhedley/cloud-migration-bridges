import { describe, expect, it } from "vitest";
import { SchemaMode } from "@gcp-migration-bridges/core";
import { ExecutionsClient } from "@google-cloud/workflows";
import {
  AccessDeniedException,
  ExecutionAlreadyExists,
  ExecutionDoesNotExist,
  InMemoryWorkflowsTransport,
  InvalidExecutionInput,
  InvalidOutput,
  InvalidToken,
  SFNBridgeClient,
  StateMachineDoesNotExist,
  TaskTimedOut,
  type WorkflowsTransport,
} from "../src/index.js";

describe("Stage 2 workflows-stepfunctions TypeScript SDK", () => {
  it("exposes ExecutionsClient .native escape hatch, SchemaMode, and audit actor redaction", async () => {
    const tr = new InMemoryWorkflowsTransport();
    const client = new SFNBridgeClient(undefined, { projectId: "prod-proj", transport: tr });

    expect(client.native).toBeInstanceOf(ExecutionsClient);
    expect(client.schemaMode).toBe(SchemaMode.BILINGUAL_NATIVE);
    expect(() => new SFNBridgeClient(undefined, { schemaMode: "BOGUS", transport: tr })).toThrow();

    const scoped = client.forAuditActor({
      actor: "alice@corp.com",
      oidcToken: "eyJ.ts-secret-jwt",
      reason: "order-saga",
    });
    expect(JSON.stringify(scoped.boundAuditActor)).not.toContain("ts-secret-jwt");

    await client.withAuditActor(
      { actor: "bob@corp.com", oidcToken: "eyJ.bob-ts-secret", reason: "checkout" },
      async () => {
        const res = await client.startExecution({
          stateMachineArn: "arn:aws:states:us-east-1:123456789012:stateMachine:orders",
          name: "exec-ts-1",
          input: '{"orderId":"ord-ts"}',
        });
        expect(res["executionArn"]).toBe(
          "arn:aws:states:us-east-1:000000000000:execution:orders:exec-1",
        );
      },
    );

    const startCall = tr.calls.find((c) => c.op === "createExecution");
    expect(startCall?.headers["X-Goog-Request-Reason"]).toContain("bob@corp.com");
    expect(startCall?.headers["X-Goog-Request-Reason"]).toContain("src=sfn.StartExecution");
    expect(startCall?.headers["Authorization"]).toBe("Bearer eyJ.bob-ts-secret");
  });

  it("handles idempotency, sync execution, describe, history, list, stop, and cpguard", async () => {
    const tr = new InMemoryWorkflowsTransport();
    tr.registerWorkflow({
      projectId: "acme-prod",
      region: "us-central1",
      workflowId: "orders",
      sourceContents: "main:\n  steps:\n    - ok:\n        return: done\n",
    });
    const client = new SFNBridgeClient(undefined, {
      projectId: "acme-prod",
      region: "us-central1",
      schemaMode: SchemaMode.STRICT_ENVELOPE,
      transport: tr,
    });
    const smArn = "arn:aws:states:us-east-1:123456789012:stateMachine:orders";

    await expect(
      client.startExecution({ stateMachineArn: smArn, name: "bad", input: "{bad" }),
    ).rejects.toThrow(InvalidExecutionInput);

    const st1 = await client.startExecution({
      stateMachineArn: smArn,
      name: "dup-ts",
      input: '{"b":2,"a":1}',
    });
    expect((st1["_bridgeMeta"] as Record<string, unknown>)["schemaMode"]).toBe(SchemaMode.STRICT_ENVELOPE);

    const st2 = await client.startExecution({
      stateMachineArn: smArn,
      name: "dup-ts",
      input: '{ "a": 1, "b": 2 }',
    });
    expect(st2["executionArn"]).toBe(st1["executionArn"]);
    expect(tr.calls.filter((c) => c.op === "createExecution")).toHaveLength(1);

    await expect(
      client.startExecution({ stateMachineArn: smArn, name: "dup-ts", input: '{"a":99}' }),
    ).rejects.toThrow(ExecutionAlreadyExists);

    const syncRes = await client.startSyncExecution({
      stateMachineArn: smArn,
      name: "sync-ts",
      input: '{"fast":true}',
    });
    expect(syncRes["status"]).toBe("SUCCEEDED");
    expect(JSON.parse(String(syncRes["output"]))).toEqual({
      status: "completed",
      input: { fast: true },
    });

    const desc = await client.describeExecution({ executionArn: String(st1["executionArn"]) });
    expect(desc["status"]).toBe("SUCCEEDED");

    const hist = await client.getExecutionHistory({ executionArn: String(st1["executionArn"]) });
    const types = hist.events.map((e) => e["type"]);
    expect(types[0]).toBe("ExecutionStarted");
    expect(types.at(-1)).toBe("ExecutionSucceeded");

    const listed = await client.listExecutions({ stateMachineArn: smArn, statusFilter: "SUCCEEDED" });
    expect(listed.executions).toHaveLength(2);
    expect((await client.listExecutions({ stateMachineArn: smArn, statusFilter: "RUNNING" })).executions).toHaveLength(0);

    const cbExec = await client.startExecution({
      stateMachineArn: smArn,
      name: "cancel-ts",
      input: '{"waitForCallback":true}',
    });
    await client.stopExecution({ executionArn: String(cbExec["executionArn"]) });
    expect(
      (await client.describeExecution({ executionArn: String(cbExec["executionArn"]) }))["status"],
    ).toBe("ABORTED");

    await expect(
      client.describeExecution({
        executionArn: "arn:aws:states:us-east-1:000000000000:execution:orders:missing",
      }),
    ).rejects.toThrow(ExecutionDoesNotExist);

    const sm = await client.describeStateMachine({ stateMachineArn: smArn });
    expect(sm["name"]).toBe("orders");
    await expect(
      client.createStateMachine({
        name: "blocked",
        definition: "{}",
        roleArn: "arn:aws:iam::0:role/r",
      }),
    ).rejects.toThrow(AccessDeniedException);
  });

  it("genuinely parses custom transport responses and handles callbacks, heartbeats, and dev DDL", async () => {
    let state = "ACTIVE";
    let result = "";
    const customTr: WorkflowsTransport = {
      async createExecution({ parent, argument }) {
        return {
          name: `${parent}/executions/custom-ts-88`,
          state,
          argument,
          startTime: "2026-11-29T10:00:00Z",
          callbackId: "cb-ts-88",
          callbackUrl: "https://example.invalid/cb/cb-ts-88",
        };
      },
      async getExecution({ name }) {
        return {
          name,
          state,
          argument: '{"orderId":"ts-88"}',
          result,
          startTime: "2026-11-29T10:00:00Z",
          endTime: state === "ACTIVE" ? undefined : "2026-11-29T10:01:00Z",
          callbackId: "cb-ts-88",
        };
      },
      async listExecutions() {
        return [];
      },
      async cancelExecution({ name }) {
        state = "CANCELLED";
        return { name, state, argument: "{}", startTime: "2026-11-29T10:00:00Z", endTime: "2026-11-29T10:01:00Z" };
      },
      async listStepEntries() {
        return [];
      },
      async sendCallback({ payload }) {
        state = payload["ok"] === false ? "FAILED" : "SUCCEEDED";
        result = String(payload["output"] ?? "");
        return { name: "custom", state, argument: "{}", startTime: "2026-11-29T10:00:00Z" };
      },
      async sendHeartbeat() {
        return { ok: true };
      },
      async getWorkflow() {
        throw new StateMachineDoesNotExist("missing");
      },
      async createWorkflow({ parent, workflowId }) {
        return {
          name: `${parent}/workflows/${workflowId}`,
          state: "ACTIVE",
          createTime: "2026-11-29T10:00:00Z",
          updateTime: "2026-11-29T10:00:00Z",
        };
      },
    };

    const client = new SFNBridgeClient(undefined, { transport: customTr, autoProvisionDev: true });
    const started = await client.startExecution({
      stateMachineArn: "arn:aws:states:us-east-1:123456789012:stateMachine:saga",
      input: '{"orderId":"ts-88"}',
    });
    expect(started["executionArn"]).toBe(
      "arn:aws:states:us-east-1:000000000000:execution:saga:custom-ts-88",
    );
    await client.sendTaskHeartbeat({ taskToken: String(started["taskToken"]) });

    const unpadded = Buffer.from(String(started["executionArn"]), "utf8")
      .toString("base64")
      .replace(/\+/g, "-")
      .replace(/\//g, "_")
      .replace(/=+$/, "");
    await expect(
      client.sendTaskSuccess({ taskToken: unpadded, output: "{bad" }),
    ).rejects.toThrow(InvalidOutput);
    await client.sendTaskSuccess({ taskToken: unpadded, output: '{"approved":true}' });

    const desc = await client.describeExecution({ executionArn: String(started["executionArn"]) });
    expect(desc["status"]).toBe("SUCCEEDED");
    expect(desc["output"]).toBe('{"approved":true}');

    await expect(
      client.sendTaskSuccess({ taskToken: unpadded, output: "{}" }),
    ).rejects.toThrow(TaskTimedOut);

    const created = await client.createStateMachine({
      name: "dev-wf",
      definition: '{"StartAt":"Ok","States":{"Ok":{"Type":"Pass","End":true}}}',
      roleArn: "arn:aws:iam::0:role/r",
    });
    expect(String(created["stateMachineArn"])).toContain(":stateMachine:dev-wf");

    const mem = new InMemoryWorkflowsTransport();
    const c2 = new SFNBridgeClient(undefined, { transport: mem });
    const fExec = await c2.startExecution({
      stateMachineArn: "arn:aws:states:us-east-1:123456789012:stateMachine:saga",
      input: '{"waitForCallback":true}',
    });
    const padded = Buffer.from(String(fExec["executionArn"]), "utf8")
      .toString("base64")
      .replace(/\+/g, "-")
      .replace(/\//g, "_");
    await c2.sendTaskFailure({
      taskToken: padded,
      error: "PaymentDeclined",
      cause: "insufficient funds",
    });
    const fDesc = await c2.describeExecution({ executionArn: String(fExec["executionArn"]) });
    expect(fDesc["status"]).toBe("FAILED");
    expect(String(fDesc["error"])).toContain("PaymentDeclined");
    await expect(c2.sendTaskHeartbeat({ taskToken: padded })).rejects.toThrow(TaskTimedOut);
    await expect(c2.sendTaskSuccess({ taskToken: "bad!token!", output: "{}" })).rejects.toThrow(InvalidToken);
    const anonSync = await c2.startSyncExecution({
      stateMachineArn: "arn:aws:states:us-east-1:123456789012:stateMachine:saga",
      input: '{"anon":true}',
    });
    expect(String(anonSync["executionArn"]).endsWith(`:${String(anonSync["name"])}`)).toBe(true);
  });
});
