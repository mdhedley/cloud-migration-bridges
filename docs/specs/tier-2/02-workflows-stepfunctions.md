# Tier-2 Bridge Specification 02: Stateful Orchestration & ASL Transpiler (`workflows-stepfunctions`)

| Metadata | Value |
| :--- | :--- |
| **Bridge ID / Slug** | `T2-02` / `workflows-stepfunctions` |
| **Feature ID** | `F28` (Wave 4 — `M5.4b`) + `F43` (ASL Conformance Corpus) |
| **Tier** | Tier-2 (Stateful Orchestration & Durable Workflows) |
| **Source Services** | AWS Step Functions (Standard & Express Workflows, Amazon States Language `.asl.json`, Task Token Callbacks) & Azure Logic Apps / Durable Functions Orchestrations |
| **Target GCP Services** | Google Cloud Workflows (`workflows.googleapis.com`, `workflowexecutions.googleapis.com` + Native Callbacks) & Google Cloud Tasks (Distributed Map / Delayed Dispatch) |
| **Stage 1 Binaries & Port** | Runtime Sidecar: `ghcr.io/mdhedley/cloud-migration-bridges/workflows-stepfunctions` (`127.0.0.1:8093`, `<22 MB`) + CLI: `bridge-asl-transpiler` |
| **Terraform Module** | `//terraform/modules/workflows-stepfunctions` |
| **Default Data Mode** | `BILINGUAL_NATIVE` (transpiles ASL directly to idiomatic Cloud Workflows YAML!) |
| **Default Identity & Audit Mode** | `FEDERATED_PRINCIPAL` (`VERIFIED_HMAC_MAPPING` & `127.0.0.1`-only `WORKLOAD_PASSTHROUGH` supported; `audit_profile = "mutations_and_denials"`) |

---

## 1. Executive Summary & Dual-Artifact Architecture

Migrating AWS Step Functions and Azure Logic Apps workloads requires bridging **two distinct lifecycle phases**:
1. **Build / IaC Time (`bridge-asl-transpiler` CLI):** Deterministically compiles Amazon States Language (`.asl.json`) state machines into clean, human-readable **Google Cloud Workflows YAML** (`.workflows.yaml`) deployed via `google_workflows_workflow`—avoiding slow, brittle interpreter-in-workflow anti-patterns.
2. **Production Runtime (`workflows-stepfunctions` `:8093` Sidecar & Direct Stage 3 Cutover):** Translates live microservice calls (`StartExecution`, `StartSyncExecution`, `DescribeExecution`, `GetExecutionHistory`, `SendTaskSuccess`, `SendTaskFailure`, `SendTaskHeartbeat`, `StopExecution`) across **both** `AWSStepFunctions.*` and `AmazonStatesService.*` JSON-RPC 1.0 targets into Google Cloud Workflows Executions v1 RPCs and callback webhook resumptions, with optional `sdks/*/core` (`Stage2SDKConfig` / `Stage2Envelope`) helpers for Stage 3 native cutover.

### 1.1 Go Workspace & Package Blueprint (`bridges/`)

```text
bridges/
├── cmd/
│   ├── workflows-stepfunctions/
│   │   └── main.go                     # Boots Stage 1 runtime wire bridge on 127.0.0.1:8093
│   └── bridge-asl-transpiler/
│       └── main.go                     # Standalone zero-CGO CLI compiling .asl.json -> .workflows.yaml
└── internal/workflows/
    ├── asl/
    │   ├── parser.go                   # Strict ASL JSON parser & structural validator (zero panics!)
    │   ├── compiler.go                 # Emits Cloud Workflows YAML (main/steps/switch/parallel/try/callbacks)
    │   ├── jsonpath.go                 # 5-stage ASL I/O path pipeline + 18 States.* intrinsic compilers
    │   └── asl_test.go                 # Unit + F43 conformance tests
    ├── config.go                       # WORKFLOWS_ENDPOINT, ARN-to-Workflow resolver, idempotency TTL
    ├── handler.go                      # Dual X-Amz-Target (AWSStepFunctions.* & AmazonStatesService.*) handler
    ├── tasktoken.go                    # Base64url + optional HMAC-SHA256 taskToken codec ({execArn, callbackUrl})
    ├── idempotency.go                  # 90-day (stateMachineArn, name) -> input SHA-256 deduplication store
    ├── backend.go                      # Execution & Callback backend interface
    ├── backend_gcp.go                  # Cloud Workflows Executions v1 REST/gRPC client (compatible with mockgcp!)
    ├── backend_memory.go               # In-memory state machine & callback execution store for Layer 1 tests
    └── workflows_test.go               # Layer 1/2 unit & wire parity tests
```

---

## 2. Build-Time Component: `bridge-asl-transpiler` CLI Specification

### 2.1 Dual CLI Invocation Contract (Mandatory for CI & `E2E-T1-F28-03` / `E2E-T2-F28-02`)

`bridges/cmd/bridge-asl-transpiler/main.go` (built via `go -C bridges build -o ../bin/bridge-asl-transpiler ./cmd/bridge-asl-transpiler`) MUST accept **both** invocation styles seamlessly:

```bash
# Form 1 — Positional CLI (writes YAML to stdout by default, or to -o / --output if provided):
bridge-asl-transpiler ./order-saga.asl.json
bridge-asl-transpiler ./order-saga.asl.json -o ./order-saga.workflows.yaml

# Form 2 — Subcommand CLI:
bridge-asl-transpiler transpile --input ./order-saga.asl.json --output ./order-saga.workflows.yaml [--strict]
```

#### Validation & Error Handling Invariants (`E2E-T2-F28-02`)
- **Malformed JSON:** Exits with code `1` (never `0`, never `panic:`), printing `asl parse error: invalid JSON: ...` to `stderr`.
- **Missing `StartAt` / Dangling `Next` / Unknown State `Type`:** Exits with code `1` (never CLI usage error), printing `unsupported or invalid ASL state type "<Type>" in state "<StateName>"` to `stderr`.
- **Payload Accumulation Warning:** Emits a structured comment/warning when `ResultPath` appends inside unbounded loops approaching Cloud Workflows' `512 KiB` variable memory ceiling.

### 2.2 Complete ASL-to-Cloud-Workflows YAML Compilation Matrix

Every generated document begins with `main:\n  params: [input]\n  steps:` and compiles each ASL `State` deterministically:

| ASL State `Type` & Construct | Generated Google Cloud Workflows YAML Structure |
| :--- | :--- |
| **`Task`** (Standard HTTP / Lambda ARN) | `- <stateName>:\n    try:\n      steps:\n        - invoke_<stateName>:\n            call: http.post\n            args:\n              url: <resolved_cloud_run_url>\n              auth:\n                type: OIDC\n              body: ${...}` |
| **`Task` (`*.waitForTaskToken`)** | Emits native Cloud Workflows callback steps:<br>1. `call: events.create_callback_endpoint` (`result: cb_<state>`)<br>2. `call: http.post` / `googleapis.pubsub.v1.projects.topics.publish` injecting `${base64.encode( text.encode( json.encode_to_string({"callbackUrl": cb_<state>.url}) ) )}` for `$$.Task.Token`<br>3. `call: events.await_callback` (`args: { callback: ${cb_<state>}, timeout: <HeartbeatSeconds|TimeoutSeconds|31536000> }`) |
| **`Choice`** (`Choices[]` + `Default`) | `- <stateName>:\n    switch:\n      - condition: ${<compiled_expr_1>}\n        next: <Next1>\n    next: <Default>`<br>Supports `StringEquals`, `StringMatches`, `NumericEquals`/`GreaterThan`/`LessThan`/`GreaterThanEquals`/`LessThanEquals`, `BooleanEquals`, `Timestamp*`, `*Path` variants, `IsPresent`, `IsNull`, `IsString`, `IsNumeric`, `IsBoolean`, and recursive `And`, `Or`, `Not`. |
| **`Wait`** (`Seconds`, `SecondsPath`, `Timestamp`, `TimestampPath`) | `- <stateName>:\n    call: sys.sleep\n    args:\n      seconds: <N>` (or `sys.sleep_until` for ISO-8601 timestamps). |
| **`Parallel`** (`Branches[]`) | `- <stateName>:\n    parallel:\n      shared: [parallel_out_<state>]\n      branches:\n        - branch_0:\n            steps: [...]` |
| **`Map`** (Inline `Iterator` / `ItemProcessor`) | `- <stateName>:\n    parallel:\n      concurrency_limit: <MaxConcurrency|20>\n      for:\n        value: map_item\n        index: map_idx\n        in: ${<ItemsPath>}\n        steps: [...]` |
| **`Retry` & `Catch`** | Wraps step block in `try:` + optional `retry: { predicate: ..., max_retries: <MaxAttempts>, backoff: { initial_delay: <IntervalSeconds>, max_delay: 300, multiplier: <BackoffRate> } }` + `except:\n  as: task_err\n  steps:` routing `States.ALL` / matched error codes to `next: <Catch.Next>`. |
| **`Pass` / `Succeed` / `Fail`** | `assign:` (applying `Result` / `Parameters` / `ResultPath`), `return: ${state_data}`, or `raise: {"error": "<Error>", "cause": "<Cause>"}`. |
| **5-Stage ASL I/O Pipeline & `States.*` Intrinsics** | Compiles `InputPath` → `Parameters` (`.$` dynamic evaluation) → Task/Branch execution → `ResultSelector` → `ResultPath` (`null` discards output; `$` replaces; `$.sub` merges) → `OutputPath`, plus `States.Format`, `States.StringToJson`, `States.JsonToString`, `States.Array`, `States.ArrayPartition`, `States.ArrayContains`, `States.ArrayRange`, `States.ArrayGetItem`, `States.ArrayLength`, `States.ArrayUnique`, `States.Base64Encode`, `States.Base64Decode`, `States.Hash`, `States.JsonMerge`, `States.MathRandom`, `States.MathAdd`, `States.StringSplit`, and `States.UUID`. |

---

## 3. Runtime Wire-Protocol Bridge Specification (`:8093`)

### 3.1 Environment Variables & Dual `X-Amz-Target` Dispatch

```bash
AWS_ENDPOINT_URL_STATES=http://127.0.0.1:8093
AWS_ENDPOINT_URL_STS=http://127.0.0.1:8093
WORKFLOWS_ENDPOINT=https://workflowexecutions.googleapis.com # Overridden by MOCKGCP_URL in Layer 2 / E2E
```

- **Mandatory Dual Target Prefix (`E2E-T1-F28-02`):** `handler.go` MUST accept `POST /` (`Content-Type: application/x-amz-json-1.0`) with **either** `X-Amz-Target: AWSStepFunctions.<Action>` **or** `X-Amz-Target: AmazonStatesService.<Action>`, plus AWS STS `Action=AssumeRole*` on the same port.

### 3.2 Operation-by-Operation Translation & Wire Error Semantics

| Action | Request Payload | Cloud Workflows (`workflowexecutions/v1`) Mapping & Wire Contract |
| :--- | :--- | :--- |
| **`StartExecution`** | `{"stateMachineArn": "...", "name": "optional", "input": "{...}"}` | 1. **Validate `input` JSON (`E2E-T2-F28-02`):** If `input` is non-empty and not valid JSON, immediately return HTTP **`400`** `{"__type": "com.amazonaws.swf.service.v2.model#InvalidExecutionInput", "message": "Invalid State Machine Execution Input: ..."}`.<br>2. **Name Idempotency Check (`E2E-T2-F28-02`):** Extract workflow ID from `stateMachineArn` (`arn:aws:states:{r}:{acct}:stateMachine:{wfName}`). If `name` is provided and `(stateMachineArn, name)` already ran within the 90-day window: if `sha256(canonical(input))` matches and execution is active/succeeded, return idempotent **`200`** `{executionArn, startDate}`; if `input` **differs**, return HTTP **`400`** `{"__type": "com.amazonaws.swf.service.v2.model#ExecutionAlreadyExists", "message": "Execution Already Exists: ..."}`!<br>3. **Execute:** `POST /v1/projects/{p}/locations/{l}/workflows/{wfName}/executions` with `{"argument": input}`. Return `200` `{"executionArn": "arn:aws:states:{r}:{acct}:execution:{wfName}:{execId}", "startDate": <epoch_float_seconds>}` (plus `"taskToken"` helper field if `callbackId` is immediately issued in mock/callback mode). |
| **`StartSyncExecution`** | `{"stateMachineArn": "...", "name": "...", "input": "{...}"}` | Creates execution and polls/awaits completion (`10ms` → `200ms` exponential backoff up to `5m`), returning `{"executionArn": "...", "stateMachineArn": "...", "status": "SUCCEEDED"|"FAILED"|"TIMED_OUT", "startDate": ..., "stopDate": ..., "input": "...", "output": "..."}`. |
| **`DescribeExecution`** | `{"executionArn": "..."}` | `GET /v1/projects/{p}/locations/{l}/workflows/{wfName}/executions/{execId}`. Maps Cloud Workflows `state` (`ACTIVE` → `"RUNNING"`, `SUCCEEDED` → `"SUCCEEDED"`, `FAILED` → `"FAILED"`, `CANCELLED` → `"ABORTED"`), returning `{"executionArn", "stateMachineArn", "name", "status", "startDate", "stopDate", "input", "output"}`. |
| **`GetExecutionHistory`** | `{"executionArn": "...", "maxResults": 100, "reverseOrder": false}` | Calls `GET .../executions/{execId}` + `GET .../executions/{execId}/stepEntries`. Synthesizes ordered Step Functions history events starting with `{"id": 1, "type": "ExecutionStarted", "timestamp": ..., "executionStartedEventDetails": {"input": ...}}`, per-step `TaskStateEntered`/`TaskStateExited`, and terminal `ExecutionSucceeded`/`ExecutionFailed`/`ExecutionAborted`. |
| **`ListExecutions`** | `{"stateMachineArn": "...", "statusFilter": "RUNNING"}` | `GET /v1/.../workflows/{wfName}/executions` filtered by mapped status, returning `{"executions": [...]}`. |
| **`StopExecution`** | `{"executionArn": "...", "error": "...", "cause": "..."}` | `POST /v1/.../executions/{execId}:cancel` → `{"stopDate": <epoch_float_seconds>}`. |
| **`SendTaskSuccess`** | `{"taskToken": "...", "output": "{...}"}` | Validates `output` is valid JSON (`400 InvalidOutput` if malformed). Decodes `taskToken` (supporting both structured JSON/HMAC-sealed callback URLs and `E2E-T4-12` base64url `executionArn` tokens mapped to active `callbackId` → `POST /_mockgcp/workflows/callbacks/{callbackId}` or live Cloud Workflows `callbackUrl`), waking the suspended workflow with `output` and returning `200 {}`. |
| **`SendTaskFailure`** | `{"taskToken": "...", "error": "...", "cause": "..."}` | Invokes callback endpoint with `{"ok": false, "error": error, "cause": cause}` → `200 {}`. |
| **`SendTaskHeartbeat`** | `{"taskToken": "..."}` | Checks execution is still `ACTIVE` (`400 TaskTimedOut` if `CANCELLED`/`FAILED`/`SUCCEEDED`) and updates lease heartbeat timestamp → `200 {}`. |
| **`DescribeStateMachine` / `ListStateMachines`** | Discovery Read | `discovery_only`: Synthesizes response from configured workflow catalog / `GET /v1/projects/{p}/locations/{l}/workflows`. |
| **`CreateStateMachine` / `UpdateStateMachine` / `DeleteStateMachine`** | Mutating DDL | `cpguard`: Blocked (`400 AccessDeniedException` with `X-Bridge-Error-Origin: bridge-cpguard`) when `AUTO_PROVISION_DEV=false`. |

---

## 4. Stage 1 &rarr; Stage 3 Direct Cutover, `sdks/*/core` & Composable Terraform Module

### 4.1 Stage 1 &rarr; Stage 3 + Shared `sdks/*/core` Helper

Because `workflows-stepfunctions` is a **Tier-B** bridge, there are no separate Stage 2 Workflows wrapper packages. Workloads graduate directly from the **Stage 1 Go Gateway** (`:8093`) to **native Google Cloud Workflows SDKs** (`resources_only`), optionally wrapping the native Workflows client with `Stage2Envelope` + `Stage2SDKConfig` from `sdks/*/core`:

| Language | `core` Package Coordinates | Native GCP Client (`.native`) & Audit Helper |
| :--- | :--- | :--- |
| **Python** | `cloud-migration-bridges-core` (`sdks/python/packages/core`) | `google.cloud.workflows.executions_v1.ExecutionsClient` (`Stage2Envelope`, `Stage2SdkConfig`, `with_audit_actor(...)`) |
| **TypeScript** | `@cloud-migration-bridges/core` (`sdks/typescript/packages/core`) | `@google-cloud/workflows` (`ExecutionsClient`, `Stage2Envelope`, `loadStage2SdkConfigFromEnv`) |
| **Java 21** | `io.github.mdhedley:core` (`sdks/java/core`) | `com.google.cloud.workflows.executions.v1.ExecutionsClient` (`Stage2Envelope`, `Stage2SdkConfig`, `withAuditActor(...)`) |
| **C# / .NET 8** | `CloudMigrationBridges.Core` (`sdks/dotnet/src/CloudMigrationBridges.Core`) | `Google.Cloud.Workflows.Executions.V1.ExecutionsClient` (`Stage2Envelope`, `Stage2SdkConfig`, `WithAuditActor(...)`) |
| **Go 1.24** | `github.com/mdhedley/cloud-migration-bridges/sdks/go/core` (`sdks/go/core`) | `cloud.google.com/go/workflows/executions/apiv1` (`NewStage2Envelope`, `LoadStage2SDKConfigFromEnv`, `core.WithAuditActor(ctx, ...)`) |

### 4.2 Terraform Module (`terraform/modules/workflows-stepfunctions/`)

Wraps `../_shared` (`listen_port = 8093`, `source_cloud = "multi-cloud"`) and provisions:
- `google_workflows_workflow` resources populated from transpiled `.workflows.yaml` definitions (`workflows` map input).
- Optional `google_cloud_tasks_queue` for Distributed Map / high-fanout rate-limited dispatches (`enable_distributed_map_queue = true`).
- Least-privilege IAM bindings (`roles/workflows.invoker`, `roles/workflows.viewer`, and conditional `roles/cloudtasks.enqueuer`).
- Hermetic `tests/module.tftest.hcl` verifying `sidecar_spec`, `cloud_run_internal`, `resources_only`, and rejecting `cloud_run_internal` + `WORKLOAD_PASSTHROUGH` (`E2E-T1-F28-05`, `E2E-T2-F28-05`).

---

## 5. Mandatory Verification Gates

1. `go -C bridges test -race ./internal/workflows/... ./cmd/bridge-asl-transpiler/...`
2. `F43` ASL conformance corpus (`make test-asl-events` across `Choice`, `Retry`/`Catch`, `Parallel`, `Map`, 5-stage I/O paths, and 18 `States.*` intrinsics).
3. All 5 `sdks/*/core` test suites + `terraform test` in `terraform/modules/workflows-stepfunctions`.
4. Opaque-box E2E tests: `E2E-T1-F28-02`, `E2E-T1-F28-03`, `E2E-T1-F28-05`, `E2E-T2-F28-02`, `E2E-T2-F28-05`, and `E2E-T4-12`.
