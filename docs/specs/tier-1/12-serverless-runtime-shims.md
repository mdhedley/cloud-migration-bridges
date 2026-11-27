# Tier-1 Bridge Specification 12: Serverless Runtime & Event Adapter Shims (`aws-lambda-shim` & `azure-functions-shim`)

| Metadata | Value |
| :--- | :--- |
| **Bridge Slugs** | `aws-lambda-shim`, `azure-functions-shim` (Unified Module: `serverless-shim`) |
| **Tier** | Tier-1 (Serverless Compute & Event-Driven Execution) |
| **Source Services** | AWS Lambda (Container Images, Zip Handlers, Runtime & Extensions APIs), Azure Functions v4 / Isolated Worker (.NET, Node.js, Python, Java) |
| **Target GCP Services** | Google Cloud Run, Cloud Run Functions, Eventarc, Cloud Load Balancing, Cloud Pub/Sub, Cloud Scheduler, Cloud Tasks |
| **Stage 1 Binaries** | `gcr.io/gcp-migration-bridges/aws-lambda-shim` (`<18 MB` Go), `gcr.io/gcp-migration-bridges/azure-functions-shim` (`<24 MB` Go) |
| **Terraform Module** | `//terraform/modules/serverless-shim` |
| **Default Data Mode** | `BILINGUAL_NATIVE` (`STRICT_ENVELOPE` opt-in) |
| **Default Identity & Audit Mode** | Cloud Run OIDC Invoker + `FEDERATED_PRINCIPAL` (`VERIFIED_HMAC_MAPPING` & `127.0.0.1`-only `WORKLOAD_PASSTHROUGH` supported) |

---

## 1. Architectural Premise: The Exact Inverse of `aws-lambda-web-adapter`

AWS maintains the popular open-source `aws-lambda-web-adapter` project, which wraps standard HTTP web servers (`8080`) so they can run inside AWS Lambda by converting Lambda Runtime API polling loops into localhost HTTP requests.

**`aws-lambda-shim` and `azure-functions-shim` implement the exact architectural inverse**: they wrap unmodified serverless function handlers (`def handler(event, context)`, `export const handler = async (event, context)`, `RequestHandler<I, O>`, `[Function("...")]`) and their official language runtime workers (`aws-lambda-ric` and Azure Functions Isolated Worker) so they run natively as standard HTTP / CloudEvents containers on **Google Cloud Run** and **Cloud Run Functions**—with **zero handler code modifications**.

```mermaid
flowchart LR
    subgraph Ingress["GCP Event & HTTP Sources"]
        CLB["Cloud Load Balancing / Direct HTTPS (OIDC / JWT / SigV4)"]
        EA["Eventarc (GCS, Firestore, Custom + ce-actorsubject)"]
        PS["Cloud Pub/Sub Push (DLQ-backed + OIDC)"]
        CS["Cloud Scheduler (OIDC Cron)"]
    end

    subgraph Pod["Cloud Run Instance (maxInstanceRequestConcurrency = 1 Default)"]
        Shim["Go Serverless Shim (:8080 External / :9001 Internal)"]
        Worker["Unmodified Lambda RIC or Azure Functions Worker"]
        Sidecar["Optional Data Sidecars (127.0.0.1: FEDERATED_PRINCIPAL)"]
        Shim <-->|"Runtime API (HTTP) or Worker gRPC"| Worker
        Worker -->|"SigV4 (STS) / Entra Bearer / Actor Token"| Sidecar
    end

    CLB --> Shim
    EA --> Shim
    PS --> Shim
    CS --> Shim
    Sidecar -->|"Federated Principal / ADC + Audit Headers"| GCP["Firestore / GCS / Pub/Sub / Secret Manager"]
```

### 1.1 Three-Stage Evolution Path

1. **Stage 1 (Zero-Code Runtime & Event Shim)**: Deploy existing AWS Lambda container images (`public.ecr.aws/lambda/*`), packaged Lambda `.zip` artifacts, or Azure Functions worker containers directly onto Cloud Run. The Go shim translates Cloud Run HTTP requests, Eventarc CloudEvents, Pub/Sub Push deliveries, and Cloud Scheduler triggers into exact AWS Lambda `event` + `context` payloads or Azure Functions `InvocationRequest` bindings. When paired with Tier-1 data-plane sidecars (`127.0.0.1`), a function reading S3, querying DynamoDB, decrypting KMS keys, and returning an API Gateway v2 response runs on GCP with **zero lines of application code changed**.
2. **Stage 2 (Typed Event/Handler Wrapper SDKs + `.native`)**: Lightweight adapters in **Python, TypeScript/Node.js, Java, C#/.NET, and Go** allow teams to remove the external Runtime API / Worker process wrapper, mount existing handler functions directly inside standard Cloud Run HTTP frameworks or Google Cloud Functions Framework (unlocking safe multi-concurrency `>1` once global state is audited), and inspect `.native` (`CloudEvent`, raw `http.Request`, GCP Cloud Trace span) incrementally.
3. **Stage 3 (Pure Native Cloud Run / Cloud Run Functions)**: Idiomatic HTTP microservices and CloudEvents handlers consuming native `google.cloud.*` events and Google Cloud SDKs directly against the same `BILINGUAL_NATIVE` buckets, topics, and databases.

### 1.2 Identity, Principal Attribution & Architectural Boundaries

In alignment with [`06-identity-and-audit-architecture.md`](../../architecture/06-identity-and-audit-architecture.md), serverless shims preserve cryptographic caller attribution from ingress through downstream GCP data access:
- **Event-Driven Ingress (Eventarc, Pub/Sub Push, Cloud Scheduler)**: Authenticates to Cloud Run via Google-signed OIDC JWTs (`roles/run.invoker`), extracting upstream signed `ce-actorsubject` attributes when present so async workflows retain original actor lineage in `bridge.audit.v1` logs.
- **Synchronous HTTP Ingress (`FEDERATED_PRINCIPAL` & `VERIFIED_HMAC_MAPPING`)**:
  - **JWT Authorizer Parity**: Verifies incoming `Authorization: Bearer <JWT>` against configured Entra ID / Cognito / Identity Platform JWKS keys (`<0.05 ms` cached), populating verified `requestContext.authorizer.jwt.claims` on synthesized API Gateway v2 events (rejecting invalid tokens with `401 Unauthorized` + `DENY` audit log) and exposing the verified token for co-located `FEDERATED_PRINCIPAL` sidecars (`X-Bridge-Actor-Token` / STS `AssumeRoleWithWebIdentity`).
  - **Lambda Function URL `AWS_IAM` & Azure Function Keys**: In `FEDERATED_PRINCIPAL` / `VERIFIED_HMAC_MAPPING`, cryptographically verifies `AWS4-HMAC-SHA256` SigV4 signatures (via `bridgecore` STS / Secret Manager) or Azure `x-functions-key` / `?code=` secrets stored in GCP Secret Manager. `WORKLOAD_PASSTHROUGH` is restricted strictly to internal/OIDC-fronted or `127.0.0.1` headless triggers.
- **Control Plane Ownership**: Cloud Run services, Eventarc triggers, Pub/Sub dead-letter subscriptions, and Cloud Scheduler jobs are provisioned declaratively via `//terraform/modules/serverless-shim` (`AUTO_PROVISION_DEV=false` in production).

---

## 2. Part A: AWS Lambda Runtime & Event Adapter (`aws-lambda-shim`)

### 2.1 Packaging & Container Topologies

`aws-lambda-shim` supports two zero-code packaging workflows:

1. **Existing AWS Lambda Container Images (`public.ecr.aws/lambda/python:3.12`, `nodejs:22`, `java:21`, `dotnet:8`, `provided:al2023`)**:
   Add two lines to the existing Dockerfile (or run our automated OCI layer injector without rebuilding base layers):
   ```dockerfile
   FROM my-existing-ecr-lambda-image:latest
   COPY --from=gcr.io/gcp-migration-bridges/aws-lambda-shim:latest /aws-lambda-shim /usr/local/bin/aws-lambda-shim
   ENTRYPOINT ["/usr/local/bin/aws-lambda-shim", "--", "/lambda-entrypoint.sh"]
   # Original CMD ["app.handler"] remains untouched!
   ```
2. **Legacy AWS Lambda `.zip` Deployment Packages**:
   A Cloud Native Buildpack / Terraform helper unpacks the `.zip` archive onto the matching open-source `aws-lambda-ric` runtime base (`awslabs/aws-lambda-python-runtime-interface-client`, `aws-lambda-nodejs-runtime-interface-client`, `aws-lambda-java-libs`, `aws-lambda-dotnet`, or `aws-lambda-go`) with `aws-lambda-shim` as PID 1.

### 2.2 AWS Lambda Runtime API (`2018-06-01`) & Extensions API (`2020-01-01`) State Machine

`aws-lambda-shim` runs as PID 1 inside the container:
1. Binds an internal loopback HTTP server on `127.0.0.1:9001` implementing the **AWS Lambda Runtime API (`2018-06-01`)**, **Lambda Extensions API (`2020-01-01`)**, and **Telemetry API (`2022-11-10`)** local receiver.
2. Injects `AWS_LAMBDA_RUNTIME_API=127.0.0.1:9001` and spawns the child runtime (`aws-lambda-ric` + user handler) plus any registered external extensions found in `/opt/extensions/*`.
3. Waits for the child runtime to complete module initialization (`INIT` phase) and block on `GET http://127.0.0.1:9001/2018-06-01/runtime/invocation/next` **before** reporting healthy on Cloud Run's startup probe (`GET :8080/_shim/readyz`)!

```mermaid
sequenceDiagram
    participant CR as "Cloud Run Ingress (:8080)"
    participant Shim as "aws-lambda-shim (PID 1)"
    participant RIC as "aws-lambda-ric + Handler"
    participant Ext as "Lambda Extensions (/opt/extensions)"

    Note over Shim,RIC: Container Cold Start (INIT Phase)
    Shim->>RIC: Spawn child with AWS_LAMBDA_RUNTIME_API=127.0.0.1:9001
    Ext->>Shim: POST /2020-01-01/extension/register (INVOKE, SHUTDOWN)
    Ext->>Shim: GET /2020-01-01/extension/event/next (blocks)
    RIC->>Shim: GET /2018-06-01/runtime/invocation/next (blocks -> Marks Cloud Run Ready!)

    Note over CR,RIC: Per-Request Invocation Phase
    CR->>Shim: POST / (HTTP Request or CloudEvent)
    Shim->>Shim: Translate GCP Request -> AWS Event JSON + Deadline Header
    Shim-->>RIC: 200 OK (Event JSON + Lambda-Runtime-Aws-Request-Id + Deadline-Ms)
    Shim-->>Ext: 200 OK ({ "eventType": "INVOKE", "deadlineMs": ... })
    RIC->>RIC: Execute handler(event, context)
    RIC->>Shim: POST /2018-06-01/runtime/invocation/{id}/response (or /error)
    Shim-->>RIC: 202 Accepted
    RIC->>Shim: GET /2018-06-01/runtime/invocation/next (blocks for next request)
    Shim-->>CR: Translated HTTP Response (Status, Headers, Body / Batch ACK)

    Note over CR,Ext: Cloud Run Instance Scale-Down
    CR->>Shim: SIGTERM (10s Graceful Window)
    Shim-->>Ext: 200 OK ({ "eventType": "SHUTDOWN", "shutdownReason": "spindown" })
```

#### Runtime API Endpoints Implemented (`127.0.0.1:9001`)

| Method & Path | Role & Semantics |
| :--- | :--- |
| `GET /2018-06-01/runtime/invocation/next` | Blocks until an inbound Cloud Run HTTP/CloudEvent arrives; returns translated AWS `event` JSON body plus `Lambda-Runtime-*` context headers. |
| `POST /2018-06-01/runtime/invocation/{awsRequestId}/response` | Receives handler return payload. Supports both buffered JSON and **Response Streaming** (`Lambda-Runtime-Function-Response-Mode: streaming`, parsing the `application/vnd.awslambda.http-integration-response` 8-null-byte `\x00{8}` metadata prelude and streaming chunks directly to the Cloud Run HTTP client). |
| `POST /2018-06-01/runtime/invocation/{awsRequestId}/error` | Captures `errorMessage`, `errorType`, `stackTrace` (`Lambda-Runtime-Function-Error-Type`). For HTTP triggers, returns `502 Bad Gateway` (matching API Gateway integration behavior); for Eventarc/Pub/Sub triggers, returns `500 Internal Server Error` to trigger redelivery/DLQ! |
| `POST /2018-06-01/runtime/init/error` | Captures fatal module import/initialization crashes, logs structured error to Cloud Logging (`severity: CRITICAL`), and exits non-zero to fail Cloud Run revision startup immediately. |
| `POST /2020-01-01/extension/register` & `GET .../event/next` | Supports existing observability/security Lambda layers (Datadog, OpenTelemetry, Parameters & Secrets Extension) lifecycle hooks (`INVOKE` and `SHUTDOWN` on Cloud Run `SIGTERM`). |

### 2.3 Synthesized Lambda `Context` & Deadline Calculation

Every response from `/invocation/next` populates exact headers consumed by `aws-lambda-ric` to build the language-native `context` object:

| Runtime API Header / Env Var | Lambda `context` Field | GCP Source & Synthesis Formula |
| :--- | :--- | :--- |
| `Lambda-Runtime-Aws-Request-Id` | `aws_request_id` | Extracted from CloudEvent `ce-id` (for idempotent async retries!) or deterministic UUIDv4 derived from `X-Cloud-Trace-Context` / generated fresh. |
| `Lambda-Runtime-Deadline-Ms` | `get_remaining_time_in_millis()` | `now_unix_ms + (CLOUD_RUN_TIMEOUT_SECONDS * 1000) - SHIM_DEADLINE_MARGIN_MS` (default margin `250ms`; overridden dynamically if inbound gRPC/HTTP `X-Serverless-Timeout` header carries a tighter deadline). |
| `Lambda-Runtime-Invoked-Function-Arn` | `invoked_function_arn` | `arn:aws:lambda:${AWS_REGION}:${AWS_ACCOUNT_ID}:function:${K_SERVICE}:${K_REVISION}` |
| `Lambda-Runtime-Trace-Id` | `_X_AMZN_TRACE_ID` | Converts GCP `X-Cloud-Trace-Context: <32-hex-trace>/<dec-span>;o=1` or W3C `traceparent` into X-Ray format `Root=1-<8-hex-epoch>-<24-hex-trace>;Parent=<16-hex-span>;Sampled=1`. |
| `AWS_LAMBDA_FUNCTION_NAME` | `function_name` | `$K_SERVICE` (or explicit `LAMBDA_FUNCTION_NAME` override) |
| `AWS_LAMBDA_FUNCTION_MEMORY_SIZE` | `memory_limit_in_mb` | Parsed from cgroup v2 `/sys/fs/cgroup/memory.max` (or `CLOUD_RUN_MEMORY_MB`). |

### 2.4 Inbound GCP -> AWS Event Envelope Translators

`aws-lambda-shim` inspects inbound HTTP headers (`ce-type`, `Content-Type`, user-agent, or explicit `SHIM_EVENT_MODE` override) to synthesize byte-accurate AWS event envelopes:

#### 1. Synchronous HTTP Requests -> API Gateway v2.0, REST v1.0, ALB, or Function URL
Controlled by `SHIM_HTTP_FORMAT` (`APIGW_V2` default | `APIGW_V1` | `ALB` | `FUNCTION_URL`):
- **`APIGW_V2` (HTTP API Payload Format 2.0)** & **`FUNCTION_URL`**:
  - Populates `version: "2.0"`, `routeKey: "$default"`, `rawPath`, `rawQueryString`, `cookies: string[]` (split from `Cookie` header), `headers` (lowercase keys, comma-joined multi-values), `queryStringParameters`, `requestContext.http` (`method`, `path`, `protocol`, `sourceIp` from `X-Forwarded-For`, `userAgent`), `body`, and `isBase64Encoded` (`true` for binary `Content-Type`s such as `image/*`, `application/octet-stream`, `application/protobuf`, `multipart/form-data`, or invalid UTF-8).
  - **Response Translation**: Supports API Gateway v2's shorthand rule—if the handler returns a JSON object **without** `statusCode` (or returns a primitive/array), wraps it automatically as `200 OK` with `Content-Type: application/json`! If `statusCode` is present, extracts `statusCode`, `headers`, `cookies` -> `Set-Cookie` headers, and base64-decodes `body` when `isBase64Encoded == true`.
- **`APIGW_V1` (REST API Payload Format 1.0)**:
  - Populates `httpMethod`, `path`, `headers`, **`multiValueHeaders`**, `queryStringParameters`, **`multiValueQueryStringParameters`**, `requestContext.identity`, `body`, `isBase64Encoded`, and translates `multiValueHeaders` on output.

#### 2. Cloud Pub/Sub Push -> AWS SQS, SNS, or Kinesis `Records[]`
Controlled by `SHIM_PUBSUB_TARGET` (`SQS` default | `SNS` | `KINESIS`):
- **`SQS` (`eventSource: "aws:sqs"`)**:
  - Maps Pub/Sub push JSON `{ message: { data, attributes, messageId, publishTime, orderingKey }, subscription }` -> `Records[0]` with base64-decoded `body`, `messageId`, `receiptHandle`, `attributes.SentTimestamp`, `attributes.MessageGroupId` (`orderingKey`), and typed `messageAttributes`.
  - **Partial Batch Response (`ReportBatchItemFailures`)**: Inspects handler response for `{"batchItemFailures": [{"itemIdentifier": "..."}]}`. If `batchItemFailures` contains the `messageId` (or handler throws an error), shim returns HTTP `500` so Pub/Sub NACKs and redelivers with exponential backoff up to `maxDeliveryAttempts` before routing to the Dead-Letter Topic! (When running in optional **StreamingPull Micro-Batch Mode** `SHIM_PUBSUB_PULL_BATCH_SIZE=10`, shim NACKs *only* the failed `ackId`s in `batchItemFailures` and ACKs all succeeded items in the batch!).
- **`SNS` (`EventSource: "aws:sns"`)**: Wraps decoded payload in `Records[0].Sns` (`Type: "Notification"`, `MessageId`, `TopicArn`, `Subject`, `Message`, `Timestamp`, `MessageAttributes`).
- **`KINESIS` (`eventSource: "aws:kinesis"`)**: Keeps `kinesis.data` base64-encoded (matching AWS Kinesis Lambda contract!), sets `partitionKey` from `orderingKey`, and `sequenceNumber` from `messageId`.

#### 3. Eventarc CloudEvents -> AWS S3, EventBridge, or DynamoDB Streams
| Eventarc `ce-type` | Synthesized AWS Event | Crucial Field & Quirks Fidelity |
| :--- | :--- | :--- |
| `google.cloud.storage.object.v1.finalized` | **S3 Event** (`eventSource: "aws:s3"`, `eventName: "ObjectCreated:Put"`) | **URL-Encodes `s3.object.key`** (`application/x-www-form-urlencoded`, e.g., spaces -> `+` and `/` preserved or `%2F` matching real S3 notifications so `urllib.parse.unquote_plus(record['s3']['object']['key'])` in existing Lambdas never corrupts `+` characters!), populates `s3.bucket.name`, `s3.object.size` (`int64`), `s3.object.eTag` (hex MD5/etag), `s3.object.versionId` (`generation`). |
| `google.cloud.storage.object.v1.deleted` / `.archived` | **S3 Event** (`ObjectRemoved:Delete` / `ObjectRemoved:DeleteMarkerCreated`) | Populates `bucket.name`, URL-encoded `object.key`, and `versionId`. |
| `google.cloud.firestore.document.v1.written` (`.created`, `.updated`, `.deleted`) | **DynamoDB Streams Event** (`eventSource: "aws:dynamodb"`, `INSERT` / `MODIFY` / `REMOVE`) | Decodes `DocumentEventData` (`protobuf` or `json` content-type) and converts Firestore `oldValue` & `value` fields into exact DynamoDB JSON (`{"S": "..."}`, `{"N": "..."}`, `{"BOOL": true}`, `{"M": {...}}`, `{"L": [...]}`) inside `dynamodb.Keys`, `dynamodb.OldImage`, and `dynamodb.NewImage`! |
| `google.cloud.pubsub.*` (Scheduler) or Custom CloudEvent | **EventBridge Event** (`version: "0"`, `source`, `detail-type`, `detail`) | Maps Cloud Scheduler cron payload to `{ "version": "0", "detail-type": "Scheduled Event", "source": "aws.events", "time": "...", "detail": {} }`; maps custom Eventarc CloudEvents to `{ "source": ce.source, "detail-type": ce.type, "detail": ce.data }`. |

---

## 3. Part B: Azure Functions Trigger & Binding Shim (`azure-functions-shim`)

Azure Functions v4 applications (particularly the modern **Isolated Worker model** across **.NET 8/9+**, **Node.js v4 `@azure/functions`**, **Python v2 `@app.*` decorators**, and **Java `azure-functions-java-library`**) declare **Triggers**, **Input Bindings**, and **Output Bindings** via code attributes/decorators compiled into `functions.metadata` / `function.json`.

### 3.1 Dual Execution Modes on Cloud Run

1. **Direct Worker gRPC Host Mode (Default & Recommended for Isolated Workers — Zero .NET Host Overhead)**:
   - Instead of booting the heavy `AzureFunctionsJobHost` runtime (which normally polls Azure Blob Storage leases for singleton timers and queue locks), `azure-functions-shim` parses `functions.metadata` directly at startup and launches the language worker (`dotnet MyFuncApp.dll`, `node`, `python`, `java`) over the official **Azure Functions Worker gRPC Protocol (`FunctionRpc`)** (`WorkerInitRequest` -> `FunctionsMetadataRequest` -> `FunctionLoadRequest` -> `InvocationRequest`)!
   - Cuts container memory footprint by **~160 MiB** and eliminates all hidden `AzureWebJobsStorage` background polling chatter!
2. **Container Front-Proxy Mode (For Legacy In-Process .NET / Custom Host Extensions)**:
   - Runs alongside `mcr.microsoft.com/azure-functions/*` (`AzureWebJobsScriptRoot=/home/site/wwwroot`, `AzureFunctionsJobHost__logging__console__isEnabled=true`), routing HTTP traffic to `/api/*` and translating non-HTTP CloudEvents into the local host's administrative trigger API (`POST http://127.0.0.1:8081/admin/functions/{FunctionName}`).

### 3.2 Trigger, Input Binding & Output Binding Translation Matrix

```mermaid
sequenceDiagram
    participant EA as "Eventarc / Pub/Sub / Scheduler"
    participant Shim as "azure-functions-shim"
    participant Bridge as "Bridge Core (GCS / Firestore / PubSub)"
    participant Worker as "Azure Isolated Worker (gRPC)"

    EA->>Shim: Inbound CloudEvent (e.g. GCS Object Finalized)
    Shim->>Bridge: Hydrate Input Bindings (Download GCS Blob + Read Firestore Doc)
    Bridge-->>Shim: Raw Bytes + JSON Document
    Shim->>Worker: gRPC InvocationRequest (TriggerData + InputData[] + TraceContext)
    Worker->>Worker: Execute [Function("ProcessInvoice")]
    Worker-->>Shim: gRPC InvocationResponse (ReturnValue + OutputData[])
    Shim->>Bridge: Flush Output Bindings (Write GCS Blob + Publish Pub/Sub Message)
    Bridge-->>Shim: Committed
    Shim-->>EA: HTTP 200 OK (ACK Eventarc)
```

| Azure Binding Type | Direction | GCP Trigger / Backing Service | Shim Hydration & Commit Mechanics |
| :--- | :--- | :--- | :--- |
| `httpTrigger` / `http` | Trigger + Output | Cloud Run HTTP / Cloud Load Balancing | Maps method, route params (`/api/orders/{id}`), headers, cookies, and body into `RpcHttp` (`HttpRequestData` / `HttpResponseData`). |
| `timerTrigger` (`0 */5 * * * *`) | Trigger | **Cloud Scheduler** (HTTP OIDC POST `/_shim/timer/{fn}`) | Terraform transpiles 6-field `ncrontab` (`{sec} {min} ...`) into Cloud Scheduler cron; shim synthesizes `TimerInfo` JSON (`ScheduleStatus.{Last, Next, LastUpdated}`, `IsPastDue`). |
| `blobTrigger` & `blob` | Trigger + In + Out | Eventarc GCS (`finalized`) + **Cloud Storage** | On trigger or `[BlobInput("invoices/{name}")]`, streams object from GCS via ADC (or `storage-s3-azureblob` sidecar); on `[BlobOutput]`, uploads returned `byte[]`/`string` to GCS before ACKing HTTP `200`. |
| `queueTrigger` / `serviceBusTrigger` & Output | Trigger + Out | **Cloud Pub/Sub Push** + Pub/Sub Topic | Populates `ServiceBusReceivedMessage` (`MessageId`, `CorrelationId`, `SessionId` from `orderingKey`, `ApplicationProperties`, `DeliveryCount` from Pub/Sub `deliveryAttempt`); flushes `OutputData` messages to target Pub/Sub topics via `Publish`. |
| `cosmosDBTrigger` & `cosmosDB` | Trigger + In + Out | **Firestore Eventarc** (`.written`) + Firestore / `azure-cosmos-nosql` | Converts changed Firestore documents into JSON array `IReadOnlyList<T>` matching Cosmos Change Feed batch format; resolves point-read/SQL input bindings and upserts output documents atomically. |
| `eventGridTrigger` | Trigger | Eventarc CloudEvents |Passes CloudEvents v1.0 natively or wraps into `EventGridEvent[]` (`id`, `topic`, `subject`, `eventType`, `eventTime`, `data`). |

---

## 4. Data Representation Modes: `BILINGUAL_NATIVE` vs `STRICT_ENVELOPE`

| Aspect | `BILINGUAL_NATIVE` (**Default**) | `STRICT_ENVELOPE` (Opt-In) |
| :--- | :--- | :--- |
| **Pub/Sub Payloads** | Clean UTF-8 JSON / binary messages on Pub/Sub topics. Stage 1 shimmed functions AND Stage 3 native Cloud Run services can subscribe to the **exact same Pub/Sub topic** simultaneously! | Preserves AWS SNS-inside-SQS double-JSON wrapping (`{"Type":"Notification","Message":"{\"orderId\":1}"}`) or Azure Storage Queue Base64 wire encoding on the topic. |
| **GCS Object Names & Events** | Clean native GCS objects + standard Eventarc `google.cloud.storage.object.v1.*` triggers translated at the shim boundary. | Emits synthetic S3 `s3:TestEvent` handshake messages and enforces AWS-specific custom object metadata envelopes. |
| **HTTP Responses** | Standard HTTP status, headers, and streaming bodies consumable by any client or Cloud CDN. | Enforces strict AWS API Gateway 6 MiB / 10 MB payload rejections and AWS-specific `x-amzn-RequestId` / `X-Amzn-Trace-Id` response headers. |

---

## 5. Stage 2 Typed Adapter SDKs (All 5 Languages)

In Stage 2, teams drop the external Runtime API / Worker process hop and wrap their existing handler function directly inside a high-performance native HTTP / Functions Framework server—unlocking multi-concurrency (`maxInstanceRequestConcurrency = 80`) once module-global state is eliminated, while gaining `.native` access to the raw GCP `CloudEvent` and `http.Request`.

### 5.1 Python (`gcp-migration-bridges-serverless`)
```python
import functions_framework
from gcp_bridges.serverless.aws import adapt_lambda_sqs_handler, LambdaContext

# Existing Stage 1 business handler remains signature-compatible!
def process_orders(event: dict, context: LambdaContext) -> dict:
    failures = []
    # Stage 2 .native escape hatch: inspect raw CloudEvent / HTTP headers when needed
    cloud_trace = context.native.headers.get("X-Cloud-Trace-Context")
    for record in event["Records"]:
        if not handle_order(record["body"], trace=cloud_trace):
            failures.append({"itemIdentifier": record["messageId"]})
    return {"batchItemFailures": failures}

# Exposes ASGI / Functions Framework HTTP entrypoint directly on Cloud Run
app = adapt_lambda_sqs_handler(process_orders)
```

### 5.2 TypeScript / Node.js (`@gcp-bridges/serverless-shim`)
```typescript
import { serveLambdaHttpV2 } from "@gcp-bridges/serverless-shim/aws";
import type { APIGatewayProxyEventV2, APIGatewayProxyResultV2 } from "aws-lambda";
import type { BridgeLambdaContext } from "@gcp-bridges/serverless-shim/aws";

export const handler = async (
  event: APIGatewayProxyEventV2,
  context: BridgeLambdaContext
): Promise<APIGatewayProxyResultV2> => {
  // .native exposes the underlying Node IncomingMessage / Fetch Request & GCP Project metadata
  const gcpSpan = context.native.traceContext;
  return {
    statusCode: 200,
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ requestId: context.awsRequestId, path: event.rawPath, gcpSpan }),
  };
};

// Starts native H2C / HTTP server on process.env.PORT (8080)
serveLambdaHttpV2(handler);
```

### 5.3 Java (`dev.gcpbridges:serverless-shim`)
```java
package com.acme.orders;

import com.amazonaws.services.lambda.runtime.RequestHandler;
import com.amazonaws.services.lambda.runtime.events.S3Event;
import dev.gcpbridges.serverless.aws.BridgeLambdaContext;
import dev.gcpbridges.serverless.aws.CloudRunLambdaServer;
import io.cloudevents.CloudEvent;

public class InvoiceS3Handler implements RequestHandler<S3Event, String> {
    @Override
    public String handleRequest(S3Event event, com.amazonaws.services.lambda.runtime.Context context) {
        String bucket = event.getRecords().get(0).getS3().getBucket().getName();
        String key = event.getRecords().get(0).getS3().getObject().getUrlDecodedKey();

        // Escape hatch to underlying io.cloudevents.CloudEvent
        CloudEvent nativeCe = ((BridgeLambdaContext) context).nativeCloudEvent();
        return "Processed " + bucket + "/" + key + " (ce-id=" + nativeCe.getId() + ")";
    }

    public static void main(String[] args) {
        CloudRunLambdaServer.startS3EventAdapter(new InvoiceS3Handler());
    }
}
```

### 5.4 C# / .NET (`GcpMigrationBridges.Serverless`)
```csharp
using GcpMigrationBridges.Serverless.AzureFunctions;
using CloudNative.CloudEvents;

var builder = WebApplication.CreateBuilder(args);
// Wires existing [Function("...")] Isolated Worker classes directly into ASP.NET Core Kestrel!
builder.Services.AddAzureFunctionsCloudRunShim(typeof(OrderFunctions).Assembly);

var app = builder.Build();
app.MapAzureFunctionsTriggers(); // Maps /api/*, Eventarc CloudEvents, and /_shim/timer/*
app.Run();

public class OrderFunctions
{
    [Function("ResizeUpload")]
    [BlobOutput("thumbnails/{name}")]
    public byte[] Run(
        [BlobTrigger("uploads/{name}")] byte[] imageBytes,
        string name,
        BridgeFunctionContext context)
    {
        CloudEvent? rawCloudEvent = context.Native.CloudEvent; // Escape hatch
        return CreateThumbnail(imageBytes);
    }
}
```

### 5.5 Go (`github.com/mdhedley/gcp-migration-bridges/sdks/go/serverless`)
```go
package main

import (
	"context"
	"log"
	"net/http"

	"github.com/aws/aws-lambda-go/events"
	"github.com/mdhedley/gcp-migration-bridges/sdks/go/serverless/awsshim"
)

func handler(ctx context.Context, req events.APIGatewayV2HTTPRequest) (events.APIGatewayV2HTTPResponse, error) {
	// Escape hatch to underlying *http.Request on Cloud Run
	nativeReq := awsshim.NativeHTTPRequest(ctx)
	return events.APIGatewayV2HTTPResponse{
		StatusCode: http.StatusOK,
		Body:       "Hello from Cloud Run via " + nativeReq.Proto,
	}, nil
}

func main() {
	log.Fatal(awsshim.ListenAndServeAPIGatewayV2(":8080", handler))
}
```

---

## 6. Terraform Module Contract (`//terraform/modules/serverless-shim`)

```hcl
module "order_processor_function" {
  source = "github.com/mdhedley/gcp-migration-bridges//terraform/modules/serverless-shim"

  project_id       = var.project_id
  region           = "us-central1"
  service_name     = "order-processor"
  source_runtime   = "aws-lambda" # "aws-lambda" | "azure-functions"
  container_image  = "${var.artifact_registry}/order-processor-lambda:v1.4.2"

  # Identity, JWT/SigV4 Verification & Cloud Audit Attribution
  auth_mode        = "FEDERATED_PRINCIPAL"   # "FEDERATED_PRINCIPAL" | "VERIFIED_HMAC_MAPPING" | "WORKLOAD_PASSTHROUGH"
  audit_profile    = "mutations_and_denials" # "compliance_strict" | "mutations_and_denials" | "minimal"

  # CRITICAL SAFETY DEFAULT: AWS Lambda guarantees concurrency=1 per execution environment!
  max_instance_request_concurrency = 1
  min_instance_count               = 0
  max_instance_count               = 100
  timeout_seconds                  = 300     # Up to 3600s for HTTP; keep <= 600s for Pub/Sub Push!
  cpu_idle                         = true    # Request-scoped CPU billing matching Lambda per-ms model
  startup_cpu_boost                = true    # Mitigates JVM/.NET cold-start JIT latency
  memory                           = "512Mi"
  cpu                              = "1"

  # Attach optional Tier-1 data-plane sidecars on 127.0.0.1 inside the same Cloud Run Pod!
  sidecar_containers = [
    module.dynamodb_bridge.sidecar_container_spec,
    module.secrets_kms_bridge.sidecar_container_spec,
  ]

  # Declarative Event Triggers (provisioned as Eventarc / Pub/Sub / Cloud Scheduler + least-privilege OIDC IAM)
  triggers = {
    s3_upload = {
      type   = "gcs_finalized"
      bucket = google_storage_bucket.uploads.name
    }
    sqs_orders = {
      type                     = "pubsub_push"
      shim_target              = "SQS"
      topic_name               = google_pubsub_topic.orders.name
      ack_deadline_seconds     = 310 # Must exceed timeout_seconds!
      dead_letter_topic        = google_pubsub_topic.orders_dlq.id
      max_delivery_attempts    = 5
    }
    nightly_cleanup = {
      type          = "schedule"
      cron          = "0 2 * * *"
      shim_target   = "EVENTBRIDGE_SCHEDULE"
    }
  }
}
```

---

## 7. Critical Scaling, Concurrency & Production Gotchas Analysis

### 7.1 GOTCHA #1: Cloud Run Concurrency `1` vs `>1` Thread-Safety Hazard (CRITICAL)

> [!CAUTION]
> **Never set `max_instance_request_concurrency > 1` on an unaudited Stage 1 AWS Lambda container.**

- **Why It Breaks**: AWS Lambda strictly enforces **1 in-flight invocation per microVM execution environment** (`concurrency = 1`). Over a decade of AWS Lambda development, engineers routinely wrote code assuming single-threaded exclusivity:
  - Storing per-request tenant IDs, auth tokens, or correlation state in module-level Python/Node.js globals (`current_tenant = event["tenantId"]`).
  - Reusing non-thread-safe database connections (`psycopg2` cursor, `boto3` session state mutations) without connection pools.
  - Writing scratch files to hardcoded paths like `/tmp/report.pdf` instead of `/tmp/{uuid}.pdf`.
- **What Happens on Default Cloud Run (`concurrency = 80`)**: Concurrent requests overwrite module globals and `/tmp` files mid-execution, causing **severe cross-tenant data leaks and race crashes**—and `aws-lambda-ric` itself only processes one `/invocation/next` poll at a time!
- **Mandatory Two-Layer Protection**:
  1. `//terraform/modules/serverless-shim` sets **`max_instance_request_concurrency = 1` by default** whenever `source_runtime = "aws-lambda"`.
  2. Inside `aws-lambda-shim`, an internal mutex queue serializes requests if multiple ever arrive simultaneously.
- **How to Unlock Multi-Concurrency Cost Savings Safely**:
  - **Option A (Stage 1 Multi-Worker Pool)**: Set `SHIM_WORKER_PROCESSES=4` and `max_instance_request_concurrency=4` (spawns 4 isolated OS processes with separate memory heaps and `/tmp/worker-{n}` submounts inside one container).
  - **Option B (Azure Functions & Stage 2 HTTP Adapters)**: Azure Functions Isolated Workers natively execute concurrent async invocations (`FUNCTIONS_WORKER_PROCESS_COUNT` / async task dispatch); audited Lambdas moving to Stage 2 SDKs can safely raise `max_instance_request_concurrency` to `20–80`, reducing Cloud Run CPU/RAM bill by **60%–85%**.

### 7.2 GOTCHA #2: CPU Throttling Between Invocations (`cpu_idle = true` vs `false`)

- **Lambda Freeze vs Cloud Run CPU Throttling**: AWS Lambda completely freezes container processes (`cgroup` freezer) the microsecond `/invocation/{id}/response` completes. On Cloud Run with default **`cpu_idle = true`** (request-based billing), vCPU is throttled to near-zero outside active requests, closely mirroring Lambda's lifecycle and charging **\$0 when idle**.
- **Edge Case**: If an application spawns fire-and-forget background threads/tasks (`asyncio.create_task` without `await`, or buffered OpenTelemetry/Log shippers not registered via the Lambda Extensions API), those threads stall until the next request arrives.
  - **Fix**: Either register flush hooks via the supported **Lambda Extensions API** (`aws-lambda-shim` holds the HTTP response open until all registered `INVOKE` extensions poll `/event/next`, matching AWS Lambda's post-invoke phase!) or set `cpu_idle = false` (instance-based billing) for continuous background worker containers.

### 7.3 GOTCHA #3: Cold Starts & JVM / .NET JIT Latency (SnapStart Equivalent)

- AWS Lambda Java/.NET workloads often rely on **Lambda SnapStart** (Firecracker microVM snapshot restore) to mask 3–8 second JVM/Spring/CLR cold starts. Cloud Run boots fresh containers from OCI layers.
- **Mitigations**:
  1. Enable **`startup_cpu_boost = true`** (enabled by default in our Terraform module), temporarily doubling/quadrupling vCPU during container `INIT` phase before `/invocation/next` marks the instance ready.
  2. Because `aws-lambda-shim` blocks Cloud Run's startup probe until `aws-lambda-ric` finishes running top-level handler imports / static initializers and calls `/invocation/next`, **100% of module initialization runs under boosted startup CPU** before the first request is routed!
  3. For p99 `<50 ms` synchronous APIs in Java/.NET, enable AppCDS / ReadyToRun (`PublishReadyToRun=true`), GraalVM Native Image, or `min_instance_count >= 1`.

### 7.4 Payload Size Limits Comparison

| Transport | AWS Lambda Limit | Azure Functions Limit | Cloud Run + Shim Limit | Operational Impact |
| :--- | :--- | :--- | :--- | :--- |
| **Sync HTTP Request / Response** | **6 MiB** (20 MiB streamed response) | **100 MiB** | **32 MiB** buffered HTTP/1.1; **Unlimited** HTTP/2 & streamed responses! | Zero payload truncation on existing AWS Lambdas (`32 MiB > 6 MiB`). Azure Functions returning `>32 MiB` buffered HTTP responses must enable HTTP response streaming (`Transfer-Encoding: chunked`) or GCS signed URLs. |
| **Async Event Payload** | **256 KiB** (SQS / SNS / EventBridge) | **64 KiB** (Storage Queue) / **1 MiB** (Service Bus Premium) | **10 MiB** (Cloud Pub/Sub / Eventarc) | 10x–40x larger event headroom out-of-the-box. |

### 7.5 GOTCHA #4: Execution Timeouts (`60m` Cloud Run vs `15m` Lambda vs `10m` Pub/Sub ACK Deadline!)

> [!IMPORTANT]
> **Pub/Sub Push & Eventarc enforce a hard maximum `ack_deadline_seconds` of `600 seconds` (10 minutes), even though Cloud Run HTTP supports `3,600 seconds` (60 minutes)!**

- **Synchronous HTTP Triggers**: Cloud Run supports up to **60 minutes (`3,600s`)**, strictly exceeding AWS Lambda's **15-minute (`900s`)** hard ceiling. Any HTTP/API-Gateway Lambda up to 15 minutes works seamlessly.
- **Asynchronous Eventarc / Pub/Sub Push Triggers (`>10 Minute` Duplicate-Execution Trap)**:
  - If an SQS/S3-triggered Lambda takes **12 minutes (`720s`)** to transcode a video, Cloud Run will happily keep running it for 12 minutes—**however**, Pub/Sub Push's maximum ACK deadline (`600s`) expires at minute 10:00, causing Pub/Sub to assume delivery failed and **push a duplicate copy of the event** while the first execution is still running!
  - **Mandatory Rule**:
    - For async functions with timeout **`<= 580s`**: Standard **Eventarc / Pub/Sub Push** works natively (Terraform asserts `ack_deadline_seconds >= timeout_seconds + 10`).
    - For async functions with timeout **`580s < T <= 1,800s` (30m)**: Route events via **Cloud Tasks HTTP Targets** (supports up to 30-minute dispatch deadlines) or enable **`SHIM_PUBSUB_MODE=STREAMING_PULL`** inside `aws-lambda-shim` (where the Go shim pulls via gRPC `StreamingPull` and continuously sends `ModifyAckDeadline` heartbeats for up to **60 minutes**!).
    - For batch workloads requiring **`>60m` (up to 24 hours / 168 hours)**: Deploy the same container image + `aws-lambda-shim --oneshot-job` as a **Cloud Run Job** triggered by Eventarc / Workflows!
