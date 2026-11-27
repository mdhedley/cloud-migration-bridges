# Tier 1 Specification 05: AWS EventBridge to Google Cloud Eventarc & Cloud Pub/Sub

| Metadata | Value |
| :--- | :--- |
| **Spec ID** | `TIER1-05` |
| **Bridge Slug** | `aws-eventbridge` |
| **Source Services** | Amazon EventBridge (Custom & Default Event Buses, Rules, Event Patterns, Targets) |
| **Target GCP Services** | Google Cloud Eventarc Advanced (Message Buses, CEL Enrollments, Pipelines) & Google Cloud Pub/Sub |
| **Stage 1 Runtime** | Go 1.23+ (`gcr.io/distroless/static-debian12:nonroot`, static binary `< 21 MB` / `< 30 MB` image) |
| **Stage 2 SDK Languages** | Python, TypeScript/Node.js, Java, C#/.NET, Go |
| **Default Wire Representation** | `BILINGUAL_NATIVE` (CloudEvents v1.0 Binary/Structured Mode; Opt-in `STRICT_ENVELOPE`) |
| **Default Topology** | Localhost Sidecar (`127.0.0.1:4567`), Optional VPC-Internal Cloud Run Gateway |

---

## 1. Executive Summary & Architectural Overview

`aws-eventbridge` translates **Amazon EventBridge** custom and default event buses, content-based Event Patterns, input transformations, and target deliveries onto **Google Cloud Eventarc Advanced** (Message Buses, CEL Enrollments, and Pipelines) and **Google Cloud Pub/Sub**.

1. **Stage 1 — Zero-Code Go Wire-Protocol Bridge**: Unmodified applications using AWS EventBridge SDKs configure `AWS_ENDPOINT_URL_EVENTBRIDGE=http://127.0.0.1:4567` (and `AWS_ENDPOINT_URL_STS=http://127.0.0.1:4567` when using STS session federation). The Go bridge accepts `X-Amz-Target: AWSEvents.*` (`application/x-amz-json-1.1`) as well as Smithy RPC v2 CBOR (`application/cbor`), enforces 3-mode caller identity verification and 4-layer Cloud Audit attribution (`FEDERATED_PRINCIPAL`, `VERIFIED_HMAC_MAPPING`, or `127.0.0.1`-only `WORKLOAD_PASSTHROUGH`), validates entry sizes and JSON `Detail` objects, converts events into clean **CloudEvents v1.0** (`BILINGUAL_NATIVE`), and publishes them over gRPC to Eventarc Advanced (`Publisher.PublishEvents`) or Cloud Pub/Sub.
2. **Stage 2 — Source-Compatible Multi-Language Wrappers**: Drop-in client libraries in Python, TypeScript/Node.js, Java, C#/.NET, and Go replicate `put_events` / `PutEventsCommand` signatures in-process over gRPC while supporting verified actor propagation (`.with_audit_actor(...)`) and exposing `.native` to access Google Cloud's native Eventarc Publishing & Pub/Sub clients.
3. **Stage 3 — Pure Native Eventarc & CloudEvents**: Cloud Run services, GKE workloads, Cloud Workflows, and Pub/Sub consumers emit and receive standard **CloudEvents v1.0** natively on the exact same Eventarc Message Bus—zero dual-bus bridging or schema translation required.

```mermaid
flowchart LR
    subgraph Stage1["Stage 1: Unmodified Producer Pod"]
        App1["Producer App (AWS EventBridge SDK)"]
        Bridge["Go Wire Bridge (127.0.0.1:4567)"]
        App1 -->|"AWSEvents.PutEvents (JSON 1.1 / CBOR)"| Bridge
    end

    subgraph Stage2["Stage 2: Wrapper SDK Producer"]
        App2["Hybrid App (Bridge SDK + .native)"]
    end

    subgraph Stage3["Stage 3: Native CloudEvents"]
        App3["Native App (CloudEvents SDK / GCP Services)"]
    end

    subgraph GCP["Google Cloud Platform (Federated Principal / ADC)"]
        Bus["Eventarc Advanced Message Bus (CloudEvents v1.0)"]
        Enroll1["Enrollment 1 (CEL Filter: order.created)"]
        Enroll2["Enrollment 2 (CEL Filter: amount >= 1000)"]
        Pipe1["Eventarc Pipeline (Retry + DLQ + Transform)"]
        TargetRun["Cloud Run / GKE HTTP Receiver"]
        TargetPS["Cloud Pub/Sub Topic (High-Volume Queue)"]
        TargetWF["Cloud Workflows"]
    end

    Bridge -->|"gRPC PublishEvents"| Bus
    App2 -->|"gRPC PublishEvents"| Bus
    App3 -->|"Native CloudEvents"| Bus
    Bus --> Enroll1
    Bus --> Enroll2
    Enroll1 --> Pipe1
    Pipe1 --> TargetRun
    Enroll1 --> TargetPS
    Enroll2 --> TargetWF
```

### Target Selection: Eventarc Advanced vs. Eventarc Standard + Pub/Sub
| Backend Mode | GCP Primitives | Recommended When |
| :--- | :--- | :--- |
| **`eventarc_advanced` (Default)** | Eventarc Message Bus + Enrollments (CEL) + Pipelines | Workloads rely on **deep JSON payload filtering** (`Detail` fields, numeric ranges, `$or`, `anything-but`), payload **Input Transformers**, Cloud Workflows, or multi-target HTTP fanout. |
| **`pubsub_hybrid` (High-Throughput Option)** | Cloud Pub/Sub Topic + Eventarc Standard Triggers / Pub/Sub Subscriptions | Ultra-high-throughput event ingestion (`> 50,000 events/sec` per bus) where filtering only inspects top-level context attributes (`Source`, `DetailType`) and targets are primarily Pub/Sub/SQS queues. |

---

## 2. Connectivity, Identity Attribution (`AUTH_MODE`) & Audit Architecture

### 2.1 Environment Variable Endpoint Injection
> [!NOTE]
> Per the AWS SDK Service-Specific Endpoints SEP, all official AWS SDKs (`botocore`/Python, JS v3, Java v2, Go v2, .NET, AWS CLI v2) derive service-specific endpoint environment variables from the Smithy **`serviceId`** (uppercased with spaces replaced by `_`), **not** from the client constructor name (`events`). Because Amazon EventBridge's Smithy `serviceId` is **`"EventBridge"`**, the official service-specific endpoint override variable is **`AWS_ENDPOINT_URL_EVENTBRIDGE`** (empirically verified with `botocore`; `AWS_ENDPOINT_URL_EVENTS` is silently ignored).

```bash
export AWS_ENDPOINT_URL_EVENTBRIDGE="http://127.0.0.1:4567"
export AWS_ENDPOINT_URL_STS="http://127.0.0.1:4567" # Built-in STS Broker for FEDERATED_PRINCIPAL
export AWS_DEFAULT_REGION="us-east-1"

# Mode A/B (FEDERATED_PRINCIPAL): SDK uses AWS_WEB_IDENTITY_TOKEN_FILE or AssumeRoleWithWebIdentity
# Mode C (WORKLOAD_PASSTHROUGH on 127.0.0.1 headless workers only): syntactic placeholders
export AWS_ACCESS_KEY_ID="gcp-workload-identity"
export AWS_SECRET_ACCESS_KEY="unused-syntactic-placeholder"
```

### 2.2 EventBusName & ARN Resolution
EventBridge `PutEvents` entries specify `EventBusName` as:
- Omitted or `"default"` -> Routes to configured `DEFAULT_MESSAGE_BUS` (`projects/<proj>/locations/<region>/messageBuses/eb-default`).
- Bus short name (e.g., `"commerce-bus"`) or full AWS ARN (`"arn:aws:events:us-east-1:123456789012:event-bus/commerce-bus"`) -> Extracts terminal bus name `"commerce-bus"` and resolves via configured bus map or deterministic prefix `eb-commerce-bus`.

### 2.3 Three-Mode Caller Verification & 4-Layer Cloud Audit (`AUTH_MODE`)
Per [06-identity-and-audit-architecture.md](../../architecture/06-identity-and-audit-architecture.md), `aws-eventbridge` supports three caller authentication and audit modes:

1. **`FEDERATED_PRINCIPAL` *(Default for user-attributed workloads & `gateway` deployments)***:
   - **Built-in STS Broker + Cryptographic SigV4 Verification**: Applications calling `AssumeRoleWithWebIdentity` / `AssumeRole` against `AWS_ENDPOINT_URL_STS` receive ephemeral `ASIA...` credentials + a Cloud KMS AES-256-GCM AEAD-sealed `X-Amz-Security-Token` mapped to a verified **GCP Workforce / Workload Identity Federation** token (`sts.googleapis.com/v1/token`, cached in a singleflight sharded encrypted token cache). Every `PutEvents` / control-plane request **cryptographically verifies `AWS4-HMAC-SHA256`**, rejecting tampered signatures with `400 IncompleteSignature` / `403 InvalidSignatureException`. Shared connection pools can also pass `X-Bridge-Actor-Token: <OIDC JWT>` verified locally via JWKS in `< 0.05 ms`.
   - **4-Layer Cloud Audit + CloudEvents Actor Lineage**: Outbound Eventarc/Pub/Sub gRPC calls record `authenticationInfo.principalSubject` in Cloud Audit Logs, attach `X-Goog-Request-Reason`, stamp verified CloudEvents extension attribute **`ce-actorsubject`** (`actorsubject` in protobuf / `x-bridge-audit-actor` in Pub/Sub) on every emitted event so downstream Cloud Run/Workflows targets inherit non-repudiable caller lineage, and write `bridge.audit.v1` structured entries to the locked audit sink.
2. **`VERIFIED_HMAC_MAPPING` *(Multi-caller static IAM estates)***:
   - Recomputes and verifies SigV4 `AWS4-HMAC-SHA256` against Secret Manager verifier keys and impersonates mapped per-caller GCP Service Accounts (`iamcredentials.googleapis.com`).
3. **`WORKLOAD_PASSTHROUGH` *(Explicit opt-in restricted strictly to `127.0.0.1` headless producers)***:
   - Skips per-request SigV4 cryptographic verification on loopback (`127.0.0.1` only) and publishes using the pod/VM's **GCP Workload Identity Service Account (ADC)**.

---

## 3. Control Plane vs. Data Plane Contract

| Operation | Category | `AUTO_PROVISION_DEV=false` (Prod Default) | `AUTO_PROVISION_DEV=true` (Dev / CI) |
| :--- | :--- | :--- | :--- |
| `PutEvents`, `PutPartnerEvents` | Data Plane | **100% Supported** | **100% Supported** |
| `TestEventPattern` | Stateless Validation | **100% Supported** (Executes local Go EventBridge Pattern evaluator) | **100% Supported** |
| `DescribeEventBus`, `ListEventBuses`, `DescribeRule`, `ListRules`, `ListTargetsByRule`, `ListRuleNamesByTarget`, `ListTagsForResource` | Discovery Control Plane | **100% Supported** (Reads Eventarc MessageBus & Enrollment metadata) | **100% Supported** |
| `CreateEventBus`, `PutRule`, `PutTargets`, `EnableRule`, `DisableRule` | Mutating DDL | **Idempotent Verify Only**: Succeeds (`200 OK`) if equivalent Eventarc MessageBus/Enrollment already exists; rejects missing/drifted config with `AccessDeniedException` (`400`) | **Compiles EventPattern -> CEL** and provisions Eventarc Enrollment & Pipeline dynamically |
| `DeleteEventBus`, `DeleteRule`, `RemoveTargets` | Destructive DDL | **Rejected** (`AccessDeniedException` — Terraform owns production DDL) | **Supported** |

*(Scope Note: **Amazon EventBridge Scheduler** `CreateSchedule` one-time and cron schedules are outside the EventBus data plane and map directly to **Google Cloud Tasks** for one-shot `at(...)` schedules and **Google Cloud Scheduler** for recurring `cron(...)`/`rate(...)` schedules).*

---

## 4. Deep Wire-Protocol Contract (Stage 1 Go Bridge)

### 4.1 Dual Encoding Support: AWS JSON 1.1 & Smithy RPC v2 CBOR
1. **AWS JSON 1.1 (Classic & Current Default)**:
   - `POST /`
   - `Content-Type: application/x-amz-json-1.1`
   - `X-Amz-Target: AWSEvents.PutEvents` (also accepts legacy `CloudWatchEvents.PutEvents` alias)
2. **Smithy RPC v2 CBOR (`rpc-v2-cbor`)**:
   - Modern AWS SDKs supporting Smithy RPC v2 may send `POST /service/AWSEvents/operation/PutEvents` with headers `Content-Type: application/cbor`, `Accept: application/cbor`, and `smithy-protocol: rpc-v2-cbor`.
   - The Go bridge detects `smithy-protocol: rpc-v2-cbor` (or `/service/AWSEvents/operation/<Op>`) and marshals/unmarshals RFC 8949 CBOR payloads seamlessly (converting CBOR tag `1` epoch timestamps to `time.Time`).

### 4.2 `PutEvents` Wire Examples (Including Partial Failure Semantics)

#### Request (`AWSEvents.PutEvents`)
```http
POST / HTTP/1.1
Host: 127.0.0.1:4567
Content-Type: application/x-amz-json-1.1
X-Amz-Target: AWSEvents.PutEvents

{
  "Entries": [
    {
      "Time": 1764266400.125,
      "Source": "com.acme.checkout",
      "Resources": [
        "arn:aws:dynamodb:us-east-1:123456789012:table/Orders"
      ],
      "DetailType": "Order Completed",
      "Detail": "{\"orderId\":\"ord-771\",\"total\":259.99,\"currency\":\"USD\"}",
      "EventBusName": "commerce-bus",
      "TraceHeader": "Root=1-67475e20-12a4b8c9d0e1f2a3b4c5d6e7"
    },
    {
      "Source": "com.acme.checkout",
      "DetailType": "Order Completed",
      "Detail": "NOT_A_JSON_OBJECT",
      "EventBusName": "commerce-bus"
    }
  ]
}
```

#### Response (HTTP `200 OK` with Partial Failure Tracking)
```http
HTTP/1.1 200 OK
Content-Type: application/x-amz-json-1.1
x-amzn-RequestId: 52f09a1b-4489-4c91-a211-8899aabbccdd

{
  "FailedEntryCount": 1,
  "Entries": [
    {
      "EventId": "01936e98-7a10-7b22-9c11-445566778899"
    },
    {
      "ErrorCode": "MalformedDetail",
      "ErrorMessage": "Detail is malformed: must be a valid JSON object."
    }
  ]
}
```

### 4.3 Exact Entry Validation & 256 KB Batch Size Calculation
AWS EventBridge enforces strict structural and byte-budget invariants that callers and SDK batchers rely upon:

1. **Batch Cardinality**: `1 <= len(Entries) <= 10`. Empty `Entries` or `len(Entries) > 10` returns HTTP `400` (`ValidationException`).
2. **Mandatory Entry Fields**:
   - Missing `Source`, `DetailType`, or `Detail` -> Per-entry error (`InvalidArgument`, increments `FailedEntryCount`, does **not** fail valid sibling entries!).
   - `Detail` validation: Must parse as a top-level **JSON Object** (`{ ... }`). Bare strings, numbers, arrays, or invalid JSON fail that entry with `ErrorCode: "MalformedDetail"`.
3. **Exact 256 KB (`262,144` Bytes) Batch Size Formula**:
   For each entry `i`, the bridge computes:
   ```text
   size(entry_i) =
       (14                     if entry_i.Time != nil else 0)
     + len_utf8(entry_i.Source)
     + len_utf8(entry_i.DetailType)
     + len_utf8(entry_i.Detail)
     + sum_{r in entry_i.Resources}( len_utf8(r) )
     + len_utf8(entry_i.TraceHeader)
   ```
   If $\sum_i \text{size}(\text{entry}_i) > 262,144$ bytes (configurable via `MAX_PUT_EVENTS_BYTES`, default `262144`), the entire request is rejected with HTTP `400` `"__type": "ValidationException"`, `"message": "Total size of the entries in the request is over the limit."`, matching AWS EventBridge's exact pre-flight check.
4. **Grouped Bus Dispatch**: Valid entries within a batch are grouped by resolved `EventBusName` and dispatched in parallel vectorized `PublishEventsRequest` calls to Eventarc Advanced (or `PublishRequest` to Pub/Sub), preserving original `[0..N-1]` response slice ordering.

### 4.4 EventBridge Event Pattern -> Eventarc CEL Compiler

Eventarc Advanced **Enrollments** filter events using **Common Expression Language (CEL)** (`cel_expression`), which has native access to both CloudEvents attributes (`message.source`, `message.type`, `message.subject`, `message.attributes[...]`) and decoded JSON payload fields (`json.decode(message.data)` / `data`).

The bridge and its accompanying Terraform rule compiler (`eb_pattern_to_cel`) deterministically translate EventBridge Event Pattern JSON into Eventarc CEL:

| EventBridge Pattern Construct | EventBridge Rule JSON Snippet | Compiled Eventarc Advanced CEL Expression | Pub/Sub Filter Fallback (`pubsub_hybrid`) |
| :--- | :--- | :--- | :--- |
| Top-level `source` & `detail-type` | `{"source": ["com.acme.orders"], "detail-type": ["Order Created"]}` | `message.source == "com.acme.orders" && message.ebdetailtype == "Order Created"` | `attributes."ce-source" = "com.acme.orders" AND attributes.ebdetailtype = "Order Created"` |
| Nested `detail` Exact Array | `{"detail": {"status": ["PAID", "SHIPPED"]}}` | ` (Payload.status in ["PAID", "SHIPPED"]) ` *(where `Payload = json.decode(message.data)`)* | Requires attribute promotion or Eventarc Advanced |
| `prefix` / `suffix` | `{"detail": {"sku": [{"prefix": "PRO-"}, {"suffix": "-XL"}]}}` | `Payload.sku.startsWith("PRO-") \|\| Payload.sku.endsWith("-XL")` | `hasPrefix(attributes.sku, "PRO-")` *(prefix only)* |
| `equals-ignore-case` | `{"detail": {"country": [{"equals-ignore-case": "us"}]}}` | `Payload.country.lowerAscii() == "us"` | Evaluated via Eventarc Advanced |
| `anything-but` (List / Prefix) | `{"detail": {"env": [{"anything-but": ["dev", "test"]}]}}` | `"env" in Payload && !(Payload.env in ["dev", "test"])` | `attributes:env AND attributes.env != "dev" AND attributes.env != "test"` |
| `numeric` Range | `{"detail": {"total": [{"numeric": [">=", 100, "<", 5000]}]}}` | `(double(Payload.total) >= 100.0 && double(Payload.total) < 5000.0)` | Evaluated via Eventarc Advanced |
| `exists` (`true` / `false`) | `{"detail": {"couponCode": [{"exists": false}]}}` | `!("couponCode" in Payload)` | `NOT attributes:couponCode` |
| `wildcard` | `{"detail": {"path": [{"wildcard": "/api/*/v1/*"}]}}` | `Payload.path.matches("^/api/.*/v1/.*$")` | Evaluated via Eventarc Advanced |
| `$or` Combinator | `{"$or": [{"detail": {"tier": ["VIP"]}}, {"detail": {"total": [{"numeric": [">", 1000]}]}}]}` | `(Payload.tier == "VIP") \|\| (double(Payload.total) > 1000.0)` | Boolean `OR` if context-only; else Eventarc Advanced |
| `cidr` (IPv4 / IPv6) | `{"detail": {"ip": [{"cidr": "10.0.0.0/8"}]}}` | `cidrMatch(Payload.ip, "10.0.0.0/8")` *(or regex/int prefix range in standard CEL)* | Evaluated via Eventarc Pipeline / Advanced |

---

## 5. Message Representation: `BILINGUAL_NATIVE` vs. `STRICT_ENVELOPE`

### 5.1 `BILINGUAL_NATIVE` CloudEvents v1.0 Mapping (Default)
Eventarc's native envelope **is** CNCF **CloudEvents v1.0**. By mapping EventBridge fields directly onto standard CloudEvents attributes and keeping `data` as the clean `Detail` JSON object, Stage 1, Stage 2, and Stage 3 producers/consumers interoperate seamlessly:

| EventBridge `PutEvents` Field | CloudEvents v1.0 Attribute / Protobuf Field | Pub/Sub `PubsubMessage` Equivalent (`pubsub_hybrid`) | Value & Reversible Normalization Rules |
| :--- | :--- | :--- | :--- |
| *(Implicit)* | `specversion` | `Attributes["ce-specversion"]` | `"1.0"` |
| Generated UUIDv7 | `id` | `Attributes["ce-id"]` | `"01936e98-7a10-7b22-9c11-445566778899"` |
| `Source` | `source` | `Attributes["ce-source"]` | Verbatim URI-reference (e.g., `"com.acme.checkout"`) |
| `DetailType` | `type` + `ebdetailtype` | `Attributes["ce-type"]` + `Attributes["ebdetailtype"]` | Eventarc requires reverse-DNS / token-safe `ce-type` (`[a-zA-Z0-9._-]+`, no spaces). Bridge normalizes `"Order Completed"` -> `type = "eb.com.acme.checkout.Order_Completed"` while preserving exact `"Order Completed"` in extension attribute `ebdetailtype`! |
| `Time` | `time` | `Attributes["ce-time"]` | RFC 3339 UTC timestamp (defaults to `now()` if omitted) |
| *(Implicit)* | `datacontenttype` | `Attributes["ce-datacontenttype"]` | `"application/json"` |
| `Resources[0]` | `subject` (when non-empty) | `Attributes["ce-subject"]` | Primary resource ARN/URI; full JSON array preserved in `ebresources` if `len > 0` |
| `TraceHeader` | `traceparent` / `awstraceheader` | `Attributes["traceparent"]` | Converts X-Ray `Root=1-...;Parent=...;Sampled=1` to W3C `traceparent` + keeps `awstraceheader` |
| Verified Caller Identity (`FEDERATED_PRINCIPAL` / `VERIFIED_HMAC_MAPPING`) | `actorsubject` (`ce-actorsubject`) | `Attributes["ce-actorsubject"]` & `Attributes["x-bridge-audit-actor"]` | Cryptographically verified caller principal propagated to downstream Eventarc/Pub/Sub consumers |
| `Detail` | `data` (`text_data` / JSON bytes) | `Data` (`[]byte`) | **Unwrapped JSON object** (`{"orderId":"ord-771","total":259.99}`) |

> [!TIP]
> **Supporting Legacy AWS Consumers Expecting the EventBridge Outer Envelope**:
> Native Stage 3 Cloud Run/Workflows handlers prefer clean CloudEvents (`HTTP headers ce-*` + unwrapped JSON body `{"orderId":"ord-771"}`). However, if an existing Stage 1 HTTP/SQS worker parses the classic AWS EventBridge wrapper (`{"version":"0","id":"...","detail-type":"Order Completed","source":"com.acme.checkout","account":"000000000000","time":"...","region":"us-east-1","resources":[...],"detail":{...}}`), attach the Terraform module's built-in **Eventarc Pipeline Input Transformer** (`enable_aws_envelope_transform = true`) on *only that specific Enrollment*! That way, the bus itself stays 100% clean `BILINGUAL_NATIVE` CloudEvents while legacy targets receive the exact AWS JSON wrapper.

### 5.2 `STRICT_ENVELOPE` Mode (`MESSAGE_MODE=STRICT_ENVELOPE`)
When enabled bus-wide, `data` carries the full AWS EventBridge outer JSON envelope (`version: "0"`, `id`, `detail-type`, `source`, `account`, `time`, `region`, `resources`, `detail`) directly as the payload while still populating top-level CloudEvents `ce-source`, `ce-type`, and `ebdetailtype` attributes.

---

## 6. Error & Status Code Mapping Matrix

| GCP Eventarc / Pub/Sub Condition | HTTP Status | AWS JSON 1.1 `__type` (Whole Request) | `PutEventsResultEntry.ErrorCode` (Per-Entry) |
| :--- | :--- | :--- | :--- |
| `Detail` is not a valid JSON object | `200 OK` *(partial)* | N/A | `MalformedDetail` |
| Missing `Source`, `DetailType`, or `Detail` | `200 OK` *(partial)* | N/A | `InvalidArgument` |
| Batch total bytes `> 256 KiB` or `len(Entries) > 10` or `0` | `400 Bad Request` | `ValidationException` | N/A (Request rejected pre-dispatch) |
| Invalid JSON syntax in `TestEventPattern` | `400 Bad Request` | `InvalidEventPatternException` | N/A |
| `codes.NotFound` (Target MessageBus / Topic missing) | `400 Bad Request` *(or per-entry)* | `ResourceNotFoundException` | `InternalException` (with bus diagnostics) |
| `codes.ResourceExhausted` (Quota / Rate limit) | `200 OK` *(partial)* or `400` | `ThrottlingException` | `ThrottlingException` (triggers AWS SDK per-entry backoff!) |
| SigV4 HMAC mismatch / expired STS `SessionToken` / invalid OIDC JWT | `403 Forbidden` | `InvalidSignatureException` / `ExpiredTokenException` | N/A (Logged to `bridge.audit.v1` as `DENY`) |
| `codes.PermissionDenied` / DDL blocked (`AUTO_PROVISION_DEV=false`) | `400 Bad Request` | `AccessDeniedException` | `AccessDenied` |
| `codes.Unavailable` / `codes.DeadlineExceeded` / `codes.Internal` | `200 OK` *(partial)* or `500` | `InternalException` | `InternalException` |

---

## 7. Stage 2 Source-Compatible Wrapper Libraries (All 5 Languages)

Stage 2 libraries implement the AWS EventBridge client API directly over Eventarc Publishing gRPC (`google.cloud.eventarc.publishing.v1.Publisher`) and Cloud Pub/Sub gRPC, preserving `FailedEntryCount` partial-failure semantics while exposing `.native`.

| Language | Package Name | Source SDK Surface Mirrored | `.native` Escape Hatch |
| :--- | :--- | :--- | :--- |
| **Python** | `gcp-bridge-aws-eventbridge` | `boto3.client("events")` | `google.cloud.eventarc_publishing_v1.PublisherClient` |
| **TypeScript / Node.js** | `@gcp-migration-bridges/aws-eventbridge` | `@aws-sdk/client-eventbridge` (`EventBridgeClient`, `PutEventsCommand`) | `@google-cloud/eventarc-publishing` (`PublisherClient`) |
| **Java** | `dev.gcpmigrationbridges:aws-eventbridge` | `software.amazon.awssdk.services.eventbridge.EventBridgeClient` / `EventBridgeAsyncClient` | `com.google.cloud.eventarc.publishing.v1.PublisherClient` |
| **C# / .NET** | `GcpMigrationBridges.Aws.EventBridge` | `Amazon.EventBridge.IAmazonEventBridge` | `Google.Cloud.Eventarc.Publishing.V1.PublisherClient` |
| **Go** | `github.com/mdhedley/gcp-migration-bridges/sdks/go/awseventbridge` | `*eventbridge.Client` (`PutEvents`, `TestEventPattern`) | `*publishing.PublisherClient` (`cloud.google.com/go/eventarc/publishing/apiv1`) |

### 7.1 Python (`gcp-bridge-aws-eventbridge`)
```python
from gcp_bridge_aws_eventbridge import EventBridgeClient

events = EventBridgeClient(project_id="my-gcp-proj", region="us-central1")

resp = events.put_events(
    Entries=[
        {
            "Source": "com.acme.checkout",
            "DetailType": "Order Completed",
            "Detail": '{"orderId": "ord-771", "total": 259.99}',
            "EventBusName": "commerce-bus",
        }
    ]
)
assert resp["FailedEntryCount"] == 0

# Escape hatch to Google Cloud Eventarc PublisherClient
bus_path = f"projects/my-gcp-proj/locations/us-central1/messageBuses/eb-commerce-bus"
_ = events.native  # google.cloud.eventarc_publishing_v1.PublisherClient
```

### 7.2 TypeScript / Node.js (`@gcp-migration-bridges/aws-eventbridge`)
```typescript
import { EventBridgeClient, PutEventsCommand } from "@gcp-migration-bridges/aws-eventbridge";

const eb = new EventBridgeClient({ projectId: "my-gcp-proj", location: "us-central1" });

const out = await eb.send(new PutEventsCommand({
  Entries: [{
    Source: "com.acme.checkout",
    DetailType: "Order Completed",
    Detail: JSON.stringify({ orderId: "ord-771", total: 259.99 }),
    EventBusName: "commerce-bus",
  }],
}));

// Escape hatch to native @google-cloud/eventarc-publishing PublisherClient
const nativePublisher = eb.native;
```

### 7.3 Java (`dev.gcpmigrationbridges:aws-eventbridge`)
```java
import dev.gcpmigrationbridges.aws.eventbridge.GcpEventBridgeClient;
import software.amazon.awssdk.services.eventbridge.EventBridgeClient;
import software.amazon.awssdk.services.eventbridge.model.*;

GcpEventBridgeClient eb = GcpEventBridgeClient.builder()
    .projectId("my-gcp-proj")
    .location("us-central1")
    .build();
EventBridgeClient awsClient = eb;

PutEventsResponse resp = awsClient.putEvents(PutEventsRequest.builder()
    .entries(PutEventsRequestEntry.builder()
        .source("com.acme.checkout")
        .detailType("Order Completed")
        .detail("{\"orderId\":\"ord-771\"}")
        .eventBusName("commerce-bus")
        .build())
    .build());

// Escape hatch to com.google.cloud.eventarc.publishing.v1.PublisherClient
var nativeClient = eb.getNative();
```

### 7.4 C# / .NET (`GcpMigrationBridges.Aws.EventBridge`)
```csharp
using Amazon.EventBridge;
using Amazon.EventBridge.Model;
using GcpMigrationBridges.Aws.EventBridge;

GcpAmazonEventBridgeClient eb = new(new GcpEventBridgeOptions
{
    ProjectId = "my-gcp-proj",
    Location = "us-central1"
});
IAmazonEventBridge client = eb;

var response = await client.PutEventsAsync(new PutEventsRequest
{
    Entries = {
        new PutEventsRequestEntry
        {
            Source = "com.acme.checkout",
            DetailType = "Order Completed",
            Detail = "{\"orderId\":\"ord-771\"}",
            EventBusName = "commerce-bus"
        }
    }
});

var nativePublisher = eb.Native; // Google.Cloud.Eventarc.Publishing.V1.PublisherClient
```

### 7.5 Go (`github.com/mdhedley/gcp-migration-bridges/sdks/go/awseventbridge`)
```go
package main

import (
	"context"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/eventbridge"
	"github.com/aws/aws-sdk-go-v2/service/eventbridge/types"
	"github.com/mdhedley/gcp-migration-bridges/sdks/go/awseventbridge"
)

func publishOrder(ctx context.Context) error {
	client, err := awseventbridge.NewClient(ctx, awseventbridge.Config{
		ProjectID: "my-gcp-proj",
		Location:  "us-central1",
	})
	if err != nil {
		return err
	}
	defer client.Close()

	_, err = client.PutEvents(ctx, &eventbridge.PutEventsInput{
		Entries: []types.PutEventsRequestEntry{{
			Source:       aws.String("com.acme.checkout"),
			DetailType:   aws.String("Order Completed"),
			Detail:       aws.String(`{"orderId":"ord-771"}`),
			EventBusName: aws.String("commerce-bus"),
		}},
	})

	_ = client.Native() // *publishing.PublisherClient
	return err
}
```

---

## 8. Deployment Topologies & Composable Terraform Contract

### 8.1 Terraform Module (`//terraform/modules/aws-eventbridge`)
The Terraform module provisions **Eventarc Advanced Message Buses**, compiles AWS **EventBridge Event Pattern JSON** into **Eventarc CEL Enrollments**, configures **Eventarc Pipelines** (for HTTP/Cloud Run/Workflows/Pub/Sub targets, Input Transformations, retry policies, and Dead-Letter Pub/Sub topics), and outputs the Stage 1 Sidecar or VPC-Internal Gateway configuration.

#### Input Variables (`variables.tf`)
| Variable | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `project_id` | `string` | *(required)* | Target GCP Project ID |
| `region` | `string` | *(required)* | GCP Region for Eventarc Message Buses & Pipelines |
| `event_buses` | `map(object)` | `{"default" = {}}` | Map of EventBridge bus names (`backend_mode = "eventarc_advanced" \| "pubsub_hybrid"`, `kms_key_name`) |
| `rules` | `map(object)` | `{}` | Map of rules: `event_bus_name`, `event_pattern_json` (auto-compiled to CEL!), `enabled`, and `targets` list (`type = "cloud_run" \| "pubsub" \| "workflows" \| "http"`, `uri`, `enable_aws_envelope_transform`, `dlq_topic`, `max_retry_attempts`) |
| `deployment_mode` | `string` | `"sidecar"` | `"sidecar"` (`127.0.0.1:4567`) or `"gateway"` (VPC-internal Cloud Run service) |
| `message_mode` | `string` | `"BILINGUAL_NATIVE"` | `"BILINGUAL_NATIVE"` or `"STRICT_ENVELOPE"` |
| `auth_mode` | `string` | `"FEDERATED_PRINCIPAL"` | `"FEDERATED_PRINCIPAL"` (STS + SigV4 + Workforce/Workload Federation), `"VERIFIED_HMAC_MAPPING"`, or `"WORKLOAD_PASSTHROUGH"` (`127.0.0.1` only) |
| `workforce_identity_pool_id` | `string` | `null` | GCP Workforce/Workload Identity Pool ID for `FEDERATED_PRINCIPAL` token exchange |
| `oidc_jwks_uri` / `oidc_issuer` | `string` | `null` | Upstream OIDC JWKS URI & issuer URL for `AssumeRoleWithWebIdentity` / `X-Bridge-Actor-Token` |
| `sts_session_kms_key_id` | `string` | `null` | Cloud KMS CryptoKey ID sealing stateless `X-Amz-Security-Token` AEAD session envelopes |
| `audit_profile` | `string` | `"mutations_and_denials"` | `"compliance_strict"`, `"mutations_and_denials"`, or `"minimal"` (`bridge.audit.v1` + Data Access Audit Logs) |
| `immutable_audit_retention_days` | `number` | `365` | Locked Cloud Logging bucket retention days when `audit_profile = "compliance_strict"` |

#### Outputs (`outputs.tf`)
| Output | Description |
| :--- | :--- |
| `sidecar_container_spec` | Container definition (`gcr.io/.../aws-eventbridge`, port `4567`, `< 30 MB` distroless) |
| `client_env_vars` | `{ AWS_ENDPOINT_URL_EVENTBRIDGE = "http://127.0.0.1:4567", ... }` |
| `message_bus_ids` | Map of logical bus name -> `projects/<id>/locations/<region>/messageBuses/<name>` |
| `compiled_cel_expressions` | Diagnostic map showing each rule's AWS EventPattern -> compiled Eventarc CEL expression |

#### Least-Privilege IAM Roles
| Principal | GCP Role | Scope | Justification |
| :--- | :--- | :--- | :--- |
| Bridge / Stage 2 Producer SA | `roles/eventarc.publisher` | Specific Eventarc Message Buses | Publish CloudEvents via `Publisher.PublishEvents` |
| Bridge / Stage 2 Producer SA *(if `pubsub_hybrid`)* | `roles/pubsub.publisher` | Specific Bus Pub/Sub Topics | High-throughput Pub/Sub publication |
| Bridge SA | `roles/eventarc.viewer` | Project / Location | `DescribeEventBus`, `ListRules`, `ListTargetsByRule` |
| Eventarc Pipeline SA | `roles/run.invoker` / `roles/workflows.invoker` / `roles/pubsub.publisher` | Specific Target Cloud Run / Workflows / Pub/Sub DLQ | Least-privilege downstream target invocation |

---

## 9. Quantitative Scaling Analysis, Limits & Operational Caveats

### 9.1 AWS EventBridge vs. Google Cloud Eventarc Advanced Quotas

| Dimension | AWS EventBridge Limit | GCP Eventarc Advanced / Pub/Sub Limit | Bridge Handling & Scaling Strategy |
| :--- | :--- | :--- | :--- |
| **Max Batch Request Payload** | `256 KiB` across up to `10` entries | Eventarc `PublishEvents`: **`1 MiB`** per CloudEvent (`10 MB` in `pubsub_hybrid`) | Bridge enforces exact `256 KiB` AWS size calculation by default (`MAX_PUT_EVENTS_BYTES=262144`), tunable up to `1 MiB` when migrating away from AWS limits. |
| **Publish Throughput (`PutEvents`)** | `10,000–100,000` invocations/sec regional soft limit | Eventarc Advanced: **`10,000 QPS` / `20 MB/s`** per region default (adjustable); Pub/Sub: **`GB/s`** | Use `eventarc_advanced` for rich CEL routing (`<= 10k–50k EPS`); switch high-firehose buses (`> 50k EPS`) to `pubsub_hybrid` seamlessly via Terraform `backend_mode`. |
| **Rules per Event Bus** | `300` rules per bus (`5` targets per rule) | Up to **`500+` Enrollments** per Eventarc Message Bus (adjustable quota) | 1 EventBridge Rule with `K` targets maps to `K` Eventarc Enrollments/Pipelines (or `1` Enrollment -> Fanout Pub/Sub Topic -> `K` Subscriptions when `K` is large). |
| **Target Retry Window** | Up to `24 hours` / `185` retries | Eventarc Pipeline Retry Policy: configurable `max_attempts` (`1..100`) + exponential backoff; Pub/Sub Push backoff up to `600s` + `31d` retention | Configure `dlq_topic` on every Eventarc Pipeline so exhausted retries land durably in Pub/Sub DLQ with zero event loss. |
| **Archive & Replay** | EventBridge Archive & Replay | Not built into Eventarc MessageBus directly | Terraform module offers `enable_gcs_archive = true`, attaching an catch-all Enrollment -> Cloud Pub/Sub -> **BigQuery / GCS Avro Subscription** (zero-code managed export) with a replay CLI utility. |

### 9.2 Performance & Footprint (Stage 1 Go Sidecar)
- **Stateless Execution**: Unlike queue bridges, `aws-eventbridge` holds **zero per-message lease state**. Memory footprint remains flat at **`~12 MB` RSS** even at `10,000 PutEvents/sec`.
- **Latency Overhead**: JSON 1.1 / CBOR decode + CloudEvent protobuf construction over pooled HTTP/2 gRPC channel adds **`< 0.25 ms` p99** on loopback.

### 9.3 Observability Contract
- Metrics (`:9090/metrics` & OpenTelemetry):
  - `bridge_eventbridge_put_events_batches_total{bus, protocol="json1_1|cbor"}`
  - `bridge_eventbridge_entries_total{bus, source, detail_type, status="ok|malformed_detail|throttled|error"}`
  - `bridge_eventbridge_publish_latency_seconds{bus, backend="eventarc|pubsub"}`
- Trace Context: Automatically translates AWS X-Ray `TraceHeader` into W3C `traceparent` on the emitted CloudEvent so distributed traces span Stage 1 AWS producers through Eventarc Pipelines into Stage 3 Cloud Run targets in **Cloud Trace**.
