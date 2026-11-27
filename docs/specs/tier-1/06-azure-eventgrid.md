# Tier 1 Specification 06: Azure Event Grid to Google Cloud Eventarc & Cloud Pub/Sub

| Metadata | Value |
| :--- | :--- |
| **Spec ID** | `TIER1-06` |
| **Bridge Slug** | `azure-eventgrid` |
| **Source Services** | Azure Event Grid (Custom Topics, Event Domains, Webhook Push Subscriptions, and Event Grid Namespaces `2024-06-01` Pull Delivery) |
| **Target GCP Services** | Google Cloud Eventarc Advanced (Message Buses, CEL Enrollments, Pipelines) & Google Cloud Pub/Sub (Namespaces Pull Delivery & DLQ) |
| **Stage 1 Runtime** | Go 1.23+ (`gcr.io/distroless/static-debian12:nonroot`, static binary `< 21 MB` / `< 30 MB` image) |
| **Stage 2 SDK Languages** | Python, TypeScript/Node.js, Java, C#/.NET, Go |
| **Default Wire Representation** | `BILINGUAL_NATIVE` (CloudEvents v1.0; Opt-in `STRICT_ENVELOPE`) |
| **Default Topology** | Localhost Sidecar (`127.0.0.1:4568`), Optional VPC-Internal Cloud Run Gateway |

---

## 1. Executive Summary & Architectural Overview

`azure-eventgrid` bridges **Azure Event Grid**—spanning classic Custom Topics, multi-tenant Event Domains (`2018-01-01`), Push/Webhook Event Subscriptions, and modern **Event Grid Namespaces Pull Delivery (`2024-06-01`)**—onto **Google Cloud Eventarc** and **Google Cloud Pub/Sub**.

Because Azure Event Grid natively adopted CNCF **CloudEvents v1.0** alongside its legacy `EventGridEvent` schema, `azure-eventgrid` achieves remarkably clean cross-stage interoperability:

1. **Stage 1 — Zero-Code Go Wire-Protocol Bridge**: Unmodified producers (`Azure.Messaging.EventGrid` and `Azure.Messaging.EventGrid.Namespaces`) point their Topic/Domain/Namespace URI to `http://127.0.0.1:4568` (or a VPC-internal gateway). The Go bridge ingests `EventGridEvent[]`, single `CloudEvent`, and `application/cloudevents-batch+json` payloads, enforces configurable 3-mode caller identity verification and 4-layer Cloud Audit attribution (`FEDERATED_PRINCIPAL` Entra/OIDC JWT federation, `VERIFIED_HMAC_MAPPING` Secret Manager SAS/Key verification, or `127.0.0.1`-only `WORKLOAD_PASSTHROUGH`), translates `EventGridEvent` records into clean `BILINGUAL_NATIVE` CloudEvents v1.0, routes Push/Domain traffic to **Eventarc Advanced** (or Pub/Sub), and serves Event Grid Namespace `:receive`, `:acknowledge`, `:release`, `:reject`, and `:renewLock` calls directly against **Cloud Pub/Sub** subscriptions.
2. **Stage 2 — Source-Compatible Multi-Language Wrappers**: Drop-in packages mirroring `EventGridPublisherClient`, `EventGridSenderClient`, and `EventGridReceiverClient` across all 5 languages communicate directly over gRPC with Eventarc and Pub/Sub, support verified actor propagation (`WithAuditActor`), and expose `.native` / `.Native` for incremental refactoring.
3. **Stage 3 — Pure Native Eventarc & Cloud Run**: Cloud Run HTTP services receiving CloudEvents v1.0 from Eventarc require **zero wrapper or bridge** once subscribed via Eventarc Triggers/Pipelines, coexisting live with Stage 1 and Stage 2 workloads.

```mermaid
flowchart LR
    subgraph Stage1["Stage 1: Unmodified Azure Workloads"]
        PubApp["Publisher (EventGridPublisherClient)"]
        PullApp["Namespace Worker (EventGridReceiverClient)"]
        Bridge["Go Wire Bridge (127.0.0.1:4568)"]
        PubApp -->|"POST /api/events (EG or CE v1.0)"| Bridge
        PullApp -->|"POST :receive / :ack / :release / :reject"| Bridge
    end

    subgraph Stage2["Stage 2: Wrapper SDKs"]
        HybridApp["App (Bridge SDK + .native)"]
    end

    subgraph Stage3["Stage 3: Native CloudEvents"]
        NativeRun["Cloud Run / GKE (CloudEvents HTTP)"]
    end

    subgraph GCP["Google Cloud Platform (Federated Principal / ADC)"]
        Bus["Eventarc Advanced Message Bus"]
        Enroll["CEL Enrollment + Pipeline"]
        PSTopic["Cloud Pub/Sub Topic (Namespace Broker)"]
        PSSub["Cloud Pub/Sub Pull Subscription"]
        PSDLQ["Pub/Sub Dead-Letter Topic"]
    end

    Bridge -->|"gRPC PublishEvents"| Bus
    Bridge -->|"gRPC Publish / Pull / ModifyAck"| PSTopic
    HybridApp -->|"gRPC"| Bus
    HybridApp -->|"gRPC"| PSTopic
    PSTopic --> PSSub
    PSSub -->|"Rejected / MaxAttempts"| PSDLQ
    Bus --> Enroll
    Enroll -->|"Native CloudEvents v1.0 Push"| NativeRun
```

---

## 2. Connectivity, Identity Attribution (`AUTH_MODE`) & Audit Architecture

### 2.1 Client Endpoint Injection
Azure Event Grid SDKs construct clients directly from an endpoint `Uri` plus either `DefaultAzureCredential` (`OnBehalfOfCredential`) or `AzureKeyCredential`/`AzureSasCredential`—no DNS overrides or TLS MITM certificates are required:

```bash
# Custom Topic or Event Domain Endpoint (2018-01-01)
export AZURE_EVENTGRID_TOPIC_ENDPOINT="http://127.0.0.1:4568/topics/orders-topic/api/events"
export AZURE_EVENTGRID_DOMAIN_ENDPOINT="http://127.0.0.1:4568/domains/saas-events/api/events"

# Event Grid Namespace Endpoint (2024-06-01 Pull & Push)
export AZURE_EVENTGRID_NAMESPACE_ENDPOINT="http://127.0.0.1:4568"

# Mode A (FEDERATED_PRINCIPAL): SDK authenticates via DefaultAzureCredential / Bearer JWT
# Mode B (VERIFIED_HMAC_MAPPING): Verified against Secret Manager; Mode C (127.0.0.1 passthrough): placeholder
export AZURE_EVENTGRID_ACCESS_KEY="unused-workload-identity-placeholder"
```

*Note on URL Path Routing*: Classic Azure Event Grid hosts each Custom Topic on its own subdomain (`https://<topic>.<region>-1.eventgrid.azure.net/api/events`). On localhost sidecars or shared gateways, the Go bridge resolves the target topic/domain in priority order:
1. Path prefix `/topics/{topicName}/api/events`, `/domains/{domainName}/api/events`, or Namespace path `/topics/{topicName}:publish`.
2. `Host` header subdomain prefix (`<topicName>.localhost` or `<topicName>.*`).
3. Fallback `DEFAULT_TOPIC_NAME` configured on the sidecar container when applications pass bare `http://127.0.0.1:4568/api/events`.

### 2.2 Three-Mode Caller Verification & 4-Layer Cloud Audit (`AUTH_MODE`)
Per [06-identity-and-audit-architecture.md](../../architecture/06-identity-and-audit-architecture.md), `azure-eventgrid` enforces three configurable authentication and audit attribution modes across `Authorization: Bearer <JWT>`, `aeg-sas-token`, `aeg-sas-key`, and `Authorization: SharedAccessSignature`:

1. **`FEDERATED_PRINCIPAL` *(Default for user-attributed workloads & `gateway` deployments)***:
   - **Entra ID / OIDC Bearer JWT Verification**: Cryptographically verifies `Authorization: Bearer <JWT>` (standard in `EventGridPublisherClient` RBAC and `EventGridSenderClient` / `EventGridReceiverClient` Namespaces `2024-06-01`) against cached Entra/OIDC JWKS, then exchanges the verified token via RFC 8693 **GCP Workforce / Workload Identity Federation** (`sts.googleapis.com/v1/token`, cached in a singleflight sharded encrypted token cache). Shared publisher pools can also supply `X-Bridge-Actor-Token: <JWT>` verified locally via JWKS in `< 0.05 ms`.
   - **4-Layer Cloud Audit + CloudEvents Actor Lineage**: Outbound Eventarc `PublishEvents` and Pub/Sub RPCs execute with per-RPC federated credentials (`authenticationInfo.principalSubject` in GCP Cloud Audit Logs), attach `X-Goog-Request-Reason`, stamp verified CloudEvents extension attribute **`ce-actorsubject`** (`actorsubject` / `x-bridge-audit-actor`) for downstream consumer lineage, and emit `bridge.audit.v1` structured audit records (including `401` auth rejections) to the locked audit sink.
2. **`VERIFIED_HMAC_MAPPING` *(Multi-caller `aeg-sas-key` / `aeg-sas-token` estates)***:
   - Cryptographically verifies `aeg-sas-token` / `SharedAccessSignature` HMAC-SHA256 signatures or constant-time `aeg-sas-key` digests against verifier secrets in **GCP Secret Manager**, impersonating the mapped per-caller GCP Service Account (`iamcredentials.googleapis.com`).
3. **`WORKLOAD_PASSTHROUGH` *(Explicit opt-in restricted strictly to `127.0.0.1` headless background workers)***:
   - Validates credential header presence without per-request cryptographic verification on `127.0.0.1` only (refusing `0.0.0.0` bind without explicit break-glass override) and executes outbound RPCs using the pod/VM's **GCP Workload Identity Service Account (ADC)**.

---

## 3. Control Plane vs. Data Plane Contract

| Operation | API Surface | `AUTO_PROVISION_DEV=false` (Prod Default) | `AUTO_PROVISION_DEV=true` (Dev / CI) |
| :--- | :--- | :--- | :--- |
| Publish (`EventGridEvent[]`, `CloudEvent`, `CloudEvent[]`) | `2018-01-01` & `2024-06-01` `:publish` | **100% Supported** | **100% Supported** |
| Namespace Pull (`:receive`, `:acknowledge`, `:release`, `:reject`, `:renewLock`) | `2024-06-01` / `2023-11-01` Data Plane | **100% Supported** | **100% Supported** |
| Webhook Validation Handshake (`SubscriptionValidationEvent` & CloudEvents `OPTIONS`) | Push Receiver Compatibility Shim | **100% Supported** | **100% Supported** |
| ARM Control Plane (`Microsoft.EventGrid/topics`, `eventSubscriptions`, `namespaces` `GET`) | Read / Discovery | **Supported** (Maps Eventarc MessageBuses, Enrollments & Pub/Sub Subscriptions) | **Supported** |
| ARM Mutating DDL (`PUT` / `PATCH` / `DELETE` Topics & Event Subscriptions) | Mutating DDL | **Rejected (`403 Forbidden`)** — Terraform owns production DDL | **Auto-Provisions** Eventarc Enrollments & Pub/Sub Topics/Subscriptions |

---

## 4. Deep Wire-Protocol Contract (Stage 1 Go Bridge)

### 4.1 Custom Topics & Event Domains Ingestion (`api-version=2018-01-01`)
The bridge inspects `Content-Type` and payload structure on `POST .../api/events` (and Namespace `:publish`) to support all three official Event Grid wire formats:

#### Schema A: `EventGridEvent` Batch (`Content-Type: application/json`)
```http
POST /topics/orders-topic/api/events?api-version=2018-01-01 HTTP/1.1
Host: 127.0.0.1:4568
aeg-sas-key: unused-placeholder
Content-Type: application/json; charset=utf-8

[
  {
    "id": "831e1650-001e-001b-66ab-eeb76e069631",
    "topic": "/domains/saas-events/topics/tenant-acme",
    "subject": "orders/ord-9912",
    "eventType": "Acme.Orders.OrderCreated",
    "eventTime": "2026-11-27T17:58:00.0000000Z",
    "data": {
      "orderId": "ord-9912",
      "amount": 149.50
    },
    "dataVersion": "1.0"
  }
]
```
Response: `HTTP/1.1 200 OK` (empty body, header `x-ms-request-id: <uuid>`).

#### Schema B: CloudEvents v1.0 Batch (`Content-Type: application/cloudevents-batch+json`)
```http
POST /topics/orders-topic:publish?api-version=2024-06-01 HTTP/1.1
Host: 127.0.0.1:4568
Authorization: SharedAccessSignature r=http%3A%2F%2F127.0.0.1...
Content-Type: application/cloudevents-batch+json; charset=utf-8

[
  {
    "specversion": "1.0",
    "id": "991e1650-001e-001b-66ab-eeb76e069632",
    "source": "/tenants/acme/checkout",
    "type": "Acme.Orders.OrderCreated",
    "subject": "orders/ord-9912",
    "time": "2026-11-27T17:58:00Z",
    "datacontenttype": "application/json",
    "data": {
      "orderId": "ord-9912",
      "amount": 149.50
    }
  }
]
```

#### Schema C: CloudEvents v1.0 Single Structured (`application/cloudevents+json`) or Binary Mode (`ce-*` Headers)
- Single JSON CloudEvent or HTTP Binary Content Mode (`ce-specversion: 1.0`, `ce-id`, `ce-type`, `ce-source`, `ce-subject`, `ce-time` headers + raw binary/JSON HTTP body) is parsed directly into a native `CloudEvent` without re-encoding `data`.

### 4.2 Event Grid Namespaces Pull Delivery API (`api-version=2024-06-01`)
Event Grid Namespaces introduced brokered Pull Delivery (`Receive`, `Acknowledge`, `Release`, `Reject`, `RenewLock`) over REST. Each Namespace Topic + Event Subscription maps 1:1 onto a **Cloud Pub/Sub Topic + Pull Subscription**:

```mermaid
sequenceDiagram
    participant C as "EventGridReceiverClient"
    participant B as "Go Bridge (:4568)"
    participant PS as "Cloud Pub/Sub Subscription"
    participant DLQ as "Pub/Sub DLQ Topic"

    C->>B: POST .../eventsubscriptions/sub1:receive?maxEvents=10&maxWaitTime=20
    B->>PS: Pull(max_messages=10, timeout=20s)
    PS-->>B: ReceivedMessages (ack_ids, delivery_attempts)
    B-->>C: 200 OK (lockToken="EgV1.tok_1", deliveryCount=1, CloudEvent)

    alt Consumer Acknowledges
        C->>B: POST ...:acknowledge (lockTokens=["EgV1.tok_1"])
        B->>PS: Acknowledge(ack_id)
        B-->>C: 200 OK (succeededLockTokens=["EgV1.tok_1"])
    else Consumer Releases with Backoff Delay (0, 10, 60, 600, 3600s)
        C->>B: POST ...:release?releaseDelayInSeconds=60 (lockTokens=["EgV1.tok_1"])
        B->>PS: ModifyAckDeadline(ack_id, 60s)
        B-->>C: 200 OK (succeededLockTokens=["EgV1.tok_1"])
    else Consumer Rejects (Immediate Poison-Message DLQ)
        C->>B: POST ...:reject (lockTokens=["EgV1.tok_1"])
        B->>DLQ: Publish(message + _eg_rejected="true")
        B->>PS: Acknowledge(ack_id)
        B-->>C: 200 OK (succeededLockTokens=["EgV1.tok_1"])
    end
```

#### Exact Wire Response for `:receive`
```json
{
  "value": [
    {
      "brokerProperties": {
        "lockToken": "EgV1.cHJvamVjdHMvbXktZ2NwLXByb2ovc3Vic2NyaXB0aW9ucy9lZy1vcmRlcnMtc3ViMQ...",
        "deliveryCount": 1
      },
      "event": {
        "specversion": "1.0",
        "id": "991e1650-001e-001b-66ab-eeb76e069632",
        "source": "/tenants/acme/checkout",
        "type": "Acme.Orders.OrderCreated",
        "subject": "orders/ord-9912",
        "time": "2026-11-27T17:58:00Z",
        "datacontenttype": "application/json",
        "data": {
          "orderId": "ord-9912",
          "amount": 149.50
        }
      }
    }
  ]
}
```
- **Partial Token Settlement**: `:acknowledge`, `:release`, `:reject`, and `:renewLock` accept up to `100` `lockTokens` and return HTTP `200 OK` with partitioned `succeededLockTokens` and `failedLockTokens` (`error.code = "TokenLost"` when an `ack_id` has expired).
- **Release Delay (`releaseDelayInSeconds`)**: Azure supports `0`, `10`, `60`, `600`, and `3600` seconds. `0..600s` executes a single stateless Pub/Sub `ModifyAckDeadline(ack_id, delay)` call (`0` = instant Nack/redelivery!); `3600s` registers a 1-hour hold in the bridge's in-memory Lease Manager (identical to SQS extended visibility).

### 4.3 Event Domains Multi-Tenant Routing
In Azure Event Grid, **Event Domains** allow SaaS platforms to publish events for tens of thousands of tenant topics (`"topic": "tenant-0001"` or `"/subscriptions/.../domains/d1/topics/tenant-0001"`) to a single endpoint without provisioning 50,000 top-level buses.
- **GCP Mapping**: Provisioning 50,000 separate Pub/Sub topics would exhaust GCP project topic quotas (`10,000` topics per project default). Instead, an Event Domain maps onto **one Eventarc Advanced Message Bus** (or **one partitioned Pub/Sub Topic Set**), stamping the domain topic onto CloudEvents extension attribute `egdomaintopic = "tenant-0001"`.
- Tenant-scoped subscriptions attach as **Eventarc CEL Enrollments** (`message.egdomaintopic == "tenant-0001"`) or **Filtered Pub/Sub Subscriptions** (`attributes.egdomaintopic = "tenant-0001"`), while domain-wide audit subscriptions omit the `egdomaintopic` predicate to receive 100% of domain traffic!

### 4.4 Webhook Validation Handshake & Push Delivery Compatibility
1. **CloudEvents v1.0 Webhook Consumers (Direct Zero-Shim Stage 3 Compatibility)**:
   - Applications already accepting CloudEvents v1.0 over HTTP (`POST` with `ce-*` headers or `application/cloudevents+json`) run directly on **Cloud Run** behind an **Eventarc Trigger / Pipeline** with OIDC authentication—no bridge sidecar is needed on the consumer!
   - If the legacy consumer startup probe expects an initial CloudEvents `OPTIONS` abuse-protection handshake (`WebHook-Request-Origin: eventgrid.azure.net` -> `WebHook-Allowed-Origin: *`), the optional sidecar startup init hook fires a synthetic local `OPTIONS` preflight once on container readiness.
2. **Legacy `EventGridEvent[]` Webhook Consumers (`MODE=push_receiver_shim`)**:
   - Legacy Azure webhooks expect an HTTP `POST` containing a **JSON array** `[ { "id": ..., "eventType": ..., "subject": ..., "data": ... } ]` with header `aeg-event-type: Notification`, and contain code handling `aeg-event-type: SubscriptionValidation` (`Microsoft.EventGrid.SubscriptionValidationEvent` returning `{"validationResponse": "..."}`).
   - For unmigrated consumers requiring `EventGridEvent[]`, either:
     - Configure an **Eventarc Pipeline Input Transformation** template emitting the single-element JSON array `[{"id": ..., "eventType": ..., ...}]`, OR
     - Run the Go bridge in `MODE=push_receiver_shim` on localhost, which accepts Eventarc/Pub/Sub Push CloudEvents, sets `aeg-event-type: Notification`, and forwards `EventGridEvent[]` to the local app container.

### 4.5 Event Grid Filter Compiler -> Eventarc CEL & Pub/Sub Filters

| Event Grid Subscription Filter | Example Configuration | Compiled Eventarc CEL (`cel_expression`) | Compiled Pub/Sub Subscription `filter` |
| :--- | :--- | :--- | :--- |
| `includedEventTypes` | `["Acme.Orders.Created", "Acme.Orders.Paid"]` | `message.type in ["Acme.Orders.Created", "Acme.Orders.Paid"]` | `(attributes."ce-type" = "Acme.Orders.Created" OR attributes."ce-type" = "Acme.Orders.Paid")` |
| `subjectBeginsWith` (case-insensitive default) | `"/orders/us/"` (`isSubjectCaseSensitive=false`) | `message.subject.lowerAscii().startsWith("/orders/us/")` | `hasPrefix(attributes."ce-subject", "/orders/us/")` *(case-sensitive)* |
| `subjectEndsWith` | `".pdf"` | `message.subject.lowerAscii().endsWith(".pdf")` | Evaluated via Eventarc Advanced CEL |
| `AdvancedFilter`: `NumberGreaterThanOrEquals` | `key="data.amount", value=100` | `double(json.decode(message.data).amount) >= 100.0` | Evaluated via Eventarc Advanced CEL |
| `AdvancedFilter`: `StringIn` / `StringNotIn` | `key="data.tier", values=["gold","vip"]` | `json.decode(message.data).tier in ["gold", "vip"]` | `attributes.tier = "gold" OR attributes.tier = "vip"` *(if promoted)* |
| `AdvancedFilter`: `StringContains` | `key="subject", values=["urgent"]` | `message.subject.contains("urgent")` | Evaluated via Eventarc Advanced CEL |
| `AdvancedFilter`: `IsNullOrUndefined` / `IsNotNull` | `key="data.discount"` | `"discount" in json.decode(message.data) && json.decode(message.data).discount != null` | `attributes:discount` |

---

## 5. Message Representation: `BILINGUAL_NATIVE` vs. `STRICT_ENVELOPE`

### 5.1 `BILINGUAL_NATIVE` Mapping (Default)
Whether a producer sends `EventGridEvent` (`2018-01-01`) or `CloudEvent` (`1.0`), the bridge normalizes onto **CloudEvents v1.0** so every GCP consumer sees a single uniform representation:

| `EventGridEvent` Field | `CloudEvents v1.0` Field | Pub/Sub `PubsubMessage` Mapping | Conversion Rule |
| :--- | :--- | :--- | :--- |
| *(Implicit)* | `specversion` | `Attributes["ce-specversion"]` | `"1.0"` |
| `id` | `id` | `Attributes["ce-id"]` | Preserved verbatim |
| `topic` *(or endpoint topic URI)* | `source` (+ `egdomaintopic`) | `Attributes["ce-source"]` (+ `Attributes["egdomaintopic"]`) | URI-reference (e.g., `"/topics/orders-topic"` or `"/domains/saas/topics/t1"`) |
| `eventType` | `type` | `Attributes["ce-type"]` | Preserved verbatim (`"Acme.Orders.OrderCreated"` already conforms to Eventarc reverse-DNS syntax!) |
| `subject` | `subject` | `Attributes["ce-subject"]` | Preserved verbatim (e.g., `"orders/ord-9912"`) |
| `eventTime` | `time` | `Attributes["ce-time"]` | RFC 3339 UTC timestamp |
| `dataVersion` | `dataschema` / `egdataversion` | `Attributes["egdataversion"]` | Stored in extension attribute `egdataversion` (e.g., `"1.0"`) so `EventGridEvent` round-trips losslessly |
| Verified Caller Identity (`FEDERATED_PRINCIPAL` / `VERIFIED_HMAC_MAPPING`) | `actorsubject` (`ce-actorsubject`) | `Attributes["ce-actorsubject"]` & `Attributes["x-bridge-audit-actor"]` | Cryptographically verified caller principal propagated to downstream Eventarc/Pub/Sub consumers |
| `data` | `data` (`datacontenttype: application/json`) | `Data` (`[]byte`) | Clean, unwrapped JSON/binary payload bytes |

### 5.2 `STRICT_ENVELOPE` Mode (`MESSAGE_MODE=STRICT_ENVELOPE`)
Wraps the original `EventGridEvent` JSON structure verbatim inside `Data` (`{"schema":"gcp-bridge.eventgrid.v1","format":"EventGridEvent","raw":{...}}`) while mirroring `ce-*` attributes for broker-side filtering. Only necessary if downstream consumers perform cryptographic signature checks over raw `EventGridEvent` JSON formatting.

---

## 6. Error & Status Code Mapping Matrix

Azure Event Grid returns standard Azure REST error envelopes: `{"error": {"code": "<Code>", "message": "<Detail>"}}`.

| GCP Eventarc / Pub/Sub Condition | HTTP Status | Azure Event Grid `error.code` | Per-Token Namespace Error (`failedLockTokens`) |
| :--- | :--- | :--- | :--- |
| Malformed JSON / Missing `id`, `eventType`, `subject`, `dataVersion` | `400 Bad Request` | `BadRequest` / `InvalidRequest` | N/A |
| Unsupported `Content-Type` or `specversion != "1.0"` | `400` / `415` | `InvalidContentType` | N/A |
| Payload exceeds `MAX_EVENT_BYTES` (`1 MiB` batch / `64 KiB`–`1 MiB` event) | `413 Payload Too Large` | `PayloadTooLarge` | N/A |
| `codes.NotFound` (Topic, Domain, or Event Subscription missing) | `404 Not Found` | `ResourceNotFound` | N/A |
| Expired or unknown `lockToken` on `:acknowledge` / `:release` / `:reject` | `200 OK` *(in `failedLockTokens`)* | N/A | `TokenLost` (`"Lock token has expired or is invalid."`) |
| Invalid/expired Entra `Bearer` JWT or `aeg-sas-key` / `aeg-sas-token` mismatch | `401 Unauthorized` | `Unauthorized` | N/A (Logged to `bridge.audit.v1` as `DENY`) |
| `codes.PermissionDenied` / DDL blocked | `403 Forbidden` | `Forbidden` | N/A |
| `codes.ResourceExhausted` (Pub/Sub or Eventarc quota) | `429 Too Many Requests` | `TooManyRequests` (`Retry-After: 1`) | `ServerBusy` |
| `codes.Unavailable` / `codes.Internal` | `500` / `503` | `InternalServerError` | `InternalServerError` |

---

## 7. Stage 2 Source-Compatible Wrapper Libraries (All 5 Languages)

Stage 2 SDKs mirror both **`Azure.Messaging.EventGrid`** (`EventGridPublisherClient`) and **`Azure.Messaging.EventGrid.Namespaces`** (`EventGridSenderClient` & `EventGridReceiverClient`) over native gRPC to Eventarc and Cloud Pub/Sub.

| Language | Package Name | Source SDK Surface Mirrored | `.native` Escape Hatch |
| :--- | :--- | :--- | :--- |
| **Python** | `gcp-bridge-azure-eventgrid` | `azure.eventgrid.EventGridPublisherClient` & `azure.messaging.eventgrid.namespaces` | `EventarcPublisherClient` & `pubsub_v1` |
| **TypeScript / Node.js** | `@gcp-migration-bridges/azure-eventgrid` | `@azure/eventgrid` & `@azure-rest/messaging-eventgrid` | `@google-cloud/eventarc-publishing` & `@google-cloud/pubsub` |
| **Java** | `dev.gcpmigrationbridges:azure-eventgrid` | `com.azure.messaging.eventgrid.EventGridPublisherClient` & `namespaces.*` | `PublisherClient` (Eventarc) & `PubSub` |
| **C# / .NET** | `GcpMigrationBridges.Azure.EventGrid` | `Azure.Messaging.EventGrid.EventGridPublisherClient` & `Namespaces.*` | `Google.Cloud.Eventarc.Publishing.V1` & `Google.Cloud.PubSub.V1` |
| **Go** | `github.com/mdhedley/gcp-migration-bridges/sdks/go/azeventgrid` | `azeventgrid` / `aznamespaces` (`PublishCloudEvents`, `ReceiveCloudEvents`) | `*publishing.PublisherClient` & `*pubsub.Client` |

### 7.1 C# / .NET (`GcpMigrationBridges.Azure.EventGrid`)
```csharp
using Azure.Messaging;
using Azure.Messaging.EventGrid;
using Azure.Messaging.EventGrid.Namespaces;
using GcpMigrationBridges.Azure.EventGrid;

// 1. Custom Topic / Domain Publisher replacement
var publisher = new GcpEventGridPublisherClient(new GcpEventGridOptions
{
    ProjectId = "my-gcp-proj",
    Location = "us-central1",
    MessageBusName = "eg-orders-topic"
});

await publisher.SendEventAsync(new EventGridEvent(
    subject: "orders/ord-9912",
    eventType: "Acme.Orders.OrderCreated",
    dataVersion: "1.0",
    data: new { OrderId = "ord-9912", Amount = 149.50 }));

// 2. Event Grid Namespaces Pull Receiver replacement (backed by Cloud Pub/Sub)
var receiver = new GcpEventGridReceiverClient("my-gcp-proj", "eg-orders-topic", "sub1");
ReceiveResult batch = await receiver.ReceiveAsync(maxEvents: 10, maxWaitTime: TimeSpan.FromSeconds(15));
await receiver.AcknowledgeAsync(batch.Details.Select(d => d.BrokerProperties.LockToken));

// Escape hatch to Google Cloud Eventarc & Pub/Sub clients
var nativeEventarc = publisher.Native;
```

### 7.2 Python (`gcp-bridge-azure-eventgrid`)
```python
from azure.core.messaging import CloudEvent
from gcp_bridge_azure_eventgrid import EventGridPublisherClient, EventGridReceiverClient

publisher = EventGridPublisherClient(
    project_id="my-gcp-proj", location="us-central1", topic_name="eg-orders-topic"
)
publisher.send([
    CloudEvent(source="/tenants/acme", type="Acme.Orders.OrderCreated", data={"orderId": "ord-9912"})
])

receiver = EventGridReceiverClient(project_id="my-gcp-proj", topic_name="eg-orders-topic", subscription_name="sub1")
details = receiver.receive(max_events=10, max_wait_time=10)
receiver.acknowledge([item.broker_properties.lock_token for item in details])

# Escape hatch
_ = publisher.native  # google.cloud.eventarc_publishing_v1.PublisherClient
```

### 7.3 TypeScript / Node.js (`@gcp-migration-bridges/azure-eventgrid`)
```typescript
import { EventGridPublisherClient, EventGridNamespaceClient } from "@gcp-migration-bridges/azure-eventgrid";

const publisher = new EventGridPublisherClient({
  projectId: "my-gcp-proj",
  location: "us-central1",
  topicName: "eg-orders-topic",
  schema: "CloudEvent",
});

await publisher.send([{
  source: "/tenants/acme",
  type: "Acme.Orders.OrderCreated",
  data: { orderId: "ord-9912" },
}]);

const nsClient = new EventGridNamespaceClient({ projectId: "my-gcp-proj" });
const res = await nsClient.receiveCloudEvents("eg-orders-topic", "sub1", { maxEvents: 10 });
await nsClient.acknowledgeCloudEvents("eg-orders-topic", "sub1", res.value.map(v => v.brokerProperties.lockToken));

// Escape hatch to @google-cloud/pubsub & @google-cloud/eventarc-publishing
const pubsub = nsClient.native.pubsub;
```

### 7.4 Java (`dev.gcpmigrationbridges:azure-eventgrid`)
```java
import com.azure.core.models.CloudEvent;
import com.azure.core.util.BinaryData;
import dev.gcpmigrationbridges.azure.eventgrid.GcpEventGridPublisherClient;

GcpEventGridPublisherClient<CloudEvent> client = GcpEventGridPublisherClient.cloudEventBuilder()
    .projectId("my-gcp-proj")
    .location("us-central1")
    .topicName("eg-orders-topic")
    .buildClient();

client.sendEvent(new CloudEvent("/tenants/acme", "Acme.Orders.OrderCreated",
    BinaryData.fromString("{\"orderId\":\"ord-9912\"}"), null, "application/json"));

var nativeEventarc = client.getNative();
```

### 7.5 Go (`github.com/mdhedley/gcp-migration-bridges/sdks/go/azeventgrid`)
```go
package main

import (
	"context"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/messaging"
	"github.com/mdhedley/gcp-migration-bridges/sdks/go/azeventgrid"
)

func publish(ctx context.Context) error {
	client, err := azeventgrid.NewPublisherClient(ctx, azeventgrid.Config{
		ProjectID: "my-gcp-proj",
		Location:  "us-central1",
		TopicName: "eg-orders-topic",
	})
	if err != nil {
		return err
	}
	defer client.Close()

	ev, _ := messaging.NewCloudEvent("/tenants/acme", "Acme.Orders.OrderCreated", map[string]any{"orderId": "ord-9912"}, nil)
	_ = client.PublishCloudEvents(ctx, []messaging.CloudEvent{ev}, nil)

	_ = client.Native()
	return nil
}
```

---

## 8. Deployment Topologies & Composable Terraform Contract

### 8.1 Terraform Module (`//terraform/modules/azure-eventgrid`)

#### Input Variables (`variables.tf`)
| Variable | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `project_id` | `string` | *(required)* | Target GCP Project ID |
| `region` | `string` | *(required)* | GCP Region |
| `custom_topics` | `map(object)` | `{}` | Event Grid Custom Topics (`backend = "eventarc" \| "pubsub"`, `push_subscriptions` with filters & Cloud Run/HTTP targets) |
| `event_domains` | `map(object)` | `{}` | Multi-tenant Event Domains mapped onto shared Eventarc Message Buses with `egdomaintopic` CEL Enrollments |
| `namespaces` | `map(object)` | `{}` | Event Grid Namespaces (`topics` and `pull_subscriptions` with `lock_duration_seconds`, `max_delivery_count`, `dlq_topic`, `filters`) |
| `deployment_mode` | `string` | `"sidecar"` | `"sidecar"` (`127.0.0.1:4568`) or `"gateway"` (VPC-internal Cloud Run service) |
| `message_mode` | `string` | `"BILINGUAL_NATIVE"` | `"BILINGUAL_NATIVE"` or `"STRICT_ENVELOPE"` |
| `auth_mode` | `string` | `"FEDERATED_PRINCIPAL"` | `"FEDERATED_PRINCIPAL"` (Entra/OIDC Bearer JWT -> Workforce/Workload Federation), `"VERIFIED_HMAC_MAPPING"` (Secret Manager SAS/Key), or `"WORKLOAD_PASSTHROUGH"` (`127.0.0.1` only) |
| `workforce_identity_pool_id` | `string` | `null` | GCP Workforce/Workload Identity Pool ID for `FEDERATED_PRINCIPAL` token exchange |
| `oidc_jwks_uri` / `oidc_issuer` | `string` | `null` | Entra ID / OIDC JWKS URI & issuer URL for `Bearer` and `X-Bridge-Actor-Token` verification |
| `audit_profile` | `string` | `"mutations_and_denials"` | `"compliance_strict"`, `"mutations_and_denials"`, or `"minimal"` (`bridge.audit.v1` + Data Access Audit Logs) |
| `immutable_audit_retention_days` | `number` | `365` | Locked Cloud Logging bucket retention days when `audit_profile = "compliance_strict"` |

#### Outputs (`outputs.tf`)
| Output | Description |
| :--- | :--- |
| `sidecar_container_spec` | Cloud Run / Kubernetes sidecar block (`127.0.0.1:4568`, `< 30 MB` image) |
| `topic_endpoints` | Map of logical topic/domain/namespace -> URI for `AZURE_EVENTGRID_*_ENDPOINT` |
| `eventarc_message_bus_ids` | Provisioned Eventarc Message Bus resource IDs |
| `namespace_pubsub_subscriptions` | Provisioned Cloud Pub/Sub Subscription IDs backing Namespace Pull Delivery |

#### Least-Privilege IAM Bindings
| Principal | GCP Role | Scope | Justification |
| :--- | :--- | :--- | :--- |
| Bridge / Stage 2 Producer SA | `roles/eventarc.publisher` | Specific Eventarc Message Buses | Custom Topic & Event Domain Push publication |
| Bridge / Stage 2 Namespace SA | `roles/pubsub.publisher` + `roles/pubsub.subscriber` | Namespace Topics, Subscriptions & DLQ Topics | `:publish`, `:receive`, `:acknowledge`, `:release`, `:reject`, `:renewLock` |
| Eventarc Pipeline SA | `roles/run.invoker` | Target Cloud Run Webhook Services | Authenticated OIDC push delivery |

---

## 9. Quantitative Scaling Analysis, Limits & Operational Caveats

### 9.1 Azure Event Grid vs. GCP Eventarc & Pub/Sub Quotas

| Dimension | Azure Event Grid Limit | GCP Eventarc / Pub/Sub Limit | Bridge Behavior & Scaling Analysis |
| :--- | :--- | :--- | :--- |
| **Max Event / Batch Size** | Custom Topic: `1 MiB` per batch (`64 KiB` or `1 MiB` per event); Namespace: `1 MiB` | Eventarc: **`1 MiB`** per CloudEvent; Pub/Sub: **`10 MB`** per batch/message | Exact parity (`1 MiB` default cap, configurable up to `10 MB` on Namespace Pub/Sub topics). |
| **Ingestion Rate** | Custom Topic: `5,000 events/s` (`10 MB/s`); Event Domain: `5,000 events/s`; Namespace: up to `40 MB/s` (40 TUs) | Eventarc Advanced: `10,000 QPS` / `20 MB/s` default (adjustable); Pub/Sub: **`GB/s`** | Event Grid Namespaces backed by Cloud Pub/Sub scale horizontally far beyond Azure's 40 TU ceiling without Throughput Unit pre-provisioning! |
| **Domain Topics Count** | `100,000` domain topics per Event Domain | Unlimited logical `egdomaintopic` values on 1 Eventarc Message Bus / Pub/Sub Topic; `500+` CEL Enrollments per bus | High-cardinality multi-tenant routing uses `egdomaintopic` attributes rather than 100k physical topics; if >500 distinct push endpoints exist, route via a single Cloud Run multi-tenant webhook dispatcher subscribed to the domain topic. |
| **Namespace Pull `maxEvents`** | `1..100` per `:receive` call | Pub/Sub `PullRequest.max_messages`: up to **`1,000`** | Supports full `1..100` range in a single unary Pub/Sub `Pull` RPC. |

### 9.2 Memory, CPU & Latency Profile (Stage 1 Go Bridge)
- **Stateless `lockToken` Design**: Namespace `lockToken` encodes `pubsub_ack_id` directly (`EgV1.<base64url(...)>`), keeping `:acknowledge`, `:release(<=600s)`, `:reject`, and `:renewLock` **100% stateless** across multi-replica Cloud Run Gateways!
- **Footprint**: **`~13 MB` RSS** idle; **`< 0.3 ms` p99** translation latency on loopback.
- **Observability**: Exports `bridge_eventgrid_published_events_total{schema="eventgrid|cloudevents", target}`, `bridge_eventgrid_namespace_ops_total{op="receive|ack|release|reject|renew", status}`, and W3C `traceparent` spans to Cloud Monitoring / Cloud Trace.
