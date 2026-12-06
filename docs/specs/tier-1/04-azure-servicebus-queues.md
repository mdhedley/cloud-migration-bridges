# Tier 1 Specification 04: Azure Service Bus & Azure Queue Storage to Google Cloud Pub/Sub

| Metadata | Value |
| :--- | :--- |
| **Spec ID** | `TIER1-04` |
| **Bridge Slug** | `azure-servicebus-queues` |
| **Source Services** | Azure Service Bus (Queues, Topics & Subscriptions, Sessions) and Azure Queue Storage |
| **Target GCP Services** | Google Cloud Pub/Sub (Core), Cloud Firestore (Message Sessions, Session State & Deferred Messages), Cloud Tasks (`ScheduledEnqueueTimeUtc`) |
| **Stage 1 Runtime** | Go 1.24 (`gcr.io/distroless/static-debian12:nonroot`, static binary `< 24 MB` / `< 30 MB` image) |
| **Stage 2 SDK Languages** | Python, TypeScript/Node.js, Java, C#/.NET, Go |
| **Default Wire Representation** | `BILINGUAL_NATIVE` (Opt-in `STRICT_ENVELOPE`) |
| **Default Topology** | Localhost Sidecar (`127.0.0.1:5672` AMQP TCP + `127.0.0.1:8084` WebSockets/REST/Queue Storage) |

---

## 1. Executive Summary & Architectural Overview

`azure-servicebus-queues` migrates **Azure Service Bus** (Standard and Premium messaging workloads—including Queues, Topic/Subscription fanout, `PeekLock` settlement, Dead-Letter Queues, Scheduled Messages, and stateful Message Sessions) alongside **Azure Queue Storage** (`Azure.Storage.Queues`) onto **Google Cloud Pub/Sub**.

Enterprise .NET, Java, Node.js, Python, and Go systems—including **MassTransit**, **NServiceBus**, **Spring Cloud Azure**, and **Azure Functions** worker codebases—adopt GCP across three progressive stages:

1. **Stage 1 — Zero-Code Go Wire-Protocol Bridge**: Unmodified applications connect via standard Azure Service Bus connection strings (`UseDevelopmentEmulator=true` over TCP `:5672` on localhost sidecars, `AmqpWebSockets` over `wss://` on standalone Cloud Run gateways, or Entra ID `TokenCredential` / `OnBehalfOfCredential`) and Azure Storage Queue endpoints (`http://127.0.0.1:8084`). The Go bridge speaks **AMQP 1.0** (including `$cbs` Claims-Based Security and `$management` RPC links), **AMQP-over-WebSockets (`AMQPWSB10`)**, **Service Bus HTTP/AtomPub REST**, and **Azure Queue Storage XML REST**, enforcing configurable 3-mode caller verification and 4-layer Cloud Audit attribution (`FEDERATED_PRINCIPAL`, `VERIFIED_HMAC_MAPPING`, or `127.0.0.1`-only `WORKLOAD_PASSTHROUGH`) onto `BILINGUAL_NATIVE` Pub/Sub messages.
2. **Stage 2 — Source-Compatible Multi-Language Wrappers**: Libraries across all 5 languages communicate directly with Cloud Pub/Sub over gRPC (Python and TypeScript mirror `ServiceBusClient`/`ServiceBusSender`/`ServiceBusReceiver`/`QueueClient`; Java `GcpServiceBusClient`, .NET `ServiceBusClient : BridgeClient<PublisherServiceApiClient>`, and Go `azservicebus.Client` provide idiomatic `BridgeClient` wrappers without pulling upstream Azure SDK dependencies), support verified actor propagation (`WithAuditActor` / `with_audit_actor`), and expose `.native` / `.nativeClient()` / `.NativeClient` / `.Native()` escape hatches. See [`sdks/README.md`](../../../sdks/README.md#consumer-installation-pre-registry-050) for pre-registry `v0.5.0` local/Git install instructions.
3. **Stage 3 — Pure Native Google Cloud Pub/Sub**: Cloud-native microservices publish and subscribe directly on the exact same Pub/Sub topics with zero envelope unwrapping or ETL.

```mermaid
flowchart TB
    subgraph ClientSide["Stage 1 Unmodified Application"]
        SBApp["Service Bus SDK / MassTransit / NServiceBus"]
        QSApp["Azure.Storage.Queues SDK"]
    end

    subgraph GoBridge["Stage 1 Go Wire Bridge (Sidecar or Gateway)"]
        AMQP["AMQP 1.0 Engine (:5672 TCP & /$servicebus/websocket)"]
        CBS["$cbs Identity Broker + $management RPC Node"]
        SBRest["Service Bus REST & AtomPub Admin (:8084)"]
        QSRest["Queue Storage XML REST (:8084)"]
        AMQP --> CBS
    end

    subgraph GCP["Google Cloud Platform (Federated Principal / ADC)"]
        PSTopic["Cloud Pub/Sub Topic (BILINGUAL_NATIVE)"]
        PSSub["Cloud Pub/Sub Subscription (Ordered / Filtered)"]
        PSDLQ["Pub/Sub Dead-Letter Topic ($DeadLetterQueue)"]
        FS["Cloud Firestore (Sessions, Deferred Msgs, Dedup)"]
        Tasks["Cloud Tasks (ScheduledEnqueueTimeUtc)"]
    end

    SBApp -->|"AMQP 1.0 / AMQPWSB10 / HTTPS"| AMQP
    SBApp -->|"AtomPub / HTTP PeekLock"| SBRest
    QSApp -->|"Queue REST XML"| QSRest

    AMQP -->|"gRPC Publish / Pull / Ack"| PSTopic
    SBRest -->|"gRPC Publish / Pull"| PSTopic
    QSRest -->|"gRPC Publish / Pull"| PSTopic
    AMQP -->|"Session Locks & Defer"| FS
    AMQP -->|"Schedule / Cancel Task"| Tasks
    Tasks -->|"Direct OAuth REST Publish"| PSTopic
    PSTopic --> PSSub
    PSSub --> PSDLQ
```

---

## 2. Connectivity, Transport Topologies & Identity Architecture (`AUTH_MODE`)

### 2.1 Zero-MITM Client Endpoint Configuration

#### A. Azure Service Bus Connection Strings & Entra ID TokenCredentials
All official Azure SDKs (`Azure.Messaging.ServiceBus` >= 7.18.2, `@azure/service-bus` >= 7.9.5, `azure-servicebus` >= 7.13.0, `com.azure:azure-messaging-servicebus` >= 7.17.5, `azservicebus` >= 1.7.2) natively support Entra ID `TokenCredential` (`DefaultAzureCredential`, `OnBehalfOfCredential`) as well as plaintext loopback AMQP 1.0 via `UseDevelopmentEmulator=true`:

```ini
# Topology 1 (Default): Localhost Sidecar over Raw AMQP 1.0 TCP (:5672)
AZURE_SERVICEBUS_CONNECTION_STRING="Endpoint=sb://127.0.0.1:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=unused-dummy-key;UseDevelopmentEmulator=true;"

# Topology 2: Standalone VPC-Internal Cloud Run Gateway (AMQP-over-WebSockets on :443)
# Supports Entra ID TokenCredential (FEDERATED_PRINCIPAL) or Verified SAS (VERIFIED_HMAC_MAPPING)
AZURE_SERVICEBUS_CONNECTION_STRING="Endpoint=sb://sb-bridge-internal-uc.a.run.app;SharedAccessKeyName=OrderServiceKey;SharedAccessKey=<secret-or-entra-credential>;"
```

> [!WARNING]
> **Cloud Run TCP vs. WebSockets Ingress Constraint**: Managed Cloud Run services terminate HTTP/1.1, HTTP/2, and **WebSockets** on ingress—they do **not** expose raw arbitrary TCP ports (`5672` bridge AMQP TCP / `5671` Azure AMQPS TLS) to external VPC callers.
> - In **Localhost Sidecar** mode (Cloud Run multi-container or GKE Pod), raw AMQP 1.0 over TCP `127.0.0.1:5672` works natively inside the shared network namespace!
> - In **Standalone Cloud Run Gateway** mode, clients MUST use `AmqpWebSockets` (`wss://<gateway>/$servicebus/websocket`, subprotocol `AMQPWSB10`) or HTTP REST.
> - If raw TCP `5672` is required across a shared standalone gateway without changing client `TransportType`, deploy the gateway on **GKE** behind a VPC-Internal Pass-Through Network Load Balancer.

#### B. Azure Queue Storage Connection String / Entra Endpoint
```ini
AZURE_STORAGE_CONNECTION_STRING="DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;QueueEndpoint=http://127.0.0.1:8084/devstoreaccount1;"
```

### 2.2 Three-Mode `$cbs` / REST Caller Verification & 4-Layer Cloud Audit (`AUTH_MODE`)
In alignment with [06-identity-and-audit-architecture.md](../../architecture/06-identity-and-audit-architecture.md), both AMQP 1.0 `$cbs` (`put-token` for `jwt` and `servicebus.windows.net:sastoken`) and HTTP `Authorization` headers (`Bearer`, `SharedAccessSignature`, `SharedKey`) enforce the configured `AUTH_MODE`:

1. **`FEDERATED_PRINCIPAL` *(Default for user-attributed workloads & `cloud_run_gateway` / `gke_gateway`)***:
   - **AMQP `$cbs` & HTTP Bearer JWT Verification**: When an Azure SDK authenticates via `DefaultAzureCredential` / `OnBehalfOfCredential` (transmitting `Authorization: Bearer <JWT>` over HTTP REST or a `$cbs` `put-token` message with `type = "jwt"` / `"bearer"` over AMQP 1.0) or presents a bridge-minted User-Delegation SAS (`sv=...&skoid=<oid>&sig=...`), the bridge **cryptographically verifies the JWT signature, `iss`, `aud`, and `exp`** against cached Entra ID / OIDC JWKS (or verifies the delegation SAS HMAC). Invalid/expired tokens receive `$cbs` `status-code = 401` (`amqp:unauthorized-access`) or HTTP `401`.
   - **Workforce / Workload Identity Federation & 4-Layer Audit**: Verified JWTs are exchanged via RFC 8693 (`sts.googleapis.com/v1/token`, cached in a singleflight sharded encrypted token cache) so outbound Pub/Sub, Firestore, and Cloud Tasks RPCs execute with per-RPC federated credentials recording `authenticationInfo.principalSubject` in GCP Cloud Audit Logs, `X-Goog-Request-Reason`, signed `ce-actorsubject` / `x-bridge-audit-actor` Pub/Sub attributes for async consumer lineage, and `bridge.audit.v1` structured audit records. Shared worker pools can also attach `X-Bridge-Actor-Token: <JWT>` (or AMQP `application-properties["x-bridge-actor-token"]`) for `< 0.05 ms` JWKS-verified user attribution.
2. **`VERIFIED_HMAC_MAPPING` *(Multi-caller static SAS / SharedKey estates)***:
   - Recomputes and verifies Service Bus `SharedAccessSignature` (`sr=...&sig=...&skn=...` on `$cbs` or HTTP) and Queue Storage `SharedKey` / Account SAS HMAC-SHA256 signatures against verifier keys stored in **GCP Secret Manager**, impersonating the mapped per-caller GCP Service Account (`iamcredentials.googleapis.com`).
3. **`WORKLOAD_PASSTHROUGH` *(Explicit opt-in restricted strictly to `127.0.0.1` headless background workers)***:
   - Validates `$cbs` `put-token` / HTTP header syntax without per-request cryptographic signature checks (returning `$cbs` `status-code = int32(202)` `Accepted` on loopback) and executes outbound GCP RPCs via the pod/VM's **GCP Workload Identity Service Account (ADC)**. Refuses to bind to `0.0.0.0` without an explicit break-glass override.

---

## 3. Control Plane vs. Data Plane Contract

Enterprise messaging frameworks (**MassTransit**, **NServiceBus**, **Wolverine**) inspect queues, topics, subscriptions, and SQL filter rules via the Service Bus AtomPub HTTP Administration API (`?api-version=2021-05`) or AMQP `$management` on startup.

| Operation | Surface | `AUTO_PROVISION_DEV=false` (Prod Default) | `AUTO_PROVISION_DEV=true` (Dev / CI) |
| :--- | :--- | :--- | :--- |
| Send, Batch Send, Receive (`PeekLock` & `ReceiveAndDelete`), Complete, Abandon, DeadLetter, Defer, RenewLock, Schedule/Cancel, Sessions | AMQP 1.0, AMQPWSB10, SB HTTP, Queue REST | **100% Supported** | **100% Supported** |
| `GET /{entity}?api-version=2021-05` (Get Queue/Topic/Subscription runtime & config AtomPub XML), `GET /$Resources/Queues`, `GET /{queue}?comp=metadata` | SB Admin REST & Queue REST | **100% Supported** (Synthesizes AtomPub `<entry><content><QueueDescription>...` from live Pub/Sub metadata) | **100% Supported** |
| `$management` `com.microsoft:get-rules` | AMQP `$management` | **Supported** (Returns configured subscription filter metadata) | **Supported** |
| `PUT /{entity}?api-version=2021-05` (`CreateQueue` / `CreateTopic` / `CreateSubscription`), `PUT /{account}/{queue}` (`QueueClient.CreateIfNotExists`) | SB Admin REST & Queue REST | **Idempotent Existence Check**: Returns `200 OK` / `204 No Content` if backing Pub/Sub resource already exists; returns `403 Forbidden` (`UnauthorizedAccessException`) if missing | **Auto-Provisions** Pub/Sub Topic, Subscription, and DLQ Topic |
| `DELETE /{entity}`, `$management` `remove-rule` | SB Admin REST & AMQP | **Rejected (`403 Forbidden`)** — Terraform owns production DDL | **Supported** |

---

## 4. Deep Wire-Protocol Contract (Stage 1 Go Bridge)

### 4.1 AMQP 1.0 Brokerless Framing Engine (`go-amqp` Core)
The Go bridge embeds an AMQP 1.0 peer framing engine supporting multiplexed sessions, flow-credit backpressure (`FLOW` frames tied directly to Pub/Sub `MaxOutstandingMessages`), and WebSocket binary frame wrapping (`Sec-WebSocket-Protocol: AMQPWSB10` at path `/$servicebus/websocket`).

#### Entity Addressing & Link Attachment
| Azure Service Bus Entity | AMQP Link Address Path | Mapped GCP Pub/Sub Resource |
| :--- | :--- | :--- |
| Queue `<q>` (Send) | `<q>` | Topic `projects/<p>/topics/sb-<q>` |
| Queue `<q>` (Receive) | `<q>` | Subscription `projects/<p>/subscriptions/sb-<q>-sub` |
| Queue Dead-Letter Subqueue | `<q>/$DeadLetterQueue` (or `<q>/$deadletterqueue`) | Subscription `projects/<p>/subscriptions/sb-<q>-dlq-sub` |
| Topic `<t>` (Publish) | `<t>` | Topic `projects/<p>/topics/sb-<t>` |
| Topic Subscription `<s>` | `<t>/Subscriptions/<s>` | Subscription `projects/<p>/subscriptions/sb-<t>-sub-<s>` |
| Topic Subscription DLQ | `<t>/Subscriptions/<s>/$DeadLetterQueue` | Subscription `projects/<p>/subscriptions/sb-<t>-sub-<s>-dlq` |
| Entity Management Link | `<entity>/$management` | Virtual RPC handler over backing Topic/Subscription/Firestore/Cloud Tasks |

#### AMQP Batched Message Envelope (`0x80013700`)
`ServiceBusMessageBatch` (`CreateMessageBatchAsync`) transmits a single outer AMQP `TRANSFER` with `message-format = 0x80013700` (`2147563264`).
- The outer message carries routing `message-annotations` (such as `x-opt-partition-key` or `SessionId`), while its body comprises `1..N` consecutive AMQP `Data` (`0x75`) sections, each containing a complete serialized inner AMQP 1.0 message.
- The Go bridge decodes all `N` inner AMQP messages and dispatches them in a **single vectorized gRPC `PublishRequest`** to Cloud Pub/Sub, enforcing atomic batch validation against `MAX_BATCH_BYTES` (default `1 MiB`).

### 4.2 Settlement Modes (`PeekLock` vs. `ReceiveAndDelete`) & Lock Tokens
1. **`ReceiveAndDelete` (`rcv-settle-mode = 0 / first`)**:
   - Upon pulling a `PubsubMessage`, the bridge immediately calls Pub/Sub `Acknowledge(ack_id)` and sends an AMQP `TRANSFER` frame with `settled = true`.
2. **`PeekLock` (`rcv-settle-mode = 1 / second`)**:
   - Bridge generates a deterministic or random 16-byte `LockToken` UUID (encoded on the AMQP `TRANSFER` `delivery-tag` in **16-byte mixed-endian .NET `Guid.ToByteArray()` layout**, as required by all Azure Service Bus SDKs to reconstruct the exact `Guid` string!).
   - Registers `LockToken -> { pubsub_ack_id, sub_path, locked_until_utc }` in the bridge's Lock Registry (setting initial Pub/Sub `ModifyAckDeadline` to entity `LockDuration`, default `60s`, max `300s` in Azure / `600s` in Pub/Sub).
   - **Disposition Handling**:
     - `Accepted` (`CompleteMessageAsync`): Calls Pub/Sub `Acknowledge(ack_id)`.
     - `Modified { delivery-failed: true }` (`AbandonMessageAsync`): If `message-annotations` updates are supplied, stores updated properties in short-lived redelivery cache (or `STRICT_ENVELOPE` state) and calls `ModifyAckDeadline(ack_id, 0)` for immediate redelivery with incremented `DeliveryCount`.
     - `Rejected` or `$management` `com.microsoft:dead-letter` (`DeadLetterMessageAsync`): Publishes message to the entity's DLQ topic (`sb-<entity>-dlq`) adding attributes `DeadLetterReason`, `DeadLetterErrorDescription`, and `_sb_original_seq`, then calls `Acknowledge(ack_id)` on the primary subscription.
     - `$management` `com.microsoft:defer` (`DeferMessageAsync`): Persists the message document into **Cloud Firestore** collection `sb_deferred_messages/<entity>_<sequence_number>` (with TTL matching entity `DefaultMessageTimeToLive`), then calls `Acknowledge(ack_id)` on Pub/Sub so the deferred message no longer blocks the live queue! Subsequent `$management` `com.microsoft:receive-by-sequence-number` fetches and locks the document directly from Firestore.

### 4.3 `$management` Link Operations Matrix

```text
AMQP Request Application-Properties:
  operation: "com.microsoft:schedule-message"
  associated-link-name: "sender-link-01"
AMQP Request Body (AmqpValue Map):
  { "messages": [ { "message": <bytes>, "message-id": "m-101" } ] }

AMQP Response Application-Properties:
  statusCode: 200
  statusDescription: "OK"
AMQP Response Body (AmqpValue Map):
  { "sequence-numbers": [ int64(176426610000042) ] }
```

| `$management` Operation | Backing GCP Implementation |
| :--- | :--- |
| `com.microsoft:renew-lock` | Calls Pub/Sub `ModifyAckDeadline(ack_id, lock_duration)` for each `lock-token` UUID; returns updated `expirations` (`timestamp[]`). Supports `MaxAutoLockRenewalDuration` up to multi-hour jobs! |
| `com.microsoft:schedule-message` | Allocates monotonic 64-bit `SequenceNumber` (`epoch_micros << 12 | counter`), creates a **Cloud Tasks** task named `projects/<p>/locations/<r>/queues/sb-scheduled/tasks/seq-<SequenceNumber>` scheduled for `x-opt-scheduled-enqueue-time` (targeting Pub/Sub `:publish` REST API directly with OAuth token), and returns `sequence-numbers: [SequenceNumber]`. |
| `com.microsoft:cancel-scheduled-message` | Executes O(1) Cloud Tasks `DeleteTask(".../tasks/seq-<SequenceNumber>")`. Zero database lookup required! If already dispatched or not found, returns `com.microsoft:MessageNotFoundError`. |
| `com.microsoft:receive-by-sequence-number` | Reads deferred message(s) from Firestore `sb_deferred_messages` by `sequence-numbers`, acquires a `300s` optimistic Firestore lock (`PeekLock`) or deletes immediately (`ReceiveAndDelete`). |
| `com.microsoft:update-disposition` | Settles (`complete`, `abandon`, `dead-letter`, `defer`) messages locked via `receive-by-sequence-number` or session links. |
| `com.microsoft:peek-message` | Non-destructively returns up to `message-count` recent buffered/cached messages starting from `from-sequence-number` (note: Cloud Pub/Sub does not support non-destructive broker-wide random-access `Peek`; bridge serves `peek-message` from a ring buffer of active/recent messages + deferred messages and documents diagnostic limits). |
| `com.microsoft:renew-session-lock`, `get-session-state`, `set-session-state` | Atomic lease extension and binary blob (`[]byte` up to `256 KiB`) CRUD on Firestore document `sb_sessions/<entity>_<session_id>`. |

### 4.4 Stateful Message Sessions (`SessionId` -> Pub/Sub `ordering_key` + Firestore Lease)
Service Bus Sessions require **strict per-session FIFO ordering**, **single-owner exclusive session locks**, and **durable per-session byte state**.

```mermaid
sequenceDiagram
    participant W as "ServiceBusSessionProcessor"
    participant B as "Go Bridge"
    participant FS as "Cloud Firestore (sb_sessions)"
    participant PS as "Cloud Pub/Sub (Ordered Sub)"

    W->>B: AMQP Attach Receiver (com.microsoft:session-filter = null or "order-99")
    B->>PS: Pull candidate ordered message -> ordering_key = "order-99"
    B->>FS: Transactional Lease Acquire(doc="orders_order-99", locked_until=now+60s)
    FS-->>B: Lease Granted (session_state_bytes)
    B-->>W: AMQP Attach Response (actual com.microsoft:session-filter = "order-99")
    B-->>W: Stream ordered TRANSFER frames for SessionId="order-99"
    W->>B: $management get-session-state / set-session-state("step=2")
    B->>FS: Update state_bytes on "orders_order-99"
    W->>B: AMQP Detach Receiver (Close Session)
    B->>FS: Release Lease on "orders_order-99"
```

1. Every message sent with `SessionId` sets `PubsubMessage.OrderingKey = SessionId` on a subscription with `enable_message_ordering = true`.
2. Before granting an AMQP session receiver link attachment, the bridge acquires a transactional lease in Firestore (`sb_sessions/<entity>_<session_id>`). If a specific `SessionId` was requested and is currently locked by another live worker (`locked_until > now`), the bridge rejects link attachment after `SessionIdleTimeout` with AMQP error `com.microsoft:SessionCannotBeLockedError`—matching Azure Service Bus exact semantics!

### 4.5 Azure Queue Storage REST API (`:8084`)
Supports all operations used by `Azure.Storage.Queues` (`QueueClient`) and Azure Functions Queue Triggers:

```http
POST /devstoreaccount1/workitems/messages?visibilitytimeout=0&messagettl=604800 HTTP/1.1
Host: 127.0.0.1:8084
x-ms-version: 2023-11-03
Content-Type: application/xml

<QueueMessage>
  <MessageText>eyajb2JJZCI6ICJqLTg4MSJ9</MessageText>
</QueueMessage>
```

```xml
HTTP/1.1 201 Created
Content-Type: application/xml
x-ms-request-id: 491a0012-77b1-4099-90a1-112233445566

<?xml version="1.0" encoding="utf-8"?>
<QueueMessagesList>
  <QueueMessage>
    <MessageId>1148902188491099</MessageId>
    <InsertionTime>Fri, 27 Nov 2026 17:55:00 GMT</InsertionTime>
    <ExpirationTime>Fri, 04 Dec 2026 17:55:00 GMT</ExpirationTime>
    <PopReceipt>AgAAAAMAAAAAAAAA...stateless_pubsub_ack_id_token...</PopReceipt>
    <TimeNextVisible>Fri, 27 Nov 2026 17:55:00 GMT</TimeNextVisible>
  </QueueMessage>
</QueueMessagesList>
```
- **Initial `visibilitytimeout > 0` on `POST`**: Dispatched via **Cloud Tasks** (`schedule_time = now + visibilitytimeout`), just like Service Bus `ScheduledEnqueueTimeUtc`.
- **`GET .../messages?numofmessages=32&visibilitytimeout=30`**: Pulls up to `32` messages from Pub/Sub, sets `ModifyAckDeadline(30)`, and returns stateless `PopReceipt` tokens encoding the Pub/Sub `ack_id`.
- **`PUT .../messages/{id}?popreceipt={r}&visibilitytimeout={t}`**: Updates `ModifyAckDeadline(t)`. If the request body includes an updated `<QueueMessage><MessageText>`, the bridge publishes the replacement message (scheduled for `now + t` if `t > 0`, or immediate if `t == 0`) with preserved `_qs_dequeue_count` and acknowledges the superseded `ack_id`.

### 4.6 Topic Subscription Filters (`CorrelationFilter` & `SqlFilter`)
| Azure Service Bus Rule Type | Example | GCP Pub/Sub Subscription `filter` Compilation |
| :--- | :--- | :--- |
| `TrueRuleFilter` (`1=1`) | Default subscription rule | *(No filter — receives 100% of topic messages)* |
| `FalseRuleFilter` (`1=0`) | Disabled subscription rule | `attributes._never_match = "true"` |
| `CorrelationFilter` | `Subject="OrderPaid"`, `Properties={"region":"eu"}` | `attributes._sb_subject = "OrderPaid" AND attributes.region = "eu"` |
| `SqlFilter` (String Equality / Prefix / Null checks) | `sys.Subject = 'OrderPaid' AND tenant IN ('a', 'b') AND priority IS NOT NULL` | `attributes._sb_subject = "OrderPaid" AND (attributes.tenant = "a" OR attributes.tenant = "b") AND attributes:priority` |
| `SqlFilter` (Numeric comparison / `LIKE '%foo'`) | `orderTotal >= 500.0` | Evaluated in bridge filter engine prior to client delivery (non-matching messages auto-acknowledged) |

---

## 5. Message Representation: `BILINGUAL_NATIVE` vs. `STRICT_ENVELOPE`

### 5.1 `BILINGUAL_NATIVE` Mapping (Default)
Ensures that messages published via Service Bus AMQP, Service Bus REST, Queue Storage REST, Stage 2 wrappers, and Stage 3 native GCP Pub/Sub publishers share an identical, unwrapped representation:

| Service Bus / Queue Storage Property | Cloud Pub/Sub `PubsubMessage` Field | Notes |
| :--- | :--- | :--- |
| `Body` (`AmqpData` / `MessageText`) | `Data` (`[]byte`) | Raw application bytes (`AmqpValue` string/primitive serialized as UTF-8; Queue Storage `MessageText` stored verbatim as UTF-8 bytes) |
| `SessionId` (or `PartitionKey` if non-session) | `OrderingKey` | Enables native Pub/Sub ordered delivery |
| `ApplicationProperties[K]` | `Attributes[K]` (stringified scalar) + `_t.<K>` if typed (`int64`, `bool`, `double`, `uuid`) | Stage 3 GCP subscribers read `msg.Attributes[K]` directly |
| `MessageId` | `Attributes["ce-id"]` / `Attributes["_sb_id"]` (falls back to Pub/Sub `MessageId` when read from Stage 3) | Preserves custom business IDs used for duplicate detection |
| `Subject` (`Label`) | `Attributes["ce-subject"]` (mirrored to `_sb_subject` if needed) | CloudEvents-aligned naming |
| `ContentType` | `Attributes["content-type"]` | e.g., `application/json`, `application/vnd.masstransit+json` |
| `CorrelationId` | `Attributes["correlation-id"]` | Preserved for request/reply & distributed tracing |
| `ReplyTo` / `ReplyToSessionId` / `To` | `Attributes["_sb_reply_to"]`, `Attributes["_sb_to"]` | Populated only when non-empty |
| `EnqueuedTimeUtc` | `PublishTime` | Native Pub/Sub broker publish timestamp |
| `DeliveryCount` / `DequeueCount` | `DeliveryAttempt` | Native Pub/Sub 1-based delivery counter |
| `SequenceNumber` | Synthesized monotonic `int64` from `PublishTime.UnixMicro()` + hash of `MessageId` (or explicit `_sb_seq` on scheduled/deferred messages) | Satisfies SDK `long SequenceNumber` getters without central sequence bottleneck |
| Verified Caller Identity (`FEDERATED_PRINCIPAL` / `VERIFIED_HMAC_MAPPING`) | `Attributes["ce-actorsubject"]` & `Attributes["x-bridge-audit-actor"]` | Non-repudiable async producer principal lineage across queues/topics |

### 5.2 `STRICT_ENVELOPE` Mode (`MESSAGE_MODE=STRICT_ENVELOPE`)
Opt-in mode encapsulating the raw AMQP 1.0 binary message frame (Base64) or full typed `AmqpValue` / multi-section `AmqpSequence` payload inside a JSON envelope in `PubsubMessage.Data` while mirroring filterable properties into `PubsubMessage.Attributes`. Recommended only if legacy `.NET Framework` workloads send `DataContractSerializer` binary `AmqpValue` graphs rather than `byte[]`/`Data` payloads.

---

## 6. Error & Status Code Mapping Matrix

| GCP Condition / Bridge State | AMQP 1.0 `error.condition` Symbol | Service Bus HTTP Status | Queue Storage HTTP / `x-ms-error-code` |
| :--- | :--- | :--- | :--- |
| `codes.NotFound` (Entity missing) | `amqp:not-found` (`com.microsoft:MessagingEntityNotFoundError`) | `404 Not Found` | `404` / `QueueNotFound` |
| Lock expired or invalid `LockToken` / `PopReceipt` | `com.microsoft:MessageLockLostError` | `410 Gone` | `404` / `PopReceiptMismatch` or `MessageNotFound` |
| Session already locked by another consumer | `com.microsoft:SessionCannotBeLockedError` | `409 Conflict` | N/A |
| Deferred `SequenceNumber` not found | `com.microsoft:MessageNotFoundError` | `404 Not Found` | N/A |
| Payload exceeds `MAX_MESSAGE_BYTES` | `amqp:link:message-size-exceeded` | `413 Request Entity Too Large` | `400` / `RequestBodyTooLarge` |
| `codes.ResourceExhausted` (Pub/Sub quota / flow limit) | `com.microsoft:ServerBusyError` (`amqp:resource-limit-exceeded`) | `503 Service Unavailable` (`Retry-After: 2`) | `503` / `ServerBusy` |
| Invalid/expired Entra JWT or SAS/SharedKey HMAC mismatch | `amqp:unauthorized-access` (`$cbs` `401`) | `401 Unauthorized` | `403` / `AuthenticationFailed` |
| `codes.PermissionDenied` / DDL disabled | `amqp:unauthorized-access` | `401` / `403 Forbidden` | `403` / `AuthorizationPermissionMismatch` |
| `codes.DeadlineExceeded` on empty receive | *(Drain / empty batch — no error)* | `204 No Content` | `200 OK` (`<QueueMessagesList/>`) |
| `codes.Internal` / `codes.Unavailable` | `amqp:internal-error` | `500 Internal Server Error` | `500` / `InternalError` |

---

## 7. Stage 2 Source-Compatible Wrapper Libraries (All 5 Languages)

Stage 2 packages execute directly atop Google Cloud Pub/Sub gRPC, eliminating AMQP/HTTP framing overhead while exposing `.native` / `.nativeClient()` / `.NativeClient` / `.Native()` escape hatches. Python and TypeScript mirror Track 2 Azure naming (`ServiceBusClient`, `ServiceBusSender`, `ServiceBusReceiver`, `QueueClient`), while Java (`GcpServiceBusClient`), .NET (`ServiceBusClient : BridgeClient<PublisherServiceApiClient>`), and Go (`azservicebus.Client`) provide idiomatic `BridgeClient` wrappers without pulling upstream Azure SDK dependencies. (Note: `v0.5.0` is an untagged pre-release; follow [`sdks/README.md`](../../../sdks/README.md#consumer-installation-pre-registry-050) for local/Git installation.)

| Language | Package Name | Source SDK Surface Mirrored | Native Escape Hatch |
| :--- | :--- | :--- | :--- |
| **Python** | `cloud-migration-bridges-azure-servicebus-queues` | `azure.servicebus` (`ServiceBusClient`) & `azure.storage.queue` (`QueueClient`) | `google.cloud.pubsub_v1.PublisherClient` (`native`) / `SubscriberClient` (`subscriber`) |
| **TypeScript / Node.js** | `@cloud-migration-bridges/azure-servicebus-queues` | `@azure/service-bus` (`ServiceBusClient`, `ServiceBusSender`, `ServiceBusReceiver`) & `QueueClient` | `@google-cloud/pubsub` (`PubSub`) |
| **Java** | `io.github.mdhedley:azure-servicebus-queues` | Idiomatic `BridgeClient` wrappers (`GcpServiceBusClient`, `GcpQueueClient`) | `com.google.cloud.pubsub.v1.TopicAdminClient` (`nativeClient()`) / `SubscriberStub` (`nativeSubscriber()`) |
| **C# / .NET** | `CloudMigrationBridges.Azure.ServiceBus` | Idiomatic `BridgeClient` wrappers (`ServiceBusClient`, `ServiceBusSender`, `ServiceBusReceiver`, `QueueClient`) | `Google.Cloud.PubSub.V1.PublisherServiceApiClient` (`NativeClient`) / `SubscriberServiceApiClient` (`NativeSubscriber`) |
| **Go** | `github.com/mdhedley/cloud-migration-bridges/sdks/go/azservicebus` | Idiomatic `BridgeClient` wrappers (`Client`, `Sender`, `Receiver`, `QueueClient`) | `*pubsub.Client` (`cloud.google.com/go/pubsub/v2`) |

### 7.1 C# / .NET (`CloudMigrationBridges.Azure.ServiceBus`)
```csharp
using CloudMigrationBridges.Azure.ServiceBus;
using Google.Cloud.PubSub.V1;

// Idiomatic BridgeClient<PublisherServiceApiClient> wrapper (no upstream Azure.Messaging.ServiceBus dependency)
using var client = new ServiceBusClient(projectId: "my-gcp-proj");
ServiceBusSender sender = client.CreateSender("orders-topic");

var msg = new ServiceBusMessage("{\"OrderId\":\"ord-42\"}")
{
    Subject = "OrderCreated",
    ContentType = "application/json",
    SessionId = "customer-99",
    ApplicationProperties = new Dictionary<string, object> { ["tenant"] = "acme" },
};
await sender.SendMessagesAsync([msg]);

ServiceBusReceiver receiver = client.CreateReceiver("orders-topic", "billing-sub");
var msgs = await receiver.ReceiveMessagesAsync(maxMessages: 5);
foreach (var m in msgs)
{
    await receiver.CompleteMessageAsync(m);
}

// Escape hatch to native Google.Cloud.PubSub.V1
PublisherServiceApiClient nativePub = client.NativeClient;
SubscriberServiceApiClient nativeSub = client.NativeSubscriber;
```

### 7.2 Python (`cloud-migration-bridges-azure-servicebus-queues`)
```python
from cloud_migration_bridges.azure.servicebus import ServiceBusClient, ServiceBusMessage, QueueClient

sb_client = ServiceBusClient(project_id="my-gcp-proj")
with sb_client.get_queue_sender("invoices") as sender:
    sender.send_messages(ServiceBusMessage('{"invoice": 1001}', subject="InvoiceIssued"))

with sb_client.get_queue_receiver("invoices") as receiver:
    for msg in receiver.receive_messages(max_message_count=5, max_wait_time=10):
        receiver.complete_message(msg)

# Escape hatch to google.cloud.pubsub_v1.PublisherClient (and sb_client.subscriber)
topic_path = sb_client.native.topic_path("my-gcp-proj", "sb-invoices")
sb_client.close()

# Azure Queue Storage drop-in wrapper
q_client = QueueClient(project_id="my-gcp-proj", queue_name="workitems")
q_client.send_message("eyJqb2IiOiAxfQ==")
```

### 7.3 TypeScript / Node.js (`@cloud-migration-bridges/azure-servicebus-queues`)
```typescript
import { ServiceBusClient } from "@cloud-migration-bridges/azure-servicebus-queues";

const sbClient = new ServiceBusClient({ projectId: "my-gcp-proj" });
const sender = sbClient.createSender("orders-topic");

await sender.sendMessages({
  body: JSON.stringify({ orderId: "ord-42" }),
  subject: "OrderCreated",
  applicationProperties: { tenant: "acme" },
});

const receiver = sbClient.createReceiver("orders-topic", "billing-sub");
const msgs = await receiver.receiveMessages(5);
for (const msg of msgs) {
  await receiver.completeMessage(msg);
}

// Escape hatch to @google-cloud/pubsub
const nativeTopic = sbClient.native.topic("sb-orders-topic");
```

### 7.4 Java (`io.github.mdhedley:azure-servicebus-queues`)
```java
import com.google.cloud.pubsub.v1.TopicAdminClient;
import com.google.cloud.pubsub.v1.stub.SubscriberStub;
import io.github.mdhedley.cloudmigrationbridges.azure.servicebus.GcpServiceBusClient;
import io.github.mdhedley.cloudmigrationbridges.azure.servicebus.ServiceBusMessage;
import java.util.List;

GcpServiceBusClient sb = GcpServiceBusClient.builder().projectId("my-gcp-proj").build();
var sender = sb.createSender("orders-topic");

sender.sendMessages(List.of(
    ServiceBusMessage.builder("{\"orderId\":\"ord-42\"}").subject("OrderCreated").build()));

// Escape hatch to com.google.cloud.pubsub.v1.TopicAdminClient & SubscriberStub
TopicAdminClient nativePub = sb.nativeClient();
SubscriberStub nativeSub = sb.nativeSubscriber();
```

### 7.5 Go (`github.com/mdhedley/cloud-migration-bridges/sdks/go/azservicebus`)
```go
package main

import (
	"context"

	gcpazsb "github.com/mdhedley/cloud-migration-bridges/sdks/go/azservicebus"
)

func run(ctx context.Context) error {
	client, err := gcpazsb.NewClient(ctx, gcpazsb.ClientOptions{ProjectID: "my-gcp-proj"})
	if err != nil {
		return err
	}
	defer client.Close()

	sender := client.NewSender("orders-topic")
	_, err = sender.SendMessages(ctx, []gcpazsb.Message{{Body: []byte(`{"orderId":"ord-42"}`)}})

	// Escape hatch to *pubsub.Client
	_ = client.Native()
	return err
}
```

### 7.6 MassTransit & NServiceBus Compatibility Notes
- **MassTransit (`MassTransit.Azure.ServiceBus.Core`)**:
  - In Stage 1, configure `cfg.Host("Endpoint=sb://127.0.0.1:5672;...;UseDevelopmentEmulator=true;")` and set `cfg.DeployPublishTopology = false` in production (`AUTO_PROVISION_DEV=false`) so MassTransit attaches directly to Terraform-managed topics/subscriptions without mutating rules; in dev (`AUTO_PROVISION_DEV=true`), MassTransit's automatic topic/subscription topology creation works out of the box via the AtomPub Admin REST handler!
  - Because `BILINGUAL_NATIVE` preserves `content-type: application/vnd.masstransit+json` and raw JSON bytes in `PubsubMessage.Data`, MassTransit endpoints can transition one microservice at a time from `UsingAzureServiceBus` to native GCP Pub/Sub (`MassTransit` custom/PubSub transport or Stage 3 services).
- **NServiceBus (`NServiceBus.Transport.AzureServiceBus`)**: Disable runtime installer (`EnableInstallers()` off in production; use `nservicebus` topology export -> Terraform module) and connect via localhost AMQP `:5672` or `AmqpWebSockets`.

---

## 8. Deployment Topologies & Composable Terraform Contract

### 8.1 Deployment Topologies
| Topology | Transport Ports | Best Fit |
| :--- | :--- | :--- |
| **Localhost Sidecar (`sidecar`, Default)** | `127.0.0.1:5672` (AMQP TCP), `127.0.0.1:8084` (WS + SB REST + Queue REST) | Cloud Run multi-container & GKE Pods. Supports raw AMQP TCP `:5672` *even on Cloud Run* via shared pod loopback! |
| **Standalone Cloud Run Gateway (`cloud_run_gateway`)** | `:443` HTTPS (`/$servicebus/websocket` `AMQPWSB10` + SB REST + Queue REST) | Shared VPC-internal gateway for serverless functions/jobs using `AmqpWebSockets` or Queue Storage HTTP. |
| **Standalone GKE Gateway (`gke_gateway`)** | `:5672` (VPC-Internal NLB AMQP TCP; `:5671` via external TLS-terminating NLB/proxy) + `:8084` (HTTP/WS/Queue REST) | Shared cluster gateway when legacy apps cannot set `AmqpWebSockets` or sidecars. |

### 8.2 Terraform Module (`//terraform/modules/azure-servicebus-queues`)

#### Input Variables (`variables.tf`)
| Variable | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `project_id` | `string` | *(required)* | Target GCP Project ID |
| `region` | `string` | *(required)* | GCP Region |
| `servicebus_queues` | `map(object)` | `{}` | Map of SB queues (`requires_session`, `lock_duration_seconds`, `max_delivery_count`, `default_ttl_seconds`, `requires_duplicate_detection`, `duplicate_detection_window_seconds`) |
| `servicebus_topics` | `map(object)` | `{}` | Map of SB topics and nested `subscriptions` (`requires_session`, `max_delivery_count`, `filter_expression`, `enable_dlq`) |
| `storage_queues` | `map(object)` | `{}` | Map of Azure Storage Queues (`message_ttl_seconds`, `visibility_timeout_seconds`) |
| `deployment_mode` | `string` | `"sidecar"` | `"sidecar"`, `"cloud_run_gateway"`, or `"gke_gateway"` |
| `enable_firestore_state` | `bool` | `true` | Provisions Firestore collections + TTL policies for Sessions, Deferred Messages, and Duplicate Detection |
| `enable_scheduled_messages` | `bool` | `true` | Provisions regional Cloud Tasks queue `sb-scheduled` for `ScheduledEnqueueTimeUtc` |
| `message_mode` | `string` | `"BILINGUAL_NATIVE"` | `"BILINGUAL_NATIVE"` or `"STRICT_ENVELOPE"` |
| `auth_mode` | `string` | `"FEDERATED_PRINCIPAL"` | `"FEDERATED_PRINCIPAL"` (`$cbs`/HTTP Entra JWT -> Workforce/Workload Federation), `"VERIFIED_HMAC_MAPPING"` (Secret Manager SAS/SharedKey), or `"WORKLOAD_PASSTHROUGH"` (`127.0.0.1` only) |
| `workforce_identity_pool_id` | `string` | `null` | GCP Workforce/Workload Identity Pool ID for `FEDERATED_PRINCIPAL` token exchange |
| `oidc_jwks_uri` / `oidc_issuer` | `string` | `null` | Entra ID / OIDC JWKS URI & issuer URL for `$cbs` `jwt` and HTTP `Bearer` verification |
| `audit_profile` | `string` | `"mutations_and_denials"` | `"compliance_strict"`, `"mutations_and_denials"`, or `"minimal"` (`bridge.audit.v1` + Cloud Audit Logs) |
| `immutable_audit_retention_days` | `number` | `365` | Locked Cloud Logging bucket retention days when `audit_profile = "compliance_strict"` |

#### Outputs (`outputs.tf`)
| Output | Description |
| :--- | :--- |
| `sidecar_container_spec` | Cloud Run / Kubernetes sidecar definition (`< 30 MB` image, ports `5672`, `8084`) |
| `servicebus_connection_string` | Pre-formatted connection string (`UseDevelopmentEmulator=true` for sidecar, or `sb://<gateway>` for gateway) |
| `storage_queue_connection_string` | Pre-formatted `QueueEndpoint=...` connection string |
| `pubsub_topics` / `pubsub_subscriptions` | Full resource ID maps for Stage 2 and Stage 3 consumers |

#### Least-Privilege IAM Roles
| Principal | GCP Role | Scope | Justification |
| :--- | :--- | :--- | :--- |
| Bridge / Stage 2 SA | `roles/pubsub.publisher` | Mapped Topics + `*-dlq` Topics | Send, Publish, and explicit `DeadLetterMessageAsync` routing |
| Bridge / Stage 2 SA | `roles/pubsub.subscriber` | Mapped Subscriptions + `*-dlq` Subscriptions | Receive, Complete, Abandon, RenewLock, Queue Clear (`Seek`) |
| Bridge / Stage 2 SA | `roles/pubsub.viewer` + `roles/monitoring.viewer` | Subscriptions | AtomPub runtime metadata & Queue Storage `x-ms-approximate-messages-count` |
| Bridge SA *(when Firestore enabled)* | `roles/datastore.user` | Dedicated Firestore Database | Session locks/state (`sb_sessions`), deferred messages (`sb_deferred_messages`), duplicate detection |
| Bridge SA *(when Scheduled enabled)* | `roles/cloudtasks.enqueuer` + `roles/cloudtasks.taskDeleter` + `roles/iam.serviceAccountUser` | `sb-scheduled` Cloud Tasks Queue | `ScheduleMessageAsync` & O(1) `CancelScheduledMessageAsync` |

---

## 9. Quantitative Scaling Analysis, Limits & Operational Caveats

### 9.1 Azure Service Bus / Queue Storage vs. GCP Pub/Sub Limits

| Dimension | Azure Service Bus / Queue Storage | GCP Pub/Sub + Bridge | Architectural Impact & Guidance |
| :--- | :--- | :--- | :--- |
| **Max Message Payload** | Queue Storage: `64 KiB` (`48 KiB` raw Base64); SB Standard: `256 KiB`; SB Premium: `100 MiB` (AMQP) | **`10 MB`** per `PubsubMessage` | 100% parity for Queue Storage, SB Standard, and SB Premium up to `10 MB`. For rare SB Premium payloads `> 10 MB`, Stage 2 SDK supports automatic GCS claim-check offloading (`gcs-claim-check` attribute). |
| **Ordered Session Throughput** | SB Premium: bounded by Messaging Units (MUs) per namespace | **`1 MB/s`** per `SessionId` (`ordering_key`), virtually unbounded across distinct `SessionId`s | Scales linearly with number of active `SessionId`s; Firestore session lock acquisition happens **once per session link attach** (not per message!), limiting Firestore ops to `~1–5 ops/sec` per worker pool. |
| **Scheduled Enqueue Horizon** | Unlimited future timestamp in Azure SB | **Cloud Tasks max schedule horizon: `30 days`** (`2,592,000s`) | Schedules `<= 30 days` use zero-callback Cloud Tasks direct dispatch. If `ScheduledEnqueueTimeUtc > now + 30d`, bridge rejects with `InvalidOperationException` unless `LONG_HORIZON_SCHEDULER=firestore` re-enqueues tasks rolling every 25 days. |
| **Cross-Entity Transactions** | Azure SB supports atomic Send-via-Transfer-Queue + Complete across entities in 1 namespace | Pub/Sub does **not** support distributed 2PC across topics/subscriptions | Bridge supports single-entity batch atomicity; cross-entity AMQP `tx:declare` / `SendVia` logs a structured warning and executes idempotent publish-then-acknowledge (at-least-once outbox semantics—consumers must remain idempotent, as already required on Azure). |
| **Max Delivery Count** | `1..2000` (default `10`) | Pub/Sub native DLQ `[5, 100]` | Counts `5..100` handled natively by Pub/Sub broker; `< 5` or `> 100` intercepted in bridge via `DeliveryAttempt` counter + explicit DLQ publish. |

### 9.2 Resource & Latency Benchmarks (Stage 1 Go Bridge)
- **AMQP Connection Multiplexing**: A single Go sidecar handles `1,000+` concurrent AMQP links across multiplexed sessions in **`< 28 MB` RSS**.
- **Wire Translation Overhead**: AMQP `TRANSFER` decode -> Pub/Sub gRPC `Publish` adds **`< 0.4 ms` p99** on loopback; `DISPOSITION (Accepted)` -> Pub/Sub batched `Acknowledge` adds **`< 0.25 ms`**.
- **Cloud Run WebSocket Keepalive**: On Standalone Cloud Run gateways, Cloud Run caps single HTTP/WebSocket request duration at `3,600 seconds` (60 minutes). All official Azure Service Bus SDKs automatically reconnect AMQP-over-WebSocket links transparently in `< 200 ms` upon graceful `amqp:connection:forced` drain frames emitted by the bridge at `55 minutes`.

### 9.3 Observability Contract
- OpenTelemetry metrics exported on `:9090/metrics` and Cloud Monitoring:
  - `bridge_azsb_amqp_connections_active`, `bridge_azsb_amqp_links_active{role="sender|receiver", entity}`
  - `bridge_azsb_messages_settled_total{entity, disposition="complete|abandon|deadletter|defer"}`
  - `bridge_azsb_session_locks_active{entity}`, `bridge_azsb_session_lock_contention_total{entity}`
  - `bridge_azqueue_requests_total{operation, queue, status}`
- Distributed Tracing: Translates Service Bus AMQP `Diagnostic-Id` (`00-<trace>-<spanId>-01`) and W3C `traceparent` application properties bidirectionally with Cloud Trace / OpenTelemetry spans.
