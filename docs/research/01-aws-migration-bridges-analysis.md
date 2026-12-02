# Review of Migration Bridges at AWS & Architectural Lessons for GCP

## 1. Executive Summary

Enterprise cloud migrations rarely stall on compute virtualization—moving Linux containers or VMs between EC2, Azure VMs/AKS, and Google Kubernetes Engine (GKE) or Cloud Run is well-understood. Instead, migrations stall on **application-level API and wire-protocol coupling**: thousands of call sites across dozens of microservices bound to proprietary data planes, queuing semantics, storage APIs, and serverless event contracts.

Historically, AWS pioneered a set of **migration bridges**—wire-protocol translation layers, bilingual database frontends, and runtime shims—designed around a core thesis:

> **"Decouple infrastructure cutover from application refactoring."**
> Move the workload onto managed cloud-native backing infrastructure *first* with zero or near-zero code changes, stabilize operations, and modernize application code incrementally against the same live data.

This document analyzes AWS's migration bridge patterns, extracts what worked (and what created operational bottlenecks), and translates those lessons into the architectural blueprint for **`cloud-migration-bridges`** targeting **AWS → GCP** and **Azure → GCP** migrations.

---

## 2. Anatomy of AWS Migration Bridges

AWS employed four distinct technical archetypes to bridge external/legacy workloads onto AWS-native services without forcing a "big-bang" rewrite:

```mermaid
flowchart LR
    subgraph Archetypes["Cloud Migration Bridge Archetypes"]
        A1["1. Bilingual Wire Engine\n(Dual-Protocol + Native Storage)"]
        A2["2. Wire-Compatible Managed Frontends\n(DocumentDB, Keyspaces)"]
        A3["3. Runtime & Protocol Shims\n(AWS Lambda Web Adapter)"]
        A4["4. Pre-Flight Static Scanners\n(Offline Compatibility & AWS SCT)"]
    end

    A1 --> Lesson1["Shared Storage = Zero-ETL Modernization"]
    A2 --> Lesson2["Explicit Behavioral Contract & Quota Docs"]
    A3 --> Lesson3["Localhost Loopback Sidecar / Entrypoint"]
    A4 --> Lesson4["Day-0 Codebase Compatibility Scoring"]
```

### 2.1 Archetype 1: The "Bilingual" Wire-Protocol + Native Storage Engine

A dual-protocol database bridge—adding a legacy wire endpoint directly atop a native storage engine—demonstrates the gold-standard architecture for cloud migration bridges:

- **Mechanism:** Adds a legacy SQL wire-protocol listener (such as SQL Server Tabular Data Stream, **TDS**, on port `1433`) and query/semantic translator directly alongside native PostgreSQL on port `5432`.
- **Zero-Code Day 1:** Unmodified `.NET`, `Java`, or `Python` applications continue using existing database drivers (`SqlClient` / `pyodbc`), query dialects, error semantics, and transaction isolation behavior.
- **Bilingual Coexistence (The Killer Feature):** Data written via the legacy wire port (`1433`) is stored natively in underlying relational tables—not inside opaque serialized blobs. New microservices can immediately query and mutate the *exact same tables* over the native protocol (`5432`) while legacy modules are refactored module-by-module over months.
- **Pre-Flight Offline Static Assessment:** Pairing a bilingual wire bridge with a standalone offline static analysis CLI that parses source code and DDL/SQL scripts against a machine-readable compatibility catalog gives teams an exact readiness percentage, unsupported constructs, and recommended workarounds *before* a team begins migration.

### 2.2 Archetype 2: Wire-Compatible Cloud-Native Frontends — *Amazon DocumentDB & Amazon Keyspaces*

Rather than simply hosting open-source server binaries on VMs, AWS separated **wire-protocol compatibility** from **cloud-native distributed storage**:

- **Amazon DocumentDB:** Implements the Apache 2.0 MongoDB wire protocol (`OP_MSG`) in front of AWS's multi-AZ Aurora distributed storage engine.
- **Amazon Keyspaces:** Implements the Apache Cassandra Query Language (**CQL**) binary wire protocol in front of AWS's serverless multi-tenant key-value storage architecture (closely aligned with DynamoDB's underlying partitioning model).
- **Key Lesson — Documenting Behavioral & Scaling Divergences:** Neither DocumentDB nor Keyspaces implements 100% of upstream internals. Instead, their success came from **targeting the 90–95% data-plane API surface used by real production applications**, returning wire-accurate error codes so standard client drivers (`pymongo`, DataStax Java driver) retry cleanly, and publishing **explicit behavioral difference and scaling guides** (e.g., partition throughput limits, unsupported administrative commands, index constraints).

### 2.3 Archetype 3: Zero-Code Serverless Runtime Shims — *AWS Lambda Web Adapter*

Open-sourced under `awslabs/aws-lambda-web-adapter`, this lightweight Rust/Go extension acts as an in-container protocol bridge between AWS Lambda's proprietary Runtime/Invoke API (`2018-06-01/runtime/invocation/next`) and standard HTTP/1.1 web frameworks (`Express`, `FastAPI`, `Spring Boot`, `ASP.NET Core`) listening on `127.0.0.1:8080`:

- **Mechanism:** Packaged as a tiny static binary injected via a single `COPY --from=... /opt/extensions/` line or layer. It receives API Gateway v1/v2, ALB, Lambda Function URL, or SQS/SNS payloads, translates them into local HTTP requests, manages readiness probes, and translates HTTP responses back into Lambda's expected JSON envelope.
- **Key Lesson:** A **localhost (`127.0.0.1`) sidecar/shim** eliminates network TLS termination overhead, avoids cross-node hops, scales 1:1 with compute instances, and inherits the host container's cloud IAM identity automatically.

### 2.4 Archetype 4: Managed Broker & Storage Protocol Interop — *Amazon MQ, S3 Interop & AWS Transfer Family*

- **Amazon MQ (ActiveMQ / RabbitMQ)** and **MSK (Kafka)** absorb lift-and-shift workloads speaking AMQP/JMS/MQTT/Kafka, while **EventBridge Pipes** and connectors bridge them incrementally to AWS-native serverless primitives (SQS, SNS, EventBridge).
- **AWS Transfer Family** places an SFTP/FTPS/AS2 wire-protocol bridge directly in front of Amazon S3 buckets—storing files as **native S3 objects** so downstream AWS analytics and Lambda triggers consume them natively without file-to-object ETL.

---

## 3. Why Migrating *From* AWS & Azure *To* GCP Requires a New Class of Bridges

AWS's migration bridges primarily targeted **on-premises commercial/open-source protocols** (SQL Server TDS, MongoDB wire protocol, Cassandra CQL, HTTP/SFTP).

When enterprises migrate **from AWS or Microsoft Azure to Google Cloud Platform (GCP)** in 2026, the landscape looks fundamentally different:

1. **Open-Protocol Workloads Already Have Native GCP Homes:**
   GCP has already closed most *open-protocol* compatibility gaps natively:
   - **MongoDB API** (DocumentDB / Cosmos DB for MongoDB) → **Firestore with MongoDB compatibility** (GA).
   - **Cassandra CQL** (Amazon Keyspaces / Cosmos DB for Cassandra) → **Bigtable Cassandra Proxy & Java Client**.
   - **PostgreSQL / MySQL / SQL Server** → **AlloyDB**, **Cloud SQL**, and **Cloud Spanner PostgreSQL interface**.
   - **Redis / Valkey** → **Memorystore**.
   - **Apache Kafka** (MSK / Event Hubs Kafka endpoint) → **Google Cloud Managed Service for Apache Kafka**.

2. **Cloud-Proprietary SDKs & Wire Protocols Are Now the #1 Blocker:**
   Modern cloud-born estates on AWS and Azure are deeply coupled to **cloud-proprietary wire protocols** that GCP does *not* speak natively:
   - **AWS JSON / Smithy RPC (`X-Amz-Target` & `rpc-v2-cbor`) & Query/XML:** DynamoDB (`DynamoDB_20120810.*`), SQS (`AmazonSQS.*` + Query XML), SNS, EventBridge (`AWSEvents.*`), Kinesis (`Kinesis_20131202.*` JSON & CBOR), Secrets Manager (`secretsmanager.*`), SSM (`AmazonSSM.*`), KMS (`TrentService.*`), and S3 advanced/IAM-role operations.
   - **Azure REST (`x-ms-version`) & AMQP 1.0 + Microsoft CBS/Management Extensions:** Cosmos DB for NoSQL (`dbs/.../docs`), Cosmos/Storage Table API, Service Bus (AMQP 1.0 + `$cbs`/`$management`), Event Hubs, Event Grid, Azure Blob Storage (`BlockBlob`/`AppendBlob`/`PageBlob`), Key Vault (`api-version=7.6`), and App Configuration.
   - **Serverless Runtime & Event Contracts:** AWS Lambda (`aws-lambda-ric` Runtime API + API Gateway/S3/SQS/DynamoDB event envelopes) and Azure Functions isolated worker bindings.

3. **Existing Point Tools Are Fragmented & Incomplete:**
   While isolated open-source experiments exist (such as `cloudspannerecosystem/dynamodb-adapter`), they lack:
   - Coverage across Azure's massive `.NET` / REST / AMQP surface;
   - Pluggable GCP backend profiles (e.g., choosing serverless **Firestore** vs. global ACID **Spanner** vs. ultra-low-latency **Bigtable**);
   - Drop-in **Terraform modules** for Cloud Run / GKE sidecars;
   - **Stage 2 progressive compatibility SDKs** across Python, TypeScript, Java, C#/.NET, and Go to retire the wire proxy without rewriting business logic all at once;
   - Systematic **scaling and quota documentation**.

---

## 4. Seven Core Design Principles Borrowed & Evolved for `cloud-migration-bridges`

| # | AWS Precedent | `cloud-migration-bridges` Architectural Principle |
|---|---|---|
| **1** | **Bilingual Wire + Native Storage Coexistence** | **`BILINGUAL_NATIVE` Default Contract:** Stage 1 wire bridges and Stage 2 SDKs write clean, native GCP schemas/messages (with an opt-in `STRICT_ENVELOPE` escape hatch for exotic edge-case types). Legacy bridged services and newly refactored Stage 3 native GCP services read and write the **exact same live Spanner/Firestore tables, GCS buckets, and Pub/Sub topics** concurrently with zero ETL. |
| **2** | **AWS Lambda Web Adapter** | **Localhost Sidecar First (`127.0.0.1`):** Default to deploying lightweight static Go bridge containers as sidecars in **Cloud Run multi-container** services and **GKE Pods** (with an optional VPC-internal Cloud Run standalone gateway). |
| **3** | **Zero-Secret IAM & Non-Repudiable Audit** | **Configurable 3-Mode Identity & 4-Layer Audit Attribution:** Route via standard `AWS_ENDPOINT_URL*` / Azure env vars without brittle DNS hijacking. Support **`FEDERATED_PRINCIPAL`** (exchanging verified Entra/OIDC JWTs and AWS STS `AssumeRole*` + verified SigV4 sessions into **GCP Workforce/Workload Identity Federation** `principalSubject` audit trails), **`VERIFIED_HMAC_MAPPING`** (Secret Manager-backed multi-caller SA impersonation), and **`WORKLOAD_PASSTHROUGH`** (strictly `127.0.0.1` headless background workers). |
| **4** | **Move First, Modernize Incrementally** | **3-Stage Evolution Path:** Every bridge defines a seamless continuum: **Stage 1 (Zero-Code Go Wire Bridge)** → **Stage 2 (5-Language Source-Compatible Wrapper SDKs with `.native` client escape hatches)** → **Stage 3 (Full Native GCP SDK)**. |
| **5** | **DocumentDB / Keyspaces Scoped Fidelity** | **100% Data Plane + Safe Discovery Control Plane:** Support full runtime data-plane operations plus startup discovery (`Describe*`, `GetQueueUrl`, `List*`) in production (`AUTO_PROVISION_DEV=false`), opt-in idempotent `Create*` in dev/test, and strict **Terraform ownership** of production infrastructure provisioning. |
| **6** | **Single Responsibility Runtime** | **Pure GCP Runtime Translation:** Keep bridges lean, fast, and single-cloud-credentialed. Delegate historical bulk data migration and dual-write replication to purpose-built tools (GCP Storage Transfer Service, Datastream, Dataflow). |
| **7** | **Offline Static Readiness Scanner** | **`bridge-compass` Assessment CLI + Emulator Conformance CI:** Pair human specifications with machine-readable compatibility manifests (`manifests/*.manifest.json`) so teams can statically scan AWS/Azure repos before migrating, backed by CI suites running unmodified official AWS/Azure SDKs against GCP emulators. |
