# `bridge-compass` Assessment CLI & Conformance Testing Architecture

## 1. Learning from AWS *Babelfish Compass*

When AWS launched Babelfish for Aurora PostgreSQL, enterprise adoption accelerated dramatically once AWS released **Babelfish Compass**—an offline, zero-risk static analyzer that answered the architect's first question in five minutes:

> *"If we point our existing codebase at this bridge tomorrow, which exact API calls will work out of the box, which edge cases require config flags, and which scaling limits could bite us?"*

`gcp-migration-bridges` builds this capability directly into the project via two tightly coupled artifacts:
1. **Machine-Readable Compatibility Manifests (`manifests/*.manifest.json`)** — Single source of truth defining every supported operation, SDK call pattern, limitation, and scaling alert per bridge.
2. **`bridge-compass` Static Assessment & Evolution CLI (`tools/bridge-compass`)** — Fast static codebase & IaC scanner written in Go (using `tree-sitter` / AST rules across Python, TypeScript/JS, Java, C#/.NET, Go, and Terraform/CloudFormation/Bicep).

---

## 2. `bridge-compass` Architecture & Workflow

```mermaid
flowchart LR
    subgraph Inputs["Source Estate (Offline / Read-Only)"]
        Code["App Source Code\n(Py / TS / Java / C# / Go)"]
        IaC["Source IaC\n(Terraform / CFN / Bicep / ARM)"]
    end

    subgraph Compass["bridge-compass CLI (Go + Tree-Sitter)"]
        Detect["SDK & Protocol Detector"]
        Match["Manifest Rule Engine\n(manifests/*.manifest.json)"]
        Sizer["Backend Profile & Scaling Advisor"]
    end

    subgraph Outputs["Actionable Migration Artifacts"]
        Report["HTML / Markdown Readiness Report\n(98.4% API Coverage Score)"]
        TFGen["Starter GCP Bridge Terraform\n(main.tf + app_env_vars)"]
        StageHints["Stage 1 -> Stage 2 -> Stage 3\nRefactoring Call-Site Map"]
    end

    Code --> Detect
    IaC --> Detect
    Detect --> Match --> Sizer
    Sizer --> Report
    Sizer --> TFGen
    Sizer --> StageHints
```

### 2.1 Core CLI Commands

```bash
# 1. Assess an AWS or Azure repository for Day-1 Stage 1 Wire Bridge readiness:
bridge-compass scan ./my-aws-microservice --output report.md --format markdown

# 2. Generate starter GCP Terraform module wiring from discovered tables/queues/buckets:
bridge-compass init-terraform ./my-aws-microservice --out-dir ./deploy/gcp

# 3. Generate a Stage 1 -> Stage 2 -> Stage 3 evolution checklist per file & line number:
bridge-compass plan-evolution ./my-aws-microservice --target-stage 2
```

### 2.2 Four-Tier Finding Classification

Every discovered AWS or Azure SDK call site is scored deterministically against `manifests/*.manifest.json`:

| Verdict | Meaning | Example |
|---|---|---|
| **`PASS_NATIVE_GCP` (Category 0)** | Workload uses an open protocol GCP supports natively without a custom bridge. | `pymongo.MongoClient` against DocumentDB → Recommends **Firestore with MongoDB compatibility**. |
| **`PASS_STAGE1` (Green)** | 100% supported by Stage 1 Go wire bridge in default `BILINGUAL_NATIVE` mode. | `dynamodb.PutItem`, `sqs.SendMessage`, `BlobClient.UploadAsync`. |
| **`WARN_CONFIG_OR_SCALE` (Amber)** | Supported, but requires a specific Terraform profile, `STRICT_ENVELOPE` toggle, or scaling review. | `VisibilityTimeout=7200` (>600s → ensures sidecar heartbeat `cpu_idle=false`); `AppendBlobClient.AppendBlockAsync` (flags GCS 1 write/sec coalescing config); `TransactWriteItems` across 25 items (recommends `backend_profile = "spanner"` or `"firestore_enterprise"` over `"bigtable"`). |
| **`BLOCKER_UNSUPPORTED` (Red)** | Uses a control-plane or proprietary feature outside bridge scope with documented remediation. | S3 Select SQL query on CSV (`SelectObjectContent`) → Recommends BigQuery External Table / Stage 3 refactor. |

---

## 3. Multi-Language & Emulator Conformance Testing Architecture (`conformance/`)

A migration bridge is only as trustworthy as its behavioral parity with real AWS and Azure SDKs—including subtle wire quirks like `boto3` CRC32 response verification, AWS SDK v3 `aws-chunked` trailers, `.NET` AMQP `$cbs` handshakes, and retry-on-throttle headers.

### 3.1 Three-Ring Conformance Matrix

```mermaid
flowchart TB
    subgraph Ring1["Ring 1: Golden Codec & AST Vectors (Sub-second Unit CI)"]
        V["Language-Neutral YAML/JSON Vectors\n(Expressions, SQL, Error Codes, Bilingual Schemas)"]
        V --> GoTest["Go Bridge Core"]
        V --> PyTest["Python Stage 2 SDK"]
        V --> TSTest["TypeScript Stage 2 SDK"]
        V --> JavaTest["Java Stage 2 SDK"]
        V --> DotNetTest[".NET Stage 2 SDK"]
    end

    subgraph Ring2["Ring 2: Unmodified Official SDKs -> Stage 1 Wire Bridge -> GCP Emulators (PR Gate)"]
        Clients["Unmodified Official Clients:\nboto3 | @aws-sdk v3 | AWS Java v2 | AWS Go v2 | AWSSDK.* (.NET)\nAzure.* (.NET, Java, Python, JS, Go)"]
        Bridge["Stage 1 Go Wire Bridge Container"]
        Emulators["GCP Official Emulators (Docker Compose):\nSpanner | Firestore | Bigtable | Pub/Sub | GCS | KMS Mock"]
        Clients -->|"Real Wire Traffic"| Bridge -->|"gRPC"| Emulators
    end

    subgraph Ring3["Ring 3: Nightly Live GCP Ephemeral Integration & Load Benchmark"]
        Bench["k6 / ghz / SDK Chaos Suite\n(Latency p99 < 1.2ms, 0 Heap Leaks, Quota Backpressure)"]
        LiveGCP["Ephemeral GCP Project\n(Provisioned via terraform/modules/*)"]
        Bench --> LiveGCP
    end
```

### 3.2 Bilingual Cross-Stage Interoperability Gate (Mandatory CI Check)

Every pull request modifying a bridge codec MUST pass the **Cross-Stage Round-Trip Matrix** in `conformance/`:
1. **Write via Stage 1** (unmodified `boto3` / `Azure.*` SDK → Go Wire Bridge) → **Read & Mutate via Stage 2** (all 5 wrapper SDKs) → **Read & Query via Stage 3** (unmodified `@google-cloud/*` / `Google.Cloud.*` native SDK).
2. **Write via Stage 3** (native GCP SDK) → **Read via Stage 2** → **Read via Stage 1** (unmodified AWS/Azure SDK).

This guarantees that the **Babelfish Bilingual Contract** never regresses across releases and that teams can safely run mixed Stage 1, Stage 2, and Stage 3 microservices in production simultaneously.

### 3.3 Automated Compatibility Matrix Generation

CI automatically parses test pass/fail results against `manifests/*.manifest.json` to publish a live, versioned **API Conformance Table** in documentation—eliminating stale hand-edited support tables and giving enterprise adopters verifiable proof of exact SDK version compatibility.
