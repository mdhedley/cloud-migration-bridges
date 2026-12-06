# `bridge-compass` Assessment CLI & Conformance Testing Architecture

## 1. Offline Pre-Flight Readiness Scanning

Enterprise migration adoption accelerates dramatically when wire-protocol bridges are paired with an **offline, zero-risk static readiness analyzer** that answers the architect's first question in five minutes:

> *"If we point our existing codebase at this bridge tomorrow, which exact API calls will work out of the box, which edge cases require config flags, and which scaling limits could bite us?"*

`cloud-migration-bridges` builds this capability directly into the project via two tightly coupled artifacts:
1. **Machine-Readable Compatibility Manifests (`manifests/*.manifest.json`)** — Single source of truth defining every supported operation, SDK call pattern, limitation, and scaling alert per bridge.
2. **`bridge-compass` Static Assessment, Replay, Doctor & Evolution CLI (`tools/bridge-compass`)** — Fast zero-dependency Go `1.24` codebase & IaC analyzer using Go stdlib `go/parser` + `go/ast` for `.go` files (with text fallback on syntax errors) and deterministic pattern/regex rules (`internal/scanner/`) across Python, TypeScript/JS, Java, C#/.NET, Terraform, Bicep, and CloudFormation/SAM/ARM templates.

---

## 2. `bridge-compass` Architecture & Workflow

```mermaid
flowchart LR
    subgraph Inputs["Source Estate (Offline / Read-Only)"]
        Code["App Source Code\n(Py / TS / Java / C# / Go)"]
        IaC["Source IaC\n(Terraform / CFN / Bicep / ARM)"]
    end

    subgraph Compass["bridge-compass CLI (Go go/ast + Pattern Rules)"]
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
# 1. Assess an AWS or Azure repository (optionally merged with live runtime observe profiles):
bridge-compass scan ./my-aws-microservice [--runtime-profile ./observe.ndjson] --format markdown --output report.md

# 2. Replay sanitized staging captures against a candidate bridge build or export sanitized repro bundles:
bridge-compass replay --capture ./capture.ndjson --target http://127.0.0.1:8081 [--filter-errors] [--export-repro repro.json] [--concurrency 8] [--max-p99-regression-ms 5] --report-out replay.md

# 3. Run the 6-stage pre-cutover environment & IAM doctor check (exits 0=PASS, 1=FAIL or WARN with --strict, 2=WARN):
bridge-compass doctor [--bridge aws-dynamodb] --bridge-url http://127.0.0.1:8081 --config ./stage2_sdk_config.json --format markdown [--strict] --output doctor.md

# 4. Generate starter GCP Terraform module wiring from discovered tables/queues/buckets:
bridge-compass init-terraform ./my-aws-microservice --out-dir ./deploy/gcp [--topology sidecar_spec|cloud_run_internal|resources_only]

# 5. Generate a Stage 1 -> Stage 2 -> Stage 3 (or Category 0 native GCP) evolution checklist weighted by live metrics:
bridge-compass plan-evolution ./my-aws-microservice --target-stage 3 [--to-category0] [--metrics-url http://127.0.0.1:8081/metrics | --metrics-snapshot ./metrics.prom] --format markdown

# 6. Print CLI version or command/subcommand usage (all `<subcmd> --help` flags exit 0):
bridge-compass version
bridge-compass help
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

## 3. 3-Layer Conformance & Reference Cohort Testing (`conformance/`)

Full testing architecture, curated 14-repo GitHub application cohort (15 bridges), and FinOps cost controls are specified in **[`07-testing-strategy-and-cost-governance.md`](07-testing-strategy-and-cost-governance.md)**.

### 3.1 Three-Layer Testing Pyramid

```mermaid
flowchart TB
    subgraph Layer1["Layer 1: Standard Unit & Golden Codec Vectors (Local & Every PR — $0)"]
        V["Protocol Fuzzers, AST/SQL Compilers, SigV4/JWKS Verifiers,\nLanguage-Neutral YAML/JSON Vectors (Go, Py, TS, Java, .NET)"]
    end

    subgraph Layer2["Layer 2: End-to-End Local Integration & Emulators (Local & Every PR — $0)"]
        Clients["Unmodified Official AWS & Azure SDKs + Stage 2 SDKs"]
        Bridge["Stage 1 Go Wire Bridge Container"]
        Emulators["Local GCP Emulators (Spanner, Firestore, Bigtable, Pub/Sub, GCS)\n+ Deterministic mockgcp gRPC Verifier (KMS, Secret Mgr, STS)"]
        Clients -->|"Real Wire Traffic"| Bridge -->|"gRPC"| Emulators
    end

    subgraph Layer3["Layer 3: True Application Cohort on Live GCP (Weekly Test Train — <$5/mo)"]
        Cohort["14 Permissively Licensed AWS & Azure GitHub Apps (15 Bridges)\n(conformance/cohort/cohort-catalog.json)"]
        LiveGCP["Ephemeral Micro-Sized GCP Stack (100-PU Spanner, Cloud Run, kind)\n+ Dirty-Diff Skip, Singleton Lock, 30m Reaper & $25 Kill-Switch"]
        Cohort --> LiveGCP
    end

    Layer1 --> Layer2 --> Layer3
```

### 3.2 Bilingual Cross-Stage Interoperability Gate (Mandatory CI Check)

Every pull request modifying a bridge codec MUST pass the **Cross-Stage Round-Trip Matrix** in `conformance/`:
1. **Write via Stage 1** (unmodified `boto3` / `Azure.*` SDK → Go Wire Bridge) → **Read & Mutate via Stage 2** (all 5 wrapper SDKs) → **Read & Query via Stage 3** (unmodified `@google-cloud/*` / `Google.Cloud.*` native SDK).
2. **Write via Stage 3** (native GCP SDK) → **Read via Stage 2** → **Read via Stage 1** (unmodified AWS/Azure SDK).

This guarantees that the **`BILINGUAL_NATIVE` Bilingual Contract** never regresses across releases and that teams can safely run mixed Stage 1, Stage 2, and Stage 3 microservices in production simultaneously.

### 3.3 Automated Compatibility Matrix Generation

CI automatically parses test pass/fail results against `manifests/*.manifest.json` to publish a live, versioned **API Conformance Table** in documentation—eliminating stale hand-edited support tables and giving enterprise adopters verifiable proof of exact SDK version compatibility.
