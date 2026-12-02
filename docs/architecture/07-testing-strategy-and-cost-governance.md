# 3-Layer Testing Architecture, Reference Application Cohort & CI FinOps Governance

## 1. Overview: Proving Real-World Compatibility Without Runaway Cloud Bills

For a cloud migration bridge, passing synthetic unit tests is necessary but insufficient: real applications use opinionated frameworks (`Spring Cloud AWS`, `AWS Lambda Powertools`, `Spring Cloud Azure`, `ASP.NET Core Identity`, `KCL`), rely on subtle SDK startup probes, and exercise multi-service workflows (`S3 → EventBridge → Lambda → DynamoDB → SQS`). At the same time, provisioning live GCP infrastructure (`Spanner`, `Bigtable`, `Cloud Run`, `KMS`) on every open-source Pull Request invites **PR-storm cost overruns** and **credential exposure risks**.

We solve both problems with a **strictly tiered 3-Layer Testing Pyramid** paired with a **Scheduled "Test Train" & Triple-Lock FinOps Ceiling**:

```mermaid
flowchart TB
    subgraph L1["Layer 1: Unit & Golden Vector Tests (Local & Every PR — $0 GCP Cost, < 60s)"]
        U1["Protocol Parsers, AST/SQL Compilers,\nSigV4 / JWKS Crypto Verifiers, Error Mappers"]
        U2["Cross-Language Golden Codec Vectors\n(Go, Python, TS, Java, C#/.NET) + terraform test mocks"]
    end

    subgraph L2["Layer 2: Local E2E Integration & Emulator Suite (Local & Every PR — $0 GCP Cost, < 5m)"]
        E1["Unmodified Official AWS & Azure SDKs +\nStage 1 Go Containers + Stage 2 SDKs"]
        E2["Official Local GCP Emulators (Docker Compose):\nSpanner | Firestore | Bigtable | Pub/Sub | GCS"]
        E3["Deterministic gRPC Contract Mocks + I/O Verifiers:\nCloud KMS | Secret Manager | GCP STS | Audit Headers"]
        E1 --> E2
        E1 --> E3
    end

    subgraph L3["Layer 3: True Application Cohort on Live GCP (Weekly Test Train + On-Demand Canary — <$5/mo)"]
        A1["14 Permissively Licensed AWS & Azure Apps (15 Bridges)\n(Apache-2.0 / MIT / MIT-0 from GitHub)"]
        A2["Ephemeral Shared GCP Train Stack\n(100-PU Spanner, Scale-to-Zero Cloud Run,\nkind-in-Runner for GKE Sidecars)"]
        A3["FinOps Guardrails:\nDirty-Diff Skip + Singleton Lock + Quota Caps +\nHourly TTL Reaper + $25 Billing Kill-Switch"]
        A1 --> A2 --> A3
    end

    L1 -->|"Must Pass"| L2 -->|"Qualifies for Train"| L3
```

### Execution Locality Matrix

| Layer | Local Developer Workstation | Pull Request CI (Every Commit / Fork PR) | Scheduled Weekly Test Train / Maintainer Canary | Cloud Spend |
|---|---|---|---|---|
| **Layer 1 (Unit & Golden Vectors)** | **Yes** (`make test-unit` — zero Docker/network needed) | **Yes** (GitHub-hosted Linux runner) | Runs prior to deploy | **\$0.00** |
| **Layer 2 (Integration / Emulators & gRPC Mocks)** | **Yes** (`make test-integration` — local Docker Compose) | **Yes** (GitHub-hosted Linux runner — catches >98% of regressions!) | Runs prior to deploy | **\$0.00** |
| **Layer 3 (True Application Cohort in Live GCP)** | **Optional** (`make test-cohort GCP_PROJECT=my-dev-sandbox` for local debugging against a personal GCP project) | **Never triggered automatically by raw PR pushes** (prevents PR storms & protects OIDC secrets!) | **Yes** — Weekly Test Train (batches all merged PRs) + Maintainer-gated emergency canary | **~\$0.25–\$0.45 / train** (**< \$5 / month** steady state; hard-capped at **\$25 / month**) |

---

## 2. Layer 1: Standard Unit & Golden Contract Testing (Local & PR)

Layer 1 runs entirely in memory with zero external processes or containers in under 60 seconds:

1. **Protocol, Crypto & Framing Torture Unit Tests (`bridges/` & `sdks/` — `F38`, `F41`):**
   - Fuzzing and table-driven tests (`go test -race -fuzz`) for AWS JSON 1.0/1.1, Smithy `rpc-v2-cbor`, Query/XML, `aws-chunked` streaming signature verification, Azure versioned REST, AMQP 1.0 frame codecs, DynamoDB Expression AST compilation, and Cosmos SQL AST compilation.
   - **Differential Crypto Fuzzing & Official Vectors (`F38` — `make test-crypto-fuzz`):** Executes official `awslabs/aws-c-auth` (`Apache-2.0`) SigV4 and `Azure/Azurite` (`MIT`) multi-version SAS/SharedKey vectors, plus differential signer fuzzing against official AWS/Azure SDK signers with 1-bit tamper rejection.
   - **Binary Framing, Split-Read & Aborted-Stream Leak Gauntlet (`F41` — `make test-protocol-torture`):** Enforces `< 8 MiB` CBOR OOM-bomb caps, `1..7`-byte split `aws-chunked`/WS-AMQP frame reassembly, and `0` leaked goroutines (`goleak`) across 200 mid-upload TCP `RST` disconnects. See [`09-adversarial-battle-testing-and-chaos-gauntlets.md`](09-adversarial-battle-testing-and-chaos-gauntlets.md).
2. **Cross-Language Golden Vector & Differential Query Corpus Parity (`conformance/vectors/` & `conformance/queries/`):**
   - Identical YAML/JSON input/output test vectors executed across `go test`, `pytest`, `vitest`, `JUnit 5`, and `dotnet test` to prove all 5 Stage 2 language SDKs and Stage 1 Go bridges produce byte-identical `BILINGUAL_NATIVE` and `STRICT_ENVELOPE` representations and error codes.
   - **Differential Query, Expression & Filter Corpus (`F37` — `conformance/vectors/queries/*.golden.json`, `>= 1,500` vectors):** Combines permissively licensed (`Apache-2.0`/`MIT`) upstream suites (`partiql/partiql-tests`, `aws/event-ruler`, `architect/dynalite`, `getmoto/moto`, `vercel/cosmosdb-query`, `Azure/azure-sdk-for-net`) with a 50-record pathological Torture Dataset (`torture-seed.v1.json`) and oracle-recorded ground-truth results across all 7 query/filter DSLs (`ddb-expr`, `ddb-partiql`, `cosmos-sql`, `cosmos-patch`, `table-odata`, `sns-eventbridge-pattern`, `servicebus-eventgrid-filter`). Layer 1 validates AST/in-memory evaluation and Pub/Sub filter pushdown soundness (`FuzzFilterPushdownSoundness`), while Layer 2 enforces **4-way backend pushdown equivalence** (`memory == firestore == spanner == bigtable == oracle`). See [`08-platform-drift-and-production-resilience.md` (§8)](08-platform-drift-and-production-resilience.md).
3. **Hermetic Terraform Mock Validation (`terraform/`):**
   - Uses native `terraform test` (`1.7+` `mock_provider "google"`) and `tflint` to verify sidecar container rendering, `auth_mode` guardrails (e.g., rejecting `WORKLOAD_PASSTHROUGH` on `cloud_run_internal`), and IAM bindings offline.
4. **Automated Initial Seeding & Weekly Upstream Golden Vector Drift Pipeline ([`weekly-golden-vectors.yml`](../../.github/workflows/weekly-golden-vectors.yml)):**
   - **Initial Bridge Creation (`mode=seed_pr`):** Runs [`record_golden_vectors.py`](../../conformance/scripts/record_golden_vectors.py) and [`check_upstream_api_drift.py`](../../conformance/scripts/check_upstream_api_drift.py) via keyless OIDC against ephemeral `gcp-bridge-vec-*` AWS & Azure resources (`< $0.05/run`, auto-destroyed in `finally:` blocks) and opens a PR seeding `conformance/vectors/golden/*.golden.json` + `upstream-spec-lock.json`.
   - **Weekly Drift Detection (Saturdays 02:00 UTC — 25h before Sunday's Layer 3 Train):** Re-probes live AWS & Azure APIs with the latest released `boto3` and `azure-*` SDKs plus upstream Botocore/Smithy service models. If any wire header, checksum behavior, status code, or API catalog changes, the workflow automatically creates (or updates a deduplicated) GitHub Issue labeled `golden-vector-drift` or `upstream-api-drift` with the exact unified wire diff!
   - **One-Command Multi-Cloud CI Bootstrap:** Provisioned end-to-end via [`infra/ci-bootstrap/bootstrap-all.sh`](../../infra/ci-bootstrap/bootstrap-all.sh).

---

## 3. Layer 2: Local End-to-End Integration Testing (Emulators + Deterministic gRPC Mocks)

Layer 2 runs `100%` locally on developer laptops and on every PR via `docker compose -f conformance/docker-compose.emulators.yml up`:

### 3.1 Official Local GCP Emulators (Primary Backing Targets)

| GCP Target Service | Local Emulator Container | Bridges Exercised End-to-End Locally |
|---|---|---|
| **Cloud Spanner** | `gcr.io/cloud-spanner-emulator/emulator` | `01-aws-dynamodb`, `02-azure-cosmos-nosql` (`SPANNER` profile, SQL, ACID txns) |
| **Firestore** | `gcr.io/google.com/cloudsdktool/google-cloud-cli:emulators` (`firestore`) | `01-aws-dynamodb`, `02-azure-cosmos-nosql`, `03` FIFO dedup, `04` Service Bus Sessions |
| **Cloud Bigtable** | `gcloud beta emulators bigtable` | `01-aws-dynamodb`, `02-azure-cosmos-nosql` (`BIGTABLE` & Table API profiles) |
| **Cloud Pub/Sub** | `gcloud beta emulators pubsub` | `03-aws-sqs-sns`, `04-azure-servicebus-queues`, `05-eventbridge`, `06-eventgrid`, `07-kinesis`, `08-eventhubs` |
| **Cloud Storage** | `fsouza/fake-gcs-server` (HTTP + gRPC + Compose) | `09-azure-blob-storage` (32-ary Tree-Compose!), `10-aws-s3-advanced` |

### 3.2 Deterministic gRPC Contract Mocks & Input/Output Verifiers (`conformance/mockgcp/`)

Google Cloud does not ship official local emulators for **Cloud KMS**, **Secret Manager**, **Parameter Manager**, **Cloud Tasks**, or **Workforce Identity STS (`sts.googleapis.com`)**. For these services—and to assert exact outbound audit metadata across *all* bridges—Layer 2 includes a lightweight Go gRPC/HTTP contract server (`mockgcp`):

- Implements the exact official `google.cloud.kms.v1`, `google.cloud.secretmanager.v1`, `google.cloud.tasks.v2`, and RFC 8693 `sts.googleapis.com` APIs in memory (using real AES-GCM / RSA / ECDSA software crypto for KMS!).
- **Wire-Level Audit & Quota Verification:** Records every outbound RPC from the bridge so Layer 2 tests deterministically assert:
  1. `X-Goog-Request-Reason`, `x-goog-custom-audit-actor`, Spanner `RequestTag`, and `Authorization: Bearer <federated-token>` headers are attached as specified in [`06-identity-and-audit-architecture.md`](06-identity-and-audit-architecture.md);
  2. Secret Manager / STS `singleflight` caches issue **1** backend RPC under 100 concurrent identical client requests;
  3. Simulated GCP `codes.ResourceExhausted` (`429`) and `codes.Aborted` faults injected by `mockgcp` trigger automatic retries inside unmodified `boto3` and `Azure.*` clients!

### 3.3 Adversarial Layer 2 Chaos, Storage & Coexistence Gauntlets (`F39`, `F40`, `F42`, `F43`)

Detailed implementation blueprints live in **[`09-adversarial-battle-testing-and-chaos-gauntlets.md`](09-adversarial-battle-testing-and-chaos-gauntlets.md)**:
- **`F39` Mini-Jepsen Linearizability & Lease Nemesis (`make test-chaos`):** 50-worker contending multi-key NoSQL transfers under `10%` `codes.Aborted` faults ($\sum B_i == 20{,}000$ invariant) + `ExpiresAt ± 5ms` queue ack races, mid-session worker socket kills, and FIFO/session monotonicity checks.
- **`F40` Object Storage Gauntlet & CLI Dogfooding (`make test-storage-gauntlet`):** Curated `ceph/s3-tests` (`MIT`) + `versitygw` (`Apache-2.0`) S3 edge cases, `1..150`-block Azure Blob GCS `Compose` tree & Lease checks, unmodified `rclone` sync/check, and concurrent `terraform` S3 + DynamoDB `.tfstate` state-locking dogfooding.
- **`F42` Stateful `BILINGUAL_NATIVE` Ping-Pong Fuzzer (`make test-bilingual-fuzz`):** 50-step PRNG state machines interleaving Stage 3 direct native GCP SDK writes/patches with Stage 1/2 partial updates—proving zero clobbering of Stage-3-only fields and cross-stage `_etag` precondition integrity.
- **`F43` Step Functions ASL & Event-Envelope Corpus (`make test-asl-events`):** `aws-powertools` (`MIT-0`) & `aws-lambda-go` (`Apache-2.0`) trigger deserialization across 5 languages + `aws-stepfunctions-examples` `.asl.json` state-transition conformance.

---

## 4. Layer 3: True Application Testing Cohort (Permissively Licensed GitHub Repos)

To prove our bridges run **real, uncontrived third-party code**, Layer 3 clones pinned commits of **14 permissively licensed (`Apache-2.0`, `MIT`, `MIT-0`) open-source cohort workloads (`C-01`..`C-14`, covering all 15 bridges)** directly from official AWS, Azure, and ecosystem organizations, provisions their GCP backing stack via `//terraform/modules/<bridge>`, injects `app_env_vars` (**zero patches to application business logic**), and executes automated functional + audit verification probes.

The machine-readable catalog lives at [`conformance/cohort/cohort-catalog.json`](../../conformance/cohort/cohort-catalog.json).

### 4.1 Curated Reference Cohort (`C-01`..`C-10` Core Tier-1 + `C-11`..`C-14` Tier-2, Multi-Backend, Storage CLI & Drain)

| Cohort ID | Upstream GitHub Repository | License | Languages | Real-World Scenario Tested Unmodified on GCP | Bridges Covered |
|---|---|---|---|---|---|
| **C-01** | [`awsdocs/aws-doc-sdk-examples`](https://github.com/awsdocs/aws-doc-sdk-examples) (`scenarios/` & `applications/`) | `Apache-2.0` | Python, TS, Java, C#, Go | Official multi-service SDK scenario apps (Photo Asset Manager, Document Lending, Serverless Messaging) + STS `AssumeRole*` federation across all 5 SDK ecosystems. | `01`, `03`, `05`, `07`, `10`, `11` |
| **C-02** | [`aws-powertools/powertools-lambda-python`](https://github.com/aws-powertools/powertools-lambda-python) (+ `-typescript`, `-java`, `-dotnet` `examples/`) | `MIT-0` / `MIT` | Python, TS, Java, C# | Production Lambda handlers using Powertools **Idempotency** (DynamoDB conditional writes + TTL), **Parameters** (Secrets Mgr & SSM caching), and **BatchProcessing** (SQS, Kinesis & DDB Streams partial failures). | `01`, `03`, `07`, `11`, `12` |
| **C-03** | [`awspring/spring-cloud-aws`](https://github.com/awspring/spring-cloud-aws) (`spring-cloud-aws-samples/`) | `Apache-2.0` | Java (Spring Boot) | Validates framework boot discovery (`GetQueueUrl`, `DescribeTable`, `spring.config.import` from Secrets Mgr & Parameter Store), `@SqsListener` FIFO/Standard, SNS fanout, S3 template, and DynamoDB CrudRepository. | `01`, `03`, `10`, `11` |
| **C-04** | [`aws-samples/sample-bulk-sms-and-scheduling`](https://github.com/aws-samples/sample-bulk-sms-and-scheduling) & [`aws-samples/amazon-s3-endedupe`](https://github.com/aws-samples/amazon-s3-endedupe) | `MIT-0` | Python | End-to-end event-driven pipelines: S3 CSV/image upload → EventBridge S3 notification → Lambda Shim → DynamoDB distributed lock & GSI → SQS fan-out + DLQ + KMS envelope encryption. | `01`, `03`, `05`, `10`, `11`, `12` |
| **C-05** | [`aws-samples/amazon-kinesis-socket-server-sample`](https://github.com/aws-samples/amazon-kinesis-socket-server-sample) | `MIT-0` | Java (KCL v2) | Full **Amazon Kinesis Client Library (KCL)** streaming consumer speaking CBOR `Kinesis_20131202`, coordinating shard leases in DynamoDB, and emitting metrics. | `07`, `01` |
| **C-06** | [`Azure-Samples/azure-ad-workload-identity`](https://github.com/Azure-Samples/azure-ad-workload-identity) | `MIT` | C# / ASP.NET Core | Kubernetes frontend + backend authenticating via **Entra ID OIDC JWTs (`DefaultAzureCredential` → `FEDERATED_PRINCIPAL`)** across Key Vault, Cosmos DB Gateway Mode, Blob Storage, and Service Bus! | `02`, `04`, `09`, `11` |
| **C-07** | [`Azure-Samples/azure-spring-boot-samples`](https://github.com/Azure-Samples/azure-spring-boot-samples) | `MIT` | Java (Spring Cloud Azure) | Comprehensive enterprise Java suite exercising Cosmos DB, Service Bus AMQP 1.0, Event Grid, Event Hubs AMQP, Blob & Queue Storage, Key Vault, and App Configuration. | `02`, `04`, `06`, `08`, `09`, `11` |
| **C-08** | [`Azure-Samples/todo-csharp-cosmos-sql`](https://github.com/Azure-Samples/todo-csharp-cosmos-sql), [`cosmos-db-nosql-nodejs-quickstart`](https://github.com/Azure-Samples/cosmos-db-nosql-nodejs-quickstart), [`cosmos-db-table-python-quickstart`](https://github.com/Azure-Samples/cosmos-db-table-python-quickstart), [`cosmos-db-table-go-quickstart`](https://github.com/Azure-Samples/cosmos-db-table-go-quickstart) | `MIT` | C#, TS/Node, Python, Go | Full-stack web APIs exercising Cosmos DB for NoSQL SQL queries (`ARRAY_CONTAINS`, pagination) and Cosmos/Storage Table OData `$filter` CRUD across 4 languages + Key Vault. | `02`, `11` |
| **C-09** | [`Azure-Samples/azure-app-configuration-sample`](https://github.com/Azure-Samples/azure-app-configuration-sample) | `MIT` | C# / .NET | Dynamic config push-refresh pipeline: App Configuration + Feature Flags → Event Grid topic notification → Service Bus topic/subscription → Key Vault secret resolution. | `04`, `06`, `11` |
| **C-10** | [`Azure-Samples/functions-e2e-http-to-eventhubs`](https://github.com/Azure-Samples/functions-e2e-http-to-eventhubs) & [`Azure-Samples/event-grid-python-public-consume-events`](https://github.com/Azure-Samples/event-grid-python-public-consume-events) | `MIT` | C#, Python | Azure Functions HTTP/EventGrid triggers pushing high-throughput batches into Event Hubs (`EventProcessorClient` + Blob checkpointing) via `azure-functions-shim`. | `06`, `08`, `09`, `12` |

### 4.2 100% Tier-1 Bridge Coverage Verification Matrix

| Bridge | Covered By Cohort Apps | Languages Exercised in Layer 3 |
|---|---|---|
| **01 `aws-dynamodb`** | `C-01`, `C-02`, `C-03`, `C-04`, `C-05` | Python, TS, Java, C#, Go |
| **02 `azure-cosmos-nosql`** | `C-06`, `C-07`, `C-08` | C#, Java, TS, Python, Go |
| **03 `aws-sqs-sns`** | `C-01`, `C-02`, `C-03`, `C-04` | Python, TS, Java, C#, Go |
| **04 `azure-servicebus-queues`** | `C-06`, `C-07`, `C-09` | C#, Java |
| **05 `aws-eventbridge`** | `C-01`, `C-04` | Python, TS, Java, Go |
| **06 `azure-eventgrid`** | `C-07`, `C-09`, `C-10` | C#, Java, Python |
| **07 `aws-kinesis`** | `C-01`, `C-02`, `C-05` | Java, Python, TS, C#, Go |
| **08 `azure-eventhubs`** | `C-07`, `C-10` | C#, Java |
| **09 `azure-blob-storage`** | `C-06`, `C-07`, `C-10` | C#, Java, Python |
| **10 `aws-s3-advanced`** | `C-01`, `C-03`, `C-04` | Python, TS, Java, C#, Go |
| **11 `secrets-config-kms`** | `C-01`, `C-02`, `C-03`, `C-04`, `C-06`, `C-07`, `C-08`, `C-09` | Python, TS, Java, C#, Go |
| **12 `serverless-runtime-shims`** | `C-02`, `C-04`, `C-10` | Python, TS, Java, C# |

### 4.3 What Each Layer 3 Cohort Run Verifies in Live GCP
1. **Stage 1 Zero-Code E2E Probe:** Executes the upstream app's HTTP/event workflows end-to-end on Cloud Run (and `kind` for K8s sidecar specs).
2. **Stage 3 Native Coexistence Readback:** Runs a native Google Cloud SDK verifier script directly against the live Firestore/Spanner tables, GCS buckets, and Pub/Sub topics populated by the unmodified AWS/Azure app—confirming `BILINGUAL_NATIVE` readability!
3. **Cloud Audit Log Assertion:** Queries GCP Cloud Logging API (`cloudaudit.googleapis.com/data_access` + `bridge.audit.v1`) to assert that the test user's federated OIDC identity (`principalSubject`, `X-Goog-Request-Reason`, `x-goog-custom-audit-actor`) was recorded accurately!

---

## 5. CI FinOps & Anti-PR-Storm Architecture ("The Weekly Test Train")

Running live GCP deployments on every `pull_request` event in an open-source repository would expose the project to **PR storms** (100+ concurrent PR pushes from contributors or Dependabot) and **untrusted fork credential risks**. Instead, we implement a **5-Defense FinOps Architecture** that keeps total monthly GCP CI spend under **\$5–\$15/month** with a hard **\$25/month** physical kill-switch:

```mermaid
flowchart LR
    PR["Any PR Commit / Fork PR"] --> FreeCI["Layer 1 + Layer 2 Emulator CI\n(Free GitHub Runner — $0 GCP Spend)"]
    FreeCI -->|"Merge to main"| RepoMain["main Branch"]

    subgraph Train["Weekly Test Train (Sun 03:00 UTC Cron) + Protected Maintainer Canary"]
        DiffGate["1. Dirty-Diff Gate\n(0 bridge changes since\nlast green tag? -> Exit $0!)"]
        EnvLock["2. GitHub Environment Lock\n(Singleton concurrency=1 +\nMaintainer Approval for PR Canary)"]
        SharedInfra["3. Micro-Sized Shared Ephemeral Stack\n• 1x 100-PU Spanner (~$0.03 / 20m)\n• Cloud Run min=0 + kind-in-Runner ($0 GKE!)\n• Bigtable spun up ONLY for 8m stage (~$0.09)"]
        Janitor["4. Triple-Lock Teardown\n• Job always() tf destroy\n• 30m TTL Reaper Cloud Run Job\n• Hard GCP Service Quota Caps"]
        Breaker["5. $25/mo Billing Kill-Switch\n(Budget Alert -> Pub/Sub ->\nDisables WIF Provider & Billing)"]
        DiffGate --> EnvLock --> SharedInfra --> Janitor --> Breaker
    end

    RepoMain --> DiffGate
    FreeCI -.->|"Urgent High-Risk PR Only:\nMaintainer adds 'live-gcp-canary' label"| EnvLock
```

### 5.1 Defense 1: Weekly Test Train + Dirty-Diff Skip (Zero PR-Storm Amplification)

- **Raw Pull Requests NEVER Trigger Live GCP:** Every PR gets fast, deterministic feedback in `< 5 minutes` from **Layer 1 + Layer 2** on free GitHub-hosted runners (`$0.00` GCP cost, zero GCP OIDC credentials exposed to forks).
- **The Weekly Test Train (`cron: '0 3 * * 0'` — Sundays 03:00 UTC):**
  - Aggregates an entire week of merged PRs (whether 1 PR or 200 PRs!) into **one single, bounded 25-minute live GCP verification run** (~4.3 runs/month!).
  - **Dirty-Diff Short-Circuit:** Before authenticating to GCP, the workflow diffs `HEAD` against the `last-green-layer3-train` Git tag across `bridges/`, `sdks/`, `terraform/`, and `conformance/`. If only docs/specs changed that week, the train exits in 2 seconds (**\$0.00**).
  - **Automatic Bisect/Issue Filing on Regression:** Because Layer 2 already catches >98% of functional bugs pre-merge, Layer 3 train failures are rare (typically subtle live-GCP IAM or quota behaviors); on failure, the workflow automatically identifies changed bridges via `paths-filter` and opens a P0 regression issue blocking release tagging.
- **Controlled Emergency Canary (`live-gcp-canary` Label + Protected GitHub Environment):**
  - When a maintainer touches delicate live-IAM/KMS/Spanner code and wants live validation *before* merging, applying the `live-gcp-canary` label routes the job through a **GitHub Protected Environment (`gcp-live-canary`)** configured with:
    1. **Required Reviewers** (only core maintainers can approve execution);
    2. **Global Singleton Concurrency (`concurrency: { group: gcp-live-singleton, cancel-in-progress: false }`)** — at most **1** live GCP stack can exist at any moment globally;
    3. **Path-Targeted Cohort Filtering** — runs *only* the 1–2 cohort apps covering the modified bridge (`~5 minutes`, `< $0.08`).

### 5.2 Defense 2: Ultra-Lean Ephemeral GCP Resource Engineering (`~$0.25 / Train`)

We eliminate every "always-on" hourly minimum trap in GCP:

| Resource Trap | Naive Cost | Our Test-Train Engineering | Cost Per 25-Min Train |
|---|---|---|---|
| **GKE Cluster Control Plane + Nodes** | ~\$75+/mo if left warm, slow 12m spin-up | **Zero GKE Clusters!** Cloud Run topologies deploy to scale-to-zero **Cloud Run (`min_instances=0, max_instances=2`)**; GKE Kubernetes Native Sidecar specs deploy into a local **`kind` cluster inside the free GitHub Actions runner VM**, authenticating out to real GCP services via Workload Identity Federation! | **\$0.00** (within Cloud Run free tier / fractions of a cent) |
| **Cloud Spanner Instance** | \$650/mo for 1 full node | Provision **1 shared `100 Processing Unit` granular instance** (\$0.09/hr) hosting isolated databases for all cohort apps, destroyed immediately after the run. | **~\$0.04** |
| **Cloud Bigtable Cluster** | \$470/mo for 1 node | Provisioned inside a sub-step **only** during the 8-minute `BIGTABLE` profile test window, then destroyed *before* remaining stages continue. | **~\$0.09** |
| **VPC NAT / Load Balancers** | \$18+/mo per forwarding rule | Use **Direct VPC Egress** (private IP only, no Cloud NAT needed via Private Google Access!) and internal Cloud Run URLs without persistent LB forwarding rules. | **\$0.01** |
| **Firestore, Pub/Sub, GCS, Secrets, KMS** | KMS HSM = \$1.00+/key; Data Access logs unbounded | Strictly use **`SOFTWARE` Cloud KMS keys** (reusing 1 persistent CI keyring at \$0.06/mo rather than creating 50 new billable key versions/week!), 1-day GCS lifecycle rules, and short 1-day log retention in the CI project. | **~\$0.05** |
| **Total Estimated Cost** | **\$500–\$1,200+ / mo** | **4.3 Weekly Trains + ~4 Maintainer Canaries / month** | **~\$0.19–\$0.35 / run (~ \$1.50–\$3.50 / month!)** |

### 5.3 Defense 3: Triple-Lock Orphan Prevention & Hard \$25 Billing Circuit Breaker

Even if GitHub Actions experiences a catastrophic outage mid-run while Spanner and Bigtable are provisioned, runaway spend is physically prevented by three independent platform controls in the dedicated `gcp-bridges-ci` sandbox project:

1. **Lock 1 — Workflow `if: always()` Teardown:** Runs `terraform destroy -auto-approve` regardless of test outcome.
2. **Lock 2 — 30-Minute Serverless TTL Reaper (`ci-janitor`):** Every CI resource is tagged with `labels = { ci_ephemeral = "true", expires_epoch = "<now+3600>" }`. A scheduled Cloud Run Job (`cron: "*/30 * * * *"`, free-tier eligible) sweeps the `gcp-bridges-ci` project every 30 minutes and force-deletes any Spanner instance, Bigtable instance, Cloud Run service, Pub/Sub topic/subscription, or GCS staging prefix whose `expires_epoch < now`.
3. **Lock 3 — Hard Consumer Quota Caps + \$25 Automated Billing Kill-Switch:**
   - **GCP Consumer Quota Overrides (`serviceusage.googleapis.com`):** Hard-locks the `gcp-bridges-ci` project to `<= 100` Spanner Processing Units, `<= 1` Bigtable node, `<= 8` Cloud Run vCPUs, and `0` Compute Engine GPUs/VMs—making large resource creation impossible even under a bug.
   - **\$25/Month Cloud Billing Kill-Switch:** A Cloud Billing Budget set to **\$25.00/month** publishes threshold alerts (`50%` Slack/GitHub Issue warning; `100%` hard trip) to a Pub/Sub topic triggering an isolated Cloud Run Function that immediately **disables the GitHub Actions Workload Identity Pool Provider** and detaches billing / disables billable data-plane APIs until a maintainer resets it.

---

## 6. Reference GitHub Actions Workflow Blueprint (`.github/workflows/layer3-test-train.yml`)

```yaml
name: Layer 3 Live-GCP Application Cohort Train

on:
  schedule:
    - cron: "0 3 * * 0" # Weekly Test Train: Sundays 03:00 UTC
  workflow_dispatch:
    inputs:
      bridge_filter:
        description: "Specific bridge ID or 'all'"
        default: "all"
  pull_request_target:
    types: [labeled]    # Only fires when a maintainer applies 'live-gcp-canary'

concurrency:
  group: gcp-layer3-live-singleton # Strictly max 1 live GCP stack globally!
  cancel-in-progress: false        # Never kill mid-destroy!

permissions:
  id-token: write
  contents: read
  issues: write

jobs:
  gate-and-diff:
    if: >
      github.event_name == 'schedule' ||
      github.event_name == 'workflow_dispatch' ||
      (github.event_name == 'pull_request_target' && github.event.label.name == 'live-gcp-canary')
    runs-on: ubuntu-latest
    outputs:
      should_run: ${{ steps.diff.outputs.should_run }}
      cohort_ids: ${{ steps.diff.outputs.cohort_ids }}
    steps:
      - uses: actions/checkout@v4
        with:
          fetch-depth: 0
      - id: diff
        run: ./conformance/scripts/plan-train-matrix.sh # Skips ($0) if 0 code changes since last-green-train!

  live-gcp-cohort:
    needs: gate-and-diff
    if: needs.gate-and-diff.outputs.should_run == 'true'
    runs-on: ubuntu-latest
    environment: gcp-live-train # Enforces Maintainer Reviewer Approval on PR label runs!
    timeout-minutes: 35
    steps:
      - uses: actions/checkout@v4
        # NOTE: For labeled PRs, checks out the exact vetted commit SHA only AFTER maintainer approval
      - uses: google-github-actions/auth@v2
        with:
          workload_identity_provider: ${{ vars.GCP_WIF_PROVIDER }}
          service_account: ${{ vars.GCP_CI_TRAIN_SA }}
      - name: Provision Shared Micro-Stack (100-PU Spanner + Serverless Targets)
        run: make cohort-up COHORT="${{ needs.gate-and-diff.outputs.cohort_ids }}" TTL_SECONDS=2700
      - name: Execute Reference Cohort Apps + Stage 3 Native & Cloud Audit Assertions
        run: make cohort-verify COHORT="${{ needs.gate-and-diff.outputs.cohort_ids }}"
      - name: Guaranteed Teardown (Backed by 30m GCP TTL Reaper)
        if: always()
        run: make cohort-destroy
```

---

## 7. Live-GCP Layer 3 Full E2E Cohort Harness Specification (`F44` — Mandatory Pre-`v0.5.0` Gate)

### 7.1 Explicit Clarification: Opaque-Box E2E Tier 3 vs. Layer 3 Live-GCP

Do not confuse **E2E Tier 3** with **Layer 3 Live-GCP**:

| Dimension | Opaque-Box E2E Tier 3 & Tier 4 (Local) | Layer 3 Live-GCP Cohort Certification (`F44` / `M9`) |
|---|---|---|
| **Harness & Scope** | [`conformance/e2e/suites/tier3_pairwise.py`](../../conformance/e2e/suites/tier3_pairwise.py) (`34` cross-feature pairwise tests) + [`tier4_scenarios.py`](../../conformance/e2e/suites/tier4_scenarios.py) (`14` scenarios) + Tiers 1–2 (`280` tests) = `328` tests | [`conformance/cohort/cohort-catalog.json`](../../conformance/cohort/cohort-catalog.json) (`C-01`..`C-14` covering all `15/15` bridges: Tier-1 + Tier-2, Firestore/Spanner/ephemeral Bigtable profiles, storage CLIs/Parquet, and Cloud Run drain) + live Tier 3/4 E2E probes + Stage 3 native SDK readback + Cloud Audit Logs |
| **Execution Target** | Local Stage 1 Go binaries backed by local emulators & `conformance/mockgcp/` (`$0.00`) | Real provisioned Terraform stacks (`100`-PU Cloud Spanner, Firestore, Pub/Sub, GCS, KMS, `kind` + Cloud Run Distroless containers, ephemeral Bigtable window) in `gcp-migration-bridges-ci` (`us-central1`) |
| **Current Status** | **COMPLETE** (`328/328 PASS` in PR #34 / `M6 Phase 1`) | **COMPLETE (`M9` / `F44`, PRs #50–#63):** `conformance/cohort/{terraform,runner}/`, `Makefile` `cohort-*` targets, `weekly-layer3-train.yml` fixes, and live `cohort_filter=all` certification on `gcp-migration-bridges-ci` implemented and verified. |
| **Release Policy** | Required on every PR / `M6` | At least **1 full 100% green Layer 3 Live-GCP run (`cohort_filter=all`)** is a **hard blocker before tagging `v0.5.0`** (and subsequent GA releases) |

### 7.2 Concrete Engineering Deliverables for `F44` (`M9`)

1. **Ephemeral Live-GCP Terraform Micro-Stack (`conformance/cohort/terraform/`):**
   - Composes `//terraform/modules/*` against project `gcp-migration-bridges-ci` (`us-central1`) using remote GCS backend bucket `gcp-migration-bridges-ci-tfstate` with key prefix `layer3-train/${RUN_ID}` (keeping concurrent/sequential run state isolated while respecting singleton concurrency).
   - Reuses persistent `SOFTWARE` KMS keys in `bridge-ci-persistent-ring` (`bridge-sts-session-aead`, `bridge-cohort-test-key`) and pushes ephemeral release-grade Distroless bridge container images to `us-central1-docker.pkg.dev/${GCP_PROJECT_ID}/bridge-ci-images/<bridge>:<git_sha>` (`3-day` Artifact Registry cleanup policy).
   - Tags every ephemeral resource (Cloud Spanner `100` PU instance, Bigtable `1`-node ephemeral stage cluster, Cloud Run `min_instance_count=0`/`max_instance_count=2` services, Pub/Sub topics/subscriptions, GCS buckets, Firestore test namespaces) with `labels = { ci_ephemeral = "true", expires_epoch = "<unix_epoch_int>", run_id = "<run_id>" }` so [`infra/ci-bootstrap/gcp/janitor/reap.sh`](../../infra/ci-bootstrap/gcp/janitor/reap.sh) can deterministically reap expired orphans.

2. **Cohort Orchestrator & 3-Gate Live Verifier (`conformance/cohort/runner/`):**
   - **`up.py` / `up.sh`:** Validates `GCP_PROJECT_ID`, `GCP_REGION`, and numeric `EXPIRES_EPOCH`; builds and pushes Stage 1 Distroless images (`bridges/Dockerfile.bridge`) for active bridges in `COHORT_IDS`; runs `terraform init` and `terraform apply -auto-approve`; waits for `/healthz/ready` on every deployed Cloud Run bridge service (plus `kind`-in-runner GKE Native Sidecar pods where specified); writes a structured live endpoint manifest JSON (containing service URLs, bearer/WIF wiring, resource IDs, and `RUN_ID`) for downstream verification and teardown.
   - **`verify.py` (3 Mandatory Live Verification Gates):**
     - **Gate A — Stage 1 Zero-Code Live Cohort & E2E Tier 3/4 Probes:** Clones immutable `pinnedCommit` SHA checkouts (`finopsPolicy.requirePinnedCommitSha: true` enforced by `conformance/cohort/runner/` so upstream refactors cannot cause false train failures) of selected `C-01`..`C-14` workloads from [`conformance/cohort/cohort-catalog.json`](../../conformance/cohort/cohort-catalog.json) (`15/15` bridges: 12 Tier-1 + 3 Tier-2, live `FIRESTORE` + `SPANNER` + ephemeral `BIGTABLE` NoSQL profile matrix in `C-12`, live GCS CLI/Parquet dogfooding in `C-13`, and live Cloud Run drain + coexistence in `C-14`), injects unmodified upstream AWS/Azure SDK `app_env_vars` pointing at live deployed bridges, and executes end-to-end application workflows **plus** live targeted opaque-box E2E Tier 3 and Tier 4 checks via [`conformance/e2e/run_e2e.py`](../../conformance/e2e/run_e2e.py).
     - **Gate B — Stage 3 Native GCP Coexistence Readback:** Connects native Google Cloud SDKs directly to the live Firestore databases, Cloud Spanner tables, GCS buckets, and Cloud Pub/Sub subscriptions populated during Gate A, asserting `BILINGUAL_NATIVE` readability, intact native types, and zero opaque-wrapper corruption.
     - **Gate C — Cloud Audit Log & Identity Attribution Assertion:** Queries GCP Cloud Logging (`cloudaudit.googleapis.com/data_access` and structured `bridge.audit.v1` entries) via `ci-train-runner` (`roles/logging.privateLogViewer`) to assert `X-Goog-Request-Reason`, `x-goog-custom-audit-actor`, Spanner `RequestTag`, and `FEDERATED_PRINCIPAL` subject attribution against `bridge-federated-test-pool`.
   - **`destroy.py` / `destroy.sh`:** Runs `terraform destroy -auto-approve` against `layer3-train/${RUN_ID}` regardless of `verify.py` exit status, then queries `gcloud` across Spanner, Bigtable, Cloud Run, Pub/Sub, and GCS to verify zero resources tagged with `labels.ci_ephemeral=true` and `labels.run_id=${RUN_ID}` remain in `gcp-migration-bridges-ci`.

3. **`Makefile` Target Implementation ([`Makefile`](../../Makefile)):**
   - Replace the current `echo` placeholder stubs in `cohort-up`, `cohort-verify`, and `cohort-destroy` with direct invocations of `conformance/cohort/runner/` (`up`, `verify`, `destroy`), keeping `GCP_PROJECT_ID`, `GCP_REGION`, `COHORT_IDS`/`COHORT`, `TTL_SECONDS`, and `EXPIRES_EPOCH` contracts backward-compatible with CI and local sandbox invocations.

4. **Required [`.github/workflows/weekly-layer3-train.yml`](../../.github/workflows/weekly-layer3-train.yml) Workflow Fixes (Identified in Scheduled Run `#46219249375`):**
   1. **Teardown Environment Propagation:** Pass `GCP_PROJECT_ID`, `GCP_REGION`, `COHORT_IDS`, and `RUN_ID` inside the `Guaranteed Ephemeral Stack Teardown` step's `env:` block (missing `GCP_PROJECT_ID` in that separate step caused exit code `2` in run `#46219249375`).
   2. **Numeric Unix Epoch for `EXPIRES_EPOCH`:** Compute numeric epoch seconds (e.g., `EXPIRES_EPOCH=$(( $(date +%s) + 2700 ))`) instead of ISO-8601 `${{ github.run_started_at }}`, because GCP resource labels forbid `:` characters and [`reap.sh`](../../infra/ci-bootstrap/gcp/janitor/reap.sh) evaluates numeric comparison `$2 < now`.
   3. **Runner Toolchains & Full Manual Certification Tagging:** Install/configure `terraform`, `go`, `python`, `gcloud`, Docker Buildx, and `kind` (for K8s sidecar cohorts) inside `live-gcp-cohort`, and advance `last-green-layer3-train` on successful full `workflow_dispatch` certification runs (`inputs.cohort_filter == 'all'`) as well as `schedule` runs.

### 7.3 Mandatory Pre-`v0.5.0` `M9` Certification Exit Criteria

Before cutting the `v0.5.0` release tag, maintainers MUST execute and archive **at least one complete, 100% green full Layer 3 Live-GCP cohort run** (`workflow_dispatch` with `cohort_filter=all` on `gcp-migration-bridges-ci`, spending `<= $0.45`):
- All applicable cohort applications (`C-01`..`C-14` across all `15/15` bridges with `pinnedCommit` SHAs) and live E2E Tier 3 / Tier 4 probes pass Gate A against live Cloud Run / `kind` Distroless bridges (covering `C-11` Tier-2 live, `C-12` Firestore+Spanner+Bigtable profiles, `C-13` storage CLIs/Parquet, and `C-14` rolling drain);
- Stage 3 native GCP readback passes Gate B across Firestore, Spanner, GCS, and Pub/Sub;
- Cloud Audit Logs (`cloudaudit.googleapis.com/data_access` + `bridge.audit.v1`) pass Gate C;
- Verified `cohort-destroy` leaves zero `run_id`-scoped ephemeral resources behind in `gcp-migration-bridges-ci` and advances `last-green-layer3-train`.
