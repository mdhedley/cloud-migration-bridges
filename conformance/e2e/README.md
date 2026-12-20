# Opaque-Box End-to-End (E2E) Conformance Suite

Pure Python 3.12 stdlib opaque-box E2E test suite verifying all 28 roadmap features (`F01`–`F28`) across all 15 bridges (12 Tier-1 + 3 Tier-2), 34 cross-feature pairwise interactions (Tier 3), and 14 real-world multi-feature application scenarios (Tier 4) — **328 tests total**.

## Design Principles

- **Pure Python 3.12 stdlib only**: zero third-party `pip` dependencies and zero internal Go imports. Always invoke with `PYTHONDONTWRITEBYTECODE=1` to keep the tree clean.
- **Strictly opaque-box**: probes live HTTP/1.1, raw AMQP 1.0 TCP, RFC 6455 `AMQPWSB10` WebSocket, binary AWS EventStream, RFC 8949 CBOR, SSE, CLI binaries, Terraform modules, and repository artifacts.
- **Zero mocks in `--tier` execution**: unreachable targets, broken wire headers/checksums, or missing artifacts always report explicit `FAIL` diagnostics (never synthetic passes and never unhandled `ERROR` crashes).
- **Live golden wire parity**: validates exact protocol framing and checksum math against all 39 live cloud wire probes in [aws-live-wire.golden.json](../vectors/golden/aws-live-wire.golden.json) (31 AWS probes) and [azure-live-wire.golden.json](../vectors/golden/azure-live-wire.golden.json) (8 Azure probes).
- **Isolated self-test**: `--self-test` in [selftest.py](selftest.py) runs independently against an ephemeral loopback contract server to validate catalog completeness, golden vectors, wire codecs, static AST call signatures across all 12 Python files, and CLI exit codes.

## Quick Start

```bash
# 1. Verify the harness itself (catalog, 39 golden vectors, wire codecs, loopback, CLI)
PYTHONDONTWRITEBYTECODE=1 python3 conformance/e2e/run_e2e.py --self-test

# 2. List all 328 tests (table or JSON)
PYTHONDONTWRITEBYTECODE=1 python3 conformance/e2e/run_e2e.py --list
PYTHONDONTWRITEBYTECODE=1 python3 conformance/e2e/run_e2e.py --list --list-format json

# 3. Run the entire 328-test suite end-to-end (builds mockgcp + all 15 bridges + tools,
#    manages non-colliding Docker emulators on 18080/18085/14443 if unset, and tears down cleanly)
make test-e2e

# 4. Or run directly against already-running services by tier, feature, or bridge slug
PYTHONDONTWRITEBYTECODE=1 python3 conformance/e2e/run_e2e.py --tier 1 --feature F13 --json-report /tmp/e2e-f13.json
PYTHONDONTWRITEBYTECODE=1 python3 conformance/e2e/run_e2e.py --tier 2 --bridge aws-s3-advanced --timeout 5.0
PYTHONDONTWRITEBYTECODE=1 python3 conformance/e2e/run_e2e.py --tier 3
PYTHONDONTWRITEBYTECODE=1 python3 conformance/e2e/run_e2e.py --tier 4
PYTHONDONTWRITEBYTECODE=1 python3 conformance/e2e/run_e2e.py --tier all --repo-root .
```

Core harness entrypoints: [run_e2e.py](run_e2e.py), [run_full_e2e.py](../scripts/run_full_e2e.py), [framework.py](framework.py), [wire.py](wire.py), [selftest.py](selftest.py), and [suites/__init__.py](suites/__init__.py).

### Required Full-Suite Bridge Runtime Flags & Non-Colliding Emulator Ports

When running all 15 bridges + `mockgcp` simultaneously (via `make test-e2e` / [run_full_e2e.py](../scripts/run_full_e2e.py) or manually):

- **Non-colliding emulator ports**: `serverless-runtime-shims` binds `:8080` and `aws-eventbridge` binds `:8085`, so emulators **must not** bind `:8080` or `:8085` (or `:8080`–`:8099`). Use `FIRESTORE_EMULATOR_HOST=127.0.0.1:18080`, `PUBSUB_EMULATOR_HOST=127.0.0.1:18085`, and `STORAGE_EMULATOR_HOST=127.0.0.1:14443` (with `CI=true` failing closed if any emulator is unset or unreachable).
- **Cross-bridge environment flags**:
  - `AUTH_MODE=WORKLOAD_PASSTHROUGH`
  - `AUTO_PROVISION_DEV=false` *(required by `E2E-T2-F04-*`, `E2E-T3-05`, `E2E-T4-03`)*
  - `BRIDGE_SEMANTIC_MODE=strict`
  - `ENABLE_PAGEBLOB_PROFILE=true` *(enables Azure PageBlob profile on `azure-blob-storage`)*
  - `BRIDGE_SEED_E2E_TOPOLOGY=true` *(seeds `alice@corp.com` and E2E fixtures when `AUTO_PROVISION_DEV=false`)*
  - `OIDC_JWKS_URI=http://127.0.0.1:8094/jwks.json` *(RS256 OIDC verification against `identity-cognito-entra`)*
  - `BRIDGE_E2E_TEST_JWT_SECRET=e2e-test-hmac-secret-0123456789abcdef` *(enables loopback HS256 test JWT assertions in `-tags e2etest` builds alongside `OIDC_JWKS_URI`)*
  - `AZURE_STORAGE_ACCOUNT=e2e`
  - `MOCKGCP_ENDPOINT=http://127.0.0.1:8099`

## Canonical Ports & Environment Overrides

Default host is `127.0.0.1` (override with `E2E_TARGET_HOST`; supports IPv4, hostnames, and IPv6 such as `::1`). Individual service URLs can be overridden on the CLI via standard cloud SDK environment variables below, or programmatically via `TargetConfig(overrides=..., tcp_overrides=...)`:

| Target Slug | Default Port | Environment Override(s) |
| :--- | :---: | :--- |
| `serverless-runtime-shims` | `8080` | `SERVERLESS_SHIM_ENDPOINT` |
| `serverless-lambda-runtime` | `9001` | `LAMBDA_RUNTIME_ENDPOINT` |
| `aws-dynamodb` | `8081` | `AWS_ENDPOINT_URL_DYNAMODB`, `AWS_ENDPOINT_URL_DYNAMODB_STREAMS` |
| `azure-cosmos-nosql` | `8082` | `COSMOS_ENDPOINT`, `AZURE_TABLE_ENDPOINT` |
| `aws-sqs-sns` | `8083` | `AWS_ENDPOINT_URL_SQS`, `AWS_ENDPOINT_URL_SNS` |
| `azure-servicebus-queues` | `8084` / AMQP `5672` | `AZURE_SERVICEBUS_ENDPOINT`, `AZURE_STORAGE_QUEUE_ENDPOINT`, `AZURE_SERVICEBUS_AMQP_ADDR` |
| `aws-eventbridge` | `8085` | `AWS_ENDPOINT_URL_EVENTBRIDGE` |
| `azure-eventgrid` | `8086` | `AZURE_EVENTGRID_ENDPOINT` |
| `aws-kinesis` | `8087` | `AWS_ENDPOINT_URL_KINESIS`, `AWS_ENDPOINT_URL_CLOUDWATCH` |
| `azure-eventhubs` | `8088` / AMQP `5673` | `AZURE_EVENTHUBS_ENDPOINT`, `AZURE_EVENTHUBS_AMQP_ADDR` |
| `azure-blob-storage` | `8089` | `AZURE_STORAGE_BLOB_ENDPOINT` |
| `aws-s3-advanced` | `8090` | `AWS_ENDPOINT_URL_S3` |
| `secrets-config-kms` | `8091` | `AWS_ENDPOINT_URL_SECRETS_MANAGER`, `AWS_ENDPOINT_URL_SSM`, `AWS_ENDPOINT_URL_KMS`, `AZURE_KEYVAULT_URL`, `AZURE_APPCONFIG_ENDPOINT` |
| `genai-bedrock-aoai` | `8092` | `AWS_ENDPOINT_URL_BEDROCK_RUNTIME`, `AZURE_OPENAI_ENDPOINT` |
| `workflows-stepfunctions` | `8093` | `AWS_ENDPOINT_URL_SFN` |
| `identity-cognito-entra` | `8094` | `AWS_ENDPOINT_URL_COGNITO_IDENTITY_PROVIDER` |
| `bridgecore` | `8081` | `BRIDGECORE_ENDPOINT`, `AWS_ENDPOINT_URL_DYNAMODB` |
| `mockgcp` | `8099` | `MOCKGCP_ENDPOINT` |
| `firestore-emulator` | `8080` | `FIRESTORE_EMULATOR_HOST` |
| `spanner-emulator` | `9020` | `SPANNER_EMULATOR_HTTP_HOST`, `SPANNER_EMULATOR_HOST` |
| `pubsub-emulator` | `8085` | `PUBSUB_EMULATOR_HOST` |
| `gcs-emulator` | `4443` | `STORAGE_EMULATOR_HOST` |

Resource & identity test fixtures can also be customized via `E2E_AUTH_MODE`, `E2E_DDB_TABLE`, `E2E_COSMOS_DB`, `E2E_COSMOS_COLL`, `E2E_AZURE_ACCOUNT`, `E2E_AZURE_BLOB_CONTAINER`, `E2E_S3_BUCKET`, `E2E_SQS_QUEUE`, `E2E_SB_QUEUE`, `E2E_KINESIS_STREAM`, `E2E_EVENTHUB_NAME`, `E2E_KMS_KEY_ID`, `E2E_SECRET_ID`, `BRIDGE_COMPASS_BIN`, and `BRIDGE_ASL_TRANSPILER_BIN`.

## Tiers 1–4 Coverage Matrix (328 Tests)

| Suite Module | Features / Scope | Tier 1 | Tier 2 | Tier 3 | Tier 4 | Total |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: |
| [suites/wave0_foundation.py](suites/wave0_foundation.py) | `F01`–`F12` (`bridgecore`, 5-lang SDKs, Terraform `_shared`, emulators, `bridge-compass`, manifests) | 60 | 60 | 0 | 0 | 120 |
| [suites/wave1_nosql_queues.py](suites/wave1_nosql_queues.py) | `F13`–`F16` (`aws-dynamodb`, `azure-cosmos-nosql`, `aws-sqs-sns`, `azure-servicebus-queues`) | 20 | 20 | 0 | 0 | 40 |
| [suites/wave2_storage_sec.py](suites/wave2_storage_sec.py) | `F17`–`F19` (`azure-blob-storage`, `aws-s3-advanced`, `secrets-config-kms`) | 15 | 15 | 0 | 0 | 30 |
| [suites/wave3_events_shims.py](suites/wave3_events_shims.py) | `F20`–`F24` (`aws-eventbridge`, `azure-eventgrid`, `aws-kinesis`, `azure-eventhubs`, `serverless-runtime-shims`) | 25 | 25 | 0 | 0 | 50 |
| [suites/wave4_ga_tier2.py](suites/wave4_ga_tier2.py) | `F25`–`F28` (benchmarks, distroless/SLSA/cosign/SBOM, portal/playbooks, Tier-2 bridges) | 20 | 20 | 0 | 0 | 40 |
| [suites/tier3_pairwise.py](suites/tier3_pairwise.py) | `E2E-T3-01`..`E2E-T3-34` cross-feature & cross-bridge pairwise integration | 0 | 0 | 34 | 0 | 34 |
| [suites/tier4_scenarios.py](suites/tier4_scenarios.py) | `E2E-T4-01`..`E2E-T4-10` ([cohort-catalog.json](../cohort/cohort-catalog.json) `C-01`..`C-10`) + `E2E-T4-11`..`E2E-T4-14` Wave 4 scenarios | 0 | 0 | 0 | 14 | 14 |
| **Total** | **`F01`–`F28` + Pairwise + Cohort & Wave 4 Scenarios** | **140** | **140** | **34** | **14** | **328** |

## Exit Codes & JSON Report Schema (`e2e.report.v1`)

| Exit Code | Meaning |
| :---: | :--- |
| `0` | All selected tests passed, or `--list` matched `>= 1` test |
| `1` | One or more tests reported `FAIL` or `ERROR` |
| `2` | Invalid CLI arguments (e.g., invalid `--tier`, non-positive/NaN `--timeout`) or `0` tests matched |

When `--json-report <path>` is passed, the runner writes a structured `e2e.report.v1` JSON document:

```json
{
  "schemaVersion": "e2e.report.v1",
  "mode": "e2e",
  "timestampUtc": "2026-11-27T22:00:00Z",
  "repoRoot": "/path/to/cloud-migration-bridges",
  "summary": {
    "total": 328,
    "passed": 328,
    "failed": 0,
    "errored": 0,
    "duration_ms": 12450.5,
    "by_tier": {},
    "by_feature": {}
  },
  "results": [
    {
      "id": "E2E-T1-F13-01",
      "tier": 1,
      "feature": "F13",
      "bridge": "aws-dynamodb",
      "name": "DynamoDB PutItem/GetItem JSON 1.0 & golden parity",
      "status": "PASS",
      "duration_ms": 14.2,
      "message": "",
      "detail": ""
    }
  ]
}
```

## Architecture & CI References

- Identity & Audit Architecture: [06-identity-and-audit-architecture.md](../../docs/architecture/06-identity-and-audit-architecture.md)
- Testing Strategy & Cost Governance: [07-testing-strategy-and-cost-governance.md](../../docs/architecture/07-testing-strategy-and-cost-governance.md)
- Compatibility Manifest Schema: [manifests/schema.json](../../manifests/schema.json)
- PR CI Workflow: [pr-layer1-layer2.yml](../../.github/workflows/pr-layer1-layer2.yml)
