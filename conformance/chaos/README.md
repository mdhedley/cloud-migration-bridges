# Conformance Chaos Suite (`F39` — Mini-Jepsen & Lease-Expiry Nemesis)

Standalone Go 1.24 (`GOWORK=off`) adversarial concurrency, linearizability, and lease-expiry chaos suite for `cloud-migration-bridges` (see [`docs/architecture/09-adversarial-battle-testing-and-chaos-gauntlets.md`](../../docs/architecture/09-adversarial-battle-testing-and-chaos-gauntlets.md) §3).

This module is intentionally isolated from `bridges/go.mod` so production Distroless bridge images remain `< 30 MB` without test-only AWS/Azure client dependencies.

## Suites

1. **`history/` (`checker.go`, `checker_test.go`)** — Thread-safe history recorder and verifier enforcing:
   - **I-1 (Conservation of Mass):** `sum(balance_i) == 20000` on every snapshot and final database state, plus exact per-account balance accounting against committed transfers.
   - **I-2 (Constraint Integrity):** `balance_i >= 0` for all accounts on every snapshot and final state.
   - **I-3 (Strict Version Monotonicity):** `+1` version increment per committed write and at most one CAS winner per `(key, version)` / `(key, etag)`.
   - **I-4 (`CancellationReasons` Positional Fidelity):** `len(CancellationReasons) == len(TransactItems)` and index `0 == "ConditionalCheckFailed"` if and only if source balance was insufficient.
   - **M-1 (Zero Silent Message Loss):** `400/400` normal messages committed and `10/10` poison messages (`maxReceiveCount=3`) routed to DLQ exactly once.
   - **M-2 (Per-Group / Per-Session FIFO Ordering):** `(g, s+1)` is never delivered while `(g, s)` is uncommitted, including across abrupt AMQP/TCP socket kills.
   - **M-3 (Zero Zombie Leases):** `gcp_bridge_active_leases == 0` scraped from `/metrics` within `3s` of drain.

2. **`nosql_linearizability_test.go` (Harness A)** — Runs under `go test -race` against **both** Firestore (`FIRESTORE_EMULATOR_HOST`) and Spanner (`SPANNER_EMULATOR_HOST`, bridges compiled with `-tags nosql_multi_backend`) via `aws-dynamodb` and `azure-cosmos-nosql` with `BRIDGE_NOSQL_CHAOS_ABORT_RATE=0.10` and `BRIDGE_NOSQL_CHAOS_UNAVAILABLE_RATE=0.05`:
   - `K=20` accounts (`acct-00`..`acct-19`, initial `balance=1000`, `version=1`, sum `20000`), single-partition and cross-partition.
   - `W=50` goroutines × `1,000` ops (60% `TransactWriteItems` / `TransactionalBatch`, 30% CAS `version = :v` / `If-Match: e`, 10% `TransactGetItems` / batch read snapshot).

3. **`messaging_nemesis_test.go` (Harness B)** — Runs under `go test -race` against Pub/Sub (`PUBSUB_EMULATOR_HOST`) + Firestore (`FIRESTORE_EMULATOR_HOST`) via `aws-sqs-sns` and `azure-servicebus-queues` with compressed chaos timing (`BRIDGE_CHAOS_ENABLE=true`, `BRIDGE_CHAOS_VISIBILITY_MS=1500`, `BRIDGE_CHAOS_RENEW_INTERVAL=400ms`, `BRIDGE_CHAOS_EXTEND_DURATION=1500ms`, `BRIDGE_CHAOS_TOMBSTONE_TTL=10s`):
   - `P=8` producers × `M=400` normal messages across `G=8` FIFO groups/sessions (`seq=1..50`) + `10` poison messages (`maxReceiveCount=3`), `C=16` consumers.
   - `150ms` Nemesis loop exercising **Nemesis-1** (`1495ms..1505ms` expiry-edge ack race), **Nemesis-2** (abrupt AMQP TCP `RST` socket kill while holding `SessionId` lock + 3 unsettled deliveries), **Nemesis-3** (concurrent `ChangeMessageVisibility(0)`/`Abandon` vs `DeleteMessage`/`Complete`), and **Nemesis-4** (`POST /_chaos/modify-ack-fault?streak=2` survival vs `streak=3` `StopReasonRenewalFailed` eviction).

## Running Locally

Unit tests for the history verifier (no Docker emulators required):

```bash
cd conformance/chaos
GOWORK=off go test -race -count=1 ./history/...
```

Full chaos suite against local GCP emulators:

```bash
docker compose -f conformance/emulators/docker-compose.emulators.yml up -d firestore spanner pubsub

export GCP_PROJECT_ID=demo-project
export FIRESTORE_EMULATOR_HOST=127.0.0.1:8080
export SPANNER_EMULATOR_HOST=127.0.0.1:9010
export SPANNER_EMULATOR_HTTP_HOST=127.0.0.1:9020
export PUBSUB_EMULATOR_HOST=127.0.0.1:8085

# Run via Makefile from repo root or directly:
make test-chaos
# or:
cd conformance/chaos && GOWORK=off go test -v -race -count=1 ./...
```

When `CI=true`, missing or unreachable emulator endpoints fail closed immediately (`t.Fatalf`) and never fall back to `memory` mode. Outside CI (`CI != "true"`), live emulator tests `t.Skip` cleanly when emulator environment variables are unset.
