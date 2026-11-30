# Differential Query, Expression & Filter Conformance (`F37`)

This directory implements the clean-room query conformance corpus, upstream oracle recording harness, and multi-backend / polyglot parity test runner specified in [`docs/architecture/08-platform-drift-and-production-resilience.md`](../../docs/architecture/08-platform-drift-and-production-resilience.md) (§8).

## Directory Layout

- [`THIRD_PARTY_NOTICES.md`](THIRD_PARTY_NOTICES.md) — SPDX license attributions (`Apache-2.0`, `MIT`) and pinned 40-char commit SHAs.
- [`datasets/torture-seed.v1.json`](datasets/torture-seed.v1.json) — Deterministic 50-record pathological dataset shared across all 7 DSLs.
- [`import_upstream_suites.py`](import_upstream_suites.py) — Clean-room importer enforcing the permissive SPDX license firewall (`Apache-2.0`, `MIT`, `MIT-0`, `BSD-3-Clause`).
- [`generate_synthetic_matrix.py`](generate_synthetic_matrix.py) — Deterministic Function × Type & AST precedence generator producing `>= 1,500` query/filter/mutation inputs across all 7 DSLs.
- [`docker-compose.oracles.yml`](docker-compose.oracles.yml) — Local `$0` upstream reference oracle definitions (`amazon/dynamodb-local`, `azure-cosmos-emulator`, `azurite`, `aws/event-ruler` Java oracle).
- [`record_query_oracle.py`](record_query_oracle.py) — Records expected results and wire error codes strictly from real upstream oracle engines into `conformance/vectors/queries/*.golden.json` (`bridge.query.vector.v1`). **Never uses self-oracle fallbacks.**
- [`run_queries.py`](run_queries.py) — Runs Go golden-vector conformance, 2,000-doc spy read-count tests, `FuzzFilterPushdownSoundness`, Stage 2 Tier-A 5-language parity tests, and (when emulators or `CI=true` are active) fail-closed 4-way (`memory == firestore == spanner == bigtable`) equivalence via `make test-queries`.

## Running

```bash
# Run local query conformance suite (Stage 1 memory + pushdown + fuzz + Stage 2 5-lang parity)
make test-queries

# Run fail-closed 4-way emulator equivalence (requires FIRESTORE/SPANNER/BIGTABLE_EMULATOR_HOST)
NOSQL_REQUIRE_FOUR_WAY_EMULATORS=1 python3 conformance/queries/run_queries.py --require-emulators
```
