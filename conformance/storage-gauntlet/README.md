# Object Storage Protocol Gauntlet & Ecosystem CLI Dogfooding (`F40`)

Implements Milestone `M8B` Feature `F40` as specified in [`docs/architecture/09-adversarial-battle-testing-and-chaos-gauntlets.md`](../../docs/architecture/09-adversarial-battle-testing-and-chaos-gauntlets.md) (§4).

## Suite Components

| File | Purpose | Target Bridge(s) / Emulator(s) |
|---|---|---|
| `run_storage_gauntlet.py` | Top-level orchestrator invoked by `make test-storage-gauntlet`; builds & boots bridges, verifies emulators (fail-closed when `CI=true`), runs all 4 sub-suites sequentially, guarantees process teardown | `aws-s3-advanced` (`:8090`), `azure-blob-storage` (`:8089`), `aws-dynamodb` (`:8081`) |
| `s3_protocol_suite.py` | Clean-room S3 protocol gauntlet (`ceph/s3-tests` + `versity/versitygw`): edge keys, `ListObjectsV2`, multipart out-of-order/overwrite/sparse parts + `InvalidPart`/`InvalidPartOrder` + `AbortMultipartUpload`, RFC 9110 conditional precedence (`GetObject`/`HeadObject`/`PutObject`/`CopyObject`), and byte ranges (`0-0`, `-256`, `128-`, `416 Content-Range`) | `aws-s3-advanced` (`S3_ENDPOINT`, default `http://127.0.0.1:8090`) |
| `azblob_compose_suite.py` | Clean-room AzBlob gauntlet (`Azure/Azurite`): GCS 32-ary `Compose` trees (`1, 31, 32, 33, 64, 65, 150` blocks) + zero leaked `_bridge_staging/compose/` intermediates, mixed `<Latest>`/`<Uncommitted>`/`<Committed>` + re-staging isolation, `AppendBlob` preconditions + concurrent appends, and full Lease state machine (`acquire`/`renew`/`change`/`release`/`break`) | `azure-blob-storage` (`AZBLOB_ENDPOINT`, default `http://127.0.0.1:8089/e2e`) |
| `run_rclone_torture.sh` | Unmodified `rclone` (`MIT`) cross-bridge sync & `rclone check --download` (`0 differences found`) on a 200-file corpus (0-byte, special names, nested dirs, 25 MiB multipart, custom metadata) across S3 ↔ GCS ↔ AzBlob | `aws-s3-advanced`, `fake-gcs-server`, `azure-blob-storage` |
| `run_terraform_backend_dogfood.sh` | Real `terraform` `backend "s3"` + DynamoDB state-locking dogfood test (`tf-state-dogfood` + `tf-locks-dogfood`): concurrent `terraform apply` contention asserting fast `ConditionalCheckFailedException` lock error, `.tfstate` & `-md5` item verification, and `terraform destroy` | `aws-s3-advanced`, `aws-dynamodb` |
| `THIRD_PARTY_NOTICES.md` | Clean-room license firewall & pinned 40-char upstream commit SHAs | — |

## Usage

### Run the full gauntlet (with emulators running)

```bash
export FIRESTORE_EMULATOR_HOST=127.0.0.1:18080
export STORAGE_EMULATOR_HOST=127.0.0.1:14443
export GCP_PROJECT_ID=demo-project
make test-storage-gauntlet
```

### Run individual sub-suites against already-running bridges

```bash
S3_ENDPOINT=http://127.0.0.1:8090 python3 conformance/storage-gauntlet/s3_protocol_suite.py
AZBLOB_ENDPOINT=http://127.0.0.1:8089/e2e python3 conformance/storage-gauntlet/azblob_compose_suite.py
S3_ENDPOINT=http://127.0.0.1:8090 AZBLOB_ENDPOINT=http://127.0.0.1:8089/e2e STORAGE_EMULATOR_HOST=127.0.0.1:14443 bash conformance/storage-gauntlet/run_rclone_torture.sh
S3_ENDPOINT=http://127.0.0.1:8090 DDB_ENDPOINT=http://127.0.0.1:8081 bash conformance/storage-gauntlet/run_terraform_backend_dogfood.sh
```

## Fail-Closed CI Semantics

- When `CI=true`:
  - `run_storage_gauntlet.py` fails closed (exit `1`) if `STORAGE_EMULATOR_HOST` or `FIRESTORE_EMULATOR_HOST` is unset or unreachable.
  - `run_rclone_torture.sh` fails closed (exit `1`) if `rclone` is missing from `PATH` or `STORAGE_EMULATOR_HOST` is unset.
- When `CI` is unset locally:
  - `run_rclone_torture.sh` falls back to `rclone/rclone` via Docker (`--network host`) if `rclone` is absent and Docker is available, or prints an explicit `[SKIP]` diagnostic if neither is present.
