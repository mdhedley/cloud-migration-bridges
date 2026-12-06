# Go Stage 2 Compatibility SDKs (`sdks/go/`)

Pure-Go (`CGO_ENABLED=0`, Go 1.24+) source-compatible wrapper libraries matching `aws-sdk-go-v2` API client interfaces and Azure `az*` client structs, backed directly by official Google Cloud Go SDKs with typed `.Native()` / `.NativeFirestore()` / `.NativeKMS()` Stage 3 escape hatches and zero sidecar hop.

- **Repository:** [`https://github.com/mdhedley/cloud-migration-bridges`](https://github.com/mdhedley/cloud-migration-bridges)
- **Maintainer:** `mdhedley`
- **License:** Apache-2.0 ([`LICENSE`](../../LICENSE))
- **Release Status:** `v0.5.0` (currently untagged in git; see [Consumer Installation & `go.work` / Tag Release Plan](#consumer-installation--gowork--tag-release-plan))

---

## Tier-A vs. Tier-B & `core` Architecture

`sdks/go/` provides **8 Go modules** (`core` + 7 stateful Tier-A bridge modules) tailored to Go's zero-overhead compilation model:

1. **Pure-Go `core` Foundation ([`core`](core/README.md)):** Pure Go standard library module (zero external dependencies) implementing byte-for-byte parity with Stage 1 `bridges/pkg/bridgecore`: `SchemaMode` (`BILINGUAL_NATIVE` default, `STRICT_ENVELOPE` opt-in), `Stage2SDKConfig` + `Stage2Envelope`, 4-layer audit attribution, salted HMAC-SHA256 `keyHash`, `bridge.audit.v1` structured audit records, bidirectional trace normalization, and `BridgeClient[TNative]` with scoped `context.Context` audit propagation (`core.WithAuditActor(ctx, actor)` / `core.AuditActorFromContext(ctx)` and immutable `client.WithBoundAuditActor(actor)`).
2. **4 Query/Filter Tier-A Bridges (`0 µs` Direct `querycore` Import):** [`awsdynamodb`](awsdynamodb/README.md), [`azcosmos`](azcosmos/README.md), [`awssqssns`](awssqssns/README.md), and [`azservicebus`](azservicebus/README.md) import `github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore` directly as a Go package. Unlike Python, TypeScript, Java, and .NET—which embed `bridge-kernel.wasm` via a Wasm runtime—Go executes the canonical expression, PartiQL, Cosmos SQL, OData, JSON Patch, SNS FilterPolicy, and Service Bus parsers natively in-process with zero serialization or FFI overhead.
3. **3 Streaming & Crypto Tier-A Bridges:** [`azblob`](azblob/README.md), [`s3adv`](s3adv/README.md), and [`secretskms`](secretskms/README.md) depend only on `sdks/go/core` and official Google Cloud Storage, Secret Manager, and Cloud KMS clients.
4. **Tier-B & Tier-2 Services (Direct Stage 1 → Stage 3 Graduation):** Stateless eventing, streaming, serverless runtime shims, and GenAI services evolve directly from Stage 1 runtime bridges to Stage 3 official `cloud.google.com/go/*` SDKs without intermediate wrapper packages. Applications migrating those services can adopt [`sdks/go/core`](core/README.md) directly (`LoadStage2SDKConfigFromEnv`, `NewStage2Envelope`, `BridgeClient[TNative]`, `WithAuditActor`, and `InvokeWithAudit`) to retain Stage 1 configuration parity and audit attribution while calling native GCP clients.

---

## Package Catalog (8 Modules)

| Package | Go Module Path | Source SDK Equivalent | GCP Target Client | `querycore` Import | Docs |
|---|---|---|---|---|---|
| `core` | `github.com/mdhedley/cloud-migration-bridges/sdks/go/core` | Shared Stage 2 foundation | Generic `[TNative any]` (stdlib only) | No | [`core/README.md`](core/README.md) |
| `awsdynamodb` | `github.com/mdhedley/cloud-migration-bridges/sdks/go/awsdynamodb` | AWS SDK Go v2 DynamoDB | `*firestore.Client` (`cloud.google.com/go/firestore`) | Yes (`ddbcore`, `coretypes`) | [`awsdynamodb/README.md`](awsdynamodb/README.md) |
| `awssqssns` | `github.com/mdhedley/cloud-migration-bridges/sdks/go/awssqssns` | AWS SDK Go v2 SQS & SNS | `*pubsub.Client` (`cloud.google.com/go/pubsub/v2`) | Yes (`snscore`, `coretypes`) | [`awssqssns/README.md`](awssqssns/README.md) |
| `azblob` | `github.com/mdhedley/cloud-migration-bridges/sdks/go/azblob` | Azure SDK Go `azblob` | `*storage.Client` (`cloud.google.com/go/storage`) | No | [`azblob/README.md`](azblob/README.md) |
| `azcosmos` | `github.com/mdhedley/cloud-migration-bridges/sdks/go/azcosmos` | Azure SDK Go `azcosmos` & `aztables` | `*firestore.Client` (`cloud.google.com/go/firestore`) | Yes (`cosmoscore`, `coretypes`) | [`azcosmos/README.md`](azcosmos/README.md) |
| `azservicebus` | `github.com/mdhedley/cloud-migration-bridges/sdks/go/azservicebus` | Azure SDK Go `azservicebus` & `azqueue` | `*pubsub.Client` (`cloud.google.com/go/pubsub/v2`) | Yes (`sbcore`) | [`azservicebus/README.md`](azservicebus/README.md) |
| `s3adv` | `github.com/mdhedley/cloud-migration-bridges/sdks/go/s3adv` | AWS SDK Go v2 S3 (checksums, chunked, MPU) | `*storage.Client` (`cloud.google.com/go/storage`) | No | [`s3adv/README.md`](s3adv/README.md) |
| `secretskms` | `github.com/mdhedley/cloud-migration-bridges/sdks/go/secretskms` | AWS Secrets Manager & AWS KMS | `*secretmanager.Client` & `*kms.KeyManagementClient` | No | [`secretskms/README.md`](secretskms/README.md) |

---

## Consumer Installation & `go.work` / Tag Release Plan

### Why `replace` Directives Exist Pre-Tag (and Why `go get @v0.5.0` Waits for Tags)

- **Current repository state:** `v0.5.0` is **currently untagged** (`git tag -l` is empty).
- **Pre-tag `go.mod` layout:** Each bridge `go.mod` currently requires `github.com/mdhedley/cloud-migration-bridges/sdks/go/core v0.0.0` (plus `github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore v0.0.0` for `awsdynamodb`, `awssqssns`, `azcosmos`, and `azservicebus`) with relative `replace` directives (`=> ../core` and `=> ../../../bridges/pkg/querycore`) so monorepo workspace (`sdks/go/go.work`) and standalone (`GOWORK=off`) tests resolve locally without network tag lookups.
- **Why external consumers cannot rely on dependency `replace`s:** Per Go module resolution rules, `replace` directives inside a dependency's `go.mod` are **ignored** when another module imports it. Until module-prefixed tags are published, `go get github.com/mdhedley/cloud-migration-bridges/sdks/go/<pkg>@v0.5.0` cannot resolve `v0.5.0` or `v0.0.0` internal module requires.

### Pre-Tag Local Checkout / Git Clone Installation

Clone the repository locally first:

```bash
git clone https://github.com/mdhedley/cloud-migration-bridges.git /path/to/cloud-migration-bridges
```

#### Option A: `go.work` Workspace (Recommended)

From your application module directory, initialize a `go.work` file pointing to your app and the required local modules:

```bash
# For core-only bridges (azblob, s3adv, secretskms):
go work init . \
  /path/to/cloud-migration-bridges/sdks/go/core \
  /path/to/cloud-migration-bridges/sdks/go/azblob

# For querycore-backed bridges (awsdynamodb, awssqssns, azcosmos, azservicebus):
go work init . \
  /path/to/cloud-migration-bridges/sdks/go/core \
  /path/to/cloud-migration-bridges/bridges/pkg/querycore \
  /path/to/cloud-migration-bridges/sdks/go/awsdynamodb
```

Run `go build ./...` / `go test ./...` directly against `go.work` (do not run `go mod tidy` pre-tag, as `go mod tidy` ignores `go.work` and attempts to fetch untagged modules from GitHub). If you use `sdks/go/core` directly from a fresh consumer module without a Tier-A bridge, run `go get` with `go.work` active for whichever `cloud.google.com/go/*` client your app wraps (for example `go get cloud.google.com/go/storage`) before `go build ./...` / `go test ./...`, since `core/go.mod` has zero external dependencies.

#### Option B: `replace` Directives in Your Consumer `go.mod`

If you do not want a `go.work` file, add `require` (`v0.0.0`) and `replace` directives directly in your application's `go.mod`:

```go
require (
	github.com/mdhedley/cloud-migration-bridges/sdks/go/awsdynamodb v0.0.0
	github.com/mdhedley/cloud-migration-bridges/sdks/go/core v0.0.0
)

replace (
	github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore => /path/to/cloud-migration-bridges/bridges/pkg/querycore
	github.com/mdhedley/cloud-migration-bridges/sdks/go/awsdynamodb => /path/to/cloud-migration-bridges/sdks/go/awsdynamodb
	github.com/mdhedley/cloud-migration-bridges/sdks/go/core => /path/to/cloud-migration-bridges/sdks/go/core
)
```

*(Omit the `bridges/pkg/querycore` `replace` line when using only `core`, `azblob`, `s3adv`, or `secretskms`.)* After adding the `require` and `replace` blocks, run `go mod tidy` to populate `go.sum` and transitive dependencies before running `go build` / `go test`.

### Post-Tag (`v0.5.0`) Release Plan & Install Instructions

Go multi-module repositories require **module-path-prefixed Git tags** (a single repository-root `v0.5.0` tag does not satisfy Go submodule resolution). When cutting the public `v0.5.0` release, maintainers execute this sequence:

1. Publish the leaf dependency tags first:
   - `bridges/pkg/querycore/v0.5.0`
   - `sdks/go/core/v0.5.0`
2. Update the 7 bridge `go.mod` files to `require` `v0.5.0` of `core` (and `querycore` where applicable) and remove the pre-tag relative `replace` directives from the published `go.mod` files (retaining `sdks/go/go.work` for monorepo development).
3. Publish the 7 bridge module tags:
   - `sdks/go/awsdynamodb/v0.5.0`
   - `sdks/go/awssqssns/v0.5.0`
   - `sdks/go/azblob/v0.5.0`
   - `sdks/go/azcosmos/v0.5.0`
   - `sdks/go/azservicebus/v0.5.0`
   - `sdks/go/s3adv/v0.5.0`
   - `sdks/go/secretskms/v0.5.0`

Once those tags are published, consumers install any module directly with zero `go.work` or `replace` entries:

```bash
go get github.com/mdhedley/cloud-migration-bridges/sdks/go/core@v0.5.0
go get github.com/mdhedley/cloud-migration-bridges/sdks/go/awsdynamodb@v0.5.0
```

---

## Build, GoDoc & Test Verification

Because `sdks/go/go.work` manages 9 workspace modules (`../../bridges/pkg/querycore` + 8 modules in `sdks/go/`) with no root `sdks/go/go.mod`, pass explicit module patterns in workspace mode or run `GOWORK=off` per module directory:

```bash
# Workspace mode (all 8 SDK modules)
cd sdks/go
GOTOOLCHAIN=local go vet ./core/... ./awsdynamodb/... ./awssqssns/... ./azblob/... ./azcosmos/... ./azservicebus/... ./s3adv/... ./secretskms/...
GOTOOLCHAIN=local go test -race -count=1 ./core/... ./awsdynamodb/... ./awssqssns/... ./azblob/... ./azcosmos/... ./azservicebus/... ./s3adv/... ./secretskms/...

# View package GoDoc across all 8 modules
for m in core awsdynamodb awssqssns azblob azcosmos azservicebus s3adv secretskms; do
  GOTOOLCHAIN=local go doc "./$m"
done

# Standalone module mode (GOWORK=off, as run in CI)
for m in core awsdynamodb awssqssns azblob azcosmos azservicebus s3adv secretskms; do
  (cd "sdks/go/$m" && GOWORK=off GOTOOLCHAIN=local go vet ./... && GOWORK=off GOTOOLCHAIN=local go test -race -count=1 ./...)
done

# Pure-Go stdlib verification for core (CGO_ENABLED=0)
cd sdks/go/core
GOWORK=off GOTOOLCHAIN=local CGO_ENABLED=0 go vet ./...
GOWORK=off GOTOOLCHAIN=local CGO_ENABLED=0 go test -count=1 ./...
```

---

## Related Documentation

- **Top-Level Stage 2 SDKs:** [`sdks/README.md`](../README.md)
- **Golden Vectors:** [`conformance/vectors/stage2-core.golden.json`](../../conformance/vectors/stage2-core.golden.json)
- **Architecture:** [`docs/architecture/02-three-stage-evolution-model.md`](../../docs/architecture/02-three-stage-evolution-model.md), [`docs/architecture/06-identity-and-audit-architecture.md`](../../docs/architecture/06-identity-and-audit-architecture.md)
