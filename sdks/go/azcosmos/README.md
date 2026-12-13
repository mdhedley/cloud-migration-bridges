# `github.com/mdhedley/cloud-migration-bridges/sdks/go/azcosmos`

Pure-Go Stage 2 source-compatible Azure Cosmos DB NoSQL and Azure Table Storage wrapper around Cloud Firestore (`*firestore.Client` from `cloud.google.com/go/firestore`), importing `bridges/pkg/querycore/cosmoscore` directly in Go (`0 µs` overhead, no Wasm runtime required).

- **Repository:** [`https://github.com/mdhedley/cloud-migration-bridges`](https://github.com/mdhedley/cloud-migration-bridges)
- **License:** Apache-2.0 ([`LICENSE`](../../../LICENSE))
- **Release Status:** `v0.5.0` (currently untagged in git; requires `sdks/go/core` and `bridges/pkg/querycore`)

## Capabilities

- `Client` (`NewClient`), `DatabaseClient`, `ContainerClient` (`CreateItem`, `UpsertItem`, `ReadItem`, `ReplaceItem`, `PatchItem`, `DeleteItem`, `QueryItems`, `ExecuteTransactionalBatch`), and `TableClient` (`CreateEntity`, `GetEntity`, `SubmitTransaction`; note `QueryEntities` is not yet wrapped on `TableClient` — use `NativeFirestore()` or the Stage 1 sidecar).
- Cosmos SQL query execution and JSON Patch (`ExecuteCosmosSQL`, `ApplyPatch`, `PatchOp`).
- 2 MiB Cosmos / >1 MiB Firestore overflow chunking (`OverflowMode`: `OverflowAutoChunk`, `OverflowReject413`, `EncodeCosmosDocumentWithOverflow`, `DocumentFieldsToCosmosItemWithFetcher`), TTL expiry (`IsDocExpired`), and key/ETag helpers (`CosmosDocID`, `TableDocID`, `FormatCosmosETag`, `ParseCosmosETag`, `FormatAzureTableETag`).
- `BridgeError` / `BatchFailedError` sentinels, `NativeFirestore()` Stage 3 escape hatch, and `ForAuditActor` / `WithAuditActor` / `core.WithAuditActor` propagation.

## Quick Usage

```go
package main

import (
	"context"
	"log"

	"github.com/mdhedley/cloud-migration-bridges/sdks/go/azcosmos"
	"github.com/mdhedley/cloud-migration-bridges/sdks/go/core"
)

func main() {
	ctx := core.WithAuditActor(context.Background(), core.AuditActor{
		Actor:  "catalog-svc@example.com",
		Reason: "upsert-product",
	})

	client, err := azcosmos.NewClient(ctx, azcosmos.ClientOptions{
		ProjectID: "my-gcp-project",
	})
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	container := client.Database("appdb").Container("products")
	_, err = container.CreateItem(ctx, "electronics", map[string]any{
		"id":       "sku-42",
		"category": "electronics",
		"price":    99.95,
	})
	if err != nil {
		log.Fatal(err)
	}

	// Stage 3 escape hatch: access *firestore.Client directly
	_ = client.NativeFirestore()
}
```

## Installation

### Pre-Tag Local Checkout (Untagged `v0.5.0`)

Because `v0.5.0` is untagged and Go ignores `replace` directives inside dependency `go.mod` files, external consumers using a local checkout must include `azcosmos`, `core`, and `bridges/pkg/querycore` in a `go.work` workspace or in their own `go.mod`:

```bash
# Option A: go.work (recommended)
git clone https://github.com/mdhedley/cloud-migration-bridges.git /path/to/cloud-migration-bridges
go work init . \
  /path/to/cloud-migration-bridges/sdks/go/core \
  /path/to/cloud-migration-bridges/bridges/pkg/querycore \
  /path/to/cloud-migration-bridges/sdks/go/azcosmos
```

Run `go build ./...` / `go test ./...` directly against `go.work` (avoid `go mod tidy` pre-tag, as it ignores `go.work` and attempts to fetch untagged modules).

```go
// Option B: consumer go.mod
require (
	github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore v0.0.0
	github.com/mdhedley/cloud-migration-bridges/sdks/go/azcosmos v0.0.0
	github.com/mdhedley/cloud-migration-bridges/sdks/go/core v0.0.0
)

replace (
	github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore => /path/to/cloud-migration-bridges/bridges/pkg/querycore
	github.com/mdhedley/cloud-migration-bridges/sdks/go/azcosmos => /path/to/cloud-migration-bridges/sdks/go/azcosmos
	github.com/mdhedley/cloud-migration-bridges/sdks/go/core => /path/to/cloud-migration-bridges/sdks/go/core
)
```

After adding the `require` and `replace` blocks to `go.mod`, run `go mod tidy` to populate `go.sum` and transitive dependencies.

### Post-Tag (`v0.5.0`)

Once `bridges/pkg/querycore/v0.5.0`, `sdks/go/core/v0.5.0`, and `sdks/go/azcosmos/v0.5.0` are published (and relative `replace` directives are removed from the tagged `go.mod`):

```bash
go get github.com/mdhedley/cloud-migration-bridges/sdks/go/azcosmos@v0.5.0
```

## Build, GoDoc & Test

```bash
cd sdks/go/azcosmos
GOWORK=off GOTOOLCHAIN=local go vet ./...
GOWORK=off GOTOOLCHAIN=local go test -race -count=1 ./...
GOWORK=off GOTOOLCHAIN=local go doc .
```

## References

- **Go SDK Workspace:** [`sdks/go/README.md`](../README.md)
- **Service Specification:** [`docs/specs/tier-1/02-azure-cosmos-nosql.md`](../../../docs/specs/tier-1/02-azure-cosmos-nosql.md)
- **Golden Vectors:** [`conformance/vectors/tier-a/azure-cosmos-nosql.golden.json`](../../../conformance/vectors/tier-a/azure-cosmos-nosql.golden.json)
