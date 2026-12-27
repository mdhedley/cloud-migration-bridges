# `github.com/mdhedley/cloud-migration-bridges/sdks/go/awsdynamodb`

> **Maturity: GA** (`v0.5.x`) — `Client` implements `PutItem` (`PutItemWithInput`), `GetItem`, `DeleteItem` (`DeleteItemWithInput`), `UpdateItem`, `Query` / `QueryPage`, `Scan` / `ScanPage`, `ExecuteStatement` (PartiQL), and `TransactWritePuts` (plus DynamoDB `AttributeValue` and key codecs). For `BatchGetItem`, `BatchWriteItem`, or `TransactGetItems`, use `client.NativeFirestore()` (`*firestore.Client`) or the Stage 1 Go `aws-dynamodb` sidecar.

Pure-Go Stage 2 **GA** AWS DynamoDB wrapper around Cloud Firestore (`*firestore.Client` from `cloud.google.com/go/firestore`), importing `bridges/pkg/querycore/ddbcore` directly in Go (`0 µs` overhead, no Wasm runtime required).

- **Repository:** [`https://github.com/mdhedley/cloud-migration-bridges`](https://github.com/mdhedley/cloud-migration-bridges)
- **License:** Apache-2.0 ([`LICENSE`](../../../LICENSE))
- **Maturity / Release Status:** **GA** (`v0.5.2`, requires `github.com/mdhedley/cloud-migration-bridges/sdks/go/core v0.5.2` and `github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore v0.5.2`)

## Capabilities

- `Client` and `NewClient(ctx, Options)` supporting `PutItem` (`PutItemWithInput`), `GetItem`, `DeleteItem` (`DeleteItemWithInput`), `UpdateItem` (`SET`/`REMOVE`/`ADD`/`DELETE`, `if_not_exists`, `list_append`, `+`/`-`, `ConditionExpression`, `ReturnValues`), `Query` / `QueryPage`, `Scan` / `ScanPage`, `ExecuteStatement` (PartiQL `SELECT`/`INSERT`/`UPDATE`/`DELETE`), and atomic `TransactWritePuts` (`TransactPut` with `clientRequestToken` idempotency).
- Server-side Firestore `KeyRange` pushdown (`RangeScanBackend`), pre-filter `Limit` / `LastEvaluatedKey` pagination, supplemental `~x~` string sort-key scans, GSI/LSI sparse shadow indexes (`__idx__<table>__<index>`), `ConsistentRead` GSI rejection, and `BRIDGE_MAX_RESIDUAL_SCAN_DOCS` ceiling enforcement (default `10000`, `"0"` disables).
- All 10 DynamoDB `AttributeValue` constructors (`StringAV`, `NumAV`, `BoolAV`, `NullAV`, `BytesAV`, `ListAV`, `MapAV`, `SSAV`, `NSAV`, `BSAV`) and `ValidateItem` (`MaxDynamoDBItemBytes`).
- Stage 1 key/schema parity via `EncodeDocKeyComponent`, `EncodeOrderedStringKey`, `EncodeELEN`, `ItemToDocumentFields`, and `DocumentFieldsToItem` (`core.BilingualNative` with native `time.Time` preservation on updates, and `core.StrictEnvelope`).
- Typed `BridgeError` sentinels (`ErrValidation`, `ErrConditionalCheckFailed`, `ErrTransactionCanceled`, `ErrIdempotentParameterMismatch`, `ErrDuplicateItem`), `NativeFirestore()` Stage 3 escape hatch, and `core.WithAuditActor` / `Options.BoundAuditActor` (`core.WithBoundAuditActor`) audit propagation.

## Quick Usage

```go
package main

import (
	"context"
	"log"

	"github.com/mdhedley/cloud-migration-bridges/sdks/go/awsdynamodb"
	"github.com/mdhedley/cloud-migration-bridges/sdks/go/core"
)

func main() {
	ctx := core.WithAuditActor(context.Background(), core.AuditActor{
		Actor:  "orders-svc@example.com",
		Reason: "checkout-write",
	})

	client, err := awsdynamodb.NewClient(ctx, awsdynamodb.Options{
		ProjectID: "my-gcp-project",
	})
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	err = client.PutItem(ctx, "orders", awsdynamodb.Item{
		"pk":     awsdynamodb.StringAV("order#100"),
		"amount": awsdynamodb.NumAV("42.50"),
	}, "attribute_not_exists(pk)")
	if err != nil {
		log.Fatal(err)
	}

	// Stage 3 escape hatch: access *firestore.Client directly
	_ = client.NativeFirestore()
}
```

## Installation

### Pre-Tag Local Checkout (Untagged `v0.5.0`)

Because `v0.5.0` is untagged and Go ignores `replace` directives inside dependency `go.mod` files, external consumers using a local checkout must include `awsdynamodb`, `core`, and `bridges/pkg/querycore` in a `go.work` workspace or in their own `go.mod`:

```bash
# Option A: go.work (recommended)
git clone https://github.com/mdhedley/cloud-migration-bridges.git /path/to/cloud-migration-bridges
go work init . \
  /path/to/cloud-migration-bridges/sdks/go/core \
  /path/to/cloud-migration-bridges/bridges/pkg/querycore \
  /path/to/cloud-migration-bridges/sdks/go/awsdynamodb
```

Run `go build ./...` / `go test ./...` directly against `go.work` (avoid `go mod tidy` pre-tag, as it ignores `go.work` and attempts to fetch untagged modules).

```go
// Option B: consumer go.mod
require (
	github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore v0.0.0
	github.com/mdhedley/cloud-migration-bridges/sdks/go/awsdynamodb v0.0.0
	github.com/mdhedley/cloud-migration-bridges/sdks/go/core v0.0.0
)

replace (
	github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore => /path/to/cloud-migration-bridges/bridges/pkg/querycore
	github.com/mdhedley/cloud-migration-bridges/sdks/go/awsdynamodb => /path/to/cloud-migration-bridges/sdks/go/awsdynamodb
	github.com/mdhedley/cloud-migration-bridges/sdks/go/core => /path/to/cloud-migration-bridges/sdks/go/core
)
```

After adding the `require` and `replace` blocks to `go.mod`, run `go mod tidy` to populate `go.sum` and transitive dependencies.

### Post-Tag (`v0.5.0`)

Once `bridges/pkg/querycore/v0.5.0`, `sdks/go/core/v0.5.0`, and `sdks/go/awsdynamodb/v0.5.0` are published (and relative `replace` directives are removed from the tagged `go.mod`):

```bash
go get github.com/mdhedley/cloud-migration-bridges/sdks/go/awsdynamodb@v0.5.0
```

## Build, GoDoc & Test

```bash
cd sdks/go/awsdynamodb
GOWORK=off GOTOOLCHAIN=local go vet ./...
GOWORK=off GOTOOLCHAIN=local go test -race -count=1 ./...
GOWORK=off GOTOOLCHAIN=local go doc .
```

## References

- **Go SDK Workspace:** [`sdks/go/README.md`](../README.md)
- **Service Specification:** [`docs/specs/tier-1/01-aws-dynamodb.md`](../../../docs/specs/tier-1/01-aws-dynamodb.md)
- **Golden Vectors:** [`conformance/vectors/tier-a/aws-dynamodb.golden.json`](../../../conformance/vectors/tier-a/aws-dynamodb.golden.json)
