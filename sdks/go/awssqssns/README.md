# `github.com/mdhedley/cloud-migration-bridges/sdks/go/awssqssns`

Pure-Go Stage 2 source-compatible AWS SQS and SNS wrapper around Cloud Pub/Sub (`*pubsub.Client` from `cloud.google.com/go/pubsub/v2`), importing `bridges/pkg/querycore/snscore` directly in Go (`0 µs` overhead, no Wasm runtime required).

- **Repository:** [`https://github.com/mdhedley/cloud-migration-bridges`](https://github.com/mdhedley/cloud-migration-bridges)
- **License:** Apache-2.0 ([`LICENSE`](../../../LICENSE))
- **Release Status:** `v0.5.0` (currently untagged in git; requires `sdks/go/core` and `bridges/pkg/querycore`)

## Capabilities

- `SQSClient` (`NewSQSClient`) supporting `GetQueueURL`, `SendMessage`, `SendMessageBatch`, `ReceiveMessage`, `DeleteMessage`, `ChangeMessageVisibility`, and `PurgeQueue`, plus `SNSClient` (`NewSNSClient`) supporting `Publish`.
- HMAC-signed receipt handles (`ReceiptCodec`, `NewReceiptCodec`, `ReceiptPayload`) and AWS MD5 digests (`MD5OfMessageBody`, `MD5OfMessageAttributes`, `IsInternalSQSAttribute`, `StripInternalAttributes`).
- SNS FilterPolicy evaluation and Pub/Sub filter compilation (`MatchesFilterPolicy`, `CompilePubSubFilter`, `CompilePubSubFilterWithScope`).
- `BridgeError` / `MapPubSubError` sentinels, embedded `.Native()` (`*pubsub.Client`) Stage 3 escape hatch, and `ForAuditActor` / `WithAuditActor` / `core.WithAuditActor` propagation.

## Quick Usage

```go
package main

import (
	"context"
	"log"

	"github.com/mdhedley/cloud-migration-bridges/sdks/go/awssqssns"
	"github.com/mdhedley/cloud-migration-bridges/sdks/go/core"
)

func main() {
	ctx := core.WithAuditActor(context.Background(), core.AuditActor{
		Actor:  "worker@example.com",
		Reason: "enqueue-job",
	})

	sqs, err := awssqssns.NewSQSClient(ctx, awssqssns.ClientOptions{
		ProjectID: "my-gcp-project",
	})
	if err != nil {
		log.Fatal(err)
	}
	defer sqs.Close()

	queueURL := sqs.GetQueueURL("orders")
	_, err = sqs.SendMessage(ctx, awssqssns.SendMessageInput{
		QueueURL:    queueURL,
		MessageBody: `{"orderId":"100"}`,
	})
	if err != nil {
		log.Fatal(err)
	}

	// Stage 3 escape hatch: access *pubsub.Client directly
	_ = sqs.Native()
}
```

## Installation

### Pre-Tag Local Checkout (Untagged `v0.5.0`)

Because `v0.5.0` is untagged and Go ignores `replace` directives inside dependency `go.mod` files, external consumers using a local checkout must include `awssqssns`, `core`, and `bridges/pkg/querycore` in a `go.work` workspace or in their own `go.mod`:

```bash
# Option A: go.work (recommended)
git clone https://github.com/mdhedley/cloud-migration-bridges.git /path/to/cloud-migration-bridges
go work init . \
  /path/to/cloud-migration-bridges/sdks/go/core \
  /path/to/cloud-migration-bridges/bridges/pkg/querycore \
  /path/to/cloud-migration-bridges/sdks/go/awssqssns
```

Run `go build ./...` / `go test ./...` directly against `go.work` (avoid `go mod tidy` pre-tag, as it ignores `go.work` and attempts to fetch untagged modules).

```go
// Option B: consumer go.mod
require (
	github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore v0.0.0
	github.com/mdhedley/cloud-migration-bridges/sdks/go/awssqssns v0.0.0
	github.com/mdhedley/cloud-migration-bridges/sdks/go/core v0.0.0
)

replace (
	github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore => /path/to/cloud-migration-bridges/bridges/pkg/querycore
	github.com/mdhedley/cloud-migration-bridges/sdks/go/awssqssns => /path/to/cloud-migration-bridges/sdks/go/awssqssns
	github.com/mdhedley/cloud-migration-bridges/sdks/go/core => /path/to/cloud-migration-bridges/sdks/go/core
)
```

After adding the `require` and `replace` blocks to `go.mod`, run `go mod tidy` to populate `go.sum` and transitive dependencies.

### Post-Tag (`v0.5.0`)

Once `bridges/pkg/querycore/v0.5.0`, `sdks/go/core/v0.5.0`, and `sdks/go/awssqssns/v0.5.0` are published (and relative `replace` directives are removed from the tagged `go.mod`):

```bash
go get github.com/mdhedley/cloud-migration-bridges/sdks/go/awssqssns@v0.5.0
```

## Build, GoDoc & Test

```bash
cd sdks/go/awssqssns
GOWORK=off GOTOOLCHAIN=local go vet ./...
GOWORK=off GOTOOLCHAIN=local go test -race -count=1 ./...
GOWORK=off GOTOOLCHAIN=local go doc .
```

## References

- **Go SDK Workspace:** [`sdks/go/README.md`](../README.md)
- **Service Specification:** [`docs/specs/tier-1/03-aws-sqs-sns.md`](../../../docs/specs/tier-1/03-aws-sqs-sns.md)
- **Golden Vectors:** [`conformance/vectors/tier-a/aws-sqs-sns.golden.json`](../../../conformance/vectors/tier-a/aws-sqs-sns.golden.json)
