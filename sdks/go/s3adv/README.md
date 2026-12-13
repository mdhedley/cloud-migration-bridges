# `github.com/mdhedley/cloud-migration-bridges/sdks/go/s3adv`

> **Maturity: Preview** — `Client` currently implements **only** `PutObject` and `ValidateMultipartParts` alongside checksum and `aws-chunked` helpers. `GetObject`, `DeleteObject`, `DeleteObjects`, `ListObjectsV2`, `GetBucketTagging`, and multipart upload execution (`CreateMultipartUpload`/`UploadPart`/`CompleteMultipartUpload`) are **not yet wrapped** in Go — use `client.Native()` (`*storage.Client`) or the Stage 1 Go `aws-s3-advanced` sidecar for full S3 object operations.

Pure-Go Stage 2 **preview** AWS S3 advanced checksum, `aws-chunked` decoding, and multipart validation wrapper around Google Cloud Storage (`*storage.Client` from `cloud.google.com/go/storage`).

- **Repository:** [`https://github.com/mdhedley/cloud-migration-bridges`](https://github.com/mdhedley/cloud-migration-bridges)
- **License:** Apache-2.0 ([`LICENSE`](../../../LICENSE))
- **Maturity / Release Status:** **Preview** (`v0.5.0`, currently untagged in git; requires `sdks/go/core` only)

## Capabilities

- `Client` and `NewClient(native, opts...)` supporting `PutObject` (with `CRC64NVMES3Base64` and GCS custom audit metadata) and `ValidateMultipartParts` (`CompletedPart`, `MinMPUPartSize`).
- S3 checksum and `aws-chunked` stream helpers (`CRC32Base64`, `CRC32CBase64`, `CRC64NVMES3Base64` using `CRC64NVMEPoly`, `StripAWSChunkedEncoding`, `DecodeAWSChunked`).
- `MapError` and typed error sentinels (`ErrNoSuchBucket`, `ErrNoSuchKey`, `ErrInvalidPartOrder`, `ErrEntityTooSmall`, `ErrSlowDown`, `ErrAccessDenied`).
- `.Native()` (`*storage.Client`) Stage 3 escape hatch and `ForAuditActor` / `core.WithAuditActor` propagation.

## Quick Usage

```go
package main

import (
	"context"
	"log"

	"cloud.google.com/go/storage"
	"github.com/mdhedley/cloud-migration-bridges/sdks/go/core"
	"github.com/mdhedley/cloud-migration-bridges/sdks/go/s3adv"
)

func main() {
	ctx := core.WithAuditActor(context.Background(), core.AuditActor{
		Actor:  "etl-writer@example.com",
		Reason: "write-parquet",
	})

	gcs, err := storage.NewClient(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer gcs.Close()

	client, err := s3adv.NewClient(gcs)
	if err != nil {
		log.Fatal(err)
	}

	checksumB64, err := client.PutObject(ctx, "my-gcs-bucket", "exports/part-000.bin", []byte("payload"), "application/octet-stream")
	if err != nil {
		log.Fatal(err)
	}
	_ = checksumB64

	// Stage 3 escape hatch: access *storage.Client directly
	_ = client.Native()
}
```

## Installation

### Pre-Tag Local Checkout (Untagged `v0.5.0`)

Because `v0.5.0` is untagged and Go ignores `replace` directives inside dependency `go.mod` files, external consumers using a local checkout must include `s3adv` and `core` in a `go.work` workspace or in their own `go.mod` (`s3adv` does **not** require `bridges/pkg/querycore`):

```bash
# Option A: go.work (recommended)
git clone https://github.com/mdhedley/cloud-migration-bridges.git /path/to/cloud-migration-bridges
go work init . \
  /path/to/cloud-migration-bridges/sdks/go/core \
  /path/to/cloud-migration-bridges/sdks/go/s3adv
```

Run `go build ./...` / `go test ./...` directly against `go.work` (avoid `go mod tidy` pre-tag, as it ignores `go.work` and attempts to fetch untagged modules).

```go
// Option B: consumer go.mod
require (
	github.com/mdhedley/cloud-migration-bridges/sdks/go/core v0.0.0
	github.com/mdhedley/cloud-migration-bridges/sdks/go/s3adv v0.0.0
)

replace (
	github.com/mdhedley/cloud-migration-bridges/sdks/go/core => /path/to/cloud-migration-bridges/sdks/go/core
	github.com/mdhedley/cloud-migration-bridges/sdks/go/s3adv => /path/to/cloud-migration-bridges/sdks/go/s3adv
)
```

After adding the `require` and `replace` blocks to `go.mod`, run `go mod tidy` to populate `go.sum` and transitive dependencies.

### Post-Tag (`v0.5.0`)

Once `sdks/go/core/v0.5.0` and `sdks/go/s3adv/v0.5.0` are published (and relative `replace` directives are removed from the tagged `go.mod`):

```bash
go get github.com/mdhedley/cloud-migration-bridges/sdks/go/s3adv@v0.5.0
```

## Build, GoDoc & Test

```bash
cd sdks/go/s3adv
GOWORK=off GOTOOLCHAIN=local go vet ./...
GOWORK=off GOTOOLCHAIN=local go test -race -count=1 ./...
GOWORK=off GOTOOLCHAIN=local go doc .
```

## References

- **Go SDK Workspace:** [`sdks/go/README.md`](../README.md)
- **Service Specification:** [`docs/specs/tier-1/10-aws-s3-advanced.md`](../../../docs/specs/tier-1/10-aws-s3-advanced.md)
- **Golden Vectors:** [`conformance/vectors/tier-a/aws-s3-advanced.golden.json`](../../../conformance/vectors/tier-a/aws-s3-advanced.golden.json)
