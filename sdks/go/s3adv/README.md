# `github.com/mdhedley/cloud-migration-bridges/sdks/go/s3adv`

> **Maturity: GA** (`v0.5.x`) — `Client` implements full S3 object, bucket tagging, listing, batch delete, range read, and 32-ary multipart upload execution against Google Cloud Storage (`*storage.Client`), with `.Native()` as the Stage 3 escape hatch.

Pure-Go Stage 2 **GA** AWS S3 advanced wrapper around Google Cloud Storage (`*storage.Client` from `cloud.google.com/go/storage`).

- **Repository:** [`https://github.com/mdhedley/cloud-migration-bridges`](https://github.com/mdhedley/cloud-migration-bridges)
- **License:** Apache-2.0 ([`LICENSE`](../../../LICENSE))
- **Maturity / Release Status:** **GA** (`v0.5.x`, pinned to `sdks/go/core v0.5.2`; requires `sdks/go/core` only)

## Capabilities

- `Client` and `NewClient(native, opts...)` supporting:
  - `PutObject` (with `CRC64NVMES3Base64` and GCS custom audit metadata)
  - `GetObject` and `GetObjectRange` (`bytes=start-end`, `bytes=start-`, `bytes=-suffix`)
  - `DeleteObject` (idempotent on `404`) and `DeleteObjects` (batch delete with `Quiet` mode and per-key error reporting)
  - `ListObjectsV2` (filtering `_bridge_staging/`, supporting `Prefix`, `Delimiter`, `MaxKeys`)
  - `GetBucketTagging` (reads GCS bucket labels)
  - Multipart uploads: `CreateMultipartUpload`, `UploadPart`, `CompleteMultipartUpload` (ascending part validation, ETag verification, `>= 5 MiB` non-final part size, 32-ary `ComposerFrom` tree with intermediate cleanup), and `ValidateMultipartParts` (`CompletedPart`, `MinMPUPartSize`).
- S3 checksum and `aws-chunked` stream helpers (`CRC32Base64`, `CRC32CBase64`, `CRC64NVMES3Base64` using `CRC64NVMEPoly`, `StripAWSChunkedEncoding`, `DecodeAWSChunked`).
- `MapError` and typed error sentinels (`ErrNoSuchBucket`, `ErrNoSuchKey`, `ErrNoSuchUpload`, `ErrInvalidPartOrder`, `ErrInvalidPart`, `ErrEntityTooSmall`, `ErrMalformedXML`, `ErrInvalidRange`, `ErrPreconditionFailed`, `ErrSlowDown`, `ErrAccessDenied`).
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

### Tagged Module (`v0.5.x`)

```bash
go get github.com/mdhedley/cloud-migration-bridges/sdks/go/s3adv@v0.5.2
```

### Local Checkout (`go.work` / `replace`)

For local monorepo development without fetching from the Go module proxy, include `s3adv` and `core` in a `go.work` workspace (`s3adv` does **not** require `bridges/pkg/querycore`):

```bash
# Option A: go.work (recommended)
git clone https://github.com/mdhedley/cloud-migration-bridges.git /path/to/cloud-migration-bridges
go work init . \
  /path/to/cloud-migration-bridges/sdks/go/core \
  /path/to/cloud-migration-bridges/sdks/go/s3adv
```

```go
// Option B: consumer go.mod
require (
	github.com/mdhedley/cloud-migration-bridges/sdks/go/core v0.5.2
	github.com/mdhedley/cloud-migration-bridges/sdks/go/s3adv v0.5.2
)

replace (
	github.com/mdhedley/cloud-migration-bridges/sdks/go/core => /path/to/cloud-migration-bridges/sdks/go/core
	github.com/mdhedley/cloud-migration-bridges/sdks/go/s3adv => /path/to/cloud-migration-bridges/sdks/go/s3adv
)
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
