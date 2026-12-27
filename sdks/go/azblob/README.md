# `github.com/mdhedley/cloud-migration-bridges/sdks/go/azblob`

> **Maturity: GA** (`v0.5.x`) — `Client` implements full Azure Blob Storage operations (`UploadBlockBlob`, `DownloadBlob`, `DownloadBlobRange`, `DeleteBlob`, `ListBlobs`, `ListContainers`, `StageBlock`, `CommitBlockList`, `UploadPages`, `SetStandardBlobTier`, `ValidatePageRange`, `ComposeTree`, and `LeaseHandle` lifecycle) against Google Cloud Storage (`*storage.Client`), with `.Native()` as the Stage 3 escape hatch.

Pure-Go Stage 2 **GA** Azure Blob Storage wrapper around Google Cloud Storage (`*storage.Client` from `cloud.google.com/go/storage`).

- **Repository:** [`https://github.com/mdhedley/cloud-migration-bridges`](https://github.com/mdhedley/cloud-migration-bridges)
- **License:** Apache-2.0 ([`LICENSE`](../../../LICENSE))
- **Maturity / Release Status:** **GA** (`v0.5.x`, pinned to `sdks/go/core v0.5.2`; requires `sdks/go/core` only)

## Capabilities

- `Client` and `NewClient(native, opts...)` supporting `UploadBlockBlob`, `DownloadBlob`, `DownloadBlobRange`, `DeleteBlob`, `ListBlobs`, `ListContainers`, `StageBlock`, `CommitBlockList`, `UploadPages`, `SetStandardBlobTier` (`Hot`/`Cool`/`Cold`/`Archive`), `ValidatePageRange` (512-byte alignment), and 32-ary balanced `ComposeTree`.
- Azure-compatible digest helpers (`CRC64NVMEAzureBase64` with `CRC64NVMEPoly`, `MD5Base64`, `ValidateRangeCRC64Length`) and lease tracking (`LeaseHandle`, `NewLeaseHandle`, `AcquireLease`, `Acquire`, `Renew`, `Change`, `Release`).
- `MapError` and typed error sentinels (`ErrContainerNotFound`, `ErrBlobNotFound`, `ErrInvalidPageRange`, `ErrInvalidRangeCRC64`, `ErrInvalidBlockList`, `ErrConditionNotMet`, `ErrBlobAlreadyExists`, `ErrInvalidTier`, `ErrLeaseConflict`, `ErrAccessDenied`, `ErrServiceBusy`).
- `.Native()` (`*storage.Client`) Stage 3 escape hatch and `ForAuditActor` / `core.WithAuditActor` GCS custom audit header injection.

## Quick Usage

```go
package main

import (
	"context"
	"log"

	"cloud.google.com/go/storage"
	"github.com/mdhedley/cloud-migration-bridges/sdks/go/azblob"
	"github.com/mdhedley/cloud-migration-bridges/sdks/go/core"
)

func main() {
	ctx := core.WithAuditActor(context.Background(), core.AuditActor{
		Actor:  "ingest@example.com",
		Reason: "upload-artifact",
	})

	gcs, err := storage.NewClient(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer gcs.Close()

	client, err := azblob.NewClient(gcs)
	if err != nil {
		log.Fatal(err)
	}

	crc64B64, md5B64, err := client.UploadBlockBlob(ctx, "my-container-bucket", "reports/summary.json", []byte(`{"ok":true}`), "application/json")
	if err != nil {
		log.Fatal(err)
	}
	_, _ = crc64B64, md5B64

	// Stage 3 escape hatch: access *storage.Client directly
	_ = client.Native()
}
```

## Installation

### Tagged Module (`v0.5.x`)

```bash
go get github.com/mdhedley/cloud-migration-bridges/sdks/go/azblob@v0.5.2
```

### Local Checkout (`go.work` / `replace`)

For local monorepo development without fetching from the Go module proxy, include `azblob` and `core` in a `go.work` workspace (`azblob` does **not** require `bridges/pkg/querycore`):

```bash
# Option A: go.work (recommended)
git clone https://github.com/mdhedley/cloud-migration-bridges.git /path/to/cloud-migration-bridges
go work init . \
  /path/to/cloud-migration-bridges/sdks/go/core \
  /path/to/cloud-migration-bridges/sdks/go/azblob
```

```go
// Option B: consumer go.mod
require (
	github.com/mdhedley/cloud-migration-bridges/sdks/go/azblob v0.5.2
	github.com/mdhedley/cloud-migration-bridges/sdks/go/core v0.5.2
)

replace (
	github.com/mdhedley/cloud-migration-bridges/sdks/go/azblob => /path/to/cloud-migration-bridges/sdks/go/azblob
	github.com/mdhedley/cloud-migration-bridges/sdks/go/core => /path/to/cloud-migration-bridges/sdks/go/core
)
```

## Build, GoDoc & Test

```bash
cd sdks/go/azblob
GOWORK=off GOTOOLCHAIN=local go vet ./...
GOWORK=off GOTOOLCHAIN=local go test -race -count=1 ./...
GOWORK=off GOTOOLCHAIN=local go doc .
```

## References

- **Go SDK Workspace:** [`sdks/go/README.md`](../README.md)
- **Service Specification:** [`docs/specs/tier-1/09-azure-blob-storage.md`](../../../docs/specs/tier-1/09-azure-blob-storage.md)
- **Golden Vectors:** [`conformance/vectors/tier-a/azure-blob-storage.golden.json`](../../../conformance/vectors/tier-a/azure-blob-storage.golden.json)
