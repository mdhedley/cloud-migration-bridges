# `github.com/mdhedley/cloud-migration-bridges/sdks/go/azblob`

> **Maturity: Preview** — `Client` currently implements `UploadBlockBlob`, `DownloadBlob`, `ListBlobs`, `ValidatePageRange`, `ComposeTree`, and local `LeaseHandle` helpers. `DeleteBlob`, `StageBlock`, and `CommitBlockList` are **not yet wrapped** in Go — use `client.Native()` (`*storage.Client`) or the Stage 1 Go `azure-blob-storage` sidecar for uncovered blob operations.

Pure-Go Stage 2 **preview** Azure Blob Storage wrapper around Google Cloud Storage (`*storage.Client` from `cloud.google.com/go/storage`).

- **Repository:** [`https://github.com/mdhedley/cloud-migration-bridges`](https://github.com/mdhedley/cloud-migration-bridges)
- **License:** Apache-2.0 ([`LICENSE`](../../../LICENSE))
- **Maturity / Release Status:** **Preview** (`v0.5.0`, currently untagged in git; requires `sdks/go/core` only)

## Capabilities

- `Client` and `NewClient(native, opts...)` supporting `UploadBlockBlob`, `DownloadBlob`, `ListBlobs`, `ValidatePageRange` (512-byte alignment), and 32-ary balanced `ComposeTree`.
- Azure-compatible digest helpers (`CRC64NVMEAzureBase64` with `CRC64NVMEPoly`, `MD5Base64`) and local lease tracking (`LeaseHandle`, `NewLeaseHandle`, `Acquire`, `Release`).
- `MapError` and typed error sentinels (`ErrContainerNotFound`, `ErrBlobNotFound`, `ErrInvalidPageRange`, `ErrLeaseConflict`, `ErrAccessDenied`, `ErrServiceBusy`).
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

### Pre-Tag Local Checkout (Untagged `v0.5.0`)

Because `v0.5.0` is untagged and Go ignores `replace` directives inside dependency `go.mod` files, external consumers using a local checkout must include `azblob` and `core` in a `go.work` workspace or in their own `go.mod` (`azblob` does **not** require `bridges/pkg/querycore`):

```bash
# Option A: go.work (recommended)
git clone https://github.com/mdhedley/cloud-migration-bridges.git /path/to/cloud-migration-bridges
go work init . \
  /path/to/cloud-migration-bridges/sdks/go/core \
  /path/to/cloud-migration-bridges/sdks/go/azblob
```

Run `go build ./...` / `go test ./...` directly against `go.work` (avoid `go mod tidy` pre-tag, as it ignores `go.work` and attempts to fetch untagged modules).

```go
// Option B: consumer go.mod
require (
	github.com/mdhedley/cloud-migration-bridges/sdks/go/azblob v0.0.0
	github.com/mdhedley/cloud-migration-bridges/sdks/go/core v0.0.0
)

replace (
	github.com/mdhedley/cloud-migration-bridges/sdks/go/azblob => /path/to/cloud-migration-bridges/sdks/go/azblob
	github.com/mdhedley/cloud-migration-bridges/sdks/go/core => /path/to/cloud-migration-bridges/sdks/go/core
)
```

After adding the `require` and `replace` blocks to `go.mod`, run `go mod tidy` to populate `go.sum` and transitive dependencies.

### Post-Tag (`v0.5.0`)

Once `sdks/go/core/v0.5.0` and `sdks/go/azblob/v0.5.0` are published (and relative `replace` directives are removed from the tagged `go.mod`):

```bash
go get github.com/mdhedley/cloud-migration-bridges/sdks/go/azblob@v0.5.0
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
