# `github.com/mdhedley/cloud-migration-bridges/sdks/go/core`

Pure-Go (`CGO_ENABLED=0`), zero-dependency foundation shared by all Stage 2 source-compatible Go SDKs in `sdks/go/`, and usable directly by Tier-B and Tier-2 workloads graduating from Stage 1 runtime bridges to Stage 3 official `cloud.google.com/go/*` SDKs.

- **Repository:** [`https://github.com/mdhedley/cloud-migration-bridges`](https://github.com/mdhedley/cloud-migration-bridges)
- **License:** Apache-2.0 ([`LICENSE`](../../../LICENSE))
- **Release Status:** `v0.5.0` (currently untagged in git; no `replace` directives in `core/go.mod`)

## Architecture & Capabilities

- **Zero External Dependencies:** Uses only the Go 1.24 standard library (`CGO_ENABLED=0`).
- **Stage 1 Parity (`bridges/pkg/bridgecore`):**
  - `SchemaMode` (`BilingualNative` default, `StrictEnvelope` opt-in) via `ParseSchemaMode`, `SchemaModeFromEnv`, and `SchemaModeFromLookup`.
  - 4-layer audit attribution (`AuditActor`, `BuildAuditHeaders`, `FormatWorkforcePrincipal`, `FormatWorkloadPrincipal`, `ComputeKeyHash`, `AuditSchemaVersionV1` `"bridge.audit.v1"`, and automatic `OIDCToken` redaction).
  - Bidirectional trace context normalization (`TraceContext`, `ParseW3CTraceparent`, `FormatW3CTraceparent`).
- **Typed Native Escape Hatch & Tier-B Stage 1 → Stage 3 Support:**
  - `BridgeClient[TNative]` (`NewBridgeClient`, `.Native()`, `.WithBoundAuditActor(actor)`, `.AuditHeaders(...)`).
  - Scoped `context.Context` propagation (`WithAuditActor`, `AuditActorFromContext`, `WithTraceContext`, `TraceContextFromContext`).
  - `Stage2SDKConfig` (`LoadStage2SDKConfigFromEnv`, `LoadStage2SDKConfigFromJSON`, `LoadStage2SDKConfigFromFile`) and `Stage2Envelope[TNative]` (`NewStage2Envelope`, `InvokeWithAudit`) for Tier-B / Tier-2 services adopting official `cloud.google.com/go/*` clients directly.

## Quick Usage

```go
package main

import (
	"context"
	"log"

	"cloud.google.com/go/storage"
	"github.com/mdhedley/cloud-migration-bridges/sdks/go/core"
)

func main() {
	ctx := context.Background()
	gcs, err := storage.NewClient(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer gcs.Close()

	cfg, err := core.LoadStage2SDKConfigFromEnv(nil)
	if err != nil {
		log.Fatal(err)
	}
	env, err := core.NewStage2Envelope(gcs, cfg)
	if err != nil {
		log.Fatal(err)
	}

	reqCtx := core.WithAuditActor(ctx, core.AuditActor{
		Actor:  "alice@example.com",
		Reason: "ticket-1234",
	})
	_, _ = core.InvokeWithAudit(reqCtx, env, "storage.objects.get", "", func(native *storage.Client, hdrs core.AuditHeaders) (struct{}, error) {
		_ = native // Stage 3 escape hatch: use official *storage.Client directly
		_ = hdrs.RequestReason
		return struct{}{}, nil
	})
}
```

## Installation

### Pre-Tag Local Checkout (Untagged `v0.5.0`)

Because `v0.5.0` is not yet tagged in git (`git tag -l` is empty), consumers using a local clone should configure `go.work` or a `replace` directive in their own `go.mod` (`sdks/go/core` has zero internal dependencies):

```bash
# Option A: go.work (recommended)
git clone https://github.com/mdhedley/cloud-migration-bridges.git /path/to/cloud-migration-bridges
go work init . /path/to/cloud-migration-bridges/sdks/go/core
go get cloud.google.com/go/storage # or `go get` for whichever `cloud.google.com/go/*` client your app wraps
```

Because `sdks/go/core/go.mod` is pure stdlib (zero external dependencies), consumers starting from a fresh module must run `go get` with `go.work` active for whichever official `cloud.google.com/go/*` client they wrap (for example `go get cloud.google.com/go/storage` for [Quick Usage](#quick-usage)) before running `go build ./...` / `go test ./...` against `go.work` (avoid `go mod tidy` pre-tag, as it ignores `go.work` and attempts to fetch untagged modules).

```go
// Option B: consumer go.mod
require github.com/mdhedley/cloud-migration-bridges/sdks/go/core v0.0.0

replace github.com/mdhedley/cloud-migration-bridges/sdks/go/core => /path/to/cloud-migration-bridges/sdks/go/core
```

After adding the `require` and `replace` directives to `go.mod`, run `go mod tidy` to populate `go.sum` and transitive dependencies.

### Post-Tag (`v0.5.0`)

Once `sdks/go/core/v0.5.0` is published:

```bash
go get github.com/mdhedley/cloud-migration-bridges/sdks/go/core@v0.5.0
```

## Build, GoDoc & Test

```bash
cd sdks/go/core
GOWORK=off GOTOOLCHAIN=local CGO_ENABLED=0 go vet ./...
GOWORK=off GOTOOLCHAIN=local CGO_ENABLED=0 go test -count=1 ./...
GOWORK=off GOTOOLCHAIN=local go test -race -count=1 ./...
GOWORK=off GOTOOLCHAIN=local go doc .
```

## References

- **Go SDK Workspace:** [`sdks/go/README.md`](../README.md)
- **Golden Vectors:** [`conformance/vectors/stage2-core.golden.json`](../../../conformance/vectors/stage2-core.golden.json)
- **Architecture:** [`docs/architecture/02-three-stage-evolution-model.md`](../../../docs/architecture/02-three-stage-evolution-model.md), [`docs/architecture/06-identity-and-audit-architecture.md`](../../../docs/architecture/06-identity-and-audit-architecture.md)
