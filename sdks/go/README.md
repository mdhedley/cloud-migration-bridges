# Go Stage 2 Compatibility SDKs (`sdks/go/`)

Go 1.24+ pure-Go (`CGO_ENABLED=0`) source-compatible wrapper libraries matching `aws-sdk-go-v2` API client interfaces and `az*` client structs, exposing typed `.Native()` escape hatches with zero sidecar hop.

- **Workspace:** `go.work` (`go 1.24.0`, independent from `bridges/go.work`)
- **Core Module:** `github.com/mdhedley/cloud-migration-bridges/sdks/go/core` (pure Go stdlib, `Stage2SDKConfig`/`Stage2Envelope`); Go query/filter Tier-A bridges import `bridges/pkg/querycore` natively at `0 µs` overhead
- **Bridge Convention:** `github.com/mdhedley/cloud-migration-bridges/sdks/go/<bridge>` (8 modules total: `core` + 7 Tier-A bridges)
- **Scoped Audit Propagation:** `context.Context` via `core.WithAuditActor(ctx, actor)` / `core.AuditActorFromContext(ctx)` and immutable `client.WithBoundAuditActor(actor)`

## Build & Test

```bash
# Workspace mode
cd sdks/go
GOTOOLCHAIN=local go vet ./core/...
GOTOOLCHAIN=local go test -race -count=1 ./core/...

# Standalone module mode (pure Go, CGO_ENABLED=0)
cd sdks/go/core
GOWORK=off GOTOOLCHAIN=local CGO_ENABLED=0 go vet ./...
GOWORK=off GOTOOLCHAIN=local CGO_ENABLED=0 go test -count=1 ./...
GOWORK=off GOTOOLCHAIN=local go test -race -count=1 ./...
```

- **Golden Vectors:** [`conformance/vectors/stage2-core.golden.json`](../../conformance/vectors/stage2-core.golden.json)
- **Architecture:** [`docs/architecture/02-three-stage-evolution-model.md`](../../docs/architecture/02-three-stage-evolution-model.md), [`docs/architecture/06-identity-and-audit-architecture.md`](../../docs/architecture/06-identity-and-audit-architecture.md)
