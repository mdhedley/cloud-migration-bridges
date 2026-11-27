# Go Stage 2 Compatibility SDKs (`sdks/go/`)

Go 1.23+ source-compatible wrapper libraries matching `aws-sdk-go-v2` API client interfaces and `az*` client structs, directly sharing the in-process codec and AST packages from `bridges/pkg/bridgecore` without a sidecar hop and exposing `.Native()` accessors.

- **Module Convention:** `github.com/mdhedley/gcp-migration-bridges/sdks/go/<bridge>`
- **Architecture:** See [`docs/architecture/02-three-stage-evolution-model.md`](../../docs/architecture/02-three-stage-evolution-model.md).
