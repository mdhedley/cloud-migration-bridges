# TypeScript / Node.js Stage 2 Compatibility SDKs (`sdks/typescript/`)

Node.js 20+ / TypeScript 5+ strict ESM source-compatible wrapper libraries matching `@aws-sdk/client-*` (Command pattern) and `@azure/*` client interfaces, backed by official `@google-cloud/*` gRPC SDKs with `.native` escape hatches.

- **Workspace Manager:** `pnpm` (`pnpm-workspace.yaml` + `pnpm-lock.yaml`)
- **Core Package:** `@cloud-migration-bridges/core` (zero runtime dependencies, strict `NodeNext` ESM)
- **Bridge Convention:** `@cloud-migration-bridges/<bridge>`
- **Scoped Audit Propagation:** `AsyncLocalStorage.run(...)` via `client.withAuditActor(actor, fn)` and immutable `client.forAuditActor(actor)`

## Build, Typecheck & Test

```bash
cd sdks/typescript
pnpm install --frozen-lockfile
pnpm run build
pnpm run typecheck
pnpm test
```

- **Golden Vectors:** [`conformance/vectors/stage2-core.golden.json`](../../conformance/vectors/stage2-core.golden.json)
- **Architecture:** [`docs/architecture/02-three-stage-evolution-model.md`](../../docs/architecture/02-three-stage-evolution-model.md), [`docs/architecture/06-identity-and-audit-architecture.md`](../../docs/architecture/06-identity-and-audit-architecture.md)
