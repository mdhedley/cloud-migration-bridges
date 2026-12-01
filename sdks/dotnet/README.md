# C# / .NET Stage 2 Compatibility SDKs (`sdks/dotnet/`)

.NET 8.0+ source-compatible wrapper libraries matching `Azure.*` / `Microsoft.Azure.Cosmos` and `AWSSDK.*` (`IAmazon*` interfaces), backed by `Google.Cloud.*` gRPC SDKs with `.NativeClient` escape hatches and first-class dependency-injection (`IServiceCollection`) extensions.

- **Solution:** `CloudMigrationBridges.sln` (classic Format 12.00 `.sln`, `net8.0`, nullable enabled, warnings as errors)
- **Core Package:** `CloudMigrationBridges.Core` (zero external NuGet dependencies)
- **Bridge Convention:** `CloudMigrationBridges.<Cloud>.<Service>`
- **Scoped Audit Propagation:** Immutable-frame `AsyncLocal<T>` via `using var s = client.WithAuditActor(actor)`, sync/async callback overloads, and immutable `client.ForAuditActor(actor)`

## Build & Test

```bash
cd sdks/dotnet
dotnet test CloudMigrationBridges.sln --configuration Release
```

- **Golden Vectors:** [`conformance/vectors/stage2-core.golden.json`](../../conformance/vectors/stage2-core.golden.json)
- **Architecture:** [`docs/architecture/02-three-stage-evolution-model.md`](../../docs/architecture/02-three-stage-evolution-model.md), [`docs/architecture/06-identity-and-audit-architecture.md`](../../docs/architecture/06-identity-and-audit-architecture.md)
