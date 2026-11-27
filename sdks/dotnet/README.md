# C# / .NET Stage 2 Compatibility SDKs (`sdks/dotnet/`)

.NET 8.0+ source-compatible wrapper libraries matching `Azure.*` / `Microsoft.Azure.Cosmos` and `AWSSDK.*` (`IAmazon*` interfaces), backed by `Google.Cloud.*` gRPC SDKs with `.NativeClient` escape hatches and first-class dependency-injection (`IServiceCollection`) extensions.

- **NuGet Convention:** `GcpMigrationBridges.<Cloud>.<Service>`
- **Architecture:** See [`docs/architecture/02-three-stage-evolution-model.md`](../../docs/architecture/02-three-stage-evolution-model.md).
