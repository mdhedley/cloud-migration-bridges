# C# / .NET Stage 2 Compatibility SDKs (`sdks/dotnet/`)

.NET 8.0+ source-compatible wrapper libraries matching `Azure.*` / `Microsoft.Azure.Cosmos` and `AWSSDK.*` (`IAmazon*` interfaces), backed by `Google.Cloud.*` gRPC SDKs with `.NativeClient` escape hatches and first-class dependency-injection (`IServiceCollection`) extensions.

- **Solution:** `CloudMigrationBridges.sln` (classic Format 12.00 `.sln`, `net8.0`, nullable enabled, warnings as errors)
- **Core Package:** `CloudMigrationBridges.Core` (`Wasmtime 50.0.1` WASI reactor host embedding `bridge-kernel.wasm`, `batchcodec`, `SchemaMode`, 4-layer audit attribution, and `BridgeClient<T>`)
- **Bridge Convention:** `CloudMigrationBridges.<Cloud>.<Service>`
- **Scoped Audit Propagation:** Immutable-frame `AsyncLocal<T>` via `using var s = client.WithAuditActor(actor)`, sync/async callback overloads, and immutable `client.ForAuditActor(actor)`

## Wasm Query Kernel Host & Alpine `linux-musl` Compatibility

`CloudMigrationBridges.Core` embeds `bridge-kernel.wasm` (`CloudMigrationBridges.Core.bridge-kernel.wasm`, with `BRIDGE_KERNEL_WASM_PATH` and in-repo `sdks/wasm/bridge-kernel.wasm` fallbacks) and runs it inside a bounded `KernelPool` (`min(ProcessorCount, 8)` WASI reactor instances initialized once via `_initialize()` with `GOGC=200` and `GOMEMLIMIT=64MiB`) over a 1-crossing 64 KiB scratch buffer + `batchcodec` binary framing protocol.

- **Cranelift `.cwasm` Cache:** Precompiled AOT modules are cached at `${BRIDGE_WASM_CACHE_DIR:-$TMPDIR}/cloud-bridges-kernel-<sha256>-<arch>.cwasm` (with graceful fallback if the directory is not writable).
- **Residual Scan Ceiling:** `BRIDGE_MAX_RESIDUAL_SCAN_DOCS` defaults to `10000` (`"0"` disables the limit); exceeding the ceiling throws a strict `400` error (`errorOrigin: "bridge-semantic-strict"`).
- **Alpine `linux-musl` Incompatibility (glibc Required):** The `Wasmtime` `50.0.1` NuGet package ships native `libwasmtime` assets only for `linux-x64`, `linux-arm64`, `osx-x64`, `osx-arm64`, `win-x64`, and `win-arm64` — **it does not include `linux-musl-x64` or `linux-musl-arm64` RIDs**. Running on Alpine Linux (`linux-musl`) is unsupported and raises an actionable `PlatformNotSupportedException` explaining the `glibc` requirement. Use a `glibc`-based container image (such as Debian, Ubuntu, or `mcr.microsoft.com/dotnet/aspnet:8.0`) in production.

## Build & Test

```bash
cd sdks/dotnet
dotnet test CloudMigrationBridges.sln --configuration Release
```

- **Golden Vectors:** [`conformance/vectors/stage2-core.golden.json`](../../conformance/vectors/stage2-core.golden.json)
- **Architecture:** [`docs/architecture/02-three-stage-evolution-model.md`](../../docs/architecture/02-three-stage-evolution-model.md), [`docs/architecture/06-identity-and-audit-architecture.md`](../../docs/architecture/06-identity-and-audit-architecture.md)
