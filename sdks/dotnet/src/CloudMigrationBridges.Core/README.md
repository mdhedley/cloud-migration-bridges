# CloudMigrationBridges.Core

Shared .NET 8.0 core runtime (`0.5.0`) for all Cloud Migration Bridges Stage 2 SDKs and direct Stage 2 envelopes over native `Google.Cloud.*` clients.

- **Package ID:** `CloudMigrationBridges.Core`
- **Target Framework:** `net8.0`
- **Namespace:** `CloudMigrationBridges.Core`
- **Dependencies:** `Wasmtime` `50.0.1`, embedded `bridge-kernel.wasm` (`CloudMigrationBridges.Core.bridge-kernel.wasm`)

## Key Capabilities

- **`BridgeClient<TNative>`:** Base wrapper exposing `NativeClient`, `Native<TExpected>()`, `SchemaMode` (`BilingualNative`, `StrictEnvelope`), immutable-frame `AsyncLocal<T>` propagation (`WithAuditActor`, `WithAuditActorAsync`), immutable `ForAuditActor(actor)` views, and `BuildAuditHeaders(...)`.
- **Tier-B / Tier-2 Envelope (`Stage2SdkConfig` & `Stage2Envelope<TNative>`):** Load bridge configuration via `Stage2SdkConfig.FromEnv()`, `FromJson(...)`, or `FromJsonFile(...)` and wrap any native `Google.Cloud.*` client with `Stage2Envelope<TNative>` (`Invoke(operation, handler, traceId)`).
- **4-Layer Audit & Trace Normalization:** `AuditActor` (redacts `OidcToken` in JSON and `ToString()`), `AuditRecord` (`bridge.audit.v1`), `AuditSanitizer`, `AuditScopeContext`, and `TraceContext`.
- **Wasm Query & Filter Kernel (`BridgeQueryKernel` / `KernelPool`):** Bounded pool of `Wasmtime` WASI reactor instances (`GOGC=500`, `GOMEMLIMIT=64MiB`, 64 KiB scratch buffer + `BatchCodec` binary framing, Cranelift `.cwasm` disk cache). Note that `Wasmtime` `50.0.1` requires `glibc` on Linux and throws `PlatformNotSupportedException` on Alpine `linux-musl`.

## Installing

Packages are versioned `0.5.0` and ready for local packing pending NuGet.org publication.

### Git Checkout + Project Reference

```bash
git clone https://github.com/mdhedley/cloud-migration-bridges.git
dotnet add path/to/YourApp.csproj reference \
  path/to/cloud-migration-bridges/sdks/dotnet/src/CloudMigrationBridges.Core/CloudMigrationBridges.Core.csproj
```

### Local NuGet Feed (`dotnet pack`)

```bash
cd sdks/dotnet
dotnet pack CloudMigrationBridges.sln --configuration Release --output ./nupkgs
dotnet add path/to/YourApp.csproj package CloudMigrationBridges.Core --version 0.5.0 --source ./sdks/dotnet/nupkgs
```

Consumer `nuget.config` snippet:

```xml
<?xml version="1.0" encoding="utf-8"?>
<configuration>
  <packageSources>
    <add key="cloud-migration-bridges-local" value="./sdks/dotnet/nupkgs" />
  </packageSources>
</configuration>
```

## Usage

### Wrapping a Native GCP Client for Tier-B / Tier-2 Graduation

```csharp
using CloudMigrationBridges.Core;

var config = Stage2SdkConfig.FromEnv();
var envelope = new Stage2Envelope<MyNativeGcpClient>(nativeClient, config);

var actor = new AuditActor
{
    Actor = "alice@example.com",
    Tenant = "tenant-01",
    Cloud = "aws",
    Reason = "order-lookup"
};

using var scope = envelope.WithAuditActor(actor);
var result = envelope.Invoke("bedrock.InvokeModel", (native, headers) =>
{
    // Pass headers.ToGrpcMetadata() or headers.RequestReason to native GCP calls
    return native.CallWithHeaders(headers.ToGrpcMetadata());
});
```

### Accessing the Underlying Native Client

```csharp
MyNativeGcpClient raw = envelope.NativeClient;
```

## Related Documentation

- [.NET Stage 2 SDK Workspace](../../README.md)
- [Three-Stage Evolution Model](../../../../docs/architecture/02-three-stage-evolution-model.md)
- [Identity and Audit Architecture](../../../../docs/architecture/06-identity-and-audit-architecture.md)
- [Stage 2 Core Golden Vectors](../../../../conformance/vectors/stage2-core.golden.json)
