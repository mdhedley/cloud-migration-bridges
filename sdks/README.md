# Stage 2 Source-Compatible Wrapper SDKs (`sdks/`)

This workspace will house the **Stage 2 Source-Compatible Wrapper Libraries** uniformly across all **5 Day-1 supported languages**, allowing teams to drop the Stage 1 sidecar proxy with a 1-line import swap and incrementally adopt Stage 3 Native GCP APIs via `.native` escape hatches.

## Supported Languages & Package Ecosystems

| Language | Workspace Path | Package Namespace Convention | Native Escape Hatch Accessor |
|---|---|---|---|
| **Python** (3.11+) | `sdks/python/` | `gcp-migration-bridges-<bridge>` (`from gcp_migration_bridges.aws import dynamodb`) | `client.native` |
| **TypeScript / Node.js** (20+) | `sdks/typescript/` | `@gcp-migration-bridges/<bridge>` | `client.native` |
| **Java** (21+) | `sdks/java/` | `dev.gcpbridges:<bridge>` | `client.nativeClient()` |
| **C# / .NET** (8.0+) | `sdks/dotnet/` | `GcpMigrationBridges.<Cloud>.<Service>` | `client.NativeClient` |
| **Go** (1.23+) | `sdks/go/` | `github.com/mdhedley/gcp-migration-bridges/sdks/go/<bridge>` | `client.Native()` |

## Architectural Contract

1. **Zero Data Re-Migration from Stage 1:** Every Stage 2 SDK implements the exact same `BILINGUAL_NATIVE` (default) and `STRICT_ENVELOPE` codecs verified against [`conformance/`](../conformance/) golden test vectors.
2. **Pure Native gRPC Transport:** Each language workspace calls Google's official first-party gRPC client libraries directly in-process (no Cgo/FFI cross-compilation friction).
3. **Micro-Package Dependency Isolation:** Each bridge SDK depends *only* on the specific Google Cloud client library it targets.

See [`docs/architecture/02-three-stage-evolution-model.md`](../docs/architecture/02-three-stage-evolution-model.md).
