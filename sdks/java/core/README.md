# `io.github.mdhedley:core`

Shared Java 21+ Stage 2 core runtime (`0.5.0`) providing `SchemaMode`, 4-layer audit attribution, trace normalization, `Stage2SdkConfig`, `Stage2Envelope<TNative>`, `BridgeClient<TNative>`, and the embedded Wasm query/filter kernel host SPI.

- **Local Maven Coordinate:** `io.github.mdhedley:core:0.5.0`
- **JitPack Coordinate:** `com.github.mdhedley.cloud-migration-bridges:core`
- **Java Packages:** `io.github.mdhedley.cloudmigrationbridges.core`, `io.github.mdhedley.cloudmigrationbridges.core.wasm`
- **Dependencies:** `wasmtime-java` (`0.19.0`), `chicory` runtime/wasi (`1.7.5`), embedded `bridge-kernel.wasm`

## Installation

Install all modules locally into `~/.m2` (recommended for pre-release `0.5.0`):

```bash
cd sdks/java
mvn -B -DskipTests install
```

Maven (`pom.xml`):

```xml
<dependency>
    <groupId>io.github.mdhedley</groupId>
    <artifactId>core</artifactId>
    <version>0.5.0</version>
</dependency>
```

JitPack (`https://jitpack.io`, once tagged or built from a branch/commit):

```xml
<dependency>
    <groupId>com.github.mdhedley.cloud-migration-bridges</groupId>
    <artifactId>core</artifactId>
    <version>main-SNAPSHOT</version>
</dependency>
```

## Key APIs

- **`BridgeClient<TNative>`:** Base wrapper exposing `nativeClient()`, `nativeClient(Class<U>)`, `schemaMode()` (`SchemaMode.BILINGUAL_NATIVE` or `SchemaMode.STRICT_ENVELOPE`), `ThreadLocal` ambient scoping via `withAuditActor(AuditActor)`, callback overloads (`withAuditActor(actor, action)`), immutable `forAuditActor(AuditActor)` views, and `buildAuditHeaders(AuditHeaderOptions)`.
- **Tier-B & Tier-2 Graduation (`Stage2SdkConfig` & `Stage2Envelope<TNative>`):** Load typed config via `Stage2SdkConfig.fromEnv()`, `fromMap(...)`, `fromJson(...)`, or `fromJsonFile(Path)`, and wrap any native `com.google.cloud.*` client with `Stage2Envelope<TNative>` (`invoke(operation, handler)` / `invoke(operation, handler, traceId)`).
- **4-Layer Audit & Trace Normalization:** `AuditActor` (redacts `oidcToken` in `toString()` and omits `getOidcToken()` from JSON serialization), `AuditScope`, `AuditContext`, `AuditHeaders`, `AuditHeaderOptions`, `AuditRecord` (`bridge.audit.v1`), `AuditKeyHasher`, `AuditPolicy`, `AuditProfile`, `AuditDecision`, `OperationCategory`, `AuthMode`, `GCPIdentityType`, `AuditSanitizer`, and `TraceContext`.
- **Wasm Kernel Host (`WasmKernelClient` / `KernelPool`):** Thread-safe bounded pool (`min(availableProcessors(), 8)` WASI reactor instances) exposing `compileQuery`, `evalResidualBatch`, `evalProjectedResidualScan`, `evalCosmosPatch`, `evalSnsMatch`, `evalSnsBatch`, `evalSnsCompile`, `evalSbSqlMatch`, `evalSbSqlBatch`, `evalSbSqlAction`, and `evalSbSqlCompile`.

## Usage Example

### Wrapping a Native GCP Client for Tier-B / Tier-2 Services

```java
import io.github.mdhedley.cloudmigrationbridges.core.AuditActor;
import io.github.mdhedley.cloudmigrationbridges.core.AuditScope;
import io.github.mdhedley.cloudmigrationbridges.core.Stage2Envelope;
import io.github.mdhedley.cloudmigrationbridges.core.Stage2SdkConfig;
import io.github.mdhedley.cloudmigrationbridges.core.wasm.WasmKernelClient;

Stage2SdkConfig config = Stage2SdkConfig.fromEnv();
Stage2Envelope<MyNativeGcpClient> envelope = new Stage2Envelope<>(nativeClient, config);

AuditActor actor = AuditActor.builder()
        .actor("alice@example.com")
        .tenant("tenant-01")
        .cloud("aws")
        .reason("model-invoke")
        .build();

try (AuditScope scope = envelope.withAuditActor(actor)) {
    String response = envelope.invoke("bedrock.InvokeModel", (nativeGcp, headers) -> {
        // Attach headers.toGrpcMetadata(false) or headers.requestReason() to native GCP calls
        return nativeGcp.callWithMetadata(headers.toGrpcMetadata(false));
    });
}

// Stage 3 escape hatch to the underlying native GCP client
MyNativeGcpClient raw = envelope.nativeClient();

// Shared Wasm query/filter kernel engine inspection
String engine = WasmKernelClient.shared().engineName(); // "wasmtime" or "chicory-aot"
```

## Architecture & Configuration

- **Wasmtime + Chicory AOT `linux-musl` Fallback:** `WasmtimeKernelEngine` (priority `100`, Cranelift `.cwasm` cache in `BRIDGE_WASM_CACHE_DIR` / `TMPDIR`) automatically yields to `ChicoryAotKernelEngine` (priority `10`, pure-JVM build-time AOT via `BridgeKernelAot`) when running on Alpine `linux-musl` or any platform without `wasmtime-java` native libraries.
- **Environment Variables:**
  - `BRIDGE_WASM_ENGINE` / `-Dbridge.wasm.engine`: `wasmtime` or `chicory-aot`
  - `BRIDGE_WASM_CACHE_DIR`: disk cache directory for compiled `.cwasm` modules
  - `BRIDGE_KERNEL_WASM_PATH`: explicit filesystem path to `bridge-kernel.wasm`
  - `BRIDGE_MAX_RESIDUAL_SCAN_DOCS` / `-Dbridge.max.residual.scan.docs`: default `10000` (`"0"` disables)
  - `STAGE2_SDK_CONFIG_JSON`, `GCP_PROJECT_ID`, `GCP_REGION`, `SCHEMA_MODE` (`BILINGUAL_NATIVE` | `STRICT_ENVELOPE`), `AUTH_MODE`, `AUDIT_PROFILE`

## Build & Test

```bash
cd sdks/java
mvn -B -pl core -am test
```

## References

- [Java Stage 2 SDK Workspace](../README.md)
- [Polyglot Stage 2 SDKs Overview](../../README.md)
- [Stage 2 Core Golden Vectors](../../../conformance/vectors/stage2-core.golden.json)
- [Three-Stage Evolution Model](../../../docs/architecture/02-three-stage-evolution-model.md)
- [Identity and Audit Architecture](../../../docs/architecture/06-identity-and-audit-architecture.md)
