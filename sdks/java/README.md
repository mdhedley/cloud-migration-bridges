# Java Stage 2 Compatibility SDKs (`sdks/java/`)

Java 21+ Stage 2 compatibility wrapper SDKs matching AWS and Azure SDK semantics and ergonomics (without pulling `software.amazon.awssdk.*` or `com.azure.*` dependencies), backed directly by official `com.google.cloud:*` gRPC clients with `.nativeClient()` escape hatches.

- **Build System:** Apache Maven multi-module (`pom.xml`, `--release 21`, `-Xlint:all -Werror`, version `0.5.0`)
- **Core Artifact:** [`io.github.mdhedley:core`](core/README.md) (`io.github.mdhedley.cloudmigrationbridges.core`, embeds `bridge-kernel.wasm` via `wasmtime-java` with Chicory AOT SPI fallback, `Stage2SdkConfig`, `Stage2Envelope<TNative>`, and `BridgeClient<TNative>`)
- **Bridge Convention:** `io.github.mdhedley:<module>` (8 modules total: `core` + 7 Tier-A stateful bridges)
- **Scoped Audit Propagation:** `ThreadLocal<Deque<AuditScope>>` with automatic cleanup via `try (AuditScope s = client.withAuditActor(actor))`, callback overloads (`withAuditActor(actor, action)`), and immutable `client.forAuditActor(actor)` views

## Packages & Coordinates (8 Modules)

| Module (`artifactId`) | Local Maven Coordinate | JitPack Coordinate | Java Package(s) | Primary Entrypoint(s) | Backing GCP Client | Docs |
|---|---|---|---|---|---|---|
| `core` | `io.github.mdhedley:core:0.5.0` | `com.github.mdhedley.cloud-migration-bridges:core` | `io.github.mdhedley.cloudmigrationbridges.core`, `...core.wasm` | `BridgeClient<TNative>`, `Stage2SdkConfig`, `Stage2Envelope<TNative>`, `SchemaMode`, `AuditActor`, `WasmKernelClient` | Generic `TNative` + Wasmtime / Chicory AOT | [`core/README.md`](core/README.md) |
| `aws-dynamodb` | `io.github.mdhedley:aws-dynamodb:0.5.0` | `com.github.mdhedley.cloud-migration-bridges:aws-dynamodb` | `io.github.mdhedley.cloudmigrationbridges.aws.dynamodb` | `DynamoDbBridgeClient`, `DynamoAttributeValue`, `DynamoDbCodec` | `Firestore` (`google-cloud-firestore`) | [`aws-dynamodb/README.md`](aws-dynamodb/README.md) |
| `aws-s3-advanced` | `io.github.mdhedley:aws-s3-advanced:0.5.0` | `com.github.mdhedley.cloud-migration-bridges:aws-s3-advanced` | `io.github.mdhedley.cloudmigrationbridges.aws.s3` | `S3BridgeClient`, `S3BridgeChecksums` | `Storage` (`google-cloud-storage`) | [`aws-s3-advanced/README.md`](aws-s3-advanced/README.md) |
| `aws-sqs-sns` | `io.github.mdhedley:aws-sqs-sns:0.5.0` | `com.github.mdhedley.cloud-migration-bridges:aws-sqs-sns` | `io.github.mdhedley.cloudmigrationbridges.aws.sqssns` | `GcpSqsClient`, `GcpSnsClient`, `SnsFilterPolicy` | `TopicAdminClient` + `SubscriberStub` (`google-cloud-pubsub`) | [`aws-sqs-sns/README.md`](aws-sqs-sns/README.md) |
| `azure-blob-storage` | `io.github.mdhedley:azure-blob-storage:0.5.0` | `com.github.mdhedley.cloud-migration-bridges:azure-blob-storage` | `io.github.mdhedley.cloudmigrationbridges.azure.blob` | `BlobServiceBridgeClient`, `BlobBridgeChecksums` | `Storage` (`google-cloud-storage`) | [`azure-blob-storage/README.md`](azure-blob-storage/README.md) |
| `azure-cosmos-nosql` | `io.github.mdhedley:azure-cosmos-nosql:0.5.0` | `com.github.mdhedley.cloud-migration-bridges:azure-cosmos-nosql` | `io.github.mdhedley.cloudmigrationbridges.azure.cosmos` | `CosmosBridgeClient`, `CosmosCodec` | `Firestore` (`google-cloud-firestore`) | [`azure-cosmos-nosql/README.md`](azure-cosmos-nosql/README.md) |
| `azure-servicebus-queues` | `io.github.mdhedley:azure-servicebus-queues:0.5.0` | `com.github.mdhedley.cloud-migration-bridges:azure-servicebus-queues` | `io.github.mdley.cloudmigrationbridges.azure.servicebus` | `GcpServiceBusClient`, `GcpQueueClient`, `ServiceBusRuleEvaluator`, `DotNetGuid` | `TopicAdminClient` + `SubscriberStub` (`google-cloud-pubsub`) | [`azure-servicebus-queues/README.md`](azure-servicebus-queues/README.md) |
| `secrets-config-kms` | `io.github.mdhedley:secrets-config-kms:0.5.0` | `com.github.mdhedley.cloud-migration-bridges:secrets-config-kms` | `io.github.mdhedley.cloudmigrationbridges.secretskms` | `SecretsKmsBridgeClient`, `SecretsKmsCrypto` | `SecretManagerServiceClient` + `KeyManagementServiceClient` | [`secrets-config-kms/README.md`](secrets-config-kms/README.md) |

## Tier-A Bridges vs. Tier-B / Core Graduation

- **Wasm-Kernel-Backed Tier-A Bridges (4 modules):** `aws-dynamodb`, `azure-cosmos-nosql`, `aws-sqs-sns`, and `azure-servicebus-queues` delegate query, filter, and patch compilation/evaluation to the embedded `bridge-kernel.wasm` in `io.github.mdhedley:core`.
- **Native-Parity Tier-A Bridges (3 modules):** `aws-s3-advanced`, `azure-blob-storage`, and `secrets-config-kms` implement thin native wrappers directly over Google Cloud clients with golden-vector parity.
- **Tier-B & Tier-2 Services (`core` Direct Usage):** Event/streaming/compute and GenAI/workflow/identity services (`aws-eventbridge`, `azure-eventgrid`, `aws-kinesis`, `azure-eventhubs`, `serverless-runtime-shims`, `genai-bedrock-aoai`, `workflows-stepfunctions`, `identity-cognito-entra`) graduate directly from Stage 1 gateways to native `com.google.cloud:*` clients wrapped with `io.github.mdhedley:core` (`Stage2SdkConfig` + `Stage2Envelope<TNative>`) rather than separate wrapper artifacts (see [`docs/specs/tier-2/01-genai-bedrock-aoai.md`](../../docs/specs/tier-2/01-genai-bedrock-aoai.md)).

## Wasm Query Kernel & `linux-musl` Fallback

`io.github.mdhedley:core` embeds `bridge-kernel.wasm` inside a bounded `KernelPool` (`min(availableProcessors(), 8)` WASI reactor instances) with automatic SPI engine selection:

1. **`WasmtimeKernelEngine` (`wasmtime`, priority `100`):** Primary engine using `wasmtime-java` with disk-cached Cranelift `.cwasm` modules in `BRIDGE_WASM_CACHE_DIR` (or `java.io.tmpdir` / `TMPDIR`). Automatically detects Alpine `linux-musl` (where `wasmtime-java` JNI binaries are unavailable) and skips to the pure-JVM fallback.
2. **`ChicoryAotKernelEngine` (`chicory-aot`, priority `10`):** Pure-JVM fallback backed by `BridgeKernelAot` (compiled to JVM bytecode at Maven build time via `chicory-compiler-maven-plugin`). Requires zero JNI or native libraries and works out of the box on Alpine `linux-musl` and all JVM platforms.

Configuration environment variables (and JVM system properties):
- `BRIDGE_WASM_ENGINE` (or `-Dbridge.wasm.engine`): force `wasmtime` or `chicory-aot`
- `BRIDGE_WASM_CACHE_DIR`: directory for cached Cranelift `.cwasm` artifacts
- `BRIDGE_KERNEL_WASM_PATH`: custom path to `bridge-kernel.wasm` overriding the classpath resource
- `BRIDGE_MAX_RESIDUAL_SCAN_DOCS` (or `-Dbridge.max.residual.scan.docs`): maximum candidate documents scanned during residual evaluation (default `10000`; `"0"` disables)
- `SCHEMA_MODE`: `BILINGUAL_NATIVE` (default) or `STRICT_ENVELOPE`

## Installing in Consumer Applications

Version `0.5.0` is an untagged pre-release pending Maven Central publication. Consume the modules either by installing into your local Maven repository (`~/.m2`) or via JitPack Git coordinates.

### Option A: Local Maven Install (`~/.m2`, recommended for local dev / pre-release)

```bash
cd sdks/java
mvn -B -DskipTests install
```

Then add the dependency to your `pom.xml`:

```xml
<dependency>
    <groupId>io.github.mdhedley</groupId>
    <artifactId>aws-dynamodb</artifactId>
    <version>0.5.0</version>
</dependency>
```

### Option B: JitPack Git Coordinates (`https://jitpack.io`)

> **Note:** Because `pom.xml` resides under `sdks/java/` and no repository-root `jitpack.yml` is configured yet, remote JitPack builds require a repository-root `jitpack.yml` or custom build configuration; use Option A (`mvn install`) for immediate offline/pre-release consumption, and note `0.5.0` is untagged (use a commit SHA or `main-SNAPSHOT` until a release tag is published).

Maven (`pom.xml`):

```xml
<repositories>
    <repository>
        <id>jitpack.io</id>
        <url>https://jitpack.io</url>
    </repository>
</repositories>

<dependencies>
    <dependency>
        <groupId>com.github.mdhedley.cloud-migration-bridges</groupId>
        <artifactId>aws-dynamodb</artifactId>
        <version>main-SNAPSHOT</version>
    </dependency>
</dependencies>
```

Gradle Kotlin DSL (`build.gradle.kts`):

```kotlin
repositories {
    mavenCentral()
    maven("https://jitpack.io")
}

dependencies {
    implementation("com.github.mdhedley.cloud-migration-bridges:aws-dynamodb:main-SNAPSHOT")
}
```

## Build & Test

```bash
cd sdks/java
mvn -B clean test
```

To test a single module and its `core` dependency:

```bash
cd sdks/java
mvn -B -pl aws-dynamodb -am test
```

## References

- **Stage 2 Polyglot Overview:** [`sdks/README.md`](../README.md)
- **Golden Vectors:** [`conformance/vectors/stage2-core.golden.json`](../../conformance/vectors/stage2-core.golden.json)
- **Architecture:** [`docs/architecture/02-three-stage-evolution-model.md`](../../docs/architecture/02-three-stage-evolution-model.md), [`docs/architecture/06-identity-and-audit-architecture.md`](../../docs/architecture/06-identity-and-audit-architecture.md)
