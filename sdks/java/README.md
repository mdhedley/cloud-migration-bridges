# Java Stage 2 Compatibility SDKs (`sdks/java/`)

Java 21+ source-compatible wrapper libraries matching AWS SDK for Java v2 (`software.amazon.awssdk.*` sync & async interfaces) and Azure SDK for Java (`com.azure.*`), backed by `com.google.cloud:*` gRPC clients with `.nativeClient()` escape hatches.

- **Build System:** Apache Maven multi-module (`pom.xml`, `--release 21`, `-Xlint:all -Werror`)
- **Core Artifact:** `io.github.mdhedley:core` (package `io.github.mdhedley.cloudmigrationbridges.core`, zero compile/runtime dependencies)
- **Bridge Convention:** `io.github.mdhedley:<bridge>`
- **Scoped Audit Propagation:** `ThreadLocal<Deque<AuditScope>>` with automatic cleanup via `try (AuditScope s = client.withAuditActor(actor))`, callback overloads, and immutable `client.forAuditActor(actor)`

## Build & Test

```bash
cd sdks/java
mvn -B test
```

- **Golden Vectors:** [`conformance/vectors/stage2-core.golden.json`](../../conformance/vectors/stage2-core.golden.json)
- **Architecture:** [`docs/architecture/02-three-stage-evolution-model.md`](../../docs/architecture/02-three-stage-evolution-model.md), [`docs/architecture/06-identity-and-audit-architecture.md`](../../docs/architecture/06-identity-and-audit-architecture.md)
