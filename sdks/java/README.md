# Java Stage 2 Compatibility SDKs (`sdks/java/`)

Java 21+ source-compatible wrapper libraries matching AWS SDK for Java v2 (`software.amazon.awssdk.*` sync & async interfaces) and Azure SDK for Java (`com.azure.*`), backed by `com.google.cloud:*` gRPC clients with `.nativeClient()` escape hatches.

- **Artifact Convention:** `dev.gcpbridges:<bridge>`
- **Architecture:** See [`docs/architecture/02-three-stage-evolution-model.md`](../../docs/architecture/02-three-stage-evolution-model.md).
