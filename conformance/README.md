# Conformance & Bilingual Interoperability Test Suite (`conformance/`)

This workspace houses the multi-language verification suite guaranteeing wire-level accuracy and cross-stage data compatibility.

## Three Verification Rings

1. **`conformance/vectors/` (Ring 1 — Golden Codec & AST Vectors):**
   Language-neutral YAML/JSON test cases validating DynamoDB Expressions, Cosmos SQL AST compilation, error-code translation, and `BILINGUAL_NATIVE` / `STRICT_ENVELOPE` payload transformations identically across Go, Python, TypeScript, Java, and C#/.NET.
2. **`conformance/emulators/` (Ring 2 — Unmodified Official SDKs + GCP Emulators):**
   Docker Compose harness running official unmodified `boto3`, `@aws-sdk/*`, AWS Java/Go/.NET SDKs, and `Azure.*` SDKs against Stage 1 Go wire bridges backed by official Cloud Spanner, Firestore, Bigtable, Pub/Sub, and GCS emulators.
3. **`conformance/bilingual/` (Cross-Stage Coexistence Gate):**
   Verifies zero-ETL concurrent interoperability: `Stage 1 Write → Stage 2 Read/Mutate → Stage 3 Native GCP Read/Query` (and vice versa).

See [`docs/architecture/05-bridge-compass-and-conformance.md`](../docs/architecture/05-bridge-compass-and-conformance.md).
