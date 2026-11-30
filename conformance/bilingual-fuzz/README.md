# `conformance/bilingual-fuzz` (`F42`)

Stateful 50-step `BILINGUAL_NATIVE` cross-stage ping-pong fuzzer across Stage 1 bridges, Stage 2 Go SDKs, and Stage 3 native GCP SDKs (`cloud.google.com/go/{firestore,spanner,storage,pubsub/v2}`).

This is an isolated standalone Go 1.24 module (`GOWORK=off`) so test-only AWS/Azure SDK dependencies never enter `bridges/go.mod` or Distroless container images.

## Models & Invariants

- **`model_nosql_test.go`** (`100` seeds × `50` steps across `firestore` and `spanner`):
  - Interleaves `Stage3_InsertNative`, `Stage1_GetAndQuery`, `Stage1_PartialMutate`, `Stage3_NativeFieldPatch`, `Stage2_ReadAndMutate`, and `StaleConcurrencyCheck`.
  - **B-1**: Zero native field clobbering (`native_vector_score`, `native_audit_ts`, `native_extra_map` intact after Stage 1/2 partial updates).
  - **B-2**: Native-born compatibility (Stage 3 records lacking bridge metadata succeed on Stage 1/2 reads, projections, queries, and updates).
  - **B-3**: Cross-stage optimistic concurrency (stale Stage 1 conditional write after Stage 3 mutation fails with `ConditionalCheckFailedException` / `412 PreconditionFailed`).
- **`model_storage_test.go`** (`100` seeds × `50` steps across `fake-gcs-server` + `aws-s3-advanced` + `azure-blob-storage`):
  - Interleaves native `cloud.google.com/go/storage` writes/updates with S3 `PutObject`/`PutObjectTagging`, Azure `PutBlob`/`PUT ?comp=metadata`, and Stage 2 `s3adv`/`azblob` writes.
  - Verifies **B-3** (`412 PreconditionFailed` on stale `If-Match` after Stage 3 GCS mutation) and **B-4** (S3 `PutObjectTagging` and Azure `comp=metadata` preserve custom native GCS `Metadata` keys outside reserved bridge prefixes).
- **`model_messaging_test.go`** (`100` seeds × `50` steps across `pubsub` + `aws-sqs-sns` + `azure-servicebus-queues`):
  - Interleaves native `cloud.google.com/go/pubsub/v2` publish/pull with Stage 1/2 SQS (`ReceiveMessage`/`SendMessage`) and Service Bus (`ReceivePeekLock`/`SendMessage`).
  - Verifies **B-4** (native `pubsub.Message` payloads without SQS/SB attributes are consumable via Stage 1/2 with deterministic synthesized `MessageId` & `MD5OfBody`, intact payload and native attributes, and vice versa).

## Execution

```bash
# Run all 100 seeds (0..99) against local GCP emulators:
GOWORK=off GOTOOLCHAIN=local go test -count=1 ./...

# Reproduce a single failing seed:
GOWORK=off GOTOOLCHAIN=local go test -v -count=1 -run TestBilingualNoSQLFuzz -seed=42 ./...
```

When `CI=true`, the suite fails closed if any of `FIRESTORE_EMULATOR_HOST`, `SPANNER_EMULATOR_HOST`, `STORAGE_EMULATOR_HOST`, or `PUBSUB_EMULATOR_HOST` is unset or unreachable. When `CI` is unset and required emulator environment variables are absent, tests skip cleanly.
