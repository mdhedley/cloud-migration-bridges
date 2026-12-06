// Package azcosmos provides a pure-Go Stage 2 source-compatible Azure Cosmos DB
// NoSQL and Azure Table Storage wrapper around Cloud Firestore (*firestore.Client)
// with direct Go import of bridges/pkg/querycore/cosmoscore for Stage 1 query
// and document parity.
//
// It wraps *firestore.Client via *core.BridgeClient[*firestore.Client] and provides:
//   - Client and NewClient (configured by ClientOptions, DocumentStoreBackend,
//     and TxBackend), DatabaseClient, ContainerClient (CreateItem, UpsertItem,
//     ReadItem, ReplaceItem, PatchItem, DeleteItem, QueryItems,
//     ExecuteTransactionalBatch with BatchOp), and TableClient (CreateEntity,
//     GetEntity, SubmitTransaction)
//   - Document encoding, 2 MiB MaxCosmosItemBytes and FirestoreNativeLimitBytes
//     overflow chunking (OverflowMode: OverflowAutoChunk, OverflowReject413,
//     OverflowChunk, ChunkFetcher, EncodeCosmosDocumentWithOverflow,
//     ItemToDocumentFields, DocumentFieldsToCosmosItemWithFetcher,
//     DocumentFieldsToCosmosItem), TTL expiry (ExpireAtField, IsDocExpired),
//     and key/ETag helpers (IsPlainSafeKey, EncodeDocKeyComponent,
//     EncodeOrderedStringKey, CosmosDocID, TableDocID, OverflowChunkID,
//     FormatCosmosETag, ParseCosmosETag, FormatAzureTableETag, StripSystemFields)
//   - Cosmos SQL query execution and JSON Patch application (ExecuteCosmosSQL,
//     ApplyPatch, PatchOp, MaxPatchOps)
//   - BridgeError and BatchFailedError (BatchResultEntry) with error sentinels
//     (ErrBadRequest, ErrNotFound, ErrConflict, ErrPreconditionFailed,
//     ErrPayloadTooLarge), NativeFirestore() Stage 3 escape hatch, and
//     ForAuditActor / WithAuditActor propagation.
package azcosmos
