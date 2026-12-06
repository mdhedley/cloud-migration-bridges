// Package nosqlstore provides the backend-agnostic transactional NoSQL
// document, KV, index, and CDC storage layer shared by the ddb and cosmos
// bridges.
//
// Supported backends and capabilities:
//   - Drivers: MemoryStore (Dockerless local mode), FirestoreStore (default),
//     SpannerStore, and BigtableStore (Spanner and Bigtable gated by the
//     nosql_multi_backend build tag)
//   - Interfaces and helpers: Store, Tx, QueryStore, BatchTxGetter,
//     ReadOnlyTxRunner, QueryFallback, RunReadOnlyTx, and TxBatchGet
//   - ELEN sort-preserving numeric/key codecs, sparse JSON codec,
//     FaultInjectingStore, and SpyStore
package nosqlstore
