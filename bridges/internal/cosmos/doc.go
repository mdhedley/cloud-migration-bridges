// Package cosmos implements the Azure Cosmos DB NoSQL REST API and Azure Table
// Storage OData REST bridge backed by nosqlstore.Store (Cloud Firestore by
// default, Cloud Spanner, Cloud Bigtable, or MemoryStore).
//
// Supported protocols and features:
//   - Cosmos DB NoSQL CRUD, JSON Patch, TransactionalBatch, and Change Feed
//     (If-None-Match LSN continuation and Full Fidelity mode)
//   - Cosmos SQL AST parsing, evaluation, and query pushdown via
//     querycore/cosmoscore, 1-2 MiB overflow document chunking, and _rid,
//     _etag, session-token, and RU charge synthesis
//   - Azure Table Storage OData REST queries and $batch operations
package cosmos
