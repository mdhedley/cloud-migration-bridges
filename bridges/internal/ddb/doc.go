// Package ddb implements the AWS DynamoDB wire-protocol bridge (AWS JSON 1.0
// and Smithy rpc-v2-cbor) backed by nosqlstore.Store (Cloud Firestore by
// default, Cloud Spanner, Cloud Bigtable, or MemoryStore).
//
// Supported operations and features:
//   - Item CRUD (GetItem, PutItem, UpdateItem, DeleteItem), BatchGetItem,
//     BatchWriteItem, and ACID TransactWriteItems / TransactGetItems
//   - Query and Scan with GSI/LSI index selection, querycore/ddbcore pushdown,
//     and ELEN sort-preserving key encoding
//   - PartiQL (ExecuteStatement, BatchExecuteStatement, ExecuteTransaction),
//     DynamoDB Streams CDC (ListStreams, DescribeStream, GetShardIterator,
//     GetRecords), and TTL expiration
package ddb
