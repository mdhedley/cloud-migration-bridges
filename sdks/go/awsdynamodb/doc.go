// Package awsdynamodb provides a pure-Go Stage 2 source-compatible AWS DynamoDB
// wrapper around Cloud Firestore (*firestore.Client) with direct Go import of
// bridges/pkg/querycore/ddbcore for Stage 1 expression, PartiQL, and key parity.
//
// It wraps *firestore.Client via *core.BridgeClient[*firestore.Client] and provides:
//   - Client and NewClient (configured by Options, DocumentStoreBackend,
//     RangeScanBackend, and TransactionalBackend) supporting PutItem,
//     PutItemWithInput, GetItem, DeleteItem, DeleteItemWithInput, UpdateItem
//     (SET/REMOVE/ADD/DELETE, if_not_exists, list_append, +/-, ReturnValues),
//     Query / QueryPage, Scan / ScanPage, ExecuteStatement (PartiQL
//     SELECT/INSERT/UPDATE/DELETE), and TransactWritePuts (with
//     clientRequestToken idempotency)
//   - Firestore KeyRange pushdown, pre-filter Limit / LastEvaluatedKey cursor
//     pagination, supplemental ~x~ string sort-key scans, GSI/LSI sparse shadow
//     indexes (__idx__<table>__<index>), and BRIDGE_MAX_RESIDUAL_SCAN_DOCS guard
//   - All 10 AttributeValue constructors (StringAV, NumAV, BoolAV, NullAV,
//     BytesAV, ListAV, MapAV, SSAV, NSAV, BSAV) for Item values and ValidateItem
//     enforcing the 400 KiB MaxDynamoDBItemBytes limit
//   - Key and schema encoding (EncodeDocKeyComponent, EncodeOrderedStringKey,
//     EncodeELEN, ItemToDocumentFields, DocumentFieldsToItem) supporting
//     core.BilingualNative and core.StrictEnvelope (StrictRawField, StrictVerField,
//     DDBMetaField)
//   - Typed BridgeError with ErrorOrigin and CancellationReason details and error
//     sentinels (ErrValidation, ErrConditionalCheckFailed, ErrTransactionCanceled,
//     ErrIdempotentParameterMismatch, ErrDuplicateItem), NativeFirestore() Stage 3
//     escape hatch, and WithAuditActor / core.BridgeClient audit propagation.
package awsdynamodb
