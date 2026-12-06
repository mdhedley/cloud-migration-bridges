// Package awsdynamodb provides a pure-Go Stage 2 source-compatible AWS DynamoDB
// wrapper around Cloud Firestore (*firestore.Client) with direct Go import of
// bridges/pkg/querycore/ddbcore for Stage 1 expression and key parity.
//
// It wraps *firestore.Client via *core.BridgeClient[*firestore.Client] and provides:
//   - Client and NewClient (configured by Options, DocumentStoreBackend, and
//     TransactionalBackend) supporting PutItem, GetItem, DeleteItem, and
//     TransactWritePuts (with TransactPut and clientRequestToken idempotency)
//   - All 10 AttributeValue constructors (StringAV, NumAV, BoolAV, NullAV,
//     BytesAV, ListAV, MapAV, SSAV, NSAV, BSAV) for Item values and ValidateItem
//     enforcing the 400 KiB MaxDynamoDBItemBytes limit
//   - Key and schema encoding (EncodeDocKeyComponent, EncodeOrderedStringKey,
//     EncodeELEN, ItemToDocumentFields, DocumentFieldsToItem) supporting
//     core.BilingualNative and core.StrictEnvelope (StrictRawField, StrictVerField,
//     DDBMetaField)
//   - Typed BridgeError with CancellationReason details and error sentinels
//     (ErrValidation, ErrConditionalCheckFailed, ErrTransactionCanceled,
//     ErrIdempotentParameterMismatch), NativeFirestore() Stage 3 escape hatch,
//     and WithAuditActor / core.BridgeClient audit propagation.
package awsdynamodb
