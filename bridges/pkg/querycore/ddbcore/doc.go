// Package ddbcore implements pure sans-I/O Amazon DynamoDB AttributeValue
// modeling, condition/filter/update/PartiQL expression parsing and evaluation,
// pushdown compilation, and bilingual Firestore document mapping.
//
// Key components:
//   - AttributeValue and Item modeling across all 10 DynamoDB types with
//     empty-value presence tracking and 400 KiB item size calculation
//   - Table/index schema and sort-preserving key encoding (TableSchema,
//     IndexSchema, KeyAttr, DocIDForKey, PrefixForPK, EncodeKeyPart)
//   - Bounded AST caching (ParserCaches), query/PartiQL compilation, and
//     residual batch evaluation (CompileQuery, CompileFilterExpression,
//     CompilePartiQL, EvalResidualBatch, EvalFilterBatch, EvalPartiQLBatch)
//   - Bilingual document converters (ItemToDocumentFields, ItemToWireMap,
//     ItemToBatchValue, DocumentFieldsToBatchValue)
package ddbcore
