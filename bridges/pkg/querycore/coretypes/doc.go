// Package coretypes defines pure sans-I/O shared types, structured error
// models, sort-preserving key/decimal encodings, and bounded caching primitives
// used across all querycore engines.
//
// Key components:
//   - Query pushdown models (KeyRange, FieldFilter, FilterOp, SortClause,
//     StructuredQuery, SelectKind, PushdownPlan, CompileResult)
//   - SchemaMode (BILINGUAL_NATIVE, STRICT_ENVELOPE, ParseSchemaMode) and
//     QueryError constructors with bridge error-origin attribution
//   - Sort-preserving key and ELEN decimal codecs (EncodeDocKeyComponent,
//     EncodeOrderedStringKey, CompositeDocID, EncodeELEN, ValidateDecimal,
//     CanonicalDecimal, CompareDecimal, AddDecimals, SubDecimals)
//   - Generic goroutine-safe bounded LRUCache[K, V]
package coretypes
