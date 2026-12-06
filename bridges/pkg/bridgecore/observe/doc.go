// Package observe implements passive runtime AST skeleton observation and
// pre-buffer sanitized HTTP traffic capture middleware for migration bridges.
//
// Key components:
//   - Configuration and validation (Config, DefaultConfig, ConfigFromLookup,
//     ModeOff, ModePassive, ModeRecordSanitized, ModeRecordErrors)
//   - Bounded async NDJSON recording middleware (Recorder, NewRecorder,
//     NewRecorderWithWriter)
//   - Zero-PII capture schemas and expression/SQL skeletonizers (CaptureRecord,
//     SummaryRecord, SanitizeCapture, SkeletonizeDynamoDB,
//     SkeletonizeCosmosSQL, PayloadSizeBucket)
package observe
