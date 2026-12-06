// Package observe parses runtime AST observation and sanitized capture NDJSON
// artifacts produced by bridgecore/observe for consumption by scanner and
// replay.
//
// Key components:
//   - SummarySchemaV1, CaptureSchemaV1, SummaryRecord, and CaptureRecord
//   - ParseSummaryNDJSON and ParseCaptureNDJSON
package observe
