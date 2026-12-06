// Package replay concurrently replays sanitized capture NDJSON logs and
// reproducer bundles against a target bridge URL, checking HTTP status parity,
// X-Bridge-Error-Origin parity, wire headers, and p99 latency regressions.
//
// Key components:
//   - ReproSchemaV1, Options, ReproBundle, Report, OpSummary, and Failure
//   - Run, LoadRecords, FilterErrorRecords, ExportReproBundle, and RenderMarkdown
package replay
