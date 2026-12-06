// Package scanner walks source and IaC trees, analyzes Go files via go/ast
// and polyglot or IaC files via pattern rules, merges optional runtime
// observation profiles, and computes per-bridge readiness scores.
//
// Key components:
//   - Scan, ScanWithOptions, ScanOptions, ScanResult, and WalkFiles
//   - Finding, BridgeSummary, Summary, RuntimeProfileSummary, and SourceFile
//   - Verdict* and SourceRuntimeProfile classification constants
package scanner
