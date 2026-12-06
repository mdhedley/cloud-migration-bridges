// Package doctor implements the 6-stage pre-flight deployment verifier for
// running migration bridges against Stage 2 SDK configurations and live or
// emulated GCP and bridge endpoints.
//
// Key components:
//   - Options, Stage2Config, Status (PASS, WARN, FAIL), StageResult, and Report
//   - Run(ctx, opts) for executing connectivity, auth, and parity checks
//   - Render(rep, format) for JSON and Markdown diagnostic reports
package doctor
