// Package bridgeboot provides the shared runtime bootstrapper for all 15
// Stage 1 bridge binaries under bridges/cmd/*.
//
// Key responsibilities:
//   - CLI --help/-h and --version/-v dispatch (preserving -- passthrough for
//     serverless-runtime-shims)
//   - bridgecore.Config loading, OpenTelemetry and Prometheus initialization,
//     JWKS/HMAC auth and STS broker setup, and 4-layer Cloud Audit wiring
//   - bridgecore.Pipeline and HTTP/h2c Server assembly, readiness probes
//     (TCPReadinessCheck, HTTPReadinessCheck, RegisterReadinessChecks), and
//     mockgcp fault-injection checks (FaultChecker)
package bridgeboot
