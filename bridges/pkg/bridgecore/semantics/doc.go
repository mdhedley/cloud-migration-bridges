// Package semantics implements fail-loudly semantic fidelity guards across
// migration bridges, rejecting unsupported or lossy source-cloud operations
// with X-Bridge-Error-Origin: bridge-semantic-strict unless explicitly relaxed
// for relaxable guards.
//
// Key components:
//   - Guard configuration and validation (Config, DefaultConfig,
//     ConfigFromLookup, ModeStrict, ModeRelaxedAll, DefaultMaxLeaseDuration)
//   - Canonical semantic guard catalog (GuardDef, LookupGuard, Catalog, and
//     Guard* constants for DynamoDB, Cosmos DB, SQS, S3, Azure Blob, and NoSQL)
//   - Guard enforcement and per-request event tracking (Evaluator, NewEvaluator,
//     EventTracker, RecordContextGuard, RecordContextUnmappedFeature)
package semantics
