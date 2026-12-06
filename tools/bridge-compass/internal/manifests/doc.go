// Package manifests defines the Go schema for bridge compatibility manifests
// and loads them deterministically in priority order from explicit manifest
// directories, upward repository walks, or the embedded manifest snapshot.
//
// Key components:
//   - Manifest, EnvOverride, SDKIdentifiers, OperationEntry, Category0Target,
//     KnownLimitation, ScalingAlert, and GCPTargets schema types
//   - Load for deterministic manifest discovery and validation
package manifests
