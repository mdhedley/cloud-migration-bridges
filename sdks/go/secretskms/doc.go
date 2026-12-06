// Package secretskms provides a pure-Go Stage 2 source-compatible AWS Secrets
// Manager and AWS KMS wrapper around GCP Secret Manager
// (*secretmanager.Client) and Cloud KMS (*kms.KeyManagementClient).
//
// It wraps *secretmanager.Client via *core.BridgeClient[*secretmanager.Client]
// alongside *kms.KeyManagementClient and provides:
//   - Client and NewClient supporting GetSecretValue, KMSEncrypt, and
//     KMSDecrypt with X-Goog-Request-Reason gRPC audit metadata propagation
//   - Secret ARN and path normalization (NormalizeSecretName), UTF-16-sorted
//     canonical JSON AAD serialization (CanonicalAAD), and GKMS envelope
//     framing (WrapGKMS, UnwrapGKMS)
//   - HMAC-SHA256-partitioned per-principal caching (PrincipalCache,
//     NewPrincipalCache, Get, Set, InvalidateResource)
//   - MapError and typed error sentinels (ErrNotFound, ErrDenied, ErrBadCipher,
//     ErrBusy), Native() and NativeKMS() Stage 3 escape hatches, and
//     ForAuditActor audit actor binding.
package secretskms
