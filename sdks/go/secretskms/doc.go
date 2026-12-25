// Package secretskms provides a pure-Go Stage 2 GA wrapper around GCP Secret
// Manager (*secretmanager.Client) and Cloud KMS (*kms.KeyManagementClient) for
// AWS Secrets Manager, AWS SSM Parameter Store, AWS KMS, Azure Key Vault, and
// Azure App Configuration.
//
// It wraps *secretmanager.Client via *core.BridgeClient[*secretmanager.Client]
// alongside *kms.KeyManagementClient and provides:
//   - AWS Secrets Manager operations (CreateSecret, PutSecretValue,
//     GetSecretValue, GetSecretValueWithOptions, DeleteSecret, RestoreSecret)
//     with soft-deletion enforcement and X-Goog-Request-Reason audit propagation
//   - AWS SSM Parameter Store operations (PutParameter, GetParameter,
//     DeleteParameter) with bridge_type metadata labels and SecureString checks
//   - AWS KMS operations (KMSEncrypt, KMSDecrypt, KMSGenerateDataKey, KMSSign)
//     with RFC 8785 canonical JSON AAD (CanonicalAAD), GKMS\x01 framing
//     (WrapGKMS, UnwrapGKMS), and RAW/DIGEST SHA-256/384/512 asymmetric signing
//   - Azure Key Vault operations (KVSetSecret, KVGetSecret, KVGetKey, KVSign,
//     KVGetCertificate) with SHA-1 x5t thumbprint calculation
//   - Azure App Configuration operations (SetConfigurationSetting,
//     GetConfigurationSetting, SetReadOnly, DeleteConfigurationSetting) with
//     ETag precondition/304 handling, read-only locking, and AppConfigSecretID
//   - HMAC-SHA256-partitioned per-principal caching (PrincipalCache,
//     NewPrincipalCache, Get, Set, SetIfGeneration, InvalidateResource)
//   - MapError and typed error sentinels (ErrNotFound, ErrDenied, ErrBadCipher,
//     ErrBusy, ErrInvalidParam, ErrExists, ErrConflict, ErrPreconditionFailed,
//     ErrInvalidRequest, ErrUnsupportedOp), Native() and NativeKMS() Stage 3
//     escape hatches, and ForAuditActor audit actor binding.
package secretskms
