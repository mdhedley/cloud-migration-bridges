// Package secretskms implements a unified 5-in-1 secrets, parameter, and key
// management bridge across AWS Secrets Manager, AWS SSM Parameter Store, AWS
// KMS, Azure Key Vault, and Azure App Configuration, backed by Google Cloud
// Secret Manager, Cloud KMS, Parameter Manager, or in-memory parity mode.
//
// Key components:
//   - Handler and Backend supporting principal-partitioned bridgecore/cache
//   - AWS KMS operations (Encrypt, Decrypt, GenerateDataKey, Sign, Verify,
//     key/alias lifecycle) with JCS encryption-context binding (CanonicalJCS)
//     and GKMS envelope wrapping (WrapGKMS, UnwrapGKMS)
//   - Secret/parameter normalization and REST+ADC GCP client adapters
package secretskms
