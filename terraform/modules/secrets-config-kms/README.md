# `secrets-config-kms` Composable Terraform Module

Provisions GCP Secret Manager secrets, Cloud KMS key rings and crypto keys, resource-level least-privilege IAM, and Stage 1 / Stage 2 wiring for the unified `11-secrets-config-kms` bridge (HTTP `:8091`, supporting AWS Secrets Manager, AWS SSM Parameter Store, AWS KMS, Azure Key Vault, and Azure App Configuration).

## Security & Least Privilege

- Secret access is bound strictly per-secret via `google_secret_manager_secret_iam_member` (`roles/secretmanager.secretAccessor` and `roles/secretmanager.secretVersionManager`).
- KMS access is bound strictly per-key via `google_kms_crypto_key_iam_member` (`roles/cloudkms.cryptoKeyEncrypterDecrypter` or `roles/cloudkms.signerVerifier`).
- Rejects `cloud_run_internal` combined with `WORKLOAD_PASSTHROUGH`.
