# `cloud-migration-bridges-secrets-config-kms`

- **Distribution:** `cloud-migration-bridges-secrets-config-kms`
- **Version:** `0.5.0` (pre-release; `v0.5.0` tag created upon public release)
- **Python:** `>=3.11`
- **License:** Apache-2.0
- **Underlying GCP SDKs:** `google-cloud-secret-manager>=2.20,<3`, `google-cloud-kms>=3.0,<4`

Stage 2 source-compatible Python wrappers for AWS Secrets Manager (`SecretsManagerClient`), AWS SSM Parameter Store (`SSMClient`), AWS KMS (`KMSClient` with RFC 8785 canonical AAD and `GKMS\x01` envelope), Azure Key Vault (`SecretClient`, `KeyClient`, `CertificateClient`), and Azure App Configuration (`ConfigurationClient`, `ConfigurationSetting`), backed by Secret Manager and Cloud KMS with `.native` Stage 3 escape hatches and 4-layer audit attribution.

## Installation

### Consumer Install (Outside Monorepo Workspace)

Because `cloud-migration-bridges-core` is not yet published on PyPI, you must install `cloud-migration-bridges-core` alongside `cloud-migration-bridges-secrets-config-kms`:

```bash
# Local editable install (from repository root)
pip install -e ./sdks/python/packages/core -e ./sdks/python/packages/secrets-config-kms

# Local editable install with uv (inside your consumer project)
uv add --editable ./sdks/python/packages/core --editable ./sdks/python/packages/secrets-config-kms
```

```bash
# Git URL install with pip (default branch; replace @main with @v0.5.0 once tagged)
pip install \
  "cloud-migration-bridges-core @ git+https://github.com/mdhedley/cloud-migration-bridges.git@main#subdirectory=sdks/python/packages/core" \
  "cloud-migration-bridges-secrets-config-kms @ git+https://github.com/mdhedley/cloud-migration-bridges.git@main#subdirectory=sdks/python/packages/secrets-config-kms"

# Git URL install with uv
uv add \
  "cloud-migration-bridges-core @ git+https://github.com/mdhedley/cloud-migration-bridges.git@main#subdirectory=sdks/python/packages/core" \
  "cloud-migration-bridges-secrets-config-kms @ git+https://github.com/mdhedley/cloud-migration-bridges.git@main#subdirectory=sdks/python/packages/secrets-config-kms"
```

### Workspace Development Install

```bash
cd sdks/python
uv sync --frozen
```

## Import Paths

- **Primary namespace:** `cloud_migration_bridges.secrets_kms`
- **Convenience aliases:**
  - `cloud_migration_bridges.aws.secretsmanager` (`SecretsManagerClient`)
  - `cloud_migration_bridges.aws.ssm` (`SSMClient`)
  - `cloud_migration_bridges.aws.kms` (`KMSClient`)
  - `cloud_migration_bridges.azure.keyvault` (`SecretClient`, `KeyClient`, `CertificateClient`)
  - `cloud_migration_bridges.azure.appconfiguration` (`ConfigurationClient`, `ConfigurationSetting`)

## Quickstart Usage

```python
from google.cloud import kms, secretmanager
from cloud_migration_bridges.aws.secretsmanager import SecretsManagerClient
from cloud_migration_bridges.aws.kms import KMSClient
from cloud_migration_bridges.azure.keyvault import SecretClient

sm_native = secretmanager.SecretManagerServiceClient()
kms_native = kms.KeyManagementServiceClient()

secrets_mgr = SecretsManagerClient(sm_native, project_id="my-gcp-project")
kms_client = KMSClient(kms_native)
kv_secrets = SecretClient(sm_native, project_id="my-gcp-project")

with secrets_mgr.with_audit_actor("alice@example.com", reason="rotate-api-key") as scoped:
    scoped.create_secret(Name="prod/api-key", SecretString="s3cr3t")

# Immutable client view pinned to an audit actor
pinned_kms = kms_client.for_audit_actor("svc-crypto@example.com")

# Stage 3 escape hatches: underlying SecretManagerServiceClient / KeyManagementServiceClient
native_sm = secrets_mgr.native
native_kms = kms_client.native
```

## Testing

```bash
cd sdks/python
uv run --frozen pytest packages/secrets-config-kms/tests -v
```

## Documentation

- [Python SDK Workspace](../../README.md)
- [Three-Stage Evolution Model](../../../../docs/architecture/02-three-stage-evolution-model.md)
- [Identity & Audit Architecture](../../../../docs/architecture/06-identity-and-audit-architecture.md)
