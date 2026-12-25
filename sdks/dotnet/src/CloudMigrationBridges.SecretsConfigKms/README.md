# CloudMigrationBridges.SecretsConfigKms

> **Maturity: GA (`0.5.2`)** — Full Stage 2 .NET 8.0 wrapper for AWS Secrets Manager, AWS SSM Parameter Store, Cloud KMS, Azure Key Vault, and Azure App Configuration backed by Google Cloud Secret Manager (`Google.Cloud.SecretManager.V1`) and Cloud KMS (`Google.Cloud.Kms.V1`), exposing sync and `*Async` parity for all 20 GA operations plus `RestoreSecret`, alongside `GKMS` ciphertext enveloping, RFC 8785 JCS canonical AAD, `PrincipalCache<T>`, and 4-layer audit attribution.

- **Package ID:** `CloudMigrationBridges.SecretsConfigKms`
- **Maturity / Version:** `GA` (`0.5.2`)
- **Target Framework:** `net8.0`
- **Namespace:** `CloudMigrationBridges.SecretsConfigKms`
- **Dependencies:** `Google.Cloud.Kms.V1`, `Google.Cloud.SecretManager.V1`, `CloudMigrationBridges.Core`

## Key APIs

- **`SecretsKmsBridgeClient : BridgeClient<SecretManagerServiceClient>`:**
  - **Lifecycle & Escape Hatches:** `CreateOfflineUnauthenticated`, `ForAuditActor`, `NativeClient` (`SecretManagerServiceClient`), `NativeKmsClient` (`KeyManagementServiceClient`).
  - **AWS Secrets Manager:** `CreateSecret`/`CreateSecretAsync`, `PutSecretValue`/`PutSecretValueAsync`, `GetSecretValue`/`GetSecretValueAsync` (`AWSCURRENT`, `AWSPREVIOUS`, explicit version ID), `DeleteSecret`/`DeleteSecretAsync` (soft-delete recovery window or force delete), `RestoreSecret`/`RestoreSecretAsync`.
  - **AWS SSM Parameter Store:** `PutParameter`/`PutParameterAsync`, `GetParameter`/`GetParameterAsync` (with `SecureString` `WithDecryption` enforcement), `DeleteParameter`/`DeleteParameterAsync`.
  - **AWS KMS / Cloud KMS:** `KmsEncrypt`/`KmsEncryptAsync`, `KmsDecrypt`/`KmsDecryptAsync`, `KmsGenerateDataKey`/`KmsGenerateDataKeyAsync`, `KmsSign`/`KmsSignAsync`.
  - **Azure Key Vault:** `KvSetSecret`/`KvSetSecretAsync`, `KvGetSecret`/`KvGetSecretAsync`, `KvGetKey`/`KvGetKeyAsync`, `KvSign`/`KvSignAsync`, `KvGetCertificate`/`KvGetCertificateAsync`.
  - **Azure App Configuration:** `SetConfigurationSetting`/`SetConfigurationSettingAsync`, `GetConfigurationSetting`/`GetConfigurationSettingAsync` (ETag 304 / 412), `SetReadOnly`/`SetReadOnlyAsync` (409 lock), `DeleteConfigurationSetting`/`DeleteConfigurationSettingAsync`.
- **Models & Exceptions:** `CreateSecretResult`, `PutSecretValueResult`, `RestoreSecretResult`, `PutParameterResult`, `ParameterInfo`, `KmsEncryptResult`, `KmsDecryptResult`, `GenerateDataKeyResult`, `SignResult`, `KvSecretResult`, `KvKeyResult`, `KvCertificateResult`, `ConfigurationSetting`, `SecretsKmsBridgeException` (`Code`, `StatusCode`).
- **`SecretsKmsCrypto`:** `NormalizeSecretName`, `AppConfigSecretId`, `CanonicalAad`, `WrapGkms`, `UnwrapGkms`, `ResolveSecretVersionRef`, `ValidateDeleteSecretWindow`, `ParseJsonObjectPayload`.
- **`PrincipalCache<T>`:** HMAC-SHA256 principal-scoped TTL cache (`Generation`, `TrackedKeyCount`, `TryGet`, `Set`, `SetIfGeneration`, `InvalidateResource`).

> **Interface Note:** `SecretsKmsBridgeClient` inherits `BridgeClient<SecretManagerServiceClient>` over `Google.Cloud.SecretManager.V1` and `Google.Cloud.Kms.V1` rather than implementing `AWSSDK.*` `IAmazon*` or `Azure.Security.KeyVault.*` interfaces.

## Installing

Packages are versioned `0.5.2` and ready for local packing pending NuGet.org publication.

### Git Checkout + Project Reference

```bash
git clone https://github.com/mdhedley/cloud-migration-bridges.git
dotnet add path/to/YourApp.csproj reference \
  path/to/cloud-migration-bridges/sdks/dotnet/src/CloudMigrationBridges.SecretsConfigKms/CloudMigrationBridges.SecretsConfigKms.csproj
```

### Local NuGet Feed (`dotnet pack`)

```bash
cd sdks/dotnet
dotnet pack CloudMigrationBridges.sln --configuration Release --output ./nupkgs
dotnet add path/to/YourApp.csproj package CloudMigrationBridges.SecretsConfigKms --version 0.5.2 --source ./sdks/dotnet/nupkgs
```

Consumer `nuget.config` snippet:

```xml
<?xml version="1.0" encoding="utf-8"?>
<configuration>
  <packageSources>
    <add key="cloud-migration-bridges-local" value="./sdks/dotnet/nupkgs" />
  </packageSources>
</configuration>
```

## Usage

```csharp
using System.Text;
using CloudMigrationBridges.Core;
using CloudMigrationBridges.SecretsConfigKms;
using Google.Cloud.Kms.V1;
using Google.Cloud.SecretManager.V1;

var sm = SecretManagerServiceClient.Create();
var kms = KeyManagementServiceClient.Create();

using var client = new SecretsKmsBridgeClient(sm, kms, projectId: "my-gcp-project");
using var scope = client.WithAuditActor(new AuditActor
{
    Actor = "payments-api@example.com",
    Cloud = "aws",
    Reason = "fetch-signing-secret"
});

string secret = await client.GetSecretValueAsync("arn:aws:secretsmanager:us-east-1:000000000000:secret:/prod/payments/api-key-Ab12Cd");
KmsEncryptResult encrypted = await client.KmsEncryptAsync(
    "projects/my-gcp-project/locations/global/keyRings/kr/cryptoKeys/k1",
    Encoding.UTF8.GetBytes("payload"),
    new Dictionary<string, string> { ["env"] = "prod" });

// Stage 3 escape hatches to native GCP clients
SecretManagerServiceClient nativeSm = client.NativeClient;
KeyManagementServiceClient nativeKms = client.NativeKmsClient;
```

## Related Documentation

- [.NET Stage 2 SDK Workspace](../../README.md)
- [Secrets, Config & KMS Bridge Spec](../../../../docs/specs/tier-1/11-secrets-config-kms.md)
- [Three-Stage Evolution Model](../../../../docs/architecture/02-three-stage-evolution-model.md)
- [Identity and Audit Architecture](../../../../docs/architecture/06-identity-and-audit-architecture.md)
