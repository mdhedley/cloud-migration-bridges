# CloudMigrationBridges.SecretsConfigKms

> **Maturity: Preview (`0.5.0-preview.1`)** — `SecretsKmsBridgeClient` currently exposes **only** `GetSecretValue`, `ForAuditActor`, `NativeClient`, and `NativeKmsClient` alongside `SecretsKmsCrypto` (`NormalizeSecretName`, `CanonicalAad`, `WrapGkms`, `UnwrapGkms`) and `PrincipalCache<T>`. Secret writes (`PutSecretValue`, `CreateSecret`, `DeleteSecret`), KMS `Encrypt`/`Decrypt`, SSM Parameter Store, Azure Key Vault, and Azure App Configuration client methods are **not yet wrapped** in .NET — use `client.NativeClient` (`SecretManagerServiceClient`), `client.NativeKmsClient` (`KeyManagementServiceClient`), or the Stage 1 Go `secrets-config-kms` sidecar.

Stage 2 .NET 8.0 **preview** wrapper (`0.5.0-preview.1`) for Secrets Manager and KMS workloads backed by Google Cloud Secret Manager (`Google.Cloud.SecretManager.V1`) and Cloud KMS (`Google.Cloud.Kms.V1`), with `GKMS` ciphertext enveloping, RFC 8785 JCS canonical AAD, principal-scoped caching, and 4-layer audit attribution.

- **Package ID:** `CloudMigrationBridges.SecretsConfigKms`
- **Maturity / Version:** `Preview` (`0.5.0-preview.1`)
- **Target Framework:** `net8.0`
- **Namespace:** `CloudMigrationBridges.SecretsConfigKms`
- **Dependencies:** `Google.Cloud.Kms.V1`, `Google.Cloud.SecretManager.V1`, `CloudMigrationBridges.Core`

## Key APIs

- **`SecretsKmsBridgeClient : BridgeClient<SecretManagerServiceClient>`:** `NativeClient` (`SecretManagerServiceClient`), `NativeKmsClient` (`KeyManagementServiceClient`), `CreateOfflineUnauthenticated`, `GetSecretValue`, `ForAuditActor`.
- **`SecretsKmsCrypto`:** `NormalizeSecretName` (strips ARN suffixes and maps `/` to `_--_`), `CanonicalAad` (RFC 8785 JCS JSON), `WrapGkms`, `UnwrapGkms`.
- **`PrincipalCache<T>`:** HMAC-SHA256 principal-scoped TTL cache (`TryGet`, `Set`, `InvalidateResource`).

> **Interface Note:** `SecretsKmsBridgeClient` inherits `BridgeClient<SecretManagerServiceClient>` over `Google.Cloud.SecretManager.V1` and `Google.Cloud.Kms.V1` rather than implementing `AWSSDK.*` `IAmazon*` or `Azure.Security.KeyVault.*` interfaces.

## Installing

Packages are versioned `0.5.0-preview.1` (prerelease preview) and ready for local packing pending NuGet.org publication.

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
dotnet add path/to/YourApp.csproj package CloudMigrationBridges.SecretsConfigKms --version 0.5.0-preview.1 --source ./sdks/dotnet/nupkgs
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

string secret = client.GetSecretValue("arn:aws:secretsmanager:us-east-1:000000000000:secret:/prod/payments/api-key-Ab12Cd");

byte[] aad = SecretsKmsCrypto.CanonicalAad(new Dictionary<string, string> { ["env"] = "prod" });
byte[] wrapped = SecretsKmsCrypto.WrapGkms("projects/my-gcp-project/locations/global/keyRings/kr/cryptoKeys/k1", aad);

// Stage 3 escape hatches to native GCP clients
SecretManagerServiceClient nativeSm = client.NativeClient;
KeyManagementServiceClient nativeKms = client.NativeKmsClient;
```

## Related Documentation

- [.NET Stage 2 SDK Workspace](../../README.md)
- [Secrets, Config & KMS Bridge Spec](../../../../docs/specs/tier-1/11-secrets-config-kms.md)
- [Three-Stage Evolution Model](../../../../docs/architecture/02-three-stage-evolution-model.md)
- [Identity and Audit Architecture](../../../../docs/architecture/06-identity-and-audit-architecture.md)
