# `io.github.mdhedley:secrets-config-kms`

Java 21+ Stage 2 Tier-A GA compatibility wrapper (`0.5.2`) for AWS Secrets Manager / SSM Parameter Store / KMS and Azure Key Vault / App Configuration backed by Google Cloud Secret Manager (`com.google.cloud:google-cloud-secretmanager`) and Cloud KMS (`com.google.cloud:google-cloud-kms`).

- **Local Maven Coordinate:** `io.github.mdhedley:secrets-config-kms:0.5.2`
- **JitPack Coordinate:** `com.github.mdhedley.cloud-migration-bridges:secrets-config-kms`
- **Java Package:** `io.github.mdhedley.cloudmigrationbridges.secretskms`
- **Dependencies:** `io.github.mdhedley:core`, `com.google.cloud:google-cloud-secretmanager`, `com.google.cloud:google-cloud-kms`, `com.fasterxml.jackson.core:jackson-databind`

## Installation

Install all modules locally into `~/.m2`:

```bash
cd sdks/java
mvn -B -DskipTests install
```

Maven (`pom.xml`):

```xml
<dependency>
    <groupId>io.github.mdhedley</groupId>
    <artifactId>secrets-config-kms</artifactId>
    <version>0.5.2</version>
</dependency>
```

JitPack (`https://jitpack.io`):

```xml
<dependency>
    <groupId>com.github.mdhedley.cloud-migration-bridges</groupId>
    <artifactId>secrets-config-kms</artifactId>
    <version>main-SNAPSHOT</version>
</dependency>
```

## Packages & Key APIs

- **`SecretsKmsBridgeClient extends BridgeClient<SecretManagerServiceClient> implements AutoCloseable`:**
  - `builder()`: `.secretManagerClient(...)`, `.kmsClient(...)`, `.projectId(...)`, `.schemaMode(...)`, `.boundAuditActor(...)`, `.cache(...)`, `.build()`.
  - **AWS Secrets Manager:** `createSecret(name, secretString[, description])`, `getSecretValue(secretId[, versionId, versionStage])`, `putSecretValue(secretId, secretString)`, `deleteSecret(secretId, forceDelete, recoveryWindowInDays)`, `restoreSecret(secretId)`.
  - **AWS SSM Parameter Store:** `putParameter(name, value[, type, overwrite])`, `getParameter(name[, withDecryption])`, `deleteParameter(name)`.
  - **AWS KMS:** `kmsEncrypt(keyName, plaintext, encContext)`, `kmsDecrypt(ciphertextBlob, encContext)`, `kmsGenerateDataKey(keyName[, keySpec, encContext])`, `kmsSign(keyName, message[, messageType, signingAlgorithm])`.
  - **Azure Key Vault:** `kvSetSecret(name, value)`, `kvGetSecret(name)`, `kvGetKey(keyName)`, `kvSign(keyName, digest)`, `kvGetCertificate(name)`.
  - **Azure App Configuration:** `setConfigurationSetting(setting[, ifMatchEtag])`, `getConfigurationSetting(key[, label, ifNoneMatchEtag])`, `setReadOnly(key, label, readOnly)`, `deleteConfigurationSetting(key[, label])`.
  - **Audit & Escape Hatches:** `withAuditActor(...)`, `forAuditActor(...)`, `nativeClient()` (`SecretManagerServiceClient`), `nativeKmsClient()` (`KeyManagementServiceClient`).
- **`SecretsKmsBridgeException`:** Typed domain exception exposing `code()` and `statusCode()` for Secrets Manager, SSM, KMS, Key Vault, and App Configuration protocol errors.
- **Crypto & Cache (`SecretsKmsCrypto`):** `normalizeSecretName`, `appConfigSecretId`, `canonicalAad` (JCS RFC 8785 AAD), `wrapGkms`, `unwrapGkms`, `validateDeleteSecretWindow`, `resolveSecretVersionRef`, `parseJsonObjectPayload`, `PrincipalCache`.

## Usage Example

```java
import com.google.cloud.kms.v1.KeyManagementServiceClient;
import com.google.cloud.secretmanager.v1.SecretManagerServiceClient;
import io.github.mdhedley.cloudmigrationbridges.core.AuditActor;
import io.github.mdhedley.cloudmigrationbridges.core.AuditScope;
import io.github.mdhedley.cloudmigrationbridges.core.SchemaMode;
import io.github.mdhedley.cloudmigrationbridges.secretskms.SecretsKmsBridgeClient;
import io.github.mdhedley.cloudmigrationbridges.secretskms.SecretsKmsBridgeClient.ConfigurationSetting;
import java.nio.charset.StandardCharsets;
import java.util.Map;

try (SecretsKmsBridgeClient client = SecretsKmsBridgeClient.builder()
        .projectId("my-gcp-project")
        .schemaMode(SchemaMode.BILINGUAL_NATIVE)
        .build()) {

    AuditActor actor = AuditActor.builder()
            .actor("payments-svc@example.com")
            .cloud("aws")
            .reason("decrypt-api-key")
            .build();

    try (AuditScope scope = client.withAuditActor(actor)) {
        // AWS Secrets Manager & SSM Parameter Store
        client.createSecret("app/db-password", "initial-secret-value");
        client.putSecretValue("app/db-password", "rotated-secret-value");
        String secret = client.getSecretValue("app/db-password");

        client.putParameter("/app/prod/api-token", "tok-123", "SecureString", true);
        var param = client.getParameter("/app/prod/api-token", true);

        // AWS KMS
        String keyName = "projects/my-gcp-project/locations/global/keyRings/app/cryptoKeys/cmek";
        var dek = client.kmsGenerateDataKey(keyName, "AES_256", Map.of("env", "prod"));
        byte[] plaintext = client.kmsDecrypt(dek.ciphertextBlob(), Map.of("env", "prod"));

        // Azure Key Vault & App Configuration
        client.kvSetSecret("kv-api-key", "secret-val");
        var cfg = client.setConfigurationSetting(
                new ConfigurationSetting("app:feature", "enabled", "prod"));
    }

    // Stage 3 escape hatches to native Secret Manager and Cloud KMS clients
    SecretManagerServiceClient secretManager = client.nativeClient();
    KeyManagementServiceClient kms = client.nativeKmsClient();
}
```

## Architecture & Configuration

- **Native 6-Way Parity:** Executes directly against `SecretManagerServiceClient` and `KeyManagementServiceClient` without invoking the Wasm kernel; secret name normalization, App Configuration secret ID encoding, JCS AAD canonicalization, `GKMS` envelope framing, and principal-scoped caching match cross-language golden vectors.
- **Environment Variables:** `SCHEMA_MODE` (`BILINGUAL_NATIVE` | `STRICT_ENVELOPE`), `NO_GCE_CHECK` (`true` for offline credential fallback), `GOOGLE_APPLICATION_CREDENTIALS`, `GOOGLE_CLOUD_PROJECT`.

## Build & Test

```bash
cd sdks/java
mvn -B -pl secrets-config-kms -am test
```

## References

- [Java Stage 2 SDK Workspace](../README.md)
- [Java Core Runtime (`core`)](../core/README.md)
- [Secrets, Config & KMS Bridge Spec](../../../docs/specs/tier-1/11-secrets-config-kms.md)
- [Secrets, Config & KMS Golden Vectors](../../../conformance/vectors/tier-a/secrets-config-kms.golden.json)
