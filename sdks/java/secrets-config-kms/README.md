# `io.github.mdhedley:secrets-config-kms`

Java 21+ Stage 2 Tier-A compatibility wrapper (`0.5.0`) for AWS Secrets Manager / SSM / KMS and Azure Key Vault / App Configuration backed by Google Cloud Secret Manager (`com.google.cloud:google-cloud-secretmanager`) and Cloud KMS (`com.google.cloud:google-cloud-kms`).

- **Local Maven Coordinate:** `io.github.mdhedley:secrets-config-kms:0.5.0`
- **JitPack Coordinate:** `com.github.mdhedley.cloud-migration-bridges:secrets-config-kms`
- **Java Package:** `io.github.mdhedley.cloudmigrationbridges.secretskms`
- **Dependencies:** `io.github.mdhedley:core`, `com.google.cloud:google-cloud-secretmanager`, `com.google.cloud:google-cloud-kms`, `com.fasterxml.jackson.core:jackson-databind`

## Installation

Install all modules locally into `~/.m2` (recommended for pre-release `0.5.0`):

```bash
cd sdks/java
mvn -B -DskipTests install
```

Maven (`pom.xml`):

```xml
<dependency>
    <groupId>io.github.mdhedley</groupId>
    <artifactId>secrets-config-kms</artifactId>
    <version>0.5.0</version>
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
  - Operations: `getSecretValue(secretId)`, `putSecretValue(secretId, secretString)`, `kmsEncrypt(keyName, plaintext, encContext)`, `kmsDecrypt(ciphertextBlob, encContext)`.
  - Audit & Escape Hatches: `withAuditActor(...)`, `forAuditActor(...)`, `nativeClient()` (`SecretManagerServiceClient`), `nativeKmsClient()` (`KeyManagementServiceClient`).
- **Crypto & Cache (`SecretsKmsCrypto`):** `normalizeSecretName`, `canonicalAad` (JCS RFC 8785 AAD), `wrapGkms`, `unwrapGkms`, `PrincipalCache`.

## Usage Example

```java
import com.google.cloud.kms.v1.KeyManagementServiceClient;
import com.google.cloud.secretmanager.v1.SecretManagerServiceClient;
import io.github.mdhedley.cloudmigrationbridges.core.AuditActor;
import io.github.mdhedley.cloudmigrationbridges.core.AuditScope;
import io.github.mdhedley.cloudmigrationbridges.core.SchemaMode;
import io.github.mdhedley.cloudmigrationbridges.secretskms.SecretsKmsBridgeClient;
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
        client.putSecretValue("app/db-password", "rotated-secret-value");
        String secret = client.getSecretValue("app/db-password");

        String keyName = "projects/my-gcp-project/locations/global/keyRings/app/cryptoKeys/cmek";
        byte[] wrapped = client.kmsEncrypt(
                keyName,
                "sensitive-token".getBytes(StandardCharsets.UTF_8),
                Map.of("env", "prod"));
        byte[] plaintext = client.kmsDecrypt(wrapped, Map.of("env", "prod"));
    }

    // Stage 3 escape hatches to native Secret Manager and Cloud KMS clients
    SecretManagerServiceClient secretManager = client.nativeClient();
    KeyManagementServiceClient kms = client.nativeKmsClient();
}
```

## Architecture & Configuration

- **Native 6-Way Parity:** Executes directly against `SecretManagerServiceClient` and `KeyManagementServiceClient` without invoking the Wasm kernel; secret name normalization, JCS AAD canonicalization, `GKMS` envelope framing, and principal-scoped caching match cross-language golden vectors.
- **Environment Variables:** `SCHEMA_MODE` (`BILINGUAL_NATIVE` | `STRICT_ENVELOPE`), `NO_GCE_CHECK` (`true` for offline credential fallback), `GOOGLE_APPLICATION_CREDENTIALS`.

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
