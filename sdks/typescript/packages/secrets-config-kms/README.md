# @cloud-migration-bridges/secrets-config-kms

Stage 2 source-compatible AWS Secrets Manager, AWS SSM Parameter Store, AWS KMS, Azure Key Vault, and Azure App Configuration TypeScript wrappers backed directly by Cloud Secret Manager (`@google-cloud/secret-manager`) and Cloud KMS (`@google-cloud/kms`) with principal-scoped caching and 4-layer audit attribution.

## Installation

See [`sdks/typescript/README.md`](../../README.md#consumer-installation) for workspace, `pnpm pack` tarball, and `file:` + `overrides` consumer installation flows.

```bash
# In-repo workspace build & pack
cd ../..
pnpm install --frozen-lockfile
pnpm run build
pnpm --dir packages/core pack --pack-destination /tmp/cmb-ts-tarballs
pnpm --dir packages/secrets-config-kms pack --pack-destination /tmp/cmb-ts-tarballs

# Once published to npm:
pnpm add @cloud-migration-bridges/secrets-config-kms
```

## Quick Start

> **Note (`pnpm`):** Because these clients accept instantiated `@google-cloud/secret-manager` / `@google-cloud/kms` clients and `pnpm` does not hoist transitive dependencies, external `pnpm` apps that import them directly must add them to their own `package.json` (`pnpm add '@google-cloud/secret-manager@^8.0.0' '@google-cloud/kms@^6.0.0'`).

```ts
import { KeyManagementServiceClient } from "@google-cloud/kms";
import { SecretManagerServiceClient } from "@google-cloud/secret-manager";
import {
  CertificateClient,
  ConfigurationClient,
  KMSClient,
  KeyClient,
  SSMClient,
  SecretClient,
  SecretsManagerClient,
} from "@cloud-migration-bridges/secrets-config-kms";

const smNative = new SecretManagerServiceClient();
const kmsNative = new KeyManagementServiceClient();

const secrets = new SecretsManagerClient(smNative, { projectId: "my-gcp-project" });
const ssm = new SSMClient(smNative, { projectId: "my-gcp-project" });
const appConfig = new ConfigurationClient(smNative, { projectId: "my-gcp-project" });
const kms = new KMSClient(kmsNative);
const kvSecrets = new SecretClient(smNative, { projectId: "my-gcp-project" });
const kvKeys = new KeyClient(kmsNative);
const kvCerts = new CertificateClient(smNative, { projectId: "my-gcp-project" });

await secrets.withAuditActor({ actor: "payments-api", oid: "svc-payments" }, async () => {
  await secrets.createSecret({ Name: "prod/db/password", SecretString: "s3cr3t" });
  const secret = await secrets.getSecretValue({ SecretId: "prod/db/password" });
  await ssm.putParameter({ Name: "/prod/api/endpoint", Value: "https://api.example.com", Type: "String" });
  const param = await ssm.getParameter({ Name: "/prod/api/endpoint", WithDecryption: true });
  console.log(secret["Name"], param["Parameter"]);

  await kvSecrets.setSecret("api-token", "tok-value");
  const kvSecret = await kvSecrets.getSecret("api-token");
  console.log("Key Vault secret:", kvSecret.name);
  void kvKeys;
  void kvCerts;

  await appConfig.setConfigurationSetting({
    key: "feature.checkout",
    value: "enabled",
    label: "prod",
  });
  const cfg = await appConfig.getConfigurationSetting("feature.checkout", "prod");
  console.log("Setting:", cfg?.value);

  const keyName = "projects/my-gcp-project/locations/global/keyRings/app/cryptoKeys/dek";
  const enc = await kms.encrypt({
    KeyId: keyName,
    Plaintext: new TextEncoder().encode("sensitive-payload"),
    EncryptionContext: { service: "payments" },
  });
  const dec = await kms.decrypt({
    CiphertextBlob: enc.CiphertextBlob,
    EncryptionContext: { service: "payments" },
  });
  console.log("Decrypted:", dec.Plaintext.toString("utf8"));
});

// Stage 3 escape hatches to @google-cloud/secret-manager and @google-cloud/kms:
console.log(Boolean(secrets.native), Boolean(kms.native));
```

## Key Exports & Features

- **Clients (20 GA Operations):**
  - **AWS Secrets Manager (`SecretsManagerClient`):** `createSecret`, `putSecretValue`, `getSecretValue`, `deleteSecret`
  - **AWS SSM Parameter Store (`SSMClient`):** `putParameter`, `getParameter`, `deleteParameter`
  - **AWS KMS (`KMSClient`):** `encrypt`, `decrypt`, `generateDataKey`, `sign`
  - **Azure Key Vault (`SecretClient`, `KeyClient`, `CertificateClient`):** `SecretClient.setSecret`, `SecretClient.getSecret`, `KeyClient.getKey`, `KeyClient.sign`, `CertificateClient.getCertificate`
  - **Azure App Configuration (`ConfigurationClient`):** `setConfigurationSetting`, `getConfigurationSetting`, `setReadOnly`, `deleteConfigurationSetting`
- **Helpers & Types:** `SecretsBridgeOptions`, `SSMParameterType`, `ConfigurationSetting`, `SecretsKmsError`, `KeyVaultError`, `appConfigSecretId`, `normalizeSecretName`, `canonicalAad`, `wrapGkms`, `unwrapGkms`, `PrincipalCache`.
- **Native Tier-A Bridge:** Uses `@cloud-migration-bridges/core` for `SchemaMode`, `BridgeClient.native`, `withAuditActor`, `forAuditActor`, and principal-isolated caching (`PrincipalCache`) without Wasm kernel overhead.

## Testing

```bash
cd ../..
pnpm --filter @cloud-migration-bridges/secrets-config-kms typecheck
pnpm --filter @cloud-migration-bridges/secrets-config-kms test
```

## Related Links

- [`sdks/typescript/README.md`](../../README.md)
- [`sdks/README.md`](../../../README.md)
- [`conformance/vectors/stage2-core.golden.json`](../../../../conformance/vectors/stage2-core.golden.json)
- [`conformance/vectors/tier-a/secrets-config-kms.golden.json`](../../../../conformance/vectors/tier-a/secrets-config-kms.golden.json)
- [`docs/specs/tier-1/11-secrets-config-kms.md`](../../../../docs/specs/tier-1/11-secrets-config-kms.md)
