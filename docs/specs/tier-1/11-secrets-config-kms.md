# Tier-1 Bridge Specification 11: Unified Secrets, Parameter Configuration & Cryptographic KMS (`secrets-config-kms`)

| Metadata | Value |
| :--- | :--- |
| **Bridge Slug** | `secrets-config-kms` |
| **Tier** | Tier-1 (Core Infrastructure & Security Primitives) |
| **Source Services** | AWS Secrets Manager, AWS Systems Manager (SSM) Parameter Store, AWS KMS, Azure Key Vault (Secrets, Keys, Certificates), Azure App Configuration |
| **Target GCP Services** | Google Cloud Secret Manager, Google Cloud Parameter Manager, Google Cloud KMS (Software & Cloud HSM), Cloud Firestore (optional prefix index) |
| **Stage 1 Binary** | `ghcr.io/mdhedley/cloud-migration-bridges/secrets-config-kms` (Go 1.24, distroless, `<28 MB`) |
| **Terraform Module** | `//terraform/modules/secrets-config-kms` |
| **Default Data Mode** | `BILINGUAL_NATIVE` (`STRICT_ENVELOPE` opt-in) |
| **Default Identity & Audit Mode** | `FEDERATED_PRINCIPAL` (`VERIFIED_HMAC_MAPPING` & `127.0.0.1`-only `WORKLOAD_PASSTHROUGH` supported; `audit_profile = "compliance_strict"`) |

---

## 1. Executive Summary & Architectural Goals

Secrets, hierarchical application configuration, and cryptographic key management sit on the critical startup and request path of virtually every cloud workload. Migrating these primitives manually typically forces invasive code changes across startup bootstrappers, database credential rotators, configuration watchers, feature-flag evaluators, and envelope-encryption pipelines.

The **`secrets-config-kms`** bridge consolidates five source security and configuration APIs—**AWS Secrets Manager**, **AWS SSM Parameter Store**, **AWS KMS**, **Azure Key Vault**, and **Azure App Configuration**—into a single, ultra-lightweight Go runtime proxy (Stage 1) and five-language source-compatible SDK suite (Stage 2) backed by **Google Cloud Secret Manager**, **Google Cloud Parameter Manager**, and **Google Cloud KMS**.

### 1.1 Three-Stage Evolution Path

```mermaid
flowchart LR
    subgraph Stage1["Stage 1: Zero-Code Wire Bridge"]
        A1["Unmodified App (AWS/Azure SDKs)"] -->|"SigV4 (STS) or Entra Bearer JWT"| S1["Go Bridge (:8091, FEDERATED_PRINCIPAL)"]
        S1 -->|"Verified Federated Principal + Audit Metadata"| GCP["GCP Secret Manager / Parameter Manager / Cloud KMS"]
    end

    subgraph Stage2["Stage 2: Source-Compatible Wrapper SDKs"]
        A2["App + Bridge SDK (PY/TS/Java/C#/Go)"] -->|"Same Signatures + with_audit_actor + .native"| GCP2["GCP Secret Manager / Parameter Manager / Cloud KMS"]
    end

    subgraph Stage3["Stage 3: Pure Native GCP"]
        A3["Idiomatic GCP App"] -->|"Official Google Cloud SDKs"| GCP3["Same Live GCP Secrets, Parameters & KMS Keys"]
    end

    Stage1 ==>|"Incremental Refactor"| Stage2
    Stage2 ==>|"Remove Wrapper"| Stage3
```

1. **Stage 1 (Zero-Code Wire-Protocol Bridge)**: Applications keep their existing `boto3`, `@aws-sdk/*`, AWS Java/.NET/Go SDKs, or `@azure/keyvault-*` / `@azure/app-configuration` SDKs unchanged. Pointing endpoint environment variables at the Go bridge (`http://127.0.0.1:8091` or VPC-internal `cloud_run_internal` gateway) cryptographically verifies caller identity (`FEDERATED_PRINCIPAL` default) and translates JSON-RPC 1.1 and Azure REST calls into native GCP gRPC RPCs with end-to-end **Cloud Audit Log principal attribution**.
2. **Stage 2 (Source-Compatible Wrapper Libraries + `.native`)**: Libraries in **Python, TypeScript/Node.js, Java, C#/.NET, and Go** eliminate the HTTP proxy hop (Python and TypeScript provide drop-in `SecretsManagerClient` / `SSMClient` / `KMSClient` / `ConfigurationClient` wrappers; Java, C#/.NET, and Go provide idiomatic `BridgeClient` wrappers without pulling upstream AWS/Azure SDK dependencies), preserve scoped actor attribution (`with_audit_actor` / `WithAuditActor`) and principal-partitioned TTL caching, and expose `.native` / `.nativeClient()` / `.NativeClient` / `.Native()` escape hatches returning the underlying Google Cloud SDK clients. See [`sdks/README.md`](../../../sdks/README.md#consumer-installation-pre-registry-050) for pre-registry `v0.5.0` local/Git install instructions and [`examples/quickstart-secrets-kms/README.md`](../../../examples/quickstart-secrets-kms/README.md) for a runnable quickstart.
3. **Stage 3 (Native GCP SDK)**: Applications call `SecretManagerServiceClient`, `ParameterManagerClient`, and `KeyManagementServiceClient` directly against the **exact same live GCP resources** provisioned in Stage 1—with zero data migration, zero secret rotation downtime, and zero re-encryption ETL when running in default `BILINGUAL_NATIVE` mode.

### 1.2 Identity, Cryptographic Non-Repudiation & Architectural Boundaries

Because KMS keys and secrets govern crown-jewel credentials and regulated data (PCI-DSS, HIPAA, SOC 2, FedRAMP), `secrets-config-kms` implements the repository-wide **3-Mode Identity & Cloud Audit Architecture** (see [`06-identity-and-audit-architecture.md`](../../architecture/06-identity-and-audit-architecture.md)):

- **`AUTH_MODE=FEDERATED_PRINCIPAL` (Recommended Default for KMS, Secrets, Key Vault & `cloud_run_internal` Gateways)**:
  - **Azure Key Vault & App Configuration**: Cryptographically verifies `Authorization: Bearer <JWT>` signatures, `iss`, `aud`, and `exp` against cached Entra ID / OIDC JWKS keys and exchanges the verified token via **GCP Workforce / Workload Identity Federation** (`sts.googleapis.com/v1/token`). Secret Manager and Cloud KMS Data Access Audit Logs (`cloudaudit.googleapis.com/data_access`) natively record `authenticationInfo.principalSubject` (e.g., `principal://.../subject/alice@corp.com`)!
  - **AWS KMS, Secrets Manager & SSM**: Built-in **STS Identity Broker** (`AssumeRoleWithWebIdentity` / `AssumeRole`) validates the caller's OIDC JWT or workload policy, mints short-lived `ASIA...` credentials + Cloud KMS AES-256-GCM AEAD-sealed `X-Amz-Security-Token`, and **cryptographically verifies every request's SigV4 `AWS4-HMAC-SHA256` signature** (`±5m` replay window + SHA-256 body hash) before invoking GCP with `X-Goog-Request-Reason` + the locked `bridge.audit.v1` immutable audit sink.
- **`AUTH_MODE=VERIFIED_HMAC_MAPPING` (Legacy Static Key / Multi-Caller Gateways)**: Recomputes and verifies AWS SigV4 (`AKIA...`) or Azure App Configuration `HMAC-SHA256` signatures against verifier keys stored in GCP Secret Manager, impersonating a dedicated per-caller GCP Service Account (`iamcredentials.googleapis.com`) on outbound RPCs.
- **`AUTH_MODE=WORKLOAD_PASSTHROUGH` (Explicit Opt-In Restricted Strictly to `127.0.0.1`)**: Skips per-request SigV4/JWT verification for headless single-tenant background workers over loopback socket isolation (`127.0.0.1`), executing as the pod's attached GCP Workload Identity (ADC). **Refuses to boot on `0.0.0.0` without explicit break-glass override.**
- **No DNS Hijacking, No Private CA MITM, No Dual-Write**: Connectivity relies strictly on official SDK endpoint environment variables; runtime scope is 100% GCP-target translation.
- **Control Plane Boundary**: Production deployments default to `AUTO_PROVISION_DEV=false` (100% Data Plane + Read/Discovery Control Plane; DDL owned by Terraform). Setting `AUTO_PROVISION_DEV=true` enables idempotent `Create*`/`Delete*` for dev/test.

---

## 2. Connectivity, Multiplexing & Endpoint Configuration

### 2.1 Environment Variable Overrides

#### AWS Workloads
```bash
# Service-specific overrides (including built-in STS Identity Broker for FEDERATED_PRINCIPAL!)
AWS_ENDPOINT_URL_STS=http://127.0.0.1:8091
AWS_ENDPOINT_URL_SECRETS_MANAGER=http://127.0.0.1:8091
AWS_ENDPOINT_URL_SSM=http://127.0.0.1:8091
AWS_ENDPOINT_URL_KMS=http://127.0.0.1:8091
AWS_DEFAULT_REGION=us-east-1

# In FEDERATED_PRINCIPAL mode: SDK uses AWS_WEB_IDENTITY_TOKEN_FILE or AssumeRoleWithWebIdentity automatically!
# In WORKLOAD_PASSTHROUGH mode (127.0.0.1 headless workers only): static local placeholders satisfy SDK pre-flight:
# AWS_ACCESS_KEY_ID=gcp-bridge-local
# AWS_SECRET_ACCESS_KEY=gcp-bridge-local
```

#### Azure Workloads
```bash
# Azure Key Vault URL override (OnBehalfOfCredential / WorkloadIdentityCredential passes real Entra Bearer JWTs!)
AZURE_KEYVAULT_URL=http://127.0.0.1:8091
KEYVAULT_DISABLE_CHALLENGE_RESOURCE_VERIFICATION=true

# Azure App Configuration endpoint (Entra Bearer token via AzureAppConfigurationClient, or HMAC connection string in VERIFIED_HMAC_MAPPING)
AZURE_APPCONFIG_ENDPOINT=http://127.0.0.1:8091
```

> [!NOTE]
> Official Azure Key Vault SDKs (`@azure/keyvault-*`, `Azure.Security.KeyVault.*`, `azure-keyvault-*`) either attach a `Bearer` token directly (when `disableChallengeResourceVerification=true` on loopback HTTP) or send an initial unauthenticated probe expecting `401 Unauthorized` with `WWW-Authenticate: Bearer authorization="https://login.microsoftonline.com/<tenant>", resource="https://vault.azure.net"`. The Go bridge returns the exact configured `oidc_issuer` challenge on unauthenticated probes and cryptographically verifies the resulting `Bearer <JWT>` against cached JWKS keys in `FEDERATED_PRINCIPAL` mode!

### 2.2 Single-Port Wire-Protocol Router

The Go server listens on `127.0.0.1:8091` (or `0.0.0.0:8091` in `cloud_run_internal` gateway deployments) and dispatches requests in `O(1)` time:

| Inbound Matcher | Source Protocol | Dispatched Handler |
| :--- | :--- | :--- |
| Form `Action=AssumeRole*` / `Action=GetCallerIdentity` | AWS STS Query XML (`2011-06-15`) | Built-in `bridgecore` STS Identity Broker (`ASIA...` + AEAD `SessionToken`) |
| Header `X-Amz-Target: secretsmanager.*` | AWS JSON 1.1 (`application/x-amz-json-1.1`) | Sub-Bridge 11A (AWS Secrets Manager) |
| Header `X-Amz-Target: AmazonSSM.*` | AWS JSON 1.1 (`application/x-amz-json-1.1`) | Sub-Bridge 11B (AWS SSM Parameter Store) |
| Header `X-Amz-Target: TrentService.*` | AWS JSON 1.1 (`application/x-amz-json-1.1`) | Sub-Bridge 11C (AWS KMS) |
| Path `/secrets*`, `/deletedsecrets*`, `/keys*`, `/certificates*` + `?api-version=` | Azure Key Vault REST (`7.4`, `7.5`, `7.6`, `2025-07-01`) | Sub-Bridge 11D (Azure Key Vault) |
| Path `/kv*`, `/locks*`, `/labels*`, `/revisions*` | Azure App Configuration REST (`api-version=1.0` / `2023-11-01`) | Sub-Bridge 11E (Azure App Configuration) |
| Path `/_bridge/healthz`, `/_bridge/readyz`, `/_bridge/metrics` | Internal Observability | Health & OpenTelemetry Prometheus Exporter |

---

## 3. Deep Protocol & Data Model Specifications

### 3.1 Sub-Bridge 11A: AWS Secrets Manager -> GCP Secret Manager

#### 3.1.1 Secret Name & ARN Normalization (`/` Character Constraints)
AWS Secrets Manager permits secret names matching `^[a-zA-Z0-9/_+=.@-]{1,512}$` (commonly hierarchical paths like `prod/payments/stripe-secret-key`) as well as full ARNs containing a random 6-character hyphenated suffix (`arn:aws:secretsmanager:us-east-1:123456789012:secret:prod/payments/stripe-secret-key-Ab12Cd`).

**Google Cloud Secret Manager** strictly constrains `secret_id` to **`^[a-zA-Z0-9_-]{1,255}$`**—slashes (`/`), dots (`.`), `@`, `+`, and `=` are rejected with `INVALID_ARGUMENT`.

To guarantee deterministic, collision-free lookup across Stage 1, Stage 2, and Stage 3 without requiring an external lookup table on hot `GetSecretValue` reads, the bridge implements **Bijective Identifier Normalization** controlled by `SECRET_SLASH_STRATEGY` (default: `DOUBLE_UNDERSCORE`):

| `SECRET_SLASH_STRATEGY` | Transformation Rule | Example Input (`SecretId`) | GCP `secret_id` | Collision Analysis |
| :--- | :--- | :--- | :--- | :--- |
| `DOUBLE_UNDERSCORE` (**Default**) | `/` -> `__`, `.` -> `_dot_`, `@` -> `_at_`, `+` -> `_plus_`, `=` -> `_eq_` | `prod/payments/stripe-key` | `prod__payments__stripe-key` | **Collision-free** between `prod/stripe-key` (`prod__stripe-key`) and `prod-stripe-key` (`prod-stripe-key`). |
| `HYPHEN` (Opt-in human-friendly) | `/` -> `-`, `.` -> `-` | `prod/payments/stripe_key` | `prod-payments-stripe_key` | Clean kebab-case IDs when organizational naming standards forbid `/` vs `-` ambiguity. |

**ARN Resolution Algorithm**:
1. If `SecretId` begins with `arn:aws:secretsmanager:`, parse the `:secret:` resource suffix (e.g., `prod/payments/stripe-key-Ab12Cd`).
2. Normalize the full suffix and check local metadata/version cache or GCP Secret Manager.
3. If `NOT_FOUND` and suffix matches `^(.+)-[A-Za-z0-9]{6}$`, strip the trailing 7-character AWS ARN random suffix, normalize `Group(1)` (`prod__payments__stripe-key`), and resolve against GCP Secret Manager.
4. Store the original unnormalized AWS name in GCP Secret `annotations` (`aws-bridge/original-name: "prod/payments/stripe-key"`) so `ListSecrets` and `DescribeSecret` reconstruct exact AWS names and synthesized ARNs (`arn:aws:secretsmanager:{region}:{project_number}:secret:{original_name}`).

#### 3.1.2 Staging Labels (`AWSCURRENT`, `AWSPREVIOUS`) & `VersionId` Mapping
AWS Secrets Manager tracks mutable staging labels (`AWSCURRENT`, `AWSPREVIOUS`, `AWSPENDING`, or custom strings) and UUID `VersionId` (`ClientRequestToken`) per version. GCP Secret Manager provides monotonically increasing integer version IDs (`1`, `2`, `3`, ..., plus the reserved `latest` alias) and native **`version_aliases`** (`map<string, int64>`, up to 50 aliases per secret, matching `^[a-z][a-z0-9_-]{0,61}[a-z0-9]$`).

| AWS Secrets Manager Concept | GCP Secret Manager Representation | Read/Write Behavior |
| :--- | :--- | :--- |
| `VersionStage = "AWSCURRENT"` (or omitted) | Version alias `awscurrent` (fallback: `latest` when `awscurrent` alias is absent on native Stage 3 secrets!) | `GetSecretValue` with no `VersionId`/`VersionStage` first checks if `awscurrent` alias is pinned; by default in `BILINGUAL_NATIVE`, if no explicit rotation stage override exists, accesses `versions/latest` directly in **1 RPC**! |
| `VersionStage = "AWSPREVIOUS"` | Version alias `awsprevious` -> `<int64_version>` | Atomically updated via `UpdateSecret` (`updateMask = "versionAliases"`) whenever `PutSecretValue` promotes a new `AWSCURRENT` version. |
| Custom `VersionStage` (e.g. `AWSPENDING`) | Version alias `stage-<lowercase_normalized>` -> `<int64_version>` | Supports multi-step Lambda/Cloud Run database credential rotation (`createSecret` -> `setSecret` -> `testSecret` -> `finishSecret` via `UpdateSecretVersionStage`). |
| `VersionId` (`ClientRequestToken` UUID) | Version alias `vid-<uuid_lowercase>` -> `<int64_version>` | Ensures idempotent retries of `PutSecretValue(ClientRequestToken=...)` and `O(1)` lookup on `GetSecretValue(VersionId=...)` without listing versions. When version count exceeds 20, oldest `vid-*` aliases are garbage-collected while keeping `awscurrent`, `awsprevious`, and `awspending`. |

#### 3.1.3 Supported Operations Matrix (AWS Secrets Manager)

| AWS Action | Plane | Prod (`AUTO_PROVISION_DEV=false`) | GCP Secret Manager RPC(s) |
| :--- | :--- | :--- | :--- |
| `GetSecretValue` | Data | **Supported** | `AccessSecretVersion` (`projects/{p}/secrets/{s}/versions/{v_or_alias}`) |
| `PutSecretValue` | Data | **Supported** | `AddSecretVersion` + conditional `UpdateSecret` (`version_aliases` shift `awscurrent` -> `awsprevious`) |
| `UpdateSecretVersionStage` | Data | **Supported** | `GetSecret` + `UpdateSecret` (`version_aliases` atomic ETag optimistic concurrency) |
| `DescribeSecret` | Control (Read) | **Supported** | `GetSecret` + `ListSecretVersions` (populates `VersionIdsToStages`) |
| `ListSecrets` | Control (Read) | **Supported** | `ListSecrets` (supports `Filters` on `name`, `tag-key`, `tag-value` translated to GCP `filter`) |
| `ListSecretVersionIds` | Control (Read) | **Supported** | `ListSecretVersions` |
| `BatchGetSecretValue` | Data | **Supported** | Bounded concurrent worker pool (`errgroup`, max 10 in-flight) calling cached `AccessSecretVersion` |
| `GetRandomPassword` | Data | **Supported** | Executed locally in Go sidecar via `crypto/rand` honoring `PasswordLength`, `ExcludeCharacters`, `RequireEachIncludedType` |
| `CreateSecret` / `UpdateSecret` / `DeleteSecret` / `RestoreSecret` / `TagResource` | Control (Write) | **`dev_only`** (`AccessDeniedException` in prod) | `CreateSecret` + `AddSecretVersion` / `DeleteSecret` / `UpdateSecret` (`labels`) |

---

### 3.2 Sub-Bridge 11B: AWS SSM Parameter Store -> GCP Parameter Manager & Secret Manager

AWS SSM Parameter Store combines plain configuration (`String`, `StringList`), encrypted secrets (`SecureString`), versioned history (`GetParameter(Name="/app/cfg:3")`), parameter labels, and **hierarchical path queries** (`GetParametersByPath(Path="/app/prod", Recursive=true)`).

#### 3.2.1 Storage Routing by Parameter Type
- **`String` & `StringList` -> Google Cloud Parameter Manager (`parametermanager.googleapis.com`)**:
  - Parameter IDs normalized identically (`/` -> `__`, stripping leading `/` as `lead__` or deterministic `p__app__prod__db_host` configurable via `SSM_STRIP_LEADING_SLASH=true` -> `app__prod__db_host`).
  - `String` payload stored as raw UTF-8 bytes (`ParameterFormat = UNFORMATTED`, or `JSON` when valid JSON and configured).
  - `StringList` payload stored as raw comma-separated UTF-8 string (`"subnet-a,subnet-b,subnet-c"`) in `BILINGUAL_NATIVE`, matching AWS SSM wire responses directly.
- **`SecureString` -> Google Cloud Secret Manager (`secretmanager.googleapis.com`)**:
  - Stored in GCP Secret Manager (encrypted at rest via Google-managed keys or CMEK `CryptoKey` matching SSM `KeyId`).
  - A lightweight metadata stub or label (`bridge_type: "secure_string"`) is maintained so `GetParametersByPath` discovers `SecureString` entries alongside `String` parameters:
    - When `WithDecryption = true`: Bridge calls `AccessSecretVersion` and returns plaintext `Value`.
    - When `WithDecryption = false`: Bridge does **not** decrypt or expose secret bytes; returns masked metadata/version descriptor per AWS SSM semantics.

#### 3.2.2 Fast Hierarchical Prefix Queries (`GetParametersByPath`)
GCP Secret Manager and Parameter Manager do not natively organize resources into POSIX directory trees. Relying on `ListParameters` full-project scans degrades at `>1,000` parameters and consumes Control Plane `List` quotas. The bridge provides **Two-Tier Hierarchical Indexing**:

1. **Tier A — Native GCP Label Decomposition (Zero Extra Infrastructure, `<2,000` Parameters)**:
   - Every parameter path `/app/prod/payments/timeout` is stamped with hierarchical labels at creation time (via Terraform module):
     - `ssm_d1: "app"`, `ssm_d2: "prod"`, `ssm_d3: "payments"`, `ssm_depth: "4"`
   - Non-recursive `GetParametersByPath(Path="/app/prod", Recursive=false)` executes server-side GCP filter:
     `labels.ssm_d1="app" AND labels.ssm_d2="prod" AND labels.ssm_depth="3"`
   - Recursive `GetParametersByPath(Path="/app/prod", Recursive=true)` executes:
     `labels.ssm_d1="app" AND labels.ssm_d2="prod" AND labels.ssm_depth>="3"`
2. **Tier B — Optional Firestore Metadata Index (`SSM_INDEX_BACKEND=firestore`, `2,000–100,000+` Parameters)**:
   - Terraform provisions a Firestore collection `_bridge_ssm_index` storing `{ path, parentPath, gcpResource, paramType, latestVersion, updatedAt, labels }` (**never** storing secret values).
   - Recursive path queries execute a single composite-index range scan (`path >= "/app/prod/" AND path < "/app/prod0"`) in `<5 ms`, followed by parallel `singleflight`-cached `GetParameterVersion` / `AccessSecretVersion` data fetches (`MaxResults` max 10 per SSM page).

---

### 3.3 Sub-Bridge 11C: AWS KMS -> Google Cloud KMS

AWS KMS (`X-Amz-Target: TrentService.*`) presents two subtle cryptographic impedance mismatches when targeting Google Cloud KMS (`cloudkms.googleapis.com`):
1. **Self-Describing Ciphertext vs Explicit Key Resource Name**: AWS `Decrypt({ CiphertextBlob, EncryptionContext })` does **not** require `KeyId` because AWS embeds key version routing headers inside `CiphertextBlob`. Google Cloud KMS `DecryptRequest` **requires** `name = "projects/{p}/locations/{l}/keyRings/{kr}/cryptoKeys/{ck}"`.
2. **Unordered `EncryptionContext` Map vs Raw Byte `additional_authenticated_data` (AAD)**: AWS accepts `map<string, string>` (`EncryptionContext`); Google Cloud KMS accepts raw `bytes` (`additional_authenticated_data`, max 64 KiB).

#### 3.3.1 Deterministic `EncryptionContext` -> Canonical AAD Serialization
Both Stage 1 (Go bridge), Stage 2 (5-language SDKs), and Stage 3 (native GCP apps) follow a **locked 4-rule canonicalization contract**:
1. If `EncryptionContext` is `null` or empty (`len == 0`), pass `additional_authenticated_data = nil` (empty byte slice).
2. Otherwise, sort all map keys in ascending **lexicographical UTF-8 byte order**.
3. Encode as compact RFC 8785 (JCS) canonical JSON object with **no extra whitespace** and minimal string escaping: `{"account_id":"123456","purpose":"pii-token","tenant":"acme"}`.
4. Pass the resulting UTF-8 bytes as Cloud KMS `additional_authenticated_data` (and `additional_authenticated_data_crc32c` verified end-to-end!).

Any modification, omission, or addition of a single key/value pair during `Decrypt` produces different AAD bytes, causing Cloud KMS hardware/software AES-256-GCM authentication tag verification to fail—which the bridge maps directly to `InvalidCiphertextException` (HTTP 400).

#### 3.3.2 `CiphertextBlob` Framing: `BILINGUAL_NATIVE` vs `STRICT_ENVELOPE`

```mermaid
flowchart TD
    DecReq["AWS KMS Decrypt(CiphertextBlob, KeyId?, EncryptionContext?)"] --> CheckMagic{"Starts with 5-byte magic 'GKMS\\x01'?"}
    CheckMagic -->|"Yes (STRICT_ENVELOPE or Multi-Key Header)"| Unpack["Extract uint16 KeyRef ('loc/ring/key') + Raw Cloud KMS Ciphertext"]
    CheckMagic -->|"No (Raw BILINGUAL_NATIVE Cloud KMS Ciphertext)"| HasKeyId{"Was KeyId provided in DecryptRequest?"}
    HasKeyId -->|"Yes"| ResolveKey["Resolve KeyId / Alias via KMS_KEY_MAP"]
    HasKeyId -->|"No"| TryDefault["Use DEFAULT_KMS_CRYPTO_KEY (or <=3 configured ring keys)"]
    Unpack --> CallGCP["Cloud KMS Decrypt(name, rawCiphertext, canonicalAAD, crc32c)"]
    ResolveKey --> CallGCP
    TryDefault --> CallGCP
    CallGCP -->|"Success + Verify Plaintext CRC32C"| ReturnPT["Return { Plaintext, KeyId, EncryptionAlgorithm }"]
    CallGCP -->|"INVALID_ARGUMENT / AAD Mismatch"| ErrInvalid["Return HTTP 400 InvalidCiphertextException"]
```

- **`BILINGUAL_NATIVE` Mode (Default when `KeyId` is supplied on `Decrypt` or a single `DEFAULT_KMS_CRYPTO_KEY` serves the workload)**:
  - `Encrypt` and `GenerateDataKey` return the **exact, unmodified `EncryptResponse.ciphertext` bytes** from Google Cloud KMS!
  - Stage 3 native GCP code calling `kmsClient.Decrypt(ctx, &kmspb.DecryptRequest{Name: keyName, Ciphertext: blob, AdditionalAuthenticatedData: aad})` decrypts Stage 1/2 ciphertexts **directly with zero byte stripping**.
- **`STRICT_ENVELOPE` Mode (`KMS_CIPHERTEXT_MODE=SELF_DESCRIBING`, recommended when an application encrypts across dozens of KMS keys and calls `Decrypt(CiphertextBlob)` without `KeyId`)**:
  - Prepends a compact binary envelope header before the Cloud KMS ciphertext:
    ```text
    +-------------------+---------------------+-----------------------------------+-------------------------------+
    | Magic (5 bytes)   | KeyRefLen (2 bytes) | KeyRef UTF-8 (N bytes)            | Raw Cloud KMS Ciphertext      |
    | 0x47 4B 4D 53 01  | uint16 big-endian   | "{location}/{keyRing}/{cryptoKey}"| (Protobuf/Tink KMS blob)      |
    | ("GKMS\x01")      |                     |                                   |                               |
    +-------------------+---------------------+-----------------------------------+-------------------------------+
    ```
  - **Universal Read Compatibility**: Regardless of which write mode is active, `Decrypt` and `ReEncrypt` **always inspect the first 5 bytes**. If `GKMS\x01` is present, the bridge extracts `KeyRef` in `O(1)` time (validating that if the caller *also* supplied `KeyId` in `DecryptRequest`, the resolved key matches—otherwise returning `IncorrectKeyException` exactly like AWS KMS!).

#### 3.3.3 `GenerateDataKey`, Asymmetric Signing & Zero-RPC Local `Verify`

| AWS KMS Operation | Cloud KMS Execution Strategy | Integrity & Security Notes |
| :--- | :--- | :--- |
| `Encrypt` | `CloudKMS.Encrypt` (`GOOGLE_SYMMETRIC_ENCRYPTION`) or local cached PEM `RSA-OAEP` for asymmetric keys | Verifies `plaintext_crc32c` and `ciphertext_crc32c` on every hop. |
| `Decrypt` | `CloudKMS.Decrypt` (symmetric) or `CloudKMS.AsymmetricDecrypt` (RSA-OAEP) | Zeroes plaintext byte buffers immediately after HTTP response serialization. |
| `GenerateDataKey` / `GenerateDataKeyWithoutPlaintext` | Generates 32-byte (`AES_256`) or 16-byte (`AES_128`) DEK via FIPS-compliant `crypto/rand` (`GOEXPERIMENT=boringcrypto`), calls `CloudKMS.Encrypt(DEK, canonicalAAD)` | Returns `{ Plaintext, CiphertextBlob, KeyId }`. For `WithoutPlaintext`, discards DEK immediately without serializing `Plaintext`. |
| `ReEncrypt` | `CloudKMS.Decrypt(Source)` -> `CloudKMS.Encrypt(Destination, DestinationEncryptionContext)` | Plaintext transits exclusively inside Go sidecar memory (`mlock` supported) over loopback. |
| `Sign` | `CloudKMS.AsymmetricSign` (or `MacSign` for `HMAC_*` keys!) | If `MessageType == "RAW"`, hashes locally in Go with SHA-256/384/512 matching `SigningAlgorithm` before sending `Digest` to Cloud KMS (unless algorithm requires raw input like Ed25519/PureEdDSA or HMAC). |
| `Verify` | **Local In-Memory Public Key Verification** (`GetPublicKey` cached per `CryptoKeyVersion` with 1h TTL) or `CloudKMS.MacVerify` for HMAC | Cloud KMS intentionally omits a remote asymmetric `Verify` RPC because public-key verification is faster and free locally. The Go bridge parses PEM into `crypto/rsa` / `crypto/ecdsa` and verifies `RSASSA_PSS_*`, `RSASSA_PKCS1_V1_5_*`, and `ECDSA_*` in `<0.1 ms` with **zero KMS RPC cost**! |
| `GetPublicKey` / `DescribeKey` / `ListKeys` / `ListAliases` | `CloudKMS.GetPublicKey` (PEM -> DER `SubjectPublicKeyInfo` bytes) / `GetCryptoKey` / `KMS_KEY_MAP` | Maps Cloud KMS `purpose` & `versionTemplate.algorithm` to AWS `KeyUsage` (`ENCRYPT_DECRYPT`, `SIGN_VERIFY`, `GENERATE_VERIFY_MAC`) and `KeySpec`. |

---

### 3.4 Sub-Bridge 11D: Azure Key Vault -> GCP Secret Manager & Cloud KMS

Azure Key Vault exposes REST sub-collections under `?api-version=7.4|7.5|7.6|2025-07-01`:

1. **Secrets (`/secrets/{secret-name}/{secret-version}`) -> GCP Secret Manager**:
   - **Zero-Mangling Name Compatibility**: Azure Key Vault enforces `^[0-9a-zA-Z-]+$` (1–127 chars), which is a strict subset of GCP Secret Manager's `^[a-zA-Z0-9_-]{1,255}$`. Secret names map **1:1 with zero transformation** in `BILINGUAL_NATIVE` mode!
   - `GET /secrets/{name}` or `GET /secrets/{name}/` resolves `versions/latest`. `GET /secrets/{name}/{version}` maps numeric GCP version IDs (and hex-padded 32-char Key Vault version aliases if created via `STRICT_ENVELOPE`).
   - `PUT /secrets/{name}` adds a new GCP Secret Version (creating the parent Secret only if `AUTO_PROVISION_DEV=true`, else requiring the secret container to exist via Terraform) and stores `contentType`, `attributes.exp`, and `attributes.nbf` in version annotations/cache. If `attributes.exp` is in the past or `enabled == false`, enforces Key Vault expiry/disabled semantics (`403 Forbidden` on `GetSecret` if disabled).
2. **Keys (`/keys/{key-name}/{key-version}/encrypt|decrypt|wrapkey|unwrapkey|sign|verify`) -> Google Cloud KMS**:
   - `GET /keys/{name}/{version}` fetches Cloud KMS `GetPublicKey` (for RSA/EC) or `GetCryptoKeyVersion` (for symmetric/oct) and constructs a compliant RFC 7517 **JSON Web Key (`JsonWebKey`)** (`kty: "RSA"|"EC"|"oct"`, base64url `n`, `e`, `crv`, `x`, `y`, `key_ops`, `kid`).
   - Cryptographic operations translate JWA algorithms (`RSA-OAEP-256`, `RSA-OAEP`, `A256GCM` with `iv`/`aad`/`tag`, `PS256`/`RS256`/`ES256`/`ES384`/`ES512`) to Cloud KMS `AsymmetricDecrypt`, `Encrypt`/`Decrypt`, `AsymmetricSign`, and cached-PEM local `RSA-OAEP` encryption / signature verification.
3. **Certificates (`/certificates/{cert-name}/{cert-version}`) -> GCP Secret Manager (+ Optional Cloud KMS Key)**:
   - In Azure Key Vault, a certificate exposes three linked resources: `/certificates/{name}` (X.509 metadata + DER `cer`), `/secrets/{name}` (downloadable PEM or base64 PKCS#12 PFX bundle containing cert chain + private key for TLS listeners), and `/keys/{name}` (signing/decrypting key).
   - Bridge stores the PEM/PKCS#12 bundle in GCP Secret Manager (`cert--{name}` or `{name}`) and parses X.509 leaf attributes (`x5t` SHA-1 thumbprint, `subject`, `ekus`, `notBefore`, `expires`) on load so `CertificateClient.GetCertificate` and `SecretClient.GetSecret` both succeed seamlessly.

---

### 3.5 Sub-Bridge 11E: Azure App Configuration -> GCP Parameter Manager & Secret Manager

| Azure App Configuration Feature | Request Signature | GCP Translation |
| :--- | :--- | :--- |
| Key-Value Enumeration | `GET /kv?key=app:*&label=prod` | Lists parameters matching normalized prefix & label filter (`\0` null label -> `default` label), supporting RFC 5988 `Link: <...>; rel="next"` pagination. |
| Sentinel Key Conditional Poll | `GET /kv/app:sentinel?label=prod` with `If-None-Match: "<etag>"` | Computes deterministic ETag from GCP `ParameterVersion.update_time` / CRC32C; returns **`304 Not Modified`** with `<1 ms` cached check when unchanged, powering dynamic hot-reload in `.NET` `IConfigurationRefresher` and Spring Cloud Azure! |
| Key Vault Reference | `content_type: "application/vnd.microsoft.appconfig.keyvaultref+json;charset=utf-8"` | Preserves `{"uri":"https://{vault}/secrets/{secretName}"}` JSON so SDKs automatically chain into Sub-Bridge 11D (`GET /secrets/{secretName}`) backed by GCP Secret Manager. |
| Feature Flags | `key: ".appconfig.featureflag/{flagId}"`, `content_type: "application/vnd.microsoft.appconfig.ff+json;charset=utf-8"` | Stored verbatim as JSON in GCP Parameter Manager (`ff__{flagId}`), preserving `enabled`, `conditions.client_filters` (`Microsoft.Percentage`, `Microsoft.Targeting`, `Microsoft.TimeWindow`) for 100% client-side evaluator fidelity. |
| Read-Only Locks | `PUT /locks/{key}` / `DELETE /locks/{key}` | Updates parameter label `bridge_locked: "true"`; subsequent `PUT /kv/{key}` or `DELETE /kv/{key}` returns HTTP `409 Conflict` until unlocked. |

---

## 4. Data Representation Modes: `BILINGUAL_NATIVE` vs `STRICT_ENVELOPE`

| Dimension | `BILINGUAL_NATIVE` (**Default**) | `STRICT_ENVELOPE` (Opt-In) |
| :--- | :--- | :--- |
| **Secret Manager Payload** | Raw UTF-8 bytes for `SecretString` / Key Vault `value`; raw bytes for `SecretBinary` (tagged via secret label `bridge_encoding=binary`). | JSON envelope `{"__v":1,"enc":"utf8\|b64","stages":[...],"crt":"...","ct":"...","exp":...,"data":"..."}`. |
| **Max Effective Secret Size** | **Full 64 KiB (65,536 bytes)**—100% parity with AWS Secrets Manager! | **~47 KiB** binary (~62 KiB UTF-8) due to JSON + Base64 framing overhead inside GCP's 64 KiB limit. |
| **Parameter Manager Payload** | Raw UTF-8 string, comma-delimited `StringList`, or raw Feature Flag JSON. | Wrapped JSON metadata envelope preserving per-version SSM labels and exact custom timestamps. |
| **KMS `CiphertextBlob`** | Raw Google Cloud KMS `ciphertext` bytes (auto-detects `GKMS\x01` on read if ever encountered). | `GKMS\x01` + `uint16(len)` + `"{loc}/{ring}/{key}"` + raw Cloud KMS `ciphertext` (enables `KeyId`-less `Decrypt` across unlimited KMS keys). |
| **Concurrent Stage 1 + Stage 3 Access** | **100% Seamless**: Stage 3 GCP apps call `AccessSecretVersion`, `GetParameterVersion`, and `KMS.Decrypt` directly with zero unwrapping logic. | Requires Stage 3 apps to strip the JSON/binary header (or run a post-migration unwrap job). |

---

## 5. Error Mapping Specification

| GCP gRPC Code | Condition / Detail | AWS Secrets Manager | AWS SSM | AWS KMS | Azure Key Vault / App Config |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `NOT_FOUND` | Secret / Parameter / Key does not exist | `400 ResourceNotFoundException` | `400 ParameterNotFound` | `400 NotFoundException` | `404 SecretNotFound` / `KeyNotFound` / `404` |
| `NOT_FOUND` | Specific version or staging alias missing | `400 ResourceNotFoundException` | `400 ParameterVersionNotFound` | `400 NotFoundException` | `404 SecretNotFound` |
| `INVALID_ARGUMENT` | KMS `Decrypt` AAD mismatch or corrupted ciphertext | `400 DecryptionFailure` | `400 InvalidKeyId` | `400 InvalidCiphertextException` | `400 BadParameter` |
| `FAILED_PRECONDITION` | Secret version `DESTROYED` or `DISABLED`; KMS key disabled | `400 InvalidRequestException` | `400 InvalidAllowedPatternException` | `400 DisabledException` / `KMSInvalidStateException` | `403 Forbidden` (`SecretDisabled` / `KeyDisabled`) |
| `ALREADY_EXISTS` | `Create*` or `PutParameter(Overwrite=false)` | `400 ResourceExistsException` | `400 ParameterAlreadyExists` | `400 AlreadyExistsException` | `409 Conflict` |
| `ABORTED` / `FAILED_PRECONDITION` | ETag optimistic concurrency mismatch (`If-Match`) | `400 InvalidRequestException` | `400 TooManyUpdates` | `409 ConflictException` | `412 Precondition Failed` |
| `UNAUTHENTICATED` | Invalid SigV4 HMAC, expired STS `SessionToken`, or invalid Entra/OIDC `Bearer` JWT (logged as `DENY` in `bridge.audit.v1`) | `400 InvalidSignatureException` / `ExpiredTokenException` | `400 InvalidSignatureException` | `400 InvalidSignatureException` | `401 Unauthorized` |
| `PERMISSION_DENIED` | Federated Principal / Impersonated SA lacks IAM role or `AUTO_PROVISION_DEV=false` | `400 AccessDeniedException` | `400 AccessDeniedException` | `400 AccessDeniedException` | `403 Forbidden` |
| `RESOURCE_EXHAUSTED` | Regional Secret Manager / KMS QPS quota exceeded | `400 LimitExceededException` (or `429 ThrottlingException`) | `400 ThrottlingException` | `400 KMSThrottlingException` | `429 Too Many Requests` + `Retry-After: 2` |

---

## 6. Stage 2 Source-Compatible Wrapper SDKs (All 5 Languages)

All Stage 2 libraries perform **direct in-process gRPC calls** to Google Cloud APIs (propagating `X-Goog-Request-Reason` and `bridge.audit.v1` events), share the principal-scoped TTL cache (`PrincipalCache`), and expose `.native` / `.nativeClient()` / `.NativeClient` / `.Native()` escape hatches. Python (`cloud-migration-bridges-secrets-config-kms`) and TypeScript (`@cloud-migration-bridges/secrets-config-kms`) provide drop-in AWS/Azure client classes, while Java (`io.github.mdhedley:secrets-config-kms`), C#/.NET (`CloudMigrationBridges.SecretsConfigKms`), and Go (`sdks/go/secretskms`) provide idiomatic `BridgeClient` wrappers (`SecretsKmsBridgeClient` / `secretskms.Client`) without pulling upstream AWS/Azure SDK dependencies. (Note: `v0.5.0` is an untagged pre-release; follow [`sdks/README.md`](../../../sdks/README.md#consumer-installation-pre-registry-050) for local/Git installation and [`examples/quickstart-secrets-kms/README.md`](../../../examples/quickstart-secrets-kms/README.md) for a runnable quickstart.)

### 6.1 Python (`cloud-migration-bridges-secrets-config-kms`)
```python
from cloud_migration_bridges.aws.kms import KMSClient
from cloud_migration_bridges.aws.secretsmanager import SecretsManagerClient
from google.cloud import kms_v1, secretmanager_v1

# Drop-in wrapper for boto3.client("secretsmanager")
sm_client = SecretsManagerClient(secretmanager_v1.SecretManagerServiceClient(), project_id="acme-prod")
resp = sm_client.get_secret_value(SecretId="prod/payments/stripe-key")
api_key = resp["SecretString"]

# Drop-in wrapper for boto3.client("kms") with canonical AAD + verified user attribution
kms_client = KMSClient(kms_v1.KeyManagementServiceClient())
with kms_client.with_audit_actor("user@example.com", oidc_token=user_bearer_jwt, reason="customer-dek-mint") as user_kms:
    dek = user_kms.generate_data_key(
        KeyId="projects/acme-prod/locations/us-central1/keyRings/app-ring/cryptoKeys/pii-encryption",
        KeySpec="AES_256",
        EncryptionContext={"tenant": "acme", "table": "customers"},
    )

# Stage 2 -> Stage 3 Escape Hatch (.native returns SecretManagerServiceClient)
native_sm: secretmanager_v1.SecretManagerServiceClient = sm_client.native
secret_meta = native_sm.get_secret(name="projects/acme-prod/secrets/prod__payments__stripe-key")
```

### 6.2 TypeScript / Node.js (`@cloud-migration-bridges/secrets-config-kms`)
```typescript
import { KMSClient, SecretsManagerClient } from "@cloud-migration-bridges/secrets-config-kms";
import { KeyManagementServiceClient } from "@google-cloud/kms";
import { SecretManagerServiceClient } from "@google-cloud/secret-manager";

const sm = new SecretsManagerClient(new SecretManagerServiceClient(), { projectId: "acme-prod" });
const { SecretString } = await sm.getSecretValue({ SecretId: "prod/db/credentials" });

const kms = new KMSClient(new KeyManagementServiceClient());
const { CiphertextBlob } = await kms.encrypt({
  KeyId: "projects/acme-prod/locations/us-central1/keyRings/app-ring/cryptoKeys/pii-encryption",
  Plaintext: Buffer.from("sensitive-payload"),
  EncryptionContext: { tenant: "acme" },
});

// Escape hatch to @google-cloud/secret-manager SecretManagerServiceClient
const [versions] = await sm.native.listSecretVersions({
  parent: "projects/acme-prod/secrets/prod__db__credentials",
});
```

### 6.3 Java (`io.github.mdhedley:secrets-config-kms`)
```java
import com.google.cloud.kms.v1.KeyManagementServiceClient;
import com.google.cloud.secretmanager.v1.SecretManagerServiceClient;
import io.github.mdhedley.cloudmigrationbridges.secretskms.SecretsKmsBridgeClient;

// Idiomatic BridgeClient<SecretManagerServiceClient> wrapper (no upstream AWS SDK dependency)
SecretsKmsBridgeClient smClient = SecretsKmsBridgeClient.builder()
    .projectId("acme-prod")
    .build();

String secretJson = smClient.getSecretValue("prod/payments/stripe-key");

// Escape hatches to Google Cloud Java SDKs
SecretManagerServiceClient gcpNative = smClient.nativeClient();
KeyManagementServiceClient gcpKms = smClient.nativeKmsClient();
```

### 6.4 C# / .NET (`CloudMigrationBridges.SecretsConfigKms`)
```csharp
using CloudMigrationBridges.SecretsConfigKms;
using Google.Cloud.Kms.V1;
using Google.Cloud.SecretManager.V1;

// Idiomatic BridgeClient<SecretManagerServiceClient> wrapper (no upstream AWSSDK/Azure dependency)
using var client = new SecretsKmsBridgeClient(
    SecretManagerServiceClient.Create(),
    KeyManagementServiceClient.Create(),
    projectId: "acme-prod");

string secret = client.GetSecretValue("prod/payments/stripe-key");

// Escape hatches to Google.Cloud.SecretManager.V1 & Google.Cloud.Kms.V1
SecretManagerServiceClient nativeSm = client.NativeClient;
KeyManagementServiceClient nativeKms = client.NativeKmsClient;
```

### 6.5 Go (`github.com/mdhedley/cloud-migration-bridges/sdks/go/secretskms`)
```go
package main

import (
	"context"
	"time"

	kms "cloud.google.com/go/kms/apiv1"
	secretmanager "cloud.google.com/go/secretmanager/apiv1"
	"github.com/mdhedley/cloud-migration-bridges/sdks/go/secretskms"
)

func loadConfig(ctx context.Context) error {
	smClient, err := secretmanager.NewClient(ctx)
	if err != nil {
		return err
	}
	defer smClient.Close()

	kmsClient, err := kms.NewKeyManagementClient(ctx)
	if err != nil {
		return err
	}
	defer kmsClient.Close()

	cache := secretskms.NewPrincipalCache(nil, 60*time.Second)
	bridge, err := secretskms.NewClient(smClient, kmsClient, "acme-prod", cache)
	if err != nil {
		return err
	}

	val, err := bridge.GetSecretValue(ctx, "prod/payments/stripe-key")
	_ = val

	// Escape hatches to *secretmanager.Client & *kms.KeyManagementClient
	nativeSM := bridge.Native()
	nativeKMS := bridge.NativeKMS()
	_, _ = nativeSM, nativeKMS
	return err
}
```

---

## 7. Terraform Module Contract (`//terraform/modules/secrets-config-kms`)

```hcl
module "secrets_kms_bridge" {
  source = "github.com/mdhedley/cloud-migration-bridges//terraform/modules/secrets-config-kms"

  project_id          = var.project_id
  region              = "us-central1"
  deployment_topology = "sidecar"          # "sidecar" (127.0.0.1:8091) | "cloud_run_internal" (VPC gateway)
  data_mode           = "BILINGUAL_NATIVE" # "BILINGUAL_NATIVE" | "STRICT_ENVELOPE"
  auto_provision_dev  = false              # Strictly false in production; DDL owned by Terraform

  # Identity, Cryptographic Verification & Non-Repudiable Cloud Audit Configuration
  auth_mode                      = "FEDERATED_PRINCIPAL" # "FEDERATED_PRINCIPAL" | "VERIFIED_HMAC_MAPPING" | "WORKLOAD_PASSTHROUGH"
  workforce_identity_pool_id     = google_iam_workforce_pool.entra_prod.id
  oidc_jwks_uri                  = "https://login.microsoftonline.com/${var.entra_tenant_id}/discovery/v2.0/keys"
  oidc_issuer                    = "https://login.microsoftonline.com/${var.entra_tenant_id}/v2.0"
  sts_session_kms_key_id         = google_kms_crypto_key.bridge_sts_aead.id
  audit_profile                  = "compliance_strict"   # Enables ADMIN_READ + DATA_READ + DATA_WRITE + locked bridge.audit.v1 sink
  immutable_audit_retention_days = 2555                  # 7-year HIPAA / PCI-DSS / FinServ locked retention

  workload_service_account_email = google_service_account.app_workload.email

  # Bounded, principal-partitioned cache protecting regional quotas and per-access costs
  cache_config = {
    enabled             = true
    secrets_ttl_seconds = 60
    params_ttl_seconds  = 30
    jitter_fraction     = 0.15
    max_entries         = 4096
  }

  # Declarative Secret Containers (values populated via CI/CD, Secret Manager UI, or rotation jobs)
  secrets = {
    "prod/payments/stripe-key" = {
      replication = "automatic"
      kms_key_ref = "pii-encryption" # Optional CMEK
    }
    "postgres-master-password" = {
      replication = "user_managed"
      locations   = ["us-central1", "us-east1"]
    }
  }

  # Declarative SSM / App Config Parameters
  parameters = {
    "/app/prod/db/pool_size" = { format = "UNFORMATTED" }
    "/app/prod/feature_flags" = { format = "JSON" }
  }

  # Declarative Cloud KMS Key Ring & CryptoKeys
  kms_key_ring_name = "app-migration-ring"
  kms_keys = {
    "pii-encryption" = {
      purpose          = "ENCRYPT_DECRYPT"
      algorithm        = "GOOGLE_SYMMETRIC_ENCRYPTION"
      protection_level = "SOFTWARE" # Or "HSM" for Cloud HSM
      rotation_period  = "7776000s" # 90 days
      aws_aliases      = ["alias/pii-encryption"]
    }
    "jwt-signing" = {
      purpose          = "ASYMMETRIC_SIGN"
      algorithm        = "EC_SIGN_P256_SHA256"
      protection_level = "HSM"
      aws_aliases      = ["alias/jwt-signing"]
    }
  }
}
```

### Least-Privilege IAM Provisioned (`auto_provision_dev = false`)
The module grants **resource-scoped** IAM bindings (never project-wide `Owner`/`Editor` or `secretmanager.admin`):
- `roles/secretmanager.secretAccessor` & `roles/secretmanager.viewer` on declared `google_secret_manager_secret` resources (bound to federated Workforce/Workload principal sets in `FEDERATED_PRINCIPAL`, mapped per-caller SAs in `VERIFIED_HMAC_MAPPING`, or the workload SA in `WORKLOAD_PASSTHROUGH`; plus `secretVersionAdder` & `secretVersionManager` **only** on secrets flagged `allow_runtime_rotation = true`).
- `roles/parametermanager.parameterViewer` (and `parameterVersionWriter` only when `allow_runtime_writes = true`).
- `roles/cloudkms.cryptoKeyEncrypterDecrypter` on symmetric/asymmetric encryption `google_kms_crypto_key` resources (plus AEAD seal/unseal on `sts_session_kms_key_id` for the bridge STS broker).
- `roles/cloudkms.signerVerifier` and `roles/cloudkms.publicKeyViewer` on signing `google_kms_crypto_key` resources.

### Module Outputs
- `sidecar_container_spec`: Ready-to-merge Cloud Run v2 / GKE container block (`127.0.0.1:8091`, startup probe `/_bridge/readyz`, `64Mi` RAM, `0.25` vCPU).
- `application_env_vars`: Map of `AWS_ENDPOINT_URL_STS`, `AWS_ENDPOINT_URL_SECRETS_MANAGER`, `AWS_ENDPOINT_URL_SSM`, `AWS_ENDPOINT_URL_KMS`, `AZURE_KEYVAULT_URL`, etc.
- `kms_key_map_json`: Deterministic alias/ARN-to-`CryptoKey` mapping injected into the sidecar.

---

## 8. Critical Scaling, Quota & Cost Analysis

> [!WARNING]
> **Uncached Secret/Parameter Reads Inside Hot Loops Will Saturate Regional Quotas and Inflate Monthly Spend.** Review all three scaling dimensions below before production cutover.

### 8.1 Payload Size Limits & Envelope Overhead

| Service | Source Limit | GCP Target Limit | Bridge Impact & Guidance |
| :--- | :--- | :--- | :--- |
| **AWS Secrets Manager** | **64 KiB** (65,536 B) | **64 KiB** (65,536 B) | **Exact 1:1 parity in `BILINGUAL_NATIVE` mode.** In `STRICT_ENVELOPE` mode, JSON + Base64 encoding caps raw binary secrets at **~47 KiB**. Always prefer `BILINGUAL_NATIVE`. |
| **Azure Key Vault Secrets** | **25 KiB** | **64 KiB** | Full headroom in both modes. |
| **AWS SSM Parameter Store** | **4 KiB** (Standard) / **8 KiB** (Advanced) | **1 MiB** (Parameter Manager) / **64 KiB** (`SecureString` in Secret Manager) | Full headroom in both modes. |
| **AWS KMS `Encrypt` Plaintext** | **4 KiB** (4,096 B) | **64 KiB** | Cloud KMS accepts up to 64 KiB, but bridge emits a Prometheus counter (`bridge_kms_oversize_plaintext_total`) if plaintext exceeds 4 KiB to flag envelope-encryption anti-patterns. |

### 8.2 Secret Manager Access QPS Quotas & Per-Operation Cost Explosion

- **GCP Quota**: Secret Manager `AccessSecretVersion` enforces a regional quota of **90,000 requests per minute (1,500 QPS) per project per region** (Control Plane `ListSecrets`/`GetSecret` is much lower at **3,000 RPM / 50 QPS**).
- **GCP Pricing**: `AccessSecretVersion` costs **\$0.03 per 10,000 operations**.
- **Failure Scenario**: A legacy microservice migrated from AWS SSM Standard (where low-throughput `GetParameter` calls were free) or a misconfigured Lambda/container calling `GetSecretValue` on **every inbound HTTP request** at 5,000 RPS generates **12.96 billion RPCs/month**—costing **\$38,880/month** for a single secret and triggering continuous `429 RESOURCE_EXHAUSTED` project-wide outages!
- **Mandatory Built-In Mitigation (Principal-Partitioned TTL Cache + Jitter + Singleflight)**:
  1. **Enabled by Default (`CACHE_ENABLED=true`, `CACHE_SECRETS_TTL=60s`, `CACHE_PARAMS_TTL=30s`)**: Reduces 5,000 RPS across 20 pods to **0.33 RPS** against GCP Secret Manager (**99.993% RPC & cost reduction**, `<\$0.01/month`).
  2. **Strict Multi-Principal Cache Isolation & Audit Continuity**: In `FEDERATED_PRINCIPAL` and `VERIFIED_HMAC_MAPPING` modes, cache keys are cryptographically scoped to **`HMAC(boot_key, verifiedPrincipalSubject) || secretName || versionAlias`** so Principal B can **never** hit a cache entry authorized for Principal A, and every local cache hit still emits a Layer 4 `bridge.audit.v1` `DATA_READ` audit record! (Exchanged GCP STS tokens are similarly cached in memory with `singleflight` coalescing for ~55 minutes to avoid `sts.googleapis.com` QPS bottlenecks.)
  3. **Randomized Jitter (`±15%`)**: Each cached entry expires at `TTL * uniform(0.85, 1.15)`, preventing synchronized cache stampedes across auto-scaled pods.
  4. **Request Coalescing (`singleflight.Group`)**: If 100 concurrent requests from the same verified principal miss a cold or expired secret simultaneously on a pod, **exactly 1** gRPC call is sent to GCP Secret Manager.
  5. **Write-Through Invalidation & Memory Hygiene**: Local `PutSecretValue` / `UpdateSecretVersionStage` immediately evicts/refreshes local cache entries; evicted plaintext buffers are explicitly zero-wiped (`clear(buf)`) before Go GC release. For strict compliance workloads requiring uncached per-call KMS/Secret Manager evaluation on specific one-time secrets, pass `CACHE_BYPASS_SECRETS=otp-*` or `CACHE_ENABLED=false`.

### 8.3 Cloud KMS Software vs Cloud HSM Quotas & Envelope Encryption

- **Quota Disparity**:
  - **Cloud KMS Software Symmetric (`GOOGLE_SYMMETRIC_ENCRYPTION`)**: High regional throughput (**100,000 QPM / ~1,667 QPS** default, adjustable higher).
  - **Cloud HSM (`protection_level = "HSM"`)**: Hardware-bound quotas (**500 to 2,500 QPM / ~8–41 QPS** for asymmetric RSA-3072/4096 signing or decryption, higher for EC P-256 and symmetric AES-GCM).
- **Architectural Mitigations Built Into the Bridge**:
  1. **Zero-RPC Public Key Caching**: `Verify`, `GetPublicKey`, and asymmetric `Encrypt`/`WrapKey` cache immutable `CryptoKeyVersion` public PEMs in memory (`TTL=1h`), cutting HSM load by **50%–99%** on JWT/webhook verification workloads.
  2. **Envelope Encryption (`GenerateDataKey` Pattern)**: Workloads encrypting >100 records/second (e.g., PII column encryption, Kafka/Pub/Sub payload encryption, large S3/GCS blobs) **must** use `GenerateDataKey` + local AES-256-GCM encryption rather than calling KMS `Encrypt` per row. Pair with `CachingCryptoMaterialsManager` (AWS Encryption SDK) or Stage 2 `DataKeyCache` (`max_age=300s`, `max_messages_encrypted=1000`) to cap KMS traffic at `<1 QPS` even at 50,000 records/second.
