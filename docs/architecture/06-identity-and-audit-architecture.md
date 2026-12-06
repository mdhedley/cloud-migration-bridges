# Identity, Principal Attribution & Cloud Audit Architecture

> [!TIP]
> Looking for step-by-step Terraform, `gcloud`, `az`, and `aws` setup instructions across all three clouds? See the [**Identity Federation Setup Guide (Google Cloud, AWS & Azure)**](../playbooks/identity-federation-setup.md).

## 1. Problem Statement: Why Ignoring Caller Identity Breaks Enterprise Auditability

In a naive lift-and-shift proxy (`WORKLOAD_PASSTHROUGH`), the bridge ignores incoming AWS SigV4 headers or Azure `Bearer`/SAS tokens and executes every outbound GCP call solely as the pod's attached GCP Service Account (e.g., `orders-service@prod.iam.gserviceaccount.com`).

While acceptable for headless single-tenant background workers, **ignoring caller identity fails critical enterprise security and compliance requirements (SOC 2, HIPAA, PCI-DSS, ISO 27001, FedRAMP)**:

1. **Loss of User Attribution in Cloud Audit Logs:** When an application accesses S3/Blob objects, KMS keys, Secrets, or NoSQL records on behalf of specific human users or tenants (via AWS STS `AssumeRoleWithWebIdentity`, `RoleSessionName`, Azure Entra ID On-Behalf-Of `Bearer` JWTs, or User-Delegation SAS), collapsing every call onto one Service Account erases **"Who did what?"** in GCP Cloud Audit Logs (`protoPayload.authenticationInfo`).
2. **Spoofing Risk Without Cryptographic Verification:** Simply logging an unverified `RoleSessionName` or HTTP header is **repudiable**—a compromised caller could forge `user=ceo@corp.com` in audit trails unless the bridge cryptographically verifies the incoming token or SigV4/HMAC signature.
3. **Coarse Blast Radius on Shared Gateways:** In `cloud_run_internal` VPC gateway deployments, multiple calling VMs or microservices may hit the same bridge endpoint with distinct AWS IAM roles or Azure Managed Identities expecting per-caller authorization boundaries.

To solve this without sacrificing initial zero-code ergonomics, `cloud-migration-bridges` implements a **3-Mode Configurable Identity & Audit Architecture (`AUTH_MODE`)** backed by **Google Cloud Workforce/Workload Identity Federation**, **Built-in AWS STS Session Binding**, **Per-RPC IAM Impersonation**, and **4-Layer Native Cloud Audit Log Attribution**.

---

## 2. The Three Identity & Attribution Modes (`AUTH_MODE`)

| Mode | Cryptographic Caller Verification | Outbound GCP Execution Identity | Principal Recorded in GCP Cloud Audit Logs | Target Use Cases |
|---|---|---|---|---|
| **`FEDERATED_PRINCIPAL`** *(Recommended Default for User-Attributed & Regulated Workloads)* | **Yes — Zero Static Secrets:**<br>• **Azure / OIDC:** Verifies `Bearer <JWT>` signature & claims via IdP JWKS.<br>• **AWS:** Built-in **STS Broker** verifies user OIDC JWT / caller identity, issues short-lived `ASIA...` + AEAD-bound `SessionToken`, and **verifies full SigV4 `AWS4-HMAC-SHA256` signature** on every request. | **GCP Workforce / Workload Identity Federation** (`sts.googleapis.com` per-user token) **OR** **Per-Role GCP SA Impersonation** (`GenerateAccessToken`) + Native Audit Headers. | **Exact Verified Human / Workload Principal** in `authenticationInfo.principalSubject` (`principal://.../subject/alice@corp.com`) + `serviceAccountDelegationInfo` + `X-Goog-Request-Reason` + GCS `customAudit` + Locked Bridge Audit Sink. | Regulated apps, multi-tenant SaaS, user-delegated S3/Blob/KeyVault/KMS/DB access, compliance-audited production estates. |
| **`VERIFIED_HMAC_MAPPING`** *(Legacy Static Key / Multi-Caller SAS Estates)* | **Yes — Secret Manager Backed:**<br>Recomputes & verifies AWS SigV4 (`AKIA...`) or Azure SharedKey / SAS HMAC-SHA256 against verifier keys stored in **GCP Secret Manager**. | **Per-Caller GCP Service Account Impersonation** (`iamcredentials.googleapis.com`) mapped from verified `AccessKeyId` / `SharedAccessKeyName`. | Mapped caller GCP Service Account (`principalEmail`) + `serviceAccountDelegationInfo` + verified `AccessKeyId` in `X-Goog-Request-Reason` & Locked Bridge Audit Sink. | Shared `cloud_run_internal` gateways serving multiple legacy VMs or COTS apps using distinct static IAM/SAS credentials. |
| **`WORKLOAD_PASSTHROUGH`** *(Explicit Opt-In for `127.0.0.1` Headless Workers)* | **Loopback Socket Isolation Only (`127.0.0.1`):**<br>Skips per-request SigV4/SAS crypto checks. Refuses to boot on `0.0.0.0` without explicit break-glass override. | Pod / VM attached **GCP Workload Identity Service Account (ADC)**. | Workload GCP Service Account (`worker-sa@proj.iam...`) + OpenTelemetry trace ID in `X-Goog-Request-Reason`. | Headless internal cron jobs, queue processors, or dev/emulator environments with no end-user principal in scope. |

---

## 3. Deep Dive: How Unmodified AWS & Azure SDKs Propagate User Identity

### 3.1 Azure Workloads: Entra ID `Bearer` JWTs & User-Delegation SAS → GCP Workforce / Workload Identity Federation

Modern Azure applications (`Azure.Identity` `OnBehalfOfCredential`, `DefaultAzureCredential`, `ClientAssertionCredential`) pass standard OAuth 2.0 Bearer tokens (`Authorization: Bearer <eyJ...>`) directly to **Azure Blob Storage**, **Key Vault**, **Service Bus**, **Event Hubs**, **Event Grid**, and **Cosmos DB RBAC**.

```mermaid
sequenceDiagram
    autonumber
    participant User as End User (Entra ID)
    participant App as Unmodified Azure App
    participant Bridge as Go Bridge (FEDERATED_PRINCIPAL)
    participant Cache as Encrypted STS Token Cache
    participant GCPSTS as GCP Workforce/Workload STS
    participant GCS as GCP Backing Service + Cloud Audit Logs

    User->>App: HTTPS Request (User / OBO Entra JWT)
    App->>Bridge: Azure REST / AMQP (Authorization: Bearer <Entra JWT>)
    Bridge->>Bridge: Verify JWT Signature, iss, aud, exp against cached Entra JWKS
    Bridge->>Cache: Lookup HMAC(instance_key, Entra JWT)
    alt Cache Miss (First Request in Session)
        Bridge->>GCPSTS: RFC 8693 Token Exchange (sts.googleapis.com/v1/token)
        GCPSTS-->>Bridge: Short-lived Federated GCP Access Token (principalSubject=alice@corp.com)
        Bridge->>Cache: Store Encrypted Token (TTL = min(jwt.exp, sts.exp) - 60s)
    end
    Bridge->>GCS: gRPC/HTTP Call with Federated Token + X-Goog-Request-Reason + x-goog-custom-audit-actor
    GCS-->>Bridge: Response (IAM enforced per-user; Data Access Audit Log records alice@corp.com!)
    Bridge-->>App: Wire-Accurate Azure Response
```

- **What if the Azure app uses User-Delegation SAS (`sv=...&skoid=<user-entra-oid>&sig=...`)?**
  When an app calls `BlobServiceClient.GetUserDelegationKeyAsync` authenticated with a user/service Entra Bearer token, the bridge mints a bridge-signed delegation key bound to the verified Entra `oid`/`upn`. When a client subsequently presents that SAS URL, the bridge **cryptographically verifies `sig`**, extracts the verified `skoid`, and stamps that user identity into GCP Cloud Audit Logs!

---

### 3.2 AWS Workloads: Built-In STS Identity Broker + Full SigV4 Cryptographic Verification

Unlike Azure SDKs, AWS SDKs (`boto3`, `@aws-sdk/*`, Java v2, Go v2, .NET) do **not** send OAuth `Bearer` tokens to DynamoDB, S3, SQS, or KMS—they require **AWS SigV4 (`AWS4-HMAC-SHA256`)** credentials! In AWS, applications attribute actions to specific users or tenants by calling **AWS STS** (`AssumeRoleWithWebIdentity` with an OIDC user JWT, or `AssumeRole` with `RoleSessionName` + `Tags`).

To support unmodified AWS applications with **cryptographic non-repudiation** and **zero static secrets**, `bridgecore` embeds an **AWS STS Identity Broker** (`AWS_ENDPOINT_URL_STS`):

```mermaid
sequenceDiagram
    autonumber
    participant App as Unmodified AWS App (boto3 / @aws-sdk)
    participant STS as Bridge STS Endpoint (/ AssumeRole*)
    participant GCPSTS as GCP Workforce / IAM Credentials API
    participant DataBridge as Bridge Data Plane (DynamoDB / S3 / KMS)
    participant GCP as GCP Service + Cloud Audit Logs

    App->>STS: AssumeRoleWithWebIdentity(WebIdentityToken=<User OIDC JWT>, RoleSessionName="alice@corp.com")
    STS->>STS: Cryptographically validate OIDC JWT via JWKS (or Workload Identity caller policy)
    STS->>GCPSTS: Exchange JWT via GCP STS / Impersonate mapped Role SA
    GCPSTS-->>STS: Scoped GCP Token (principalSubject = alice@corp.com)
    STS->>STS: Mint ephemeral ASIA... + SecretKey + AEAD-sealed X-Amz-Security-Token
    STS-->>App: Temporary AWS Credentials (AccessKeyId, SecretAccessKey, SessionToken)

    App->>DataBridge: PutItem / GetObject (Signed with SigV4 AWS4-HMAC-SHA256 + X-Amz-Security-Token)
    DataBridge->>DataBridge: Unseal SessionToken & Recompute SigV4 Signature (Reject 403 SignatureDoesNotMatch if tampered!)
    DataBridge->>GCP: Execute gRPC as Federated Principal / Impersonated SA + Audit Metadata
    GCP-->>DataBridge: Result + Native GCP Cloud Audit Log with User Principal
    DataBridge-->>App: Signed / Checksummed AWS Wire Response
```

#### Security Guarantees of the STS + SigV4 Loop
1. **Non-Repudiation & Payload Integrity:** Every data-plane request's canonical method, URI, query string, `X-Amz-Date` (±5 minute replay window), signed headers, and `x-amz-content-sha256` (including streaming `aws-chunked` chunk signatures) are verified against the session's derived `kSigning` HMAC key. Neither network intermediaries nor adjacent containers can spoof another user's session.
2. **Stateless Multi-Replica Scaling:** Because `X-Amz-Security-Token` is sealed using **AES-256-GCM (AEAD)** with a key managed via **Cloud KMS** (rotated automatically), *any* bridge replica in a `cloud_run_internal` fleet can unseal and verify SigV4 requests without sticky sessions or shared Redis state!

---

### 3.3 The "3-Tier Web App" Pattern: Signed Actor Assertions (High-QPS Shared DB Pools)

Many enterprise web applications do **not** create a separate database client per HTTP request; instead, they maintain a single shared DynamoDB, Cosmos DB, or S3 client pool while still needing audit logs to record **which authenticated application user (`alice@corp.com`) triggered a query or mutation**.

To support this pattern without requiring per-user GCP IAM policies or STS round trips on 50,000 QPS hot paths, `cloud-migration-bridges` supports **Verified Actor Context Propagation**:

- **Stage 1 (Wire Bridge via SDK Middleware / Header):** Application HTTP/SDK middleware attaches `X-Bridge-Actor-Token: <User OIDC JWT>` (or verified AWS STS `SessionTags`). The bridge verifies the JWT signature locally in **< 0.05 ms** against cached JWKS public keys (preventing unauthenticated header spoofing!), executes the query using the workload's pooled gRPC connection, and stamps the verified user `sub`/`email`/`tenant` across Audit Layers 2, 3, and 4 below!
- **Stage 2 (5-Language Wrapper SDKs):** First-class scoped context helpers across Python, TypeScript, Java, C#/.NET, and Go:
  ```python
  # Python Stage 2 SDK — Cryptographically verified user attribution on pooled Spanner/Firestore client:
  with ddb_table.with_audit_actor(oidc_token=request.bearer_token, reason="checkout-submit") as user_ddb:
      user_ddb.put_item(Item=order)
  ```

---

## 4. Defense-in-Depth: Four-Layer Audit Attribution in Google Cloud

Different GCP services expose different native fields inside **Cloud Audit Logs (`cloudaudit.googleapis.com/data_access` & `activity`)**. To guarantee auditors always have a complete, queryable chain of custody from end user → source AWS/Azure API → target GCP resource, the bridge populates **four complementary layers simultaneously**:

```mermaid
flowchart TB
    Verified["Cryptographically Verified Caller Identity\n(actor: alice@corp.com | oid: 8a2f... | role: arn:aws:iam::...:role/OrdersRW)"]

    L1["Layer 1: GCP IAM Principal Identity\nprotoPayload.authenticationInfo.principalSubject /\nserviceAccountDelegationInfo\n(Via Workforce/Workload Federation or SA Impersonation)"]
    L2["Layer 2: Universal GCP System Parameter\nHTTP/gRPC Header: X-Goog-Request-Reason\nRecorded across Spanner, KMS, Secret Mgr, GCS, Pub/Sub\nin Cloud Audit Logs requestMetadata"]
    L3["Layer 3: Service-Specific Native Audit Fields\n• GCS: x-goog-custom-audit-actor / -tenant / -src-op\n  (Recorded in protoPayload.metadata!)\n• Spanner: RequestOptions.RequestTag\n• Pub/Sub & Eventarc: Signed ce-actorsubject attribute"]
    L4["Layer 4: Tamper-Evident Bridge Audit Log\nStructured JSON -> Cloud Logging Sink ->\nLocked Retention Bucket (_ImmutableBridgeAudit) +\nBigQuery Security Analytics"]

    Verified --> L1
    Verified --> L2
    Verified --> L3
    Verified --> L4
```

### Concrete Example: What Appears in GCP Cloud Audit Logs

1. **Native GCS Data Access Audit Log (`cloudaudit.googleapis.com/data_access`):**
   ```json
   {
     "protoPayload": {
       "@type": "type.googleapis.com/google.cloud.audit.AuditLog",
       "serviceName": "storage.googleapis.com",
       "methodName": "storage.objects.get",
       "resourceName": "projects/_/buckets/patients-hipaa-prod/objects/records/pt-9921.pdf",
       "authenticationInfo": {
         "principalSubject": "principal://iam.googleapis.com/locations/global/workforcePools/entra-prod/subject/dr.smith@hospital.org"
       },
       "requestMetadata": {
         "callerIp": "10.128.0.42",
         "requestAttributes": {
           "reason": "actor=dr.smith@hospital.org;src=azure-blob.GetBlob;trace=4bf92f3577b34da6a3ce929d0e0e4736"
         }
       },
       "metadata": {
         "@type": "type.googleapis.com/google.cloud.audit.CloudStorageAuditMetadata",
         "customAudit": {
           "x-goog-custom-audit-actor": "dr.smith@hospital.org",
           "x-goog-custom-audit-oid": "72f988bf-86f1-41af-91ab-2d7cd011db47",
           "x-goog-custom-audit-src-op": "AzureBlob.GetBlob",
           "x-goog-custom-audit-tenant": "clinic-west"
         }
       }
     }
   }
   ```

2. **Immutable Bridge Structured Audit Entry (Captures Source AWS/Azure Semantics + Denials):**
   Even when a signature fails (`SignatureDoesNotMatch`), a JWT is expired, or an expression references restricted items—events that never reach the downstream GCP service—Layer 4 writes a non-repudiable entry to the locked audit sink:
   ```json
   {
     "logName": "projects/my-gcp-prod/logs/cloud-migration-bridges%2Faudit",
     "severity": "NOTICE",
     "jsonPayload": {
       "schemaVersion": "bridge.audit.v1",
       "decision": "ALLOW",
       "authMode": "FEDERATED_PRINCIPAL",
       "actorVerified": true,
       "sourcePrincipal": {
         "cloud": "aws",
         "arn": "arn:aws:sts::123456789012:assumed-role/ClinicalReader/dr.smith@hospital.org",
         "federatedSubject": "dr.smith@hospital.org",
         "tenantId": "clinic-west"
       },
       "gcpIdentity": {
         "type": "WORKFORCE_FEDERATION",
         "principal": "principal://iam.googleapis.com/locations/global/workforcePools/entra-prod/subject/dr.smith@hospital.org"
       },
       "sourceOperation": {
         "service": "dynamodb",
         "action": "GetItem",
         "resource": "PatientCharts",
         "keyHash": "sha256:9f86d081..."
       },
       "gcpTarget": {
         "service": "spanner.googleapis.com",
         "resource": "projects/my-gcp-prod/instances/hipaa/databases/ehr/tables/PatientCharts"
       },
       "traceId": "4bf92f3577b34da6a3ce929d0e0e4736"
     }
   }
   ```
   *(Note: Primary key values default to salted SHA-256 hashes in audit logs to avoid leaking PII/PHI into log sinks unless `AUDIT_LOG_RAW_KEYS=true` is explicitly enabled in a HIPAA/BAA-scoped log bucket).*

---

## 5. Scaling & Performance Engineering for Identity-Aware Bridges

Adding cryptographic authentication, token federation, and audit logging introduces four potential scaling bottlenecks that MUST be mitigated in `bridgecore`:

### 5.1 GCP STS & IAM `GenerateAccessToken` QPS Quotas & Latency
- **Bottleneck:** Calling `sts.googleapis.com/v1/token` or `iamcredentials.googleapis.com` `GenerateAccessToken` synchronously on every request adds `15–40 ms` RTT and hits GCP regional/global token-minting quotas (`~6,000 QPS` default for STS; lower per Service Account for `GenerateAccessToken`).
- **Mitigation:**
  - **Sharded In-Memory Encrypted Token Cache:** Keyed by `HMAC-SHA256(ephemeral_boot_key, raw_credential_token)`, storing the exchanged GCP `oauth2.Token` in memory with **singleflight** request coalescing (`golang.org/x/sync/singleflight`) so 500 concurrent requests from the same user trigger **1** STS exchange, followed by `< 0.05 ms` memory hits for the remaining 55 minutes of the token's lifetime!
  - **Per-RPC `credentials.PerRPCCredentials` Multiplexing:** Instead of opening a separate gRPC TCP/TLS connection per user (which would exhaust file descriptors and Spanner sessions!), `bridgecore` attaches the user's cached federated OAuth bearer token **per gRPC stream** (`authorization: bearer <token>` metadata) over the shared, warm HTTP/2 gRPC channel pool!

### 5.2 SigV4 Streaming Body Verification (`aws-chunked`) Without Heap Buffering
- **Bottleneck:** Standard SigV4 requires `SHA256(payload)` to verify the `Authorization` header. Buffering a 4 GiB S3 upload in RAM before streaming to GCS would `OOMKill` the sidecar.
- **Mitigation:**
  - Support all three official S3 SigV4 payload modes with `O(1)` memory:
    1. `UNSIGNED-PAYLOAD` (over TLS/loopback): Verify signed canonical headers immediately before opening GCS writer.
    2. `STREAMING-AWS4-HMAC-SHA256-PAYLOAD(-TRAILER)`: Verify seed signature upfront, then verify each `64 KiB` chunk's `chunk-signature` incrementally inside a streaming `io.Reader` wrapper—if any chunk fails HMAC verification, return an error before calling `storage.Writer.Close()`, causing GCS to discard the uncommitted upload atomically!
    3. Single-chunk pre-hashed `x-amz-content-sha256: <hex>`: Verify header signature upfront, compute rolling `crypto/sha256` while streaming to GCS, and abort commit before `Close()` if final digest mismatches incoming `x-amz-content-sha256`!

### 5.3 JWKS Key Rotation & IdP Outage Resilience
- **Bottleneck:** Fetching Entra ID / Okta / Cognito JWKS JSON on every JWT validation fails at scale or during transient IdP blips.
- **Mitigation:** Background async JWKS refresher (`15m` interval + stale-while-revalidate up to `24h` on IdP network failure) with token-bucket rate limiting (`1 req / 10s`) on unknown `kid` cache misses to prevent DoS via forged `kid` headers.

### 5.4 Cloud Audit Logs (`DATA_READ` / `DATA_WRITE`) Ingestion Cost at High QPS
- **Bottleneck:** Turning on `DATA_READ` Cloud Audit Logs across a 200,000 QPS NoSQL cache table or Pub/Sub stream can generate terabytes of Cloud Logging volume per day.
- **Mitigation (Built into Terraform Modules):**
  - **Tiered Audit Profiles in Terraform (`audit_profile` variable):**
    - `"compliance_strict"`: Enables GCP `ADMIN_READ`, `DATA_READ`, and `DATA_WRITE` Data Access Audit Logs on backing services + 100% Layer 4 immutable bridge audit logging to a **Locked Cloud Logging Bucket** (recommended for KMS, Secret Manager, PHI/PCI Storage, and regulated DBs).
    - `"mutations_and_denials"` *(Default Production)*: Logs 100% of `ADMIN_READ`, `DATA_WRITE`, STS/token exchanges, and `DENY`/auth-failure events + configurable sampling on high-frequency `DATA_READ` operations, routed to a **Log Analytics (BigQuery-linked) Bucket**.
    - `"minimal"`: Admin Activity + auth failures only (dev/non-sensitive environments).

---

## 6. Terraform Module Additions (`terraform/modules/*`)

All Tier-1 Terraform modules expose uniform identity and audit variables alongside resource provisioning:

```hcl
module "s3_hipaa_bridge" {
  source = "github.com/mdhedley/cloud-migration-bridges//terraform/modules/aws-s3-advanced?ref=v0.5.0"

  project_id          = var.project_id
  region              = var.region
  deployment_topology = "sidecar_spec"

  # Identity & Non-Repudiable User Audit Configuration
  auth_mode                      = "FEDERATED_PRINCIPAL" # or "VERIFIED_HMAC_MAPPING" | "WORKLOAD_PASSTHROUGH"
  workforce_identity_pool_id     = google_iam_workforce_pool.entra_prod.id
  oidc_jwks_uri                  = "https://login.microsoftonline.com/${var.entra_tenant_id}/discovery/v2.0/keys"
  oidc_issuer                    = "https://login.microsoftonline.com/${var.entra_tenant_id}/v2.0"
  sts_session_kms_key_id         = google_kms_crypto_key.bridge_sts_aead.id

  # Cloud Audit Logs & Tamper-Evident Retention
  audit_profile                  = "compliance_strict"
  immutable_audit_retention_days = 2555 # 7-year HIPAA / FinServ locked retention
}
```
