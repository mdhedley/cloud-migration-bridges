# Multi-Cloud Identity Federation Setup Guide (Google Cloud, AWS & Microsoft Azure)

This operational guide details everything required across **Google Cloud Platform (GCP)**, **Microsoft Azure (Entra ID)**, and **Amazon Web Services (AWS)** to configure keyless, non-repudiable identity federation for [`cloud-migration-bridges`](../../README.md) with zero static long-lived secrets.

For the underlying cryptographic design and 4-layer Cloud Audit Log architecture, see [`06-identity-and-audit-architecture.md`](../architecture/06-identity-and-audit-architecture.md).

---

## 1. Architecture Overview & Choosing Your Federation Pattern

Different workloads cross cloud boundaries in different ways. Before running Terraform or CLI commands, identify which of the three federation patterns applies to your environment:

| Pattern | Where Your App Runs | Caller Identity Source | What Configures Federation | Bridge `AUTH_MODE` |
|---|---|---|---|---|
| **Pattern A: Runtime End-User & App Federation on GCP** | Cloud Run / GKE (Stage 1 sidecars, internal gateways, or Stage 2 SDKs) | Entra ID / Okta / Cognito OIDC JWTs, GKE projected ServiceAccount OIDC tokens, or bridge-brokered AWS STS SigV4 | **GCP** Workforce/Workload Identity Pool + **GCP KMS** AEAD key + **Entra ID** v2.0 App (or Cognito) | `FEDERATED_PRINCIPAL` *(Default)* |
| **Pattern B: Hybrid AWS / Azure Compute Calling GCP** | Workloads still running in AWS (EKS, EC2, ECS, Lambda) or Azure (AKS, App Service, VMs) calling GCP gateways or APIs | AWS IAM Role (`sts:GetCallerIdentity` / EKS IRSA OIDC) or Azure Managed Identity / Service Principal JWT | **GCP** Workload Identity Pool (`aws` or `oidc` provider) + **AWS** IAM Role / EKS OIDC or **Azure** Managed Identity | `FEDERATED_PRINCIPAL` (or GCP ADC WIF cred config) |
| **Pattern C: Keyless CI/CD & Multi-Cloud Vector/Cohort Testing** | GitHub Actions (`weekly-golden-vectors.yml`, `weekly-layer3-train.yml`) | GitHub Actions OIDC (`https://token.actions.githubusercontent.com`) | [`infra/ci-bootstrap/`](../../infra/ci-bootstrap/README.md) across GCP (`gcp/main.tf`), AWS (`aws/main.tf`), and Azure (`azure/main.tf`) | Keyless OIDC across all 3 clouds |

```mermaid
flowchart LR
    subgraph Azure["Microsoft Azure / Entra ID"]
        Entra["Entra ID Tenant (v2.0 OIDC)\n• Resource App (api://...)\n• Client App (OBO / DefaultAzureCredential)\n• Optional UAMI + Federated Cred"]
    end

    subgraph AWS["Amazon Web Services"]
        Cognito["Optional: AWS Cognito User Pool\n(OIDC Issuer + JWKS)"]
        HybridAWS["Optional: Hybrid AWS Compute\n(EKS IRSA OIDC or EC2/Lambda IAM Role)"]
        NoAWS["Migrated App on GCP:\nAWS IAM NOT in runtime path\n(Uses Bridge Built-In STS Broker)"]
    end

    subgraph Bridge["Stage 1 Bridge Runtime (bridgecore/auth)"]
        STSBroker["Built-In AWS STS Broker\n(AssumeRole* -> ASIA + KMS AEAD Token)"]
        Verifier["JWKSVerifier + SigV4Verifier\n(Asymmetric RS256/PS256/ES256, ±5m SigV4)"]
        GCPSTS["GCPSTSClient (RFC 8693)\nSingleflight Encrypted Token Cache"]
        STSBroker --> Verifier --> GCPSTS
    end

    subgraph GCP["Google Cloud Platform"]
        Pools["Workforce Identity Pool (Human Users)\nOR Workload Identity Pool (Workloads / No-Org)"]
        KMS["Cloud KMS CryptoKey\n(Stateless Multi-Replica STS AEAD)"]
        Data["Backing Services + IAM\n(Firestore, Spanner, GCS, Pub/Sub, KMS, SM)"]
        Audit["4-Layer Cloud Audit Logs\n(principalSubject, X-Goog-Request-Reason,\nx-goog-custom-audit-*, bridge.audit.v1)"]
        Pools --> Data --> Audit
        KMS -.-> STSBroker
    end

    Entra -->|"Bearer JWT (aud, iss, oid, tid)"| Verifier
    Cognito -->|"WebIdentityToken / JWKS"| STSBroker
    HybridAWS -->|"EKS OIDC JWT or AWS SigV4"| Pools
    GCPSTS -->|"sts.googleapis.com/v1/token"| Pools
```

### Selecting `AUTH_MODE` & Security Guardrails

| `AUTH_MODE` | Cryptographic Verification | GCP Principal Recorded in Audit Logs | Allowed Topologies |
|---|---|---|---|
| **`FEDERATED_PRINCIPAL`** *(Default & Recommended)* | Entra/OIDC JWT (`JWKSVerifier`: `RS256`/`PS256`/`ES256`, `>= 2048`-bit RSA) + RFC 8693 `sts.googleapis.com` exchange; AWS clients via built-in STS Broker + `AWS4-HMAC-SHA256` SigV4 | Exact external user/workload `principalSubject` (`principal://...`) + 4-layer headers & `bridge.audit.v1` | `sidecar_spec`, `cloud_run_internal`, `resources_only` |
| **`VERIFIED_HMAC_MAPPING`** *(Legacy Multi-Caller Static Keys)* | Recomputes AWS SigV4 (`AKIA...`) or Azure SharedKey/SAS against verifier secrets stored in GCP Secret Manager | Impersonates per-caller GCP Service Account via `iamcredentials.googleapis.com:generateAccessToken` | `sidecar_spec`, `cloud_run_internal`, `resources_only` |
| **`WORKLOAD_PASSTHROUGH`** *(Headless Loopback Workers Only)* | Loopback socket isolation (`127.0.0.1` / `::1` / `localhost`) only; skips per-request crypto checks | Pod/Cloud Run service's attached GCP Workload Service Account (ADC) | **`sidecar_spec` ONLY** — rejected on `cloud_run_internal` at both `terraform plan` and Go startup (`ErrNonLoopbackPassthrough`) |

---

## 2. Google Cloud (GCP) Configuration

Google Cloud hosts the **trust anchor** (Workforce or Workload Identity Pool), **stateless STS session encryption** (Cloud KMS), **compute identities** (Cloud Run / GKE Workload Identity), **resource IAM permissions**, and **immutable audit sinks**.

### 2.1 Enable Required GCP APIs

```bash
export GCP_PROJECT_ID="my-gcp-prod"
export GCP_PROJECT_NUMBER="$(gcloud projects describe "$GCP_PROJECT_ID" --format='value(projectNumber)')"
export GCP_REGION="us-central1"

gcloud services enable \
  iam.googleapis.com \
  iamcredentials.googleapis.com \
  sts.googleapis.com \
  cloudkms.googleapis.com \
  secretmanager.googleapis.com \
  logging.googleapis.com \
  run.googleapis.com \
  --project="$GCP_PROJECT_ID"
```

### 2.2 Choose & Configure a Federation Pool

GCP offers two distinct RFC 8693 pool types. Pick the one that matches your organization setup and caller type:

| Feature | Option A: **Workforce Identity Pool** (`workforcePools`) | Option B: **Workload Identity Pool** (`workloadIdentityPools`) |
|---|---|---|
| **Resource Scope** | **Organization-level** (`locations/global/workforcePools/<pool>`) | **Project-level** (`projects/<number>/locations/global/workloadIdentityPools/<pool>`) |
| **GCP Organization Required?** | **Yes** (requires `roles/iam.workforcePoolAdmin` on `organizations/<ORG_ID>`) | **No** (works in standalone projects without a GCP Organization) |
| **Primary Use Case** | Human end-users and OBO flows (`alice@corp.com`) from Entra ID, Okta, or Cognito | Microservices, Azure Managed Identities, AWS EKS IRSA, AWS IAM Roles, or human/CI flows when no GCP Org exists |
| **Terraform Input on Modules** | `workforce_identity_pool_id` (Canonical 18 input on all modules) | `workload_identity_pool_id` (`//terraform/modules/_shared` & `WORKLOAD_IDENTITY_POOL_ID` env var) |

#### Option A — Workforce Identity Pool (Organization-Level, Human Users / OBO)

1. **Terraform Configuration:**

```hcl
variable "gcp_org_id" { type = string }
variable "entra_tenant_id" { type = string }
variable "entra_resource_app_audience" {
  type    = string
  default = "api://my-entra-tenant-id/cloud-migration-bridges"
}

resource "google_iam_workforce_pool" "corp_workforce" {
  workforce_pool_id = "corp-workforce-pool"
  parent            = "organizations/${var.gcp_org_id}"
  location          = "global"
  display_name      = "Corporate Entra Workforce Pool"
  session_duration  = "3600s"
}

resource "google_iam_workforce_pool_provider" "entra_oidc" {
  workforce_pool_id = google_iam_workforce_pool.corp_workforce.workforce_pool_id
  location          = "global"
  provider_id       = "entra-id-oidc"
  display_name      = "Microsoft Entra ID (OIDC v2.0)"

  attribute_mapping = {
    "google.subject"        = "assertion.email != null ? assertion.email : assertion.sub"
    "google.display_name"   = "assertion.name"
    "google.groups"         = "assertion.groups"
    "attribute.oid"         = "assertion.oid"
    "attribute.tid"         = "assertion.tid"
  }

  # Mandatory tenant lock: prevents tokens from foreign Entra tenants
  attribute_condition = "assertion.tid == '${var.entra_tenant_id}'"

  oidc {
    issuer_uri = "https://login.microsoftonline.com/${var.entra_tenant_id}/v2.0"
    client_id  = var.entra_resource_app_audience
    web_sso_config {
      response_type             = "CODE"
      assertion_claims_behavior = "MERGE_USER_INFO_OVER_ID_TOKEN_CLAIMS"
    }
  }
}
```

2. **Equivalent `gcloud` CLI:**

```bash
export GCP_ORG_ID="123456789012"
export ENTRA_TENANT_ID="817ae42e-482c-4782-b693-5ccdaa6cf510"

gcloud iam workforce-pools create corp-workforce-pool \
  --organization="$GCP_ORG_ID" \
  --location="global" \
  --display-name="Corporate Entra Workforce Pool"

gcloud iam workforce-pools providers create-oidc entra-id-oidc \
  --workforce-pool="corp-workforce-pool" \
  --location="global" \
  --issuer-uri="https://login.microsoftonline.com/${ENTRA_TENANT_ID}/v2.0" \
  --client-id="api://${ENTRA_TENANT_ID}/cloud-migration-bridges" \
  --attribute-mapping="google.subject=assertion.email != null ? assertion.email : assertion.sub,attribute.oid=assertion.oid,attribute.tid=assertion.tid" \
  --attribute-condition="assertion.tid=='${ENTRA_TENANT_ID}'"
```

#### Option B — Workload Identity Pool (Project-Level: OIDC + Native AWS Providers)

Use this option for **services/workloads**, **hybrid AWS compute**, or **environments without a GCP Organization**:

```hcl
resource "google_iam_workload_identity_pool" "bridge_workload_pool" {
  project                   = var.gcp_project_id
  workload_identity_pool_id = "bridge-federated-pool"
  display_name              = "Bridge Federated Workload Pool"
  description               = "Federates Entra ID, AWS EKS/Cognito OIDC, and AWS IAM roles into GCP."
}

# B1. OIDC Provider (Entra ID v2.0, AWS Cognito, Okta, or EKS IRSA)
resource "google_iam_workload_identity_pool_provider" "entra_oidc" {
  project                            = var.gcp_project_id
  workload_identity_pool_id          = google_iam_workload_identity_pool.bridge_workload_pool.workload_identity_pool_id
  workload_identity_pool_provider_id = "entra-id-oidc"
  display_name                       = "Microsoft Entra ID OIDC v2.0"

  attribute_mapping = {
    "google.subject" = "assertion.sub"
    "attribute.oid"  = "assertion.oid"
    "attribute.tid"  = "assertion.tid"
    "attribute.email" = "assertion.email"
  }

  attribute_condition = "assertion.tid == '${var.entra_tenant_id}'"

  oidc {
    issuer_uri        = "https://login.microsoftonline.com/${var.entra_tenant_id}/v2.0"
    allowed_audiences = ["api://${var.entra_tenant_id}/cloud-migration-bridges"]
  }
}

# B2. Native AWS Provider (for hybrid EC2 / ECS / Lambda roles calling GCP directly)
resource "google_iam_workload_identity_pool_provider" "aws_iam" {
  project                            = var.gcp_project_id
  workload_identity_pool_id          = google_iam_workload_identity_pool.bridge_workload_pool.workload_identity_pool_id
  workload_identity_pool_provider_id = "aws-hybrid-iam"
  display_name                       = "Hybrid AWS IAM Federation"

  attribute_mapping = {
    "google.subject"        = "assertion.arn"
    "attribute.aws_account" = "assertion.account"
    "attribute.aws_role"    = "assertion.arn.extract('assumed-role/{role}/')"
  }

  # Restrict strictly to approved AWS IAM roles
  attribute_condition = "assertion.account == '${var.aws_account_id}' && attribute.aws_role in ['OrdersServiceRole', 'BatchWorkerRole']"

  aws {
    account_id = var.aws_account_id
  }
}
```

*(Equivalent `gcloud` commands for Workload Identity Pool providers:)*

```bash
gcloud iam workload-identity-pools create bridge-federated-pool \
  --project="$GCP_PROJECT_ID" --location="global" \
  --display-name="Bridge Federated Workload Pool"

# OIDC provider (Entra ID / Cognito / EKS IRSA)
gcloud iam workload-identity-pools providers create-oidc entra-id-oidc \
  --project="$GCP_PROJECT_ID" --location="global" \
  --workload-identity-pool="bridge-federated-pool" \
  --issuer-uri="https://login.microsoftonline.com/${ENTRA_TENANT_ID}/v2.0" \
  --allowed-audiences="api://${ENTRA_TENANT_ID}/cloud-migration-bridges" \
  --attribute-mapping="google.subject=assertion.sub,attribute.oid=assertion.oid,attribute.tid=assertion.tid" \
  --attribute-condition="assertion.tid=='${ENTRA_TENANT_ID}'"

# Native AWS provider (for hybrid EC2/ECS/Lambda workloads in AWS)
gcloud iam workload-identity-pools providers create-aws aws-hybrid-iam \
  --project="$GCP_PROJECT_ID" --location="global" \
  --workload-identity-pool="bridge-federated-pool" \
  --account-id="$AWS_ACCOUNT_ID" \
  --attribute-mapping="google.subject=assertion.arn,attribute.aws_account=assertion.account,attribute.aws_role=assertion.arn.extract('assumed-role/{role}/')" \
  --attribute-condition="assertion.account=='${AWS_ACCOUNT_ID}'"
```

### 2.3 Grant Least-Privilege IAM to Federated Principals

There are two ways to authorize federated tokens in GCP IAM:

1. **Direct Resource Access (Recommended for `principalSubject` Audit Attribution):**
   Grant permissions directly to `principal://` or `principalSet://` identities so GCP executes and logs the exact external user/role in `authenticationInfo.principalSubject` without flattening onto a Service Account:
   ```hcl
   # Workforce Pool example (grant GCS objectUser directly to an Entra tenant's users)
   resource "google_storage_bucket_iam_member" "workforce_gcs_users" {
     bucket = google_storage_bucket.orders.name
     role   = "roles/storage.objectUser"
     member = "principalSet://iam.googleapis.com/locations/global/workforcePools/${google_iam_workforce_pool.corp_workforce.workforce_pool_id}/attribute.tid/${var.entra_tenant_id}"
   }

   # Workload Identity Pool example (grant Pub/Sub publisher directly to an AWS hybrid role)
   resource "google_pubsub_topic_iam_member" "aws_orders_publisher" {
     project = var.gcp_project_id
     topic   = google_pubsub_topic.orders.name
     role    = "roles/pubsub.publisher"
     member  = "principalSet://iam.googleapis.com/${google_iam_workload_identity_pool.bridge_workload_pool.name}/attribute.aws_role/OrdersServiceRole"
   }
   ```
   > **Note on Service Support:** Check GCP's Workforce/Workload direct-resource support matrix for your target service. Cloud Storage, Pub/Sub, BigQuery, Secret Manager, and Cloud KMS support direct federated principals broadly; if a specific resource requires a Google Service Account or if you run **`VERIFIED_HMAC_MAPPING`**, use Service Account Impersonation below.

2. **Service Account Impersonation (Hybrid WIF Credential Config & `VERIFIED_HMAC_MAPPING`):**
   - For **Workload Identity Pool** impersonation: grant `roles/iam.workloadIdentityUser` on the target GCP Service Account to `principalSet://iam.googleapis.com/projects/<PROJECT_NUMBER>/locations/global/workloadIdentityPools/<POOL_ID>/...`.
   - For **`VERIFIED_HMAC_MAPPING`** (`bridges/pkg/bridgecore/auth/impersonator.go`): the bridge workload Service Account (`workload_sa_email`) needs `roles/iam.serviceAccountTokenCreator` (`iamcredentials.googleapis.com`) **only** on the specific caller Service Accounts mapped in Secret Manager (never project-wide).

### 2.4 Cloud KMS AEAD Key for Stateless AWS STS Session Sealing (`sts_session_kms_key_id`)

In `FEDERATED_PRINCIPAL` mode, the bridge's built-in AWS STS Broker seals the `STSSession` JSON (containing `AccessKeyID`, `SecretAccessKey`, `FederatedSubject`, and exchanged `GCPAccessToken`) into `X-Amz-Security-Token` using `KMSEnvelopeSealer` ([`sealer.go`](../../bridges/pkg/bridgecore/auth/sealer.go)). A 32-byte data encryption key (DEK) is wrapped once by Cloud KMS and rotated every 6 hours, allowing any stateless bridge replica to verify SigV4 signatures locally in `< 5 µs` with zero Redis dependency.

```hcl
resource "google_kms_key_ring" "bridge_sts" {
  project  = var.gcp_project_id
  name     = "bridge-sts-keyring"
  location = var.region
}

resource "google_kms_crypto_key" "sts_session_aead" {
  name            = "bridge-sts-session-aead"
  key_ring        = google_kms_key_ring.bridge_sts.id
  purpose         = "ENCRYPT_DECRYPT"
  rotation_period = "7776000s" # 90 days

  version_template {
    algorithm        = "GOOGLE_SYMMETRIC_ENCRYPTION"
    protection_level = "SOFTWARE"
  }
}

# Automatically bound by terraform/modules/_shared when sts_session_kms_key_id is passed,
# or bind explicitly here when composing standalone resources:
resource "google_kms_crypto_key_iam_member" "bridge_sa_sts_aead" {
  crypto_key_id = google_kms_crypto_key.sts_session_aead.id
  role          = "roles/cloudkms.cryptoKeyEncrypterDecrypter"
  member        = "serviceAccount:${google_service_account.orders_bridge.email}"
}
```

### 2.5 Compute Runtime Identity (Cloud Run & GKE Workload Identity)

1. **Cloud Run (`sidecar_spec` or `cloud_run_internal`):**
   - Create a dedicated least-privilege GCP Service Account (`orders-bridge-sa@<project>.iam.gserviceaccount.com`), attach it to the Cloud Run v2 `template.service_account`, and pass `workload_sa_email = google_service_account.orders_bridge.email` to the bridge Terraform module (which automatically grants `roles/logging.logWriter` and `roles/cloudkms.cryptoKeyEncrypterDecrypter` on `sts_session_kms_key_id`).
2. **GKE (`sidecar_spec` with Native Sidecar `initContainers`):**
   - Enable Workload Identity Federation for GKE on the cluster (`workload_pool = "${var.gcp_project_id}.svc.id.goog"`), annotate the Kubernetes `ServiceAccount`, and bind `roles/iam.workloadIdentityUser`:
     ```hcl
     resource "google_service_account_iam_member" "gke_workload_identity" {
       service_account_id = google_service_account.orders_bridge.name
       role               = "roles/iam.workloadIdentityUser"
       member             = "serviceAccount:${var.gcp_project_id}.svc.id.goog[prod-orders/orders-ksa]"
     }
     ```
   - **Projected OIDC Token Volume (for AWS SDKs on GKE without an external IdP):** Mount a projected Kubernetes ServiceAccount OIDC token at `/var/run/secrets/oidc/token` (`audience: cloud-migration-bridges`), point the AWS app container's `AWS_WEB_IDENTITY_TOKEN_FILE=/var/run/secrets/oidc/token`, and point the bridge's `OIDC_JWKS_URI` / `OIDC_ISSUER` at the GKE cluster's OIDC issuer (or Entra ID when user tokens are forwarded).

### 2.6 Data Access Audit Logs & Layer 4 Locked Audit Sink

Passing `audit_profile = "compliance_strict"` (or `"mutations_and_denials"`) and `audit_config_services` in `terraform/modules/_shared` provisions:
- `google_project_iam_audit_config` enabling `ADMIN_READ`, `DATA_WRITE`, and (under `compliance_strict`) `DATA_READ` Data Access logs on backing GCP APIs.
- A dedicated `google_logging_project_bucket_config` (`locked = true` under `compliance_strict`, up to `3650` days retention) and `google_logging_project_sink` filtering `jsonPayload.schemaVersion="bridge.audit.v1"`.

---

## 3. Microsoft Azure (Entra ID & Managed Identities) Configuration

Azure setups use **Microsoft Entra ID** (free tier includes app registrations and OIDC v2.0 tokens with zero Azure subscription spend).

### 3.1 Create the Resource App Registration (Mandatory v2.0 Token Configuration)

> [!IMPORTANT]
> **Critical Pitfall — Entra v1.0 vs. v2.0 `iss` & `aud` Claims:**
> Microsoft Entra ID defaults new app registrations to **v1.0 access tokens** (`iss: https://sts.windows.net/<TENANT_ID>/`) unless `requested_access_token_version = 2` is explicitly configured in the App Manifest! Because GCP Workforce/Workload OIDC providers and `JWKSVerifier` verify against the **v2.0** issuer (`https://login.microsoftonline.com/<TENANT_ID>/v2.0`) and v2.0 JWKS keys (`https://login.microsoftonline.com/<TENANT_ID>/discovery/v2.0/keys`), you **MUST** set `requested_access_token_version = 2` on the **Resource App** (the API receiving the token).

1. **Terraform (`azuread` provider):**

```hcl
data "azuread_client_config" "current" {}

resource "azuread_application" "bridge_resource" {
  display_name     = "cloud-migration-bridges-resource"
  identifier_uris  = ["api://${data.azuread_client_config.current.tenant_id}/cloud-migration-bridges"]
  sign_in_audience = "AzureADMyOrg"

  api {
    requested_access_token_version = 2

    oauth2_permission_scope {
      admin_consent_description  = "Allow client applications to access GCP migration bridges on behalf of the signed-in user."
      admin_consent_display_name = "Access Cloud Migration Bridges"
      enabled                    = true
      id                         = "8b1e2e40-4a9b-4a34-9c4f-10f4c6a8d001"
      type                       = "User"
      user_consent_description   = "Access migrated cloud storage, queues, and databases on your behalf."
      user_consent_display_name  = "Access Cloud Migration Bridges"
      value                      = "access_as_user"
    }
  }

  # Optional: include human-readable email/upn claims for Layer 4 audit attribution
  optional_claims {
    access_token {
      name = "email"
    }
    access_token {
      name = "upn"
    }
  }
}

resource "azuread_service_principal" "bridge_resource" {
  client_id = azuread_application.bridge_resource.client_id
}
```

2. **Equivalent Azure CLI (`az`):**

```bash
export ENTRA_TENANT_ID="$(az account show --query tenantId -o tsv)"
export RESOURCE_APP_ID="$(az ad app create \
  --display-name cloud-migration-bridges-resource \
  --sign-in-audience AzureADMyOrg \
  --query appId -o tsv)"

az ad app update --id "$RESOURCE_APP_ID" \
  --identifier-uris "api://${ENTRA_TENANT_ID}/cloud-migration-bridges" \
  --set api.requestedAccessTokenVersion=2

az ad sp create --id "$RESOURCE_APP_ID"
```

### 3.2 Client App Registration & On-Behalf-Of (OBO) User Attribution

When a web/API service authenticates human users and calls Azure or AWS SDKs on their behalf (`OnBehalfOfCredential` in `Azure.Identity` or AWS `AssumeRoleWithWebIdentity` via the bridge STS Broker):
1. Register a client application (`cloud-migration-bridges-api-client`) and add an API permission for `cloud-migration-bridges-resource` (`access_as_user` delegated scope + `.default` application role if app-only calls are also needed).
2. Grant tenant admin consent (`az ad app permission admin-consent --id <CLIENT_APP_ID>`).
3. Request tokens using scope `api://${ENTRA_TENANT_ID}/cloud-migration-bridges/access_as_user` (OBO) or `api://${ENTRA_TENANT_ID}/cloud-migration-bridges/.default` (app-only).
4. `bridgecore/auth.JWKSVerifier.PrimarySubject()` extracts the highest-fidelity identity in strict priority order (`email` → `upn` → `preferred_username` → `sub`), ensuring `alice@corp.com` appears in GCP Cloud Audit Logs.

### 3.3 Keyless Client Identities (Azure Managed Identities & GitHub Federated Credentials)

- **Hybrid Workload Still on AKS / Azure VMs:** Assign a **User-Assigned Managed Identity (UAMI)** to your AKS pod or VM (`DefaultAzureCredential` / `ManagedIdentityCredential`). Acquire a token scoped to the Resource App (`api://${ENTRA_TENANT_ID}/cloud-migration-bridges/.default`), which exchanges cleanly via GCP Workload Identity Federation (`sts.googleapis.com`).
- **Keyless CI/CD Client (`infra/ci-bootstrap/azure/main.tf`):** Instead of creating client secrets, attach an `azuread_application_federated_identity_credential` trusting `https://token.actions.githubusercontent.com` with `audiences = ["api://AzureADTokenExchange"]` and `subject = "repo:<owner>@<owner_id>/<repo>@<repo_id>:environment:<env>"`.

### 3.4 Azure SDK Endpoint Overrides & User-Delegation SAS

Configure the application container with standard Azure SDK endpoint overrides (no DNS spoofing required):

```bash
AZURE_STORAGE_BLOB_ENDPOINT=http://127.0.0.1:8089/gcpbridge
AZURE_STORAGE_QUEUE_ENDPOINT=http://127.0.0.1:8084/devstoreaccount1
AZURE_STORAGE_TABLE_ENDPOINT=https://127.0.0.1:8082/bridge
COSMOS_ENDPOINT=https://127.0.0.1:8082
AZURE_SERVICEBUS_FULLY_QUALIFIED_NAMESPACE=127.0.0.1:8084
EVENTGRID_TOPIC_ENDPOINT=http://127.0.0.1:8086/api/events
AZURE_KEYVAULT_URL=http://127.0.0.1:8091
KEYVAULT_DISABLE_CHALLENGE_RESOURCE_VERIFICATION=true
AZURE_APPCONFIG_ENDPOINT=http://127.0.0.1:8091
AZURE_OPENAI_ENDPOINT=http://127.0.0.1:8092
```

- **Key Vault Loopback Note:** Official Azure Key Vault SDKs perform an unauthenticated challenge probe unless `KEYVAULT_DISABLE_CHALLENGE_RESOURCE_VERIFICATION=true` is set (or the bridge returns a challenge matching `OIDC_ISSUER` so `DefaultAzureCredential` obtains an Entra JWT).
- **User-Delegation SAS (`skoid` Attribution):** When an Entra-authenticated client calls `GetUserDelegationKey`, `bridgecore/auth/azure_sas.go` (`HMACUDKDeriver`) derives deterministic cluster-wide keys and embeds the caller's verified Entra `oid` (`skoid`) so subsequent SAS URL requests preserve user audit attribution without storage account master keys.

---

## 4. Amazon Web Services (AWS) Configuration

> [!IMPORTANT]
> **Critical Architectural Boundary:**
> Once your AWS workload moves to Cloud Run or GKE, **live AWS IAM and live AWS STS are NOT in the production runtime request path**. Setting `AWS_ENDPOINT_URL_STS` redirects `AssumeRoleWithWebIdentity`, `AssumeRole`, `GetSessionToken`, and `GetCallerIdentity` to the Go bridge's built-in **STS Broker**, which verifies your OIDC JWTs, calls GCP `sts.googleapis.com`, mints ephemeral `ASIA...` + Cloud KMS AEAD-sealed `X-Amz-Security-Token` credentials, and verifies `AWS4-HMAC-SHA256` signatures locally.

Configure AWS according to which scenario applies:

### 4.1 Scenario A — Migrated AWS App Running on GCP (Cognito, Entra ID, Okta, or GKE OIDC)

1. **If you are still using AWS Cognito User Pools as your user IdP during Stage 1 cutover** (or migrating Cognito via `T2-03` `identity-cognito-entra`):
   - Note your Cognito User Pool OIDC issuer and JWKS endpoints:
     - `OIDC_ISSUER="https://cognito-idp.<aws-region>.amazonaws.com/<user-pool-id>"`
     - `OIDC_JWKS_URI="https://cognito-idp.<aws-region>.amazonaws.com/<user-pool-id>/.well-known/jwks.json"`
     - `OIDC_AUDIENCE="<cognito-app-client-id>"`
   - Register that exact `issuer_uri` and `allowed_audiences` in your GCP Workload Identity Pool (`google_iam_workload_identity_pool_provider.oidc`, §2.2 Option B).
2. **If you use Entra ID, Okta, or GKE Projected ServiceAccount Tokens:**
   - **Zero AWS-side configuration is required.** Mount or supply the OIDC JWT via `AWS_WEB_IDENTITY_TOKEN_FILE` (for example `/var/run/secrets/oidc/token`) and point the AWS SDK at the bridge:
     ```bash
     AWS_ENDPOINT_URL_STS=http://127.0.0.1:8081
     AWS_ENDPOINT_URL_DYNAMODB=http://127.0.0.1:8081
     AWS_ENDPOINT_URL_DYNAMODB_STREAMS=http://127.0.0.1:8081
     AWS_ENDPOINT_URL_S3=http://127.0.0.1:8090
     AWS_ENDPOINT_URL_SQS=http://127.0.0.1:8083
     AWS_ENDPOINT_URL_SNS=http://127.0.0.1:8083
     AWS_ENDPOINT_URL_EVENTBRIDGE=http://127.0.0.1:8085
     AWS_ENDPOINT_URL_KINESIS=http://127.0.0.1:8087
     AWS_ENDPOINT_URL_SECRETS_MANAGER=http://127.0.0.1:8091
     AWS_ENDPOINT_URL_SSM=http://127.0.0.1:8091
     AWS_ENDPOINT_URL_KMS=http://127.0.0.1:8091
     AWS_REGION=us-east-1
     AWS_ROLE_ARN=arn:aws:iam::123456789012:role/OrdersAppRole
     AWS_ROLE_SESSION_NAME=orders-worker
     AWS_WEB_IDENTITY_TOKEN_FILE=/var/run/secrets/oidc/token
     ```
   - `STSBroker.parseRoleARN` validates `arn:aws:iam::<12-digit-account>:role/<name>` format and seals `RoleArn`, `RoleSessionName`, and verified `GCPPrincipal` inside `X-Amz-Security-Token`.

### 4.2 Scenario B — Hybrid Workload Still Running in AWS (EKS / EC2 / ECS / Lambda) Calling GCP

When workloads remain in AWS during a phased migration and need keyless access to GCP APIs or a `cloud_run_internal` bridge gateway:

1. **Amazon EKS (IRSA — OIDC Federation):**
   - Retrieve your EKS cluster's OIDC issuer URL and register it as a GCP Workload Identity Pool OIDC provider (`allowed_audiences = ["sts.googleapis.com"]` or `"//iam.googleapis.com/projects/..."`):
     ```bash
     aws eks describe-cluster --name prod-eks --region us-east-1 \
       --query "cluster.identity.oidc.issuer" --output text
     ```
   - No AWS IAM changes are needed to talk to GCP—mount the EKS projected ServiceAccount token and exchange it at `sts.googleapis.com/v1/token`.
2. **EC2, ECS, or AWS Lambda (Native AWS IAM Provider):**
   - Attach an AWS IAM Role (e.g., `arn:aws:iam::123456789012:role/OrdersServiceRole`) to your EC2 instance profile, ECS task role, or Lambda execution role. **Do not add cross-account AWS permissions—standard AWS `sts:GetCallerIdentity` works automatically.**
   - Register the AWS Account ID in `google_iam_workload_identity_pool_provider.aws` (§2.2 Option B2), then generate a GCP credential config file using the AWS provider so Google Cloud SDKs exchange signed `GetCallerIdentity` requests automatically:
     ```bash
     gcloud iam workload-identity-pools create-cred-config \
       "projects/${GCP_PROJECT_NUMBER}/locations/global/workloadIdentityPools/bridge-federated-pool/providers/aws-hybrid-iam" \
       --aws \
       --output-file=/etc/gcp/wif-aws-cred.json
     export GOOGLE_APPLICATION_CREDENTIALS=/etc/gcp/wif-aws-cred.json
     ```

### 4.3 Scenario C — Legacy Static Keys (`VERIFIED_HMAC_MAPPING` Transition Mode)

For legacy VMs or third-party appliances that hardcode static `AKIA...` keys or Azure SharedKeys and cannot yet adopt OIDC:
1. Do **not** reuse live AWS IAM Access Keys or Azure Storage master keys inside GCP.
2. Mint dedicated bridge-scoped verifier keys and store each `HMACKeyRecord` (`KeyID`, verifier secret, `TargetServiceAccount`, `PrincipalLabel`) in **GCP Secret Manager** (`SecretVerifierProvider`), bound to a dedicated least-privilege target GCP Service Account (`orders-legacy-vm@<project>.iam.gserviceaccount.com`).
3. Grant the bridge Service Account `roles/secretmanager.secretAccessor` on those verifier secrets and `roles/iam.serviceAccountTokenCreator` on the mapped target Service Accounts.

### 4.4 Scenario D — AWS CI Sandbox for Golden Vector Drift Capture (`infra/ci-bootstrap/aws/main.tf`)

To run `weekly-golden-vectors.yml` against ephemeral AWS resources (`< $0.05/run`):
- Provision `aws_iam_openid_connect_provider` for `https://token.actions.githubusercontent.com` (`client_id_list = ["sts.amazonaws.com"]`).
- Create IAM role `GcpBridgeGoldenVectorRecorder` trusting both legacy and GitHub 2026 immutable subject formats (`repo:<owner>@<owner_id>/<repo>@<repo_id>:environment:golden-vector-capture` and `repo:<owner>/<repo>:environment:golden-vector-capture`) with `sts:AssumeRoleWithWebIdentity` + `sts:TagSession`.
- Scope IAM permissions strictly to `gcp-bridge-vec-*` resources (`/gcp-bridge-vec/*` for SSM) and account for any AWS Organization Service Control Policies (SCPs) restricting allowed regions (for example, `us-east-2`).

---

## 5. Wiring Into `cloud-migration-bridges` (Terraform & Runtime Env Vars)

### 5.1 Terraform Composition Example

Every bridge module wraps `//terraform/modules/_shared`. Here is an end-to-end production configuration enabling `FEDERATED_PRINCIPAL` with Entra ID OIDC, Cloud KMS STS sealing, and `compliance_strict` 4-layer audit logging:

```hcl
module "s3_federated_bridge" {
  source = "git::https://github.com/mdhedley/cloud-migration-bridges.git//terraform/modules/aws-s3-advanced?ref=v0.5.0"

  project_id          = var.gcp_project_id
  region              = var.gcp_region
  name_prefix         = "orders-prod"
  deployment_topology = "sidecar_spec" # or "cloud_run_internal" (with vpc_network_id)
  workload_sa_email   = google_service_account.orders_bridge.email

  # Cryptographic Federation & Stateless STS Session Sealing
  auth_mode                  = "FEDERATED_PRINCIPAL"
  workforce_identity_pool_id = google_iam_workforce_pool.corp_workforce.name # "locations/global/workforcePools/corp-workforce-pool"
  oidc_jwks_uri              = "https://login.microsoftonline.com/${var.entra_tenant_id}/discovery/v2.0/keys"
  oidc_issuer                = "https://login.microsoftonline.com/${var.entra_tenant_id}/v2.0"
  sts_session_kms_key_id     = google_kms_crypto_key.sts_session_aead.id

  # Layer 4 Immutable Audit Sink
  audit_profile                  = "compliance_strict"
  immutable_audit_retention_days = 2555 # 7 years locked retention

  buckets = [
    {
      name         = "orders-documents"
      kms_key_name = google_kms_crypto_key.sts_session_aead.id
    }
  ]
}
```

> [!WARNING]
> **Critical Implementation Details Across `_shared` and Bridge Runtime (`boot.go` / `config.go`):**
> 1. **Full Provider-Qualified STS Audience:** Google's `sts.googleapis.com/v1/token` expects a **provider-qualified** `audience` (`//iam.googleapis.com/locations/global/workforcePools/<POOL_ID>/providers/<PROVIDER_ID>` or `//iam.googleapis.com/projects/<PROJECT_NUMBER>/locations/global/workloadIdentityPools/<POOL_ID>/providers/<PROVIDER_ID>`).
>    - Bridge child modules expose `workforce_identity_pool_id` (`locations/global/workforcePools/<pool-id>` validated by `_shared/variables.tf`). When wiring **live RFC 8693 `sts.googleapis.com` token exchange** with Workload Identity Pools or explicit `OIDC_AUDIENCE`, compose [`//terraform/modules/_shared`](../../terraform/modules/_shared/README.md) directly (`workload_identity_pool_id`, `oidc_audiences`, `audit_config_services`) or supply the full provider-qualified pool path in `WORKLOAD_IDENTITY_POOL_ID` (note that `_shared` strips reserved identity keys like `WORKLOAD_IDENTITY_POOL_ID` and `OIDC_AUDIENCE` from `extra_env_vars`).
> 2. **Strict Asymmetric JWT Enforcement:** In production, `JWKSVerifier` (`bridges/pkg/bridgecore/auth/jwks.go`) accepts **only** asymmetric signatures (`RS256`, `PS256`, `ES256`, minimum 2048-bit RSA keys). `HS256` tokens are rejected unless running in local test mode with `MOCKGCP_ENDPOINT` explicitly set.
> 3. **High-QPS Shared Connection Pools (`X-Bridge-Actor-Token` & Stage 2 `with_audit_actor`):** Apps using a single shared SDK client pool can attach `X-Bridge-Actor-Token: <User OIDC JWT>` per HTTP call (Stage 1) or wrap calls with `with_audit_actor(...)` (Stage 2). `bridgecore` verifies the JWT signature locally against cached JWKS keys in `< 0.05 ms` with zero per-request STS round trips and propagates the verified actor into Audit Layers 2, 3, and 4.

### 5.2 Complete Runtime Identity & Audit Environment Variable Reference

These exact environment variables are parsed by `bridges/pkg/bridgecore/config.go` and `bridges/pkg/bridgecore/auth/mode.go`:

| Variable | Default | Required For `FEDERATED_PRINCIPAL`? | Description |
|---|---|---|---|
| `AUTH_MODE` | `FEDERATED_PRINCIPAL` | Yes | `FEDERATED_PRINCIPAL`, `VERIFIED_HMAC_MAPPING`, or `WORKLOAD_PASSTHROUGH` (`127.0.0.1` loopback only). |
| `BRIDGE_ALLOW_NON_LOOPBACK_PASSTHROUGH` | `false` | No | Keep `false`; Terraform `_shared` locks this to `"false"`. |
| `WORKFORCE_IDENTITY_POOL_ID` | `""` | Workforce mode | Workforce pool/provider path for `sts.googleapis.com` RFC 8693 exchange & `principalSubject` formatting. |
| `WORKLOAD_IDENTITY_POOL_ID` | `""` | Workload Pool mode | Project Workload Identity provider path (`//iam.googleapis.com/projects/<NUM>/locations/global/workloadIdentityPools/<POOL>/providers/<PROV>`). |
| `OIDC_JWKS_URI` | `""` | **Yes** | HTTPS JWKS endpoint (e.g., `https://login.microsoftonline.com/<TENANT>/discovery/v2.0/keys`). Refreshed every `15m` with `24h` stale tolerance. |
| `OIDC_ISSUER` | `""` | Recommended | Expected JWT `iss` claim (e.g., `https://login.microsoftonline.com/<TENANT>/v2.0`). |
| `OIDC_AUDIENCE` | `""` | Recommended | Comma-separated accepted `aud` values (e.g., `api://<TENANT>/cloud-migration-bridges`). |
| `STS_SESSION_KMS_KEY_ID` | `""` | Multi-replica AWS STS | Full Cloud KMS CryptoKey resource ID for `KMSEnvelopeSealer` stateless session tokens. |
| `GCP_STS_ENDPOINT` / `STS_ENDPOINT` | `https://sts.googleapis.com/v1/token` | No | RFC 8693 token exchange endpoint (`GCP_STS_ENDPOINT` or `STS_ENDPOINT`). |
| `GCP_IAM_CREDENTIALS_ENDPOINT` | `https://iamcredentials.googleapis.com` | `VERIFIED_HMAC_MAPPING` | IAM Credentials endpoint for per-caller Service Account impersonation. |
| `STS_ACCOUNT_ID` | `000000000000` | No | Default 12-digit synthetic AWS account ID returned by built-in STS `GetCallerIdentity`. |
| `STS_REGION` | `us-east-1` | No | Region scope used by built-in STS Broker responses. |
| `STS_DEFAULT_DURATION_SECONDS` | `3600` | No | STS session lifetime in `[900, 43200]` seconds (`15m`–`12h`). |
| `AUDIT_PROFILE` | `mutations_and_denials` | No | `compliance_strict`, `mutations_and_denials`, or `minimal`. |
| `AUDIT_LOG_RAW_KEYS` | `false` | No | Default `false` emits salted SHA-256 `keyHash` in Layer 4 `bridge.audit.v1` logs to avoid PII/PHI exposure. |

---

## 6. End-to-End Verification & Troubleshooting

### 6.1 Step-by-Step Verification Checklist

1. **Inspect the Incoming OIDC JWT (`iss`, `aud`, `alg`, `kid`, Identity Claims):**
   ```bash
   python3 -c '
   import base64, json, os, sys
   hdr, pay, _ = os.environ["TEST_JWT"].split(".")
   dec = lambda s: json.loads(base64.urlsafe_b64decode(s + "=" * (-len(s) % 4)))
   print("HEADER :", json.dumps(dec(hdr), indent=2))
   print("PAYLOAD:", json.dumps(dec(pay), indent=2))
   '
   ```
   Confirm: `"alg": "RS256"` (not `"none"` or `"HS256"`), `"iss"` ends in `/v2.0` (Entra), `"aud"` matches `OIDC_AUDIENCE` and GCP provider `allowed_audiences`, and `"email"`, `"upn"`, or `"oid"` is present.

2. **Test Live GCP RFC 8693 Token Exchange (`sts.googleapis.com`):**
   ```bash
   AUDIENCE="//iam.googleapis.com/projects/${GCP_PROJECT_NUMBER}/locations/global/workloadIdentityPools/bridge-federated-pool/providers/entra-id-oidc"

   curl -sf -X POST "https://sts.googleapis.com/v1/token" \
     -H "Content-Type: application/x-www-form-urlencoded" \
     -d "grant_type=urn:ietf:params:oauth:grant-type:token-exchange" \
     -d "audience=${AUDIENCE}" \
     -d "scope=https://www.googleapis.com/auth/cloud-platform" \
     -d "requested_token_type=urn:ietf:params:oauth:token-type:access_token" \
     -d "subject_token=${TEST_JWT}" \
     -d "subject_token_type=urn:ietf:params:oauth:token-type:jwt" | jq '{token_type, expires_in, issued_token_type}'
   ```

3. **Test Built-In AWS STS Broker & SigV4 Loop (`:8081` or `:8090`):**
   ```bash
   export AWS_ENDPOINT_URL_STS="http://127.0.0.1:8090"
   aws sts assume-role-with-web-identity \
     --role-arn "arn:aws:iam::123456789012:role/OrdersAppRole" \
     --role-session-name "verify-federation" \
     --web-identity-token "$TEST_JWT" \
     --output json > /tmp/sts-creds.json

   AWS_ACCESS_KEY_ID="$(jq -r .Credentials.AccessKeyId /tmp/sts-creds.json)" \
   AWS_SECRET_ACCESS_KEY="$(jq -r .Credentials.SecretAccessKey /tmp/sts-creds.json)" \
   AWS_SESSION_TOKEN="$(jq -r .Credentials.SessionToken /tmp/sts-creds.json)" \
   aws sts get-caller-identity
   ```

4. **Verify All 4 Audit Layers in Cloud Logging:**
   ```bash
   # Layer 1-3: Native Data Access Audit Log (principalSubject + requestMetadata.reason + customAudit)
   gcloud logging read \
     'logName:"cloudaudit.googleapis.com%2Fdata_access"' \
     --project="$GCP_PROJECT_ID" --limit=5 --format=json

   # Layer 4: Locked Immutable Bridge Audit Log (ALLOW & DENY decisions)
   gcloud logging read \
     'jsonPayload.schemaVersion="bridge.audit.v1"' \
     --project="$GCP_PROJECT_ID" --limit=10 --format=json
   ```

### 6.2 Common Failure Modes & Exact Fixes

| Symptom / Error | Root Cause | Exact Fix |
|---|---|---|
| `issuer mismatch` (`https://sts.windows.net/<tid>/` vs `/v2.0`) | Entra Resource App still defaults to v1.0 tokens | Set `api { requested_access_token_version = 2 }` on the **Resource App** registration (§3.1). |
| `audience mismatch` (`00000003-...` GUID vs `api://...`) | Client requested Microsoft Graph scope or wrong audience format | Request scope `api://<TENANT_ID>/cloud-migration-bridges/.default` (or `access_as_user`) and align `OIDC_AUDIENCE` with GCP provider `allowed_audiences`. |
| GCP STS returns `400 invalid_target` / `invalid_audience` | `audience` passed to `sts.googleapis.com` omitted `/providers/<id>` | Use the full provider-qualified resource path `//iam.googleapis.com/.../providers/<provider-id>` (§5.1). |
| Bridge refuses to boot (`ErrNonLoopbackPassthrough`) | `AUTH_MODE=WORKLOAD_PASSTHROUGH` paired with `0.0.0.0` or `cloud_run_internal` | Switch to `AUTH_MODE=FEDERATED_PRINCIPAL` (or `VERIFIED_HMAC_MAPPING`), or bind sidecar to `127.0.0.1` (`sidecar_spec`). |
| `AssumeRoleWithWebIdentity` succeeds locally, fails across replicas (`ErrInvalidClientTokenId`) | `STS_SESSION_KMS_KEY_ID` unset (each replica generated an ephemeral in-memory AES key) | Set `sts_session_kms_key_id` to a shared Cloud KMS CryptoKey and grant `roles/cloudkms.cryptoKeyEncrypterDecrypter` to `workload_sa_email`. |
| `403 SignatureDoesNotMatch` / `ExpiredToken` on AWS bridge calls | Host clock skew `> 5 minutes` (SigV4) or `> 30 seconds` (OIDC JWT), or proxy strips `Host` | Ensure NTP sync and verify reverse proxies forward the exact `Host` header signed by the AWS SDK. |
| `401` / `403` when Azure Key Vault SDK probes `AZURE_KEYVAULT_URL` | SDK expects HTTPS challenge verification on loopback HTTP | Set `KEYVAULT_DISABLE_CHALLENGE_RESOURCE_VERIFICATION=true` in app env vars (or expose TLS with matching `OIDC_ISSUER`). |
| GKE pod fails GCP calls with `PERMISSION_DENIED` on Workload Identity | Missing Kubernetes-to-Google SA binding or wrong namespace | Grant `roles/iam.workloadIdentityUser` to `serviceAccount:<PROJECT>.svc.id.goog[<NS>/<KSA>]` and annotate the KSA with `iam.gke.io/gcp-service-account`. |
| GitHub Actions OIDC fails on AWS/Azure with `Not authorized to perform sts:AssumeRoleWithWebIdentity` | Repository uses GitHub's 2026 immutable `sub` claim format (`owner@id/repo@id`) | Include both `repo:<owner>@<owner_id>/<repo>@<repo_id>:environment:<env>` and legacy `repo:<owner>/<repo>:environment:<env>` in trust policies (§4.4). |
| AWS CI golden-vector capture skipped or denied with `Service Control Policy` | AWS Organization SCP restricts region (e.g., permits `us-east-2` only) | Set `aws_region` / `AWS_VECTOR_REGION` to an SCP-allowed region (for example, `us-east-2`). |
