# Tier-2 Bridge Specification 03: Customer Identity, OIDC Federation & Blocking Claims (`identity-cognito-entra`)

| Metadata | Value |
| :--- | :--- |
| **Bridge ID / Slug** | `T2-03` / `identity-cognito-entra` |
| **Feature ID** | `F28` (Wave 4 — `M5.4c`) |
| **Tier** | Tier-2 (Customer Identity & Access Management — CIAM) |
| **Source Services** | AWS Cognito User Pools (`AWSCognitoIdentityProviderService.*`, Hosted OAuth2/OIDC) & Microsoft Entra External ID / Azure AD B2C (OIDC v2.0 Policies, Graph B2C User Provisioning) |
| **Target GCP Services** | Google Cloud Identity Platform (`identitytoolkit.googleapis.com/v1`, `securetoken.googleapis.com/v1`, Multi-Tenancy, SAML/OIDC Inbound Federation) + Cloud Run Blocking Functions (`beforeCreate`, `beforeSignIn`) + Cloud Firestore (optional `>1,000B` claims overflow & group reverse-index) |
| **Stage 1 Binary & Port** | `ghcr.io/mdhedley/cloud-migration-bridges/identity-cognito-entra` (`127.0.0.1:8094`, Go 1.24, distroless nonroot, `<25 MB`) |
| **Terraform Module** | `//terraform/modules/identity-cognito-entra` |
| **Default Data Mode** | `BILINGUAL_NATIVE` (preserves `sub` 1:1 and stamps Cognito/Entra claims directly into Google-signed JWTs!) |
| **Default Identity & Audit Mode** | `FEDERATED_PRINCIPAL` (`VERIFIED_HMAC_MAPPING` & `127.0.0.1`-only `WORKLOAD_PASSTHROUGH` supported; `audit_profile = "compliance_strict"`) |

---

## 1. Executive Summary & Architectural Goals

Replacing **AWS Cognito User Pools** or **Microsoft Entra External ID / Azure AD B2C** normally stalls migrations because three tightly coupled contracts break simultaneously:
1. **Database Foreign Keys (`sub` / `oid`):** Changing user subject UUIDs breaks ownership rows across DynamoDB, Cosmos DB, Firestore, Spanner, and PostgreSQL.
2. **Backend Resource Server JWT Validation:** API Gateways and Spring/ASP.NET/Express middlewares validate OIDC discovery (`/.well-known/openid-configuration`), `jwks_uri`, and source-specific claims (`cognito:username`, `cognito:groups`, `oid`, `tid`, `roles`, `scp`).
3. **Programmatic Auth & Admin SDK Calls:** Microservices call `AWSCognitoIdentityProviderService.*` (`InitiateAuth`, `SignUp`, `GetUser`, `AdminGetUser`, `AdminCreateUser`, `AdminAddUserToGroup`) directly.

`identity-cognito-entra` solves all three on **Google Cloud Identity Platform** by preserving `sub` (`localId`) 1:1 on import, serving Cognito & Entra B2C OIDC discovery + `/jwks.json` + `/oauth2/*` + `AWSCognitoIdentityProviderService.*` on `:8094`, and running a deterministic **Blocking Function handler (`/_blocking/beforeSignIn` & `/_blocking/beforeCreate`)** that enforces Identity Platform's **1,000-byte custom-claims ceiling** without `500` errors.

### 1.1 Go Workspace & Package Blueprint (`bridges/`)

```text
bridges/
├── cmd/identity-cognito-entra/
│   └── main.go                             # Boots Stage 1 runtime & OIDC/Blocking server on 127.0.0.1:8094
└── internal/identity/
    ├── config.go                           # IDENTITY_TOOLKIT_ENDPOINT, issuer URLs, RSA/JWKS key config
    ├── router.go                           # Mux: Cognito JSON-RPC 1.1, OIDC Discovery/JWKS/OAuth2, Blocking hooks
    ├── cognito_idp.go                      # AWSCognitoIdentityProviderService.* handlers & error mapping
    ├── oidc_oauth.go                       # /.well-known/openid-configuration (root, Cognito, Entra B2C), /jwks.json, /oauth2/*
    ├── blocking_claims.go                  # /_blocking/beforeSignIn & beforeCreate + <=1,000B claims_overflow engine
    ├── token_signer.go                     # Ephemeral/KMS RS256 JWT minting & strict JWKS verification (for local/mockgcp & custom tokens)
    ├── migration_hook.go                   # Optional zero-password-reset progressive login verification hook
    ├── backend.go                          # Identity backend interface (SignUp, SignIn, Lookup, AdminCRUD, Groups)
    ├── backend_identitytoolkit.go          # GCP Identity Platform REST client (compatible with mockgcp IdentityHandler!)
    ├── backend_memory.go                   # Deterministic in-memory user/group/token store for Layer 1 unit tests
    └── identity_test.go                    # Unit tests covering auth, forged JWTs, OIDC, and >1,000B claims overflow
```

---

## 2. Connectivity, Environment Variables & Multi-Surface Router (`:8094`)

### 2.1 Environment Variable Contract

| Variable | Sidecar Default / Example | Purpose |
| :--- | :--- | :--- |
| `BRIDGE_LISTEN_ADDR` | `127.0.0.1:8094` | Canonical collision-free sidecar port (`D-5`). |
| `AWS_ENDPOINT_URL_COGNITO_IDP` | `http://127.0.0.1:8094` | Redirects `boto3.client("cognito-idp")` and AWS SDK v2/v3 Cognito IDP clients. |
| `AWS_ENDPOINT_URL_STS` | `http://127.0.0.1:8094` | Built-in STS Broker for SigV4 verification on `Admin*` Cognito calls in `FEDERATED_PRINCIPAL`. |
| `ENTRA_AUTHORITY_ENDPOINT` | `http://127.0.0.1:8094` | Redirects MSAL / ASP.NET / Spring OIDC discovery & token endpoints during Stage 1. |
| `IDENTITY_TOOLKIT_ENDPOINT` | `https://identitytoolkit.googleapis.com` | Overridden in Layer 2 / E2E tests (`MOCKGCP_URL`) to route to `mockgcp` `IdentityHandler` (`/v1/accounts:*`). |
| `OIDC_PUBLIC_ISSUER_BASE` | `http://127.0.0.1:8094` | Base URL stamped into `issuer`, `jwks_uri`, `token_endpoint`, and `userinfo_endpoint` in OIDC discovery JSON. |
| `CLAIMS_OVERFLOW_MAX_BYTES` | `950` (hard ceiling `1000`) | Byte budget for compact UTF-8 JSON `customClaims` before `claims_overflow = true` truncation triggers. |
| `BOOTSTRAP_USERS_JSON` | Optional dev/E2E JSON seed | Pre-populates test users (or `E2E_COGNITO_USER` / `E2E_COGNITO_PASSWORD` when `AUTO_PROVISION_DEV=true`). |

### 2.2 HTTP Route Dispatch Matrix (`router.go`)

| HTTP Method & Path Pattern | Protocol | Handler & Contract |
| :--- | :--- | :--- |
| `POST /` (`X-Amz-Target: AWSCognitoIdentityProviderService.<Op>`) | AWS JSON 1.1 (`application/x-amz-json-1.1`) | `cognito_idp.Handle` (all user & admin operations in §3.1). |
| `POST /` (`Action=AssumeRole*` / `GetCallerIdentity`) | AWS STS Query XML | Built-in `bridgecore/auth` STS Identity Broker. |
| `GET /.well-known/openid-configuration` | OIDC Discovery 1.0 | Root OIDC metadata JSON (`issuer`, `jwks_uri`, `authorization_endpoint`, `token_endpoint`, `userinfo_endpoint`, `id_token_signing_alg_values_supported: ["RS256"]`). |
| `GET /{poolId}/.well-known/openid-configuration` | AWS Cognito OIDC Discovery | Pool-scoped Cognito OIDC metadata (`E2E-T1-F28-04`, `E2E-T4-13`). |
| `GET /{tenant}/{policy}/v2.0/.well-known/openid-configuration` | Entra External ID / B2C OIDC Discovery | Tenant + B2C user-flow policy (`B2C_1_*`) OIDC metadata (`E2E-T4-13`). |
| `GET /jwks.json` (and `/{poolId}/.well-known/jwks.json`) | RFC 7517 JWK Set | Returns `200 OK` `{"keys": [{"kty": "RSA", "kid": "...", "use": "sig", "alg": "RS256", "n": "...", "e": "..."}]}` (`E2E-T1-F28-04`). |
| `POST /oauth2/token` (and `/{tenant}/{policy}/oauth2/v2.0/token`) | OAuth 2.0 Token Endpoint | Supports `grant_type=authorization_code`, `refresh_token`, `password` (migration/test), and `client_credentials`. |
| `GET /oauth2/userInfo` (and `POST /oauth2/userInfo`) | OIDC UserInfo | Cryptographically verifies `Authorization: Bearer <AccessToken>`; returns **`401 Unauthorized`** (`WWW-Authenticate: Bearer error="invalid_token"`) on missing/forged/expired JWTs (`E2E-T2-F28-04`)! |
| `POST /_blocking/beforeSignIn` & `POST /_blocking/beforeCreate` | Identity Platform Blocking Webhook | Injects bilingual Cognito/Entra claims and enforces the `<= 1,000B` `claims_overflow` algorithm (§3.2). |
| `GET /healthz/live`, `GET /healthz/ready`, `GET /metrics` | Bridge Observability | Standard `bridgecore/telemetry` probes and Prometheus metrics. |

---

## 3. Deep Protocol, Security & Claims Overflow Specifications

### 3.1 AWS Cognito IDP Operations & Exact Wire Error Mapping (`cognito_idp.go`)

All Cognito IDP errors use AWS JSON 1.1 format: `{"__type": "<ExceptionName>", "message": "<human-readable>"}` with `X-Bridge-Error-Origin` header attached.

| Cognito Operation | Request Keys | Identity Platform (`identitytoolkit/v1`) Translation & Exact Error Codes |
| :--- | :--- | :--- |
| **`InitiateAuth`** | `AuthFlow` (`USER_PASSWORD_AUTH`, `REFRESH_TOKEN_AUTH`), `ClientId`, `AuthParameters` (`USERNAME`, `PASSWORD`, `REFRESH_TOKEN`) | - Calls `POST /v1/accounts:signInWithPassword` (`{"email": USERNAME, "password": PASSWORD, "returnSecureToken": true}`).<br>- Wraps/signs RS256 `IdToken` & `AccessToken` ( verifiable against `GET /jwks.json`!) containing `sub`, `email`, `cognito:username`, `cognito:groups`, `token_use` (`"id"` / `"access"`), returning `200` `{"AuthenticationResult": {"IdToken": "...", "AccessToken": "...", "RefreshToken": "...", "ExpiresIn": 3600, "TokenType": "Bearer"}, "ChallengeParameters": {}}`.<br>- **Error Mapping (`E2E-T2-F28-04`):** `EMAIL_NOT_FOUND` or `INVALID_PASSWORD` → HTTP **`400`** `{"__type": "NotAuthorizedException", "message": "Incorrect username or password."}`; `USER_DISABLED` → HTTP **`400`** `{"__type": "UserNotConfirmedException" | "NotAuthorizedException", "message": "User is disabled."}`.<br>- **`USER_SRP_AUTH`:** If `BRIDGE_ALLOW_SRP_CHALLENGE != "true"`, rejects with `400 InvalidParameterException` (`BRIDGE_SEMANTIC_MODE=strict`) instructing Stage 2 SDK or `USER_PASSWORD_AUTH` over TLS. |
| **`RespondToAuthChallenge`** | `ChallengeName` (`NEW_PASSWORD_REQUIRED`, `SOFTWARE_TOKEN_MFA`, `SMS_MFA`), `Session`, `ChallengeResponses` | Finalizes MFA or password update via `accounts/mfaSignIn:finalize` / `accounts:update` and returns `AuthenticationResult`. |
| **`SignUp` / `ConfirmSignUp`** | `ClientId`, `Username`, `Password`, `UserAttributes` (`[{Name, Value}]`) | `POST /v1/accounts:signUp` + `accounts:sendOobCode` → returns `{"UserConfirmed": bool, "UserSub": localId}`. Duplicate email (`EMAIL_EXISTS`) → `400 UsernameExistsException`. |
| **`ForgotPassword` / `ConfirmForgotPassword`** | `ClientId`, `Username`, `ConfirmationCode`, `Password` | `POST /v1/accounts:sendOobCode` (`PASSWORD_RESET`) / `POST /v1/accounts:resetPassword`. |
| **`GetUser`** | `AccessToken` | **MUST cryptographically verify `AccessToken` signature & expiry first (`E2E-T2-F28-04`)**—if invalid/forged/revoked (`validSince`), immediately return HTTP **`400`** `{"__type": "NotAuthorizedException", "message": "Invalid Access Token"}`! On valid token, calls `POST /v1/accounts:lookup` and returns `{"Username", "UserAttributes": [{"Name": "sub", "Value": ...}, {"Name": "email", "Value": ...}]}`. |
| **`UpdateUserAttributes` / `GlobalSignOut`** | `AccessToken` | Verifies `AccessToken`; calls `POST /v1/accounts:update` or `POST /v1/projects/{p}/accounts:revokeRefreshTokens` (updating `validSince` so previously issued tokens fail `GetUser` / `/oauth2/userInfo` immediately!). |
| **`AdminCreateUser` / `AdminSetUserPassword` / `AdminDisableUser` / `AdminEnableUser` / `AdminDeleteUser`** | `UserPoolId`, `Username`, `UserAttributes`, `TemporaryPassword` / `Password` | Requires verified caller authorization (`cpguard` / `auth`); invokes `projects/{p}/accounts:batchCreate`, `accounts:update`, or `accounts:delete`. |
| **`AdminGetUser`** | `UserPoolId`, `Username` | Calls `POST /v1/accounts:lookup` (`{"email": [Username]}` or `{"localId": [Username]}`). Missing user → `400 UserNotFoundException`. Found → `200` `{"Username": u.Email, "UserStatus": "CONFIRMED", "Enabled": !u.Disabled, "UserAttributes": [{"Name": "sub", "Value": u.LocalID}, {"Name": "email", "Value": u.Email}, {"Name": "email_verified", "Value": "true"}]}` (`E2E-T1-F28-04`). |
| **`ListUsers`** | `UserPoolId`, `Limit`, `PaginationToken`, `Filter` | Calls `POST /v1/projects/{p}/accounts:batchGet` with optional `email` / `sub` prefix filter → `{"Users": [...]}`. |
| **`AdminAddUserToGroup` / `AdminRemoveUserFromGroup` / `ListUsersInGroup`** | `UserPoolId`, `Username`, `GroupName` | Updates user group membership (`cognito:groups` array) and reverse index → `200 {}` / `{"Users": [...]}`. |
| **`DescribeUserPool` / `DescribeUserPoolClient`** | Discovery Read | `discovery_only`: Synthesizes User Pool metadata under `AUTO_PROVISION_DEV=false`. |
| **`CreateUserPool` / `DeleteUserPool` / `CreateUserPoolClient`** | Mutating DDL | `cpguard`: Blocked (`400 AccessDeniedException`, `X-Bridge-Error-Origin: bridge-cpguard`) when `AUTO_PROVISION_DEV=false`. |

### 3.2 Deterministic `<= 1,000`-Byte Blocking Claims Overflow Engine (`blocking_claims.go`)

Google Cloud Identity Platform aborts login with an internal error if a Blocking Function returns `customClaims` / `sessionClaims` whose compact UTF-8 JSON representation exceeds **1,000 bytes**. `POST /_blocking/beforeSignIn` and `POST /_blocking/beforeCreate` implement the following exact algorithm (verified by `E2E-T2-F28-03` and `E2E-T4-13`):

1. **Input Normalization:** Accepts Cloud Run Blocking Function JSON event (`{"userRecord": {"uid": ...}, ...}` or direct E2E/webhook payload `{"uid": "...", "tid": "...", "customClaims": {"cognito:groups": [...], "roles": [...]}}`).
2. **Bilingual Claim Stamping:** Preserves/populates scalar identity claims (`oid` = `uid`, `tid` if present, `cognito:username` if present).
3. **Byte-Budget Enforcement (`MAX_BYTES = 950`, hard assert `<= 1000`):**
   - Serializes candidate `claims` map with compact JSON (`json.Marshal` — zero whitespace, equivalent to Python `separators=(",", ":")`).
   - If `len(compactJSON) <= 950`: returns HTTP **`200 OK`** `{"sessionClaims": claims, "customClaims": claims}`.
   - If `len(compactJSON) > 950`:
     1. Persists the full untruncated `claims` map to the configured overflow store keyed by `uid` (Firestore `_bridge_idp_claims/{uid}` in production or bounded in-memory map in local/`mockgcp` mode).
     2. Sets `claims["claims_overflow"] = true` and `claims["claims_ref"] = uid`.
     3. Iteratively binary-searches / trims elements from array-valued claims (`cognito:groups`, `roles`, `scp`, largest array first) — and if non-array custom keys still exceed `950` bytes, drops lowest-priority non-reserved keys — until `len(compactJSON) <= 950` (**guaranteed `<= 1,000` UTF-8 bytes**).
     4. Increments `gcp_bridge_unmapped_feature_warnings_total{bridge="identity-cognito-entra", feature="custom_claims_overflow_1000b"}` and returns HTTP **`200 OK`** `{"sessionClaims": trimmedClaims, "customClaims": trimmedClaims}` (plus signed `"idToken"` when `issueToken` / tenant test mode is active).

---

## 4. Stage 1 &rarr; Stage 3 Direct Cutover, `sdks/*/core` & Composable Terraform Module

### 4.1 Stage 1 &rarr; Stage 3 + Shared `sdks/*/core` Helper

Because `identity-cognito-entra` is a **Tier-B** bridge, there are no separate Stage 2 Identity wrapper packages. Workloads graduate directly from the **Stage 1 Go Gateway** (`:8094`) to **native Google Cloud Identity Platform / Firebase Admin SDKs** (`resources_only`), optionally wrapping the native client with `Stage2Envelope` + `Stage2SDKConfig` from `sdks/*/core`:

| Language | `core` Package Coordinates | Native GCP Client (`.native`) & Audit Helper |
| :--- | :--- | :--- |
| **Python** | `cloud-migration-bridges-core` (`sdks/python/packages/core`) | `firebase_admin.auth` (`Stage2Envelope`, `Stage2SdkConfig`, `with_audit_actor(...)`) |
| **TypeScript** | `@cloud-migration-bridges/core` (`sdks/typescript/packages/core`) | `firebase-admin/auth` (`Stage2Envelope`, `loadStage2SdkConfigFromEnv`, `withAuditActor(...)`) |
| **Java 21** | `io.github.mdhedley:core` (`sdks/java/core`) | `com.google.firebase.auth.FirebaseAuth` (`Stage2Envelope`, `Stage2SdkConfig`, `withAuditActor(...)`) |
| **C# / .NET 8** | `CloudMigrationBridges.Core` (`sdks/dotnet/src/CloudMigrationBridges.Core`) | `FirebaseAdmin.Auth.FirebaseAuth` (`Stage2Envelope`, `Stage2SdkConfig`, `WithAuditActor(...)`) |
| **Go 1.24** | `github.com/mdhedley/cloud-migration-bridges/sdks/go/core` (`sdks/go/core`) | `firebase.google.com/go/v4/auth` (`NewStage2Envelope`, `LoadStage2SDKConfigFromEnv`, `core.WithAuditActor(ctx, ...)`) |

### 4.2 Terraform Module (`terraform/modules/identity-cognito-entra/`)

Wraps `../_shared` (`listen_port = 8094`, `source_cloud = "multi-cloud"`, `audit_profile = "compliance_strict"`) and provisions:
- `google_identity_platform_config` and optional multi-tenant `google_identity_platform_tenant` resources (`tenants` map).
- Optional `google_identity_platform_inbound_saml_config` and `google_identity_platform_oauth_idp_config` federation providers.
- Optional Firestore overflow collection IAM (`roles/datastore.user` when `enable_claims_overflow_store = true`) + least-privilege Identity Platform IAM (`roles/identityplatform.viewer` by default; `roles/identityplatform.admin` only in `devAutoProvisionIamRoles` or when `enable_admin_mutations = true` — **never** `roles/owner`, `roles/editor`, or `roles/admin`).
- Hermetic `tests/module.tftest.hcl` verifying `sidecar_spec`, `cloud_run_internal`, `resources_only`, and rejecting `cloud_run_internal` + `WORKLOAD_PASSTHROUGH` (`E2E-T1-F28-05`, `E2E-T2-F28-05`).

---

## 5. Mandatory Verification Gates

1. `go -C bridges test -race ./internal/identity/...` (verifying RS256 JWKS signing/verification, forged token `400`/`401` rejections, `GlobalSignOut` revocation, and `>1,000B` `claims_overflow` bounds).
2. All 5 `sdks/*/core` test suites + `terraform test` in `terraform/modules/identity-cognito-entra`.
3. Opaque-box E2E tests: `E2E-T1-F28-04`, `E2E-T1-F28-05`, `E2E-T2-F28-03`, `E2E-T2-F28-04`, `E2E-T2-F28-05`, and `E2E-T4-13`.
