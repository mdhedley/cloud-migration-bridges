# `github.com/mdhedley/cloud-migration-bridges/sdks/go/secretskms`

Pure-Go Stage 2 **GA** wrapper around GCP Secret Manager (`*secretmanager.Client` from `cloud.google.com/go/secretmanager/apiv1`) and Cloud KMS (`*kms.KeyManagementClient` from `cloud.google.com/go/kms/apiv1`) for AWS Secrets Manager, AWS SSM Parameter Store, AWS KMS, Azure Key Vault, and Azure App Configuration.

- **Repository:** [`https://github.com/mdhedley/cloud-migration-bridges`](https://github.com/mdhedley/cloud-migration-bridges)
- **License:** Apache-2.0 ([`LICENSE`](../../../LICENSE))
- **Maturity / Release Status:** **GA** (`v0.5.2`, requires `github.com/mdhedley/cloud-migration-bridges/sdks/go/core v0.5.2`)

## Capabilities

All 20 canonical Stage 2 operations across five cloud services with `X-Goog-Request-Reason` gRPC audit metadata propagation (`ForAuditActor` / `core.WithAuditActor`) and `.Native()` / `.NativeKMS()` Stage 3 escape hatches:

- **AWS Secrets Manager:** `CreateSecret`, `PutSecretValue`, `GetSecretValue`, `GetSecretValueWithOptions` (`AWSCURRENT`, `AWSPREVIOUS`, explicit `VersionId`), `DeleteSecret` (recovery-window soft delete or `ForceDeleteWithoutRecovery`), and `RestoreSecret`.
- **AWS SSM Parameter Store:** `PutParameter` (`String`, `StringList`, `SecureString` with `Overwrite` semantics and `bridge_type` label), `GetParameter` (`PrincipalCache` isolation and `ErrUnsupportedOp` for `SecureString` when `!withDecryption`), and `DeleteParameter`.
- **AWS KMS:** `KMSEncrypt`, `KMSDecrypt`, `KMSGenerateDataKey` (`AES_256`, `AES_128`), and `KMSSign` (`RAW` SHA-256/384/512 and `DIGEST`), backed by RFC 8785 canonical JSON AAD (`CanonicalAAD`) and `GKMS\x01` envelope framing (`WrapGKMS`, `UnwrapGKMS`).
- **Azure Key Vault:** `KVSetSecret`, `KVGetSecret`, `KVGetKey`, `KVSign`, and `KVGetCertificate` (with SHA-1 `x5t` thumbprint).
- **Azure App Configuration:** `SetConfigurationSetting` (with `ifMatchETag` preconditions), `GetConfigurationSetting` (returns `nil, nil` on `ifNoneMatchETag` 304 Not Modified), `SetReadOnly` (read-only lock enforcement), `DeleteConfigurationSetting`, and `AppConfigSecretID`.
- **Caching & Errors:** HMAC-SHA256-partitioned per-principal caching (`PrincipalCache`, `NewPrincipalCache`, `Get`, `Set`, `SetIfGeneration`, `InvalidateResource`), `NormalizeSecretName`, `ValidateDeleteSecretWindow`, `ResolveSecretVersionRef`, `ParseJSONObjectPayload`, and `MapError` with typed sentinels (`ErrNotFound`, `ErrDenied`, `ErrBadCipher`, `ErrBusy`, `ErrInvalidParam`, `ErrExists`, `ErrConflict`, `ErrPreconditionFailed`, `ErrInvalidRequest`, `ErrUnsupportedOp`).

## Quick Usage

```go
package main

import (
	"context"
	"log"
	"time"

	kms "cloud.google.com/go/kms/apiv1"
	secretmanager "cloud.google.com/go/secretmanager/apiv1"
	"github.com/mdhedley/cloud-migration-bridges/sdks/go/core"
	"github.com/mdhedley/cloud-migration-bridges/sdks/go/secretskms"
)

func main() {
	ctx := core.WithAuditActor(context.Background(), core.AuditActor{
		Actor:  "api-server@example.com",
		Reason: "rotate-and-sign",
	})

	sm, err := secretmanager.NewClient(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer sm.Close()

	kmsClient, err := kms.NewKeyManagementClient(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer kmsClient.Close()

	cache := secretskms.NewPrincipalCache(nil, 60*time.Second)
	client, err := secretskms.NewClient(sm, kmsClient, "my-gcp-project", cache)
	if err != nil {
		log.Fatal(err)
	}

	val, err := client.GetSecretValue(ctx, "prod/api-key")
	if err != nil {
		log.Fatal(err)
	}
	_ = val

	param, err := client.GetParameter(ctx, "/prod/db/pass", true)
	if err != nil {
		log.Fatal(err)
	}
	_ = param

	// Stage 3 escape hatches: access native Secret Manager and Cloud KMS clients directly
	_, _ = client.Native(), client.NativeKMS()
}
```

## Installation

### Local Checkout / Go Workspace

```bash
git clone https://github.com/mdhedley/cloud-migration-bridges.git /path/to/cloud-migration-bridges
go work init . \
  /path/to/cloud-migration-bridges/sdks/go/core \
  /path/to/cloud-migration-bridges/sdks/go/secretskms
```

### Tagged Module (`v0.5.2`)

```bash
go get github.com/mdhedley/cloud-migration-bridges/sdks/go/secretskms@v0.5.2
```

## Build, GoDoc & Test

```bash
cd sdks/go/secretskms
GOWORK=off GOTOOLCHAIN=local go vet ./...
GOWORK=off GOTOOLCHAIN=local go test -race -count=1 ./...
GOWORK=off GOTOOLCHAIN=local go doc .
```

## References

- **Go SDK Workspace:** [`sdks/go/README.md`](../README.md)
- **Service Specification:** [`docs/specs/tier-1/11-secrets-config-kms.md`](../../../docs/specs/tier-1/11-secrets-config-kms.md)
- **Golden Vectors:** [`conformance/vectors/tier-a/secrets-config-kms.golden.json`](../../../conformance/vectors/tier-a/secrets-config-kms.golden.json)
