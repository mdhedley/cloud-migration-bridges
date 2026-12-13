# `github.com/mdhedley/cloud-migration-bridges/sdks/go/secretskms`

> **Maturity: Preview** — `Client` currently implements `GetSecretValue`, `KMSEncrypt`, and `KMSDecrypt` alongside `GKMS`/JCS crypto helpers and `PrincipalCache`. Secret writes (`PutSecretValue`, `CreateSecret`, `DeleteSecret`), SSM Parameter Store, Azure Key Vault, and Azure App Configuration methods are **not yet wrapped** in Go — use `client.Native()` (`*secretmanager.Client`), `client.NativeKMS()` (`*kms.KeyManagementClient`), or the Stage 1 Go `secrets-config-kms` sidecar.

Pure-Go Stage 2 **preview** AWS Secrets Manager and AWS KMS wrapper around GCP Secret Manager (`*secretmanager.Client` from `cloud.google.com/go/secretmanager/apiv1`) and Cloud KMS (`*kms.KeyManagementClient` from `cloud.google.com/go/kms/apiv1`).

- **Repository:** [`https://github.com/mdhedley/cloud-migration-bridges`](https://github.com/mdhedley/cloud-migration-bridges)
- **License:** Apache-2.0 ([`LICENSE`](../../../LICENSE))
- **Maturity / Release Status:** **Preview** (`v0.5.0`, currently untagged in git; requires `sdks/go/core` only)

## Capabilities

- `Client` and `NewClient(sm, kmsClient, projectID, cache, opts...)` supporting `GetSecretValue`, `KMSEncrypt`, and `KMSDecrypt` with `X-Goog-Request-Reason` gRPC audit metadata propagation.
- Secret ARN/path normalization (`NormalizeSecretName`), UTF-16-sorted canonical JSON AAD serialization (`CanonicalAAD`), and `GKMS\x01` ciphertext envelope framing (`WrapGKMS`, `UnwrapGKMS`).
- HMAC-SHA256-partitioned per-principal caching (`PrincipalCache`, `NewPrincipalCache`, `Get`, `Set`, `InvalidateResource`).
- `MapError` sentinels (`ErrNotFound`, `ErrDenied`, `ErrBadCipher`, `ErrBusy`), `.Native()` (`*secretmanager.Client`) & `.NativeKMS()` (`*kms.KeyManagementClient`) Stage 3 escape hatches, and `ForAuditActor` / `core.WithAuditActor` propagation.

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
		Reason: "decrypt-token",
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

	// Stage 3 escape hatches: access native Secret Manager and Cloud KMS clients directly
	_, _ = client.Native(), client.NativeKMS()
}
```

## Installation

### Pre-Tag Local Checkout (Untagged `v0.5.0`)

Because `v0.5.0` is untagged and Go ignores `replace` directives inside dependency `go.mod` files, external consumers using a local checkout must include `secretskms` and `core` in a `go.work` workspace or in their own `go.mod` (`secretskms` does **not** require `bridges/pkg/querycore`):

```bash
# Option A: go.work (recommended)
git clone https://github.com/mdhedley/cloud-migration-bridges.git /path/to/cloud-migration-bridges
go work init . \
  /path/to/cloud-migration-bridges/sdks/go/core \
  /path/to/cloud-migration-bridges/sdks/go/secretskms
```

Run `go build ./...` / `go test ./...` directly against `go.work` (avoid `go mod tidy` pre-tag, as it ignores `go.work` and attempts to fetch untagged modules).

```go
// Option B: consumer go.mod
require (
	github.com/mdhedley/cloud-migration-bridges/sdks/go/core v0.0.0
	github.com/mdhedley/cloud-migration-bridges/sdks/go/secretskms v0.0.0
)

replace (
	github.com/mdhedley/cloud-migration-bridges/sdks/go/core => /path/to/cloud-migration-bridges/sdks/go/core
	github.com/mdhedley/cloud-migration-bridges/sdks/go/secretskms => /path/to/cloud-migration-bridges/sdks/go/secretskms
)
```

After adding the `require` and `replace` blocks to `go.mod`, run `go mod tidy` to populate `go.sum` and transitive dependencies.

### Post-Tag (`v0.5.0`)

Once `sdks/go/core/v0.5.0` and `sdks/go/secretskms/v0.5.0` are published (and relative `replace` directives are removed from the tagged `go.mod`):

```bash
go get github.com/mdhedley/cloud-migration-bridges/sdks/go/secretskms@v0.5.0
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
