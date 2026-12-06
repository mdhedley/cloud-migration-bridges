# Secrets, Config & KMS -> GCP 60-Second Local Quickstart

Run AWS Secrets Manager, AWS SSM Parameter Store, AWS KMS, Azure Key Vault, and Azure App Configuration workloads against a local GCP mock backend using `secrets-config-kms` (`http://127.0.0.1:8091`).

## Prerequisites

- **Always required:** `curl`
- **For local Docker Compose stack (default):** `docker` with Docker Compose v2 (`docker compose`)
- **Per-language toolchains (only required for the language(s) you select with `--lang`):**
  - `python`: `python3` (Python 3.12+ stdlib only, zero external packages)
  - `go`: Go `1.24` (`go`, stdlib only)

## 1. Start the Bridge + Local GCP Mock Backend

```bash
cd examples/quickstart-secrets-kms
docker compose up -d --build
```

The Compose stack configures local-dev settings (`AUTH_MODE=WORKLOAD_PASSTHROUGH`, `BRIDGE_ALLOW_NON_LOOPBACK_PASSTHROUGH=true`, `AUTO_PROVISION_DEV=true`, `ALLOW_DESTRUCTIVE_DEV=true`, `MOCKGCP_ENDPOINT=http://mockgcp:8099`), pre-seeds `alias/e2e-sym-key`, and exposes:

- Secrets/Config/KMS bridge on `http://127.0.0.1:8091`
- Local GCP mock backend (`mockgcp`) on `http://127.0.0.1:18091`

## 2. Run Quickstart Snippets (`./smoke.sh`)

```bash
./smoke.sh
```

Run a single language or point at an already-running bridge:

```bash
./smoke.sh --lang python
./smoke.sh --lang go
./smoke.sh --no-compose --endpoint http://127.0.0.1:8091 --lang python
```

### `smoke.sh` Options

| Flag | Default | Description |
|---|---|---|
| `--lang <langs>` | `all` | Comma-separated list of `all`, `python`, `go` |
| `--endpoint <url>` | `$AWS_ENDPOINT_URL_SECRETS_MANAGER` or `http://127.0.0.1:8091` | Target `secrets-config-kms` bridge URL |
| `--no-compose` | off | Skip Compose startup and teardown; use an already-running bridge |
| `-h`, `--help` | — | Print usage and exit `0` |

## 3. Configure Standard Cloud SDKs in Your App

Point AWS or Azure SDKs at the bridge:

```bash
export AWS_ENDPOINT_URL_SECRETS_MANAGER="http://127.0.0.1:8091"
export AWS_ENDPOINT_URL_SSM="http://127.0.0.1:8091"
export AWS_ENDPOINT_URL_KMS="http://127.0.0.1:8091"
export AWS_ACCESS_KEY_ID="test"
export AWS_SECRET_ACCESS_KEY="test"
export AWS_DEFAULT_REGION="us-central1"

# Azure SDKs
export AZURE_KEYVAULT_URL="http://127.0.0.1:8091"
export KEYVAULT_DISABLE_CHALLENGE_RESOURCE_VERIFICATION="true"
export AZURE_APPCONFIG_ENDPOINT="http://127.0.0.1:8091"
```

## 4. Inspect Backend Audit Logs

```bash
curl -fsS "http://127.0.0.1:18091/_debug/audit-logs"
```

## 5. Clean Up

```bash
docker compose down -v --remove-orphans
```
