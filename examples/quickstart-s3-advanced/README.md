# AWS S3 Advanced -> GCS 60-Second Local Quickstart

Run AWS S3 object, CRC32 checksum, tagging, and listing operations against the local `fake-gcs-server` emulator using `aws-s3-advanced` (`http://127.0.0.1:8090`).

## Prerequisites

- **Always required:** `curl`
- **For local Docker Compose stack (default):** `docker` with Docker Compose v2 (`docker compose`)
- **Per-language toolchains (only required for the language(s) you select with `--lang`):**
  - `python`: `python3` (Python 3.12+ stdlib only, zero external packages)
  - `go`: Go `1.24` (`go`, stdlib only)

## 1. Start the Bridge + GCS Emulator

```bash
cd examples/quickstart-s3-advanced
docker compose up -d --build
```

The Compose stack configures local-dev settings (`AUTH_MODE=WORKLOAD_PASSTHROUGH`, `BRIDGE_ALLOW_NON_LOOPBACK_PASSTHROUGH=true`, `AUTO_PROVISION_DEV=true`, `ALLOW_DESTRUCTIVE_DEV=true`), pre-seeds `test-bucket`, and exposes:

- S3 wire endpoint on `http://127.0.0.1:8090`
- `fake-gcs-server` JSON API on `http://127.0.0.1:14443`

## 2. Run Quickstart Snippets (`./smoke.sh`)

```bash
./smoke.sh
```

Run a single language or point at an already-running bridge:

```bash
./smoke.sh --lang python
./smoke.sh --lang go
./smoke.sh --no-compose --endpoint http://127.0.0.1:8090 --lang python
```

### `smoke.sh` Options

| Flag | Default | Description |
|---|---|---|
| `--lang <langs>` | `all` | Comma-separated list of `all`, `python`, `go` |
| `--endpoint <url>` | `$AWS_ENDPOINT_URL_S3` or `http://127.0.0.1:8090` | Target `aws-s3-advanced` bridge URL |
| `--no-compose` | off | Skip Compose startup and teardown; use an already-running bridge |
| `-h`, `--help` | — | Print usage and exit `0` |

## 3. Configure Standard AWS SDKs in Your App

Use path-style addressing with your AWS S3 SDK (`boto3`, `aws-sdk-go-v2`, AWS SDK for Java, `@aws-sdk/client-s3`):

```bash
export AWS_ENDPOINT_URL_S3="http://127.0.0.1:8090"
export AWS_ACCESS_KEY_ID="test"
export AWS_SECRET_ACCESS_KEY="test"
export AWS_DEFAULT_REGION="us-east-1"
```

## 4. Inspect the GCS Emulator Backend

```bash
curl -fsS "http://127.0.0.1:14443/storage/v1/b"
curl -fsS "http://127.0.0.1:14443/storage/v1/b/test-bucket/o"
```

## 5. Clean Up

```bash
docker compose down -v --remove-orphans
```
