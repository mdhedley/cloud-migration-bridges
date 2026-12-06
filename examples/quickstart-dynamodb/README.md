# DynamoDB -> Firestore 60-Second Local Quickstart

Run an unmodified AWS DynamoDB application against the local Google Cloud Firestore emulator using `aws-dynamodb` (`http://127.0.0.1:8081`).

## Prerequisites

- **Always required:** `curl`
- **For local Docker Compose stack (default):** `docker` with Docker Compose v2 (`docker compose`)
- **Per-language toolchains (only required for the language(s) you select with `--lang`):**
  - `python`: `uv` (Python 3.12+ managed via `uv`)
  - `typescript`: `pnpm` and `node`
  - `java`: `mvn` and JDK 21 (`java`)
  - `dotnet`: `.NET 8+ SDK` (`dotnet`)
  - `go`: Go `1.24` (`go`)

## 1. Start the Bridge + Firestore Emulator

```bash
cd examples/quickstart-dynamodb
docker compose up -d --build
```

The Compose stack configures local-dev settings (`AUTH_MODE=WORKLOAD_PASSTHROUGH`, `BRIDGE_ALLOW_NON_LOOPBACK_PASSTHROUGH=true`, `AUTO_PROVISION_DEV=true`, `ALLOW_DESTRUCTIVE_DEV=true`) and exposes:

- DynamoDB wire endpoint on `http://127.0.0.1:8081` (with pre-seeded table `Orders` keyed by `PK` / `SK`)
- Firestore emulator REST API on `http://127.0.0.1:18080` (`GCP_PROJECT_ID=demo-project`)

## 2. Run Language Snippets (`./smoke.sh`)

Run all 5 languages (starts Compose automatically if not already running):

```bash
./smoke.sh
```

Run a single language or comma-separated subset without installing unused toolchains:

```bash
./smoke.sh --lang python
./smoke.sh --lang python,go
```

Target an already-running bridge without Docker Compose lifecycle management:

```bash
./smoke.sh --no-compose --endpoint http://127.0.0.1:8081 --lang go
```

### `smoke.sh` Options

| Flag | Default | Description |
|---|---|---|
| `--lang <langs>` | `all` | Comma-separated list of `all`, `python`, `typescript`, `java`, `dotnet`, `go` |
| `--endpoint <url>` | `$AWS_ENDPOINT_URL_DYNAMODB` or `http://127.0.0.1:8081` | Target DynamoDB bridge URL |
| `--no-compose` | off | Skip Compose startup and teardown; use an already-running bridge |
| `-h`, `--help` | — | Print usage and exit `0` |

> **Safe Compose lifecycle:** If you started the Compose stack yourself before running `./smoke.sh`, the script detects the running containers, reuses them, and leaves them running on exit. It only runs `docker compose down -v --remove-orphans` when it started the stack itself.

The snippets under [`snippets/`](snippets/) use standard AWS SDKs (`boto3`, `@aws-sdk/client-dynamodb`, AWS SDK for Java v2, `AWSSDK.DynamoDBv2`, and `aws-sdk-go-v2`) with `AWS_ENDPOINT_URL_DYNAMODB=http://127.0.0.1:8081` (`PutItem` + `GetItem` round-trip).

## 3. Verify Native Firestore Readback

While the Compose stack is running, inspect documents written to the pre-seeded `Orders` collection directly through the Firestore emulator REST API:

```bash
curl -fsS "http://127.0.0.1:18080/v1/projects/demo-project/databases/(default)/documents/Orders"
```

## 4. Clean Up

```bash
docker compose down -v --remove-orphans
```
