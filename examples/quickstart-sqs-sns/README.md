# AWS SQS & SNS -> Pub/Sub 60-Second Local Quickstart

Run AWS SQS and SNS applications against the local Google Cloud Pub/Sub emulator using `aws-sqs-sns` (`http://127.0.0.1:8083`).

## Prerequisites

- **Always required:** `curl`
- **For local Docker Compose stack (default):** `docker` with Docker Compose v2 (`docker compose`)
- **Per-language toolchains (only required for the language(s) you select with `--lang`):**
  - `python`: `python3` (Python 3.12+ stdlib only, zero external packages)
  - `go`: Go `1.24` (`go`, stdlib only)

## 1. Start the Bridge + Pub/Sub Emulator

```bash
cd examples/quickstart-sqs-sns
docker compose up -d --build
```

The Compose stack configures local-dev settings (`AUTH_MODE=WORKLOAD_PASSTHROUGH`, `BRIDGE_ALLOW_NON_LOOPBACK_PASSTHROUGH=true`, `AUTO_PROVISION_DEV=true`, `ALLOW_DESTRUCTIVE_DEV=true`, `BRIDGE_PUBLIC_ENDPOINT=http://127.0.0.1:8083`) and pre-seeds:

- SQS queues: `orders`, `orders.fifo`, `dlq-src`, `dlq-target`
- SNS topic: `order-events` (subscribed to `orders` with filter policy `{"event_type":["order.created"]}`)
- Pub/Sub emulator HTTP API on `http://127.0.0.1:18085` (`GCP_PROJECT_ID=demo-project`)

## 2. Run Quickstart Snippets (`./smoke.sh`)

```bash
./smoke.sh
```

Run a single language or point at an already-running bridge:

```bash
./smoke.sh --lang python
./smoke.sh --lang go
./smoke.sh --no-compose --endpoint http://127.0.0.1:8083 --lang python
```

### `smoke.sh` Options

| Flag | Default | Description |
|---|---|---|
| `--lang <langs>` | `all` | Comma-separated list of `all`, `python`, `go` |
| `--endpoint <url>` | `$AWS_ENDPOINT_URL_SQS` or `http://127.0.0.1:8083` | Target `aws-sqs-sns` bridge URL |
| `--no-compose` | off | Skip Compose startup and teardown; use an already-running bridge |
| `-h`, `--help` | — | Print usage and exit `0` |

## 3. Configure Standard AWS SDKs in Your App

Point stock AWS SDKs (`boto3`, `aws-sdk-go-v2`, AWS SDK for Java, `@aws-sdk/client-sqs` / `@aws-sdk/client-sns`) at the bridge using standard endpoint environment variables:

```bash
export AWS_ENDPOINT_URL_SQS="http://127.0.0.1:8083"
export AWS_ENDPOINT_URL_SNS="http://127.0.0.1:8083"
export AWS_ACCESS_KEY_ID="test"
export AWS_SECRET_ACCESS_KEY="test"
export AWS_DEFAULT_REGION="us-east-1"
```

## 4. Inspect the Pub/Sub Emulator Backend

```bash
curl -fsS "http://127.0.0.1:18085/v1/projects/demo-project/topics"
curl -fsS "http://127.0.0.1:18085/v1/projects/demo-project/subscriptions"
```

## 5. Clean Up

```bash
docker compose down -v --remove-orphans
```
