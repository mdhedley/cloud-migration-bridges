# GenAI (Bedrock + Azure OpenAI) -> Vertex AI 60-Second Local Quickstart

Run AWS Bedrock Runtime (`Converse`), Azure OpenAI (`chat/completions`), OpenAI v1 (`responses`), and Model Armor prompt-injection guardrails against a local Vertex AI + Model Armor mock backend using `genai-bedrock-aoai` (`http://127.0.0.1:8092`).

## Prerequisites

- **Always required:** `curl`
- **For local Docker Compose stack (default):** `docker` with Docker Compose v2 (`docker compose`)
- **Per-language toolchains (only required for the language(s) you select with `--lang`):**
  - `python`: `python3` (Python 3.12+ stdlib only, zero external packages)
  - `go`: Go `1.24` (`go`, stdlib only)

## 1. Start the Bridge + Local Vertex/Model Armor Mock Backend

```bash
cd examples/quickstart-genai
docker compose up -d --build
```

The Compose stack configures local-dev settings (`AUTH_MODE=WORKLOAD_PASSTHROUGH`, `BRIDGE_ALLOW_NON_LOOPBACK_PASSTHROUGH=true`, `AUTO_PROVISION_DEV=true`, `ALLOW_DESTRUCTIVE_DEV=true`, `MOCKGCP_ENDPOINT=http://mockgcp:8099`) and exposes:

- GenAI bridge on `http://127.0.0.1:8092`
- Local GCP mock backend (`mockgcp`) on `http://127.0.0.1:18092`

## 2. Run Quickstart Snippets (`./smoke.sh`)

```bash
./smoke.sh
```

Run a single language or point at an already-running bridge:

```bash
./smoke.sh --lang python
./smoke.sh --lang go
./smoke.sh --no-compose --endpoint http://127.0.0.1:8092 --lang python
```

### `smoke.sh` Options

| Flag | Default | Description |
|---|---|---|
| `--lang <langs>` | `all` | Comma-separated list of `all`, `python`, `go` |
| `--endpoint <url>` | `$GENAI_ENDPOINT` or `http://127.0.0.1:8092` | Target `genai-bedrock-aoai` bridge URL |
| `--no-compose` | off | Skip Compose startup and teardown; use an already-running bridge |
| `-h`, `--help` | — | Print usage and exit `0` |

## 3. Configure Standard Cloud SDKs in Your App

Point AWS Bedrock or Azure OpenAI SDKs at the bridge:

```bash
# AWS Bedrock Runtime SDK
export AWS_ENDPOINT_URL_BEDROCK_RUNTIME="http://127.0.0.1:8092"
export AWS_ACCESS_KEY_ID="test"
export AWS_SECRET_ACCESS_KEY="test"
export AWS_DEFAULT_REGION="us-central1"

# Azure OpenAI SDK
export AZURE_OPENAI_ENDPOINT="http://127.0.0.1:8092"
export AZURE_OPENAI_API_KEY="test"
```

## 4. Inspect Backend Audit Logs

```bash
curl -fsS "http://127.0.0.1:18092/_debug/audit-logs"
```

## 5. Clean Up

```bash
docker compose down -v --remove-orphans
```
