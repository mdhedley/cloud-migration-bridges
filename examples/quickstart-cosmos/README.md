# Cosmos DB NoSQL -> Firestore 60-Second Local Quickstart

Run an unmodified Azure Cosmos DB NoSQL application over native HTTPS/TLS against the local Google Cloud Firestore emulator using `azure-cosmos-nosql` (`https://127.0.0.1:8082/`).

> **Required SDK Setting:** Always configure **Gateway mode** (`ConnectionMode.Gateway` / `.gatewayMode()` / `connection_mode="Gateway"`). Direct TCP (`rntbd`) is intentionally disabled.

## Prerequisites

- **Always required:** `curl`
- **For local Docker Compose stack (default):** `docker` with Docker Compose v2 (`docker compose`)
- **Per-language toolchains (only required for the language(s) you select with `--lang`):**
  - `python`: `uv` (Python 3.12+ managed via `uv`)
  - `typescript`: `pnpm` and `node`
  - `java`: `mvn`, JDK 21 (`java`), and `keytool` (to import `emulator.pem` into a temporary truststore unless `--skip-pem-fetch` is passed)
  - `dotnet`: `.NET 8+ SDK` (`dotnet`)
  - `go`: Go `1.24` (`go`)

## 1. Start the HTTPS Bridge + Firestore Emulator

```bash
cd examples/quickstart-cosmos
docker compose up -d --build
curl -fsSk https://127.0.0.1:8082/_explorer/emulator.pem -o emulator.pem
```

The Compose stack configures local-dev settings (`AUTH_MODE=WORKLOAD_PASSTHROUGH`, `BRIDGE_ALLOW_NON_LOOPBACK_PASSTHROUGH=true`, `AUTO_PROVISION_DEV=true`, `ALLOW_DESTRUCTIVE_DEV=true`), mounts a loopback SAN TLS certificate via `BRIDGE_TLS_CERT_FILE`/`BRIDGE_TLS_KEY_FILE`, and serves `GET /_explorer/emulator.pem` natively from `bridgecore.Server` with pre-seeded database `shop` and container `orders` (`/pk`).

## 2. Run Language Snippets (`./smoke.sh`)

Run all 5 languages (starts Compose automatically if not already running):

```bash
./smoke.sh
```

Run a single language or comma-separated subset without needing Java/`keytool` or other unused toolchains:

```bash
./smoke.sh --lang python
./smoke.sh --lang python,go
```

Target an already-running bridge without Docker Compose lifecycle management:

```bash
./smoke.sh --no-compose --endpoint https://127.0.0.1:8082/ --lang go
```

### `smoke.sh` Options

| Flag | Default | Description |
|---|---|---|
| `--lang <langs>` | `all` | Comma-separated list of `all`, `python`, `typescript`, `java`, `dotnet`, `go` |
| `--endpoint <url>` | `$COSMOS_ENDPOINT` or `https://127.0.0.1:8082/` | Target Cosmos bridge HTTPS URL |
| `--key <key>` | Local emulator well-known key | Cosmos authorization key |
| `--no-compose` | off | Skip Compose startup and teardown; use an already-running bridge |
| `--skip-pem-fetch` | off | Skip downloading `/_explorer/emulator.pem` (use pre-configured CA trust) |
| `-h`, `--help` | — | Print usage and exit `0` |

> **Safe Compose lifecycle:** If you started the Compose stack yourself before running `./smoke.sh`, the script detects the running containers, reuses them, and leaves them running on exit. It only runs `docker compose down -v --remove-orphans` when it started the stack itself.

See [`snippets/`](snippets/) for Python, TypeScript, Java, .NET, and Go examples trusting `emulator.pem` and using Gateway mode.

## 3. Verify Native Firestore Readback

While the Compose stack is running, inspect documents written to the pre-seeded `orders` container directly through the Firestore emulator REST API:

```bash
curl -fsS "http://127.0.0.1:18080/v1/projects/demo-project/databases/(default)/documents/orders"
```

## 4. Clean Up

```bash
rm -f emulator.pem
docker compose down -v --remove-orphans
```
