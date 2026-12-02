# Cosmos DB NoSQL -> Firestore 60-Second Local Quickstart

Run an unmodified Azure Cosmos DB NoSQL application over native HTTPS/TLS against the local Google Cloud Firestore emulator using `azure-cosmos-nosql` (`https://127.0.0.1:8082/`).

> **Required SDK Setting:** Always configure **Gateway mode** (`ConnectionMode.Gateway` / `.gatewayMode()` / `connection_mode="Gateway"`). Direct TCP (`rntbd`) is intentionally disabled.

## 1. Start the HTTPS Bridge + Firestore Emulator

```bash
cd examples/quickstart-cosmos
docker compose up -d --build
curl -fsSk https://127.0.0.1:8082/_explorer/emulator.pem -o emulator.pem
```

The Compose stack configures local-dev settings (`AUTH_MODE=WORKLOAD_PASSTHROUGH`, `BRIDGE_ALLOW_NON_LOOPBACK_PASSTHROUGH=true`, `AUTO_PROVISION_DEV=true`), mounts a loopback SAN TLS certificate via `BRIDGE_TLS_CERT_FILE`/`BRIDGE_TLS_KEY_FILE`, and serves `GET /_explorer/emulator.pem` natively from `bridgecore.Server` with pre-seeded database `shop` and container `orders` (`/pk`).

## 2. Run All 5 Language Snippets

```bash
./smoke.sh
```

See [`snippets/`](snippets/) for Python, TypeScript, Java, .NET, and Go examples trusting `emulator.pem`.

## 3. Clean Up

```bash
rm -f emulator.pem
docker compose down -v
```
