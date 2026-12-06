# Unmodified Official-Repo Hero Demos

Turnkey harnesses that clone pinned commits of unmodified official AWS and Microsoft sample repositories at runtime (zero vendored upstream source in this repo, empty `git diff`) and execute them end-to-end against `cloud-migration-bridges` + Google Cloud Firestore (either the local Firestore emulator via `--local` or a live Google Cloud project via `--gcp-project <id>`).

- **DynamoDB Hero Demo (`./run-dynamodb-demo.sh`):** `awsdocs/aws-doc-sdk-examples` (`python/cross_service/dynamodb_item_tracker`, `Apache-2.0`).
- **Cosmos DB Hero Demo (`./run-cosmos-demo.sh`):** `Azure-Samples/azure-cosmos-db-sql-api-nodejs-todo-app` (`MIT`) over native HTTPS/TLS (`https://localhost:8082/` + `/_explorer/emulator.pem`).
- **Recording Walkthrough:** See [`RECORDING_SCRIPT.md`](RECORDING_SCRIPT.md).

---

## Prerequisites

- **Common (both demos):** `git`, `docker` (with Docker Compose v2), `curl`
- **DynamoDB demo (`run-dynamodb-demo.sh`):** `uv`, `python3`; add `node`/`npm` when using `--with-ui`
- **Cosmos DB demo (`run-cosmos-demo.sh`):** `node`, `npm`, `python3`
- **Live GCP mode (`--gcp-project <id>`):** `go` (`1.24`), `gcloud` CLI authenticated with Application Default Credentials:
  ```bash
  gcloud auth application-default login
  ```

---

## 1. DynamoDB Hero Demo (`./run-dynamodb-demo.sh`)

### Options

| Flag | Default | Description |
|---|---|---|
| `--local` | enabled | Start local Firestore emulator (`:18080`) + `aws-dynamodb` bridge (`:8081`) via `docker-compose.yml` (`--profile dynamodb`) |
| `--gcp-project <id>` | — | Build `bridges/cmd/aws-dynamodb` locally and run it against live Cloud Firestore in project `<id>` using ADC |
| `--with-ui` | off | Also start the upstream React `elwing` frontend on `http://127.0.0.1:3000` |
| `--keep` | off | Keep background processes, Compose containers, and temporary workspace alive after the smoke check passes |

### Step-by-Step Walkthrough

1. Run the automated verification against the local Firestore emulator:
   ```bash
   cd examples/hero-demos
   ./run-dynamodb-demo.sh --local
   ```
   Or keep the Flask API (`http://127.0.0.1:8080`) and React UI (`http://127.0.0.1:3000`) running for interactive exploration:
   ```bash
   ./run-dynamodb-demo.sh --local --with-ui --keep
   ```
   To run against live Google Cloud Firestore instead:
   ```bash
   ./run-dynamodb-demo.sh --gcp-project <your-gcp-project> --with-ui --keep
   ```
2. What the harness executes:
   - Sparse-clones `awsdocs/aws-doc-sdk-examples` at pinned commit `7534a45813c46ea0ea915f150286fc2b7764fd0f` into a temporary directory and asserts an empty `git status`/`git diff`.
   - Creates table `doc-example-work-item-tracker` (partition key `iditem`).
   - Starts the unmodified Flask `dynamodb_item_tracker` API on `http://127.0.0.1:8080` pointed at `AWS_ENDPOINT_URL_DYNAMODB=http://127.0.0.1:8081`.
   - Runs `POST /api/items` -> `GET /api/items?archived=false` -> `GET /api/items/<id>` -> `PUT /api/items/<id>:archive` -> `GET /api/items?archived=true`.
   - Verifies native Firestore readback in collection `doc-example-work-item-tracker` and re-asserts zero upstream diffs.

---

## 2. Cosmos DB Hero Demo (`./run-cosmos-demo.sh`)

### Options

| Flag | Default | Description |
|---|---|---|
| `--local` | enabled | Start local Firestore emulator (`:18080`) + `tls-init` + `azure-cosmos-nosql` HTTPS bridge (`:8082`) via `docker-compose.yml` (`--profile cosmos`) |
| `--gcp-project <id>` | — | Build `bridges/cmd/azure-cosmos-nosql` locally with `BRIDGE_TLS_AUTO_SELF_SIGNED=true` and run against live Cloud Firestore in `<id>` |
| `--port <port>` | `3000` | Port for the Express ToDo web app (`http://127.0.0.1:<port>`) |
| `--keep` | off | Keep background processes, Compose containers, and temporary workspace alive after the smoke check passes |

### Step-by-Step Walkthrough

1. Run the automated verification against the local Firestore emulator:
   ```bash
   cd examples/hero-demos
   ./run-cosmos-demo.sh --local
   ```
   Or keep the Express ToDo web app (`http://127.0.0.1:3000`) running for browser interaction:
   ```bash
   ./run-cosmos-demo.sh --local --keep
   ```
   To run against live Google Cloud Firestore:
   ```bash
   ./run-cosmos-demo.sh --gcp-project <your-gcp-project> --keep
   ```
2. What the harness executes:
   - Clones `Azure-Samples/azure-cosmos-db-sql-api-nodejs-todo-app` at pinned commit `ee25f0009edbb2585bb37ad5d00f2feed715937d` into a temporary directory and asserts an empty `git status`/`git diff`.
   - Downloads the bridge TLS certificate from `https://127.0.0.1:8082/_explorer/emulator.pem`.
   - Starts the unmodified Node.js Express app on `http://127.0.0.1:3000` with `HOST=https://localhost:8082/` and `NODE_EXTRA_CA_CERTS=.../emulator.pem` (using an external `--require` preload shim outside the upstream repo for Linux case-sensitivity).
   - Runs `POST /addtask` -> `GET /` -> `POST /completetask` -> `GET /`.
   - Verifies native Firestore readback in collection `Items` and re-asserts zero upstream diffs.

---

## 3. Native Firestore Verification

When running with `--local --keep`, inspect the native Firestore documents written by either demo via the Firestore emulator REST API:

```bash
# DynamoDB Item Tracker documents
curl -fsS "http://127.0.0.1:18080/v1/projects/demo-project/databases/(default)/documents/doc-example-work-item-tracker"

# Cosmos DB ToDo documents
curl -fsS "http://127.0.0.1:18080/v1/projects/demo-project/databases/(default)/documents/Items"
```

When running with `--gcp-project <id>`, inspect the same `doc-example-work-item-tracker` and `Items` collections in Google Cloud Console -> Firestore -> Data, or query `https://firestore.googleapis.com/v1/projects/<id>/databases/(default)/documents/{doc-example-work-item-tracker,Items}` with an ADC bearer token.

---

## 4. Clean Up

Without `--keep`, both scripts automatically stop spawned processes, tear down Compose containers, and delete their temporary workspace on exit.

If you passed `--keep`:

1. Stop the preserved host processes (Flask/React UI/Express/bridge) using the workspace path printed by the script (or `pkill` on the temporary workspace directory) and remove that temporary directory.
2. Tear down any Compose containers and volumes:
   ```bash
   docker compose -f examples/hero-demos/docker-compose.yml --profile all down -v --remove-orphans
   ```
