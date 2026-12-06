# Hero Demo Recording Script

Use this script to record a side-by-side live demo proving **unmodified official AWS and Microsoft sample apps** running against Google Cloud Firestore with real-time `BILINGUAL_NATIVE` coexistence.

## Pre-Flight Checklist

1. Authenticate ADC for live GCP Firestore (`--gcp-project <id>`), or use `--local` for dry-run rehearsal against the local Firestore emulator:
   ```bash
   gcloud auth application-default login
   ```
2. Open two windows side-by-side:
   - **Left:** Terminal / browser showing the unmodified upstream web app (`http://127.0.0.1:3000` for React/Express UI; `http://127.0.0.1:8080` for DynamoDB Flask API).
   - **Right:** Google Cloud Console -> Firestore -> Data (`doc-example-work-item-tracker` and `Items` collections).

## Scene 1: Unmodified AWS DynamoDB Item Tracker (`awsdocs/aws-doc-sdk-examples`)

1. Start the demo and keep processes alive for browser interaction:
   ```bash
   ./examples/hero-demos/run-dynamodb-demo.sh --gcp-project <your-gcp-project> --with-ui --keep
   ```
2. Show the terminal verification output:
   - Cloned pinned commit `7534a45813c46ea0ea915f150286fc2b7764fd0f` (`Apache-2.0`).
   - `git diff` in the upstream repo is **empty** (pointed solely via `AWS_ENDPOINT_URL_DYNAMODB=http://127.0.0.1:8081`).
3. Create and archive a work item in the React UI (`http://127.0.0.1:3000`) or directly via the Flask API (`http://127.0.0.1:8080/api/items`).
4. Refresh the GCP Firestore Console right pane: show the native document in collection `doc-example-work-item-tracker` with clean fields (`iditem`, `description`, `name`, `archived: true`) — zero proprietary wrapper envelopes.

## Scene 2: Unmodified Azure Cosmos DB ToDo App (`Azure-Samples/azure-cosmos-db-sql-api-nodejs-todo-app`)

1. Start the demo over native loopback HTTPS (`https://localhost:8082/` + `emulator.pem`):
   ```bash
   ./examples/hero-demos/run-cosmos-demo.sh --gcp-project <your-gcp-project> --keep
   ```
2. Show the terminal verification output:
   - Cloned pinned commit `ee25f0009edbb2585bb37ad5d00f2feed715937d` (`MIT`).
   - `git diff` in the upstream repo is **empty** (`HOST=https://localhost:8082/`, `NODE_EXTRA_CA_CERTS=.../emulator.pem`).
3. Open `http://127.0.0.1:3000` in the browser, add a task (`POST /addtask`), and mark it complete (`POST /completetask`).
4. Refresh the GCP Firestore Console right pane: show the native document in collection `Items` flipping `completed: false` -> `completed: true` in real time.

## Scene 3: Cleanup

Stop any background `--keep` processes and Compose stacks:
```bash
docker compose -f examples/hero-demos/docker-compose.yml --profile all down -v --remove-orphans
```
