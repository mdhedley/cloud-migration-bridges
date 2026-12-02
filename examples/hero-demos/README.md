# Unmodified Official-Repo Hero Demos (`F46f`)

Turnkey harnesses that clone pinned commits of unmodified official AWS and Microsoft sample repositories at runtime (zero vendored upstream source in this repo, empty `git diff`) and execute them end-to-end against `cloud-migration-bridges` + Firestore (`--local` emulator or `--gcp-project <id>`).

- **DynamoDB Hero Demo (`./run-dynamodb-demo.sh`):** `awsdocs/aws-doc-sdk-examples` (`python/cross_service/dynamodb_item_tracker`, `Apache-2.0`).
- **Cosmos DB Hero Demo (`./run-cosmos-demo.sh`):** `Azure-Samples/azure-cosmos-db-sql-api-nodejs-todo-app` (`MIT`) over native HTTPS/TLS (`https://localhost:8082/` + `/_explorer/emulator.pem`).
- **Recording Walkthrough:** See [`RECORDING_SCRIPT.md`](RECORDING_SCRIPT.md).
