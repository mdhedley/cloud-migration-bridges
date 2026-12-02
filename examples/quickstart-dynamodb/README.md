# DynamoDB -> Firestore 60-Second Local Quickstart

Run an unmodified AWS DynamoDB application against the local Google Cloud Firestore emulator using `aws-dynamodb` (`http://127.0.0.1:8081`).

## 1. Start the Bridge + Firestore Emulator

```bash
cd examples/quickstart-dynamodb
docker compose up -d --build
```

The Compose stack configures local-dev settings (`AUTH_MODE=WORKLOAD_PASSTHROUGH`, `BRIDGE_ALLOW_NON_LOOPBACK_PASSTHROUGH=true`, `AUTO_PROVISION_DEV=true`) and exposes the DynamoDB wire endpoint on `http://127.0.0.1:8081` (with pre-seeded table `Orders` keyed by `PK` / `SK`).

## 2. Run All 5 Language Snippets

```bash
./smoke.sh
```

The snippets under [`snippets/`](snippets/) use standard AWS SDKs (`boto3`, `@aws-sdk/client-dynamodb`, AWS SDK for Java v2, `AWSSDK.DynamoDBv2`, and `aws-sdk-go-v2`) with `AWS_ENDPOINT_URL_DYNAMODB=http://127.0.0.1:8081` (`PutItem` + `GetItem` round-trip).

## 3. Clean Up

```bash
docker compose down -v
```
