# Serverless Event-Envelope & Step Functions ASL Conformance (`F43`)

This directory implements the clean-room serverless event-envelope and Step Functions ASL conformance corpus specified in [`docs/architecture/09-adversarial-battle-testing-and-chaos-gauntlets.md`](../../docs/architecture/09-adversarial-battle-testing-and-chaos-gauntlets.md) (§7) and [`docs/plan/execution-and-oss-launch-plan.md`](../../docs/plan/execution-and-oss-launch-plan.md) (§4.6).

## Directory Layout

- [`THIRD_PARTY_NOTICES.md`](THIRD_PARTY_NOTICES.md) — SPDX license attributions (`MIT-0`, `Apache-2.0`, `MIT`) and pinned 40-character commit SHAs.
- [`import_asl_and_events.py`](import_asl_and_events.py) — Clean-room upstream importer enforcing the permissive SPDX license firewall (`Apache-2.0`, `MIT`, `MIT-0`, `BSD-3-Clause` only) with `--verify-only` and `--fetch`.
- `events/` — 8 normalized event-envelope fixtures pairing clean-room upstream AWS/Azure payloads with GCP Cloud Run HTTP / Eventarc CloudEvent ingress cases and `batchItemFailures` partial-failure vectors:
  - [`events/apigw_v1_proxy.json`](events/apigw_v1_proxy.json)
  - [`events/apigw_v2_http.json`](events/apigw_v2_http.json)
  - [`events/sqs_batch.json`](events/sqs_batch.json)
  - [`events/sns_envelope.json`](events/sns_envelope.json)
  - [`events/s3_object_created.json`](events/s3_object_created.json)
  - [`events/dynamodb_stream_record.json`](events/dynamodb_stream_record.json)
  - [`events/eventbridge_cloudwatch.json`](events/eventbridge_cloudwatch.json)
  - [`events/azure_functions_triggers.json`](events/azure_functions_triggers.json)
- `asl/` — Step Functions `.asl.json` conformance state machines and evaluation vectors.
- 5-language official handler type conformance runners (supporting both standalone `events/` validation and `ASL_EVENTS_BATCH_FILE` / `ASL_EVENT_TYPE` + `ASL_EVENT_FILE` live shim validation):
  - [`go/`](go/events_test.go) — `github.com/aws/aws-lambda-go/events`
  - [`python/`](python/validate_events.py) — `aws-lambda-powertools` (`aws_lambda_powertools.utilities.data_classes`)
  - [`typescript/`](typescript/validate_events.ts) — `@types/aws-lambda` + `typescript` (`tsc --noEmit`)
  - [`java/`](java/pom.xml) — `com.amazonaws:aws-lambda-java-events` + `aws-lambda-java-serialization` (`LambdaEventSerializers`)
  - [`dotnet/`](dotnet/Events.csproj) — `Amazon.Lambda.*` + `Microsoft.Azure.Functions.Worker` + `Azure.Messaging.ServiceBus`

## Running

```bash
# Verify clean-room SPDX license firewall & pinned SHAs
python3 conformance/asl-and-events/import_asl_and_events.py --verify-only

# Run each official handler type runner against events/
GOWORK=off GOTOOLCHAIN=local go -C conformance/asl-and-events/go test -count=1 ./...
uv --project conformance/asl-and-events/python run pytest conformance/asl-and-events/python/test_events.py
pnpm --dir conformance/asl-and-events/typescript test
mvn -B -f conformance/asl-and-events/java/pom.xml test
dotnet run --project conformance/asl-and-events/dotnet/Events.csproj

# Full F43 gate (live serverless-runtime-shims + 5-lang runners + ASL transpiler + mockgcp evaluator)
make test-asl-events
```
