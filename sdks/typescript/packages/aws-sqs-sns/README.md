# @cloud-migration-bridges/aws-sqs-sns

Stage 2 source-compatible AWS SQS (`SQSClient`) and SNS (`SNSClient`) TypeScript wrappers backed directly by Cloud Pub/Sub (`@google-cloud/pubsub`) with Wasm-compiled SNS filter policies and 4-layer audit attribution.

## Installation

See [`sdks/typescript/README.md`](../../README.md#consumer-installation) for workspace, `pnpm pack` tarball, and `file:` + `overrides` consumer installation flows.

```bash
# In-repo workspace build & pack
cd ../..
pnpm install --frozen-lockfile
pnpm run build
pnpm --dir packages/core pack --pack-destination /tmp/cmb-ts-tarballs
pnpm --dir packages/aws-sqs-sns pack --pack-destination /tmp/cmb-ts-tarballs

# Once published to npm:
pnpm add @cloud-migration-bridges/aws-sqs-sns
```

## Quick Start

```ts
import { SchemaMode } from "@cloud-migration-bridges/core";
import { SNSClient, SQSClient } from "@cloud-migration-bridges/aws-sqs-sns";

const sqs = new SQSClient({
  projectId: "my-gcp-project",
  schemaMode: SchemaMode.BILINGUAL_NATIVE,
});
const sns = new SNSClient({ projectId: "my-gcp-project" });

await sqs.withAuditActor({ actor: "billing-svc", oid: "svc-billing" }, async () => {
  const { QueueUrl } = sqs.getQueueUrl({ QueueName: "orders" });
  await sqs.sendMessage({
    QueueUrl,
    MessageBody: JSON.stringify({ orderId: "1001" }),
    MessageAttributes: {
      eventType: { DataType: "String", StringValue: "OrderCreated" },
    },
  });

  const received = await sqs.receiveMessage({
    QueueUrl,
    MaxNumberOfMessages: 1,
    MessageAttributeNames: ["All"],
  });
  for (const msg of received.Messages) {
    console.log(msg.MessageId, msg.Body);
    await sqs.deleteMessage({ QueueUrl, ReceiptHandle: msg.ReceiptHandle });
  }
});

// Publish to SNS + compile SNS filter policy to Pub/Sub filter syntax
const pubSubFilter = sns.compileFilter({ eventType: ["OrderCreated"] });
console.log("Pub/Sub filter:", pubSubFilter);
await sns.publish({
  TopicArn: "arn:aws:sns:us-east-1:000000000000:order-events",
  Message: JSON.stringify({ orderId: "1001" }),
  MessageAttributes: { eventType: { DataType: "String", StringValue: "OrderCreated" } },
});

// Stage 3 escape hatch to @google-cloud/pubsub PubSub:
const pubsub = sqs.native;
console.log("Project:", pubsub.projectId);

await sqs.close();
await sns.close();
```

## Key Exports & Features

- **Clients:** `SQSClient` (alias `SqsBridgeClient` — `sendMessage`, `sendMessageBatch`, `receiveMessage`, `deleteMessage`, `changeMessageVisibility`, `purgeQueue`, `getQueueUrl`, `close`), `SNSClient` (alias `SnsBridgeClient` — `publish`, `compileFilter`, `close`), `SqsSnsBridgeOptions`.
- **Wasm Filter Policy Parity:** `matchesFilterPolicy`, `matchesFilterPolicyBatch`, and `compilePubSubFilter` evaluate and compile AWS SNS filter policies via `@cloud-migration-bridges/core`'s embedded `bridge-kernel.wasm`.
- **Wire Helpers & Errors:** `ReceiptCodec`, `md5OfMessageBody`, `md5OfMessageAttributes`, `SqsSnsBridgeError`, `InvalidParameterValueException`, `ReceiptHandleIsInvalidException`, `PurgeQueueInProgressException`, `BatchEntryIdsNotDistinctException`, `BatchRequestTooLongException`, `EmptyBatchRequestException`, `TooManyEntriesInBatchRequestException`.
- **`.native` & Audit:** Inherits `BridgeClient<PubSub>`, propagating `ce-actorsubject` and `x-bridge-audit-actor` Pub/Sub attributes and `x-goog-request-reason` gRPC metadata.

## Testing

```bash
cd ../..
pnpm --filter @cloud-migration-bridges/aws-sqs-sns typecheck
pnpm --filter @cloud-migration-bridges/aws-sqs-sns test
```

## Related Links

- [`sdks/typescript/README.md`](../../README.md)
- [`sdks/README.md`](../../../README.md)
- [`conformance/vectors/stage2-core.golden.json`](../../../../conformance/vectors/stage2-core.golden.json)
- [`conformance/vectors/tier-a/aws-sqs-sns.golden.json`](../../../../conformance/vectors/tier-a/aws-sqs-sns.golden.json)
- [`docs/specs/tier-1/03-aws-sqs-sns.md`](../../../../docs/specs/tier-1/03-aws-sqs-sns.md)
