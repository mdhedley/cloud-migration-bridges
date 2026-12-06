# @cloud-migration-bridges/azure-servicebus-queues

Stage 2 source-compatible Azure Service Bus (`@azure/service-bus`) and Azure Storage Queues (`@azure/storage-queue`) TypeScript wrappers backed directly by Cloud Pub/Sub (`@google-cloud/pubsub`) with Wasm-evaluated SQL/correlation filter rules and 4-layer audit attribution.

## Installation

See [`sdks/typescript/README.md`](../../README.md#consumer-installation) for workspace, `pnpm pack` tarball, and `file:` + `overrides` consumer installation flows.

```bash
# In-repo workspace build & pack
cd ../..
pnpm install --frozen-lockfile
pnpm run build
pnpm --dir packages/core pack --pack-destination /tmp/cmb-ts-tarballs
pnpm --dir packages/azure-servicebus-queues pack --pack-destination /tmp/cmb-ts-tarballs

# Once published to npm:
pnpm add @cloud-migration-bridges/azure-servicebus-queues
```

## Quick Start

```ts
import { SchemaMode } from "@cloud-migration-bridges/core";
import {
  QueueClient,
  ServiceBusClient,
  matchesSqlFilter,
} from "@cloud-migration-bridges/azure-servicebus-queues";

// 1. Azure Service Bus Client
const sb = new ServiceBusClient({
  projectId: "my-gcp-project",
  schemaMode: SchemaMode.BILINGUAL_NATIVE,
});

await sb.withAuditActor({ actor: "dispatch-svc", oid: "svc-dispatch" }, async () => {
  const sender = sb.createSender("orders");
  await sender.sendMessages({
    body: JSON.stringify({ orderId: "1001" }),
    subject: "OrderCreated",
    applicationProperties: { region: "us-east", priority: 1 },
  });

  const receiver = sb.createReceiver("orders", { lockDurationSeconds: 60 });
  const msgs = await receiver.receiveMessages(5);
  for (const m of msgs) {
    console.log("Received:", m.messageId, m.body.toString("utf8"));
    await receiver.completeMessage(m);
  }
  await receiver.close();
  await sender.close();
});

// Evaluate Service Bus SQL filter via embedded Wasm kernel
const matched = matchesSqlFilter("region = 'us-east' AND priority >= 1", {
  applicationProperties: { region: "us-east", priority: 1 },
});
console.log("Filter matched:", matched);

// 2. Azure Storage Queue Client
const queue = new QueueClient({ projectId: "my-gcp-project", queueName: "workitems" });
await queue.sendMessage("resize-thumbnail:42");
const items = await queue.receiveMessages({ numberOfMessages: 1, visibilityTimeout: 30 });
for (const item of items) {
  await queue.deleteMessage(item.id, item.popReceipt);
}

// Stage 3 escape hatch to @google-cloud/pubsub PubSub:
console.log("Pub/Sub project:", sb.native.projectId);

await queue.close();
await sb.close();
```

## Key Exports & Features

- **Service Bus Clients:** `ServiceBusClient` (`ensureQueue`, `createSender`, `createReceiver`, `close`), `ServiceBusSender` (`sendMessages`, `close`), `ServiceBusReceiver` (`receiveMessages`, `completeMessage`, `abandonMessage`, `deadLetterMessage`, `renewMessageLock`, `close`), `ServiceBusBridgeOptions`.
- **Storage Queue Client:** `QueueClient` (`create`, `sendMessage`, `receiveMessages`, `updateMessage`, `deleteMessage`, `close`), `QueueClientOptions`, `clampAckDeadline`.
- **Wasm Filter & Rule Parity:** `matchesSqlFilter`, `matchesCorrelationFilter`, `matchesRule`, `evalSqlFilterBatch`, `applySqlRuleAction`, `compileSqlFilterToPubSub`, `compileCorrelationFilterToPubSub`, `compileRuleToPubSub` delegate to `@cloud-migration-bridges/core`'s `bridge-kernel.wasm`.
- **GUID & Errors:** `uuidToDotNetGuidBytes`, `dotNetGuidBytesToUuid`, `ServiceBusBridgeError` subclasses (`MessageLockLostError`, `MessageSizeExceededError`, `PopReceiptMismatchError`, etc.), `mapPubSubError`, `isAlreadyExistsError`.
- **`.native` & Audit:** Inherits `BridgeClient<PubSub>`, propagating `ce-actorsubject`, `x-bridge-audit-actor`, and `x-goog-request-reason`.

## Testing

```bash
cd ../..
pnpm --filter @cloud-migration-bridges/azure-servicebus-queues typecheck
pnpm --filter @cloud-migration-bridges/azure-servicebus-queues test
```

## Related Links

- [`sdks/typescript/README.md`](../../README.md)
- [`sdks/README.md`](../../../README.md)
- [`conformance/vectors/stage2-core.golden.json`](../../../../conformance/vectors/stage2-core.golden.json)
- [`conformance/vectors/tier-a/azure-servicebus-queues.golden.json`](../../../../conformance/vectors/tier-a/azure-servicebus-queues.golden.json)
- [`docs/specs/tier-1/04-azure-servicebus-queues.md`](../../../../docs/specs/tier-1/04-azure-servicebus-queues.md)
