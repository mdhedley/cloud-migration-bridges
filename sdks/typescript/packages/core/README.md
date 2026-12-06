# @cloud-migration-bridges/core

Core `SchemaMode`, 4-layer audit attribution, trace normalization, `Stage2Envelope` configuration helpers, and the WebAssembly query/filter kernel host for Cloud Migration Bridges TypeScript SDKs.

## Installation

See [`sdks/typescript/README.md`](../../README.md#consumer-installation) for workspace, `pnpm pack` tarball, and `file:` + `overrides` consumer installation flows.

```bash
# In-repo workspace build (compiles TypeScript and copies dist/wasm/bridge-kernel.wasm)
cd ../..
pnpm install --frozen-lockfile
pnpm --filter @cloud-migration-bridges/core build

# Once published to npm:
pnpm add @cloud-migration-bridges/core
```

## Quick Start

### 1. Tier-B Direct-to-Native Graduation (`Stage2Envelope` + `loadStage2SdkConfigFromEnv`)

Tier-B services (EventBridge, Event Grid, Kinesis, Event Hubs, Serverless Shims, GenAI, Step Functions, Cognito/Entra) graduate directly from Stage 1 gateways to native GCP SDKs wrapped in `Stage2Envelope`:

```ts
import {
  Stage2Envelope,
  loadStage2SdkConfigFromEnv,
} from "@cloud-migration-bridges/core";

const config = loadStage2SdkConfigFromEnv();
const nativeClient = { publish: async (topic: string, data: Buffer) => ({ topic, size: data.byteLength }) };

const envelope = new Stage2Envelope(nativeClient, { config });

await envelope.withAuditActor({ actor: "orders-svc", oid: "svc-orders" }, async () => {
  await envelope.invoke("eventbridge.PutEvents", async (native, headers) => {
    const metadata = headers.toGRPCMetadata();
    console.log("x-goog-request-reason:", metadata["x-goog-request-reason"]);
    return native.publish("orders-events", Buffer.from("{}"));
  });
});
```

### 2. Scoped Audit Propagation & `SchemaMode`

```ts
import {
  BridgeClient,
  SchemaMode,
  schemaModeFromEnv,
} from "@cloud-migration-bridges/core";

const mode = schemaModeFromEnv(); // Defaults to SchemaMode.BILINGUAL_NATIVE
const client = new BridgeClient({ name: "native-sdk" }, { schemaMode: mode });

const bound = client.forAuditActor({ actor: "alice@example.com", tenant: "acme" });
console.log(bound.buildAuditHeaders({ srcOp: "custom.Op" }).toHTTPHeaders());
```

## Key Exports & Features

- **Client & Config:** `BridgeClient`, `BridgeClientOptions`, `Stage2Envelope`, `Stage2EnvelopeOptions`, `Stage2SdkConfig`, `parseStage2SdkConfig`, `loadStage2SdkConfigFromEnv`, `loadStage2SdkConfigFromJson`, `loadStage2SdkConfigFromFile`.
- **Schema Mode & Metadata:** `SchemaMode` (`BILINGUAL_NATIVE`, `STRICT_ENVELOPE`), `parseSchemaMode`, `schemaModeFromEnv`, `isBridgeMetadataKey`, `stripBridgeMetadata`.
- **4-Layer Audit Attribution:** `withAuditActor`, `getCurrentAuditActor`, `createAuditActor`, `buildAuditHeaders`, `buildAuditRecord`, `serializeAuditRecord`, `computeKeyHash`, `AuthMode`, `AuditProfile`, `AuditDecision`, `OperationCategory`, `GCPIdentityType`.
- **Trace Normalization:** `extractTraceContext`, `normalizeTraceId`, `parseW3CTraceparent` / `formatW3CTraceparent`, `parseXRayTraceId` / `formatXRayTraceId`, `parseAzureDiagnosticId` / `formatAzureDiagnosticId`, `parseCloudTraceContext` / `formatCloudTraceContext`.
- **Embedded Wasm Kernel:** `KernelPool`, `getDefaultKernelPool`, `resolveKernelWasmPath`, `BridgeKernelError`, `compileQuery`, `evalResidualBatch`, `evalCosmosPatch`, `evalSnsFilter`, `evalSbSqlFilter`, `evalChunkedResidualScan`, `getMaxResidualScanDocs`.
  - Resolves `bridge-kernel.wasm` via `BRIDGE_KERNEL_WASM_PATH`, packaged `dist/wasm/bridge-kernel.wasm`, or repository `sdks/wasm/bridge-kernel.wasm`.
  - **Zero heavy GCP SDK dependencies:** `@cloud-migration-bridges/core` has zero npm runtime dependencies.

## Testing

```bash
cd ../..
pnpm --filter @cloud-migration-bridges/core typecheck
pnpm --filter @cloud-migration-bridges/core test
```

## Related Links

- [`sdks/typescript/README.md`](../../README.md)
- [`sdks/README.md`](../../../README.md)
- [`conformance/vectors/stage2-core.golden.json`](../../../../conformance/vectors/stage2-core.golden.json)
- [`docs/architecture/02-three-stage-evolution-model.md`](../../../../docs/architecture/02-three-stage-evolution-model.md)
- [`docs/architecture/06-identity-and-audit-architecture.md`](../../../../docs/architecture/06-identity-and-audit-architecture.md)
- [`docs/architecture/08-platform-drift-and-production-resilience.md`](../../../../docs/architecture/08-platform-drift-and-production-resilience.md)
