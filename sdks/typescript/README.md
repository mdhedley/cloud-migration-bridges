# TypeScript / Node.js Stage 2 Compatibility SDKs (`sdks/typescript/`)

Node.js 20+ / TypeScript 5+ strict `NodeNext` ESM source-compatible wrapper libraries matching `@aws-sdk/client-*` (Command pattern) and `@azure/*` client interfaces, backed directly by official `@google-cloud/*` gRPC SDKs with `.native` escape hatches and `AsyncLocalStorage` audit propagation.

## Package Catalog

| Package | Category | Upstream / Stage 1 Parity | Backing GCP Target | Wasm Kernel | Primary Exports |
|---|---|---|---|---|---|
| [`@cloud-migration-bridges/core`](packages/core/README.md) | Core Runtime | Shared config, audit, trace, Wasm host | N/A (runtime host) | Host (`bridge-kernel.wasm`) | `BridgeClient`, `Stage2Envelope`, `loadStage2SdkConfigFromEnv`, `withAuditActor`, `SchemaMode` |
| [`@cloud-migration-bridges/aws-dynamodb`](packages/aws-dynamodb/README.md) | Tier-A Bridge | `@aws-sdk/client-dynamodb` / `lib-dynamodb` | `@google-cloud/firestore` | Yes (`ddb-expr`, `ddb-partiql`) | `DynamoDBBridgeClient`, `DynamoDBBridgeDocumentClient`, `PutItemCommand`, `GetItemCommand`, `QueryCommand` |
| [`@cloud-migration-bridges/azure-cosmos-nosql`](packages/azure-cosmos-nosql/README.md) | Tier-A Bridge | `@azure/cosmos` & `@azure/data-tables` | `@google-cloud/firestore` | Yes (`cosmos-sql`, `table-odata`, JSON Patch) | `GcpCosmosClient` (`CosmosClient`), `GcpTableClient` (`TableClient`) |
| [`@cloud-migration-bridges/aws-sqs-sns`](packages/aws-sqs-sns/README.md) | Tier-A Bridge | `@aws-sdk/client-sqs` & `@aws-sdk/client-sns` | `@google-cloud/pubsub` | Yes (SNS filter policy) | `SQSClient` (`SqsBridgeClient`), `SNSClient` (`SnsBridgeClient`) |
| [`@cloud-migration-bridges/azure-servicebus-queues`](packages/azure-servicebus-queues/README.md) | Tier-A Bridge | `@azure/service-bus` & `@azure/storage-queue` | `@google-cloud/pubsub` | Yes (Service Bus SQL/correlation filters) | `ServiceBusClient`, `ServiceBusSender`, `ServiceBusReceiver`, `QueueClient` |
| [`@cloud-migration-bridges/azure-blob-storage`](packages/azure-blob-storage/README.md) | Tier-A Bridge | `@azure/storage-blob` | `@google-cloud/storage` | No (`core` audit/trace only) | `BlobServiceClient`, `ContainerClient`, `BlobClient`, `BlobLeaseClient` |
| [`@cloud-migration-bridges/aws-s3-advanced`](packages/aws-s3-advanced/README.md) | Tier-A Bridge | `@aws-sdk/client-s3` | `@google-cloud/storage` | No (`core` audit/trace only) | `S3Client`, `S3ServiceException`, checksum & `aws-chunked` helpers |
| [`@cloud-migration-bridges/secrets-config-kms`](packages/secrets-config-kms/README.md) | Tier-A Bridge | Secrets Manager, SSM, KMS, Key Vault, App Config | `@google-cloud/secret-manager` & `@google-cloud/kms` | No (`core` audit/trace only) | `SecretsManagerClient`, `SSMClient`, `KMSClient`, `ConfigurationClient` |

## Architecture: Tier-A Wrappers vs. Tier-B Direct-to-Native

1. **4 Wasm-Backed Tier-A Bridges (`aws-dynamodb`, `azure-cosmos-nosql`, `aws-sqs-sns`, `azure-servicebus-queues`) + 3 Native Tier-A Bridges (`azure-blob-storage`, `aws-s3-advanced`, `secrets-config-kms`):**
   - Each bridge package depends only on `@cloud-migration-bridges/core` and the specific `@google-cloud/*` client library it wraps.
   - The 4 query/filter bridges delegate expression parsing, PartiQL, Cosmos SQL, OData, JSON Patch, SNS filter policies, and Service Bus SQL rule evaluation to the canonical Go WebAssembly kernel (`dist/wasm/bridge-kernel.wasm`) hosted by `@cloud-migration-bridges/core` via built-in Node.js `WebAssembly` + `node:wasi`.
2. **Tier-B Direct-to-Native (`core`-only):**
   - Event, streaming, serverless, workflow, identity, and GenAI services (EventBridge, Event Grid, Kinesis, Event Hubs, Serverless Runtime Shims, GenAI Bedrock/Azure OpenAI, Step Functions/Workflows, Cognito/Entra) have **no separate Stage 2 wrapper packages**.
   - Those workloads graduate directly from Stage 1 Go Gateways to native `@google-cloud/*`, `@google/genai`, or `firebase-admin` SDKs, optionally wrapped in `@cloud-migration-bridges/core`'s `Stage2Envelope` + `loadStage2SdkConfigFromEnv` and `withAuditActor(...)`.
3. **Stage 1 Quickstarts vs. Stage 2 SDKs:**
   - [`examples/quickstart-dynamodb/README.md`](../../examples/quickstart-dynamodb/README.md) and [`examples/quickstart-cosmos/README.md`](../../examples/quickstart-cosmos/README.md) target **Stage 1** wire-protocol sidecar bridges using upstream `@aws-sdk/client-dynamodb` and `@azure/cosmos`.
   - Stage 2 removes the sidecar proxy by swapping imports directly to `@cloud-migration-bridges/*` in-process while preserving the exact same Firestore/GCS/Pub/Sub storage layout (`SchemaMode`).

## Consumer Installation

Because `.gitignore` excludes compiled `dist/` outputs (including `packages/core/dist/wasm/bridge-kernel.wasm` copied during `core`'s build) and the 7 bridge packages reference `"@cloud-migration-bridges/core": "workspace:*"`, running a bare `npm install /path/to/sdks/typescript/packages/<bridge>` or `npm install git+https://github.com/mdhedley/cloud-migration-bridges.git` against an unbuilt checkout fails (`EUNSUPPORTEDPROTOCOL` on `workspace:*` and missing `dist/`). Use one of the supported installation flows below.

### 1. Monorepo / `pnpm` Workspace (Git Clone + Build)

Clone the repository and build all 8 packages (`core`'s build compiles TypeScript and copies `sdks/wasm/bridge-kernel.wasm` into `packages/core/dist/wasm/bridge-kernel.wasm`):

```bash
git clone https://github.com/mdhedley/cloud-migration-bridges.git
cd cloud-migration-bridges/sdks/typescript
pnpm install --frozen-lockfile
pnpm run build
```

If your application lives in the same `pnpm` workspace, reference `"@cloud-migration-bridges/core": "workspace:*"` and `"@cloud-migration-bridges/<bridge>": "workspace:*"` in your app's `package.json`.

### 2. External App via Packed Local Tarballs (`pnpm pack` — Recommended)

From a built `sdks/typescript/` checkout, pack `core` and the desired bridge package into local `.tgz` archives. `pnpm pack` bundles `dist/` (including `dist/wasm/bridge-kernel.wasm`) and automatically rewrites `"workspace:*"` to `"0.5.0"`:

```bash
cd cloud-migration-bridges/sdks/typescript
pnpm install --frozen-lockfile
pnpm run build
mkdir -p /tmp/cmb-ts-tarballs
pnpm --dir packages/core pack --pack-destination /tmp/cmb-ts-tarballs
pnpm --dir packages/aws-dynamodb pack --pack-destination /tmp/cmb-ts-tarballs
```

Then install both tarballs in your external application:

- **Using `pnpm` (pre-publication):** While `@cloud-migration-bridges/core` is unpublished on npmjs.org, `pnpm` queries the npm registry for the bridge tarball's `"@cloud-migration-bridges/core": "0.5.0"` dependency unless overridden. Add `"pnpm.overrides"` to your consumer `package.json` **before** running `pnpm add`:

  ```json
  {
    "pnpm": {
      "overrides": {
        "@cloud-migration-bridges/core": "file:/tmp/cmb-ts-tarballs/cloud-migration-bridges-core-0.5.0.tgz"
      }
    }
  }
  ```

  ```bash
  pnpm add /tmp/cmb-ts-tarballs/cloud-migration-bridges-core-0.5.0.tgz /tmp/cmb-ts-tarballs/cloud-migration-bridges-aws-dynamodb-0.5.0.tgz
  ```

- **Using `npm`:** `npm install` resolves both local `.tgz` archives directly without `overrides`:

  ```bash
  npm install /tmp/cmb-ts-tarballs/cloud-migration-bridges-core-0.5.0.tgz /tmp/cmb-ts-tarballs/cloud-migration-bridges-aws-dynamodb-0.5.0.tgz
  ```

### 3. External App via Local `file:` Paths + `overrides`

After running `pnpm install --frozen-lockfile && pnpm run build` inside `sdks/typescript/`, you can link built local directories directly by pinning `@cloud-migration-bridges/core` in `overrides` so `workspace:*` resolves locally:

```json
{
  "dependencies": {
    "@cloud-migration-bridges/core": "file:../cloud-migration-bridges/sdks/typescript/packages/core",
    "@cloud-migration-bridges/aws-dynamodb": "file:../cloud-migration-bridges/sdks/typescript/packages/aws-dynamodb"
  },
  "pnpm": {
    "overrides": {
      "@cloud-migration-bridges/core": "file:../cloud-migration-bridges/sdks/typescript/packages/core"
    }
  }
}
```

For `npm`, place the same `"@cloud-migration-bridges/core"` mapping under top-level `"overrides"` instead of `"pnpm.overrides"`.

### 4. Published npm Registry (Once Published)

```bash
pnpm add @cloud-migration-bridges/aws-dynamodb
# or: npm install @cloud-migration-bridges/aws-dynamodb
```

## Audit Propagation, `SchemaMode` & `.native` Escape Hatch

Every client inherits `BridgeClient<TNative>` from `@cloud-migration-bridges/core`:

- **`SchemaMode`:** Defaults to `SchemaMode.BILINGUAL_NATIVE` (`SCHEMA_MODE=BILINGUAL_NATIVE` or `STRICT_ENVELOPE`), reading and writing Firestore/GCS/Pub/Sub layouts compatible with Stage 1 bridges.
- **Scoped Audit Attribution:** Use `client.withAuditActor(actor, fn)` for `AsyncLocalStorage`-scoped attribution across async calls, or `client.forAuditActor(actor)` for an immutable client bound to a specific actor. Caller OIDC tokens are redacted from string/JSON logs and propagated as GCP audit metadata.
- **`.native` Escape Hatch:** Access `client.native` at any time to obtain the underlying `@google-cloud/*` client instance for Stage 3 native features without discarding migration safety.

```ts
import { SchemaMode } from "@cloud-migration-bridges/core";
import { DynamoDBBridgeClient } from "@cloud-migration-bridges/aws-dynamodb";

const client = new DynamoDBBridgeClient({
  projectId: "my-gcp-project",
  schemaMode: SchemaMode.BILINGUAL_NATIVE,
});

await client.withAuditActor({ actor: "alice@example.com", oid: "user-123" }, async () => {
  // Direct Stage 3 escape hatch to @google-cloud/firestore:
  const collections = await client.native.listCollections();
  console.log(collections.map((c) => c.id));
});
```

## Build, Typecheck & Test

```bash
cd sdks/typescript
pnpm install --offline --frozen-lockfile
pnpm run build
pnpm run typecheck
pnpm -r --workspace-concurrency=1 run test
```

> **Tip:** Running the full workspace test suite sequentially with `--workspace-concurrency=1` avoids Vitest 5000 ms timeout contention on Wasm-heavy query parity suites under tight CPU limits. To test a single package: `pnpm --filter @cloud-migration-bridges/<pkg> test`.

## References

- **Stage 2 Overview:** [`sdks/README.md`](../README.md)
- **Core Golden Vectors:** [`conformance/vectors/stage2-core.golden.json`](../../conformance/vectors/stage2-core.golden.json)
- **Architecture:**
  - [`docs/architecture/02-three-stage-evolution-model.md`](../../docs/architecture/02-three-stage-evolution-model.md)
  - [`docs/architecture/06-identity-and-audit-architecture.md`](../../docs/architecture/06-identity-and-audit-architecture.md)
  - [`docs/architecture/08-platform-drift-and-production-resilience.md`](../../docs/architecture/08-platform-drift-and-production-resilience.md)
- **Playbooks:** [`docs/playbooks/stage1-to-stage3-evolution.md`](../../docs/playbooks/stage1-to-stage3-evolution.md)
