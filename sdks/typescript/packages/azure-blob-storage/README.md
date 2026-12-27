# @cloud-migration-bridges/azure-blob-storage

**Maturity: GA (`0.5.2`)** — Stage 2 source-compatible Azure Blob Storage (`@azure/storage-blob`) TypeScript wrapper backed directly by Cloud Storage (`@google-cloud/storage`) with block staging, compose commit, access tiers, leases, CRC64NVME/MD5 checksums, and 4-layer audit attribution.

## Installation

See [`sdks/typescript/README.md`](../../README.md#consumer-installation) for workspace, `pnpm pack` tarball, and `file:` + `overrides` consumer installation flows.

```bash
# In-repo workspace build & pack
cd ../..
pnpm install --frozen-lockfile
pnpm run build
pnpm --dir packages/core pack --pack-destination /tmp/cmb-ts-tarballs
pnpm --dir packages/azure-blob-storage pack --pack-destination /tmp/cmb-ts-tarballs

# Once published to npm:
pnpm add @cloud-migration-bridges/azure-blob-storage
```

## Quick Start

> **Note (`pnpm`):** Because `BlobServiceClient` accepts an instantiated `Storage` client and `pnpm` does not hoist transitive dependencies, external `pnpm` apps that import `@google-cloud/storage` directly must add it to their own `package.json` (`pnpm add '@google-cloud/storage@^7.15.0'`).

```ts
import { Storage } from "@google-cloud/storage";
import { SchemaMode } from "@cloud-migration-bridges/core";
import {
  BlobLeaseClient,
  BlobServiceClient,
} from "@cloud-migration-bridges/azure-blob-storage";

const storage = new Storage({ projectId: "my-gcp-project" });
const serviceClient = new BlobServiceClient(storage, {
  schemaMode: SchemaMode.BILINGUAL_NATIVE,
});

await serviceClient.withAuditActor({ actor: "media-pipeline", oid: "svc-media" }, async () => {
  const container = serviceClient.getContainerClient("my-gcs-bucket");
  const blob = container.getBlobClient("reports/summary.json");

  const payload = new TextEncoder().encode(JSON.stringify({ ok: true }));
  const uploadRes = await blob.uploadData(payload, "application/json");
  console.log("Uploaded:", uploadRes.etag, uploadRes.contentCrc64);

  // Staged block upload composed in Cloud Storage
  const chunkedBlob = container.getBlobClient("reports/archive.bin");
  await chunkedBlob.stageBlock("blk-0001", new TextEncoder().encode("part-1"));
  await chunkedBlob.commitBlockList(["blk-0001"]);

  // Optional lease guard
  const lease = new BlobLeaseClient();
  const leaseId = lease.acquire(30);
  console.log("Lease:", leaseId);
  lease.release();
});

// Stage 3 escape hatch to @google-cloud/storage Storage:
const buckets = await serviceClient.listContainers();
console.log("Containers:", buckets, serviceClient.native.projectId);
```

## Key Exports & Features

- **Clients:** `BlobServiceClient` (`getContainerClient`, `listContainers`), `ContainerClient` (`getBlobClient`, `listBlobs`, `uploadBlob`, `downloadBlob`, `deleteBlob`), `BlobClient` (`uploadData`, `downloadToBuffer`, `deleteBlob`, `stageBlock`, `commitBlockList`, `uploadPages`, `setAccessTier`, `setStandardBlobTier`, `acquireLease`), `BlobLeaseClient` (`id`, `acquire`, `renew`, `change`, `release`).
- **Checksums, SAS & Errors:** `crc64NvmeBigInt`, `crc64NvmeAzureB64`, `md5B64`, `signUserDelegationSasQuery`, `AzureBlobError`, `mapGcsError`.
- **Native Tier-A Bridge:** Uses `@cloud-migration-bridges/core` for `SchemaMode`, `BridgeClient.native`, `withAuditActor`, `forAuditActor`, and GCS custom audit metadata (`x-goog-custom-audit-*`) without Wasm kernel overhead.

## Testing

```bash
cd ../..
pnpm --filter @cloud-migration-bridges/azure-blob-storage typecheck
pnpm --filter @cloud-migration-bridges/azure-blob-storage test
```

## Related Links

- [`sdks/typescript/README.md`](../../README.md)
- [`sdks/README.md`](../../../README.md)
- [`conformance/vectors/stage2-core.golden.json`](../../../../conformance/vectors/stage2-core.golden.json)
- [`conformance/vectors/tier-a/azure-blob-storage.golden.json`](../../../../conformance/vectors/tier-a/azure-blob-storage.golden.json)
- [`docs/specs/tier-1/09-azure-blob-storage.md`](../../../../docs/specs/tier-1/09-azure-blob-storage.md)
