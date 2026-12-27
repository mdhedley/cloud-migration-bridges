# @cloud-migration-bridges/aws-s3-advanced

**Maturity: GA (`0.5.2`)** — Stage 2 source-compatible AWS S3 Advanced TypeScript SDK (`S3Client`) backed directly by Cloud Storage (`@google-cloud/storage`) with object CRUD, `listObjectsV2`, `deleteObjects`, S3 multipart compose, checksums, `aws-chunked` decoding, and 4-layer audit attribution.

## Installation

See [`sdks/typescript/README.md`](../../README.md#consumer-installation) for workspace, `pnpm pack` tarball, and `file:` + `overrides` consumer installation flows.

```bash
# In-repo workspace build & pack
cd ../..
pnpm install --frozen-lockfile
pnpm run build
pnpm --dir packages/core pack --pack-destination /tmp/cmb-ts-tarballs
pnpm --dir packages/aws-s3-advanced pack --pack-destination /tmp/cmb-ts-tarballs

# Once published to npm:
pnpm add @cloud-migration-bridges/aws-s3-advanced
```

## Quick Start

> **Note (`pnpm`):** Because `S3Client` accepts an instantiated `Storage` client and `pnpm` does not hoist transitive dependencies, external `pnpm` apps that import `@google-cloud/storage` directly must add it to their own `package.json` (`pnpm add '@google-cloud/storage@^7.15.0'`).

```ts
import { Storage } from "@google-cloud/storage";
import { SchemaMode } from "@cloud-migration-bridges/core";
import {
  S3Client,
  crc32cB64,
} from "@cloud-migration-bridges/aws-s3-advanced";

const storage = new Storage({ projectId: "my-gcp-project" });
const s3 = new S3Client(storage, { schemaMode: SchemaMode.BILINGUAL_NATIVE });

await s3.withAuditActor({ actor: "ingest-worker", oid: "svc-ingest" }, async () => {
  const body = new TextEncoder().encode("hello cloud storage");
  const putRes = await s3.putObject({
    Bucket: "my-gcs-bucket",
    Key: "uploads/hello.txt",
    Body: body,
    ContentType: "text/plain",
    ChecksumAlgorithm: "CRC32C",
  });
  console.log(putRes.ETag, putRes.ChecksumCRC32C, crc32cB64(body));

  // Multipart upload composed via Cloud Storage compose
  const { UploadId } = s3.createMultipartUpload({
    Bucket: "my-gcs-bucket",
    Key: "uploads/archive.bin",
  });
  const part1 = await s3.uploadPart({
    Bucket: "my-gcs-bucket",
    Key: "uploads/archive.bin",
    UploadId,
    PartNumber: 1,
    Body: body,
  });
  await s3.completeMultipartUpload({
    Bucket: "my-gcs-bucket",
    Key: "uploads/archive.bin",
    UploadId,
    MultipartUpload: { Parts: [{ PartNumber: 1, ETag: part1.ETag }] },
  });
});

// Stage 3 escape hatch to @google-cloud/storage Storage:
const [buckets] = await s3.native.getBuckets();
console.log(buckets.map((b) => b.name));
```

## Key Exports & Features

- **Client:** `S3Client` (extends `BridgeClient<Storage>` — methods `putObject`, `getObject`, `deleteObject`, `deleteObjects`, `listObjectsV2`, `getBucketTagging`, `createMultipartUpload`, `uploadPart`, `completeMultipartUpload`).
- **Errors & Helpers:** `S3ServiceException` (`NoSuchBucket`, `NoSuchKey`, `NoSuchUpload`, `AccessDenied`, `PreconditionFailed`, `InvalidRange`, `SlowDown`, `MalformedXML`, `InvalidPartOrder`, `InvalidPart`, `EntityTooSmall`), `mapGcsError`, `parseByteRange`.
- **Checksums & Streaming Decoders:** `crc32B64`, `crc32cB64`, `crc64NvmeS3B64`, `sha256B64`, `stripAwsChunkedEncoding`, `decodeAwsChunked`.
- **Native Tier-A Bridge:** Uses `@cloud-migration-bridges/core` for `SchemaMode`, `BridgeClient.native`, `withAuditActor`, `forAuditActor`, and GCS custom audit metadata headers (`x-goog-custom-audit-*`) without Wasm kernel overhead.

## Testing

```bash
cd ../..
pnpm --filter @cloud-migration-bridges/aws-s3-advanced typecheck
pnpm --filter @cloud-migration-bridges/aws-s3-advanced test
```

## Related Links

- [`sdks/typescript/README.md`](../../README.md)
- [`sdks/README.md`](../../../README.md)
- [`conformance/vectors/stage2-core.golden.json`](../../../../conformance/vectors/stage2-core.golden.json)
- [`conformance/vectors/tier-a/aws-s3-advanced.golden.json`](../../../../conformance/vectors/tier-a/aws-s3-advanced.golden.json)
- [`docs/specs/tier-1/10-aws-s3-advanced.md`](../../../../docs/specs/tier-1/10-aws-s3-advanced.md)
