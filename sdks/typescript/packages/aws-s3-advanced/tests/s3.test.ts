import { inspect } from "node:util";
import type { Storage } from "@google-cloud/storage";
import { describe, expect, it, vi } from "vitest";
import {
  S3Client,
  S3ServiceException,
  crc32cB64,
  crc64NvmeS3B64,
  decodeAwsChunked,
  stripAwsChunkedEncoding,
} from "../src/index.js";

describe("aws-s3-advanced Stage 2 SDK", () => {
  it("matches golden S3 CRC64NVME Big-Endian and aws-chunked decoding", () => {
    const vec = Buffer.from("123456789", "utf8");
    expect(crc64NvmeS3B64(vec)).toBe("rosUhgp5mIg=");
    const c32c = crc32cB64(vec);
    const framed = Buffer.from(`${vec.length.toString(16)}\r\n123456789\r\n0\r\nx-amz-checksum-crc32c:${c32c}\r\n\r\n`);
    const { decoded, trailers } = decodeAwsChunked(framed);
    expect(decoded).toEqual(vec);
    expect(trailers["x-amz-checksum-crc32c"]).toBe(c32c);
    expect(stripAwsChunkedEncoding("aws-chunked, gzip")).toBe("gzip");
  });

  it("redacts oidcToken, returns empty TagSet, and enforces MPU order/size", async () => {
    const mockStorage = {
      bucket: () => ({
        file: () => ({ save: vi.fn().mockResolvedValue(undefined) }),
        getMetadata: vi.fn().mockResolvedValue([{ labels: {} }]),
        combine: vi.fn().mockResolvedValue(undefined),
      }),
    } as unknown as Storage;

    const s3 = new S3Client(mockStorage).forAuditActor({
      actor: "s3user@corp.com",
      oidcToken: "raw-oidc-secret-token",
    });
    expect(JSON.stringify(s3)).not.toContain("raw-oidc-secret-token");
    expect(inspect(s3, { depth: 5 })).not.toContain("raw-oidc-secret-token");

    const tags = await s3.getBucketTagging({ Bucket: "untagged" });
    expect(tags.TagSet).toEqual([]);

    const { UploadId } = s3.createMultipartUpload({ Bucket: "b", Key: "k" });
    const p1 = await s3.uploadPart({ Bucket: "b", Key: "k", UploadId, PartNumber: 1, Body: Buffer.alloc(1024, 1) });
    const p2 = await s3.uploadPart({ Bucket: "b", Key: "k", UploadId, PartNumber: 2, Body: Buffer.alloc(1024, 2) });
    await expect(
      s3.completeMultipartUpload({
        Bucket: "b",
        Key: "k",
        UploadId,
        MultipartUpload: { Parts: [{ PartNumber: 2, ETag: p2.ETag }, { PartNumber: 1, ETag: p1.ETag }] },
      }),
    ).rejects.toThrow(S3ServiceException);
  });
});
