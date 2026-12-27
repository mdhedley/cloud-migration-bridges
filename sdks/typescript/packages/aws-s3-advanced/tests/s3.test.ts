import { createHash } from "node:crypto";
import { inspect } from "node:util";
import type { Storage } from "@google-cloud/storage";
import { describe, expect, it, vi } from "vitest";
import {
  S3Client,
  S3ServiceException,
  crc32B64,
  crc32cB64,
  crc64NvmeS3B64,
  decodeAwsChunked,
  mapGcsError,
  parseByteRange,
  sha256B64,
  stripAwsChunkedEncoding,
} from "../src/index.js";

function gcsError(code: number, message = `HTTP ${code}`): Error & { code: number } {
  return Object.assign(new Error(message), { code });
}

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

    // Empty body valid framing
    const empty = decodeAwsChunked(Buffer.from("0\r\n\r\n"));
    expect(empty.decoded).toEqual(Buffer.alloc(0));
    expect(empty.trailers).toEqual({});
  });

  it("rejects malformed, negative, non-hex, and truncated aws-chunked frames", () => {
    for (const bad of [
      "-6\r\nhi\r\n",
      "-5\r\nhello\r\n0\r\n\r\n",
      "10\r\nhi\r\n0\r\n\r\n",
      "nothex\r\n",
      "ffffffff\r\nhi\r\n0\r\n\r\n",
      "2\r\nhiXX0\r\n\r\n",
      "2\r\nhi\r\n",
      "0\r\n",
      "0\r\nx-amz-checksum-crc32c:AAAA\r\n",
      "",
    ]) {
      expect(() => decodeAwsChunked(Buffer.from(bad))).toThrow();
    }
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

  it("maps GCS ApiError statuses to S3ServiceException", () => {
    const noKey = mapGcsError(gcsError(404), "my-bucket", "missing.txt");
    expect(noKey).toBeInstanceOf(S3ServiceException);
    expect((noKey as S3ServiceException).code).toBe("NoSuchKey");
    expect((noKey as S3ServiceException).statusCode).toBe(404);

    const noBucket = mapGcsError(gcsError(404), "missing-bucket");
    expect((noBucket as S3ServiceException).code).toBe("NoSuchBucket");
    expect((noBucket as S3ServiceException).statusCode).toBe(404);

    const denied = mapGcsError(gcsError(403, "Forbidden"), "b", "k");
    expect((denied as S3ServiceException).code).toBe("AccessDenied");
    expect((denied as S3ServiceException).statusCode).toBe(403);

    const precond = mapGcsError(gcsError(412, "Precondition"), "b", "k");
    expect((precond as S3ServiceException).code).toBe("PreconditionFailed");
    expect((precond as S3ServiceException).statusCode).toBe(412);

    const throttled429 = mapGcsError(gcsError(429, "Rate limit"), "b", "k");
    expect((throttled429 as S3ServiceException).code).toBe("SlowDown");
    expect((throttled429 as S3ServiceException).statusCode).toBe(503);

    const throttled503 = mapGcsError(gcsError(503, "Unavailable"), "b", "k");
    expect((throttled503 as S3ServiceException).code).toBe("SlowDown");
    expect((throttled503 as S3ServiceException).statusCode).toBe(503);

    const outOfRange = mapGcsError(gcsError(416, "Requested range not satisfiable"), "b", "k");
    expect(outOfRange).toBeInstanceOf(S3ServiceException);
    expect((outOfRange as S3ServiceException).code).toBe("InvalidRange");
    expect((outOfRange as S3ServiceException).statusCode).toBe(416);

    const gaxios416 = mapGcsError(
      Object.assign(new Error("Range Not Satisfiable"), {
        code: "ERR_BAD_REQUEST",
        status: 416,
        response: { status: 416 },
      }),
      "b",
      "k",
    );
    expect(gaxios416).toBeInstanceOf(S3ServiceException);
    expect((gaxios416 as S3ServiceException).code).toBe("InvalidRange");
    expect((gaxios416 as S3ServiceException).statusCode).toBe(416);

    const original = new Error("network timeout");
    expect(mapGcsError(original, "b", "k")).toBe(original);
  });

  it("parses valid byte ranges and rejects invalid ranges with 416 InvalidRange", () => {
    expect(parseByteRange("bytes=0-3")).toEqual({ start: 0, end: 3 });
    expect(parseByteRange("  BYTES=10 -  ")).toEqual({ start: 10 });
    expect(parseByteRange("bytes=-128")).toEqual({ end: -128 });

    for (const invalid of [
      "",
      "items=0-5",
      "bytes=",
      "bytes=-",
      "bytes=-0",
      "bytes=10-5",
      "bytes=abc-5",
      "bytes=0-1-2",
      "bytes=0-1, 2-3",
      "bytes=10",
    ]) {
      expect(() => parseByteRange(invalid)).toThrowError(S3ServiceException);
      try {
        parseByteRange(invalid);
      } catch (err: unknown) {
        expect((err as S3ServiceException).code).toBe("InvalidRange");
        expect((err as S3ServiceException).statusCode).toBe(416);
      }
    }
  });

  it("supports putObject with Metadata and ChecksumType FULL_OBJECT", async () => {
    const save = vi.fn().mockResolvedValue(undefined);
    const mockStorage = {
      bucket: () => ({
        file: () => ({ save }),
      }),
    } as unknown as Storage;

    const s3 = new S3Client(mockStorage).forAuditActor({
      actor: "writer@corp.com",
      tenant: "acme",
    });
    const payload = Buffer.from("hello-s3");
    const res = await s3.putObject({
      Bucket: "bucket-a",
      Key: "doc.txt",
      Body: payload,
      ContentType: "text/plain",
      Metadata: { owner: "data-eng", "x-goog-custom-audit-actor": "spoofed" },
      ChecksumAlgorithm: "SHA256",
    });

    expect(res.ChecksumType).toBe("FULL_OBJECT");
    expect(res.ServerSideEncryption).toBe("AES256");
    expect(res.ChecksumSHA256).toBe(sha256B64(payload));
    expect(res.ETag).toBe(`"${createHash("md5").update(payload).digest("hex")}"`);

    const saveOpts = save.mock.calls[0]?.[1] as {
      contentType: string;
      metadata: { metadata: Record<string, string> };
    };
    expect(saveOpts.contentType).toBe("text/plain");
    expect(saveOpts.metadata.metadata["owner"]).toBe("data-eng");
    expect(saveOpts.metadata.metadata["x-goog-custom-audit-actor"]).toBe("writer@corp.com");
  });

  it("supports getObject full and ranged reads and maps 404 to NoSuchKey", async () => {
    const download = vi.fn(async (opts?: { start?: number; end?: number }) => {
      const full = Buffer.from("abcdefghij");
      if (!opts) return [full];
      if (opts.start !== undefined && opts.end !== undefined) {
        return [full.subarray(opts.start, opts.end + 1)];
      }
      if (opts.start !== undefined) {
        return [full.subarray(opts.start)];
      }
      if (opts.end !== undefined && opts.end < 0) {
        return [full.subarray(full.length + opts.end)];
      }
      return [full];
    });
    const mockStorage = {
      bucket: () => ({
        file: (key: string) => ({
          download:
            key === "missing.txt"
              ? vi.fn().mockRejectedValue(gcsError(404))
              : async (opts?: { start?: number; end?: number }) => {
                  if (opts?.start !== undefined && opts.start >= 10) {
                    throw gcsError(416, "Requested range not satisfiable");
                  }
                  return opts === undefined ? download() : download(opts);
                },
        }),
      }),
    } as unknown as Storage;

    const s3 = new S3Client(mockStorage);

    const full = await s3.getObject({ Bucket: "b", Key: "data.bin" });
    expect(full.Body.toString()).toBe("abcdefghij");
    expect(full.ContentLength).toBe(10);
    expect(full.ChecksumCRC32).toBe(crc32B64(full.Body));
    expect(download).toHaveBeenLastCalledWith();

    const slice = await s3.getObject({ Bucket: "b", Key: "data.bin", Range: "bytes=1-4" });
    expect(slice.Body.toString()).toBe("bcde");
    expect(download).toHaveBeenLastCalledWith({ start: 1, end: 4 });

    const open = await s3.getObject({ Bucket: "b", Key: "data.bin", Range: "bytes=7-" });
    expect(open.Body.toString()).toBe("hij");
    expect(download).toHaveBeenLastCalledWith({ start: 7 });

    const tail = await s3.getObject({ Bucket: "b", Key: "data.bin", Range: "bytes=-3" });
    expect(tail.Body.toString()).toBe("hij");
    expect(download).toHaveBeenLastCalledWith({ end: -3 });

    await expect(s3.getObject({ Bucket: "b", Key: "data.bin", Range: "bytes=bad" })).rejects.toMatchObject({
      code: "InvalidRange",
      statusCode: 416,
    });
    await expect(s3.getObject({ Bucket: "b", Key: "data.bin", Range: "bytes=100-" })).rejects.toMatchObject({
      code: "InvalidRange",
      statusCode: 416,
    });
    await expect(s3.getObject({ Bucket: "b", Key: "missing.txt" })).rejects.toMatchObject({
      code: "NoSuchKey",
      statusCode: 404,
    });
  });

  it("supports idempotent deleteObject, batch deleteObjects, and listObjectsV2", async () => {
    const deleteFn = vi.fn(async function (this: { name: string }) {
      if (this.name === "absent.txt") throw gcsError(404, "Not Found");
      if (this.name === "locked.txt") throw gcsError(403, "Retention locked");
    });
    const getFiles = vi.fn().mockResolvedValue([
      [
        { name: "logs/a.json", metadata: { size: "12", etag: "etag-a" } },
        { name: "_bridge_staging/mpu/123/part-00001", metadata: { size: "50", etag: "etag-s" } },
        { name: "logs/b.json", metadata: { size: 34, etag: "etag-b" } },
      ],
      { pageToken: "next-page-token" },
    ]);
    const mockStorage = {
      bucket: () => ({
        file: (name: string) => ({ name, delete: deleteFn }),
        getFiles,
      }),
    } as unknown as Storage;

    const s3 = new S3Client(mockStorage);

    const delOk = await s3.deleteObject({ Bucket: "b", Key: "present.txt" });
    expect(delOk.ResponseMetadata.HTTPStatusCode).toBe(204);

    const delMissing = await s3.deleteObject({ Bucket: "b", Key: "absent.txt" });
    expect(delMissing.ResponseMetadata.HTTPStatusCode).toBe(204);

    await expect(s3.deleteObject({ Bucket: "b", Key: "locked.txt" })).rejects.toMatchObject({
      code: "AccessDenied",
      statusCode: 403,
    });

    const batch = await s3.deleteObjects({
      Bucket: "b",
      Delete: {
        Objects: [{ Key: "present.txt" }, { Key: "absent.txt" }, { Key: "locked.txt" }],
      },
    });
    expect(batch.Deleted).toEqual([{ Key: "present.txt" }, { Key: "absent.txt" }]);
    expect(batch.Errors).toHaveLength(1);
    expect(batch.Errors[0]).toMatchObject({ Key: "locked.txt", Code: "AccessDenied" });

    const quietBatch = await s3.deleteObjects({
      Bucket: "b",
      Delete: {
        Objects: [{ Key: "present.txt" }, { Key: "locked.txt" }],
        Quiet: true,
      },
    });
    expect(quietBatch.Deleted).toEqual([]);
    expect(quietBatch.Errors).toHaveLength(1);

    const listed = await s3.listObjectsV2({
      Bucket: "b",
      Prefix: "logs/",
      Delimiter: "/",
      MaxKeys: 2,
    });
    expect(getFiles).toHaveBeenCalledWith({
      prefix: "logs/",
      delimiter: "/",
      maxResults: 2,
      autoPaginate: false,
    });
    expect(listed).toEqual({
      Name: "b",
      KeyCount: 2,
      Contents: [
        { Key: "logs/a.json", Size: 12, ETag: '"etag-a"' },
        { Key: "logs/b.json", Size: 34, ETag: '"etag-b"' },
      ],
      IsTruncated: true,
    });

    const emptyList = await s3.listObjectsV2({ Bucket: "b", MaxKeys: 0 });
    expect(emptyList).toEqual({ Name: "b", KeyCount: 0, Contents: [], IsTruncated: false });
  });

  it("cleans up >32-part intermediate compose objects in completeMultipartUpload and handles cleanup errors explicitly", async () => {
    const deletedNames: string[] = [];
    let failCleanup = false;
    const combine = vi.fn().mockResolvedValue(undefined);
    const mockStorage = {
      bucket: () => ({
        file: (name: string) => ({
          name,
          save: vi.fn().mockResolvedValue(undefined),
          delete: vi.fn(async () => {
            deletedNames.push(name);
            if (failCleanup) throw gcsError(403, "cleanup forbidden");
          }),
        }),
        combine,
      }),
    } as unknown as Storage;

    const s3 = new S3Client(mockStorage);
    const { UploadId } = s3.createMultipartUpload({ Bucket: "b", Key: "big.bin" });
    const partBuf = Buffer.alloc(5 * 1024 * 1024, 7);
    const parts: Array<{ PartNumber: number; ETag: string }> = [];
    for (let i = 1; i <= 35; i++) {
      const { ETag } = await s3.uploadPart({
        Bucket: "b",
        Key: "big.bin",
        UploadId,
        PartNumber: i,
        Body: i === 35 ? Buffer.from("tail") : partBuf,
      });
      parts.push({ PartNumber: i, ETag });
    }

    const done = await s3.completeMultipartUpload({
      Bucket: "b",
      Key: "big.bin",
      UploadId,
      MultipartUpload: { Parts: parts },
    });
    expect(done.Bucket).toBe("b");
    expect(done.Key).toBe("big.bin");
    expect(combine).toHaveBeenCalledTimes(3);
    expect(deletedNames).toHaveLength(2);
    expect(deletedNames.every((n) => n.startsWith("_bridge_staging/compose/"))).toBe(true);

    // Explicit non-404 error propagation when intermediate cleanup fails
    failCleanup = true;
    const up2 = s3.createMultipartUpload({ Bucket: "b", Key: "big2.bin" });
    const parts2: Array<{ PartNumber: number; ETag: string }> = [];
    for (let i = 1; i <= 33; i++) {
      const { ETag } = await s3.uploadPart({
        Bucket: "b",
        Key: "big2.bin",
        UploadId: up2.UploadId,
        PartNumber: i,
        Body: i === 33 ? Buffer.from("tail") : partBuf,
      });
      parts2.push({ PartNumber: i, ETag });
    }
    await expect(
      s3.completeMultipartUpload({
        Bucket: "b",
        Key: "big2.bin",
        UploadId: up2.UploadId,
        MultipartUpload: { Parts: parts2 },
      }),
    ).rejects.toMatchObject({ code: "AccessDenied", statusCode: 403 });
  });

  it("paginates listObjectsV2 past _bridge_staging/ across multiple pages and respects MaxKeys", async () => {
    const allObjects = [
      { name: "_bridge_staging/mpu/1", metadata: { size: "10", etag: "s1" } },
      { name: "_bridge_staging/mpu/2", metadata: { size: "10", etag: "s2" } },
      { name: "alpha.txt", metadata: { size: "5", etag: "e1" } },
      { name: "beta.txt", metadata: { size: "6", etag: "e2" } },
    ];
    const getFiles = vi.fn(async (query?: { maxResults?: number; pageToken?: string }) => {
      const start = query?.pageToken ? Number(query.pageToken) : 0;
      const limit = query?.maxResults ?? allObjects.length;
      const slice = allObjects.slice(start, start + limit);
      const nextIdx = start + slice.length;
      const nextQuery = nextIdx < allObjects.length ? { ...query, pageToken: String(nextIdx) } : null;
      return [slice, nextQuery, { kind: "storage#objects" }];
    });
    const mockStorage = {
      bucket: () => ({ getFiles }),
    } as unknown as Storage;
    const s3 = new S3Client(mockStorage);

    const pageOneMax1 = await s3.listObjectsV2({ Bucket: "b1", MaxKeys: 1 });
    expect(pageOneMax1).toEqual({
      Name: "b1",
      KeyCount: 1,
      Contents: [{ Key: "alpha.txt", Size: 5, ETag: '"e1"' }],
      IsTruncated: true,
    });
    expect(getFiles).toHaveBeenCalledTimes(3);

    getFiles.mockClear();
    const pageOneMax2 = await s3.listObjectsV2({ Bucket: "b1", MaxKeys: 2 });
    expect(pageOneMax2).toEqual({
      Name: "b1",
      KeyCount: 2,
      Contents: [
        { Key: "alpha.txt", Size: 5, ETag: '"e1"' },
        { Key: "beta.txt", Size: 6, ETag: '"e2"' },
      ],
      IsTruncated: false,
    });
    expect(getFiles).toHaveBeenCalledTimes(2);

    // Trailing staging-only page after partial user results sets IsTruncated: false
    const trailingStagingGetFiles = vi
      .fn()
      .mockResolvedValueOnce([
        [
          { name: "_bridge_staging/1", metadata: { size: "1", etag: "s1" } },
          { name: "alpha.txt", metadata: { size: "5", etag: "e1" } },
        ],
        { pageToken: "p2" },
      ])
      .mockResolvedValueOnce([[{ name: "_bridge_staging/2", metadata: { size: "1", etag: "s2" } }], {}]);
    const s3Trailing = new S3Client({
      bucket: () => ({ getFiles: trailingStagingGetFiles }),
    } as unknown as Storage);
    expect(await s3Trailing.listObjectsV2({ Bucket: "b1", MaxKeys: 2 })).toEqual({
      Name: "b1",
      KeyCount: 1,
      Contents: [{ Key: "alpha.txt", Size: 5, ETag: '"e1"' }],
      IsTruncated: false,
    });

    // Compatibility with [files] mocks (single-element tuple) including >MaxKeys non-staging items
    const singleTupleGetFiles = vi.fn().mockResolvedValue([
      [
        { name: "_bridge_staging/1", metadata: { size: "1", etag: "s1" } },
        { name: "a.txt", metadata: { size: "2", etag: "ea" } },
        { name: "b.txt", metadata: { size: "3", etag: "eb" } },
      ],
    ]);
    const s3Single = new S3Client({
      bucket: () => ({ getFiles: singleTupleGetFiles }),
    } as unknown as Storage);
    expect(await s3Single.listObjectsV2({ Bucket: "b1", MaxKeys: 1 })).toEqual({
      Name: "b1",
      KeyCount: 1,
      Contents: [{ Key: "a.txt", Size: 2, ETag: '"ea"' }],
      IsTruncated: true,
    });
    expect(await s3Single.listObjectsV2({ Bucket: "b1", MaxKeys: 2 })).toEqual({
      Name: "b1",
      KeyCount: 2,
      Contents: [
        { Key: "a.txt", Size: 2, ETag: '"ea"' },
        { Key: "b.txt", Size: 3, ETag: '"eb"' },
      ],
      IsTruncated: false,
    });
  });

  it("shares multipart upload state across forAuditActor clones", async () => {
    const savedNames: string[] = [];
    const combine = vi.fn().mockResolvedValue(undefined);
    const mockStorage = {
      bucket: () => ({
        file: (name: string) => ({
          name,
          save: vi.fn(async () => {
            savedNames.push(name);
          }),
          delete: vi.fn().mockResolvedValue(undefined),
        }),
        combine,
      }),
    } as unknown as Storage;

    const s3 = new S3Client(mockStorage);
    const { UploadId } = s3.createMultipartUpload({ Bucket: "b", Key: "shared.bin" });

    const part = await s3
      .forAuditActor({ actor: "uploader@corp.com" })
      .uploadPart({
        Bucket: "b",
        Key: "shared.bin",
        UploadId,
        PartNumber: 1,
        Body: Buffer.from("hello-shared-mpu"),
      });

    const completed = await s3
      .forAuditActor({ actor: "committer@corp.com" })
      .completeMultipartUpload({
        Bucket: "b",
        Key: "shared.bin",
        UploadId,
        MultipartUpload: { Parts: [{ PartNumber: 1, ETag: part.ETag }] },
      });

    expect(completed.Bucket).toBe("b");
    expect(completed.Key).toBe("shared.bin");
    expect(savedNames).toHaveLength(1);
    expect(combine).toHaveBeenCalledTimes(1);

    await expect(
      s3.uploadPart({
        Bucket: "b",
        Key: "shared.bin",
        UploadId,
        PartNumber: 2,
        Body: Buffer.from("after-complete"),
      }),
    ).rejects.toMatchObject({ code: "NoSuchUpload", statusCode: 404 });
  });
});
