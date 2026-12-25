import { inspect } from "node:util";
import type { Storage } from "@google-cloud/storage";
import { describe, expect, it, vi } from "vitest";
import {
  AzureBlobError,
  BlobLeaseClient,
  BlobServiceClient,
  crc64NvmeAzureB64,
  mapGcsError,
  signUserDelegationSasQuery,
} from "../src/index.js";

function gcsError(code: number, message = `HTTP ${code}`): Error & { code: number } {
  return Object.assign(new Error(message), { code });
}

describe("azure-blob-storage Stage 2 SDK", () => {
  it("matches golden Little-Endian Rocksoft CRC-64/NVME", () => {
    const vec = Buffer.from("hello-gcp-bridge", "utf8");
    expect(crc64NvmeAzureB64(vec)).toBe("z+QzxxH3fnY=");
  });

  it("redacts oidcToken in JSON.stringify & util.inspect and composes >32 blocks", async () => {
    const combine = vi.fn().mockResolvedValue(undefined);
    const save = vi.fn().mockResolvedValue(undefined);
    const del = vi.fn().mockResolvedValue(undefined);
    const mockStorage = {
      bucket: () => ({
        file: (name: string) => ({ name, save, delete: del, metadata: { etag: "1" } }),
        combine,
      }),
    } as unknown as Storage;

    const svc = new BlobServiceClient(mockStorage).forAuditActor({
      actor: "alice@corp.com",
      oidcToken: "super-secret-oidc-jwt",
    });
    expect(JSON.stringify(svc)).not.toContain("super-secret-oidc-jwt");
    expect(inspect(svc, { depth: 5 })).not.toContain("super-secret-oidc-jwt");

    const bc = svc.getContainerClient("testcontainer").getBlobClient("big.bin");
    expect(JSON.stringify(bc)).not.toContain("super-secret-oidc-jwt");
    expect(inspect(bc, { depth: 5 })).not.toContain("super-secret-oidc-jwt");

    const ids: string[] = [];
    for (let i = 0; i < 35; i++) {
      const id = `blk-${i}`;
      ids.push(id);
      await bc.stageBlock(id, Buffer.from(`[${i}]`));
    }
    await bc.commitBlockList(ids);
    expect(combine).toHaveBeenCalledTimes(3); // 2 intermediate batches + 1 final compose
    expect(del).toHaveBeenCalledTimes(2); // both intermediate compose objects cleaned up

    expect(() => bc.uploadPages(Buffer.from("abc"), 0)).toThrow(AzureBlobError);
    const lease = new BlobLeaseClient();
    expect(lease.acquire(30)).toBeTruthy();
    lease.release();

    const qs = signUserDelegationSasQuery({
      accountName: "e2e",
      containerName: "testcontainer",
      permissions: "r",
      start: "2026-01-01T00:00:00Z",
      expiry: "2026-01-02T00:00:00Z",
      skoid: "oid",
      sktid: "tid",
      skt: "2026-01-01T00:00:00Z",
      ske: "2026-01-02T00:00:00Z",
      sks: "b",
      skv: "2024-11-04",
      delegationKeyB64: Buffer.alloc(32, 7).toString("base64"),
    });
    expect(qs).toContain("sig=");
  });

  it("maps GCS errors to AzureBlobError codes", () => {
    expect(mapGcsError(gcsError(404), "ctr", "b.txt")).toMatchObject({
      code: "BlobNotFound",
      statusCode: 404,
    });
    expect(mapGcsError(gcsError(404), "ctr")).toMatchObject({
      code: "ContainerNotFound",
      statusCode: 404,
    });
    expect(mapGcsError(gcsError(403), "ctr", "b.txt")).toMatchObject({
      code: "AuthorizationFailure",
      statusCode: 403,
    });
    expect(mapGcsError(gcsError(409), "ctr", "b.txt")).toMatchObject({
      code: "BlobAlreadyExists",
      statusCode: 409,
    });
    expect(mapGcsError(gcsError(409), "ctr")).toMatchObject({
      code: "ContainerAlreadyExists",
      statusCode: 409,
    });
    expect(mapGcsError(gcsError(412), "ctr", "b.txt")).toMatchObject({
      code: "ConditionNotMet",
      statusCode: 412,
    });
    expect(mapGcsError(gcsError(416, "Requested range not satisfiable"), "ctr", "b.txt")).toMatchObject({
      code: "InvalidRange",
      statusCode: 416,
    });
    expect(
      mapGcsError(
        Object.assign(new Error("Range Not Satisfiable"), {
          code: "ERR_BAD_REQUEST",
          status: 416,
          response: { status: 416 },
        }),
        "ctr",
        "b.txt",
      ),
    ).toMatchObject({
      code: "InvalidRange",
      statusCode: 416,
    });
    expect(mapGcsError(gcsError(429), "ctr", "b.txt")).toMatchObject({
      code: "ServerBusy",
      statusCode: 503,
    });
    expect(mapGcsError(gcsError(503), "ctr", "b.txt")).toMatchObject({
      code: "ServerBusy",
      statusCode: 503,
    });
  });

  it("supports deleteBlob, ranged downloadToBuffer, setAccessTier, leases, and ContainerClient conveniences", async () => {
    const download = vi.fn(async (opts?: { start?: number; end?: number }) => {
      const full = Buffer.from("0123456789");
      if (!opts) return [full];
      if (opts.start !== undefined && opts.start >= full.length) {
        throw gcsError(416, "Requested range not satisfiable");
      }
      if (opts.start !== undefined && opts.end !== undefined) {
        return [full.subarray(opts.start, opts.end + 1)];
      }
      if (opts.start !== undefined) return [full.subarray(opts.start)];
      return [full];
    });
    const setStorageClass = vi.fn().mockResolvedValue([{}]);
    const deleteFile = vi.fn(async function (this: { name: string }) {
      if (this.name === "missing.bin") throw gcsError(404, "Not Found");
    });
    const mockStorage = {
      getBuckets: vi.fn().mockResolvedValue([[{ name: "ctr-a" }, { name: "ctr-b" }]]),
      bucket: () => ({
        getFiles: vi.fn().mockResolvedValue([
          [{ name: "a.txt" }, { name: "_bridge_staging/blocks/tmp" }, { name: "b.txt" }],
        ]),
        file: (name: string) => ({
          name,
          save: vi.fn().mockResolvedValue(undefined),
          download,
          delete: deleteFile,
          setStorageClass,
          metadata: { etag: "etag-1" },
        }),
      }),
    } as unknown as Storage;

    const svc = new BlobServiceClient(mockStorage);
    expect(await svc.listContainers()).toEqual(["ctr-a", "ctr-b"]);

    const container = svc.getContainerClient("ctr-a");
    expect(await container.listBlobs()).toEqual(["a.txt", "b.txt"]);

    const up = await container.uploadBlob("doc.bin", Buffer.from("0123456789"), "text/plain");
    expect(up.etag).toBe('"etag-1"');

    const full = await container.downloadBlob("doc.bin");
    expect(full.toString()).toBe("0123456789");
    expect(download).toHaveBeenLastCalledWith();

    const ranged = await container.downloadBlob("doc.bin", { offset: 2, length: 4 });
    expect(ranged.toString()).toBe("2345");
    expect(download).toHaveBeenLastCalledWith({ start: 2, end: 5 });

    const openEnd = await container.getBlobClient("doc.bin").downloadToBuffer({ offset: 6 });
    expect(openEnd.toString()).toBe("6789");
    expect(download).toHaveBeenLastCalledWith({ start: 6 });

    const zeroLen = await container.getBlobClient("doc.bin").downloadToBuffer({ offset: 1, length: 0 });
    expect(zeroLen).toEqual(Buffer.alloc(0));

    await expect(
      container.getBlobClient("doc.bin").downloadToBuffer({ offset: -1 }),
    ).rejects.toMatchObject({ code: "InvalidRange", statusCode: 400 });

    await expect(
      container.getBlobClient("doc.bin").downloadToBuffer({ offset: 100 }),
    ).rejects.toMatchObject({ code: "InvalidRange", statusCode: 416 });

    await container.deleteBlob("doc.bin");
    await expect(container.deleteBlob("missing.bin")).rejects.toMatchObject({
      code: "BlobNotFound",
      statusCode: 404,
    });

    const blob = container.getBlobClient("tier.bin");
    await blob.setAccessTier("Hot");
    expect(setStorageClass).toHaveBeenLastCalledWith("STANDARD");
    await blob.setAccessTier("Cool");
    expect(setStorageClass).toHaveBeenLastCalledWith("NEARLINE");
    await blob.setStandardBlobTier("Cold");
    expect(setStorageClass).toHaveBeenLastCalledWith("COLDLINE");
    await blob.setAccessTier("Archive");
    expect(setStorageClass).toHaveBeenLastCalledWith("ARCHIVE");
    await expect(blob.setAccessTier("Glacier")).rejects.toMatchObject({
      code: "InvalidHeaderValue",
      statusCode: 400,
    });

    const lease = blob.acquireLease(20, "lease-1");
    expect(lease.id).toBe("lease-1");
    expect(() => lease.acquire(20)).toThrowError(AzureBlobError);
    lease.renew(45);
    expect(lease.change("lease-2")).toBe("lease-2");
    expect(lease.id).toBe("lease-2");
    lease.release();
    expect(() => lease.renew(30)).toThrowError(AzureBlobError);
    expect(() => lease.change("lease-3")).toThrowError(AzureBlobError);
  });

  it("handles intermediate compose cleanup errors explicitly in commitBlockList", async () => {
    let cleanupErr: Error | null = null;
    let combineErr: Error | null = null;
    const mockStorage = {
      bucket: () => ({
        file: (name: string) => ({
          name,
          save: vi.fn().mockResolvedValue(undefined),
          delete: vi.fn(async () => {
            if (cleanupErr) throw cleanupErr;
          }),
        }),
        combine: vi.fn(async (_sources: unknown[], dest: { name: string }) => {
          if (combineErr && dest.name === "big.bin") throw combineErr;
        }),
      }),
    } as unknown as Storage;

    const bc = new BlobServiceClient(mockStorage)
      .getContainerClient("ctr")
      .getBlobClient("big.bin");
    const ids: string[] = [];
    for (let i = 0; i < 33; i++) {
      const id = `b-${i}`;
      ids.push(id);
      await bc.stageBlock(id, Buffer.from("x"));
    }

    // 404 during cleanup is ignored
    cleanupErr = gcsError(404);
    await expect(bc.commitBlockList(ids)).resolves.toBeUndefined();

    // Non-404 during cleanup is surfaced when combine succeeded
    cleanupErr = gcsError(403, "cannot delete intermediate");
    await expect(bc.commitBlockList(ids)).rejects.toMatchObject({
      code: "AuthorizationFailure",
      statusCode: 403,
    });

    // Primary compose error is preserved even if cleanup also fails
    combineErr = gcsError(412, "precondition");
    cleanupErr = gcsError(403, "cleanup denied");
    await expect(bc.commitBlockList(ids)).rejects.toMatchObject({
      code: "ConditionNotMet",
      statusCode: 412,
    });
  });

  it("shares stagedBlocks across BlobClient forAuditActor clones", async () => {
    const combine = vi.fn().mockResolvedValue(undefined);
    const mockStorage = {
      bucket: () => ({
        file: (name: string) => ({
          name,
          save: vi.fn().mockResolvedValue(undefined),
          delete: vi.fn().mockResolvedValue(undefined),
        }),
        combine,
      }),
    } as unknown as Storage;

    const bc = new BlobServiceClient(mockStorage)
      .getContainerClient("ctr")
      .getBlobClient("shared-blocks.bin");

    await bc.stageBlock("blk-1", Buffer.from("hello-"));
    const actorWriter = bc.forAuditActor({ actor: "writer@corp.com" });
    await actorWriter.stageBlock("blk-2", Buffer.from("world"));

    await bc.forAuditActor({ actor: "committer@corp.com" }).commitBlockList(["blk-1", "blk-2"]);
    expect(combine).toHaveBeenCalledTimes(1);
    const [sources] = combine.mock.calls[0] as [Array<{ name: string }>, { name: string }];
    expect(sources.map((s) => s.name)).toEqual([
      `_bridge_staging/blocks/shared-blocks.bin/${Buffer.from("blk-1").toString("base64url")}`,
      `_bridge_staging/blocks/shared-blocks.bin/${Buffer.from("blk-2").toString("base64url")}`,
    ]);
  });
});
