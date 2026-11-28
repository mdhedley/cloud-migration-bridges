import { inspect } from "node:util";
import type { Storage } from "@google-cloud/storage";
import { describe, expect, it, vi } from "vitest";
import {
  AzureBlobError,
  BlobLeaseClient,
  BlobServiceClient,
  crc64NvmeAzureB64,
  signUserDelegationSasQuery,
} from "../src/index.js";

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
});
