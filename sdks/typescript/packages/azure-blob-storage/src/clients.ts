import { randomUUID } from "node:crypto";
import {
  type AuditActor,
  BridgeClient,
  type BridgeClientOptions,
} from "@cloud-migration-bridges/core";
import { type DownloadOptions, type Storage } from "@google-cloud/storage";
import { crc64NvmeAzureB64, md5B64 } from "./checksums.js";

const STAGING_PREFIX = "_bridge_staging/";
const MAX_COMPOSE = 32;

const TIER_TO_STORAGE_CLASS: Readonly<Record<string, string>> = {
  hot: "STANDARD",
  cool: "NEARLINE",
  cold: "COLDLINE",
  archive: "ARCHIVE",
};

export class AzureBlobError extends Error {
  readonly code: string;
  readonly statusCode: number;

  constructor(code: string, message: string, statusCode = 500) {
    super(`${code}: ${message}`);
    this.name = "AzureBlobError";
    this.code = code;
    this.statusCode = statusCode;
  }
}

function getHttpStatus(err: unknown): number | undefined {
  if (typeof err !== "object" || err === null) return undefined;
  if ("code" in err) {
    if (typeof err.code === "number") return err.code;
    if (typeof err.code === "string" && /^\d{3}$/.test(err.code)) return Number(err.code);
  }
  if ("statusCode" in err && typeof err.statusCode === "number") return err.statusCode;
  if ("status" in err && typeof err.status === "number") return err.status;
  if (
    "response" in err &&
    typeof err.response === "object" &&
    err.response !== null &&
    "status" in err.response &&
    typeof err.response.status === "number"
  ) {
    return err.response.status;
  }
  return undefined;
}

export function mapGcsError(err: unknown, container = "", blob = ""): Error {
  if (err instanceof AzureBlobError) return err;
  const status = getHttpStatus(err);
  const message = err instanceof Error ? err.message : String(err);
  switch (status) {
    case 404:
      return blob
        ? new AzureBlobError("BlobNotFound", `Blob '${blob}' not found.`, 404)
        : new AzureBlobError("ContainerNotFound", `Container '${container}' not found.`, 404);
    case 403:
      return new AzureBlobError("AuthorizationFailure", message, 403);
    case 409:
      return blob
        ? new AzureBlobError("BlobAlreadyExists", message, 409)
        : new AzureBlobError("ContainerAlreadyExists", message, 409);
    case 412:
      return new AzureBlobError("ConditionNotMet", message, 412);
    case 416:
      return new AzureBlobError("InvalidRange", message, 416);
    case 429:
    case 503:
      return new AzureBlobError("ServerBusy", message, 503);
    default:
      return err instanceof Error ? err : new Error(message);
  }
}

export class BlobServiceClient extends BridgeClient<Storage> {
  readonly opts: BridgeClientOptions;

  constructor(nativeClient: Storage, options: BridgeClientOptions = {}) {
    super(nativeClient, options);
    this.opts = { ...options, boundAuditActor: this.boundAuditActor };
  }

  protected override cloneWithActor(actor: Readonly<AuditActor>): this {
    return new BlobServiceClient(this.native, {
      ...this.opts,
      boundAuditActor: actor,
    }) as this;
  }

  getContainerClient(containerName: string): ContainerClient {
    return new ContainerClient(this.native, containerName, this.opts);
  }

  async listContainers(prefix?: string): Promise<string[]> {
    this.buildAuditHeaders({ srcOp: "blob.ListContainers" });
    try {
      const [buckets] = await this.native.getBuckets(prefix ? { prefix } : {});
      return buckets.map((b) => b.name);
    } catch (err: unknown) {
      throw mapGcsError(err);
    }
  }
}

export class ContainerClient extends BridgeClient<Storage> {
  readonly containerName: string;
  readonly opts: BridgeClientOptions;

  constructor(nativeClient: Storage, containerName: string, options: BridgeClientOptions = {}) {
    super(nativeClient, options);
    this.containerName = containerName;
    this.opts = { ...options, boundAuditActor: this.boundAuditActor };
  }

  protected override cloneWithActor(actor: Readonly<AuditActor>): this {
    return new ContainerClient(this.native, this.containerName, {
      ...this.opts,
      boundAuditActor: actor,
    }) as this;
  }

  getBlobClient(blobName: string): BlobClient {
    return new BlobClient(this.native, this.containerName, blobName, this.opts);
  }

  async listBlobs(prefix?: string): Promise<string[]> {
    this.buildAuditHeaders({ srcOp: "blob.ListBlobs", table: this.containerName });
    try {
      const [files] = await this.native.bucket(this.containerName).getFiles(prefix ? { prefix } : {});
      return files.map((f) => f.name).filter((n) => !n.startsWith(STAGING_PREFIX));
    } catch (err: unknown) {
      throw mapGcsError(err, this.containerName);
    }
  }

  async uploadBlob(
    blobName: string,
    data: Uint8Array,
    contentType = "application/octet-stream",
  ): Promise<{ etag: string; contentCrc64: string; contentMd5: string }> {
    return this.getBlobClient(blobName).uploadData(data, contentType);
  }

  async downloadBlob(
    blobName: string,
    options?: { offset?: number; length?: number },
  ): Promise<Buffer> {
    return this.getBlobClient(blobName).downloadToBuffer(options);
  }

  async deleteBlob(blobName: string): Promise<void> {
    await this.getBlobClient(blobName).deleteBlob();
  }
}

export class BlobLeaseClient {
  private leaseId: string;
  private active = false;

  constructor(leaseId?: string) {
    this.leaseId = leaseId ?? randomUUID();
  }

  get id(): string {
    return this.leaseId;
  }

  acquire(durationSeconds = 30): string {
    if (durationSeconds !== -1 && (durationSeconds < 15 || durationSeconds > 60)) {
      throw new AzureBlobError("InvalidHeaderValue", "lease duration must be -1 or 15..60", 400);
    }
    if (this.active) {
      throw new AzureBlobError("LeaseAlreadyPresent", "Lease already active", 409);
    }
    this.active = true;
    return this.leaseId;
  }

  renew(durationSeconds = 30): void {
    if (durationSeconds !== -1 && (durationSeconds < 15 || durationSeconds > 60)) {
      throw new AzureBlobError("InvalidHeaderValue", "lease duration must be -1 or 15..60", 400);
    }
    if (!this.active) {
      throw new AzureBlobError("LeaseNotPresentWithLeaseOperation", "No active lease", 409);
    }
  }

  change(proposedLeaseId: string): string {
    if (!this.active) {
      throw new AzureBlobError("LeaseNotPresentWithLeaseOperation", "No active lease", 409);
    }
    if (!proposedLeaseId.trim()) {
      throw new AzureBlobError("InvalidHeaderValue", "proposed lease ID must be non-empty", 400);
    }
    this.leaseId = proposedLeaseId;
    return this.leaseId;
  }

  release(): void {
    if (!this.active) {
      throw new AzureBlobError("LeaseNotPresentWithLeaseOperation", "No active lease", 409);
    }
    this.active = false;
  }
}

export class BlobClient extends BridgeClient<Storage> {
  readonly containerName: string;
  readonly blobName: string;
  readonly opts: BridgeClientOptions;
  private readonly stagedBlocks: Map<string, string>;

  constructor(
    nativeClient: Storage,
    containerName: string,
    blobName: string,
    options: BridgeClientOptions = {},
    stagedBlocks: Map<string, string> = new Map(),
  ) {
    super(nativeClient, options);
    this.containerName = containerName;
    this.blobName = blobName;
    this.opts = { ...options, boundAuditActor: this.boundAuditActor };
    this.stagedBlocks = stagedBlocks;
  }

  protected override cloneWithActor(actor: Readonly<AuditActor>): this {
    return new BlobClient(
      this.native,
      this.containerName,
      this.blobName,
      {
        ...this.opts,
        boundAuditActor: actor,
      },
      this.stagedBlocks,
    ) as this;
  }

  acquireLease(durationSeconds = 30, leaseId?: string): BlobLeaseClient {
    this.buildAuditHeaders({ srcOp: "blob.AcquireLease", table: this.containerName });
    const lease = new BlobLeaseClient(leaseId);
    lease.acquire(durationSeconds);
    return lease;
  }

  async uploadData(data: Uint8Array, contentType = "application/octet-stream"): Promise<{
    etag: string;
    contentCrc64: string;
    contentMd5: string;
  }> {
    const hdrs = this.buildAuditHeaders({ srcOp: "blob.PutBlob", table: this.containerName });
    const file = this.native.bucket(this.containerName).file(this.blobName);
    try {
      await file.save(Buffer.from(data), {
        contentType,
        metadata: { metadata: hdrs.gcsHeaders },
      });
    } catch (err: unknown) {
      throw mapGcsError(err, this.containerName, this.blobName);
    }
    return {
      etag: `"${file.metadata?.etag ?? "1"}"`,
      contentCrc64: crc64NvmeAzureB64(data),
      contentMd5: md5B64(data),
    };
  }

  async downloadToBuffer(options?: { offset?: number; length?: number }): Promise<Buffer> {
    this.buildAuditHeaders({ srcOp: "blob.GetBlob", table: this.containerName });
    const file = this.native.bucket(this.containerName).file(this.blobName);
    let dlOpts: DownloadOptions | undefined;
    if (options?.offset !== undefined || options?.length !== undefined) {
      const offset = options.offset ?? 0;
      if (!Number.isInteger(offset) || offset < 0) {
        throw new AzureBlobError("InvalidRange", "Offset must be a non-negative integer", 400);
      }
      if (options.length !== undefined) {
        if (!Number.isInteger(options.length) || options.length < 0) {
          throw new AzureBlobError("InvalidRange", "Length must be a non-negative integer", 400);
        }
        if (options.length === 0) {
          return Buffer.alloc(0);
        }
        dlOpts = { start: offset, end: offset + options.length - 1 };
      } else {
        dlOpts = { start: offset };
      }
    }
    try {
      const [buf] = dlOpts ? await file.download(dlOpts) : await file.download();
      return buf;
    } catch (err: unknown) {
      throw mapGcsError(err, this.containerName, this.blobName);
    }
  }

  async deleteBlob(): Promise<void> {
    this.buildAuditHeaders({ srcOp: "blob.DeleteBlob", table: this.containerName });
    try {
      await this.native.bucket(this.containerName).file(this.blobName).delete();
    } catch (err: unknown) {
      throw mapGcsError(err, this.containerName, this.blobName);
    }
  }

  async stageBlock(blockId: string, data: Uint8Array): Promise<string> {
    this.buildAuditHeaders({ srcOp: "blob.PutBlock", table: this.containerName });
    const safe = Buffer.from(blockId, "utf8").toString("base64url");
    const stagingName = `${STAGING_PREFIX}blocks/${this.blobName}/${safe}`;
    try {
      await this.native.bucket(this.containerName).file(stagingName).save(Buffer.from(data));
    } catch (err: unknown) {
      throw mapGcsError(err, this.containerName, this.blobName);
    }
    this.stagedBlocks.set(blockId, stagingName);
    return crc64NvmeAzureB64(data);
  }

  async commitBlockList(blockIds: readonly string[]): Promise<void> {
    this.buildAuditHeaders({ srcOp: "blob.PutBlockList", table: this.containerName });
    if (blockIds.length === 0) {
      await this.uploadData(new Uint8Array(0));
      return;
    }
    const bucket = this.native.bucket(this.containerName);
    let layer = blockIds.map((id) => {
      const name = this.stagedBlocks.get(id);
      if (!name) throw new AzureBlobError("InvalidBlockList", `Block ${id} not staged`, 400);
      return bucket.file(name);
    });
    const intermediates: ReturnType<typeof bucket.file>[] = [];
    let primaryErr: unknown;
    try {
      let level = 0;
      while (layer.length > MAX_COMPOSE) {
        const nextLayer: ReturnType<typeof bucket.file>[] = [];
        for (let i = 0; i < layer.length; i += MAX_COMPOSE) {
          const batch = layer.slice(i, i + MAX_COMPOSE);
          const tmp = bucket.file(`${STAGING_PREFIX}compose/${randomUUID()}-${level}-${i}`);
          await bucket.combine(batch, tmp);
          intermediates.push(tmp);
          nextLayer.push(tmp);
        }
        layer = nextLayer;
        level++;
      }
      await bucket.combine(layer, bucket.file(this.blobName));
    } catch (err: unknown) {
      primaryErr = mapGcsError(err, this.containerName, this.blobName);
      throw primaryErr;
    } finally {
      for (const tmp of intermediates) {
        try {
          await tmp.delete({ ignoreNotFound: true });
        } catch (cleanupErr: unknown) {
          const mapped = mapGcsError(cleanupErr, this.containerName, tmp.name);
          if (!(mapped instanceof AzureBlobError && mapped.code === "BlobNotFound") && primaryErr === undefined) {
            throw mapped;
          }
        }
      }
    }
  }

  uploadPages(data: Uint8Array, offset: number): void {
    if (offset < 0 || data.length === 0 || offset % 512 !== 0 || data.length % 512 !== 0) {
      throw new AzureBlobError("InvalidPageRange", "Page range must be 512-byte aligned", 400);
    }
    this.buildAuditHeaders({ srcOp: "blob.PutPage", table: this.containerName });
  }

  async setAccessTier(tier: string): Promise<void> {
    const storageClass = TIER_TO_STORAGE_CLASS[tier.trim().toLowerCase()];
    if (!storageClass) {
      throw new AzureBlobError("InvalidHeaderValue", `Unsupported tier '${tier}'`, 400);
    }
    this.buildAuditHeaders({ srcOp: "blob.SetBlobTier", table: this.containerName });
    try {
      await this.native.bucket(this.containerName).file(this.blobName).setStorageClass(storageClass);
    } catch (err: unknown) {
      throw mapGcsError(err, this.containerName, this.blobName);
    }
  }

  async setStandardBlobTier(tier: string): Promise<void> {
    await this.setAccessTier(tier);
  }
}
