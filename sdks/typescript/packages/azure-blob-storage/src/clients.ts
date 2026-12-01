import { randomUUID } from "node:crypto";
import {
  type AuditActor,
  BridgeClient,
  type BridgeClientOptions,
} from "@cloud-migration-bridges/core";
import { type Storage } from "@google-cloud/storage";
import { crc64NvmeAzureB64, md5B64 } from "./checksums.js";

const STAGING_PREFIX = "_bridge_staging/";
const MAX_COMPOSE = 32;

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
    const [buckets] = await this.native.getBuckets(prefix ? { prefix } : {});
    return buckets.map((b) => b.name);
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
    const [files] = await this.native.bucket(this.containerName).getFiles(prefix ? { prefix } : {});
    return files.map((f) => f.name).filter((n) => !n.startsWith(STAGING_PREFIX));
  }
}

export class BlobLeaseClient {
  private leaseId: string;
  private active = false;

  constructor(leaseId?: string) {
    this.leaseId = leaseId ?? randomUUID();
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
  private readonly stagedBlocks = new Map<string, string>();

  constructor(
    nativeClient: Storage,
    containerName: string,
    blobName: string,
    options: BridgeClientOptions = {},
  ) {
    super(nativeClient, options);
    this.containerName = containerName;
    this.blobName = blobName;
    this.opts = { ...options, boundAuditActor: this.boundAuditActor };
  }

  protected override cloneWithActor(actor: Readonly<AuditActor>): this {
    return new BlobClient(this.native, this.containerName, this.blobName, {
      ...this.opts,
      boundAuditActor: actor,
    }) as this;
  }

  async uploadData(data: Uint8Array, contentType = "application/octet-stream"): Promise<{
    etag: string;
    contentCrc64: string;
    contentMd5: string;
  }> {
    const hdrs = this.buildAuditHeaders({ srcOp: "blob.PutBlob", table: this.containerName });
    const file = this.native.bucket(this.containerName).file(this.blobName);
    await file.save(Buffer.from(data), {
      contentType,
      metadata: { metadata: hdrs.gcsHeaders },
    });
    return {
      etag: `"${file.metadata?.etag ?? "1"}"`,
      contentCrc64: crc64NvmeAzureB64(data),
      contentMd5: md5B64(data),
    };
  }

  async downloadToBuffer(): Promise<Buffer> {
    this.buildAuditHeaders({ srcOp: "blob.GetBlob", table: this.containerName });
    const [buf] = await this.native.bucket(this.containerName).file(this.blobName).download();
    return buf;
  }

  async stageBlock(blockId: string, data: Uint8Array): Promise<string> {
    this.buildAuditHeaders({ srcOp: "blob.PutBlock", table: this.containerName });
    const safe = Buffer.from(blockId, "utf8").toString("base64url");
    const stagingName = `${STAGING_PREFIX}blocks/${this.blobName}/${safe}`;
    await this.native.bucket(this.containerName).file(stagingName).save(Buffer.from(data));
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
    } finally {
      for (const tmp of intermediates) {
        await tmp.delete({ ignoreNotFound: true }).catch(() => undefined);
      }
    }
  }

  uploadPages(data: Uint8Array, offset: number): void {
    if (offset < 0 || data.length === 0 || offset % 512 !== 0 || data.length % 512 !== 0) {
      throw new AzureBlobError("InvalidPageRange", "Page range must be 512-byte aligned", 400);
    }
    this.buildAuditHeaders({ srcOp: "blob.PutPage", table: this.containerName });
  }
}
