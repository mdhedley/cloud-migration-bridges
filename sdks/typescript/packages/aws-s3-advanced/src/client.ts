import { createHash, randomUUID } from "node:crypto";
import {
  type AuditActor,
  BridgeClient,
  type BridgeClientOptions,
} from "@cloud-migration-bridges/core";
import { type Storage } from "@google-cloud/storage";
import { crc32B64, crc32cB64, crc64NvmeS3B64, sha256B64 } from "./checksums.js";

const STAGING_PREFIX = "_bridge_staging/";
const MAX_COMPOSE = 32;
const MIN_MPU_PART = 5 * 1024 * 1024;

export class S3ServiceException extends Error {
  readonly code: string;
  readonly statusCode: number;

  constructor(code: string, message: string, statusCode = 400) {
    super(`${code}: ${message}`);
    this.name = "S3ServiceException";
    this.code = code;
    this.statusCode = statusCode;
  }
}

interface UploadState {
  readonly bucket: string;
  readonly key: string;
  readonly parts: Map<number, { name: string; etag: string; size: number }>;
}

export class S3Client extends BridgeClient<Storage> {
  readonly opts: BridgeClientOptions;
  private readonly uploads = new Map<string, UploadState>();

  constructor(nativeClient: Storage, options: BridgeClientOptions = {}) {
    super(nativeClient, options);
    this.opts = { ...options, boundAuditActor: this.boundAuditActor };
  }

  protected override cloneWithActor(actor: Readonly<AuditActor>): this {
    return new S3Client(this.native, {
      ...this.opts,
      boundAuditActor: actor,
    }) as this;
  }

  async putObject(params: {
    Bucket: string;
    Key: string;
    Body: Uint8Array;
    ContentType?: string;
    ChecksumAlgorithm?: "CRC32" | "CRC32C" | "CRC64NVME" | "SHA256";
  }): Promise<{ ETag: string; ServerSideEncryption: string; ChecksumCRC32?: string; ChecksumCRC32C?: string; ChecksumCRC64NVME?: string; ChecksumSHA256?: string }> {
    const hdrs = this.buildAuditHeaders({ srcOp: "s3.PutObject", table: params.Bucket });
    await this.native.bucket(params.Bucket).file(params.Key).save(Buffer.from(params.Body), {
      contentType: params.ContentType ?? "binary/octet-stream",
      metadata: { metadata: hdrs.gcsHeaders },
    });
    const etag = `"${createHash("md5").update(params.Body).digest("hex")}"`;
    const out: {
      ETag: string;
      ServerSideEncryption: string;
      ChecksumCRC32?: string;
      ChecksumCRC32C?: string;
      ChecksumCRC64NVME?: string;
      ChecksumSHA256?: string;
    } = { ETag: etag, ServerSideEncryption: "AES256" };
    switch (params.ChecksumAlgorithm ?? "CRC32") {
      case "CRC32":
        out.ChecksumCRC32 = crc32B64(params.Body);
        break;
      case "CRC32C":
        out.ChecksumCRC32C = crc32cB64(params.Body);
        break;
      case "CRC64NVME":
        out.ChecksumCRC64NVME = crc64NvmeS3B64(params.Body);
        break;
      case "SHA256":
        out.ChecksumSHA256 = sha256B64(params.Body);
        break;
    }
    return out;
  }

  async getBucketTagging(params: { Bucket: string }): Promise<{ TagSet: Array<{ Key: string; Value: string }> }> {
    this.buildAuditHeaders({ srcOp: "s3.GetBucketTagging", table: params.Bucket });
    const [meta] = await this.native.bucket(params.Bucket).getMetadata();
    const labels = (meta.labels ?? {}) as Record<string, string>;
    const tagSet = Object.entries(labels)
      .sort(([a], [b]) => a.localeCompare(b))
      .map(([Key, Value]) => ({ Key, Value }));
    return { TagSet: tagSet };
  }

  createMultipartUpload(params: { Bucket: string; Key: string }): { UploadId: string } {
    this.buildAuditHeaders({ srcOp: "s3.CreateMultipartUpload", table: params.Bucket });
    const id = randomUUID();
    this.uploads.set(id, { bucket: params.Bucket, key: params.Key, parts: new Map() });
    return { UploadId: id };
  }

  async uploadPart(params: {
    Bucket: string;
    Key: string;
    UploadId: string;
    PartNumber: number;
    Body: Uint8Array;
  }): Promise<{ ETag: string }> {
    const up = this.uploads.get(params.UploadId);
    if (!up || up.bucket !== params.Bucket || up.key !== params.Key) {
      throw new S3ServiceException("NoSuchUpload", "Multipart upload not found", 404);
    }
    const stagingName = `${STAGING_PREFIX}mpu/${params.UploadId}/part-${String(params.PartNumber).padStart(5, "0")}`;
    await this.native.bucket(params.Bucket).file(stagingName).save(Buffer.from(params.Body));
    const etag = `"${createHash("md5").update(params.Body).digest("hex")}"`;
    up.parts.set(params.PartNumber, { name: stagingName, etag, size: params.Body.length });
    return { ETag: etag };
  }

  async completeMultipartUpload(params: {
    Bucket: string;
    Key: string;
    UploadId: string;
    MultipartUpload: { Parts: Array<{ PartNumber: number; ETag: string }> };
  }): Promise<{ Bucket: string; Key: string; ETag: string }> {
    const up = this.uploads.get(params.UploadId);
    if (!up || up.bucket !== params.Bucket || up.key !== params.Key) {
      throw new S3ServiceException("NoSuchUpload", "Multipart upload not found", 404);
    }
    const parts = params.MultipartUpload.Parts;
    if (parts.length === 0) throw new S3ServiceException("MalformedXML", "Parts required", 400);
    let prev = 0;
    const ordered: Array<{ name: string; etag: string; size: number }> = [];
    for (const p of parts) {
      if (p.PartNumber <= prev) {
        throw new S3ServiceException("InvalidPartOrder", "Parts must be strictly ascending", 400);
      }
      prev = p.PartNumber;
      const staged = up.parts.get(p.PartNumber);
      if (!staged || staged.etag.replaceAll('"', "") !== p.ETag.replaceAll('"', "")) {
        throw new S3ServiceException("InvalidPart", "Invalid part or ETag mismatch", 400);
      }
      ordered.push(staged);
    }
    for (let i = 0; i < ordered.length - 1; i++) {
      if (ordered[i]!.size < MIN_MPU_PART) {
        throw new S3ServiceException("EntityTooSmall", "Non-final part must be >= 5 MiB", 400);
      }
    }
    const bucket = this.native.bucket(params.Bucket);
    let layer = ordered.map((o) => bucket.file(o.name));
    while (layer.length > MAX_COMPOSE) {
      const next: ReturnType<typeof bucket.file>[] = [];
      for (let i = 0; i < layer.length; i += MAX_COMPOSE) {
        const tmp = bucket.file(`${STAGING_PREFIX}compose/${randomUUID()}`);
        await bucket.combine(layer.slice(i, i + MAX_COMPOSE), tmp);
        next.push(tmp);
      }
      layer = next;
    }
    await bucket.combine(layer, bucket.file(params.Key));
    this.uploads.delete(params.UploadId);
    return { Bucket: params.Bucket, Key: params.Key, ETag: `"${randomUUID()}-${ordered.length}"` };
  }
}
