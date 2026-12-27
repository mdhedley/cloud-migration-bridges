import { createHash, randomUUID } from "node:crypto";
import {
  type AuditActor,
  BridgeClient,
  type BridgeClientOptions,
} from "@cloud-migration-bridges/core";
import {
  type DownloadOptions,
  type GetFilesOptions,
  type GetFilesResponse,
  type Storage,
} from "@google-cloud/storage";
import { crc32B64, crc32cB64, crc64NvmeS3B64, sha256B64 } from "./checksums.js";

const STAGING_PREFIX = "_bridge_staging/";
const MAX_COMPOSE = 32;
const MIN_MPU_PART = 5 * 1024 * 1024;
const DIGITS_RE = /^[0-9]+$/;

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

export function mapGcsError(err: unknown, bucket = "", key = ""): Error {
  if (err instanceof S3ServiceException) return err;
  const status = getHttpStatus(err);
  const message = err instanceof Error ? err.message : String(err);
  switch (status) {
    case 404:
      return key
        ? new S3ServiceException("NoSuchKey", `The specified key '${key}' does not exist.`, 404)
        : new S3ServiceException("NoSuchBucket", `The specified bucket '${bucket}' does not exist.`, 404);
    case 403:
      return new S3ServiceException("AccessDenied", message, 403);
    case 412:
      return new S3ServiceException("PreconditionFailed", message, 412);
    case 416:
      return new S3ServiceException("InvalidRange", message, 416);
    case 429:
    case 503:
      return new S3ServiceException("SlowDown", message, 503);
    default:
      return err instanceof Error ? err : new Error(message);
  }
}

export function parseByteRange(rangeHeader: string): { start?: number; end?: number } {
  if (typeof rangeHeader !== "string") {
    throw new S3ServiceException("InvalidRange", "Range header must be a string", 416);
  }
  const trimmed = rangeHeader.trim();
  if (trimmed.slice(0, 6).toLowerCase() !== "bytes=") {
    throw new S3ServiceException("InvalidRange", `Unsupported Range header: ${rangeHeader}`, 416);
  }
  const spec = trimmed.slice(6).trim();
  const dashIdx = spec.indexOf("-");
  if (dashIdx < 0) {
    throw new S3ServiceException("InvalidRange", `Malformed Range header: ${rangeHeader}`, 416);
  }
  const startStr = spec.slice(0, dashIdx).trim();
  const endStr = spec.slice(dashIdx + 1).trim();
  if (!startStr && !endStr) {
    throw new S3ServiceException("InvalidRange", `Empty byte range: ${rangeHeader}`, 416);
  }
  if (startStr) {
    if (!DIGITS_RE.test(startStr)) {
      throw new S3ServiceException("InvalidRange", `Invalid Range start: ${rangeHeader}`, 416);
    }
    const start = Number(startStr);
    if (!Number.isSafeInteger(start)) {
      throw new S3ServiceException("InvalidRange", `Range start out of range: ${rangeHeader}`, 416);
    }
    if (endStr) {
      if (!DIGITS_RE.test(endStr)) {
        throw new S3ServiceException("InvalidRange", `Invalid Range end: ${rangeHeader}`, 416);
      }
      const end = Number(endStr);
      if (!Number.isSafeInteger(end)) {
        throw new S3ServiceException("InvalidRange", `Range end out of range: ${rangeHeader}`, 416);
      }
      if (start > end) {
        throw new S3ServiceException("InvalidRange", `Range start exceeds end: ${rangeHeader}`, 416);
      }
      return { start, end };
    }
    return { start };
  }
  if (!DIGITS_RE.test(endStr)) {
    throw new S3ServiceException("InvalidRange", `Invalid suffix Range: ${rangeHeader}`, 416);
  }
  const suffix = Number(endStr);
  if (!Number.isSafeInteger(suffix) || suffix <= 0) {
    throw new S3ServiceException("InvalidRange", `Invalid suffix Range length: ${rangeHeader}`, 416);
  }
  return { end: -suffix };
}

export interface UploadState {
  readonly bucket: string;
  readonly key: string;
  readonly parts: Map<number, { name: string; etag: string; size: number }>;
}

export class S3Client extends BridgeClient<Storage> {
  readonly opts: BridgeClientOptions;
  private readonly uploads: Map<string, UploadState>;

  constructor(
    nativeClient: Storage,
    options: BridgeClientOptions = {},
    uploads: Map<string, UploadState> = new Map(),
  ) {
    super(nativeClient, options);
    this.opts = { ...options, boundAuditActor: this.boundAuditActor };
    this.uploads = uploads;
  }

  protected override cloneWithActor(actor: Readonly<AuditActor>): this {
    return new S3Client(
      this.native,
      {
        ...this.opts,
        boundAuditActor: actor,
      },
      this.uploads,
    ) as this;
  }

  async putObject(params: {
    Bucket: string;
    Key: string;
    Body: Uint8Array;
    ContentType?: string;
    Metadata?: Record<string, string>;
    ChecksumAlgorithm?: "CRC32" | "CRC32C" | "CRC64NVME" | "SHA256";
  }): Promise<{
    ETag: string;
    ServerSideEncryption: string;
    ChecksumType: "FULL_OBJECT";
    ChecksumCRC32?: string;
    ChecksumCRC32C?: string;
    ChecksumCRC64NVME?: string;
    ChecksumSHA256?: string;
  }> {
    const hdrs = this.buildAuditHeaders({ srcOp: "s3.PutObject", table: params.Bucket });
    try {
      await this.native.bucket(params.Bucket).file(params.Key).save(Buffer.from(params.Body), {
        contentType: params.ContentType ?? "binary/octet-stream",
        metadata: { metadata: { ...(params.Metadata ?? {}), ...hdrs.gcsHeaders } },
      });
    } catch (err: unknown) {
      throw mapGcsError(err, params.Bucket, params.Key);
    }
    const etag = `"${createHash("md5").update(params.Body).digest("hex")}"`;
    const out: {
      ETag: string;
      ServerSideEncryption: string;
      ChecksumType: "FULL_OBJECT";
      ChecksumCRC32?: string;
      ChecksumCRC32C?: string;
      ChecksumCRC64NVME?: string;
      ChecksumSHA256?: string;
    } = { ETag: etag, ServerSideEncryption: "AES256", ChecksumType: "FULL_OBJECT" };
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

  async getObject(params: {
    Bucket: string;
    Key: string;
    Range?: string;
  }): Promise<{
    Body: Buffer;
    ContentLength: number;
    ETag: string;
    ChecksumCRC32: string;
    ServerSideEncryption: string;
  }> {
    this.buildAuditHeaders({ srcOp: "s3.GetObject", table: params.Bucket });
    const dlOpts: DownloadOptions | undefined =
      params.Range !== undefined ? parseByteRange(params.Range) : undefined;
    let data: Buffer;
    try {
      const file = this.native.bucket(params.Bucket).file(params.Key);
      const [buf] = dlOpts ? await file.download(dlOpts) : await file.download();
      data = buf;
    } catch (err: unknown) {
      throw mapGcsError(err, params.Bucket, params.Key);
    }
    return {
      Body: data,
      ContentLength: data.length,
      ETag: `"${createHash("md5").update(data).digest("hex")}"`,
      ChecksumCRC32: crc32B64(data),
      ServerSideEncryption: "AES256",
    };
  }

  async deleteObject(params: {
    Bucket: string;
    Key: string;
  }): Promise<{ ResponseMetadata: { HTTPStatusCode: number } }> {
    this.buildAuditHeaders({ srcOp: "s3.DeleteObject", table: params.Bucket });
    try {
      await this.native.bucket(params.Bucket).file(params.Key).delete();
    } catch (err: unknown) {
      const mapped = mapGcsError(err, params.Bucket, params.Key);
      if (!(mapped instanceof S3ServiceException && mapped.code === "NoSuchKey")) {
        throw mapped;
      }
    }
    return { ResponseMetadata: { HTTPStatusCode: 204 } };
  }

  async deleteObjects(params: {
    Bucket: string;
    Delete: { Objects: ReadonlyArray<{ Key: string }>; Quiet?: boolean };
  }): Promise<{
    Deleted: Array<{ Key: string }>;
    Errors: Array<{ Key: string; Code: string; Message: string }>;
  }> {
    this.buildAuditHeaders({ srcOp: "s3.DeleteObjects", table: params.Bucket });
    const quiet = Boolean(params.Delete.Quiet);
    const deleted: Array<{ Key: string }> = [];
    const errors: Array<{ Key: string; Code: string; Message: string }> = [];
    const bucket = this.native.bucket(params.Bucket);
    for (const obj of params.Delete.Objects) {
      try {
        await bucket.file(obj.Key).delete();
        if (!quiet) {
          deleted.push({ Key: obj.Key });
        }
      } catch (err: unknown) {
        const mapped = mapGcsError(err, params.Bucket, obj.Key);
        if (mapped instanceof S3ServiceException && mapped.code === "NoSuchKey") {
          if (!quiet) {
            deleted.push({ Key: obj.Key });
          }
        } else {
          errors.push({
            Key: obj.Key,
            Code: mapped instanceof S3ServiceException ? mapped.code : "InternalError",
            Message: mapped.message,
          });
        }
      }
    }
    return { Deleted: deleted, Errors: errors };
  }

  async listObjectsV2(params: {
    Bucket: string;
    Prefix?: string;
    Delimiter?: string;
    MaxKeys?: number;
  }): Promise<{
    Name: string;
    KeyCount: number;
    Contents: Array<{ Key: string; Size: number; ETag: string }>;
    IsTruncated: boolean;
  }> {
    this.buildAuditHeaders({ srcOp: "s3.ListObjectsV2", table: params.Bucket });
    const maxKeys = params.MaxKeys ?? 1000;
    if (maxKeys <= 0) {
      return { Name: params.Bucket, KeyCount: 0, Contents: [], IsTruncated: false };
    }
    const contents: Array<{ Key: string; Size: number; ETag: string }> = [];
    const seenTokens = new Set<string>();
    const bucket = this.native.bucket(params.Bucket);
    let pageToken: string | undefined;
    let isTruncated = false;

    try {
      while (contents.length < maxKeys) {
        const remaining = maxKeys - contents.length;
        const query: GetFilesOptions = { maxResults: remaining, autoPaginate: false };
        if (params.Prefix) query.prefix = params.Prefix;
        if (params.Delimiter) query.delimiter = params.Delimiter;
        if (pageToken) query.pageToken = pageToken;

        const response = (await bucket.getFiles(query)) as
          | [GetFilesResponse[0]]
          | [GetFilesResponse[0], GetFilesResponse[1] | null | undefined]
          | GetFilesResponse;
        const files = response[0] ?? [];
        const nextQuery = response[1];

        let hasOverflowNonStaging = false;
        for (const f of files) {
          if (!f.name || f.name.startsWith(STAGING_PREFIX)) {
            continue;
          }
          if (contents.length < maxKeys) {
            contents.push({
              Key: f.name,
              Size: Number(f.metadata?.size ?? 0),
              ETag: `"${String(f.metadata?.etag ?? "1")}"`,
            });
          } else {
            hasOverflowNonStaging = true;
            break;
          }
        }

        const nextToken =
          nextQuery &&
          typeof nextQuery === "object" &&
          "pageToken" in nextQuery &&
          typeof nextQuery.pageToken === "string" &&
          nextQuery.pageToken.length > 0
            ? nextQuery.pageToken
            : undefined;

        if (hasOverflowNonStaging) {
          isTruncated = true;
          break;
        }
        if (!nextToken || seenTokens.has(nextToken)) {
          isTruncated = false;
          break;
        }
        if (contents.length >= maxKeys) {
          isTruncated = true;
          break;
        }

        seenTokens.add(nextToken);
        pageToken = nextToken;
      }
    } catch (err: unknown) {
      throw mapGcsError(err, params.Bucket);
    }

    return {
      Name: params.Bucket,
      KeyCount: contents.length,
      Contents: contents,
      IsTruncated: isTruncated,
    };
  }

  async getBucketTagging(params: { Bucket: string }): Promise<{ TagSet: Array<{ Key: string; Value: string }> }> {
    this.buildAuditHeaders({ srcOp: "s3.GetBucketTagging", table: params.Bucket });
    try {
      const [meta] = await this.native.bucket(params.Bucket).getMetadata();
      const rawLabels = meta.labels ?? {};
      const tagSet = Object.entries(rawLabels)
        .filter((entry): entry is [string, string] => typeof entry[1] === "string")
        .sort(([a], [b]) => a.localeCompare(b))
        .map(([Key, Value]) => ({ Key, Value }));
      return { TagSet: tagSet };
    } catch (err: unknown) {
      throw mapGcsError(err, params.Bucket);
    }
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
    try {
      await this.native.bucket(params.Bucket).file(stagingName).save(Buffer.from(params.Body));
    } catch (err: unknown) {
      throw mapGcsError(err, params.Bucket, params.Key);
    }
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
    const intermediates: ReturnType<typeof bucket.file>[] = [];
    let primaryErr: unknown;
    try {
      let level = 0;
      while (layer.length > MAX_COMPOSE) {
        const next: ReturnType<typeof bucket.file>[] = [];
        for (let i = 0; i < layer.length; i += MAX_COMPOSE) {
          const tmp = bucket.file(`${STAGING_PREFIX}compose/${randomUUID()}-${level}-${i}`);
          await bucket.combine(layer.slice(i, i + MAX_COMPOSE), tmp);
          intermediates.push(tmp);
          next.push(tmp);
        }
        layer = next;
        level++;
      }
      await bucket.combine(layer, bucket.file(params.Key));
    } catch (err: unknown) {
      primaryErr = mapGcsError(err, params.Bucket, params.Key);
      throw primaryErr;
    } finally {
      for (const tmp of intermediates) {
        try {
          await tmp.delete({ ignoreNotFound: true });
        } catch (cleanupErr: unknown) {
          const mapped = mapGcsError(cleanupErr, params.Bucket, tmp.name);
          if (!(mapped instanceof S3ServiceException && mapped.code === "NoSuchKey") && primaryErr === undefined) {
            throw mapped;
          }
        }
      }
    }
    this.uploads.delete(params.UploadId);
    return { Bucket: params.Bucket, Key: params.Key, ETag: `"${randomUUID()}-${ordered.length}"` };
  }
}
