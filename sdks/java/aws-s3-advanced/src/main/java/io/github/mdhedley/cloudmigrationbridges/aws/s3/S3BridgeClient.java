package io.github.mdhedley.cloudmigrationbridges.aws.s3;

import com.google.api.gax.paging.Page;
import com.google.cloud.NoCredentials;
import com.google.cloud.ReadChannel;
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Bucket;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageException;
import com.google.cloud.storage.StorageOptions;
import io.github.mdhedley.cloudmigrationbridges.core.AuditActor;
import io.github.mdhedley.cloudmigrationbridges.core.AuditHeaderOptions;
import io.github.mdhedley.cloudmigrationbridges.core.AuditHeaders;
import io.github.mdhedley.cloudmigrationbridges.core.BridgeClient;
import io.github.mdhedley.cloudmigrationbridges.core.SchemaMode;
import java.io.IOException;
import java.nio.channels.Channels;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.regex.Pattern;

/** Stage 2 AWS S3 Advanced client backed by Cloud Storage. */
public final class S3BridgeClient extends BridgeClient<Storage> implements AutoCloseable {
    public static final long MIN_MPU_PART_BYTES = 5L * 1024L * 1024L;
    public static final int MAX_COMPOSE_SOURCES = 32;
    private static final String STAGING_PREFIX = "_bridge_staging/";
    private static final Pattern DIGITS_PATTERN = Pattern.compile("^[0-9]+$");
    private static final Logger LOGGER = Logger.getLogger(S3BridgeClient.class.getName());

    private final boolean ownsClient;
    private final ConcurrentMap<String, UploadState> uploads;

    public record CompletedPart(int partNumber, String etag, long size) {}

    public record GetObjectResult(
            byte[] body,
            long contentLength,
            String etag,
            String checksumCrc32,
            String serverSideEncryption) {}

    public record DeleteObjectResult(int statusCode) {}

    public record DeleteError(String key, String code, String message) {}

    public record DeleteObjectsResult(List<String> deleted, List<DeleteError> errors) {}

    public record S3ObjectSummary(String key, long size, String etag) {}

    public record ListObjectsV2Result(
            String name,
            int keyCount,
            List<S3ObjectSummary> contents,
            List<String> commonPrefixes,
            boolean isTruncated) {}

    public record CreateMultipartUploadResult(String bucket, String key, String uploadId) {}

    public record UploadPartResult(String etag) {}

    public record CompleteMultipartUploadResult(String bucket, String key, String etag) {}

    private record StagedPart(String stagingName, String etag, long size) {}

    private record UploadState(String bucket, String key, ConcurrentMap<Integer, StagedPart> parts) {}

    private record ByteRangeSpec(Long start, Long end, boolean isSuffix, long suffixLength) {}

    private S3BridgeClient(
            Storage nativeClient,
            boolean ownsClient,
            SchemaMode schemaMode,
            AuditActor actor,
            ConcurrentMap<String, UploadState> uploads) {
        super(nativeClient, schemaMode, actor);
        this.ownsClient = ownsClient;
        this.uploads = uploads;
    }

    public static Builder builder() {
        return new Builder();
    }

    @Override
    public S3BridgeClient forAuditActor(AuditActor actor) {
        Objects.requireNonNull(actor, "actor must not be null");
        return new S3BridgeClient(nativeClient(), false, schemaMode(), actor, uploads);
    }

    public Map<String, String> putObject(String bucket, String key, byte[] body, String contentType) {
        return putObject(bucket, key, body, contentType, null, null);
    }

    public Map<String, String> putObject(
            String bucket,
            String key,
            byte[] body,
            String contentType,
            Map<String, String> metadata,
            String checksumAlgorithm) {
        byte[] payload = body == null ? new byte[0] : body;
        AuditHeaders hdrs = buildAuditHeaders(
                AuditHeaderOptions.builder().srcOp("s3.PutObject").table(bucket).build());
        Map<String, String> mergedMeta = new HashMap<>();
        if (metadata != null) {
            mergedMeta.putAll(metadata);
        }
        mergedMeta.putAll(hdrs.gcsHeaders());
        BlobInfo info = BlobInfo.newBuilder(BlobId.of(bucket, key))
                .setContentType(contentType == null ? "binary/octet-stream" : contentType)
                .setMetadata(mergedMeta)
                .build();
        try {
            nativeClient().create(info, payload);
        } catch (StorageException ex) {
            throw S3BridgeException.mapStorageException(ex, bucket, key);
        }

        Map<String, String> resp = new LinkedHashMap<>();
        resp.put("ETag", quotedMd5(payload));
        resp.put("ServerSideEncryption", "AES256");
        resp.put("ChecksumType", "FULL_OBJECT");
        if (checksumAlgorithm == null || checksumAlgorithm.isBlank()) {
            resp.put("ChecksumCRC32", S3BridgeChecksums.crc32Base64(payload));
            resp.put("ChecksumCRC32C", S3BridgeChecksums.crc32cBase64(payload));
            resp.put("ChecksumCRC64NVME", S3BridgeChecksums.crc64NvmeS3Base64(payload));
        } else {
            String alg = checksumAlgorithm.trim().toUpperCase(Locale.ROOT);
            switch (alg) {
                case "CRC32" -> resp.put("ChecksumCRC32", S3BridgeChecksums.crc32Base64(payload));
                case "CRC32C" -> resp.put("ChecksumCRC32C", S3BridgeChecksums.crc32cBase64(payload));
                case "CRC64NVME" -> resp.put("ChecksumCRC64NVME", S3BridgeChecksums.crc64NvmeS3Base64(payload));
                case "SHA256" -> resp.put("ChecksumSHA256", sha256Base64(payload));
                default -> throw new S3BridgeException(
                        "InvalidArgument", "Unsupported checksum algorithm: " + checksumAlgorithm, 400);
            }
        }
        return Collections.unmodifiableMap(resp);
    }

    public GetObjectResult getObject(String bucket, String key) {
        return getObject(bucket, key, null);
    }

    public GetObjectResult getObject(String bucket, String key, String range) {
        buildAuditHeaders(AuditHeaderOptions.builder().srcOp("s3.GetObject").table(bucket).build());
        ByteRangeSpec spec = range != null ? parseByteRange(range) : null;
        byte[] data;
        try {
            if (spec == null) {
                data = nativeClient().readAllBytes(BlobId.of(bucket, key));
                if (data == null) {
                    throw new S3BridgeException("NoSuchKey", "The specified key does not exist: " + key, 404);
                }
            } else {
                Blob meta = nativeClient().get(BlobId.of(bucket, key));
                if (meta == null) {
                    throw new S3BridgeException("NoSuchKey", "The specified key does not exist: " + key, 404);
                }
                long size = meta.getSize() != null ? meta.getSize() : 0L;
                if (spec.isSuffix()) {
                    if (size <= 0L) {
                        throw new S3BridgeException("InvalidRange", "Requested range not satisfiable", 416);
                    }
                    long start = Math.max(0L, size - spec.suffixLength());
                    try (ReadChannel ch = nativeClient().reader(BlobId.of(bucket, key))) {
                        ch.seek(start);
                        ch.limit(size);
                        data = Channels.newInputStream(ch).readAllBytes();
                    }
                } else {
                    if (size <= 0L || spec.start() >= size) {
                        throw new S3BridgeException("InvalidRange", "Requested range not satisfiable", 416);
                    }
                    try (ReadChannel ch = nativeClient().reader(BlobId.of(bucket, key))) {
                        ch.seek(spec.start());
                        if (spec.end() != null) {
                            long requestedEndExclusive =
                                    spec.end() == Long.MAX_VALUE ? Long.MAX_VALUE : spec.end() + 1L;
                            ch.limit(Math.min(size, requestedEndExclusive));
                        } else {
                            ch.limit(size);
                        }
                        data = Channels.newInputStream(ch).readAllBytes();
                    }
                }
            }
        } catch (StorageException ex) {
            throw S3BridgeException.mapStorageException(ex, bucket, key);
        } catch (IOException ex) {
            StorageException se = unwrapStorageException(ex);
            if (se != null) {
                throw S3BridgeException.mapStorageException(se, bucket, key);
            }
            throw new S3BridgeException("InternalError", "Failed to read object bytes: " + ex.getMessage(), 500, ex);
        }
        return new GetObjectResult(
                data,
                data.length,
                quotedMd5(data),
                S3BridgeChecksums.crc32Base64(data),
                "AES256");
    }

    public DeleteObjectResult deleteObject(String bucket, String key) {
        buildAuditHeaders(AuditHeaderOptions.builder().srcOp("s3.DeleteObject").table(bucket).build());
        try {
            boolean existed = nativeClient().delete(BlobId.of(bucket, key));
            if (!existed) {
                LOGGER.log(Level.FINE, "Object already absent during deleteObject: {0}/{1}", new Object[]{bucket, key});
            }
        } catch (StorageException ex) {
            if (ex.getCode() == 404) {
                LOGGER.log(Level.FINE, "Object not found (idempotent 204) during deleteObject: {0}/{1}",
                        new Object[]{bucket, key});
                return new DeleteObjectResult(204);
            }
            throw S3BridgeException.mapStorageException(ex, bucket, key);
        }
        return new DeleteObjectResult(204);
    }

    public DeleteObjectsResult deleteObjects(String bucket, List<String> keys) {
        return deleteObjects(bucket, keys, false);
    }

    public DeleteObjectsResult deleteObjects(String bucket, List<String> keys, boolean quiet) {
        buildAuditHeaders(AuditHeaderOptions.builder().srcOp("s3.DeleteObjects").table(bucket).build());
        List<String> deleted = new ArrayList<>();
        List<DeleteError> errors = new ArrayList<>();
        List<String> targetKeys = keys == null ? List.of() : keys;
        for (String key : targetKeys) {
            try {
                nativeClient().delete(BlobId.of(bucket, key));
                if (!quiet) {
                    deleted.add(key);
                }
            } catch (StorageException ex) {
                if (ex.getCode() == 404) {
                    if (!quiet) {
                        deleted.add(key);
                    }
                } else {
                    S3BridgeException mapped = S3BridgeException.mapStorageException(ex, bucket, key);
                    errors.add(new DeleteError(key, mapped.code(), mapped.getMessage()));
                }
            }
        }
        return new DeleteObjectsResult(
                Collections.unmodifiableList(deleted),
                Collections.unmodifiableList(errors));
    }

    public ListObjectsV2Result listObjectsV2(String bucket) {
        return listObjectsV2(bucket, null, null, 1000);
    }

    public ListObjectsV2Result listObjectsV2(String bucket, String prefix, String delimiter, int maxKeys) {
        buildAuditHeaders(AuditHeaderOptions.builder().srcOp("s3.ListObjectsV2").table(bucket).build());
        List<Storage.BlobListOption> options = new ArrayList<>();
        if (prefix != null && !prefix.isEmpty()) {
            options.add(Storage.BlobListOption.prefix(prefix));
        }
        if (delimiter != null && !delimiter.isEmpty()) {
            options.add(Storage.BlobListOption.delimiter(delimiter));
        }
        if (maxKeys > 0) {
            options.add(Storage.BlobListOption.pageSize(maxKeys));
        }
        Page<Blob> page;
        try {
            page = nativeClient().list(bucket, options.toArray(new Storage.BlobListOption[0]));
        } catch (StorageException ex) {
            throw S3BridgeException.mapStorageException(ex, bucket, null);
        }

        List<S3ObjectSummary> contents = new ArrayList<>();
        List<String> commonPrefixes = new ArrayList<>();
        boolean truncated = false;
        if (page != null) {
            for (Blob b : page.iterateAll()) {
                String name = b.getName();
                if (name == null || name.startsWith(STAGING_PREFIX)) {
                    continue;
                }
                if (maxKeys > 0 && (contents.size() + commonPrefixes.size()) >= maxKeys) {
                    truncated = true;
                    break;
                }
                if (b.isDirectory()) {
                    commonPrefixes.add(name);
                } else {
                    long size = b.getSize() != null ? b.getSize() : 0L;
                    String etag = formatEtag(b.getEtag());
                    contents.add(new S3ObjectSummary(name, size, etag));
                }
            }
        }
        return new ListObjectsV2Result(
                bucket,
                contents.size(),
                Collections.unmodifiableList(contents),
                Collections.unmodifiableList(commonPrefixes),
                truncated);
    }

    public Map<String, String> getBucketTagging(String bucketName) {
        buildAuditHeaders(AuditHeaderOptions.builder().srcOp("s3.GetBucketTagging").table(bucketName).build());
        final Bucket b;
        try {
            b = nativeClient().get(bucketName);
        } catch (StorageException ex) {
            throw S3BridgeException.mapStorageException(ex, bucketName, null);
        }
        if (b == null) {
            throw new S3BridgeException("NoSuchBucket", "The specified bucket does not exist: " + bucketName, 404);
        }
        if (b.getLabels() == null || b.getLabels().isEmpty()) {
            return Map.of();
        }
        return Collections.unmodifiableMap(new TreeMap<>(b.getLabels()));
    }

    public void validateMultipartParts(List<CompletedPart> parts) {
        if (parts == null || parts.isEmpty()) {
            throw new IllegalArgumentException("MalformedXML: empty parts");
        }
        int prev = 0;
        for (CompletedPart p : parts) {
            if (p.partNumber() <= prev) {
                throw new IllegalArgumentException("InvalidPartOrder: parts must be strictly ascending");
            }
            prev = p.partNumber();
        }
        for (int i = 0; i < parts.size() - 1; i++) {
            if (parts.get(i).size() < MIN_MPU_PART_BYTES) {
                throw new IllegalArgumentException("EntityTooSmall: non-final part smaller than 5 MiB");
            }
        }
    }

    public CreateMultipartUploadResult createMultipartUpload(String bucket, String key) {
        buildAuditHeaders(AuditHeaderOptions.builder().srcOp("s3.CreateMultipartUpload").table(bucket).build());
        String uploadId = UUID.randomUUID().toString().replace("-", "");
        uploads.put(uploadId, new UploadState(bucket, key, new ConcurrentHashMap<>()));
        return new CreateMultipartUploadResult(bucket, key, uploadId);
    }

    public UploadPartResult uploadPart(
            String bucket, String key, String uploadId, int partNumber, byte[] body) {
        UploadState state = requireUpload(bucket, key, uploadId);
        if (partNumber < 1) {
            throw new S3BridgeException("InvalidArgument", "partNumber must be >= 1", 400);
        }
        byte[] payload = body == null ? new byte[0] : body;
        AuditHeaders hdrs = buildAuditHeaders(
                AuditHeaderOptions.builder().srcOp("s3.UploadPart").table(bucket).build());
        String stagingName = String.format(Locale.ROOT, "%smpu/%s/part-%05d", STAGING_PREFIX, uploadId, partNumber);
        BlobInfo info = BlobInfo.newBuilder(BlobId.of(bucket, stagingName))
                .setContentType("application/octet-stream")
                .setMetadata(new HashMap<>(hdrs.gcsHeaders()))
                .build();
        try {
            nativeClient().create(info, payload);
        } catch (StorageException ex) {
            throw S3BridgeException.mapStorageException(ex, bucket, key);
        }
        String etag = quotedMd5(payload);
        state.parts().put(partNumber, new StagedPart(stagingName, etag, payload.length));
        return new UploadPartResult(etag);
    }

    public CompleteMultipartUploadResult completeMultipartUpload(
            String bucket, String key, String uploadId, List<CompletedPart> parts) {
        UploadState state = requireUpload(bucket, key, uploadId);
        AuditHeaders hdrs = buildAuditHeaders(
                AuditHeaderOptions.builder().srcOp("s3.CompleteMultipartUpload").table(bucket).build());
        if (parts == null || parts.isEmpty()) {
            throw new S3BridgeException("MalformedXML", "Parts required", 400);
        }
        int prev = 0;
        List<StagedPart> ordered = new ArrayList<>(parts.size());
        for (CompletedPart p : parts) {
            if (p.partNumber() <= prev) {
                throw new S3BridgeException("InvalidPartOrder", "Parts must be strictly ascending", 400);
            }
            prev = p.partNumber();
            StagedPart staged = state.parts().get(p.partNumber());
            String expectedEtag = stripQuotes(p.etag());
            if (staged == null || !stripQuotes(staged.etag()).equals(expectedEtag)) {
                throw new S3BridgeException(
                        "InvalidPart", "Part missing or ETag mismatch for part " + p.partNumber(), 400);
            }
            ordered.add(staged);
        }
        for (int i = 0; i < ordered.size() - 1; i++) {
            if (ordered.get(i).size() < MIN_MPU_PART_BYTES) {
                throw new S3BridgeException("EntityTooSmall", "Non-final part smaller than 5 MiB", 400);
            }
        }

        List<String> layer = new ArrayList<>(ordered.size());
        for (StagedPart p : ordered) {
            layer.add(p.stagingName());
        }
        List<BlobId> intermediates = new ArrayList<>();
        try {
            int level = 0;
            while (layer.size() > MAX_COMPOSE_SOURCES) {
                List<String> nextLayer = new ArrayList<>();
                for (int i = 0; i < layer.size(); i += MAX_COMPOSE_SOURCES) {
                    int end = Math.min(layer.size(), i + MAX_COMPOSE_SOURCES);
                    String tmpName = STAGING_PREFIX + "compose/" + UUID.randomUUID() + "-" + level + "-" + i;
                    Storage.ComposeRequest req = Storage.ComposeRequest.newBuilder()
                            .addSource(layer.subList(i, end))
                            .setTarget(BlobInfo.newBuilder(BlobId.of(bucket, tmpName)).build())
                            .build();
                    nativeClient().compose(req);
                    intermediates.add(BlobId.of(bucket, tmpName));
                    nextLayer.add(tmpName);
                }
                layer = nextLayer;
                level++;
            }
            Storage.ComposeRequest finalReq = Storage.ComposeRequest.newBuilder()
                    .addSource(layer)
                    .setTarget(BlobInfo.newBuilder(BlobId.of(bucket, key))
                            .setMetadata(new HashMap<>(hdrs.gcsHeaders()))
                            .build())
                    .build();
            nativeClient().compose(finalReq);
        } catch (StorageException ex) {
            throw S3BridgeException.mapStorageException(ex, bucket, key);
        } finally {
            cleanupStagingObjects(intermediates);
        }

        List<BlobId> stagedPartIds = new ArrayList<>(state.parts().size());
        for (StagedPart p : state.parts().values()) {
            stagedPartIds.add(BlobId.of(bucket, p.stagingName()));
        }
        cleanupStagingObjects(stagedPartIds);
        uploads.remove(uploadId);

        String compositeEtag = "\"" + UUID.randomUUID().toString().replace("-", "") + "-" + ordered.size() + "\"";
        return new CompleteMultipartUploadResult(bucket, key, compositeEtag);
    }

    public void abortMultipartUpload(String bucket, String key, String uploadId) {
        UploadState state = requireUpload(bucket, key, uploadId);
        buildAuditHeaders(AuditHeaderOptions.builder().srcOp("s3.AbortMultipartUpload").table(bucket).build());
        uploads.remove(uploadId);
        List<BlobId> stagedPartIds = new ArrayList<>(state.parts().size());
        for (StagedPart p : state.parts().values()) {
            stagedPartIds.add(BlobId.of(bucket, p.stagingName()));
        }
        cleanupStagingObjects(stagedPartIds);
    }

    private UploadState requireUpload(String bucket, String key, String uploadId) {
        UploadState state = uploadId == null ? null : uploads.get(uploadId);
        if (state == null || !Objects.equals(state.bucket(), bucket) || !Objects.equals(state.key(), key)) {
            throw new S3BridgeException("NoSuchUpload", "Multipart upload not found: " + uploadId, 404);
        }
        return state;
    }

    private static StorageException unwrapStorageException(Throwable ex) {
        Throwable cur = ex;
        for (int depth = 0; cur != null && depth < 32; depth++) {
            if (cur instanceof StorageException se) {
                return se;
            }
            cur = cur.getCause();
        }
        return null;
    }

    private void cleanupStagingObjects(List<BlobId> ids) {
        for (BlobId id : ids) {
            try {
                nativeClient().delete(id);
            } catch (StorageException ex) {
                if (ex.getCode() != 404) {
                    LOGGER.log(Level.WARNING, "Failed to delete staging object " + id, ex);
                } else {
                    LOGGER.log(Level.FINE, "Staging object already absent during cleanup: {0}", id);
                }
            }
        }
    }

    private static ByteRangeSpec parseByteRange(String rangeHeader) {
        String trimmed = rangeHeader.trim();
        if (trimmed.length() < 6 || !trimmed.regionMatches(true, 0, "bytes=", 0, 6)) {
            throw new S3BridgeException("InvalidRange", "Unsupported Range header: " + rangeHeader, 416);
        }
        String spec = trimmed.substring(6).trim();
        int dash = spec.indexOf('-');
        if (dash < 0) {
            throw new S3BridgeException("InvalidRange", "Malformed Range header: " + rangeHeader, 416);
        }
        String startStr = spec.substring(0, dash).trim();
        String endStr = spec.substring(dash + 1).trim();
        if (startStr.isEmpty() && endStr.isEmpty()) {
            throw new S3BridgeException("InvalidRange", "Empty byte range: " + rangeHeader, 416);
        }
        if (startStr.isEmpty()) {
            if (!DIGITS_PATTERN.matcher(endStr).matches()) {
                throw new S3BridgeException("InvalidRange", "Invalid suffix Range: " + rangeHeader, 416);
            }
            final long suffixLen;
            try {
                suffixLen = Long.parseLong(endStr);
            } catch (NumberFormatException ex) {
                throw new S3BridgeException("InvalidRange", "Suffix Range out of bounds: " + rangeHeader, 416, ex);
            }
            if (suffixLen <= 0L) {
                throw new S3BridgeException("InvalidRange", "Invalid suffix Range length 0: " + rangeHeader, 416);
            }
            return new ByteRangeSpec(null, null, true, suffixLen);
        }
        if (!DIGITS_PATTERN.matcher(startStr).matches()) {
            throw new S3BridgeException("InvalidRange", "Invalid Range start: " + rangeHeader, 416);
        }
        final long start;
        try {
            start = Long.parseLong(startStr);
        } catch (NumberFormatException ex) {
            throw new S3BridgeException("InvalidRange", "Range start out of bounds: " + rangeHeader, 416, ex);
        }
        if (endStr.isEmpty()) {
            return new ByteRangeSpec(start, null, false, 0L);
        }
        if (!DIGITS_PATTERN.matcher(endStr).matches()) {
            throw new S3BridgeException("InvalidRange", "Invalid Range end: " + rangeHeader, 416);
        }
        final long end;
        try {
            end = Long.parseLong(endStr);
        } catch (NumberFormatException ex) {
            throw new S3BridgeException("InvalidRange", "Range end out of bounds: " + rangeHeader, 416, ex);
        }
        if (start > end) {
            throw new S3BridgeException("InvalidRange", "Range start exceeds end: " + rangeHeader, 416);
        }
        return new ByteRangeSpec(start, end, false, 0L);
    }

    private static String stripQuotes(String value) {
        if (value == null) {
            return "";
        }
        String s = value.trim();
        if (s.length() >= 2 && s.startsWith("\"") && s.endsWith("\"")) {
            return s.substring(1, s.length() - 1);
        }
        return s;
    }

    private static String formatEtag(String raw) {
        if (raw == null || raw.isBlank()) {
            return "\"1\"";
        }
        String trimmed = raw.trim();
        if (trimmed.startsWith("\"") && trimmed.endsWith("\"")) {
            return trimmed;
        }
        return "\"" + trimmed + "\"";
    }

    private static String quotedMd5(byte[] data) {
        try {
            byte[] digest = MessageDigest.getInstance("MD5").digest(data);
            StringBuilder sb = new StringBuilder(digest.length * 2 + 2);
            sb.append('"');
            for (byte b : digest) {
                sb.append(Character.forDigit((b >>> 4) & 0xF, 16));
                sb.append(Character.forDigit(b & 0xF, 16));
            }
            sb.append('"');
            return sb.toString();
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("MD5 algorithm unavailable", ex);
        }
    }

    private static String sha256Base64(byte[] data) {
        try {
            return Base64.getEncoder().encodeToString(MessageDigest.getInstance("SHA-256").digest(data));
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 algorithm unavailable", ex);
        }
    }

    @Override
    public void close() {
        if (ownsClient) {
            try {
                nativeClient().close();
            } catch (Exception ex) {
                LOGGER.log(Level.WARNING, "Failed to close Cloud Storage client", ex);
            }
        }
    }

    public static final class Builder {
        private Storage nativeStorage;
        private SchemaMode schemaMode;
        private AuditActor boundActor;
        private String host;

        public Builder storage(Storage storage) {
            this.nativeStorage = storage;
            return this;
        }

        public Builder host(String host) {
            this.host = host;
            return this;
        }

        public Builder schemaMode(SchemaMode schemaMode) {
            this.schemaMode = schemaMode;
            return this;
        }

        public Builder boundAuditActor(AuditActor actor) {
            this.boundActor = actor;
            return this;
        }

        public S3BridgeClient build() {
            SchemaMode mode = schemaMode != null ? schemaMode : SchemaMode.fromEnv();
            ConcurrentMap<String, UploadState> uploadsMap = new ConcurrentHashMap<>();
            if (nativeStorage != null) {
                return new S3BridgeClient(nativeStorage, false, mode, boundActor, uploadsMap);
            }
            StorageOptions.Builder sb = StorageOptions.newBuilder().setProjectId("e2e-project");
            String emu = System.getenv("STORAGE_EMULATOR_HOST");
            String noGce = System.getenv("NO_GCE_CHECK");
            String gac = System.getenv("GOOGLE_APPLICATION_CREDENTIALS");
            if (host != null && !host.isBlank()) {
                sb.setHost(host).setCredentials(NoCredentials.getInstance());
            } else if (emu != null && !emu.isBlank()) {
                sb.setHost(emu.startsWith("http") ? emu : "http://" + emu).setCredentials(NoCredentials.getInstance());
            } else if ("true".equalsIgnoreCase(noGce) && (gac == null || gac.isBlank() || !Files.exists(Path.of(gac)))) {
                sb.setCredentials(NoCredentials.getInstance());
            }
            return new S3BridgeClient(sb.build().getService(), true, mode, boundActor, uploadsMap);
        }
    }
}
