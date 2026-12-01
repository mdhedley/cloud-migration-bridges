package io.github.mdhedley.cloudmigrationbridges.aws.s3;

import com.google.cloud.NoCredentials;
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
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Stage 2 AWS S3 Advanced client backed by Cloud Storage. */
public final class S3BridgeClient extends BridgeClient<Storage> implements AutoCloseable {
    public static final long MIN_MPU_PART_BYTES = 5L * 1024L * 1024L;
    private final boolean ownsClient;

    public record CompletedPart(int partNumber, String etag, long size) {}

    private S3BridgeClient(Storage nativeClient, boolean ownsClient, SchemaMode schemaMode, AuditActor actor) {
        super(nativeClient, schemaMode, actor);
        this.ownsClient = ownsClient;
    }

    public static Builder builder() {
        return new Builder();
    }

    @Override
    public S3BridgeClient forAuditActor(AuditActor actor) {
        Objects.requireNonNull(actor, "actor must not be null");
        return new S3BridgeClient(nativeClient(), false, schemaMode(), actor);
    }

    public Map<String, String> putObject(String bucket, String key, byte[] body, String contentType) {
        AuditHeaders hdrs = buildAuditHeaders(
                AuditHeaderOptions.builder().srcOp("s3.PutObject").table(bucket).build());
        BlobInfo info = BlobInfo.newBuilder(BlobId.of(bucket, key))
                .setContentType(contentType == null ? "binary/octet-stream" : contentType)
                .setMetadata(new HashMap<>(hdrs.gcsHeaders()))
                .build();
        try {
            nativeClient().create(info, body);
        } catch (StorageException ex) {
            throw mapStorageException(ex, bucket, key);
        }
        return Map.of(
                "ChecksumCRC32", S3BridgeChecksums.crc32Base64(body),
                "ChecksumCRC32C", S3BridgeChecksums.crc32cBase64(body),
                "ChecksumCRC64NVME", S3BridgeChecksums.crc64NvmeS3Base64(body),
                "ServerSideEncryption", "AES256");
    }

    public Map<String, String> getBucketTagging(String bucketName) {
        buildAuditHeaders(AuditHeaderOptions.builder().srcOp("s3.GetBucketTagging").table(bucketName).build());
        Bucket b = nativeClient().get(bucketName);
        if (b == null) {
            throw new IllegalStateException("NoSuchBucket: " + bucketName);
        }
        return b.getLabels() == null ? Map.of() : b.getLabels();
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

    private static RuntimeException mapStorageException(StorageException ex, String bucket, String key) {
        if (ex.getCode() == 404) {
            return new IllegalStateException((key == null || key.isEmpty() ? "NoSuchBucket" : "NoSuchKey") + ": " + ex.getMessage(), ex);
        }
        if (ex.getCode() == 429 || ex.getCode() == 503) {
            return new IllegalStateException("SlowDown: " + ex.getMessage(), ex);
        }
        return ex;
    }

    @Override
    public void close() {
        if (ownsClient) {
            try {
                nativeClient().close();
            } catch (Exception ignored) {
                // Storage.close() is idempotent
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
            if (nativeStorage != null) {
                return new S3BridgeClient(nativeStorage, false, mode, boundActor);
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
            return new S3BridgeClient(sb.build().getService(), true, mode, boundActor);
        }
    }
}
