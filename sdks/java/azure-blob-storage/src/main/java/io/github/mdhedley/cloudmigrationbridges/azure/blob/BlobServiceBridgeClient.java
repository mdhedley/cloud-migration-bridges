package io.github.mdhedley.cloudmigrationbridges.azure.blob;

import com.google.cloud.NoCredentials;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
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
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/** Stage 2 Azure Blob Storage client backed by Cloud Storage. */
public final class BlobServiceBridgeClient extends BridgeClient<Storage> implements AutoCloseable {
    public static final int MAX_COMPOSE_SOURCES = 32;
    private static final String STAGING_PREFIX = "_bridge_staging/";

    private final boolean ownsClient;

    private BlobServiceBridgeClient(
            Storage nativeClient, boolean ownsClient, SchemaMode schemaMode, AuditActor actor) {
        super(nativeClient, schemaMode, actor);
        this.ownsClient = ownsClient;
    }

    public static Builder builder() {
        return new Builder();
    }

    @Override
    public BlobServiceBridgeClient forAuditActor(AuditActor actor) {
        Objects.requireNonNull(actor, "actor must not be null");
        return new BlobServiceBridgeClient(nativeClient(), false, schemaMode(), actor);
    }

    public Map<String, String> uploadBlockBlob(
            String container, String blobName, byte[] data, String contentType) {
        AuditHeaders hdrs = buildAuditHeaders(
                AuditHeaderOptions.builder().srcOp("blob.PutBlob").table(container).build());
        Map<String, String> meta = new HashMap<>(hdrs.gcsHeaders());
        BlobInfo info = BlobInfo.newBuilder(BlobId.of(container, blobName))
                .setContentType(contentType == null ? "application/octet-stream" : contentType)
                .setMetadata(meta)
                .build();
        try {
            nativeClient().create(info, data);
        } catch (StorageException ex) {
            throw mapStorageException(ex, container, blobName);
        }
        return Map.of(
                "contentCrc64", BlobBridgeChecksums.crc64NvmeAzureBase64(data),
                "contentMd5", BlobBridgeChecksums.md5Base64(data));
    }

    public void validatePageRange(long offset, long length) {
        if (offset < 0 || length <= 0 || offset % 512L != 0 || length % 512L != 0) {
            throw new IllegalArgumentException("InvalidPageRange: 512-byte alignment required");
        }
    }

    public void commitBlockList(String container, String destBlob, List<String> stagedBlockObjects) {
        buildAuditHeaders(AuditHeaderOptions.builder().srcOp("blob.PutBlockList").table(container).build());
        List<String> layer = new ArrayList<>(stagedBlockObjects);
        List<BlobId> intermediates = new ArrayList<>();
        try {
            int level = 0;
            while (layer.size() > MAX_COMPOSE_SOURCES) {
                List<String> next = new ArrayList<>();
                for (int i = 0; i < layer.size(); i += MAX_COMPOSE_SOURCES) {
                    int end = Math.min(layer.size(), i + MAX_COMPOSE_SOURCES);
                    String tmpName = STAGING_PREFIX + "compose/" + UUID.randomUUID() + "-" + level + "-" + i;
                    Storage.ComposeRequest req = Storage.ComposeRequest.newBuilder()
                            .addSource(layer.subList(i, end))
                            .setTarget(BlobInfo.newBuilder(BlobId.of(container, tmpName)).build())
                            .build();
                    nativeClient().compose(req);
                    intermediates.add(BlobId.of(container, tmpName));
                    next.add(tmpName);
                }
                layer = next;
                level++;
            }
            Storage.ComposeRequest finalReq = Storage.ComposeRequest.newBuilder()
                    .addSource(layer)
                    .setTarget(BlobInfo.newBuilder(BlobId.of(container, destBlob)).build())
                    .build();
            nativeClient().compose(finalReq);
        } catch (StorageException ex) {
            throw mapStorageException(ex, container, destBlob);
        } finally {
            for (BlobId id : intermediates) {
                try {
                    nativeClient().delete(id);
                } catch (StorageException ignored) {
                    // best-effort staging cleanup
                }
            }
        }
    }

    private static RuntimeException mapStorageException(StorageException ex, String container, String blob) {
        if (ex.getCode() == 404) {
            return new IllegalStateException((blob == null || blob.isEmpty() ? "ContainerNotFound" : "BlobNotFound") + ": " + ex.getMessage(), ex);
        }
        if (ex.getCode() == 403) {
            return new SecurityException("AuthorizationFailure: " + ex.getMessage(), ex);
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

        public BlobServiceBridgeClient build() {
            SchemaMode mode = schemaMode != null ? schemaMode : SchemaMode.fromEnv();
            if (nativeStorage != null) {
                return new BlobServiceBridgeClient(nativeStorage, false, mode, boundActor);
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
            return new BlobServiceBridgeClient(sb.build().getService(), true, mode, boundActor);
        }
    }
}
