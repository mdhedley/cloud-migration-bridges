package io.github.mdhedley.cloudmigrationbridges.azure.blob;

import com.google.api.gax.paging.Page;
import com.google.cloud.NoCredentials;
import com.google.cloud.ReadChannel;
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Bucket;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageClass;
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
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.logging.Level;
import java.util.logging.Logger;

/** Stage 2 Azure Blob Storage client backed by Cloud Storage. */
public final class BlobServiceBridgeClient extends BridgeClient<Storage> implements AutoCloseable {
    public static final int MAX_COMPOSE_SOURCES = 32;
    private static final String STAGING_PREFIX = "_bridge_staging/";
    private static final Logger LOGGER = Logger.getLogger(BlobServiceBridgeClient.class.getName());

    private final boolean ownsClient;
    private final ConcurrentMap<StagedBlockKey, String> stagedBlocks;

    private record StagedBlockKey(String container, String blobName, String blockId) {}

    private BlobServiceBridgeClient(
            Storage nativeClient,
            boolean ownsClient,
            SchemaMode schemaMode,
            AuditActor actor,
            ConcurrentMap<StagedBlockKey, String> stagedBlocks) {
        super(nativeClient, schemaMode, actor);
        this.ownsClient = ownsClient;
        this.stagedBlocks = stagedBlocks;
    }

    public static Builder builder() {
        return new Builder();
    }

    @Override
    public BlobServiceBridgeClient forAuditActor(AuditActor actor) {
        Objects.requireNonNull(actor, "actor must not be null");
        return new BlobServiceBridgeClient(nativeClient(), false, schemaMode(), actor, stagedBlocks);
    }

    public List<String> listContainers() {
        return listContainers(null);
    }

    public List<String> listContainers(String nameStartsWith) {
        buildAuditHeaders(AuditHeaderOptions.builder().srcOp("blob.ListContainers").build());
        List<Storage.BucketListOption> options = new ArrayList<>();
        if (nameStartsWith != null && !nameStartsWith.isEmpty()) {
            options.add(Storage.BucketListOption.prefix(nameStartsWith));
        }
        Page<Bucket> page;
        try {
            page = nativeClient().list(options.toArray(new Storage.BucketListOption[0]));
        } catch (StorageException ex) {
            throw AzureBlobBridgeException.mapStorageException(ex, null, null);
        }
        List<String> containers = new ArrayList<>();
        if (page != null) {
            for (Bucket b : page.iterateAll()) {
                if (b.getName() != null && !b.getName().isEmpty()) {
                    containers.add(b.getName());
                }
            }
        }
        return Collections.unmodifiableList(containers);
    }

    public List<String> listBlobs(String container) {
        return listBlobs(container, null);
    }

    public List<String> listBlobs(String container, String nameStartsWith) {
        buildAuditHeaders(AuditHeaderOptions.builder().srcOp("blob.ListBlobs").table(container).build());
        List<Storage.BlobListOption> options = new ArrayList<>();
        if (nameStartsWith != null && !nameStartsWith.isEmpty()) {
            options.add(Storage.BlobListOption.prefix(nameStartsWith));
        }
        Page<Blob> page;
        try {
            page = nativeClient().list(container, options.toArray(new Storage.BlobListOption[0]));
        } catch (StorageException ex) {
            throw AzureBlobBridgeException.mapStorageException(ex, container, null);
        }
        List<String> blobs = new ArrayList<>();
        if (page != null) {
            for (Blob b : page.iterateAll()) {
                String name = b.getName();
                if (name != null && !name.startsWith(STAGING_PREFIX)) {
                    blobs.add(name);
                }
            }
        }
        return Collections.unmodifiableList(blobs);
    }

    public Map<String, String> uploadBlockBlob(
            String container, String blobName, byte[] data, String contentType) {
        return uploadBlockBlob(container, blobName, data, contentType, null, true);
    }

    public Map<String, String> uploadBlockBlob(
            String container,
            String blobName,
            byte[] data,
            String contentType,
            Map<String, String> metadata,
            boolean overwrite) {
        byte[] payload = data == null ? new byte[0] : data;
        AuditHeaders hdrs = buildAuditHeaders(
                AuditHeaderOptions.builder().srcOp("blob.PutBlob").table(container).build());
        Map<String, String> meta = new HashMap<>();
        if (metadata != null) {
            meta.putAll(metadata);
        }
        meta.putAll(hdrs.gcsHeaders());
        BlobInfo info = BlobInfo.newBuilder(BlobId.of(container, blobName))
                .setContentType(contentType == null ? "application/octet-stream" : contentType)
                .setMetadata(meta)
                .build();
        Blob created;
        try {
            if (overwrite) {
                created = nativeClient().create(info, payload);
            } else {
                created = nativeClient().create(info, payload, Storage.BlobTargetOption.doesNotExist());
            }
        } catch (StorageException ex) {
            if (!overwrite && (ex.getCode() == 412 || ex.getCode() == 409)) {
                throw new AzureBlobBridgeException(
                        "BlobAlreadyExists", "Blob already exists: " + blobName, 409, ex);
            }
            throw AzureBlobBridgeException.mapStorageException(ex, container, blobName);
        }
        Map<String, String> result = new LinkedHashMap<>();
        result.put("contentCrc64", BlobBridgeChecksums.crc64NvmeAzureBase64(payload));
        result.put("contentMd5", BlobBridgeChecksums.md5Base64(payload));
        if (created != null && created.getEtag() != null && !created.getEtag().isBlank()) {
            result.put("etag", formatEtag(created.getEtag()));
        } else {
            result.put("etag", "\"1\"");
        }
        return Collections.unmodifiableMap(result);
    }

    public byte[] downloadBlob(String container, String blobName) {
        return downloadBlob(container, blobName, null, null);
    }

    public byte[] downloadBlob(String container, String blobName, Long offset, Long length) {
        buildAuditHeaders(AuditHeaderOptions.builder().srcOp("blob.GetBlob").table(container).build());
        if (offset != null && offset < 0L) {
            throw new AzureBlobBridgeException("InvalidRange", "offset must be non-negative", 416);
        }
        if (length != null && length < 0L) {
            throw new AzureBlobBridgeException("InvalidRange", "length must be non-negative", 416);
        }
        try {
            if (offset == null && length == null) {
                byte[] bytes = nativeClient().readAllBytes(BlobId.of(container, blobName));
                if (bytes == null) {
                    throw new AzureBlobBridgeException("BlobNotFound", "Blob not found: " + blobName, 404);
                }
                return bytes;
            }
            Blob meta = nativeClient().get(BlobId.of(container, blobName));
            if (meta == null) {
                throw new AzureBlobBridgeException("BlobNotFound", "Blob not found: " + blobName, 404);
            }
            long size = meta.getSize() != null ? meta.getSize() : 0L;
            long start = offset != null ? offset : 0L;
            if (start >= size && (start > 0L || (length != null && length > 0L) || size == 0L)) {
                throw new AzureBlobBridgeException("InvalidRange", "Requested range not satisfiable", 416);
            }
            if (length != null && length == 0L) {
                return new byte[0];
            }
            try (ReadChannel ch = nativeClient().reader(BlobId.of(container, blobName))) {
                ch.seek(start);
                if (length != null) {
                    long requestedEnd = (Long.MAX_VALUE - start < length) ? Long.MAX_VALUE : start + length;
                    ch.limit(Math.min(size, requestedEnd));
                } else {
                    ch.limit(size);
                }
                return Channels.newInputStream(ch).readAllBytes();
            }
        } catch (StorageException ex) {
            throw AzureBlobBridgeException.mapStorageException(ex, container, blobName);
        } catch (IOException ex) {
            StorageException se = unwrapStorageException(ex);
            if (se != null) {
                throw AzureBlobBridgeException.mapStorageException(se, container, blobName);
            }
            throw new AzureBlobBridgeException(
                    "InternalError", "Failed to download blob: " + ex.getMessage(), 500, ex);
        }
    }

    public void deleteBlob(String container, String blobName) {
        buildAuditHeaders(AuditHeaderOptions.builder().srcOp("blob.DeleteBlob").table(container).build());
        try {
            boolean deleted = nativeClient().delete(BlobId.of(container, blobName));
            if (!deleted) {
                throw new AzureBlobBridgeException("BlobNotFound", "Blob not found: " + blobName, 404);
            }
        } catch (StorageException ex) {
            throw AzureBlobBridgeException.mapStorageException(ex, container, blobName);
        }
    }

    public void validatePageRange(long offset, long length) {
        if (offset < 0 || length <= 0 || offset % 512L != 0 || length % 512L != 0) {
            throw new IllegalArgumentException("InvalidPageRange: 512-byte alignment required");
        }
    }

    public void uploadPages(String container, String blobName, byte[] data, long offset, long length) {
        if (offset < 0L
                || length <= 0L
                || offset % 512L != 0L
                || length % 512L != 0L
                || data == null
                || data.length != length) {
            throw new AzureBlobBridgeException(
                    "InvalidPageRange", "512-byte alignment and matching payload length required", 400);
        }
        buildAuditHeaders(AuditHeaderOptions.builder().srcOp("blob.PutPage").table(container).build());
    }

    public String stageBlock(String container, String blobName, String blockId, byte[] data) {
        if (blockId == null || blockId.isEmpty()) {
            throw new AzureBlobBridgeException("InvalidHeaderValue", "blockId must not be empty", 400);
        }
        byte[] payload = data == null ? new byte[0] : data;
        AuditHeaders hdrs = buildAuditHeaders(
                AuditHeaderOptions.builder().srcOp("blob.PutBlock").table(container).build());
        String safe = BlobBridgeChecksums.safeBlockId(blockId);
        String stagingName = STAGING_PREFIX + "blocks/" + blobName + "/" + safe;
        BlobInfo info = BlobInfo.newBuilder(BlobId.of(container, stagingName))
                .setContentType("application/octet-stream")
                .setMetadata(new HashMap<>(hdrs.gcsHeaders()))
                .build();
        try {
            nativeClient().create(info, payload);
        } catch (StorageException ex) {
            throw AzureBlobBridgeException.mapStorageException(ex, container, blobName);
        }
        stagedBlocks.put(new StagedBlockKey(container, blobName, blockId), stagingName);
        return BlobBridgeChecksums.crc64NvmeAzureBase64(payload);
    }

    public void commitBlockList(String container, String destBlob, List<String> blockIds) {
        AuditHeaders hdrs = buildAuditHeaders(
                AuditHeaderOptions.builder().srcOp("blob.PutBlockList").table(container).build());
        if (blockIds == null || blockIds.isEmpty()) {
            uploadBlockBlob(container, destBlob, new byte[0], "application/octet-stream");
            return;
        }
        List<String> layer = new ArrayList<>(blockIds.size());
        for (String id : blockIds) {
            String staged = id == null ? null : stagedBlocks.get(new StagedBlockKey(container, destBlob, id));
            if (staged != null) {
                layer.add(staged);
            } else if (id != null && id.startsWith(STAGING_PREFIX)) {
                layer.add(id);
            } else {
                throw new AzureBlobBridgeException("InvalidBlockList", "Block not staged: " + id, 400);
            }
        }
        List<String> resolvedSources = List.copyOf(layer);
        List<BlobId> intermediates = new ArrayList<>();
        boolean composed = false;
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
                    .setTarget(BlobInfo.newBuilder(BlobId.of(container, destBlob))
                            .setMetadata(new HashMap<>(hdrs.gcsHeaders()))
                            .build())
                    .build();
            nativeClient().compose(finalReq);
            composed = true;
        } catch (StorageException ex) {
            throw AzureBlobBridgeException.mapStorageException(ex, container, destBlob);
        } finally {
            cleanupStagingObjects(intermediates);
            if (composed) {
                Set<String> uniqueSources = new LinkedHashSet<>(resolvedSources);
                List<BlobId> sourceIds = new ArrayList<>(uniqueSources.size());
                for (String srcName : uniqueSources) {
                    sourceIds.add(BlobId.of(container, srcName));
                }
                cleanupStagingObjects(sourceIds);
                for (String id : blockIds) {
                    if (id != null) {
                        stagedBlocks.remove(new StagedBlockKey(container, destBlob, id));
                    }
                }
            }
        }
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

    public void setStandardBlobTier(String container, String blobName, String standardBlobTier) {
        buildAuditHeaders(AuditHeaderOptions.builder().srcOp("blob.SetTier").table(container).build());
        if (standardBlobTier == null || standardBlobTier.isBlank()) {
            throw new AzureBlobBridgeException(
                    "InvalidHeaderValue", "Unsupported tier: " + standardBlobTier, 400);
        }
        StorageClass storageClass = switch (standardBlobTier.trim().toLowerCase(Locale.ROOT)) {
            case "hot" -> StorageClass.STANDARD;
            case "cool" -> StorageClass.NEARLINE;
            case "cold" -> StorageClass.COLDLINE;
            case "archive" -> StorageClass.ARCHIVE;
            default -> throw new AzureBlobBridgeException(
                    "InvalidHeaderValue", "Unsupported tier: " + standardBlobTier, 400);
        };
        BlobId id = BlobId.of(container, blobName);
        Storage.CopyRequest req = Storage.CopyRequest.newBuilder()
                .setSource(id)
                .setTarget(BlobInfo.newBuilder(id).setStorageClass(storageClass).build())
                .build();
        try {
            nativeClient().copy(req).getResult();
        } catch (StorageException ex) {
            throw AzureBlobBridgeException.mapStorageException(ex, container, blobName);
        }
    }

    public BlobLeaseHandle acquireLease(String container, String blobName, int durationSeconds) {
        buildAuditHeaders(AuditHeaderOptions.builder().srcOp("blob.Lease").table(container).build());
        BlobLeaseHandle handle = new BlobLeaseHandle(container, blobName);
        handle.acquire(durationSeconds);
        return handle;
    }

    private static String formatEtag(String raw) {
        String trimmed = raw.trim();
        if (trimmed.startsWith("\"") && trimmed.endsWith("\"")) {
            return trimmed;
        }
        return "\"" + trimmed + "\"";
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

        public BlobServiceBridgeClient build() {
            SchemaMode mode = schemaMode != null ? schemaMode : SchemaMode.fromEnv();
            ConcurrentMap<StagedBlockKey, String> staged = new ConcurrentHashMap<>();
            if (nativeStorage != null) {
                return new BlobServiceBridgeClient(nativeStorage, false, mode, boundActor, staged);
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
            return new BlobServiceBridgeClient(sb.build().getService(), true, mode, boundActor, staged);
        }
    }
}
