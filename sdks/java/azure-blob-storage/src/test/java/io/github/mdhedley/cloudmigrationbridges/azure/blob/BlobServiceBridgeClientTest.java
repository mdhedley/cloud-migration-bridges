package io.github.mdhedley.cloudmigrationbridges.azure.blob;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.cloud.NoCredentials;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageClass;
import com.google.cloud.storage.StorageException;
import com.google.cloud.storage.StorageOptions;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.github.mdhedley.cloudmigrationbridges.core.AuditActor;
import io.github.mdhedley.cloudmigrationbridges.core.AuditSanitizer;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.junit.jupiter.api.Test;

class BlobServiceBridgeClientTest {
    @Test
    void crc64NvmeAzureMatchesGoldenVector() {
        byte[] vec = "hello-gcp-bridge".getBytes(StandardCharsets.UTF_8);
        assertEquals("z+QzxxH3fnY=", BlobBridgeChecksums.crc64NvmeAzureBase64(vec));
    }

    @Test
    void zeroArgOfflineBuilderCloseEmitsZeroSevereLogs() {
        List<LogRecord> severe = new ArrayList<>();
        Handler capture = attachSevereCapture(severe);
        try (BlobServiceBridgeClient client = BlobServiceBridgeClient.builder().build()) {
            AuditActor actor = AuditActor.builder().actor("alice@corp.com").oidcToken("secret-tok").build();
            BlobServiceBridgeClient scoped = client.forAuditActor(actor);
            assertFalse(scoped.toString().contains("secret-tok"));
            assertThrows(IllegalArgumentException.class, () -> scoped.validatePageRange(0, 100));
            scoped.validatePageRange(512, 512);
        } finally {
            Logger.getLogger("").removeHandler(capture);
        }
        assertTrue(severe.isEmpty(), "Expected 0 SEVERE logs, got " + severe.size());
    }

    @Test
    void listContainersAndListBlobsExcludeStaging() {
        FakeStorage storage = new FakeStorage()
                .createContainer("prod-assets")
                .createContainer("prod-logs")
                .createContainer("dev-scratch");
        try (BlobServiceBridgeClient client = BlobServiceBridgeClient.builder().storage(storage).build()) {
            assertEquals(List.of("dev-scratch", "prod-assets", "prod-logs"), client.listContainers());
            assertEquals(List.of("prod-assets", "prod-logs"), client.listContainers("prod-"));

            client.uploadBlockBlob("prod-assets", "_bridge_staging/blocks/tmp/abc", new byte[]{1}, null);
            client.uploadBlockBlob("prod-assets", "a/1.txt", new byte[]{1}, "text/plain");
            client.uploadBlockBlob("prod-assets", "a/2.txt", new byte[]{2}, "text/plain");
            client.uploadBlockBlob("prod-assets", "b/3.txt", new byte[]{3}, "text/plain");

            List<String> allBlobs = client.listBlobs("prod-assets");
            assertEquals(List.of("a/1.txt", "a/2.txt", "b/3.txt"), allBlobs);
            assertEquals(List.of("a/1.txt", "a/2.txt"), client.listBlobs("prod-assets", "a/"));
        }
    }

    @Test
    void uploadDownloadAndDeleteBlobWithOverwriteRangeAndAuditHeaders() {
        FakeStorage storage = new FakeStorage().createContainer("assets");
        AuditActor actor = AuditActor.builder()
                .actor("bob@corp.com")
                .oid("oid-42")
                .tenant("tid-9")
                .oidcToken("top-secret-oidc")
                .build();
        try (BlobServiceBridgeClient client = BlobServiceBridgeClient.builder()
                .storage(storage)
                .boundAuditActor(actor)
                .build()) {
            assertFalse(client.toString().contains("top-secret-oidc"));

            byte[] data = "0123456789ABCDEF".getBytes(StandardCharsets.UTF_8);
            Map<String, String> upLegacy = client.uploadBlockBlob("assets", "legacy.bin", data, "application/octet-stream");
            assertEquals(BlobBridgeChecksums.crc64NvmeAzureBase64(data), upLegacy.get("contentCrc64"));
            assertEquals(BlobBridgeChecksums.md5Base64(data), upLegacy.get("contentMd5"));

            Map<String, String> upMeta = client.uploadBlockBlob(
                    "assets", "doc.txt", data, "text/plain", Map.of("author", "bob"), false);
            assertNotNull(upMeta.get("etag"));

            FakeStorage.StoredObject stored = storage.rawObject("assets", "doc.txt");
            assertEquals("bob", stored.metadata.get("author"));
            assertEquals("bob@corp.com", stored.metadata.get(AuditSanitizer.HEADER_GCS_AUDIT_ACTOR));
            assertEquals("blob.PutBlob", stored.metadata.get(AuditSanitizer.HEADER_GCS_AUDIT_SRC_OP));
            assertFalse(stored.metadata.values().stream().anyMatch(v -> v.contains("top-secret-oidc")));

            // Overwrite=false on existing blob -> 409 BlobAlreadyExists
            AzureBlobBridgeException exists = assertThrows(
                    AzureBlobBridgeException.class,
                    () -> client.uploadBlockBlob("assets", "doc.txt", data, "text/plain", null, false));
            assertEquals("BlobAlreadyExists", exists.code());
            assertEquals(409, exists.statusCode());

            // Download full, offset+length (ReadChannel.limit(offset + length)), offset-only, length-only
            assertArrayEquals(data, client.downloadBlob("assets", "doc.txt"));
            assertArrayEquals(
                    "4567".getBytes(StandardCharsets.UTF_8),
                    client.downloadBlob("assets", "doc.txt", 4L, 4L));
            assertArrayEquals(
                    "CDEF".getBytes(StandardCharsets.UTF_8),
                    client.downloadBlob("assets", "doc.txt", 12L, null));
            assertArrayEquals(
                    "0123".getBytes(StandardCharsets.UTF_8),
                    client.downloadBlob("assets", "doc.txt", null, 4L));

            // Negative range -> 416 InvalidRange
            assertEquals(
                    416,
                    assertThrows(
                            AzureBlobBridgeException.class,
                            () -> client.downloadBlob("assets", "doc.txt", -1L, 4L))
                            .statusCode());
            assertEquals(
                    416,
                    assertThrows(
                            AzureBlobBridgeException.class,
                            () -> client.downloadBlob("assets", "doc.txt", 0L, -5L))
                            .statusCode());

            // Delete existing and missing
            client.deleteBlob("assets", "doc.txt");
            AzureBlobBridgeException notFound = assertThrows(
                    AzureBlobBridgeException.class,
                    () -> client.deleteBlob("assets", "doc.txt"));
            assertEquals("BlobNotFound", notFound.code());
            assertEquals(404, notFound.statusCode());

            AzureBlobBridgeException missingDownload = assertThrows(
                    AzureBlobBridgeException.class,
                    () -> client.downloadBlob("assets", "doc.txt"));
            assertEquals("BlobNotFound", missingDownload.code());
            assertEquals(404, missingDownload.statusCode());
        }
    }

    @Test
    void stageBlockAndCommitBlockListSupportsEmptyInvalidLegacyAnd32AryTrees() {
        FakeStorage storage = new FakeStorage().createContainer("blocks");
        List<LogRecord> severe = new ArrayList<>();
        Handler capture = attachSevereCapture(severe);
        try (BlobServiceBridgeClient client = BlobServiceBridgeClient.builder()
                .storage(storage)
                .boundAuditActor(AuditActor.of("ingester@corp.com"))
                .build()) {
            // Empty list writes 0-byte blob
            client.commitBlockList("blocks", "empty.bin", List.of());
            assertArrayEquals(new byte[0], client.downloadBlob("blocks", "empty.bin"));

            // Unstaged block ID -> InvalidBlockList (400)
            AzureBlobBridgeException invalid = assertThrows(
                    AzureBlobBridgeException.class,
                    () -> client.commitBlockList("blocks", "bad.bin", List.of("unstaged-id")));
            assertEquals("InvalidBlockList", invalid.code());
            assertEquals(400, invalid.statusCode());

            // Legacy raw _bridge_staging/ path compatibility
            client.uploadBlockBlob("blocks", "_bridge_staging/raw-1", "hi-".getBytes(StandardCharsets.UTF_8), null);
            client.uploadBlockBlob("blocks", "_bridge_staging/raw-2", "there".getBytes(StandardCharsets.UTF_8), null);
            client.commitBlockList("blocks", "legacy-composed.txt",
                    List.of("_bridge_staging/raw-1", "_bridge_staging/raw-2"));
            assertArrayEquals(
                    "hi-there".getBytes(StandardCharsets.UTF_8),
                    client.downloadBlob("blocks", "legacy-composed.txt"));

            // 35 staged blocks -> 2-level 32-ary compose tree
            storage.clearComposeCalls();
            ByteArrayOutputStream expected35 = new ByteArrayOutputStream();
            List<String> ids35 = new ArrayList<>();
            for (int i = 0; i < 35; i++) {
                String bid = "blk/" + String.format("%04d", i);
                byte[] chunk = ("[" + i + "]").getBytes(StandardCharsets.UTF_8);
                expected35.writeBytes(chunk);
                String crc = client.stageBlock("blocks", "large35.bin", bid, chunk);
                assertEquals(BlobBridgeChecksums.crc64NvmeAzureBase64(chunk), crc);
                ids35.add(bid);
            }
            client.commitBlockList("blocks", "large35.bin", ids35);
            assertArrayEquals(expected35.toByteArray(), client.downloadBlob("blocks", "large35.bin"));
            List<FakeStorage.ComposeCall> calls35 = storage.composeCalls();
            assertEquals(3, calls35.size());
            assertEquals(32, calls35.get(0).sources().size());
            assertEquals(3, calls35.get(1).sources().size());
            assertEquals(2, calls35.get(2).sources().size());
            for (FakeStorage.ComposeCall call : calls35) {
                assertTrue(call.sources().size() <= BlobServiceBridgeClient.MAX_COMPOSE_SOURCES);
            }
            // No _bridge_staging/compose/ or _bridge_staging/blocks/ objects remain
            Set<String> rawKeys35 = storage.listAllKeysRaw("blocks");
            assertTrue(rawKeys35.stream().noneMatch(k -> k.startsWith("_bridge_staging/")));

            // 70 staged blocks -> 3 batches at level 0 (32 + 32 + 6) + 1 final compose = 4 calls
            storage.clearComposeCalls();
            ByteArrayOutputStream expected70 = new ByteArrayOutputStream();
            List<String> ids70 = new ArrayList<>();
            for (int i = 0; i < 70; i++) {
                String bid = "b70-" + i;
                byte[] chunk = ("#" + i).getBytes(StandardCharsets.UTF_8);
                expected70.writeBytes(chunk);
                client.stageBlock("blocks", "large70.bin", bid, chunk);
                ids70.add(bid);
            }
            storage.injectDeleteError("_bridge_staging/blocks/large70.bin/Yjcg", new StorageException(404, "Gone"));
            client.commitBlockList("blocks", "large70.bin", ids70);
            assertArrayEquals(expected70.toByteArray(), client.downloadBlob("blocks", "large70.bin"));
            List<FakeStorage.ComposeCall> calls70 = storage.composeCalls();
            assertEquals(4, calls70.size());
            assertEquals(32, calls70.get(0).sources().size());
            assertEquals(32, calls70.get(1).sources().size());
            assertEquals(6, calls70.get(2).sources().size());
            assertEquals(3, calls70.get(3).sources().size());
            assertTrue(storage.listAllKeysRaw("blocks").stream()
                    .noneMatch(k -> k.startsWith("_bridge_staging/")));

            // Failed compose preserves remaining staged blocks for retry, then cleans up on success
            client.stageBlock("blocks", "retry.bin", "r1", "ok-".getBytes(StandardCharsets.UTF_8));
            client.stageBlock("blocks", "retry.bin", "r2", "done".getBytes(StandardCharsets.UTF_8));
            String missingKey = "_bridge_staging/blocks/retry.bin/" + BlobBridgeChecksums.safeBlockId("r2");
            assertTrue(storage.delete("blocks", missingKey));
            AzureBlobBridgeException failedCompose = assertThrows(
                    AzureBlobBridgeException.class,
                    () -> client.commitBlockList("blocks", "retry.bin", List.of("r1", "r2")));
            assertEquals(404, failedCompose.statusCode());
            String preservedKey = "_bridge_staging/blocks/retry.bin/" + BlobBridgeChecksums.safeBlockId("r1");
            assertTrue(storage.listAllKeysRaw("blocks").contains(preservedKey));
            client.stageBlock("blocks", "retry.bin", "r2", "done".getBytes(StandardCharsets.UTF_8));
            client.commitBlockList("blocks", "retry.bin", List.of("r1", "r2"));
            assertArrayEquals("ok-done".getBytes(StandardCharsets.UTF_8), client.downloadBlob("blocks", "retry.bin"));
            assertTrue(storage.listAllKeysRaw("blocks").stream()
                    .noneMatch(k -> k.startsWith("_bridge_staging/")));
        } finally {
            Logger.getLogger("").removeHandler(capture);
        }
        assertTrue(severe.isEmpty(), "Expected 0 SEVERE logs, got " + severe.size());
    }

    @Test
    void uploadPagesTierAndLeaseLifecycleAndErrorMappings() {
        FakeStorage storage = new FakeStorage().createContainer("ops");
        try (BlobServiceBridgeClient client = BlobServiceBridgeClient.builder().storage(storage).build()) {
            // uploadPages
            byte[] page512 = new byte[512];
            client.uploadPages("ops", "page.vhd", page512, 0L, 512L);
            assertEquals(
                    "InvalidPageRange",
                    assertThrows(
                            AzureBlobBridgeException.class,
                            () -> client.uploadPages("ops", "page.vhd", page512, 1L, 512L))
                            .code());
            assertEquals(
                    "InvalidPageRange",
                    assertThrows(
                            AzureBlobBridgeException.class,
                            () -> client.uploadPages("ops", "page.vhd", new byte[100], 0L, 512L))
                            .code());

            // setStandardBlobTier
            client.uploadBlockBlob("ops", "tiered.bin", "data".getBytes(StandardCharsets.UTF_8), "text/plain");
            client.setStandardBlobTier("ops", "tiered.bin", "Cool");
            assertEquals(StorageClass.NEARLINE, storage.rawObject("ops", "tiered.bin").storageClass);
            client.setStandardBlobTier("ops", "tiered.bin", "cold");
            assertEquals(StorageClass.COLDLINE, storage.rawObject("ops", "tiered.bin").storageClass);
            client.setStandardBlobTier("ops", "tiered.bin", "Archive");
            assertEquals(StorageClass.ARCHIVE, storage.rawObject("ops", "tiered.bin").storageClass);
            client.setStandardBlobTier("ops", "tiered.bin", "Hot");
            assertEquals(StorageClass.STANDARD, storage.rawObject("ops", "tiered.bin").storageClass);

            AzureBlobBridgeException badTier = assertThrows(
                    AzureBlobBridgeException.class,
                    () -> client.setStandardBlobTier("ops", "tiered.bin", "Glacier"));
            assertEquals("InvalidHeaderValue", badTier.code());
            assertEquals(400, badTier.statusCode());

            AzureBlobBridgeException missingTier = assertThrows(
                    AzureBlobBridgeException.class,
                    () -> client.setStandardBlobTier("ops", "missing.bin", "Hot"));
            assertEquals("BlobNotFound", missingTier.code());
            assertEquals(404, missingTier.statusCode());

            // Leases
            assertEquals(
                    "InvalidHeaderValue",
                    assertThrows(
                            AzureBlobBridgeException.class,
                            () -> client.acquireLease("ops", "tiered.bin", 10))
                            .code());
            assertEquals(
                    "InvalidHeaderValue",
                    assertThrows(
                            AzureBlobBridgeException.class,
                            () -> client.acquireLease("ops", "tiered.bin", 61))
                            .code());

            BlobLeaseHandle lease = client.acquireLease("ops", "tiered.bin", 30);
            assertTrue(lease.isActive());
            String originalId = lease.leaseId();
            assertEquals(
                    "LeaseAlreadyPresent",
                    assertThrows(AzureBlobBridgeException.class, () -> lease.acquire(30)).code());
            lease.renew(-1);
            String changedId = lease.change("custom-lease-id");
            assertEquals("custom-lease-id", changedId);
            assertNotEquals(originalId, changedId);
            lease.release();
            assertFalse(lease.isActive());
            assertEquals(
                    "LeaseNotPresentWithLeaseOperation",
                    assertThrows(AzureBlobBridgeException.class, lease::release).code());
            assertEquals(
                    "LeaseNotPresentWithLeaseOperation",
                    assertThrows(AzureBlobBridgeException.class, () -> lease.renew(15)).code());
            assertEquals(
                    "LeaseNotPresentWithLeaseOperation",
                    assertThrows(AzureBlobBridgeException.class, () -> lease.change("other")).code());

            // StorageException mappings
            storage.injectNextPutError(new StorageException(403, "Forbidden"));
            AzureBlobBridgeException authErr = assertThrows(
                    AzureBlobBridgeException.class,
                    () -> client.uploadBlockBlob("ops", "x", new byte[]{1}, null));
            assertEquals("AuthorizationFailure", authErr.code());
            assertEquals(403, authErr.statusCode());

            storage.injectNextGetError(new StorageException(412, "Precondition"));
            AzureBlobBridgeException condErr = assertThrows(
                    AzureBlobBridgeException.class,
                    () -> client.downloadBlob("ops", "tiered.bin"));
            assertEquals("ConditionNotMet", condErr.code());
            assertEquals(412, condErr.statusCode());

            storage.injectNextListError(new StorageException(429, "Rate limit"));
            AzureBlobBridgeException busyErr = assertThrows(
                    AzureBlobBridgeException.class,
                    () -> client.listBlobs("ops"));
            assertEquals("ServerBusy", busyErr.code());
            assertEquals(503, busyErr.statusCode());
        }
    }

    @Test
    void realHttpReadChannelMapsWrappedErrors416AndValidRanges() throws Exception {
        byte[] helloBytes = "0123456789".getBytes(StandardCharsets.UTF_8);
        Map<String, byte[]> blobs = Map.of(
                "b1/hello.txt", helloBytes,
                "b1/empty.txt", new byte[0],
                "b1/vanished.txt", helloBytes,
                "b1/denied.txt", helloBytes);
        Map<String, Integer> mediaStatusOverrides = Map.of(
                "b1/vanished.txt", 404,
                "b1/denied.txt", 403);

        HttpServer server = startMockGcsServer(blobs, mediaStatusOverrides);
        Storage realStorage = StorageOptions.http()
                .setHost("http://127.0.0.1:" + server.getAddress().getPort())
                .setProjectId("test")
                .setCredentials(NoCredentials.getInstance())
                .build()
                .getService();
        try (BlobServiceBridgeClient client = BlobServiceBridgeClient.builder().storage(realStorage).build()) {
            assertArrayEquals(helloBytes, client.downloadBlob("b1", "hello.txt"));
            assertArrayEquals(
                    "2345".getBytes(StandardCharsets.UTF_8),
                    client.downloadBlob("b1", "hello.txt", 2L, 4L));
            assertArrayEquals(
                    "789".getBytes(StandardCharsets.UTF_8),
                    client.downloadBlob("b1", "hello.txt", 7L, null));
            assertArrayEquals(
                    "0123".getBytes(StandardCharsets.UTF_8),
                    client.downloadBlob("b1", "hello.txt", null, 4L));
            assertArrayEquals(
                    "23456789".getBytes(StandardCharsets.UTF_8),
                    client.downloadBlob("b1", "hello.txt", 2L, 100L));

            AzureBlobBridgeException missingFull = assertThrows(
                    AzureBlobBridgeException.class, () -> client.downloadBlob("b1", "missing.txt"));
            assertEquals("BlobNotFound", missingFull.code());
            assertEquals(404, missingFull.statusCode());

            AzureBlobBridgeException missingRange = assertThrows(
                    AzureBlobBridgeException.class, () -> client.downloadBlob("b1", "missing.txt", 0L, 4L));
            assertEquals("BlobNotFound", missingRange.code());
            assertEquals(404, missingRange.statusCode());

            AzureBlobBridgeException vanishedRead = assertThrows(
                    AzureBlobBridgeException.class, () -> client.downloadBlob("b1", "vanished.txt", 0L, 4L));
            assertEquals("BlobNotFound", vanishedRead.code());
            assertEquals(404, vanishedRead.statusCode());

            AzureBlobBridgeException deniedRead = assertThrows(
                    AzureBlobBridgeException.class, () -> client.downloadBlob("b1", "denied.txt", 0L, 4L));
            assertEquals("AuthorizationFailure", deniedRead.code());
            assertEquals(403, deniedRead.statusCode());

            AzureBlobBridgeException oobRange = assertThrows(
                    AzureBlobBridgeException.class, () -> client.downloadBlob("b1", "hello.txt", 100L, 4L));
            assertEquals("InvalidRange", oobRange.code());
            assertEquals(416, oobRange.statusCode());

            AzureBlobBridgeException oobOpen = assertThrows(
                    AzureBlobBridgeException.class, () -> client.downloadBlob("b1", "hello.txt", 10L, null));
            assertEquals("InvalidRange", oobOpen.code());
            assertEquals(416, oobOpen.statusCode());

            AzureBlobBridgeException emptyRange = assertThrows(
                    AzureBlobBridgeException.class, () -> client.downloadBlob("b1", "empty.txt", 0L, 4L));
            assertEquals("InvalidRange", emptyRange.code());
            assertEquals(416, emptyRange.statusCode());
        } finally {
            realStorage.close();
            server.stop(0);
        }
    }

    private static HttpServer startMockGcsServer(
            Map<String, byte[]> blobs, Map<String, Integer> mediaStatusOverrides) throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> handleGcsRequest(exchange, blobs, mediaStatusOverrides));
        server.start();
        return server;
    }

    private static void handleGcsRequest(
            HttpExchange exchange, Map<String, byte[]> blobs, Map<String, Integer> mediaStatusOverrides)
            throws IOException {
        String rawPath = exchange.getRequestURI().getRawPath();
        String query = exchange.getRequestURI().getRawQuery();
        int bIdx = rawPath.indexOf("/b/");
        int oIdx = bIdx >= 0 ? rawPath.indexOf("/o/", bIdx + 3) : -1;
        if (bIdx < 0 || oIdx < 0) {
            sendJson(exchange, 404, "{\"error\":{\"code\":404,\"message\":\"Unsupported path\"}}");
            return;
        }
        String bucket = URLDecoder.decode(rawPath.substring(bIdx + 3, oIdx), StandardCharsets.UTF_8);
        String name = URLDecoder.decode(rawPath.substring(oIdx + 3), StandardCharsets.UTF_8);
        String key = bucket + "/" + name;
        byte[] payload = blobs.get(key);
        boolean altMedia = query != null && query.contains("alt=media");
        if (!altMedia) {
            if (payload == null) {
                sendJson(exchange, 404, "{\"error\":{\"code\":404,\"message\":\"No such object\"}}");
                return;
            }
            String json = "{\"kind\":\"storage#object\",\"bucket\":\"" + bucket
                    + "\",\"name\":\"" + name
                    + "\",\"size\":\"" + payload.length
                    + "\",\"generation\":\"1\",\"etag\":\"etag1\"}";
            sendJson(exchange, 200, json);
            return;
        }
        Integer overrideStatus = mediaStatusOverrides.get(key);
        if (overrideStatus != null) {
            sendJson(exchange, overrideStatus,
                    "{\"error\":{\"code\":" + overrideStatus + ",\"message\":\"Injected media error\"}}");
            return;
        }
        if (payload == null) {
            sendJson(exchange, 404, "{\"error\":{\"code\":404,\"message\":\"No such object\"}}");
            return;
        }
        String range = exchange.getRequestHeaders().getFirst("Range");
        if (range != null && range.startsWith("bytes=")) {
            String spec = range.substring(6).trim();
            int dash = spec.indexOf('-');
            long start = Long.parseLong(spec.substring(0, dash));
            String endPart = spec.substring(dash + 1);
            if (start >= payload.length) {
                sendJson(exchange, 416, "{\"error\":{\"code\":416,\"message\":\"Requested range not satisfiable\"}}");
                return;
            }
            long end = endPart.isEmpty()
                    ? payload.length - 1L
                    : Math.min(Long.parseLong(endPart), payload.length - 1L);
            byte[] slice = Arrays.copyOfRange(payload, (int) start, (int) end + 1);
            exchange.getResponseHeaders().set("Content-Type", "application/octet-stream");
            exchange.getResponseHeaders().set(
                    "Content-Range", "bytes " + start + "-" + end + "/" + payload.length);
            exchange.sendResponseHeaders(206, slice.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(slice);
            }
            return;
        }
        exchange.getResponseHeaders().set("Content-Type", "application/octet-stream");
        exchange.sendResponseHeaders(200, payload.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(payload);
        }
    }

    private static void sendJson(HttpExchange exchange, int status, String json) throws IOException {
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
        }
    }

    private static Handler attachSevereCapture(List<LogRecord> severe) {
        Logger root = Logger.getLogger("");
        Handler capture = new Handler() {
            @Override
            public void publish(LogRecord record) {
                if (record != null && record.getLevel().intValue() >= Level.SEVERE.intValue()) {
                    severe.add(record);
                }
            }

            @Override
            public void flush() {}

            @Override
            public void close() {}
        };
        root.addHandler(capture);
        return capture;
    }
}
