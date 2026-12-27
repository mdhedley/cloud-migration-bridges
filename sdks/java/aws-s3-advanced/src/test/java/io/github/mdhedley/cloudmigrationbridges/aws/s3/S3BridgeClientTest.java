package io.github.mdhedley.cloudmigrationbridges.aws.s3;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.cloud.NoCredentials;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageException;
import com.google.cloud.storage.StorageOptions;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.github.mdhedley.cloudmigrationbridges.core.AuditActor;
import io.github.mdhedley.cloudmigrationbridges.core.AuditSanitizer;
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

class S3BridgeClientTest {
    private static final byte[] FIVE_MIB = new byte[(int) S3BridgeClient.MIN_MPU_PART_BYTES];

    static {
        for (int i = 0; i < FIVE_MIB.length; i++) {
            FIVE_MIB[i] = (byte) ('A' + (i % 26));
        }
    }

    @Test
    void s3ChecksumsAndAwsChunkedDecodeMatchGolden() {
        byte[] vec = "123456789".getBytes(StandardCharsets.UTF_8);
        assertEquals("rosUhgp5mIg=", S3BridgeChecksums.crc64NvmeS3Base64(vec));
        String c32c = S3BridgeChecksums.crc32cBase64(vec);
        String framed = "9\r\n123456789\r\n0\r\nx-amz-checksum-crc32c:" + c32c + "\r\n\r\n";
        var dec = S3BridgeChecksums.decodeAwsChunked(framed.getBytes(StandardCharsets.US_ASCII));
        assertArrayEquals(vec, dec.body());
        assertEquals(c32c, dec.trailers().get("x-amz-checksum-crc32c"));
        assertEquals("gzip", S3BridgeChecksums.stripAwsChunkedEncoding("aws-chunked, gzip"));
        var empty = S3BridgeChecksums.decodeAwsChunked("0\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
        assertArrayEquals(new byte[0], empty.body());
        assertTrue(empty.trailers().isEmpty());

        for (String bad : List.of(
                "-6\r\nhi\r\n",
                "-5\r\nhello\r\n0\r\n\r\n",
                "10\r\nhi\r\n0\r\n\r\n",
                "nothex\r\n",
                "ffffffff\r\nhi\r\n0\r\n\r\n",
                "2\r\nhiXX0\r\n\r\n",
                "0\r\n",
                "")) {
            assertThrows(
                    IllegalArgumentException.class,
                    () -> S3BridgeChecksums.decodeAwsChunked(bad.getBytes(StandardCharsets.US_ASCII)),
                    () -> "Expected IllegalArgumentException for malformed chunked payload: " + bad);
        }
    }

    @Test
    void zeroArgOfflineBuilderCloseEmitsZeroSevereLogs() {
        List<LogRecord> severe = new ArrayList<>();
        Handler capture = attachSevereCapture(severe);
        try (S3BridgeClient client = S3BridgeClient.builder().build()) {
            S3BridgeClient scoped = client.forAuditActor(AuditActor.builder().actor("s3@corp.com").build());
            assertThrows(
                    IllegalArgumentException.class,
                    () -> scoped.validateMultipartParts(List.of(
                            new S3BridgeClient.CompletedPart(2, "\"e2\"", 1024),
                            new S3BridgeClient.CompletedPart(1, "\"e1\"", 1024))));
            assertThrows(
                    IllegalArgumentException.class,
                    () -> scoped.validateMultipartParts(List.of(
                            new S3BridgeClient.CompletedPart(1, "\"e1\"", 1024),
                            new S3BridgeClient.CompletedPart(2, "\"e2\"", 1024))));
        } finally {
            Logger.getLogger("").removeHandler(capture);
        }
        assertTrue(severe.isEmpty(), "Expected 0 SEVERE logs, got " + severe.size());
    }

    @Test
    void putAndGetObjectWithMetadataChecksumsAndByteRanges() {
        FakeStorage storage = new FakeStorage().createBucket("bkt", Map.of());
        AuditActor actor = AuditActor.builder()
                .actor("alice@corp.com")
                .tenant("t1")
                .oidcToken("secret-jwt")
                .build();
        try (S3BridgeClient client = S3BridgeClient.builder()
                .storage(storage)
                .boundAuditActor(actor)
                .build()) {
            assertFalse(client.toString().contains("secret-jwt"));
            byte[] data = "0123456789ABCDEF".getBytes(StandardCharsets.UTF_8);

            Map<String, String> putLegacy = client.putObject("bkt", "legacy.txt", data, "text/plain");
            assertEquals("AES256", putLegacy.get("ServerSideEncryption"));
            assertEquals("FULL_OBJECT", putLegacy.get("ChecksumType"));
            assertNotNull(putLegacy.get("ETag"));
            assertEquals(S3BridgeChecksums.crc32Base64(data), putLegacy.get("ChecksumCRC32"));
            assertEquals(S3BridgeChecksums.crc32cBase64(data), putLegacy.get("ChecksumCRC32C"));
            assertEquals(S3BridgeChecksums.crc64NvmeS3Base64(data), putLegacy.get("ChecksumCRC64NVME"));

            Map<String, String> putSha = client.putObject(
                    "bkt", "sha.bin", data, "application/octet-stream", Map.of("env", "prod"), "SHA256");
            assertNotNull(putSha.get("ChecksumSHA256"));
            assertNull(putSha.get("ChecksumCRC32"));
            FakeStorage.StoredObject stored = storage.rawObject("bkt", "sha.bin");
            assertEquals("prod", stored.metadata.get("env"));
            assertEquals("alice@corp.com", stored.metadata.get(AuditSanitizer.HEADER_GCS_AUDIT_ACTOR));
            assertEquals("s3.PutObject", stored.metadata.get(AuditSanitizer.HEADER_GCS_AUDIT_SRC_OP));
            assertFalse(stored.metadata.values().stream().anyMatch(v -> v.contains("secret-jwt")));

            assertThrows(
                    S3BridgeException.class,
                    () -> client.putObject("bkt", "bad.bin", data, null, null, "MD5"));

            S3BridgeClient.GetObjectResult full = client.getObject("bkt", "sha.bin");
            assertArrayEquals(data, full.body());
            assertEquals(16L, full.contentLength());
            assertEquals("AES256", full.serverSideEncryption());

            // Closed range: ReadChannel.limit(end + 1) must include byte at end!
            S3BridgeClient.GetObjectResult closed = client.getObject("bkt", "sha.bin", "bytes=0-3");
            assertArrayEquals("0123".getBytes(StandardCharsets.UTF_8), closed.body());

            // Open range
            S3BridgeClient.GetObjectResult open = client.getObject("bkt", "sha.bin", "bytes=12-");
            assertArrayEquals("CDEF".getBytes(StandardCharsets.UTF_8), open.body());

            // Suffix range
            S3BridgeClient.GetObjectResult suffix = client.getObject("bkt", "sha.bin", "bytes=-4");
            assertArrayEquals("CDEF".getBytes(StandardCharsets.UTF_8), suffix.body());

            // Suffix larger than object size
            S3BridgeClient.GetObjectResult fullSuffix = client.getObject("bkt", "sha.bin", "bytes=-999");
            assertArrayEquals(data, fullSuffix.body());

            // Missing key -> 404 NoSuchKey
            S3BridgeException missing = assertThrows(
                    S3BridgeException.class, () -> client.getObject("bkt", "nope.bin"));
            assertEquals("NoSuchKey", missing.code());
            assertEquals(404, missing.statusCode());

            // Out-of-bounds range -> 416 InvalidRange
            S3BridgeException oob = assertThrows(
                    S3BridgeException.class, () -> client.getObject("bkt", "sha.bin", "bytes=99-105"));
            assertEquals("InvalidRange", oob.code());
            assertEquals(416, oob.statusCode());

            // Invalid Range syntax -> 416 InvalidRange
            for (String badRange : List.of(
                    "bytes=abc-def",
                    "bytes=bad",
                    "bytes=10-5",
                    "bytes=-0",
                    "bytes=0--1",
                    "bytes=-",
                    "items=0-3",
                    "")) {
                S3BridgeException ex = assertThrows(
                        S3BridgeException.class,
                        () -> client.getObject("bkt", "sha.bin", badRange),
                        () -> "Expected InvalidRange for " + badRange);
                assertEquals("InvalidRange", ex.code());
                assertEquals(416, ex.statusCode());
            }
        }
    }

    @Test
    void deleteObjectAndDeleteObjectsHonorIdempotencyAndErrors() {
        FakeStorage storage = new FakeStorage().createBucket("bkt", Map.of());
        try (S3BridgeClient client = S3BridgeClient.builder().storage(storage).build()) {
            client.putObject("bkt", "k1", "v1".getBytes(StandardCharsets.UTF_8), "text/plain");
            client.putObject("bkt", "k2", "v2".getBytes(StandardCharsets.UTF_8), "text/plain");
            client.putObject("bkt", "k3", "v3".getBytes(StandardCharsets.UTF_8), "text/plain");

            // Idempotent deleteObject on existing and absent keys
            assertEquals(204, client.deleteObject("bkt", "k1").statusCode());
            assertEquals(204, client.deleteObject("bkt", "missing-key").statusCode());
            storage.injectDeleteError("missing-404", new StorageException(404, "Not Found"));
            assertEquals(204, client.deleteObject("bkt", "missing-404").statusCode());

            storage.injectDeleteError("forbidden-key", new StorageException(403, "Forbidden"));
            S3BridgeException forbidden = assertThrows(
                    S3BridgeException.class, () -> client.deleteObject("bkt", "forbidden-key"));
            assertEquals("AccessDenied", forbidden.code());
            assertEquals(403, forbidden.statusCode());

            // deleteObjects: k2 (exists), absent (404 -> Deleted), denied (403 -> Errors)
            storage.injectDeleteError("absent-404", new StorageException(404, "Not found"));
            storage.injectDeleteError("denied", new StorageException(403, "Permission denied"));
            S3BridgeClient.DeleteObjectsResult res = client.deleteObjects(
                    "bkt", List.of("k2", "absent-404", "denied"));
            assertEquals(List.of("k2", "absent-404"), res.deleted());
            assertEquals(1, res.errors().size());
            assertEquals("denied", res.errors().get(0).key());
            assertEquals("AccessDenied", res.errors().get(0).code());

            // Quiet mode omits Deleted but keeps Errors
            storage.injectDeleteError("denied-q", new StorageException(403, "Permission denied"));
            S3BridgeClient.DeleteObjectsResult quietRes = client.deleteObjects(
                    "bkt", List.of("k3", "absent-q", "denied-q"), true);
            assertTrue(quietRes.deleted().isEmpty());
            assertEquals(1, quietRes.errors().size());
            assertEquals("denied-q", quietRes.errors().get(0).key());
        }
    }

    @Test
    void listObjectsV2FiltersStagingAndSupportsPrefixDelimiterMaxKeys() {
        FakeStorage storage = new FakeStorage().createBucket("bkt", Map.of());
        try (S3BridgeClient client = S3BridgeClient.builder().storage(storage).build()) {
            client.putObject("bkt", "_bridge_staging/mpu/u1/part-00001", new byte[]{1}, null);
            client.putObject("bkt", "logs/2026/a.json", new byte[]{1, 2}, "application/json");
            client.putObject("bkt", "logs/2026/b.json", new byte[]{1, 2, 3}, "application/json");
            client.putObject("bkt", "logs/2025/c.json", new byte[]{1}, "application/json");
            client.putObject("bkt", "root.txt", new byte[]{9}, "text/plain");

            S3BridgeClient.ListObjectsV2Result all = client.listObjectsV2("bkt");
            assertEquals("bkt", all.name());
            assertEquals(4, all.keyCount());
            assertFalse(all.isTruncated());
            assertTrue(all.contents().stream().noneMatch(o -> o.key().startsWith("_bridge_staging/")));

            S3BridgeClient.ListObjectsV2Result delimited = client.listObjectsV2("bkt", "logs/", "/", 10);
            assertEquals(List.of("logs/2025/", "logs/2026/"), delimited.commonPrefixes());

            S3BridgeClient.ListObjectsV2Result limited = client.listObjectsV2("bkt", "logs/2026/", null, 1);
            assertEquals(1, limited.keyCount());
            assertEquals("logs/2026/a.json", limited.contents().get(0).key());
            assertTrue(limited.isTruncated());
        }
    }

    @Test
    void getBucketTaggingSortsLabelsAndMapsErrors() {
        FakeStorage storage = new FakeStorage()
                .createBucket("tagged", Map.of("z-key", "z-val", "a-key", "a-val"))
                .createBucket("empty", Map.of());
        try (S3BridgeClient client = S3BridgeClient.builder().storage(storage).build()) {
            Map<String, String> tags = client.getBucketTagging("tagged");
            assertEquals(List.of("a-key", "z-key"), List.copyOf(tags.keySet()));
            assertEquals("a-val", tags.get("a-key"));

            assertTrue(client.getBucketTagging("empty").isEmpty());

            S3BridgeException missing = assertThrows(
                    S3BridgeException.class, () -> client.getBucketTagging("no-such-bucket"));
            assertEquals("NoSuchBucket", missing.code());
            assertEquals(404, missing.statusCode());

            storage.injectGetBucketError("tagged", new StorageException(403, "Forbidden"));
            S3BridgeException denied = assertThrows(
                    S3BridgeException.class, () -> client.getBucketTagging("tagged"));
            assertEquals("AccessDenied", denied.code());
            assertEquals(403, denied.statusCode());
        }
    }

    @Test
    void multipartUpload35PartsUses32AryComposeTreeAndCleansUpIntermediates() {
        FakeStorage storage = new FakeStorage().createBucket("mpu-bkt", Map.of());
        List<LogRecord> severe = new ArrayList<>();
        Handler capture = attachSevereCapture(severe);
        try (S3BridgeClient client = S3BridgeClient.builder()
                .storage(storage)
                .boundAuditActor(AuditActor.of("uploader@corp.com"))
                .build()) {
            S3BridgeClient.CreateMultipartUploadResult init =
                    client.createMultipartUpload("mpu-bkt", "big/object.bin");
            assertEquals("mpu-bkt", init.bucket());
            assertEquals("big/object.bin", init.key());

            List<S3BridgeClient.CompletedPart> parts = new ArrayList<>();
            for (int i = 1; i <= 34; i++) {
                S3BridgeClient.UploadPartResult up = client.uploadPart(
                        "mpu-bkt", "big/object.bin", init.uploadId(), i, FIVE_MIB);
                parts.add(new S3BridgeClient.CompletedPart(i, up.etag(), FIVE_MIB.length));
            }
            byte[] finalPart = "END-PART-35".getBytes(StandardCharsets.UTF_8);
            S3BridgeClient.UploadPartResult up35 = client.uploadPart(
                    "mpu-bkt", "big/object.bin", init.uploadId(), 35, finalPart);
            parts.add(new S3BridgeClient.CompletedPart(35, up35.etag(), finalPart.length));

            S3BridgeClient.CompleteMultipartUploadResult done = client.completeMultipartUpload(
                    "mpu-bkt", "big/object.bin", init.uploadId(), parts);
            assertEquals("mpu-bkt", done.bucket());
            assertEquals("big/object.bin", done.key());
            assertTrue(done.etag().endsWith("-35\""));

            // 35 parts -> 2 level-0 batches (32 + 3) + 1 final compose = 3 compose calls
            List<FakeStorage.ComposeCall> calls = storage.composeCalls();
            assertEquals(3, calls.size());
            assertEquals(32, calls.get(0).sources().size());
            assertEquals(3, calls.get(1).sources().size());
            assertEquals(2, calls.get(2).sources().size());
            assertEquals("big/object.bin", calls.get(2).targetName());
            for (FakeStorage.ComposeCall call : calls) {
                assertTrue(call.sources().size() <= S3BridgeClient.MAX_COMPOSE_SOURCES);
            }

            // Final object payload & staging cleanup verification
            FakeStorage.StoredObject finalObj = storage.rawObject("mpu-bkt", "big/object.bin");
            assertNotNull(finalObj);
            long expectedLen = 34L * FIVE_MIB.length + finalPart.length;
            assertEquals(expectedLen, finalObj.data.length);
            assertArrayEquals(
                    finalPart,
                    Arrays.copyOfRange(finalObj.data, finalObj.data.length - finalPart.length, finalObj.data.length));
            assertEquals("uploader@corp.com", finalObj.metadata.get(AuditSanitizer.HEADER_GCS_AUDIT_ACTOR));

            // Only final object should remain; all staging intermediates and parts cleaned up
            assertEquals(Set.of("big/object.bin"), storage.listAllKeysRaw("mpu-bkt"));

            // UploadId removed after completion
            S3BridgeException postComplete = assertThrows(
                    S3BridgeException.class,
                    () -> client.uploadPart("mpu-bkt", "big/object.bin", init.uploadId(), 1, new byte[]{1}));
            assertEquals("NoSuchUpload", postComplete.code());
            assertEquals(404, postComplete.statusCode());
        } finally {
            Logger.getLogger("").removeHandler(capture);
        }
        assertTrue(severe.isEmpty(), "Expected 0 SEVERE logs, got " + severe.size());
    }

    @Test
    void multipartUploadValidationErrorsAbortAndCleanupResilience() {
        FakeStorage storage = new FakeStorage().createBucket("mpu-bkt", Map.of());
        List<LogRecord> severe = new ArrayList<>();
        Handler capture = attachSevereCapture(severe);
        try (S3BridgeClient client = S3BridgeClient.builder().storage(storage).build()) {
            // Non-existent upload -> NoSuchUpload (404)
            S3BridgeException noUpload = assertThrows(
                    S3BridgeException.class,
                    () -> client.uploadPart("mpu-bkt", "k", "missing-id", 1, new byte[]{1}));
            assertEquals("NoSuchUpload", noUpload.code());
            assertEquals(404, noUpload.statusCode());

            S3BridgeClient.CreateMultipartUploadResult init =
                    client.createMultipartUpload("mpu-bkt", "obj");
            byte[] small = new byte[]{1, 2, 3};
            S3BridgeClient.UploadPartResult p1 = client.uploadPart("mpu-bkt", "obj", init.uploadId(), 1, small);
            S3BridgeClient.UploadPartResult p2 = client.uploadPart("mpu-bkt", "obj", init.uploadId(), 2, small);

            // Empty parts -> MalformedXML
            assertEquals(
                    "MalformedXML",
                    assertThrows(
                            S3BridgeException.class,
                            () -> client.completeMultipartUpload("mpu-bkt", "obj", init.uploadId(), List.of()))
                            .code());

            // Wrong order -> InvalidPartOrder
            assertEquals(
                    "InvalidPartOrder",
                    assertThrows(
                            S3BridgeException.class,
                            () -> client.completeMultipartUpload(
                                    "mpu-bkt",
                                    "obj",
                                    init.uploadId(),
                                    List.of(
                                            new S3BridgeClient.CompletedPart(2, p2.etag(), small.length),
                                            new S3BridgeClient.CompletedPart(1, p1.etag(), small.length))))
                            .code());

            // Wrong ETag -> InvalidPart
            assertEquals(
                    "InvalidPart",
                    assertThrows(
                            S3BridgeException.class,
                            () -> client.completeMultipartUpload(
                                    "mpu-bkt",
                                    "obj",
                                    init.uploadId(),
                                    List.of(new S3BridgeClient.CompletedPart(1, "\"bad-etag\"", small.length))))
                            .code());

            // Non-final part < 5 MiB -> EntityTooSmall
            assertEquals(
                    "EntityTooSmall",
                    assertThrows(
                            S3BridgeException.class,
                            () -> client.completeMultipartUpload(
                                    "mpu-bkt",
                                    "obj",
                                    init.uploadId(),
                                    List.of(
                                            new S3BridgeClient.CompletedPart(1, p1.etag(), small.length),
                                            new S3BridgeClient.CompletedPart(2, p2.etag(), small.length))))
                            .code());

            // Abort removes staged parts and uploadId
            client.abortMultipartUpload("mpu-bkt", "obj", init.uploadId());
            assertTrue(storage.listAllKeysRaw("mpu-bkt").isEmpty());
            assertEquals(
                    "NoSuchUpload",
                    assertThrows(
                            S3BridgeException.class,
                            () -> client.abortMultipartUpload("mpu-bkt", "obj", init.uploadId()))
                            .code());

            // Verify cleanup resilience when delete returns 404 or 500 during 33-part completion
            S3BridgeClient.CreateMultipartUploadResult init2 =
                    client.createMultipartUpload("mpu-bkt", "resilient");
            List<S3BridgeClient.CompletedPart> parts2 = new ArrayList<>();
            for (int i = 1; i <= 33; i++) {
                S3BridgeClient.UploadPartResult up = client.uploadPart(
                        "mpu-bkt", "resilient", init2.uploadId(), i, FIVE_MIB);
                parts2.add(new S3BridgeClient.CompletedPart(i, up.etag(), FIVE_MIB.length));
            }
            storage.injectDeleteError(
                    String.format("_bridge_staging/mpu/%s/part-%05d", init2.uploadId(), 1),
                    new StorageException(404, "Already gone"));
            storage.injectDeleteError(
                    String.format("_bridge_staging/mpu/%s/part-%05d", init2.uploadId(), 2),
                    new StorageException(500, "Transient backend error"));
            S3BridgeClient.CompleteMultipartUploadResult ok =
                    client.completeMultipartUpload("mpu-bkt", "resilient", init2.uploadId(), parts2);
            assertEquals("resilient", ok.key());
        } finally {
            Logger.getLogger("").removeHandler(capture);
        }
        assertTrue(severe.isEmpty(), "Expected 0 SEVERE logs, got " + severe.size());
    }

    @Test
    void storageExceptionsMapToTypedS3Errors() {
        FakeStorage storage = new FakeStorage().createBucket("bkt", Map.of());
        storage.create(BlobInfo.newBuilder("bkt", "k").build(), new byte[]{1});
        try (S3BridgeClient client = S3BridgeClient.builder().storage(storage).build()) {
            storage.injectNextPutError(new StorageException(412, "If-Match failed"));
            S3BridgeException pre = assertThrows(
                    S3BridgeException.class, () -> client.putObject("bkt", "k", new byte[]{2}, "text/plain"));
            assertEquals("PreconditionFailed", pre.code());
            assertEquals(412, pre.statusCode());

            storage.injectNextGetError(new StorageException(429, "Rate limit"));
            S3BridgeException slow429 = assertThrows(
                    S3BridgeException.class, () -> client.getObject("bkt", "k"));
            assertEquals("SlowDown", slow429.code());
            assertEquals(503, slow429.statusCode());

            storage.injectNextListError(new StorageException(503, "Unavailable"));
            S3BridgeException slow503 = assertThrows(
                    S3BridgeException.class, () -> client.listObjectsV2("bkt"));
            assertEquals("SlowDown", slow503.code());
            assertEquals(503, slow503.statusCode());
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
        try (S3BridgeClient client = S3BridgeClient.builder().storage(realStorage).build()) {
            assertArrayEquals(helloBytes, client.getObject("b1", "hello.txt").body());
            assertArrayEquals(
                    "0123".getBytes(StandardCharsets.UTF_8),
                    client.getObject("b1", "hello.txt", "bytes=0-3").body());
            assertArrayEquals(
                    "0".getBytes(StandardCharsets.UTF_8),
                    client.getObject("b1", "hello.txt", "bytes=0-0").body());
            assertArrayEquals(
                    "789".getBytes(StandardCharsets.UTF_8),
                    client.getObject("b1", "hello.txt", "bytes=7-").body());
            assertArrayEquals(
                    "6789".getBytes(StandardCharsets.UTF_8),
                    client.getObject("b1", "hello.txt", "bytes=-4").body());
            assertArrayEquals(
                    helloBytes,
                    client.getObject("b1", "hello.txt", "bytes=-100").body());
            assertArrayEquals(
                    "23456789".getBytes(StandardCharsets.UTF_8),
                    client.getObject("b1", "hello.txt", "bytes=2-100").body());

            S3BridgeException missingFull = assertThrows(
                    S3BridgeException.class, () -> client.getObject("b1", "missing.txt"));
            assertEquals("NoSuchKey", missingFull.code());
            assertEquals(404, missingFull.statusCode());

            S3BridgeException missingRange = assertThrows(
                    S3BridgeException.class, () -> client.getObject("b1", "missing.txt", "bytes=0-3"));
            assertEquals("NoSuchKey", missingRange.code());
            assertEquals(404, missingRange.statusCode());

            S3BridgeException vanishedRead = assertThrows(
                    S3BridgeException.class, () -> client.getObject("b1", "vanished.txt", "bytes=0-3"));
            assertEquals("NoSuchKey", vanishedRead.code());
            assertEquals(404, vanishedRead.statusCode());

            S3BridgeException deniedRead = assertThrows(
                    S3BridgeException.class, () -> client.getObject("b1", "denied.txt", "bytes=0-3"));
            assertEquals("AccessDenied", deniedRead.code());
            assertEquals(403, deniedRead.statusCode());

            S3BridgeException oobOpen = assertThrows(
                    S3BridgeException.class, () -> client.getObject("b1", "hello.txt", "bytes=100-"));
            assertEquals("InvalidRange", oobOpen.code());
            assertEquals(416, oobOpen.statusCode());

            S3BridgeException oobClosed = assertThrows(
                    S3BridgeException.class, () -> client.getObject("b1", "hello.txt", "bytes=10-12"));
            assertEquals("InvalidRange", oobClosed.code());
            assertEquals(416, oobClosed.statusCode());

            S3BridgeException emptyClosed = assertThrows(
                    S3BridgeException.class, () -> client.getObject("b1", "empty.txt", "bytes=0-0"));
            assertEquals("InvalidRange", emptyClosed.code());
            assertEquals(416, emptyClosed.statusCode());

            S3BridgeException emptySuffix = assertThrows(
                    S3BridgeException.class, () -> client.getObject("b1", "empty.txt", "bytes=-4"));
            assertEquals("InvalidRange", emptySuffix.code());
            assertEquals(416, emptySuffix.statusCode());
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
