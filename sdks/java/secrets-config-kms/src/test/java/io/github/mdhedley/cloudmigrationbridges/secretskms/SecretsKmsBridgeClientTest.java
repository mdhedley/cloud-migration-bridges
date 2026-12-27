package io.github.mdhedley.cloudmigrationbridges.secretskms;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.api.gax.core.NoCredentialsProvider;
import com.google.api.gax.grpc.GrpcTransportChannel;
import com.google.api.gax.rpc.FixedTransportChannelProvider;
import com.google.api.gax.rpc.PermissionDeniedException;
import com.google.cloud.kms.v1.AsymmetricSignRequest;
import com.google.cloud.kms.v1.AsymmetricSignResponse;
import com.google.cloud.kms.v1.DecryptRequest;
import com.google.cloud.kms.v1.DecryptResponse;
import com.google.cloud.kms.v1.EncryptRequest;
import com.google.cloud.kms.v1.EncryptResponse;
import com.google.cloud.kms.v1.GetPublicKeyRequest;
import com.google.cloud.kms.v1.KeyManagementServiceClient;
import com.google.cloud.kms.v1.KeyManagementServiceSettings;
import com.google.cloud.kms.v1.PublicKey;
import com.google.cloud.secretmanager.v1.AccessSecretVersionRequest;
import com.google.cloud.secretmanager.v1.AccessSecretVersionResponse;
import com.google.cloud.secretmanager.v1.AddSecretVersionRequest;
import com.google.cloud.secretmanager.v1.CreateSecretRequest;
import com.google.cloud.secretmanager.v1.DeleteSecretRequest;
import com.google.cloud.secretmanager.v1.GetSecretRequest;
import com.google.cloud.secretmanager.v1.ListSecretVersionsRequest;
import com.google.cloud.secretmanager.v1.ListSecretVersionsResponse;
import com.google.cloud.secretmanager.v1.Secret;
import com.google.cloud.secretmanager.v1.SecretManagerServiceClient;
import com.google.cloud.secretmanager.v1.SecretManagerServiceSettings;
import com.google.cloud.secretmanager.v1.SecretPayload;
import com.google.cloud.secretmanager.v1.SecretVersion;
import com.google.cloud.secretmanager.v1.UpdateSecretRequest;
import com.google.protobuf.ByteString;
import com.google.protobuf.Empty;
import com.google.protobuf.Timestamp;
import io.github.mdhedley.cloudmigrationbridges.core.AuditActor;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.junit.jupiter.api.Test;

class SecretsKmsBridgeClientTest {

    private static final class StoredVersion {
        final byte[] data;
        SecretVersion.State state;

        StoredVersion(byte[] data, SecretVersion.State state) {
            this.data = data;
            this.state = state;
        }
    }

    private static final class StoredSecret {
        final String name;
        final Map<String, String> labels = new HashMap<>();
        Timestamp expireTime;
        final List<StoredVersion> versions = new ArrayList<>();

        StoredSecret(String name, Map<String, String> initialLabels) {
            this.name = name;
            if (initialLabels != null) {
                this.labels.putAll(initialLabels);
            }
        }
    }

    /**
     * Stateful in-memory gRPC transport double backing Secret Manager and Cloud KMS RPCs,
     * validating request payloads, AAD tags, and {@code x-goog-request-reason} headers.
     */
    private static final class InMemoryGcpServer implements ClientInterceptor {
        private static final Metadata.Key<String> REASON_KEY =
                Metadata.Key.of("x-goog-request-reason", Metadata.ASCII_STRING_MARSHALLER);
        private static final byte[] TEST_HMAC_KEY = "test-kms-mac-key-32-bytes-000001".getBytes(StandardCharsets.UTF_8);

        final Map<String, StoredSecret> secrets = new ConcurrentHashMap<>();
        final Map<String, List<String>> capturedReasons = new ConcurrentHashMap<>();
        final List<String> deleteSecretCalls = Collections.synchronizedList(new ArrayList<>());
        final List<AsymmetricSignRequest> signRequests = Collections.synchronizedList(new ArrayList<>());

        void seedSecret(String fullName, byte[] data) {
            StoredSecret sec = secrets.computeIfAbsent(fullName, n -> new StoredSecret(n, Map.of()));
            synchronized (sec) {
                sec.versions.add(new StoredVersion(data, SecretVersion.State.ENABLED));
            }
        }

        void setVersionState(String fullSecretName, int versionIndexZeroBased, SecretVersion.State state) {
            StoredSecret sec = secrets.get(fullSecretName);
            assertNotNull(sec, "Secret not seeded: " + fullSecretName);
            synchronized (sec) {
                sec.versions.get(versionIndexZeroBased).state = state;
            }
        }

        private static byte[] computeKmsTag(String keyName, byte[] aad, byte[] plaintext) {
            try {
                Mac mac = Mac.getInstance("HmacSHA256");
                mac.init(new SecretKeySpec(TEST_HMAC_KEY, "HmacSHA256"));
                mac.update(keyName.getBytes(StandardCharsets.UTF_8));
                mac.update((byte) 0);
                mac.update(aad);
                mac.update((byte) 0);
                mac.update(plaintext);
                return mac.doFinal();
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        }

        @Override
        public <ReqT, RespT> ClientCall<ReqT, RespT> interceptCall(
                MethodDescriptor<ReqT, RespT> method, CallOptions callOptions, Channel next) {
            return new ClientCall<>() {
                private Listener<RespT> listener;

                @Override
                public void start(Listener<RespT> responseListener, Metadata headers) {
                    this.listener = responseListener;
                    String reason = headers.get(REASON_KEY);
                    capturedReasons
                            .computeIfAbsent(
                                    method.getBareMethodName(), k -> Collections.synchronizedList(new ArrayList<>()))
                            .add(reason == null ? "" : reason);
                }

                @Override
                public void request(int numMessages) {}

                @Override
                public void cancel(String message, Throwable cause) {}

                @Override
                public void halfClose() {}

                @Override
                @SuppressWarnings("unchecked")
                public void sendMessage(ReqT message) {
                    listener.onHeaders(new Metadata());
                    String op = method.getBareMethodName();
                    switch (op) {
                        case "CreateSecret" -> handleCreateSecret((CreateSecretRequest) message, listener);
                        case "AddSecretVersion" -> handleAddSecretVersion((AddSecretVersionRequest) message, listener);
                        case "GetSecret" -> handleGetSecret((GetSecretRequest) message, listener);
                        case "UpdateSecret" -> handleUpdateSecret((UpdateSecretRequest) message, listener);
                        case "DeleteSecret" -> handleDeleteSecret((DeleteSecretRequest) message, listener);
                        case "ListSecretVersions" ->
                                handleListSecretVersions((ListSecretVersionsRequest) message, listener);
                        case "AccessSecretVersion" ->
                                handleAccessSecretVersion((AccessSecretVersionRequest) message, listener);
                        case "Encrypt" -> handleEncrypt((EncryptRequest) message, listener);
                        case "Decrypt" -> handleDecrypt((DecryptRequest) message, listener);
                        case "AsymmetricSign" -> handleAsymmetricSign((AsymmetricSignRequest) message, listener);
                        case "GetPublicKey" -> handleGetPublicKey((GetPublicKeyRequest) message, listener);
                        default -> listener.onClose(Status.UNIMPLEMENTED.withDescription(op), new Metadata());
                    }
                }
            };
        }

        @SuppressWarnings("unchecked")
        private <RespT> void handleCreateSecret(CreateSecretRequest req, ClientCall.Listener<RespT> listener) {
            String fullName = req.getParent() + "/secrets/" + req.getSecretId();
            StoredSecret created = new StoredSecret(fullName, req.getSecret().getLabelsMap());
            StoredSecret existing = secrets.putIfAbsent(fullName, created);
            if (existing != null) {
                listener.onClose(Status.ALREADY_EXISTS.withDescription(fullName + " already exists"), new Metadata());
                return;
            }
            listener.onMessage((RespT) Secret.newBuilder()
                    .setName(fullName)
                    .putAllLabels(created.labels)
                    .build());
            listener.onClose(Status.OK, new Metadata());
        }

        @SuppressWarnings("unchecked")
        private <RespT> void handleAddSecretVersion(
                AddSecretVersionRequest req, ClientCall.Listener<RespT> listener) {
            StoredSecret sec = secrets.get(req.getParent());
            if (sec == null) {
                listener.onClose(Status.NOT_FOUND.withDescription(req.getParent() + " not found"), new Metadata());
                return;
            }
            int verNum;
            synchronized (sec) {
                sec.versions.add(new StoredVersion(req.getPayload().getData().toByteArray(), SecretVersion.State.ENABLED));
                verNum = sec.versions.size();
            }
            listener.onMessage((RespT) SecretVersion.newBuilder()
                    .setName(req.getParent() + "/versions/" + verNum)
                    .setState(SecretVersion.State.ENABLED)
                    .build());
            listener.onClose(Status.OK, new Metadata());
        }

        @SuppressWarnings("unchecked")
        private <RespT> void handleGetSecret(GetSecretRequest req, ClientCall.Listener<RespT> listener) {
            StoredSecret sec = secrets.get(req.getName());
            if (sec == null) {
                listener.onClose(Status.NOT_FOUND.withDescription(req.getName() + " not found"), new Metadata());
                return;
            }
            Secret.Builder sb = Secret.newBuilder().setName(sec.name);
            synchronized (sec) {
                sb.putAllLabels(sec.labels);
                if (sec.expireTime != null) {
                    sb.setExpireTime(sec.expireTime);
                }
            }
            listener.onMessage((RespT) sb.build());
            listener.onClose(Status.OK, new Metadata());
        }

        @SuppressWarnings("unchecked")
        private <RespT> void handleUpdateSecret(UpdateSecretRequest req, ClientCall.Listener<RespT> listener) {
            String name = req.getSecret().getName();
            if (name.contains("readonly_--_meta")) {
                listener.onClose(Status.PERMISSION_DENIED.withDescription("update secret denied"), new Metadata());
                return;
            }
            StoredSecret sec = secrets.get(name);
            if (sec == null) {
                listener.onClose(Status.NOT_FOUND.withDescription(name + " not found"), new Metadata());
                return;
            }
            Secret.Builder sb = Secret.newBuilder().setName(name);
            synchronized (sec) {
                List<String> paths = req.getUpdateMask().getPathsList();
                if (paths.isEmpty() || paths.contains("labels")) {
                    sec.labels.clear();
                    sec.labels.putAll(req.getSecret().getLabelsMap());
                }
                if (paths.isEmpty() || paths.contains("expire_time")) {
                    sec.expireTime = req.getSecret().hasExpireTime() ? req.getSecret().getExpireTime() : null;
                }
                sb.putAllLabels(sec.labels);
                if (sec.expireTime != null) {
                    sb.setExpireTime(sec.expireTime);
                }
            }
            listener.onMessage((RespT) sb.build());
            listener.onClose(Status.OK, new Metadata());
        }

        @SuppressWarnings("unchecked")
        private <RespT> void handleDeleteSecret(DeleteSecretRequest req, ClientCall.Listener<RespT> listener) {
            StoredSecret removed = secrets.remove(req.getName());
            if (removed == null) {
                listener.onClose(Status.NOT_FOUND.withDescription(req.getName() + " not found"), new Metadata());
                return;
            }
            deleteSecretCalls.add(req.getName());
            listener.onMessage((RespT) Empty.getDefaultInstance());
            listener.onClose(Status.OK, new Metadata());
        }

        @SuppressWarnings("unchecked")
        private <RespT> void handleListSecretVersions(
                ListSecretVersionsRequest req, ClientCall.Listener<RespT> listener) {
            StoredSecret sec = secrets.get(req.getParent());
            if (sec == null) {
                listener.onClose(Status.NOT_FOUND.withDescription(req.getParent() + " not found"), new Metadata());
                return;
            }
            ListSecretVersionsResponse.Builder resp = ListSecretVersionsResponse.newBuilder();
            synchronized (sec) {
                for (int i = sec.versions.size() - 1; i >= 0; i--) {
                    StoredVersion sv = sec.versions.get(i);
                    resp.addVersions(SecretVersion.newBuilder()
                            .setName(req.getParent() + "/versions/" + (i + 1))
                            .setState(sv.state)
                            .build());
                }
            }
            listener.onMessage((RespT) resp.build());
            listener.onClose(Status.OK, new Metadata());
        }

        @SuppressWarnings("unchecked")
        private <RespT> void handleAccessSecretVersion(
                AccessSecretVersionRequest req, ClientCall.Listener<RespT> listener) {
            String fullName = req.getName();
            if (fullName.contains("/restricted/")) {
                listener.onClose(Status.PERMISSION_DENIED.withDescription("iam denied"), new Metadata());
                return;
            }
            int idx = fullName.lastIndexOf("/versions/");
            if (idx < 0) {
                listener.onClose(Status.INVALID_ARGUMENT.withDescription("bad version path"), new Metadata());
                return;
            }
            String secretName = fullName.substring(0, idx);
            String verRef = fullName.substring(idx + "/versions/".length());
            StoredSecret sec = secrets.get(secretName);
            if (sec == null) {
                listener.onClose(Status.NOT_FOUND.withDescription(fullName + " not found"), new Metadata());
                return;
            }
            byte[] found = null;
            synchronized (sec) {
                if ("latest".equals(verRef)) {
                    for (int i = sec.versions.size() - 1; i >= 0; i--) {
                        StoredVersion sv = sec.versions.get(i);
                        if (sv.state == SecretVersion.State.ENABLED) {
                            found = sv.data;
                            break;
                        }
                    }
                } else {
                    try {
                        int n = Integer.parseInt(verRef);
                        if (n >= 1 && n <= sec.versions.size()) {
                            StoredVersion sv = sec.versions.get(n - 1);
                            if (sv.state == SecretVersion.State.ENABLED) {
                                found = sv.data;
                            }
                        }
                    } catch (NumberFormatException ignored) {
                        found = null;
                    }
                }
            }
            if (found == null) {
                listener.onClose(Status.NOT_FOUND.withDescription(fullName + " not found"), new Metadata());
                return;
            }
            listener.onMessage((RespT) AccessSecretVersionResponse.newBuilder()
                    .setName(fullName)
                    .setPayload(SecretPayload.newBuilder().setData(ByteString.copyFrom(found)).build())
                    .build());
            listener.onClose(Status.OK, new Metadata());
        }

        @SuppressWarnings("unchecked")
        private <RespT> void handleEncrypt(EncryptRequest req, ClientCall.Listener<RespT> listener) {
            byte[] pt = req.getPlaintext().toByteArray();
            byte[] aad = req.getAdditionalAuthenticatedData().toByteArray();
            byte[] tag = computeKmsTag(req.getName(), aad, pt);
            byte[] ct = new byte[tag.length + pt.length];
            System.arraycopy(tag, 0, ct, 0, tag.length);
            System.arraycopy(pt, 0, ct, tag.length, pt.length);
            listener.onMessage((RespT) EncryptResponse.newBuilder()
                    .setName(req.getName())
                    .setCiphertext(ByteString.copyFrom(ct))
                    .build());
            listener.onClose(Status.OK, new Metadata());
        }

        @SuppressWarnings("unchecked")
        private <RespT> void handleDecrypt(DecryptRequest req, ClientCall.Listener<RespT> listener) {
            byte[] ct = req.getCiphertext().toByteArray();
            if (ct.length < 32) {
                listener.onClose(Status.INVALID_ARGUMENT.withDescription("corrupt ciphertext"), new Metadata());
                return;
            }
            byte[] tag = Arrays.copyOfRange(ct, 0, 32);
            byte[] pt = Arrays.copyOfRange(ct, 32, ct.length);
            byte[] expected = computeKmsTag(
                    req.getName(), req.getAdditionalAuthenticatedData().toByteArray(), pt);
            if (!MessageDigest.isEqual(tag, expected)) {
                listener.onClose(Status.INVALID_ARGUMENT.withDescription("AAD mismatch"), new Metadata());
                return;
            }
            listener.onMessage((RespT) DecryptResponse.newBuilder()
                    .setPlaintext(ByteString.copyFrom(pt))
                    .build());
            listener.onClose(Status.OK, new Metadata());
        }

        @SuppressWarnings("unchecked")
        private <RespT> void handleAsymmetricSign(
                AsymmetricSignRequest req, ClientCall.Listener<RespT> listener) {
            if (req.getName().contains("missing")) {
                listener.onClose(Status.NOT_FOUND.withDescription(req.getName() + " not found"), new Metadata());
                return;
            }
            signRequests.add(req);
            byte[] digestBytes;
            if (req.getDigest().hasSha512()) {
                digestBytes = req.getDigest().getSha512().toByteArray();
            } else if (req.getDigest().hasSha384()) {
                digestBytes = req.getDigest().getSha384().toByteArray();
            } else {
                digestBytes = req.getDigest().getSha256().toByteArray();
            }
            byte[] sig = computeKmsTag(req.getName(), "sig".getBytes(StandardCharsets.UTF_8), digestBytes);
            listener.onMessage((RespT) AsymmetricSignResponse.newBuilder()
                    .setName(req.getName())
                    .setSignature(ByteString.copyFrom(sig))
                    .build());
            listener.onClose(Status.OK, new Metadata());
        }

        @SuppressWarnings("unchecked")
        private <RespT> void handleGetPublicKey(GetPublicKeyRequest req, ClientCall.Listener<RespT> listener) {
            if (req.getName().contains("missing")) {
                listener.onClose(Status.NOT_FOUND.withDescription(req.getName() + " not found"), new Metadata());
                return;
            }
            listener.onMessage((RespT) PublicKey.newBuilder()
                    .setName(req.getName())
                    .setPem("-----BEGIN PUBLIC KEY-----\nMFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAEtest\n-----END PUBLIC KEY-----\n")
                    .build());
            listener.onClose(Status.OK, new Metadata());
        }
    }

    private record TestHarness(
            ManagedChannel channel,
            SecretManagerServiceClient sm,
            KeyManagementServiceClient kms,
            SecretsKmsBridgeClient baseClient,
            InMemoryGcpServer server)
            implements AutoCloseable {
        @Override
        public void close() {
            baseClient.close();
            sm.close();
            kms.close();
            channel.shutdownNow();
        }
    }

    private static TestHarness createHarness() {
        InMemoryGcpServer server = new InMemoryGcpServer();
        ManagedChannel ch = ManagedChannelBuilder.forAddress("127.0.0.1", 1)
                .usePlaintext()
                .intercept(server)
                .build();
        try {
            var tp = FixedTransportChannelProvider.create(GrpcTransportChannel.create(ch));
            SecretManagerServiceClient sm = SecretManagerServiceClient.create(
                    SecretManagerServiceSettings.newBuilder()
                            .setCredentialsProvider(NoCredentialsProvider.create())
                            .setTransportChannelProvider(tp)
                            .build());
            KeyManagementServiceClient kms = KeyManagementServiceClient.create(
                    KeyManagementServiceSettings.newBuilder()
                            .setCredentialsProvider(NoCredentialsProvider.create())
                            .setTransportChannelProvider(tp)
                            .build());
            SecretsKmsBridgeClient base = SecretsKmsBridgeClient.builder()
                    .secretManagerClient(sm)
                    .kmsClient(kms)
                    .projectId("test-project")
                    .build();
            return new TestHarness(ch, sm, kms, base, server);
        } catch (Exception e) {
            ch.shutdownNow();
            throw new IllegalStateException(e);
        }
    }

    @Test
    void rfc8785AadGkmsAppConfigIdAndPrincipalCacheIsolation() {
        byte[] a1 = SecretsKmsCrypto.canonicalAad(Map.of("z", "2", "a", "1"));
        byte[] a2 = SecretsKmsCrypto.canonicalAad(Map.of("a", "1", "z", "2"));
        assertArrayEquals(a1, a2);
        assertEquals("{\"a\":\"1\",\"z\":\"2\"}", new String(a1, StandardCharsets.UTF_8));

        byte[] wrapped = SecretsKmsCrypto.wrapGkms("k1", new byte[] {1, 2, 3});
        var unwrapped = SecretsKmsCrypto.unwrapGkms(wrapped);
        assertEquals("k1", unwrapped.keyName());
        assertArrayEquals(new byte[] {1, 2, 3}, unwrapped.ciphertext());
        assertThrows(IllegalArgumentException.class, () -> SecretsKmsCrypto.unwrapGkms(new byte[] {9, 9, 9}));

        var cache = new SecretsKmsCrypto.PrincipalCache<String>(new byte[32], 60_000L);
        cache.set("tenant-a@corp.com", "secretsmanager", "e2e/tenant-a-secret", "val-a", "AWSCURRENT");
        assertEquals("val-a", cache.get("tenant-a@corp.com", "secretsmanager", "e2e/tenant-a-secret", "AWSCURRENT"));
        assertNull(cache.get("tenant-b@corp.com", "secretsmanager", "e2e/tenant-a-secret", "AWSCURRENT"));
        cache.invalidateResource("secretsmanager", "e2e/tenant-a-secret");
        assertNull(cache.get("tenant-a@corp.com", "secretsmanager", "e2e/tenant-a-secret", "AWSCURRENT"));

        assertEquals("appconfig_--_app_3a_flag__nolbl__", SecretsKmsCrypto.appConfigSecretId("app:flag", null));
        assertEquals("appconfig_--_app_3a_flag__nolbl__", SecretsKmsCrypto.appConfigSecretId("app:flag", ""));
        assertEquals(
                "appconfig_--_app_3a_flag__lbl__prod_2f_v1",
                SecretsKmsCrypto.appConfigSecretId("app:flag", "prod/v1"));
        assertEquals(
                "appconfig_--_k_1f511___lbl__lbl_e9_",
                SecretsKmsCrypto.appConfigSecretId("k\uD83D\uDD11", "lbl\u00e9"));

        String longKey = "k".repeat(300);
        String truncated = SecretsKmsCrypto.appConfigSecretId(longKey, "prod");
        assertEquals(248, truncated.length());
        assertTrue(truncated.startsWith("appconfig_--_" + "k".repeat(217) + "__"));
        assertNotEquals(truncated, SecretsKmsCrypto.appConfigSecretId("x" + longKey.substring(1), "prod"));
    }

    @Test
    void zeroArgOfflineBuilderCloseEmitsZeroSevereLogs() {
        List<LogRecord> severe = new ArrayList<>();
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
        try (SecretsKmsBridgeClient client = SecretsKmsBridgeClient.builder().projectId("test-project").build()) {
            SecretsKmsBridgeClient caller = client.forAuditActor(
                    AuditActor.builder().actor("tenant-b-denied@corp.com").build());
            assertTrue(caller.effectiveAuditActor().isPresent());
        } finally {
            root.removeHandler(capture);
        }
        assertTrue(severe.isEmpty(), "Expected 0 SEVERE logs, got " + severe.size());
    }

    @Test
    void delegatesAuthToServerAndPropagatesAuditHeaders() {
        try (TestHarness h = createHarness()) {
            h.server().seedSecret(
                    "projects/test-project/secrets/e2e_--_tenant-a-secret",
                    "server-val".getBytes(StandardCharsets.UTF_8));
            SecretsKmsBridgeClient caller = h.baseClient().forAuditActor(
                    AuditActor.builder().actor("tenant-analytics-denied@corp.com").build());
            assertEquals("server-val", caller.getSecretValue("e2e/tenant-a-secret"));
            assertThrows(PermissionDeniedException.class, () -> caller.getSecretValue("restricted"));
            caller.deleteSecret("e2e/tenant-a-secret", true, null);
            byte[] ct = caller.kmsEncrypt(
                    "projects/test-project/locations/global/keyRings/r/cryptoKeys/k",
                    "pt".getBytes(StandardCharsets.UTF_8),
                    Map.of("a", "1"));
            assertArrayEquals("pt".getBytes(StandardCharsets.UTF_8), caller.kmsDecrypt(ct, Map.of("a", "1")));

            for (String op : List.of("AccessSecretVersion", "DeleteSecret", "Encrypt", "Decrypt")) {
                List<String> vals = h.server().capturedReasons.getOrDefault(op, List.of());
                assertTrue(
                        !vals.isEmpty() && vals.get(0).contains("tenant-analytics-denied@corp.com"),
                        "expected x-goog-request-reason on " + op + ", got " + vals);
            }
        }
    }

    @Test
    void secretsManagerLifecycleAwsPreviousSoftDeleteAndRestore() {
        try (TestHarness h = createHarness()) {
            SecretsKmsBridgeClient sm = h.baseClient().forAuditActor(
                    AuditActor.builder().actor("sm-ops@corp.com").build());

            var created = sm.createSecret("prod/db/pass", "v1-secret");
            assertEquals("prod/db/pass", created.name());
            assertEquals("1", created.versionId());
            assertTrue(created.arn().contains("prod/db/pass"));

            // Duplicate create fails with ResourceExistsException
            SecretsKmsBridgeException dupEx = assertThrows(
                    SecretsKmsBridgeException.class, () -> sm.createSecret("prod/db/pass", "v1-dup"));
            assertEquals("ResourceExistsException", dupEx.code());
            assertEquals(400, dupEx.statusCode());

            // Single version has no AWSPREVIOUS
            SecretsKmsBridgeException noPrev = assertThrows(
                    SecretsKmsBridgeException.class,
                    () -> sm.getSecretValue("prod/db/pass", null, "AWSPREVIOUS"));
            assertEquals("ResourceNotFoundException", noPrev.code());

            // Add v2 (enabled), v3 (disabled), v4 (enabled) -> AWSCURRENT=v4, AWSPREVIOUS=v2
            sm.putSecretValue("prod/db/pass", "v2-secret");
            sm.putSecretValue("prod/db/pass", "v3-disabled");
            h.server().setVersionState("projects/test-project/secrets/prod_--_db_--_pass", 2, SecretVersion.State.DISABLED);
            sm.putSecretValue("prod/db/pass", "v4-secret");

            assertEquals("v4-secret", sm.getSecretValue("prod/db/pass"));
            assertEquals("v2-secret", sm.getSecretValue("prod/db/pass", null, "AWSPREVIOUS"));
            assertEquals("v1-secret", sm.getSecretValue("prod/db/pass", "1", null));

            // Invalid recovery window -> InvalidParameterException
            SecretsKmsBridgeException lowWin = assertThrows(
                    SecretsKmsBridgeException.class, () -> sm.deleteSecret("prod/db/pass", false, 6));
            assertEquals("InvalidParameterException", lowWin.code());
            SecretsKmsBridgeException highWin = assertThrows(
                    SecretsKmsBridgeException.class, () -> sm.deleteSecret("prod/db/pass", false, 31));
            assertEquals("InvalidParameterException", highWin.code());
            SecretsKmsBridgeException conflictWin = assertThrows(
                    SecretsKmsBridgeException.class, () -> sm.deleteSecret("prod/db/pass", true, 7));
            assertEquals("InvalidParameterException", conflictWin.code());

            // Soft delete schedules expire_time and does NOT call DeleteSecret
            Instant delAt = sm.deleteSecret("prod/db/pass", false, 14);
            assertTrue(delAt.isAfter(Instant.now()));
            assertTrue(h.server().deleteSecretCalls.isEmpty());
            StoredSecret stored = h.server().secrets.get("projects/test-project/secrets/prod_--_db_--_pass");
            assertEquals("true", stored.labels.get("bridge_deleted"));
            assertNotNull(stored.expireTime);

            // Soft-deleted secret rejects reads & writes even on a forAuditActor clone
            SecretsKmsBridgeClient actorClone = sm.forAuditActor(
                    AuditActor.builder().actor("other@corp.com").build());
            SecretsKmsBridgeException readDeleted = assertThrows(
                    SecretsKmsBridgeException.class, () -> actorClone.getSecretValue("prod/db/pass"));
            assertEquals("InvalidRequestException", readDeleted.code());
            SecretsKmsBridgeException writeDeleted = assertThrows(
                    SecretsKmsBridgeException.class, () -> actorClone.putSecretValue("prod/db/pass", "v5"));
            assertEquals("InvalidRequestException", writeDeleted.code());

            // Restore clears scheduled deletion across shared map
            var restored = actorClone.restoreSecret("prod/db/pass");
            assertEquals("prod/db/pass", restored.name());
            assertNull(stored.expireTime);
            assertFalse(stored.labels.containsKey("bridge_deleted"));
            assertEquals("v4-secret", sm.getSecretValue("prod/db/pass"));

            // Force delete calls DeleteSecret immediately
            sm.deleteSecret("prod/db/pass", true, null);
            assertEquals(List.of("projects/test-project/secrets/prod_--_db_--_pass"), h.server().deleteSecretCalls);
            SecretsKmsBridgeException missing = assertThrows(
                    SecretsKmsBridgeException.class, () -> sm.getSecretValue("prod/db/pass"));
            assertEquals("ResourceNotFoundException", missing.code());

            for (String op : List.of("CreateSecret", "AddSecretVersion", "ListSecretVersions", "UpdateSecret", "DeleteSecret")) {
                List<String> reasons = h.server().capturedReasons.getOrDefault(op, List.of());
                assertFalse(reasons.isEmpty(), "Missing audit reason for " + op);
                assertTrue(reasons.stream().anyMatch(r -> r.contains("sm-ops@corp.com") || r.contains("other@corp.com")));
            }
        }
    }

    @Test
    void ssmPutGetDeleteParameterAndSecureStringGuards() {
        try (TestHarness h = createHarness()) {
            SecretsKmsBridgeClient ssm = h.baseClient().forAuditActor(
                    AuditActor.builder().actor("ssm-svc@corp.com").build());

            var putRes = ssm.putParameter("/app/prod/db-host", "db.internal");
            assertEquals(1, putRes.version());
            assertEquals("Standard", putRes.tier());

            // Overwrite=false -> ParameterAlreadyExists
            SecretsKmsBridgeException existsEx = assertThrows(
                    SecretsKmsBridgeException.class, () -> ssm.putParameter("/app/prod/db-host", "other"));
            assertEquals("ParameterAlreadyExists", existsEx.code());

            // Overwrite=true updates value and invalidates cache
            assertEquals("db.internal", ssm.getParameter("/app/prod/db-host").value());
            ssm.putParameter("/app/prod/db-host", "db2.internal", "String", true);
            var updated = ssm.getParameter("/app/prod/db-host");
            assertEquals("String", updated.type());
            assertEquals("db2.internal", updated.value());

            // StringList
            ssm.putParameter("/app/prod/cidrs", "10.0.0.0/16,10.1.0.0/16", "StringList", false);
            var listParam = ssm.getParameter("/app/prod/cidrs");
            assertEquals("StringList", listParam.type());
            assertEquals("10.0.0.0/16,10.1.0.0/16", listParam.value());

            // SecureString: cold client reads bridge_type label via GetSecret and rejects withDecryption=false
            ssm.putParameter("/app/prod/api-token", "top-secret-token", "SecureString", false);
            SecretsKmsBridgeClient coldClient = SecretsKmsBridgeClient.builder()
                    .secretManagerClient(h.sm())
                    .kmsClient(h.kms())
                    .projectId("test-project")
                    .build()
                    .forAuditActor(AuditActor.builder().actor("cold-reader@corp.com").build());

            SecretsKmsBridgeException rawSecureEx = assertThrows(
                    SecretsKmsBridgeException.class, () -> coldClient.getParameter("/app/prod/api-token", false));
            assertEquals("UnsupportedOperationException", rawSecureEx.code());
            assertEquals(400, rawSecureEx.statusCode());

            var decSecure = coldClient.getParameter("/app/prod/api-token", true);
            assertEquals("SecureString", decSecure.type());
            assertEquals("top-secret-token", decSecure.value());

            // Delete + NotFound
            ssm.deleteParameter("/app/prod/api-token");
            SecretsKmsBridgeException notFound = assertThrows(
                    SecretsKmsBridgeException.class, () -> ssm.getParameter("/app/prod/api-token", true));
            assertEquals("ParameterNotFound", notFound.code());
            assertEquals(404, notFound.statusCode());
            SecretsKmsBridgeException delMissing = assertThrows(
                    SecretsKmsBridgeException.class, () -> ssm.deleteParameter("/app/prod/api-token"));
            assertEquals("ParameterNotFound", delMissing.code());

            assertTrue(h.server().capturedReasons.getOrDefault("GetSecret", List.of()).stream()
                    .anyMatch(r -> r.contains("cold-reader@corp.com")));
        }
    }

    @Test
    void ssmOverwriteTypeTransitionUpdatesLabelAndEnforcesColdClientGuard() {
        try (TestHarness h = createHarness()) {
            SecretsKmsBridgeClient ssm = h.baseClient().forAuditActor(
                    AuditActor.builder().actor("ssm-writer@corp.com").build());

            ssm.putParameter("/app/prod/flip-type", "plain-v1", "String", false);
            ssm.putParameter("/app/prod/flip-type", "secret-v2", "SecureString", true);

            SecretsKmsBridgeClient coldClient = SecretsKmsBridgeClient.builder()
                    .secretManagerClient(h.sm())
                    .kmsClient(h.kms())
                    .projectId("test-project")
                    .build()
                    .forAuditActor(AuditActor.builder().actor("cold-flip-reader@corp.com").build());

            SecretsKmsBridgeException rawSecureEx = assertThrows(
                    SecretsKmsBridgeException.class, () -> coldClient.getParameter("/app/prod/flip-type", false));
            assertEquals("UnsupportedOperationException", rawSecureEx.code());
            assertEquals(400, rawSecureEx.statusCode());

            var decSecure = coldClient.getParameter("/app/prod/flip-type", true);
            assertEquals("SecureString", decSecure.type());
            assertEquals("secret-v2", decSecure.value());

            // Overwriting SecureString -> String updates bridge_type label back to string
            ssm.putParameter("/app/prod/flip-type", "plain-v3", "String", true);
            SecretsKmsBridgeClient coldClient2 = SecretsKmsBridgeClient.builder()
                    .secretManagerClient(h.sm())
                    .kmsClient(h.kms())
                    .projectId("test-project")
                    .build();
            var plainUpdated = coldClient2.getParameter("/app/prod/flip-type", false);
            assertEquals("String", plainUpdated.type());
            assertEquals("plain-v3", plainUpdated.value());

            // PermissionDenied on UpdateSecret during overwrite=true does not block addSecretVersion
            ssm.putParameter("/app/readonly/meta/p", "v1", "String", false);
            ssm.putParameter("/app/readonly/meta/p", "v2", "String", true);
            assertEquals("v2", ssm.getParameter("/app/readonly/meta/p", false).value());
        }
    }

    @Test
    void kmsGenerateDataKeySignAndAadErrors() throws Exception {
        try (TestHarness h = createHarness()) {
            SecretsKmsBridgeClient kms = h.baseClient().forAuditActor(
                    AuditActor.builder().actor("crypto-svc@corp.com").build());
            String keyName = "projects/test-project/locations/global/keyRings/app/cryptoKeys/cmek";
            Map<String, String> ctx = Map.of("tenant", "acme", "purpose", "dek");

            var dek256 = kms.kmsGenerateDataKey(keyName, "AES_256", ctx);
            assertEquals(32, dek256.plaintext().length);
            assertEquals(keyName, dek256.keyId());
            assertArrayEquals(dek256.plaintext(), kms.kmsDecrypt(dek256.ciphertextBlob(), ctx));

            var dek128 = kms.kmsGenerateDataKey(keyName, "AES_128", ctx);
            assertEquals(16, dek128.plaintext().length);
            assertArrayEquals(dek128.plaintext(), kms.kmsDecrypt(dek128.ciphertextBlob(), ctx));

            // AAD mismatch -> InvalidCiphertextException
            SecretsKmsBridgeException aadErr = assertThrows(
                    SecretsKmsBridgeException.class,
                    () -> kms.kmsDecrypt(dek256.ciphertextBlob(), Map.of("tenant", "wrong")));
            assertEquals("InvalidCiphertextException", aadErr.code());

            // Corrupt GKMS blob -> InvalidCiphertextException
            SecretsKmsBridgeException blobErr = assertThrows(
                    SecretsKmsBridgeException.class,
                    () -> kms.kmsDecrypt("not-gkms".getBytes(StandardCharsets.UTF_8), ctx));
            assertEquals("InvalidCiphertextException", blobErr.code());

            // kmsSign RAW + DIGEST across SHA-256, SHA-384, SHA-512
            byte[] payload = "sign-this-payload".getBytes(StandardCharsets.UTF_8);
            var sig256Raw = kms.kmsSign(keyName, payload, "RAW", "ECDSA_SHA_256");
            assertEquals(keyName, sig256Raw.keyId());
            assertEquals("ECDSA_SHA_256", sig256Raw.signingAlgorithm());
            assertTrue(sig256Raw.signature().length > 0);
            var lastReq = h.server().signRequests.get(h.server().signRequests.size() - 1);
            assertTrue(lastReq.getDigest().hasSha256());
            assertArrayEquals(
                    MessageDigest.getInstance("SHA-256").digest(payload),
                    lastReq.getDigest().getSha256().toByteArray());

            byte[] digest384 = MessageDigest.getInstance("SHA-384").digest(payload);
            var sig384Dig = kms.kmsSign(keyName, digest384, "DIGEST", "ECDSA_SHA_384");
            assertEquals("ECDSA_SHA_384", sig384Dig.signingAlgorithm());
            lastReq = h.server().signRequests.get(h.server().signRequests.size() - 1);
            assertTrue(lastReq.getDigest().hasSha384());
            assertArrayEquals(digest384, lastReq.getDigest().getSha384().toByteArray());

            var sig512Raw = kms.kmsSign(keyName, payload, "RAW", "RSA_SIGN_PSS_2048_SHA512");
            assertEquals("RSA_SIGN_PSS_2048_SHA512", sig512Raw.signingAlgorithm());
            lastReq = h.server().signRequests.get(h.server().signRequests.size() - 1);
            assertTrue(lastReq.getDigest().hasSha512());
            assertArrayEquals(
                    MessageDigest.getInstance("SHA-512").digest(payload),
                    lastReq.getDigest().getSha512().toByteArray());

            assertTrue(h.server().capturedReasons.getOrDefault("AsymmetricSign", List.of()).stream()
                    .anyMatch(r -> r.contains("crypto-svc@corp.com")));
        }
    }

    @Test
    void keyVaultSecretsKeysSigningAndCertificates() throws Exception {
        try (TestHarness h = createHarness()) {
            SecretsKmsBridgeClient kv = h.baseClient().forAuditActor(
                    AuditActor.builder().actor("kv-svc@corp.com").build());

            var s1 = kv.kvSetSecret("db-conn", "postgres://v1");
            assertEquals("db-conn", s1.name());
            assertEquals("postgres://v1", s1.value());
            kv.kvSetSecret("db-conn", "postgres://v2");
            assertEquals("postgres://v2", kv.kvGetSecret("db-conn").value());

            SecretsKmsBridgeException missingSec = assertThrows(
                    SecretsKmsBridgeException.class, () -> kv.kvGetSecret("does-not-exist"));
            assertEquals("SecretNotFound", missingSec.code());
            assertEquals(404, missingSec.statusCode());

            String keyName = "projects/test-project/locations/global/keyRings/kv/cryptoKeys/signing-key/cryptoKeyVersions/1";
            var pubKey = kv.kvGetKey(keyName);
            assertEquals(keyName, pubKey.name());
            assertTrue(pubKey.pem().contains("BEGIN PUBLIC KEY"));

            byte[] digest = MessageDigest.getInstance("SHA-256").digest("kv-msg".getBytes(StandardCharsets.UTF_8));
            byte[] sig = kv.kvSign(keyName, digest);
            assertTrue(sig.length > 0);

            String missingKeyName =
                    "projects/test-project/locations/global/keyRings/kv/cryptoKeys/missing-key/cryptoKeyVersions/1";
            SecretsKmsBridgeException missingGetKey = assertThrows(
                    SecretsKmsBridgeException.class, () -> kv.kvGetKey(missingKeyName));
            assertEquals("KeyNotFound", missingGetKey.code());
            assertEquals(404, missingGetKey.statusCode());

            SecretsKmsBridgeException missingSignKey = assertThrows(
                    SecretsKmsBridgeException.class, () -> kv.kvSign(missingKeyName, digest));
            assertEquals("KeyNotFound", missingSignKey.code());
            assertEquals(404, missingSignKey.statusCode());

            byte[] cerBytes = "DER-CERT-BYTES".getBytes(StandardCharsets.UTF_8);
            h.server().seedSecret("projects/test-project/secrets/cert_--_api-tls", cerBytes);
            var cert = kv.kvGetCertificate("api-tls");
            assertEquals("api-tls", cert.name());
            assertArrayEquals(cerBytes, cert.cer());
            assertArrayEquals(MessageDigest.getInstance("SHA-1").digest(cerBytes), cert.x5t());

            SecretsKmsBridgeException missingCert = assertThrows(
                    SecretsKmsBridgeException.class, () -> kv.kvGetCertificate("missing-cert"));
            assertEquals("CertificateNotFound", missingCert.code());
            assertEquals(404, missingCert.statusCode());

            for (String op : List.of("GetPublicKey", "AsymmetricSign", "AccessSecretVersion")) {
                assertTrue(
                        h.server().capturedReasons.getOrDefault(op, List.of()).stream()
                                .anyMatch(r -> r.contains("kv-svc@corp.com")),
                        "expected audit header on " + op);
            }
        }
    }

    @Test
    void appConfigCrudEtagsReadOnlyLocksAndNotFound() {
        try (TestHarness h = createHarness()) {
            SecretsKmsBridgeClient ac = h.baseClient().forAuditActor(
                    AuditActor.builder().actor("appconfig-svc@corp.com").build());

            var initial = ac.setConfigurationSetting(
                    new SecretsKmsBridgeClient.ConfigurationSetting(
                            "app:feature", "enabled", "prod", "text/plain", Map.of("team", "core")));
            assertEquals("app:feature", initial.key());
            assertEquals("enabled", initial.value());
            assertEquals("prod", initial.label());
            assertFalse(initial.etag().isBlank());
            assertFalse(initial.readOnly());
            assertEquals("core", initial.tags().get("team"));

            // Conditional GET matching ETag returns null (304 Not Modified)
            assertNull(ac.getConfigurationSetting("app:feature", "prod", initial.etag()));
            var fetched = ac.getConfigurationSetting("app:feature", "prod");
            assertNotNull(fetched);
            assertEquals("enabled", fetched.value());

            // Conditional SET with wrong ETag -> 412 PreconditionFailed
            SecretsKmsBridgeException badEtag = assertThrows(
                    SecretsKmsBridgeException.class,
                    () -> ac.setConfigurationSetting(
                            new SecretsKmsBridgeClient.ConfigurationSetting("app:feature", "v2", "prod"),
                            "wrong-etag"));
            assertEquals("PreconditionFailed", badEtag.code());
            assertEquals(412, badEtag.statusCode());

            // Conditional SET with matching ETag succeeds
            var updated = ac.setConfigurationSetting(
                    new SecretsKmsBridgeClient.ConfigurationSetting("app:feature", "disabled", "prod"),
                    initial.etag());
            assertEquals("disabled", updated.value());
            assertNotEquals(initial.etag(), updated.etag());

            // Lock setting -> readOnly 409 Conflict on write or delete
            var locked = ac.setReadOnly("app:feature", "prod", true);
            assertTrue(locked.readOnly());
            SecretsKmsBridgeException writeLocked = assertThrows(
                    SecretsKmsBridgeException.class,
                    () -> ac.setConfigurationSetting(
                            new SecretsKmsBridgeClient.ConfigurationSetting("app:feature", "v3", "prod")));
            assertEquals("Conflict", writeLocked.code());
            assertEquals(409, writeLocked.statusCode());

            SecretsKmsBridgeException deleteLocked = assertThrows(
                    SecretsKmsBridgeException.class, () -> ac.deleteConfigurationSetting("app:feature", "prod"));
            assertEquals("Conflict", deleteLocked.code());
            assertEquals(409, deleteLocked.statusCode());

            // Unlock and delete
            var unlocked = ac.setReadOnly("app:feature", "prod", false);
            assertFalse(unlocked.readOnly());
            assertTrue(ac.deleteConfigurationSetting("app:feature", "prod"));
            assertFalse(ac.deleteConfigurationSetting("app:feature", "prod"));

            SecretsKmsBridgeException missingGet = assertThrows(
                    SecretsKmsBridgeException.class, () -> ac.getConfigurationSetting("app:feature", "prod"));
            assertEquals("NotFound", missingGet.code());
            assertEquals(404, missingGet.statusCode());

            SecretsKmsBridgeException missingLock = assertThrows(
                    SecretsKmsBridgeException.class, () -> ac.setReadOnly("app:feature", "prod", true));
            assertEquals("NotFound", missingLock.code());
            assertEquals(404, missingLock.statusCode());
        }
    }

    @Test
    void builderRequiresProjectIdWhenNotConfigured() {
        if (System.getenv("GOOGLE_CLOUD_PROJECT") == null && System.getenv("GCP_PROJECT") == null) {
            assertThrows(IllegalArgumentException.class, () -> SecretsKmsBridgeClient.builder().build());
        }
    }
}
