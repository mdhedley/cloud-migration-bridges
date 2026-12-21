package io.github.mdhedley.cloudmigrationbridges.secretskms;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.api.gax.core.NoCredentialsProvider;
import com.google.api.gax.grpc.GrpcTransportChannel;
import com.google.api.gax.rpc.FixedTransportChannelProvider;
import com.google.api.gax.rpc.PermissionDeniedException;
import com.google.cloud.kms.v1.DecryptResponse;
import com.google.cloud.kms.v1.EncryptResponse;
import com.google.cloud.kms.v1.KeyManagementServiceClient;
import com.google.cloud.kms.v1.KeyManagementServiceSettings;
import com.google.cloud.secretmanager.v1.AccessSecretVersionRequest;
import com.google.cloud.secretmanager.v1.AccessSecretVersionResponse;
import com.google.cloud.secretmanager.v1.SecretManagerServiceClient;
import com.google.cloud.secretmanager.v1.SecretManagerServiceSettings;
import com.google.cloud.secretmanager.v1.SecretPayload;
import com.google.protobuf.ByteString;
import com.google.protobuf.Empty;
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
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.junit.jupiter.api.Test;

class SecretsKmsBridgeClientTest {
    @Test
    void rfc8785AadGkmsAndPrincipalCacheIsolation() {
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
    void delegatesAuthToServerAndPropagatesAuditHeaders() throws Exception {
        Map<String, List<String>> captured = new ConcurrentHashMap<>();
        Metadata.Key<String> reasonKey = Metadata.Key.of("x-goog-request-reason", Metadata.ASCII_STRING_MARSHALLER);
        ClientInterceptor recorder = new ClientInterceptor() {
            @Override
            public <ReqT, RespT> ClientCall<ReqT, RespT> interceptCall(
                    MethodDescriptor<ReqT, RespT> method, CallOptions callOptions, Channel next) {
                return new ClientCall<>() {
                    private Listener<RespT> listener;

                    @Override
                    public void start(Listener<RespT> responseListener, Metadata headers) {
                        this.listener = responseListener;
                        String reason = headers.get(reasonKey);
                        captured.computeIfAbsent(method.getBareMethodName(), k -> Collections.synchronizedList(new ArrayList<>()))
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
                        if ("AccessSecretVersion".equals(op)) {
                            AccessSecretVersionRequest req = (AccessSecretVersionRequest) message;
                            if (req.getName().contains("/restricted/")) {
                                listener.onClose(Status.PERMISSION_DENIED.withDescription("iam denied"), new Metadata());
                                return;
                            }
                            listener.onMessage((RespT) AccessSecretVersionResponse.newBuilder()
                                    .setName(req.getName())
                                    .setPayload(SecretPayload.newBuilder().setData(ByteString.copyFromUtf8("server-val")).build())
                                    .build());
                            listener.onClose(Status.OK, new Metadata());
                        } else if ("DeleteSecret".equals(op)) {
                            listener.onMessage((RespT) Empty.getDefaultInstance());
                            listener.onClose(Status.OK, new Metadata());
                        } else if ("Encrypt".equals(op)) {
                            listener.onMessage((RespT) EncryptResponse.newBuilder()
                                    .setCiphertext(ByteString.copyFromUtf8("ct"))
                                    .build());
                            listener.onClose(Status.OK, new Metadata());
                        } else if ("Decrypt".equals(op)) {
                            listener.onMessage((RespT) DecryptResponse.newBuilder()
                                    .setPlaintext(ByteString.copyFromUtf8("pt"))
                                    .build());
                            listener.onClose(Status.OK, new Metadata());
                        } else {
                            listener.onClose(Status.UNIMPLEMENTED.withDescription(op), new Metadata());
                        }
                    }
                };
            }
        };

        ManagedChannel ch = ManagedChannelBuilder.forAddress("127.0.0.1", 1)
                .usePlaintext()
                .intercept(recorder)
                .build();
        try {
            var tp = FixedTransportChannelProvider.create(GrpcTransportChannel.create(ch));
            try (SecretManagerServiceClient sm = SecretManagerServiceClient.create(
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
                            .build()) {
                SecretsKmsBridgeClient caller = base.forAuditActor(
                        AuditActor.builder().actor("tenant-analytics-denied@corp.com").build());
                assertEquals("server-val", caller.getSecretValue("e2e/tenant-a-secret"));
                assertThrows(PermissionDeniedException.class, () -> caller.getSecretValue("restricted"));
                caller.deleteSecret("e2e/tenant-a-secret", true, null);
                byte[] ct = caller.kmsEncrypt("projects/test-project/locations/global/keyRings/r/cryptoKeys/k",
                        "pt".getBytes(StandardCharsets.UTF_8), Map.of("a", "1"));
                assertArrayEquals("pt".getBytes(StandardCharsets.UTF_8), caller.kmsDecrypt(ct, Map.of("a", "1")));
            }
        } finally {
            ch.shutdownNow();
        }

        for (String op : List.of("AccessSecretVersion", "DeleteSecret", "Encrypt", "Decrypt")) {
            List<String> vals = captured.getOrDefault(op, List.of());
            assertTrue(!vals.isEmpty() && vals.get(0).contains("tenant-analytics-denied@corp.com"),
                    "expected x-goog-request-reason on " + op + ", got " + vals);
        }
    }

    @Test
    void builderRequiresProjectIdWhenNotConfigured() {
        if (System.getenv("GOOGLE_CLOUD_PROJECT") == null && System.getenv("GCP_PROJECT") == null) {
            assertThrows(IllegalArgumentException.class, () -> SecretsKmsBridgeClient.builder().build());
        }
    }
}
