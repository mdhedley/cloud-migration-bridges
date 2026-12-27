package io.github.mdhedley.cloudmigrationbridges.aws.dynamodb;

import static org.junit.jupiter.api.Assertions.*;

import com.google.api.core.ApiFuture;
import com.google.auth.Credentials;
import com.google.cloud.firestore.Firestore;
import com.google.cloud.firestore.FirestoreOptions;
import com.google.cloud.firestore.spi.v1.FirestoreRpc;
import com.google.firestore.v1.BatchGetDocumentsRequest;
import com.google.firestore.v1.BatchGetDocumentsResponse;
import com.google.firestore.v1.BeginTransactionRequest;
import com.google.firestore.v1.BeginTransactionResponse;
import com.google.firestore.v1.CommitRequest;
import com.google.firestore.v1.CommitResponse;
import com.google.firestore.v1.Document;
import com.google.firestore.v1.RollbackRequest;
import com.google.firestore.v1.RunQueryRequest;
import com.google.firestore.v1.RunQueryResponse;
import com.google.firestore.v1.StructuredQuery;
import com.google.firestore.v1.Value;
import com.google.firestore.v1.Write;
import com.google.firestore.v1.WriteResult;
import com.google.protobuf.ByteString;
import com.google.protobuf.Empty;
import com.google.protobuf.Timestamp;
import io.github.mdhedley.cloudmigrationbridges.core.AuditActor;
import io.github.mdhedley.cloudmigrationbridges.core.AuditContext;
import io.github.mdhedley.cloudmigrationbridges.core.AuditSanitizer;
import io.github.mdhedley.cloudmigrationbridges.core.AuditScope;
import io.github.mdhedley.cloudmigrationbridges.core.SchemaMode;
import io.grpc.Grpc;
import io.grpc.InsecureServerCredentials;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Server;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.ServerInterceptors;
import io.grpc.ServerServiceDefinition;
import io.grpc.Status;
import io.grpc.protobuf.ProtoUtils;
import io.grpc.stub.ServerCalls;
import io.grpc.stub.StreamObserver;
import io.opentelemetry.context.ContextKey;
import io.opentelemetry.context.Scope;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.junit.jupiter.api.Test;

class DynamoDbBridgeClientTest {
    private static final Logger TEST_LOGGER = Logger.getLogger(DynamoDbBridgeClientTest.class.getName());

    private static final class InMemoryBackend implements DynamoDbBridgeClient.DocumentStoreBackend {
        final Map<String, Map<String, Map<String, Object>>> cols = new ConcurrentHashMap<>();
        final List<String> recordedReasons = new ArrayList<>();

        @Override
        public Map<String, Object> get(String collection, String id) {
            DynamoDbBridgeClient.currentRequestReason().ifPresent(recordedReasons::add);
            Map<String, Object> d = cols.getOrDefault(collection, Map.of()).get(id);
            return d == null ? null : new LinkedHashMap<>(d);
        }

        @Override
        public void set(String collection, String id, Map<String, Object> fields) {
            DynamoDbBridgeClient.currentRequestReason().ifPresent(recordedReasons::add);
            cols.computeIfAbsent(collection, k -> new ConcurrentHashMap<>()).put(id, new LinkedHashMap<>(fields));
        }

        @Override
        public void delete(String collection, String id) {
            DynamoDbBridgeClient.currentRequestReason().ifPresent(recordedReasons::add);
            cols.getOrDefault(collection, Map.of()).remove(id);
        }

        @Override
        public synchronized <T> T runInTransaction(Function<DynamoDbBridgeClient.TxContext, T> fn) {
            List<Runnable> pending = new ArrayList<>();
            T res = fn.apply(new DynamoDbBridgeClient.TxContext() {
                @Override
                public Map<String, Object> get(String collection, String id) {
                    return InMemoryBackend.this.get(collection, id);
                }

                @Override
                public void set(String collection, String id, Map<String, Object> fields) {
                    pending.add(() -> InMemoryBackend.this.set(collection, id, fields));
                }

                @Override
                public void delete(String collection, String id) {
                    pending.add(() -> InMemoryBackend.this.delete(collection, id));
                }
            });
            for (Runnable op : pending) {
                op.run();
            }
            return res;
        }
    }

    private record CapturedRpc(
            String method, String requestReason, List<String> allHeaderValues, List<String> targets) {}

    private static final class FakeFirestoreHarness implements AutoCloseable {
        final List<CapturedRpc> captured = new CopyOnWriteArrayList<>();
        final Map<String, Document> storedDocs = new ConcurrentHashMap<>();
        final Set<String> abortOnceCommitTargets = ConcurrentHashMap.newKeySet();
        final AtomicInteger txSeq = new AtomicInteger();
        final Server server;

        FakeFirestoreHarness() throws Exception {
            Metadata.Key<String> reasonKey =
                    Metadata.Key.of(AuditSanitizer.METADATA_REQUEST_REASON, Metadata.ASCII_STRING_MARSHALLER);

            MethodDescriptor<CommitRequest, CommitResponse> commitDesc =
                    MethodDescriptor.<CommitRequest, CommitResponse>newBuilder()
                            .setType(MethodDescriptor.MethodType.UNARY)
                            .setFullMethodName("google.firestore.v1.Firestore/Commit")
                            .setRequestMarshaller(ProtoUtils.marshaller(CommitRequest.getDefaultInstance()))
                            .setResponseMarshaller(ProtoUtils.marshaller(CommitResponse.getDefaultInstance()))
                            .build();

            MethodDescriptor<BatchGetDocumentsRequest, BatchGetDocumentsResponse> batchGetDesc =
                    MethodDescriptor.<BatchGetDocumentsRequest, BatchGetDocumentsResponse>newBuilder()
                            .setType(MethodDescriptor.MethodType.SERVER_STREAMING)
                            .setFullMethodName("google.firestore.v1.Firestore/BatchGetDocuments")
                            .setRequestMarshaller(ProtoUtils.marshaller(BatchGetDocumentsRequest.getDefaultInstance()))
                            .setResponseMarshaller(ProtoUtils.marshaller(BatchGetDocumentsResponse.getDefaultInstance()))
                            .build();

            MethodDescriptor<BeginTransactionRequest, BeginTransactionResponse> beginTxDesc =
                    MethodDescriptor.<BeginTransactionRequest, BeginTransactionResponse>newBuilder()
                            .setType(MethodDescriptor.MethodType.UNARY)
                            .setFullMethodName("google.firestore.v1.Firestore/BeginTransaction")
                            .setRequestMarshaller(ProtoUtils.marshaller(BeginTransactionRequest.getDefaultInstance()))
                            .setResponseMarshaller(ProtoUtils.marshaller(BeginTransactionResponse.getDefaultInstance()))
                            .build();

            MethodDescriptor<RollbackRequest, Empty> rollbackDesc =
                    MethodDescriptor.<RollbackRequest, Empty>newBuilder()
                            .setType(MethodDescriptor.MethodType.UNARY)
                            .setFullMethodName("google.firestore.v1.Firestore/Rollback")
                            .setRequestMarshaller(ProtoUtils.marshaller(RollbackRequest.getDefaultInstance()))
                            .setResponseMarshaller(ProtoUtils.marshaller(Empty.getDefaultInstance()))
                            .build();

            MethodDescriptor<RunQueryRequest, RunQueryResponse> runQueryDesc =
                    MethodDescriptor.<RunQueryRequest, RunQueryResponse>newBuilder()
                            .setType(MethodDescriptor.MethodType.SERVER_STREAMING)
                            .setFullMethodName("google.firestore.v1.Firestore/RunQuery")
                            .setRequestMarshaller(ProtoUtils.marshaller(RunQueryRequest.getDefaultInstance()))
                            .setResponseMarshaller(ProtoUtils.marshaller(RunQueryResponse.getDefaultInstance()))
                            .build();

            ServerInterceptor captureInterceptor = new ServerInterceptor() {
                @Override
                public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
                        ServerCall<ReqT, RespT> call, Metadata headers, ServerCallHandler<ReqT, RespT> next) {
                    List<String> allHeaderValues = new ArrayList<>();
                    for (String key : headers.keys()) {
                        if (!key.endsWith(Metadata.BINARY_HEADER_SUFFIX)) {
                            Metadata.Key<String> k = Metadata.Key.of(key, Metadata.ASCII_STRING_MARSHALLER);
                            Iterable<String> vals = headers.getAll(k);
                            if (vals != null) {
                                vals.forEach(allHeaderValues::add);
                            }
                        }
                    }
                    String method = call.getMethodDescriptor().getFullMethodName();
                    String reason = headers.get(reasonKey);
                    List<String> targets = new CopyOnWriteArrayList<>();
                    CapturedRpc entry = new CapturedRpc(method, reason, allHeaderValues, targets);
                    captured.add(entry);
                    ServerCall.Listener<ReqT> delegate = next.startCall(call, headers);
                    return new ServerCall.Listener<>() {
                        @Override
                        public void onMessage(ReqT message) {
                            extractTargets(message, targets);
                            delegate.onMessage(message);
                        }

                        @Override
                        public void onHalfClose() {
                            delegate.onHalfClose();
                        }

                        @Override
                        public void onCancel() {
                            delegate.onCancel();
                        }

                        @Override
                        public void onComplete() {
                            delegate.onComplete();
                        }

                        @Override
                        public void onReady() {
                            delegate.onReady();
                        }
                    };
                }
            };

            ServerServiceDefinition fakeFirestoreService = ServerServiceDefinition.builder(
                            "google.firestore.v1.Firestore")
                    .addMethod(
                            commitDesc,
                            ServerCalls.asyncUnaryCall((CommitRequest request, StreamObserver<CommitResponse> obs) -> {
                                for (Write write : request.getWritesList()) {
                                    String name = write.hasUpdate() ? write.getUpdate().getName() : write.getDelete();
                                    if (!name.isEmpty() && abortOnceCommitTargets.remove(name)) {
                                        obs.onError(Status.ABORTED
                                                .withDescription("simulated contention for " + name)
                                                .asRuntimeException());
                                        return;
                                    }
                                }
                                CommitResponse.Builder resp = CommitResponse.newBuilder()
                                        .setCommitTime(Timestamp.newBuilder().setSeconds(1).build());
                                for (Write write : request.getWritesList()) {
                                    if (write.hasUpdate()) {
                                        storedDocs.put(write.getUpdate().getName(), write.getUpdate());
                                    } else if (write.hasDelete()) {
                                        storedDocs.remove(write.getDelete());
                                    }
                                    resp.addWriteResults(WriteResult.newBuilder()
                                            .setUpdateTime(Timestamp.newBuilder().setSeconds(1).build())
                                            .build());
                                }
                                obs.onNext(resp.build());
                                obs.onCompleted();
                            }))
                    .addMethod(
                            batchGetDesc,
                            ServerCalls.asyncServerStreamingCall(
                                    (BatchGetDocumentsRequest request,
                                            StreamObserver<BatchGetDocumentsResponse> obs) -> {
                                        for (String docName : request.getDocumentsList()) {
                                            Document doc = storedDocs.get(docName);
                                            if (doc != null) {
                                                obs.onNext(BatchGetDocumentsResponse.newBuilder()
                                                        .setFound(doc)
                                                        .setReadTime(Timestamp.newBuilder().setSeconds(1).build())
                                                        .build());
                                            } else {
                                                obs.onNext(BatchGetDocumentsResponse.newBuilder()
                                                        .setMissing(docName)
                                                        .setReadTime(Timestamp.newBuilder().setSeconds(1).build())
                                                        .build());
                                            }
                                        }
                                        obs.onCompleted();
                                    }))
                    .addMethod(
                            beginTxDesc,
                            ServerCalls.asyncUnaryCall(
                                    (BeginTransactionRequest request, StreamObserver<BeginTransactionResponse> obs) -> {
                                        obs.onNext(BeginTransactionResponse.newBuilder()
                                                .setTransaction(ByteString.copyFromUtf8("tx-" + txSeq.incrementAndGet()))
                                                .build());
                                        obs.onCompleted();
                                    }))
                    .addMethod(
                            rollbackDesc,
                            ServerCalls.asyncUnaryCall((RollbackRequest request, StreamObserver<Empty> obs) -> {
                                obs.onNext(Empty.getDefaultInstance());
                                obs.onCompleted();
                            }))
                    .addMethod(
                            runQueryDesc,
                            ServerCalls.asyncServerStreamingCall(
                                    (RunQueryRequest request, StreamObserver<RunQueryResponse> obs) -> {
                                        StructuredQuery query = request.getStructuredQuery();
                                        String collectionId = query.getFromCount() > 0
                                                ? query.getFrom(0).getCollectionId()
                                                : "";
                                        String needle = "/documents/" + collectionId + "/";
                                        boolean emitted = false;
                                        for (Map.Entry<String, Document> e : storedDocs.entrySet()) {
                                            if (!collectionId.isEmpty() && !e.getKey().contains(needle)) {
                                                continue;
                                            }
                                            if (matchesQueryFilter(e.getValue(), query)) {
                                                obs.onNext(RunQueryResponse.newBuilder()
                                                        .setDocument(e.getValue())
                                                        .setReadTime(Timestamp.newBuilder().setSeconds(1).build())
                                                        .build());
                                                emitted = true;
                                            }
                                        }
                                        if (!emitted) {
                                            obs.onNext(RunQueryResponse.newBuilder()
                                                    .setReadTime(Timestamp.newBuilder().setSeconds(1).build())
                                                    .build());
                                        }
                                        obs.onCompleted();
                                    }))
                    .build();

            this.server = Grpc.newServerBuilderForPort(0, InsecureServerCredentials.create())
                    .addService(ServerInterceptors.intercept(fakeFirestoreService, captureInterceptor))
                    .build()
                    .start();
        }

        int port() {
            return server.getPort();
        }

        private static void extractTargets(Object message, List<String> targets) {
            if (message instanceof CommitRequest commit) {
                for (Write w : commit.getWritesList()) {
                    if (w.hasUpdate()) {
                        targets.add(w.getUpdate().getName());
                    } else if (w.hasDelete()) {
                        targets.add(w.getDelete());
                    }
                }
            } else if (message instanceof BatchGetDocumentsRequest batchGet) {
                targets.addAll(batchGet.getDocumentsList());
            } else if (message instanceof RunQueryRequest runQuery) {
                targets.add(runQuery.getParent());
                if (runQuery.hasStructuredQuery()) {
                    for (StructuredQuery.CollectionSelector sel : runQuery.getStructuredQuery().getFromList()) {
                        targets.add(sel.getCollectionId());
                    }
                }
            }
        }

        private static boolean matchesQueryFilter(Document doc, StructuredQuery query) {
            if (!query.hasWhere() || !query.getWhere().hasFieldFilter()) {
                return true;
            }
            StructuredQuery.FieldFilter ff = query.getWhere().getFieldFilter();
            if (ff.getOp() != StructuredQuery.FieldFilter.Operator.EQUAL) {
                return true;
            }
            String field = ff.getField().getFieldPath();
            Value actual = doc.getFieldsMap().get(field);
            return ff.getValue().equals(actual);
        }

        @Override
        public void close() {
            server.shutdownNow();
            try {
                server.awaitTermination(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private static void assertAllCapturedHaveReasonAndNoSecret(
            List<CapturedRpc> rpcs, String secret, String contextLabel) {
        assertFalse(rpcs.isEmpty(), "expected non-empty captured RPCs for " + contextLabel);
        for (CapturedRpc rpc : rpcs) {
            assertNotNull(rpc.requestReason(), "missing x-goog-request-reason on " + rpc.method() + " (" + contextLabel + ")");
            assertFalse(rpc.requestReason().isBlank(), "blank x-goog-request-reason on " + rpc.method() + " (" + contextLabel + ")");
            assertTrue(
                    rpc.requestReason().contains("src=dynamodb."),
                    "missing src=dynamodb. in '" + rpc.requestReason() + "' on " + rpc.method() + " (" + contextLabel + ")");
            for (String headerVal : rpc.allHeaderValues()) {
                assertFalse(headerVal.contains(secret), "oidcToken leaked on gRPC wire (" + contextLabel + ")");
            }
        }
    }

    private static DynamoDbBridgeClient openModeClient(String mode, int port) {
        return switch (mode) {
            case "standard" -> DynamoDbBridgeClient.builder()
                    .projectId("test-proj")
                    .firestoreEndpoint("127.0.0.1:" + port, true)
                    .build();
            case "emulator-127" -> DynamoDbBridgeClient.builder()
                    .projectId("test-proj")
                    .emulatorHost("127.0.0.1:" + port)
                    .build();
            case "emulator-localhost" -> DynamoDbBridgeClient.builder()
                    .projectId("test-proj")
                    .emulatorHost("localhost:" + port)
                    .build();
            default -> throw new IllegalArgumentException("Unknown mode: " + mode);
        };
    }

    @Test
    void nativeFirestoreClientInstantiatedOfflineAndWireRequestReasonPropagatedPerRpc() throws Exception {
        String secret = "java-oidc-secret-token";
        AuditActor alice = AuditActor.builder().actor("alice@corp.com").oidcToken(secret).build();
        AuditActor bob = AuditActor.builder().actor("bob@corp.com").oidcToken(secret).build();
        AuditActor carol = AuditActor.builder().actor("carol@corp.com").oidcToken(secret).build();
        assertFalse(alice.toString().contains(secret));

        try (FakeFirestoreHarness harness = new FakeFirestoreHarness()) {
            int port = harness.port();

            // Verify standard (OAuth2Credentials + InstantiatingGrpcChannelProvider) AND emulator (127.0.0.1 & localhost).
            for (String mode : List.of("standard", "emulator-127", "emulator-localhost")) {
                harness.captured.clear();
                harness.storedDocs.clear();

                try (DynamoDbBridgeClient client = openModeClient(mode, port)) {
                    Firestore fs = client.nativeClient(Firestore.class);
                    assertNotNull(fs);
                    assertEquals(SchemaMode.BILINGUAL_NATIVE, client.schemaMode());

                    // 1. Simple putItem (/Commit) & getItem (/BatchGetDocuments)
                    try (AuditScope scope = client.withAuditActor(alice)) {
                        assertEquals("alice@corp.com", scope.actor().actor());
                        client.putItem("Orders", Map.of(
                                "PK", DynamoAttributeValue.fromS("WIRE1"),
                                "SK", DynamoAttributeValue.fromS("1"),
                                "v", DynamoAttributeValue.fromN("42")));
                        Map<String, DynamoAttributeValue> got = client.getItem("Orders", Map.of(
                                "PK", DynamoAttributeValue.fromS("WIRE1"),
                                "SK", DynamoAttributeValue.fromS("1")));
                        assertNotNull(got);
                        assertEquals("42", got.get("v").n());
                    }

                    // Dynamic actor switching on the SAME client.
                    try (AuditScope bobScope = client.withAuditActor(bob)) {
                        assertEquals("bob@corp.com", bobScope.actor().actor());
                        client.getItem("Orders", Map.of(
                                "PK", DynamoAttributeValue.fromS("WIRE1"),
                                "SK", DynamoAttributeValue.fromS("1")));
                        client.deleteItem("Orders", Map.of(
                                "PK", DynamoAttributeValue.fromS("WIRE1"),
                                "SK", DynamoAttributeValue.fromS("1")));
                    }

                    // Unscoped call must NOT leak prior ThreadLocal actor.
                    assertNull(client.getItem("Orders", Map.of(
                            "PK", DynamoAttributeValue.fromS("WIRE1"),
                            "SK", DynamoAttributeValue.fromS("1"))));

                    assertEquals(5, harness.captured.size(), mode);
                    assertTrue(harness.captured.get(0).method().endsWith("/Commit"), mode);
                    assertTrue(harness.captured.get(0).requestReason().contains("actor=alice@corp.com"), mode);
                    assertTrue(harness.captured.get(0).requestReason().contains("src=dynamodb.PutItem"), mode);
                    assertTrue(harness.captured.get(1).method().endsWith("/BatchGetDocuments"), mode);
                    assertTrue(harness.captured.get(1).requestReason().contains("actor=alice@corp.com"), mode);
                    assertTrue(harness.captured.get(1).requestReason().contains("src=dynamodb.GetItem"), mode);
                    assertTrue(harness.captured.get(2).requestReason().contains("actor=bob@corp.com"), mode);
                    assertTrue(harness.captured.get(2).requestReason().contains("src=dynamodb.GetItem"), mode);
                    assertTrue(harness.captured.get(3).method().endsWith("/Commit"), mode);
                    assertTrue(harness.captured.get(3).requestReason().contains("actor=bob@corp.com"), mode);
                    assertTrue(harness.captured.get(3).requestReason().contains("src=dynamodb.DeleteItem"), mode);
                    assertFalse(harness.captured.get(4).requestReason().contains("actor="), mode);
                    assertTrue(harness.captured.get(4).requestReason().contains("src=dynamodb.GetItem"), mode);
                    assertAllCapturedHaveReasonAndNoSecret(harness.captured, secret, mode + ":simple");

                    // 2. Conditional putItem("attribute_not_exists(PK)") — SUCCESS (/BeginTransaction, /BatchGetDocuments, /Commit)
                    harness.captured.clear();
                    try (AuditScope scope = client.withAuditActor(alice)) {
                        assertEquals("alice@corp.com", scope.actor().actor());
                        client.putItem(
                                "Orders",
                                Map.of("PK", DynamoAttributeValue.fromS("COND_OK"), "v", DynamoAttributeValue.fromN("1")),
                                "attribute_not_exists(PK)");
                    }
                    assertAllCapturedHaveReasonAndNoSecret(harness.captured, secret, mode + ":cond-ok");
                    assertEquals(
                            List.of(
                                    "google.firestore.v1.Firestore/BeginTransaction",
                                    "google.firestore.v1.Firestore/BatchGetDocuments",
                                    "google.firestore.v1.Firestore/Commit"),
                            harness.captured.stream().map(CapturedRpc::method).toList(),
                            mode);
                    assertTrue(harness.captured.stream()
                            .allMatch(r -> r.requestReason().contains("actor=alice@corp.com")
                                    && r.requestReason().contains("src=dynamodb.PutItem")),
                            mode);

                    // 3. Conditional putItem("attribute_not_exists(PK)") — ROLLBACK (/BeginTransaction, /BatchGetDocuments, /Rollback)
                    harness.captured.clear();
                    try (AuditScope scope = client.withAuditActor(bob)) {
                        assertEquals("bob@corp.com", scope.actor().actor());
                        assertThrows(DynamoDbBridgeException.ConditionalCheckFailedException.class, () ->
                                client.putItem(
                                        "Orders",
                                        Map.of("PK", DynamoAttributeValue.fromS("COND_OK"), "v", DynamoAttributeValue.fromN("2")),
                                        "attribute_not_exists(PK)"));
                    }
                    assertAllCapturedHaveReasonAndNoSecret(harness.captured, secret, mode + ":cond-rollback");
                    assertEquals(
                            List.of(
                                    "google.firestore.v1.Firestore/BeginTransaction",
                                    "google.firestore.v1.Firestore/BatchGetDocuments",
                                    "google.firestore.v1.Firestore/Rollback"),
                            harness.captured.stream().map(CapturedRpc::method).toList(),
                            mode);
                    assertTrue(harness.captured.stream()
                            .allMatch(r -> r.requestReason().contains("actor=bob@corp.com")
                                    && r.requestReason().contains("src=dynamodb.PutItem")),
                            mode);

                    // 4. transactWritePuts — SUCCESS & TransactionCanceledException ROLLBACK & retry on ABORTED
                    harness.captured.clear();
                    String retryDoc = "projects/test-proj/databases/(default)/documents/Orders/TX_A";
                    harness.abortOnceCommitTargets.add(retryDoc);
                    try (AuditScope scope = client.withAuditActor(alice)) {
                        assertEquals("alice@corp.com", scope.actor().actor());
                        client.transactWritePuts(
                                List.of(
                                        new DynamoDbBridgeClient.TransactPut(
                                                "Orders",
                                                Map.of("PK", DynamoAttributeValue.fromS("TX_A"), "v", DynamoAttributeValue.fromN("10")),
                                                "attribute_not_exists(PK)"),
                                        new DynamoDbBridgeClient.TransactPut(
                                                "Orders",
                                                Map.of("PK", DynamoAttributeValue.fromS("TX_B"), "v", DynamoAttributeValue.fromN("20")),
                                                "attribute_not_exists(PK)")),
                                null);
                    }
                    assertAllCapturedHaveReasonAndNoSecret(harness.captured, secret, mode + ":tx-ok-retry");
                    assertTrue(harness.captured.stream().anyMatch(r -> r.method().endsWith("/BeginTransaction")), mode);
                    assertTrue(harness.captured.stream().anyMatch(r -> r.method().endsWith("/BatchGetDocuments")), mode);
                    assertTrue(harness.captured.stream().anyMatch(r -> r.method().endsWith("/Rollback")), mode);
                    assertTrue(harness.captured.stream().anyMatch(r -> r.method().endsWith("/Commit")), mode);
                    assertTrue(harness.captured.stream()
                            .allMatch(r -> r.requestReason().contains("actor=alice@corp.com")
                                    && r.requestReason().contains("src=dynamodb.TransactWriteItems")),
                            mode);

                    harness.captured.clear();
                    try (AuditScope scope = client.withAuditActor(bob)) {
                        assertEquals("bob@corp.com", scope.actor().actor());
                        assertThrows(DynamoDbBridgeException.TransactionCanceledException.class, () ->
                                client.transactWritePuts(
                                        List.of(
                                                new DynamoDbBridgeClient.TransactPut(
                                                        "Orders",
                                                        Map.of("PK", DynamoAttributeValue.fromS("TX_NEW"), "v", DynamoAttributeValue.fromN("1")),
                                                        null),
                                                new DynamoDbBridgeClient.TransactPut(
                                                        "Orders",
                                                        Map.of("PK", DynamoAttributeValue.fromS("TX_A"), "v", DynamoAttributeValue.fromN("99")),
                                                        "attribute_not_exists(PK)")),
                                        null));
                    }
                    assertAllCapturedHaveReasonAndNoSecret(harness.captured, secret, mode + ":tx-rollback");
                    assertTrue(harness.captured.stream().anyMatch(r -> r.method().endsWith("/BeginTransaction")), mode);
                    assertTrue(harness.captured.stream().anyMatch(r -> r.method().endsWith("/BatchGetDocuments")), mode);
                    assertTrue(harness.captured.stream().anyMatch(r -> r.method().endsWith("/Rollback")), mode);
                    assertFalse(harness.captured.stream().anyMatch(r -> r.method().endsWith("/Commit")), mode);
                    assertTrue(harness.captured.stream()
                            .allMatch(r -> r.requestReason().contains("actor=bob@corp.com")
                                    && r.requestReason().contains("src=dynamodb.TransactWriteItems")),
                            mode);

                    // 5. nativeClient(Firestore.class) RunQuery & RunTransaction inside withAuditActor(...) and forAuditActor(...)
                    harness.captured.clear();
                    try (AuditScope scope = client.withAuditActor(alice)) {
                        assertEquals("alice@corp.com", scope.actor().actor());
                        var snap = fs.collection("Orders").whereEqualTo("v", 1L).get().get();
                        assertFalse(snap.isEmpty(), mode);
                    }
                    assertEquals(1, harness.captured.size(), mode);
                    assertTrue(harness.captured.get(0).method().endsWith("/RunQuery"), mode);
                    assertTrue(harness.captured.get(0).requestReason().contains("actor=alice@corp.com"), mode);
                    assertTrue(harness.captured.get(0).requestReason().contains("src=dynamodb.NativeFirestore"), mode);
                    assertAllCapturedHaveReasonAndNoSecret(harness.captured, secret, mode + ":native-withAuditActor");

                    // withAuditActor(actor, Supplier) across nativeClient().runTransaction async executor hop
                    harness.captured.clear();
                    String txVal = client.withAuditActor(bob, () -> {
                        try {
                            return fs.runTransaction(ftx -> {
                                var d = ftx.get(fs.collection("Orders").document("COND_OK")).get();
                                return d.getString("PK");
                            }).get();
                        } catch (Exception e) {
                            throw new RuntimeException(e);
                        }
                    });
                    assertEquals("COND_OK", txVal);
                    assertAllCapturedHaveReasonAndNoSecret(harness.captured, secret, mode + ":native-supplier-tx");
                    assertTrue(harness.captured.stream()
                            .allMatch(r -> r.requestReason().contains("actor=bob@corp.com")
                                    && r.requestReason().contains("src=dynamodb.NativeFirestore")),
                            mode);

                    // forAuditActor(alice) + nativeClient() RunQuery & RunTransaction; closing child does NOT close parent!
                    harness.captured.clear();
                    try (DynamoDbBridgeClient aliceClient = client.forAuditActor(alice)) {
                        Firestore aliceFs = aliceClient.nativeClient(Firestore.class);
                        var qSnap = aliceFs.collection("Orders").whereEqualTo("v", 1L).get().get();
                        assertFalse(qSnap.isEmpty(), mode);
                        String pk = aliceFs.runTransaction(ftx ->
                                ftx.get(aliceFs.collection("Orders").document("COND_OK")).get().getString("PK")).get();
                        assertEquals("COND_OK", pk);
                    }
                    assertAllCapturedHaveReasonAndNoSecret(harness.captured, secret, mode + ":forAuditActor-native");
                    assertTrue(harness.captured.stream().anyMatch(r -> r.method().endsWith("/RunQuery")), mode);
                    assertTrue(harness.captured.stream().anyMatch(r -> r.method().endsWith("/BeginTransaction")), mode);
                    assertTrue(harness.captured.stream().anyMatch(r -> r.method().endsWith("/BatchGetDocuments")), mode);
                    assertTrue(harness.captured.stream().anyMatch(r -> r.method().endsWith("/Commit")), mode);
                    assertTrue(harness.captured.stream()
                            .allMatch(r -> r.requestReason().contains("actor=alice@corp.com")
                                    && r.requestReason().contains("src=dynamodb.NativeFirestore")),
                            mode);

                    // Parent client channel MUST still be open after aliceClient.close()!
                    harness.captured.clear();
                    Map<String, DynamoAttributeValue> postChild = client.getItem(
                            "Orders", Map.of("PK", DynamoAttributeValue.fromS("COND_OK")));
                    assertNotNull(postChild);
                    assertEquals(1, harness.captured.size(), mode);
                    assertFalse(harness.captured.get(0).requestReason().contains("actor="), mode);

                    // 5b. try (AuditScope) + nativeClient().runTransaction() WITH Status.ABORTED retry + Rollback
                    harness.captured.clear();
                    String scopeRetryDoc = "projects/test-proj/databases/(default)/documents/Orders/SCOPE_TX";
                    harness.abortOnceCommitTargets.add(scopeRetryDoc);
                    try (AuditScope scope = client.withAuditActor(alice)) {
                        assertEquals("alice@corp.com", scope.actor().actor());
                        String res = fs.runTransaction(ftx -> {
                            var snap = ftx.get(fs.collection("Orders").document("COND_OK")).get();
                            ftx.set(
                                    fs.collection("Orders").document("SCOPE_TX"),
                                    Map.of("PK", "SCOPE_TX", "from", snap.getString("PK")));
                            return snap.getString("PK");
                        }).get();
                        assertEquals("COND_OK", res);
                    }
                    assertTrue(client.effectiveAuditActor().isEmpty(), mode);
                    assertNull(DynamoDbBridgeClient.AUDIT_ACTOR_CONTEXT_KEY.get(), mode + ":650");
                    assertAllCapturedHaveReasonAndNoSecret(harness.captured, secret, mode + ":auditScope-native-tx-retry");
                    assertTrue(harness.captured.stream().anyMatch(r -> r.method().endsWith("/BeginTransaction")), mode);
                    assertTrue(harness.captured.stream().anyMatch(r -> r.method().endsWith("/BatchGetDocuments")), mode);
                    assertTrue(harness.captured.stream().anyMatch(r -> r.method().endsWith("/Rollback")), mode);
                    assertTrue(harness.captured.stream().anyMatch(r -> r.method().endsWith("/Commit")), mode);
                    assertTrue(harness.captured.stream()
                            .allMatch(r -> r.requestReason().contains("actor=alice@corp.com")
                                    && r.requestReason().contains("src=dynamodb.NativeFirestore")),
                            mode);

                    // AuditScope + nativeClient().runTransaction() exception rollback cleans up Context
                    harness.captured.clear();
                    try (AuditScope scope = client.withAuditActor(alice)) {
                        assertEquals("alice@corp.com", scope.actor().actor());
                        assertThrows(ExecutionException.class, () -> fs.runTransaction(ftx -> {
                            ftx.get(fs.collection("Orders").document("COND_OK")).get();
                            throw new IllegalStateException("abort-tx");
                        }).get());
                    }
                    assertTrue(client.effectiveAuditActor().isEmpty(), mode);
                    assertAllCapturedHaveReasonAndNoSecret(harness.captured, secret, mode + ":auditScope-native-tx-rollback");
                    assertTrue(harness.captured.stream().anyMatch(r -> r.method().endsWith("/BeginTransaction")), mode);
                    assertTrue(harness.captured.stream().anyMatch(r -> r.method().endsWith("/BatchGetDocuments")), mode);
                    assertTrue(harness.captured.stream().anyMatch(r -> r.method().endsWith("/Rollback")), mode);
                    assertFalse(harness.captured.stream().anyMatch(r -> r.method().endsWith("/Commit")), mode);
                    assertTrue(harness.captured.stream()
                            .allMatch(r -> r.requestReason().contains("actor=alice@corp.com")
                                    && r.requestReason().contains("src=dynamodb.NativeFirestore")),
                            mode);

                    // 5c. Nested AuditScope inside withAuditActor(alice, Supplier): carol wins, alice restored
                    harness.captured.clear();
                    client.withAuditActor(alice, () -> {
                        try (AuditScope inner = client.withAuditActor(carol)) {
                            assertEquals("carol@corp.com", inner.actor().actor());
                            String innerRes = fs.runTransaction(ftx -> {
                                var d = ftx.get(fs.collection("Orders").document("COND_OK")).get();
                                ftx.set(fs.collection("Orders").document("NESTED_CAROL"), Map.of("PK", "NESTED_CAROL"));
                                return d.getString("PK");
                            }).get();
                            assertEquals("COND_OK", innerRes);
                        } catch (Exception e) {
                            throw new RuntimeException(e);
                        }
                        assertAllCapturedHaveReasonAndNoSecret(harness.captured, secret, mode + ":nested-carol");
                        assertTrue(harness.captured.stream()
                                .allMatch(r -> r.requestReason().contains("actor=carol@corp.com")
                                        && !r.requestReason().contains("alice@corp.com")
                                        && r.requestReason().contains("src=dynamodb.NativeFirestore")),
                                mode);

                        harness.captured.clear();
                        try {
                            String outerRes = fs.runTransaction(ftx -> {
                                var d = ftx.get(fs.collection("Orders").document("COND_OK")).get();
                                ftx.set(fs.collection("Orders").document("RESTORED_ALICE"), Map.of("PK", "RESTORED_ALICE"));
                                return d.getString("PK");
                            }).get();
                            assertEquals("COND_OK", outerRes);
                        } catch (Exception e) {
                            throw new RuntimeException(e);
                        }
                        return null;
                    });
                    assertTrue(client.effectiveAuditActor().isEmpty(), mode);
                    assertNull(DynamoDbBridgeClient.AUDIT_ACTOR_CONTEXT_KEY.get(), mode + ":717");
                    assertTrue(harness.captured.stream()
                            .allMatch(r -> r.requestReason().contains("actor=alice@corp.com")
                                    && !r.requestReason().contains("carol@corp.com")
                                    && r.requestReason().contains("src=dynamodb.NativeFirestore")),
                            mode);

                    // 5d. AuditScope inside forAuditActor(bob): alice wins, bob restored
                    try (DynamoDbBridgeClient bobClient = client.forAuditActor(bob)) {
                        Firestore bobFs = bobClient.nativeClient(Firestore.class);
                        harness.captured.clear();
                        try (AuditScope inner = bobClient.withAuditActor(alice)) {
                            assertEquals("alice@corp.com", inner.actor().actor());
                            String innerRes = bobFs.runTransaction(ftx -> {
                                var d = ftx.get(bobFs.collection("Orders").document("COND_OK")).get();
                                ftx.set(bobFs.collection("Orders").document("BOB_OVERRIDE"), Map.of("PK", "BOB_OVERRIDE"));
                                return d.getString("PK");
                            }).get();
                            assertEquals("COND_OK", innerRes);
                        }
                        assertNull(DynamoDbBridgeClient.AUDIT_ACTOR_CONTEXT_KEY.get(), mode + " post-inner key");
                        assertEquals(Optional.of(bob), bobClient.effectiveAuditActor(), mode + " post-inner eff");
                        assertAllCapturedHaveReasonAndNoSecret(harness.captured, secret, mode + ":forAuditActor-inner-alice");
                        assertTrue(harness.captured.stream().anyMatch(r -> r.method().endsWith("/Commit")), mode);
                        assertTrue(harness.captured.stream()
                                .allMatch(r -> r.requestReason().contains("actor=alice@corp.com")
                                        && !r.requestReason().contains("bob@corp.com")
                                        && r.requestReason().contains("src=dynamodb.NativeFirestore")),
                                mode);

                        harness.captured.clear();
                        String restoredRes = bobFs.runTransaction(ftx -> {
                            var d = ftx.get(bobFs.collection("Orders").document("COND_OK")).get();
                            ftx.set(bobFs.collection("Orders").document("BOB_RESTORED"), Map.of("PK", "BOB_RESTORED"));
                            return d.getString("PK");
                        }).get();
                        assertEquals("COND_OK", restoredRes);
                        assertAllCapturedHaveReasonAndNoSecret(harness.captured, secret, mode + ":forAuditActor-restored-bob");
                        assertTrue(harness.captured.stream().anyMatch(r -> r.method().endsWith("/Commit")), mode);
                        assertTrue(harness.captured.stream()
                                .allMatch(r -> r.requestReason().contains("actor=bob@corp.com")
                                        && !r.requestReason().contains("alice@corp.com")
                                        && r.requestReason().contains("src=dynamodb.NativeFirestore")),
                                () -> mode + " captured=" + harness.captured);
                    }
                }
            }

            // 6. Concurrent multi-thread execution (8 threads x 5 iterations switching alice, bob, and unscoped)
            for (String mode : List.of("standard", "emulator-127", "emulator-localhost")) {
                harness.captured.clear();
                harness.storedDocs.clear();

                try (DynamoDbBridgeClient client = openModeClient(mode, port);
                     DynamoDbBridgeClient bobClient = client.forAuditActor(bob)) {
                    int threads = 8;
                    int iterations = 5;
                    ExecutorService pool = Executors.newFixedThreadPool(threads);
                    CountDownLatch startGate = new CountDownLatch(1);
                    List<Future<?>> futures = new ArrayList<>();
                    try {
                        for (int t = 0; t < threads; t++) {
                            final int tid = t;
                            futures.add(pool.submit(() -> {
                                startGate.await();
                                for (int iter = 0; iter < iterations; iter++) {
                                    int kind = (tid + iter) % 3;
                                    String pkBase = switch (kind) {
                                        case 0 -> "ALICE_" + tid + "_" + iter;
                                        case 1 -> "BOB_" + tid + "_" + iter;
                                        default -> "UNSCOPED_" + tid + "_" + iter;
                                    };
                                    Runnable runIter = () -> {
                                        DynamoDbBridgeClient targetClient = (kind == 1) ? bobClient : client;
                                        // Conditional put success
                                        targetClient.putItem(
                                                "Orders",
                                                Map.of("PK", DynamoAttributeValue.fromS(pkBase), "v", DynamoAttributeValue.fromN("1")),
                                                "attribute_not_exists(PK)");
                                        // Conditional put rollback
                                        assertThrows(DynamoDbBridgeException.ConditionalCheckFailedException.class, () ->
                                                targetClient.putItem(
                                                        "Orders",
                                                        Map.of("PK", DynamoAttributeValue.fromS(pkBase), "v", DynamoAttributeValue.fromN("2")),
                                                        "attribute_not_exists(PK)"));
                                        // TransactWrite success
                                        targetClient.transactWritePuts(
                                                List.of(new DynamoDbBridgeClient.TransactPut(
                                                        "Orders",
                                                        Map.of("PK", DynamoAttributeValue.fromS(pkBase + "_TX"), "v", DynamoAttributeValue.fromN("3")),
                                                        "attribute_not_exists(PK)")),
                                                null);
                                        // TransactWrite rollback
                                        assertThrows(DynamoDbBridgeException.TransactionCanceledException.class, () ->
                                                targetClient.transactWritePuts(
                                                        List.of(new DynamoDbBridgeClient.TransactPut(
                                                                "Orders",
                                                                Map.of("PK", DynamoAttributeValue.fromS(pkBase), "v", DynamoAttributeValue.fromN("4")),
                                                                "attribute_not_exists(PK)")),
                                                        null));
                                        // Read
                                        assertNotNull(targetClient.getItem(
                                                "Orders", Map.of("PK", DynamoAttributeValue.fromS(pkBase))));
                                    };
                                    if (kind == 0) {
                                        try (AuditScope scope = client.withAuditActor(alice)) {
                                            assertEquals("alice@corp.com", scope.actor().actor());
                                            runIter.run();
                                        }
                                    } else {
                                        runIter.run();
                                    }
                                }
                                return null;
                            }));
                        }
                        startGate.countDown();
                        for (Future<?> f : futures) {
                            f.get(30, TimeUnit.SECONDS);
                        }
                    } finally {
                        pool.shutdownNow();
                        assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
                    }

                    assertAllCapturedHaveReasonAndNoSecret(harness.captured, secret, mode + ":concurrent");
                    for (CapturedRpc rpc : harness.captured) {
                        for (String target : rpc.targets()) {
                            if (target.contains("ALICE_")) {
                                assertTrue(
                                        rpc.requestReason().contains("actor=alice@corp.com"),
                                        "expected alice on " + target + " got " + rpc.requestReason());
                                assertFalse(rpc.requestReason().contains("bob@corp.com"));
                            } else if (target.contains("BOB_")) {
                                assertTrue(
                                        rpc.requestReason().contains("actor=bob@corp.com"),
                                        "expected bob on " + target + " got " + rpc.requestReason());
                                assertFalse(rpc.requestReason().contains("alice@corp.com"));
                            } else if (target.contains("UNSCOPED_")) {
                                assertFalse(
                                        rpc.requestReason().contains("actor="),
                                        "stale actor leaked onto unscoped " + target + ": " + rpc.requestReason());
                            }
                        }
                    }

                    // Post-pool unscoped conditional write on pooled Gax threads must have zero stale actor.
                    harness.captured.clear();
                    client.putItem(
                            "Orders",
                            Map.of("PK", DynamoAttributeValue.fromS("POST_POOL"), "v", DynamoAttributeValue.fromN("1")),
                            "attribute_not_exists(PK)");
                    assertAllCapturedHaveReasonAndNoSecret(harness.captured, secret, mode + ":post-pool");
                    assertTrue(harness.captured.stream().noneMatch(r -> r.requestReason().contains("actor=")), mode);
                }
            }

            // 7. Caller-supplied Firestore is NOT closed when wrapper or forAuditActor child closes,
            //    and wrapper.forAuditActor(bob).nativeClient(Firestore.class) propagates x-goog-request-reason.
            try (DynamoDbBridgeClient owner = DynamoDbBridgeClient.builder()
                    .projectId("test-proj")
                    .firestoreEndpoint("127.0.0.1:" + port, true)
                    .build()) {
                Firestore callerFs = owner.nativeClient(Firestore.class);
                try (DynamoDbBridgeClient wrapper = DynamoDbBridgeClient.builder()
                        .projectId("test-proj")
                        .firestore(callerFs)
                        .build()) {
                    assertSame(callerFs, wrapper.nativeClient(Firestore.class));
                    harness.captured.clear();
                    try (DynamoDbBridgeClient bobWrapper = wrapper.forAuditActor(bob)) {
                        Firestore bobFs = bobWrapper.nativeClient(Firestore.class);
                        var snap = bobFs.collection("Orders").whereEqualTo("v", 1L).get().get();
                        assertFalse(snap.isEmpty());
                        // AuditContext override on bound child must win over boundActor (bob)
                        try (AuditScope aliceScope = bobWrapper.withAuditActor(alice)) {
                            assertEquals("alice@corp.com", aliceScope.actor().actor());
                            String pk = bobFs.runTransaction(ftx ->
                                    ftx.get(bobFs.collection("Orders").document("POST_POOL")).get().getString("PK")).get();
                            assertEquals("POST_POOL", pk);
                        }
                    }
                    assertAllCapturedHaveReasonAndNoSecret(harness.captured, secret, "wrapper-owner:forAuditActor");
                    assertTrue(harness.captured.stream()
                            .anyMatch(r -> r.method().endsWith("/RunQuery")
                                    && r.requestReason().contains("actor=bob@corp.com")
                                    && r.requestReason().contains("src=dynamodb.NativeFirestore")));
                    assertTrue(harness.captured.stream()
                            .anyMatch(r -> r.method().endsWith("/Commit")
                                    && r.requestReason().contains("actor=alice@corp.com")
                                    && !r.requestReason().contains("bob@corp.com")));
                }
                // callerFs and owner MUST remain usable after wrapper.close() and bobWrapper.close().
                harness.captured.clear();
                var directSnap = callerFs.collection("Orders").whereEqualTo("v", 1L).get().get();
                assertFalse(directSnap.isEmpty());
                try (AuditScope scope = owner.withAuditActor(alice)) {
                    assertEquals("alice@corp.com", scope.actor().actor());
                    owner.getItem("Orders", Map.of("PK", DynamoAttributeValue.fromS("POST_POOL")));
                }
                assertEquals(2, harness.captured.size());
            }

            // Also verify caller-supplied standalone FirestoreOptions Firestore (not created by DynamoDbBridgeClient)
            Firestore directFs = FirestoreOptions.newBuilder()
                    .setProjectId("test-proj")
                    .setEmulatorHost("127.0.0.1:" + port)
                    .build()
                    .getService();
            try {
                try (DynamoDbBridgeClient wrapper = DynamoDbBridgeClient.builder()
                        .projectId("test-proj")
                        .firestore(directFs)
                        .build()) {
                    harness.captured.clear();
                    try (DynamoDbBridgeClient bobWrapper = wrapper.forAuditActor(bob)) {
                        Firestore bobFs = bobWrapper.nativeClient(Firestore.class);
                        var snap = bobFs.collection("Orders").whereEqualTo("v", 1L).get().get();
                        assertFalse(snap.isEmpty());
                        String pk = bobFs.runTransaction(ftx ->
                                ftx.get(bobFs.collection("Orders").document("POST_POOL")).get().getString("PK")).get();
                        assertEquals("POST_POOL", pk);
                    }
                    assertAllCapturedHaveReasonAndNoSecret(harness.captured, secret, "wrapper-directFs:forAuditActor");
                    assertTrue(harness.captured.stream().anyMatch(r -> r.method().endsWith("/RunQuery")), "directFs RunQuery");
                    assertTrue(harness.captured.stream().anyMatch(r -> r.method().endsWith("/Commit")), "directFs Commit");
                    assertTrue(harness.captured.stream()
                            .allMatch(r -> r.requestReason().contains("actor=bob@corp.com")
                                    && r.requestReason().contains("src=dynamodb.NativeFirestore")));
                }
                // directFs MUST remain usable after wrapper.close()!
                harness.captured.clear();
                assertFalse(directFs.collection("Orders").whereEqualTo("v", 1L).get().get().isEmpty());
                assertEquals(1, harness.captured.size());
                assertNull(harness.captured.get(0).requestReason());
            } finally {
                directFs.close();
            }

            // 8. Default offline client without endpoint/emulatorHost instantiates and closes cleanly.
            try (DynamoDbBridgeClient defaultClient = DynamoDbBridgeClient.builder().projectId("test-proj").build()) {
                assertNotNull(defaultClient.nativeClient(Firestore.class));
            }

            assertFalse(harness.storedDocs.values().stream()
                    .map(Document::getFieldsMap)
                    .map(Map::values)
                    .flatMap(java.util.Collection::stream)
                    .map(Value::toString)
                    .anyMatch(s -> s.contains(secret)));
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void stage1Stage2BilingualParityAndDocKeys() {
        assertEquals("CUST#1", DynamoDbCodec.encodeDocKeyComponent("CUST#1"));
        assertEquals("user:a@b-1_2.3", DynamoDbCodec.encodeDocKeyComponent("user:a@b-1_2.3"));
        assertEquals("~b64u~Lg", DynamoDbCodec.encodeDocKeyComponent("."));
        assertEquals("~b64u~Li4", DynamoDbCodec.encodeDocKeyComponent(".."));
        assertEquals("~b64u~X19wcm90b19f", DynamoDbCodec.encodeDocKeyComponent("__proto__"));
        assertEquals("~b64u~YS9i", DynamoDbCodec.encodeDocKeyComponent("a/b"));
        assertEquals("~b64u~eH55", DynamoDbCodec.encodeDocKeyComponent("x~y"));
        assertTrue(DynamoDbCodec.encodeDocKeyComponent("x".repeat(257)).startsWith("~b64u~"));

        assertEquals("ORD#1", DynamoDbCodec.encodeOrderedStringKey("ORD#1"));
        assertEquals("~x~612f62", DynamoDbCodec.encodeOrderedStringKey("a/b"));
        assertEquals("~x~2e2e", DynamoDbCodec.encodeOrderedStringKey(".."));

        InMemoryBackend mem = new InMemoryBackend();
        try (DynamoDbBridgeClient client = DynamoDbBridgeClient.builder().projectId("p").backend(mem).build()) {
            assertNotNull(client.nativeClient(Firestore.class));
            client.putItem("BinKeys", Map.of(
                    "PK", DynamoAttributeValue.fromB(new byte[]{(byte) 0xde, (byte) 0xad, (byte) 0xbe, (byte) 0xef}),
                    "v", DynamoAttributeValue.fromS("ok")));
            assertTrue(mem.cols.get("BinKeys").containsKey("deadbeef"));
        }

        Map<String, DynamoAttributeValue> item = new LinkedHashMap<>();
        item.put("PK", DynamoAttributeValue.fromS("ORD#1"));
        item.put("SK", DynamoAttributeValue.fromS("META"));
        item.put("n", DynamoAttributeValue.fromN("-42.5"));
        item.put("big", DynamoAttributeValue.fromN("10000000000000000000000000000000000001"));
        item.put("trail", DynamoAttributeValue.fromN("1.230"));
        item.put("b", DynamoAttributeValue.fromB(new byte[]{(byte) 0xde, (byte) 0xad}));
        item.put("flag", DynamoAttributeValue.fromBool(true));
        item.put("nil", DynamoAttributeValue.fromNul(true));
        item.put("lst", DynamoAttributeValue.fromL(List.of(
                DynamoAttributeValue.fromS("a"),
                DynamoAttributeValue.fromN("1.230"),
                DynamoAttributeValue.fromSs(List.of("y", "x")))));
        item.put("mp", DynamoAttributeValue.fromM(Map.of(
                "k", DynamoAttributeValue.fromBool(false),
                "sub", DynamoAttributeValue.fromN("9999999999999999999999"))));
        item.put("ss", DynamoAttributeValue.fromSs(List.of("b", "a")));
        item.put("ns", DynamoAttributeValue.fromNs(List.of("10", "2.5", "10000000000000000000000000000000000001")));
        item.put("bs", DynamoAttributeValue.fromBs(List.of("z".getBytes(StandardCharsets.UTF_8))));

        Map<String, Object> nativeFields = DynamoDbCodec.itemToDocumentFields(item, SchemaMode.BILINGUAL_NATIVE, true);
        assertEquals("ORD#1", nativeFields.get("PK"));
        assertEquals(-42.5d, nativeFields.get("n"));
        assertFalse(nativeFields.containsKey(DynamoDbCodec.STRICT_RAW_FIELD));
        Map<String, Object> meta = (Map<String, Object>) nativeFields.get(DynamoDbCodec.DDB_META_FIELD);
        assertNotNull(meta);
        assertTrue(meta.containsKey("sets"));
        assertTrue(meta.containsKey("big_nums"));
        assertTrue(meta.containsKey("ns_exact"));
        Map<String, String> bigNums = (Map<String, String>) meta.get("big_nums");
        assertEquals("1.230", bigNums.get("trail"));
        assertEquals("1.230", bigNums.get("lst[1]"));
        assertEquals("9999999999999999999999", bigNums.get("mp.sub"));

        Map<String, DynamoAttributeValue> back = DynamoDbCodec.documentFieldsToItem(nativeFields);
        assertEquals(item.get("n"), back.get("n"));
        assertEquals(item.get("big"), back.get("big"));
        assertEquals(item.get("trail"), back.get("trail"));
        assertEquals(List.of("a", "b"), back.get("ss").ss());

        Map<String, Object> strictFields = DynamoDbCodec.itemToDocumentFields(item, SchemaMode.STRICT_ENVELOPE, true);
        assertTrue(strictFields.get(DynamoDbCodec.STRICT_RAW_FIELD) instanceof String);
        assertEquals(DynamoAttributeValue.fromNul(true), DynamoDbCodec.documentFieldsToItem(strictFields).get("nil"));
    }

    @Test
    void elenOrderingAndValidationErrors() {
        List<String> ordered = List.of(
                "-100", "-2.5", "0", "0.5", "9", "100",
                "10000000000000000000000000000000000000",
                "10000000000000000000000000000000000001")
                .stream().map(DynamoDbCodec::encodeElen).toList();
        List<String> sorted = new ArrayList<>(ordered);
        Collections.sort(sorted);
        assertEquals(ordered, sorted);
        assertNotEquals(ordered.get(6), ordered.get(7));

        assertThrows(DynamoDbBridgeException.ValidationException.class,
                () -> DynamoDbCodec.encodeElen("100000000000000000000000000000000000001"));
        assertThrows(DynamoDbBridgeException.ValidationException.class, () -> DynamoAttributeValue.fromSs(List.of()));
        assertThrows(DynamoDbBridgeException.ValidationException.class, () -> DynamoAttributeValue.fromNul(false));
        assertThrows(DynamoDbBridgeException.ValidationException.class, () ->
                DynamoDbCodec.validateItemSize(Map.of("PK", DynamoAttributeValue.fromS("x".repeat(DynamoDbCodec.MAX_DYNAMODB_ITEM_BYTES + 1))), true));
    }

    @Test
    void crudAtomicTransactionsAuditReasonAndRedaction() {
        InMemoryBackend mem = new InMemoryBackend();
        try (DynamoDbBridgeClient client = DynamoDbBridgeClient.builder().projectId("p").backend(mem).build()) {
            String secret = "java-jwt-secret";
            AuditActor actor = AuditActor.builder().actor("alice@corp.com").reason("java-test").oidcToken(secret).build();

            assertThrows(DynamoDbBridgeException.ValidationException.class, () -> client.putItem("Orders", Map.of()));

            try (AuditScope scope = client.withAuditActor(actor)) {
                assertEquals("alice@corp.com", scope.actor().actor());
                assertEquals("alice@corp.com", client.effectiveAuditActor().orElseThrow().actor());
                client.putItem("Orders", Map.of("PK", DynamoAttributeValue.fromS("C1"), "SK", DynamoAttributeValue.fromS("O1")));
            }
            assertTrue(mem.cols.get("Orders").containsKey("C1#~#O1"));
            assertTrue(mem.recordedReasons.stream().anyMatch(r -> r.contains("actor=alice@corp.com")));
            assertTrue(mem.recordedReasons.stream().noneMatch(r -> r.contains(secret)));

            Map<String, DynamoAttributeValue> got = client.getItem("Orders", Map.of("PK", DynamoAttributeValue.fromS("C1"), "SK", DynamoAttributeValue.fromS("O1")));
            assertEquals("C1", got.get("PK").s());

            assertThrows(DynamoDbBridgeException.ConditionalCheckFailedException.class, () ->
                    client.putItem("Orders", Map.of("PK", DynamoAttributeValue.fromS("C1"), "SK", DynamoAttributeValue.fromS("O1")), "attribute_not_exists(PK)"));

            // Atomic rollback: item 0 must not commit if item 1 fails condition
            var atomicFail = List.of(
                    new DynamoDbBridgeClient.TransactPut("Orders", Map.of("PK", DynamoAttributeValue.fromS("TXROLLBACK"), "SK", DynamoAttributeValue.fromS("1")), null),
                    new DynamoDbBridgeClient.TransactPut("Orders", Map.of("PK", DynamoAttributeValue.fromS("C1"), "SK", DynamoAttributeValue.fromS("O1")), "attribute_not_exists(PK)"));
            assertThrows(DynamoDbBridgeException.TransactionCanceledException.class, () -> client.transactWritePuts(atomicFail, null));
            assertFalse(mem.cols.get("Orders").containsKey("TXROLLBACK#~#1"));

            var puts = List.of(new DynamoDbBridgeClient.TransactPut("Orders", Map.of("PK", DynamoAttributeValue.fromS("TX1")), "attribute_not_exists(PK)"));
            client.transactWritePuts(puts, "tok-1");
            client.transactWritePuts(puts, "tok-1");
            assertThrows(DynamoDbBridgeException.IdempotentParameterMismatchException.class, () ->
                    client.transactWritePuts(List.of(new DynamoDbBridgeClient.TransactPut("Orders", Map.of("PK", DynamoAttributeValue.fromS("TX2")), null)), "tok-1"));
            DynamoDbBridgeException.TransactionCanceledException txErr = assertThrows(
                    DynamoDbBridgeException.TransactionCanceledException.class, () -> client.transactWritePuts(puts, null));
            assertEquals("ConditionalCheckFailed", txErr.cancellationReasons().getFirst().code());
        }
    }

    @Test
    void auditScopeOnCloseHookIsIdempotentAndRestoresOnException() {
        AuditActor alice = AuditActor.of("alice@corp.com");
        AtomicInteger closeCount = new AtomicInteger();
        AuditScope scope = AuditContext.open(alice, closeCount::incrementAndGet);
        assertEquals(Optional.of(alice), AuditContext.current());
        scope.close();
        scope.close();
        assertEquals(1, closeCount.get());
        assertTrue(AuditContext.current().isEmpty());

        AtomicInteger throwingHookRuns = new AtomicInteger();
        assertThrows(IllegalStateException.class, () -> {
            try (AuditScope s = AuditContext.open(alice, throwingHookRuns::incrementAndGet)) {
                assertEquals(alice, s.actor());
                assertEquals(Optional.of(alice), AuditContext.current());
                throw new IllegalStateException("boom");
            }
        });
        assertEquals(1, throwingHookRuns.get());
        assertTrue(AuditContext.current().isEmpty());
    }

    @Test
    void directFirestoreWrapperPropagatesRequestReasonOnStage2OpsAndKeepsCallerFsOpen() throws Exception {
        String secret = "direct-fs-secret";
        AuditActor alice = AuditActor.builder().actor("alice@corp.com").oidcToken(secret).build();
        try (FakeFirestoreHarness harness = new FakeFirestoreHarness()) {
            Firestore directFs = FirestoreOptions.newBuilder()
                    .setProjectId("test-proj")
                    .setEmulatorHost("127.0.0.1:" + harness.port())
                    .build()
                    .getService();
            try {
                try (DynamoDbBridgeClient wrapper = DynamoDbBridgeClient.builder()
                        .projectId("test-proj")
                        .firestore(directFs)
                        .build()) {
                    assertSame(directFs, wrapper.nativeClient(Firestore.class));

                    String retryDoc = "projects/test-proj/databases/(default)/documents/Orders/DIRECT_TX1";
                    harness.abortOnceCommitTargets.add(retryDoc);

                    try (AuditScope scope = wrapper.withAuditActor(alice)) {
                        assertEquals("alice@corp.com", scope.actor().actor());
                        wrapper.putItem("Orders", Map.of(
                                "PK", DynamoAttributeValue.fromS("DIRECT_1"),
                                "v", DynamoAttributeValue.fromN("7")));
                        Map<String, DynamoAttributeValue> got = wrapper.getItem(
                                "Orders", Map.of("PK", DynamoAttributeValue.fromS("DIRECT_1")));
                        assertNotNull(got);
                        assertEquals("7", got.get("v").n());

                        wrapper.transactWritePuts(
                                List.of(
                                        new DynamoDbBridgeClient.TransactPut(
                                                "Orders",
                                                Map.of("PK", DynamoAttributeValue.fromS("DIRECT_TX1"), "v", DynamoAttributeValue.fromN("1")),
                                                "attribute_not_exists(PK)"),
                                        new DynamoDbBridgeClient.TransactPut(
                                                "Orders",
                                                Map.of("PK", DynamoAttributeValue.fromS("DIRECT_TX2"), "v", DynamoAttributeValue.fromN("2")),
                                                null)),
                                null);
                        wrapper.deleteItem("Orders", Map.of("PK", DynamoAttributeValue.fromS("DIRECT_1")));
                    }

                    assertAllCapturedHaveReasonAndNoSecret(harness.captured, secret, "directFs:stage2");
                    assertTrue(harness.captured.stream().anyMatch(r -> r.method().endsWith("/Commit")));
                    assertTrue(harness.captured.stream().anyMatch(r -> r.method().endsWith("/BatchGetDocuments")));
                    assertTrue(harness.captured.stream().anyMatch(r -> r.method().endsWith("/BeginTransaction")));
                    assertTrue(harness.captured.stream().anyMatch(r -> r.method().endsWith("/Rollback")));
                    assertTrue(harness.captured.stream()
                            .allMatch(r -> r.requestReason().contains("actor=alice@corp.com")
                                    && r.requestReason().contains("src=dynamodb.")));
                }

                // directFs must remain open and usable after wrapper.close().
                harness.captured.clear();
                assertFalse(directFs.collection("Orders").whereEqualTo("v", 1L).get().get().isEmpty());
                assertEquals(1, harness.captured.size());
                assertNull(harness.captured.get(0).requestReason());
            } finally {
                directFs.close();
            }
        }
    }

    @Test
    void outOfOrderAuditScopeCloseRestoresGrpcContextAndPreventsActorLeak() throws Exception {
        String secret = "ooo-secret";
        AuditActor alice = AuditActor.builder().actor("alice@corp.com").oidcToken(secret).build();
        AuditActor bob = AuditActor.builder().actor("bob@corp.com").oidcToken(secret).build();

        Logger grpcCtxLogger = Logger.getLogger(io.grpc.Context.class.getName());
        Logger bridgeCtxLogger =
                Logger.getLogger("io.opentelemetry.instrumentation.grpc.v1_6.internal.ContextStorageBridge");
        List<String> severeLogs = new CopyOnWriteArrayList<>();
        Handler logCapture = new Handler() {
            @Override
            public void publish(LogRecord record) {
                if (record.getLevel().intValue() >= Level.SEVERE.intValue()) {
                    severeLogs.add(record.getLevel() + ": " + record.getMessage());
                }
            }

            @Override
            public void flush() {}

            @Override
            public void close() {}
        };
        grpcCtxLogger.addHandler(logCapture);
        bridgeCtxLogger.addHandler(logCapture);
        try (FakeFirestoreHarness harness = new FakeFirestoreHarness();
             DynamoDbBridgeClient client = openModeClient("emulator-127", harness.port())) {
            Firestore fs = client.nativeClient(Firestore.class);

            AuditScope s1 = client.withAuditActor(alice);
            AuditScope s2 = client.withAuditActor(bob);
            s1.close();

            // Mid-check: s2 (bob) must still be active on both AuditContext and io.grpc.Context.
            assertEquals(Optional.of(bob), AuditContext.current());
            assertEquals(Optional.of(bob), client.effectiveAuditActor());
            assertEquals(bob, DynamoDbBridgeClient.AUDIT_ACTOR_CONTEXT_KEY.get());
            harness.captured.clear();
            fs.runTransaction(ftx -> {
                ftx.set(fs.collection("Orders").document("OOO_MID"), Map.of("PK", "OOO_MID"));
                return null;
            }).get();
            assertAllCapturedHaveReasonAndNoSecret(harness.captured, secret, "ooo:mid");
            assertTrue(harness.captured.stream()
                    .allMatch(r -> r.requestReason().contains("actor=bob@corp.com")
                            && !r.requestReason().contains("alice@corp.com")));

            s2.close();

            // Post-check: both scopes closed -> AuditContext, effectiveAuditActor, and Context key all clean.
            assertTrue(AuditContext.current().isEmpty());
            assertTrue(client.effectiveAuditActor().isEmpty());
            assertNull(DynamoDbBridgeClient.AUDIT_ACTOR_CONTEXT_KEY.get());

            harness.captured.clear();
            fs.runTransaction(ftx -> {
                ftx.set(fs.collection("Orders").document("OOO_POST"), Map.of("PK", "OOO_POST"));
                return null;
            }).get();
            assertFalse(harness.captured.isEmpty());
            assertTrue(harness.captured.stream()
                    .allMatch(r -> r.requestReason() == null
                            || (!r.requestReason().contains("actor=alice@corp.com")
                            && !r.requestReason().contains("actor=bob@corp.com"))));

            harness.captured.clear();
            client.putItem("Orders", Map.of("PK", DynamoAttributeValue.fromS("OOO_POST_ITEM")));
            assertEquals(1, harness.captured.size());
            assertNotNull(harness.captured.get(0).requestReason());
            assertTrue(harness.captured.get(0).requestReason().contains("src=dynamodb.PutItem"));
            assertFalse(harness.captured.get(0).requestReason().contains("actor="));

            // Out-of-order close inside Supplier overload also unwinds cleanly.
            AuditScope outer = client.withAuditActor(alice);
            client.withAuditActor(bob, outer::close);
            assertTrue(AuditContext.current().isEmpty());
            assertTrue(client.effectiveAuditActor().isEmpty());
            assertNull(DynamoDbBridgeClient.AUDIT_ACTOR_CONTEXT_KEY.get());

            assertTrue(severeLogs.isEmpty(), "unexpected io.grpc.Context SEVERE logs: " + severeLogs);
        } finally {
            grpcCtxLogger.removeHandler(logCapture);
            bridgeCtxLogger.removeHandler(logCapture);
        }
    }

    @Test
    void apiFutureAddListenerInnerWithAuditActorOverridesOuterNativeActor() throws Exception {
        String secret = "listener-secret";
        AuditActor alice = AuditActor.builder().actor("alice@corp.com").oidcToken(secret).build();
        AuditActor bob = AuditActor.builder().actor("bob@corp.com").oidcToken(secret).build();

        Logger grpcCtxLogger = Logger.getLogger(io.grpc.Context.class.getName());
        Logger bridgeCtxLogger =
                Logger.getLogger("io.opentelemetry.instrumentation.grpc.v1_6.internal.ContextStorageBridge");
        List<String> severeLogs = new CopyOnWriteArrayList<>();
        Handler logCapture = new Handler() {
            @Override
            public void publish(LogRecord record) {
                if (record.getLevel().intValue() >= Level.SEVERE.intValue()) {
                    severeLogs.add(record.getLevel() + ": " + record.getMessage());
                }
            }

            @Override
            public void flush() {}

            @Override
            public void close() {}
        };
        grpcCtxLogger.addHandler(logCapture);
        bridgeCtxLogger.addHandler(logCapture);
        ExecutorService listenerExec = Executors.newSingleThreadExecutor();
        try (FakeFirestoreHarness harness = new FakeFirestoreHarness();
             DynamoDbBridgeClient client = openModeClient("emulator-127", harness.port())) {
            Firestore fs = client.nativeClient(Firestore.class);
            FirestoreRpc rpc = (FirestoreRpc) fs.getOptions().getRpc();
            String db = "projects/test-proj/databases/(default)";

            // 1. ForwardingApiFuture.addListener inherits outer bob when listener does not open AuditScope.
            CommitRequest bobReq = CommitRequest.newBuilder()
                    .setDatabase(db)
                    .addWrites(Write.newBuilder()
                            .setUpdate(Document.newBuilder()
                                    .setName(db + "/documents/Orders/RPC_BOB_OUTER")
                                    .putFields("PK", Value.newBuilder().setStringValue("RPC_BOB_OUTER").build())
                                    .build())
                            .build())
                    .build();
            CompletableFuture<Void> inheritDone = new CompletableFuture<>();
            ApiFuture<CommitResponse> inheritFuture;
            try (AuditScope bobScope = client.withAuditActor(bob)) {
                assertEquals("bob@corp.com", bobScope.actor().actor());
                inheritFuture = rpc.commitCallable().futureCall(bobReq);
                inheritFuture.addListener(() -> {
                    try {
                        fs.collection("Orders").document("LISTENER_BOB_INHERIT")
                                .set(Map.of("PK", "LISTENER_BOB_INHERIT")).get();
                        inheritDone.complete(null);
                    } catch (Throwable t) {
                        inheritDone.completeExceptionally(t);
                    }
                }, listenerExec);
            }
            inheritFuture.get(10, TimeUnit.SECONDS);
            inheritDone.get(10, TimeUnit.SECONDS);

            assertAllCapturedHaveReasonAndNoSecret(harness.captured, secret, "apiFuture:inherit-bob");
            assertTrue(harness.captured.stream()
                    .anyMatch(r -> r.method().endsWith("/Commit")
                            && r.targets().stream().anyMatch(t -> t.endsWith("/RPC_BOB_OUTER"))
                            && r.requestReason().contains("actor=bob@corp.com")));
            assertTrue(harness.captured.stream()
                    .anyMatch(r -> r.method().endsWith("/Commit")
                            && r.targets().stream().anyMatch(t -> t.endsWith("/LISTENER_BOB_INHERIT"))
                            && r.requestReason().contains("actor=bob@corp.com")));

            // 2. ForwardingApiFuture.addListener inner withAuditActor(alice) overrides outer bob AND leaves
            //    listenerExec thread completely clean afterward (listener:thread-clean-grpckey).
            harness.captured.clear();
            CommitRequest overrideReq = CommitRequest.newBuilder()
                    .setDatabase(db)
                    .addWrites(Write.newBuilder()
                            .setUpdate(Document.newBuilder()
                                    .setName(db + "/documents/Orders/RPC_BOB_OUTER2")
                                    .putFields("PK", Value.newBuilder().setStringValue("RPC_BOB_OUTER2").build())
                                    .build())
                            .build())
                    .build();
            CompletableFuture<Void> listenerDone = new CompletableFuture<>();
            ApiFuture<CommitResponse> outerFuture;
            try (AuditScope bobScope = client.withAuditActor(bob)) {
                assertEquals("bob@corp.com", bobScope.actor().actor());
                outerFuture = rpc.commitCallable().futureCall(overrideReq);
                outerFuture.addListener(() -> {
                    try (AuditScope aliceScope = client.withAuditActor(alice)) {
                        assertEquals("alice@corp.com", aliceScope.actor().actor());
                        fs.collection("Orders").document("LISTENER_ALICE_OVERRIDE")
                                .set(Map.of("PK", "LISTENER_ALICE_OVERRIDE")).get();
                        listenerDone.complete(null);
                    } catch (Throwable t) {
                        listenerDone.completeExceptionally(t);
                    }
                }, listenerExec);
            }
            outerFuture.get(10, TimeUnit.SECONDS);
            listenerDone.get(10, TimeUnit.SECONDS);

            assertAllCapturedHaveReasonAndNoSecret(harness.captured, secret, "apiFuture:addListener");
            assertTrue(harness.captured.stream()
                    .anyMatch(r -> r.method().endsWith("/Commit")
                            && r.targets().stream().anyMatch(t -> t.endsWith("/RPC_BOB_OUTER2"))
                            && r.requestReason().contains("actor=bob@corp.com")));
            assertTrue(harness.captured.stream()
                    .anyMatch(r -> r.method().endsWith("/Commit")
                            && r.targets().stream().anyMatch(t -> t.endsWith("/LISTENER_ALICE_OVERRIDE"))
                            && r.requestReason().contains("actor=alice@corp.com")
                            && !r.requestReason().contains("bob@corp.com")));

            // listenerExec thread MUST have zero leaked AuditContext / AUDIT_ACTOR_CONTEXT_KEY / effectiveAuditActor.
            harness.captured.clear();
            listenerExec.submit(() -> {
                assertTrue(AuditContext.current().isEmpty(), "AuditContext leaked on listenerExec");
                assertNull(DynamoDbBridgeClient.AUDIT_ACTOR_CONTEXT_KEY.get(), "AUDIT_ACTOR_CONTEXT_KEY leaked on listenerExec");
                assertTrue(client.effectiveAuditActor().isEmpty(), "effectiveAuditActor leaked on listenerExec");
                assertTrue(DynamoDbBridgeClient.currentRequestReason().isEmpty(), "currentRequestReason leaked on listenerExec");
                client.putItem("Orders", Map.of("PK", DynamoAttributeValue.fromS("LISTENER_POST_CLEAN")));
                return null;
            }).get(10, TimeUnit.SECONDS);
            assertEquals(1, harness.captured.size());
            assertNotNull(harness.captured.get(0).requestReason());
            assertTrue(harness.captured.get(0).requestReason().contains("src=dynamodb.PutItem"));
            assertFalse(harness.captured.get(0).requestReason().contains("actor="));

            // 3. High-level Firestore DocumentReference.set() requires io.grpc.Context.current().wrap(listener).
            harness.captured.clear();
            CompletableFuture<Void> wrappedDone = new CompletableFuture<>();
            ApiFuture<?> highLevelFuture;
            try (AuditScope bobScope = client.withAuditActor(bob)) {
                assertEquals("bob@corp.com", bobScope.actor().actor());
                highLevelFuture = fs.collection("Orders").document("HIGH_LEVEL_OUTER")
                        .set(Map.of("PK", "HIGH_LEVEL_OUTER"));
                highLevelFuture.addListener(io.grpc.Context.current().wrap(() -> {
                    try {
                        fs.collection("Orders").document("HIGH_LEVEL_LISTENER")
                                .set(Map.of("PK", "HIGH_LEVEL_LISTENER")).get();
                        wrappedDone.complete(null);
                    } catch (Throwable t) {
                        wrappedDone.completeExceptionally(t);
                    }
                }), listenerExec);
            }
            highLevelFuture.get(10, TimeUnit.SECONDS);
            wrappedDone.get(10, TimeUnit.SECONDS);
            assertAllCapturedHaveReasonAndNoSecret(harness.captured, secret, "apiFuture:high-level-wrap");
            assertTrue(harness.captured.stream()
                    .anyMatch(r -> r.method().endsWith("/Commit")
                            && r.targets().stream().anyMatch(t -> t.endsWith("/HIGH_LEVEL_LISTENER"))
                            && r.requestReason().contains("actor=bob@corp.com")));
            assertTrue(severeLogs.isEmpty(), "unexpected io.grpc.Context SEVERE logs: " + severeLogs);
        } finally {
            grpcCtxLogger.removeHandler(logCapture);
            bridgeCtxLogger.removeHandler(logCapture);
            listenerExec.shutdownNow();
            assertTrue(listenerExec.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void contextStorageBridgeLifoAndInterleavedOtelAndGrpcScopesDoNotLeak() throws Exception {
        String secret = "bridge-ctx-secret";
        AuditActor alice = AuditActor.builder().actor("alice@corp.com").oidcToken(secret).build();
        AuditActor bob = AuditActor.builder().actor("bob@corp.com").oidcToken(secret).build();

        Logger grpcCtxLogger = Logger.getLogger(io.grpc.Context.class.getName());
        Logger bridgeCtxLogger =
                Logger.getLogger("io.opentelemetry.instrumentation.grpc.v1_6.internal.ContextStorageBridge");
        List<String> severeLogs = new CopyOnWriteArrayList<>();
        Handler logCapture = new Handler() {
            @Override
            public void publish(LogRecord record) {
                if (record.getLevel().intValue() >= Level.SEVERE.intValue()) {
                    severeLogs.add(record.getLevel() + ": " + record.getMessage());
                }
            }

            @Override
            public void flush() {}

            @Override
            public void close() {}
        };
        grpcCtxLogger.addHandler(logCapture);
        bridgeCtxLogger.addHandler(logCapture);

        ContextKey<String> otelKey = ContextKey.named("challenger-otel-key");
        io.grpc.Context.Key<String> userKey = io.grpc.Context.key("challenger-user-key");

        try (FakeFirestoreHarness harness = new FakeFirestoreHarness();
             DynamoDbBridgeClient client = openModeClient("emulator-127", harness.port())) {
            Firestore fs = client.nativeClient(Firestore.class);

            // 1. otel-lifo: outer OTel Scope wrapping withAuditActor -> both otelKey and AUDIT_ACTOR clean after close
            io.opentelemetry.context.Context otelCtx =
                    io.opentelemetry.context.Context.current().with(otelKey, "otel-1");
            try (Scope otelScope = otelCtx.makeCurrent()) {
                assertNotNull(otelScope);
                assertEquals("otel-1", io.opentelemetry.context.Context.current().get(otelKey));
                try (AuditScope s1 = client.withAuditActor(alice)) {
                    assertEquals("alice@corp.com", s1.actor().actor());
                    assertEquals("otel-1", io.opentelemetry.context.Context.current().get(otelKey));
                    assertEquals(alice, DynamoDbBridgeClient.AUDIT_ACTOR_CONTEXT_KEY.get());
                }
                assertEquals("otel-1", io.opentelemetry.context.Context.current().get(otelKey));
                assertNull(DynamoDbBridgeClient.AUDIT_ACTOR_CONTEXT_KEY.get());
                assertTrue(client.effectiveAuditActor().isEmpty());
            }
            assertNull(io.opentelemetry.context.Context.current().get(otelKey));
            assertNull(DynamoDbBridgeClient.AUDIT_ACTOR_CONTEXT_KEY.get());
            assertTrue(AuditContext.current().isEmpty());
            assertTrue(client.effectiveAuditActor().isEmpty());

            // 2. ctx-lifo1: outer io.grpc.Context userKey LIFO wrapping withAuditActor
            io.grpc.Context u1 = io.grpc.Context.current().withValue(userKey, "u1");
            io.grpc.Context prevU1 = u1.attach();
            try {
                try (AuditScope s1 = client.withAuditActor(alice)) {
                    assertEquals("alice@corp.com", s1.actor().actor());
                    assertEquals("u1", userKey.get());
                    assertEquals(alice, DynamoDbBridgeClient.AUDIT_ACTOR_CONTEXT_KEY.get());
                }
                assertEquals("u1", userKey.get());
                assertNull(DynamoDbBridgeClient.AUDIT_ACTOR_CONTEXT_KEY.get());
                assertTrue(client.effectiveAuditActor().isEmpty());
            } finally {
                u1.detach(prevU1);
            }
            assertNull(userKey.get());
            assertNull(DynamoDbBridgeClient.AUDIT_ACTOR_CONTEXT_KEY.get());
            assertTrue(AuditContext.current().isEmpty());
            assertTrue(client.effectiveAuditActor().isEmpty());

            // 3. ctx-between: s1 -> u.attach() -> s2 -> s1.close() -> s2.close() -> u.detach(prevU)
            ExecutorService betweenExec = Executors.newSingleThreadExecutor();
            try {
                betweenExec.submit(() -> {
                    AuditScope betweenS1 = client.withAuditActor(alice);
                    io.grpc.Context u4 = io.grpc.Context.current().withValue(userKey, "u4");
                    io.grpc.Context prevU4 = u4.attach();
                    AuditScope betweenS2 = client.withAuditActor(bob);
                    betweenS1.close();
                    assertEquals("u4", userKey.get());
                    assertEquals(Optional.of(bob), AuditContext.current());
                    assertEquals(Optional.of(bob), client.effectiveAuditActor());
                    betweenS2.close();
                    assertEquals("u4", userKey.get());
                    assertTrue(AuditContext.current().isEmpty());
                    assertTrue(client.effectiveAuditActor().isEmpty());
                    u4.detach(prevU4);
                    assertNull(userKey.get());
                    assertTrue(AuditContext.current().isEmpty());
                    assertTrue(client.effectiveAuditActor().isEmpty());
                    assertNull(DynamoDbBridgeClient.AUDIT_ACTOR_CONTEXT_KEY.get());

                    harness.captured.clear();
                    client.putItem("Orders", Map.of("PK", DynamoAttributeValue.fromS("BETWEEN_POST")));
                    fs.runTransaction(ftx -> {
                        ftx.set(fs.collection("Orders").document("BETWEEN_POST_FS"), Map.of("PK", "BETWEEN_POST_FS"));
                        return null;
                    }).get();
                    assertFalse(harness.captured.isEmpty());
                    assertTrue(harness.captured.stream()
                            .allMatch(r -> r.requestReason() == null || !r.requestReason().contains("actor=")),
                            () -> "ctx-between post captured=" + harness.captured);
                    return null;
                }).get(10, TimeUnit.SECONDS);
            } finally {
                betweenExec.shutdownNow();
                assertTrue(betweenExec.awaitTermination(5, TimeUnit.SECONDS));
            }

            // 4. ctx-overlap: s1 -> u.attach() -> s1.close() -> u.detach(prevU)
            ExecutorService overlapExec = Executors.newSingleThreadExecutor();
            try {
                overlapExec.submit(() -> {
                    AuditScope overlapS1 = client.withAuditActor(alice);
                    io.grpc.Context u3 = io.grpc.Context.current().withValue(userKey, "u3");
                    io.grpc.Context prevU3 = u3.attach();
                    overlapS1.close();
                    assertEquals("u3", userKey.get());
                    assertTrue(AuditContext.current().isEmpty());
                    assertTrue(client.effectiveAuditActor().isEmpty());
                    u3.detach(prevU3);
                    assertNull(userKey.get());
                    assertTrue(AuditContext.current().isEmpty());
                    assertTrue(client.effectiveAuditActor().isEmpty());
                    assertNull(DynamoDbBridgeClient.AUDIT_ACTOR_CONTEXT_KEY.get());

                    harness.captured.clear();
                    client.putItem("Orders", Map.of("PK", DynamoAttributeValue.fromS("OVERLAP_POST")));
                    fs.runTransaction(ftx -> {
                        ftx.set(fs.collection("Orders").document("OVERLAP_POST_FS"), Map.of("PK", "OVERLAP_POST_FS"));
                        return null;
                    }).get();
                    assertFalse(harness.captured.isEmpty());
                    assertTrue(harness.captured.stream()
                            .allMatch(r -> r.requestReason() == null || !r.requestReason().contains("actor=")),
                            () -> "ctx-overlap post captured=" + harness.captured);
                    return null;
                }).get(10, TimeUnit.SECONDS);
            } finally {
                overlapExec.shutdownNow();
                assertTrue(overlapExec.awaitTermination(5, TimeUnit.SECONDS));
            }

            assertTrue(severeLogs.isEmpty(), "unexpected io.grpc.Context SEVERE logs: " + severeLogs);
        } finally {
            grpcCtxLogger.removeHandler(logCapture);
            bridgeCtxLogger.removeHandler(logCapture);
        }
    }

    @Test
    void explicitEmulatorCredentialsWrapperAndForAuditActorPropagateReasonSafely() throws Exception {
        String secret = "explicit-emu-secret";
        AuditActor alice = AuditActor.builder().actor("alice@corp.com").oidcToken(secret).build();
        AuditActor bob = AuditActor.builder().actor("bob@corp.com").oidcToken(secret).build();

        try (FakeFirestoreHarness harness = new FakeFirestoreHarness()) {
            Firestore explicitEmulatorFs = FirestoreOptions.newBuilder()
                    .setProjectId("test-proj")
                    .setEmulatorHost("127.0.0.1:" + harness.port())
                    .setCredentials(new FirestoreOptions.EmulatorCredentials())
                    .build()
                    .getService();
            try {
                try (DynamoDbBridgeClient wrapper = DynamoDbBridgeClient.builder()
                        .projectId("test-proj")
                        .firestore(explicitEmulatorFs)
                        .build()) {
                    assertSame(explicitEmulatorFs, wrapper.nativeClient(Firestore.class));

                    try (AuditScope scope = wrapper.withAuditActor(alice)) {
                        assertEquals("alice@corp.com", scope.actor().actor());
                        wrapper.putItem("Orders", Map.of(
                                "PK", DynamoAttributeValue.fromS("EXP_EMU_1"),
                                "v", DynamoAttributeValue.fromN("42")));
                        Map<String, DynamoAttributeValue> got = wrapper.getItem(
                                "Orders", Map.of("PK", DynamoAttributeValue.fromS("EXP_EMU_1")));
                        assertNotNull(got);
                        assertEquals("42", got.get("v").n());
                    }

                    assertAllCapturedHaveReasonAndNoSecret(harness.captured, secret, "explicit-emu:stage2");
                    assertTrue(harness.captured.stream()
                            .anyMatch(r -> r.method().endsWith("/Commit")
                                    && r.requestReason().contains("actor=alice@corp.com")
                                    && r.requestReason().contains("src=dynamodb.PutItem")));
                    assertTrue(harness.captured.stream()
                            .anyMatch(r -> r.method().endsWith("/BatchGetDocuments")
                                    && r.requestReason().contains("actor=alice@corp.com")
                                    && r.requestReason().contains("src=dynamodb.GetItem")));
                    assertTrue(harness.captured.stream()
                            .allMatch(r -> r.allHeaderValues().contains("Bearer owner")),
                            "EmulatorCredentials Authorization header must be preserved");

                    harness.captured.clear();
                    try (DynamoDbBridgeClient bobWrapper = wrapper.forAuditActor(bob)) {
                        Firestore bobFs = bobWrapper.nativeClient(Firestore.class);
                        assertEquals("Emulator", bobFs.getOptions().getCredentials().getAuthenticationType());
                        var snap = bobFs.collection("Orders").whereEqualTo("v", 42L).get().get();
                        assertFalse(snap.isEmpty());
                    }

                    assertAllCapturedHaveReasonAndNoSecret(harness.captured, secret, "explicit-emu:forAuditActor");
                    assertEquals(1, harness.captured.size());
                    assertTrue(harness.captured.get(0).method().endsWith("/RunQuery"));
                    assertTrue(harness.captured.get(0).requestReason().contains("actor=bob@corp.com"));
                    assertTrue(harness.captured.get(0).requestReason().contains("src=dynamodb.NativeFirestore"));
                    assertTrue(harness.captured.get(0).allHeaderValues().contains("Bearer owner"));
                }

                // Caller-supplied explicitEmulatorFs channel must remain open and usable after wrapper.close().
                harness.captured.clear();
                FirestoreRpc rawRpc = (FirestoreRpc) explicitEmulatorFs.getOptions().getRpc();
                assertFalse(rawRpc.beginTransactionCallable()
                        .futureCall(BeginTransactionRequest.newBuilder()
                                .setDatabase("projects/test-proj/databases/(default)")
                                .build())
                        .get()
                        .getTransaction()
                        .isEmpty());
                assertEquals(1, harness.captured.size());
                assertTrue(harness.captured.get(0).method().endsWith("/BeginTransaction"));
                assertNull(harness.captured.get(0).requestReason());
            } finally {
                explicitEmulatorFs.close();
            }
        }
    }

    @Test
    void updateItemAndScanPropagateAuditReasonAndRetrySafelyOnFakeFirestore() throws Exception {
        String secret = "update-harness-secret";
        AuditActor alice = AuditActor.builder().actor("alice@corp.com").oidcToken(secret).build();
        try (FakeFirestoreHarness harness = new FakeFirestoreHarness();
             DynamoDbBridgeClient client = DynamoDbBridgeClient.builder()
                     .projectId("test-proj")
                     .firestoreEndpoint("127.0.0.1:" + harness.port(), true)
                     .build()) {
            Map<String, DynamoAttributeValue> key = Map.of(
                    "PK", DynamoAttributeValue.fromS("UPD_HARNESS_1"),
                    "SK", DynamoAttributeValue.fromS("ITEM#1"));
            try (AuditScope scope = client.withAuditActor(alice)) {
                assertEquals("alice@corp.com", scope.actor().actor());
                client.putItem("Orders", Map.of(
                        "PK", DynamoAttributeValue.fromS("UPD_HARNESS_1"),
                        "SK", DynamoAttributeValue.fromS("ITEM#1"),
                        "status", DynamoAttributeValue.fromS("OPEN"),
                        "count", DynamoAttributeValue.fromN("10")));

                harness.captured.clear();
                String retryTarget = "projects/test-proj/databases/(default)/documents/Orders/UPD_HARNESS_1#~#ITEM#1";
                harness.abortOnceCommitTargets.add(retryTarget);

                Map<String, DynamoAttributeValue> updated = client.updateItem(
                        "Orders",
                        key,
                        "SET #s = :paid ADD #c :inc",
                        "attribute_exists(PK) AND #s = :open",
                        Map.of("#s", "status", "#c", "count"),
                        Map.of(
                                ":open", DynamoAttributeValue.fromS("OPEN"),
                                ":paid", DynamoAttributeValue.fromS("PAID"),
                                ":inc", DynamoAttributeValue.fromN("5")),
                        "ALL_NEW");
                assertEquals("PAID", updated.get("status").s());
                assertEquals("15", updated.get("count").n());
                assertAllCapturedHaveReasonAndNoSecret(harness.captured, secret, "update-retry");
                assertTrue(harness.captured.stream().anyMatch(r -> r.method().endsWith("/BeginTransaction")));
                assertTrue(harness.captured.stream().anyMatch(r -> r.method().endsWith("/BatchGetDocuments")));
                assertTrue(harness.captured.stream().anyMatch(r -> r.method().endsWith("/Rollback")));
                assertTrue(harness.captured.stream().anyMatch(r -> r.method().endsWith("/Commit")));
                assertTrue(harness.captured.stream()
                        .allMatch(r -> r.requestReason().contains("actor=alice@corp.com")
                                && r.requestReason().contains("src=dynamodb.UpdateItem")));

                // Verify server state wasn't double-incremented on ABORTED retry
                Map<String, DynamoAttributeValue> fetched = client.getItem("Orders", key);
                assertNotNull(fetched);
                assertEquals("15", fetched.get("count").n());

                // Condition check failure rolls back without committing
                harness.captured.clear();
                DynamoDbBridgeException.ConditionalCheckFailedException ccf = assertThrows(
                        DynamoDbBridgeException.ConditionalCheckFailedException.class,
                        () -> client.updateItem(
                                "Orders",
                                key,
                                "SET #s = :closed",
                                "#s = :open",
                                Map.of("#s", "status"),
                                Map.of(
                                        ":open", DynamoAttributeValue.fromS("OPEN"),
                                        ":closed", DynamoAttributeValue.fromS("CLOSED")),
                                "ALL_NEW"));
                assertNotNull(ccf.item());
                assertEquals("PAID", ccf.item().get("status").s());
                assertTrue(harness.captured.stream().anyMatch(r -> r.method().endsWith("/Rollback")));
                assertFalse(harness.captured.stream().anyMatch(r -> r.method().endsWith("/Commit")));
                assertTrue(harness.captured.stream()
                        .allMatch(r -> r.requestReason().contains("src=dynamodb.UpdateItem")));
            }
        }
    }

    @Test
    void firestoreEndpointOptionsAndDnsTargetWorkInProcessWithoutEmulatorLeak() throws Exception {
        String secret = "inproc-secret";
        AuditActor alice = AuditActor.builder().actor("alice@corp.com").oidcToken(secret).build();

        // 1. In-process TLS ClientHello check for both 127.0.0.1 and localhost (guards GrpcFirestoreRpc localhost branch).
        for (String host : List.of("127.0.0.1", "localhost")) {
            try (ServerSocket tlsProbe = new ServerSocket(0, 8, InetAddress.getByName("127.0.0.1"))) {
                tlsProbe.setSoTimeout(10_000);
                AtomicReference<byte[]> helloBytes = new AtomicReference<>();
                AtomicReference<Throwable> probeErr = new AtomicReference<>();
                ExecutorService acceptExec = Executors.newSingleThreadExecutor();
                try {
                    Future<?> accepted = acceptExec.submit(() -> {
                        try (Socket sock = tlsProbe.accept()) {
                            sock.setSoTimeout(5_000);
                            InputStream in = sock.getInputStream();
                            int b0 = in.read();
                            int b1 = in.read();
                            helloBytes.set(new byte[] {(byte) b0, (byte) b1});
                        } catch (Throwable t) {
                            probeErr.set(t);
                        }
                    });
                    String endpoint = host + ":" + tlsProbe.getLocalPort();
                    try (DynamoDbBridgeClient client = DynamoDbBridgeClient.builder()
                            .projectId("test-proj")
                            .firestoreEndpoint(endpoint, false)
                            .build()) {
                        FirestoreOptions opts = client.nativeClient(Firestore.class).getOptions();
                        assertNull(opts.getEmulatorHost(), endpoint);
                        assertEquals(endpoint, opts.getHost());
                        assertEquals(endpoint, opts.getTransportChannelProvider().getEndpoint());
                        assertFalse(opts.getCredentials() instanceof FirestoreOptions.EmulatorCredentials);
                        assertFalse(opts.getCredentialsProvider().getCredentials()
                                instanceof FirestoreOptions.EmulatorCredentials);

                        try (DynamoDbBridgeClient child = client.forAuditActor(alice)) {
                            FirestoreOptions childOpts = child.nativeClient(Firestore.class).getOptions();
                            assertNull(childOpts.getEmulatorHost(), endpoint);
                            assertEquals(endpoint, childOpts.getHost());
                            assertEquals(endpoint, childOpts.getTransportChannelProvider().getEndpoint());
                            assertFalse(childOpts.getCredentials() instanceof FirestoreOptions.EmulatorCredentials);
                            assertFalse(childOpts.getCredentialsProvider().getCredentials()
                                    instanceof FirestoreOptions.EmulatorCredentials);
                        }

                        try {
                            client.nativeClient(Firestore.class)
                                    .collection("Orders")
                                    .document("TLS_INPROC")
                                    .get()
                                    .get(2, TimeUnit.SECONDS);
                        } catch (ExecutionException | TimeoutException expected) {
                            assertNotNull(expected);
                        }
                    }
                    accepted.get(10, TimeUnit.SECONDS);
                    assertNull(probeErr.get(), () -> "TLS probe error: " + probeErr.get());
                    byte[] got = helloBytes.get();
                    assertNotNull(got);
                    assertEquals((byte) 0x16, got[0], "expected TLS handshake record 0x16 for " + endpoint);
                    assertEquals((byte) 0x03, got[1], "expected TLS major version 0x03 for " + endpoint);
                } finally {
                    acceptExec.shutdownNow();
                    assertTrue(acceptExec.awaitTermination(5, TimeUnit.SECONDS));
                }
            }
        }

        // 2. In-process dns:/// target & emulatorHost options consistency.
        try (FakeFirestoreHarness harness = new FakeFirestoreHarness()) {
            String dnsTarget = "dns:///localhost:" + harness.port();
            try (DynamoDbBridgeClient dnsClient = DynamoDbBridgeClient.builder()
                    .projectId("test-proj")
                    .firestoreEndpoint(dnsTarget, true)
                    .build()) {
                FirestoreOptions opts = dnsClient.nativeClient(Firestore.class).getOptions();
                assertNull(opts.getEmulatorHost());
                assertEquals(dnsTarget, opts.getHost());
                assertEquals(dnsTarget, opts.getTransportChannelProvider().getEndpoint());
                assertFalse(opts.getCredentials() instanceof FirestoreOptions.EmulatorCredentials);
                assertFalse(opts.getCredentialsProvider().getCredentials()
                        instanceof FirestoreOptions.EmulatorCredentials);

                try (AuditScope scope = dnsClient.withAuditActor(alice)) {
                    assertEquals("alice@corp.com", scope.actor().actor());
                    dnsClient.putItem("Orders", Map.of(
                            "PK", DynamoAttributeValue.fromS("DNS_1"),
                            "v", DynamoAttributeValue.fromN("42")));
                    Map<String, DynamoAttributeValue> got = dnsClient.getItem(
                            "Orders", Map.of("PK", DynamoAttributeValue.fromS("DNS_1")));
                    assertNotNull(got);
                    assertEquals("42", got.get("v").n());
                }
                try (DynamoDbBridgeClient child = dnsClient.forAuditActor(alice)) {
                    var snap = child.nativeClient(Firestore.class)
                            .collection("Orders")
                            .whereEqualTo("v", 42L)
                            .get()
                            .get();
                    assertFalse(snap.isEmpty());
                }
                assertAllCapturedHaveReasonAndNoSecret(harness.captured, secret, "inproc:dns");
                assertTrue(harness.captured.stream().noneMatch(r -> r.allHeaderValues().contains("Bearer owner")));
            }

            String emuAddr = "127.0.0.1:" + harness.port();
            try (DynamoDbBridgeClient emuClient = DynamoDbBridgeClient.builder()
                    .projectId("test-proj")
                    .emulatorHost(emuAddr)
                    .build()) {
                FirestoreOptions opts = emuClient.nativeClient(Firestore.class).getOptions();
                assertEquals(emuAddr, opts.getEmulatorHost());
                assertEquals(emuAddr, opts.getTransportChannelProvider().getEndpoint());
                assertEquals("Emulator", opts.getCredentials().getAuthenticationType());
                assertEquals("Emulator", opts.getCredentialsProvider().getCredentials().getAuthenticationType());
            }
        }
    }

    @Test
    void firestoreEmulatorHostEnvMatrixAndTlsImmunitySubprocess() throws Exception {
        Path tempHome = Files.createTempDirectory("dynamodb-env-probe-");
        try {
            // 1 & 2. tls-endpoint and tls-localhost-endpoint: TLS ClientHello on tlsProbe, 0 on hijackTrapPort.
            for (String mode : List.of("tls-endpoint", "tls-localhost-endpoint")) {
                try (ServerSocket tlsProbe = new ServerSocket(0, 8, InetAddress.getByName("127.0.0.1"));
                     ServerSocket hijackTrap = new ServerSocket(0, 8, InetAddress.getByName("127.0.0.1"))) {
                    tlsProbe.setSoTimeout(15_000);
                    hijackTrap.setSoTimeout(200);
                    AtomicReference<byte[]> helloBytes = new AtomicReference<>();
                    AtomicReference<Throwable> probeErr = new AtomicReference<>();
                    AtomicInteger hijackCount = new AtomicInteger();
                    AtomicInteger stopTrap = new AtomicInteger();

                    ExecutorService exec = Executors.newFixedThreadPool(2);
                    try {
                        Future<?> tlsFuture = exec.submit(() -> {
                            try (Socket sock = tlsProbe.accept()) {
                                sock.setSoTimeout(5_000);
                                InputStream in = sock.getInputStream();
                                int b0 = in.read();
                                int b1 = in.read();
                                helloBytes.set(new byte[] {(byte) b0, (byte) b1});
                            } catch (Throwable t) {
                                probeErr.set(t);
                            }
                        });
                        Future<?> trapFuture = exec.submit(() -> {
                            while (stopTrap.get() == 0) {
                                try (Socket sock = hijackTrap.accept()) {
                                    if (sock.getLocalPort() >= 0) {
                                        hijackCount.incrementAndGet();
                                    }
                                } catch (SocketTimeoutException ignored) {
                                    continue;
                                } catch (IOException ignored) {
                                    break;
                                }
                            }
                        });

                        String output = runEnvProbe(
                                tempHome,
                                "127.0.0.1:" + hijackTrap.getLocalPort(),
                                mode,
                                "test-proj",
                                String.valueOf(tlsProbe.getLocalPort()));
                        stopTrap.set(1);
                        tlsFuture.get(15, TimeUnit.SECONDS);
                        trapFuture.get(5, TimeUnit.SECONDS);

                        assertNull(probeErr.get(), () -> mode + " TLS probe error: " + probeErr.get() + "\n" + output);
                        byte[] got = helloBytes.get();
                        assertNotNull(got, mode + ": expected TLS ClientHello bytes\n" + output);
                        assertEquals((byte) 0x16, got[0], mode + ": expected 0x16 TLS record\n" + output);
                        assertEquals((byte) 0x03, got[1], mode + ": expected 0x03 TLS version\n" + output);
                        assertEquals(0, hijackCount.get(), mode + ": hijackTrapPort must receive 0 connections\n" + output);
                    } finally {
                        stopTrap.set(1);
                        exec.shutdownNow();
                        assertTrue(exec.awaitTermination(5, TimeUnit.SECONDS));
                    }
                }
            }

            // 3, 4, 5. plaintext-endpoint, dns-endpoint, emulator-precedence against FakeFirestoreHarness + hijackTrapPort.
            for (String mode : List.of("plaintext-endpoint", "dns-endpoint", "emulator-precedence")) {
                try (FakeFirestoreHarness harness = new FakeFirestoreHarness();
                     ServerSocket hijackTrap = new ServerSocket(0, 8, InetAddress.getByName("127.0.0.1"))) {
                    hijackTrap.setSoTimeout(200);
                    AtomicInteger hijackCount = new AtomicInteger();
                    AtomicInteger stopTrap = new AtomicInteger();
                    ExecutorService trapExec = Executors.newSingleThreadExecutor();
                    try {
                        Future<?> trapFuture = trapExec.submit(() -> {
                            while (stopTrap.get() == 0) {
                                try (Socket sock = hijackTrap.accept()) {
                                    if (sock.getLocalPort() >= 0) {
                                        hijackCount.incrementAndGet();
                                    }
                                } catch (SocketTimeoutException ignored) {
                                    continue;
                                } catch (IOException ignored) {
                                    break;
                                }
                            }
                        });

                        String output = runEnvProbe(
                                tempHome,
                                "127.0.0.1:" + hijackTrap.getLocalPort(),
                                mode,
                                "test-proj",
                                String.valueOf(harness.port()));
                        stopTrap.set(1);
                        trapFuture.get(5, TimeUnit.SECONDS);

                        assertEquals(0, hijackCount.get(), mode + ": hijackTrapPort must receive 0 connections\n" + output);
                        assertAllCapturedHaveReasonAndNoSecret(harness.captured, "env-probe-secret", mode);
                        assertTrue(harness.captured.stream()
                                .allMatch(r -> r.requestReason().contains("actor=alice@corp.com")),
                                mode + ": missing actor=alice@corp.com in " + harness.captured);
                        if ("emulator-precedence".equals(mode)) {
                            assertTrue(harness.captured.stream()
                                    .allMatch(r -> r.allHeaderValues().contains("Bearer owner")),
                                    mode + ": expected Bearer owner header in " + harness.captured);
                        } else {
                            assertTrue(harness.captured.stream()
                                    .noneMatch(r -> r.allHeaderValues().contains("Bearer owner")),
                                    mode + ": unexpected Bearer owner on firestoreEndpoint in " + harness.captured);
                        }
                    } finally {
                        stopTrap.set(1);
                        trapExec.shutdownNow();
                        assertTrue(trapExec.awaitTermination(5, TimeUnit.SECONDS));
                    }
                }
            }

            // 6. env-fallback: FIRESTORE_EMULATOR_HOST=127.0.0.1:<harnessPort>, no builder override.
            try (FakeFirestoreHarness harness = new FakeFirestoreHarness()) {
                String output = runEnvProbe(
                        tempHome,
                        "127.0.0.1:" + harness.port(),
                        "env-fallback",
                        "test-proj",
                        String.valueOf(harness.port()));
                assertAllCapturedHaveReasonAndNoSecret(harness.captured, "env-probe-secret", "env-fallback");
                assertTrue(harness.captured.stream()
                        .allMatch(r -> r.requestReason().contains("actor=alice@corp.com")),
                        "env-fallback: missing actor in " + output + " / " + harness.captured);
                assertTrue(harness.captured.stream()
                        .allMatch(r -> r.allHeaderValues().contains("Bearer owner")),
                        "env-fallback: expected Bearer owner in " + harness.captured);
            }

            // 7. empty-env: FIRESTORE_EMULATOR_HOST="" must not throw IllegalArgumentException.
            String emptyOut = runEnvProbe(tempHome, "", "empty-env", "test-proj", "0");
            assertTrue(emptyOut.contains("ENV_PROBE_OK:empty-env"), emptyOut);
        } finally {
            try (var stream = Files.walk(tempHome)) {
                stream.sorted(Comparator.reverseOrder()).forEach(path -> {
                    try {
                        Files.deleteIfExists(path);
                    } catch (IOException ex) {
                        TEST_LOGGER.log(Level.FINE, "Best-effort temp cleanup failed for " + path, ex);
                    }
                });
            }
        }
    }

    private static String runEnvProbe(
            Path tempHome, String envEmulatorHost, String mode, String projectId, String portArg)
            throws Exception {
        String javaBin = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        String classpath = System.getProperty("java.class.path");
        ProcessBuilder pb = new ProcessBuilder(
                javaBin,
                "-Duser.home=" + tempHome.toAbsolutePath(),
                "-cp",
                classpath,
                EnvProbe.class.getName(),
                mode,
                projectId,
                portArg);
        Map<String, String> env = pb.environment();
        env.put("HOME", tempHome.toAbsolutePath().toString());
        env.put("NO_GCE_CHECK", "true");
        env.put("GCE_METADATA_HOST", "127.0.0.1:1");
        if (envEmulatorHost == null) {
            env.remove("FIRESTORE_EMULATOR_HOST");
        } else {
            env.put("FIRESTORE_EMULATOR_HOST", envEmulatorHost);
        }
        pb.redirectErrorStream(true);
        Process proc = pb.start();
        try {
            byte[] outBytes = proc.getInputStream().readAllBytes();
            boolean finished = proc.waitFor(30, TimeUnit.SECONDS);
            String output = new String(outBytes, StandardCharsets.UTF_8);
            assertTrue(finished, "EnvProbe timed out for mode=" + mode + "\n" + output);
            assertEquals(0, proc.exitValue(), "EnvProbe failed for mode=" + mode + "\n" + output);
            return output;
        } finally {
            if (proc.isAlive()) {
                proc.destroyForcibly();
            }
        }
    }

    public static final class EnvProbe {
        private EnvProbe() {}

        public static void main(String[] args) throws Exception {
            if (args.length < 3) {
                throw new IllegalArgumentException("Usage: EnvProbe <mode> <projectId> <port>");
            }
            String mode = args[0];
            String projectId = args[1];
            int port = Integer.parseInt(args[2]);
            AuditActor alice = AuditActor.builder()
                    .actor("alice@corp.com")
                    .oidcToken("env-probe-secret")
                    .build();

            switch (mode) {
                case "tls-endpoint" -> runTlsProbe(projectId, "127.0.0.1:" + port, alice);
                case "tls-localhost-endpoint" -> runTlsProbe(projectId, "localhost:" + port, alice);
                case "plaintext-endpoint" -> runEndpointCrudProbe(projectId, "127.0.0.1:" + port, alice);
                case "dns-endpoint" -> runEndpointCrudProbe(projectId, "dns:///localhost:" + port, alice);
                case "emulator-precedence" -> runEmulatorProbe(
                        DynamoDbBridgeClient.builder()
                                .projectId(projectId)
                                .emulatorHost("127.0.0.1:" + port)
                                .build(),
                        "127.0.0.1:" + port,
                        alice);
                case "env-fallback" -> runEmulatorProbe(
                        DynamoDbBridgeClient.builder()
                                .projectId(projectId)
                                .build(),
                        "127.0.0.1:" + port,
                        alice);
                case "empty-env" -> runEmptyEnvProbe(projectId, alice);
                default -> throw new IllegalArgumentException("Unknown mode: " + mode);
            }
            System.out.println("ENV_PROBE_OK:" + mode);
        }

        private static void runTlsProbe(String projectId, String endpoint, AuditActor alice) throws Exception {
            try (DynamoDbBridgeClient client = DynamoDbBridgeClient.builder()
                    .projectId(projectId)
                    .firestoreEndpoint(endpoint, false)
                    .build()) {
                assertNonEmulatorOptions(client.nativeClient(Firestore.class).getOptions(), endpoint);
                try (DynamoDbBridgeClient child = client.forAuditActor(alice)) {
                    assertNonEmulatorOptions(child.nativeClient(Firestore.class).getOptions(), endpoint);
                }
                try {
                    client.nativeClient(Firestore.class)
                            .collection("Orders")
                            .document("TLS_PROBE")
                            .get()
                            .get(2, TimeUnit.SECONDS);
                } catch (ExecutionException | TimeoutException expected) {
                    TEST_LOGGER.log(Level.FINE, "Expected TLS probe termination", expected);
                }
            }
        }

        private static void runEndpointCrudProbe(String projectId, String endpoint, AuditActor alice)
                throws Exception {
            try (DynamoDbBridgeClient client = DynamoDbBridgeClient.builder()
                    .projectId(projectId)
                    .firestoreEndpoint(endpoint, true)
                    .build()) {
                assertNonEmulatorOptions(client.nativeClient(Firestore.class).getOptions(), endpoint);
                exerciseCrudAndChild(client, alice, true, endpoint);
            }
        }

        private static void runEmulatorProbe(
                DynamoDbBridgeClient client, String expectedEmulator, AuditActor alice) throws Exception {
            try (client) {
                assertEmulatorOptions(client.nativeClient(Firestore.class).getOptions(), expectedEmulator);
                exerciseCrudAndChild(client, alice, false, expectedEmulator);
            }
        }

        private static void runEmptyEnvProbe(String projectId, AuditActor alice) throws Exception {
            try (DynamoDbBridgeClient client = DynamoDbBridgeClient.builder()
                    .projectId(projectId)
                    .build()) {
                FirestoreOptions opts = client.nativeClient(Firestore.class).getOptions();
                if (opts.getEmulatorHost() != null) {
                    throw new AssertionError("Expected null emulatorHost, got " + opts.getEmulatorHost());
                }
                if (opts.getCredentials() instanceof FirestoreOptions.EmulatorCredentials) {
                    throw new AssertionError("Unexpected EmulatorCredentials on empty-env");
                }
                if (opts.getCredentialsProvider().getCredentials() instanceof FirestoreOptions.EmulatorCredentials) {
                    throw new AssertionError("Unexpected EmulatorCredentials in provider on empty-env");
                }
                try (DynamoDbBridgeClient child = client.forAuditActor(alice)) {
                    FirestoreOptions childOpts = child.nativeClient(Firestore.class).getOptions();
                    if (childOpts.getEmulatorHost() != null) {
                        throw new AssertionError(
                                "Expected null emulatorHost on child, got " + childOpts.getEmulatorHost());
                    }
                    if (childOpts.getCredentials() instanceof FirestoreOptions.EmulatorCredentials) {
                        throw new AssertionError("Unexpected EmulatorCredentials on child");
                    }
                }
            }
        }

        private static void exerciseCrudAndChild(
                DynamoDbBridgeClient client, AuditActor alice, boolean expectNonEmulator, String expectedEndpoint)
                throws Exception {
            try (AuditScope scope = client.withAuditActor(alice)) {
                if (!"alice@corp.com".equals(scope.actor().actor())) {
                    throw new AssertionError("Unexpected actor: " + scope.actor().actor());
                }
                client.putItem("Orders", Map.of(
                        "PK", DynamoAttributeValue.fromS("PROBE_1"),
                        "v", DynamoAttributeValue.fromN("42")));
                Map<String, DynamoAttributeValue> got = client.getItem(
                        "Orders", Map.of("PK", DynamoAttributeValue.fromS("PROBE_1")));
                if (got == null || !"42".equals(got.get("v").n())) {
                    throw new AssertionError("Expected v=42 from getItem, got " + got);
                }
            }
            try (DynamoDbBridgeClient child = client.forAuditActor(alice)) {
                FirestoreOptions childOpts = child.nativeClient(Firestore.class).getOptions();
                if (expectNonEmulator) {
                    assertNonEmulatorOptions(childOpts, expectedEndpoint);
                } else {
                    assertEmulatorOptions(childOpts, expectedEndpoint);
                }
                var snap = child.nativeClient(Firestore.class)
                        .collection("Orders")
                        .whereEqualTo("v", 42L)
                        .get()
                        .get();
                if (snap.isEmpty()) {
                    throw new AssertionError("Expected non-empty query result from child nativeClient");
                }
            }
        }

        private static void assertNonEmulatorOptions(FirestoreOptions opts, String expectedEndpoint)
                throws Exception {
            if (opts.getEmulatorHost() != null) {
                throw new AssertionError("Expected emulatorHost==null, got " + opts.getEmulatorHost());
            }
            if (!expectedEndpoint.equals(opts.getHost())) {
                throw new AssertionError("Expected host=" + expectedEndpoint + ", got " + opts.getHost());
            }
            String channelEndpoint = opts.getTransportChannelProvider().getEndpoint();
            if (!expectedEndpoint.equals(channelEndpoint)) {
                throw new AssertionError(
                        "Expected channelEndpoint=" + expectedEndpoint + ", got " + channelEndpoint);
            }
            Credentials creds = opts.getCredentials();
            if (creds instanceof FirestoreOptions.EmulatorCredentials) {
                throw new AssertionError("Unexpected EmulatorCredentials in getCredentials()");
            }
            Credentials provided = opts.getCredentialsProvider().getCredentials();
            if (provided instanceof FirestoreOptions.EmulatorCredentials) {
                throw new AssertionError("Unexpected EmulatorCredentials in getCredentialsProvider()");
            }
        }

        private static void assertEmulatorOptions(FirestoreOptions opts, String expectedEmulator)
                throws Exception {
            if (!expectedEmulator.equals(opts.getEmulatorHost())) {
                throw new AssertionError(
                        "Expected emulatorHost=" + expectedEmulator + ", got " + opts.getEmulatorHost());
            }
            String channelEndpoint = opts.getTransportChannelProvider().getEndpoint();
            if (!expectedEmulator.equals(channelEndpoint)) {
                throw new AssertionError(
                        "Expected channelEndpoint=" + expectedEmulator + ", got " + channelEndpoint);
            }
            if (!"Emulator".equals(opts.getCredentials().getAuthenticationType())) {
                throw new AssertionError(
                        "Expected Emulator auth type, got " + opts.getCredentials().getAuthenticationType());
            }
            if (!"Emulator".equals(opts.getCredentialsProvider().getCredentials().getAuthenticationType())) {
                throw new AssertionError(
                        "Expected Emulator provider auth type, got "
                                + opts.getCredentialsProvider().getCredentials().getAuthenticationType());
            }
        }
    }
}
