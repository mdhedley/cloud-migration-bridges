package io.github.mdhedley.cloudmigrationbridges.azure.cosmos;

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
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.junit.jupiter.api.Test;

class CosmosBridgeClientTest {

    private static final class InMemoryBackend implements CosmosBridgeClient.DocumentStoreBackend {
        final Map<String, Map<String, CosmosBridgeClient.StoredDoc>> cols = new ConcurrentHashMap<>();
        final List<String> recordedReasons = new ArrayList<>();
        final AtomicLong clock = new AtomicLong(1_700_000_000_000_000_000L);

        @Override
        public CosmosBridgeClient.StoredDoc get(String collection, String id) {
            CosmosBridgeClient.currentRequestReason().ifPresent(recordedReasons::add);
            CosmosBridgeClient.StoredDoc d = cols.getOrDefault(collection, Map.of()).get(id);
            if (d == null) {
                return null;
            }
            @SuppressWarnings("unchecked")
            Map<String, Object> copy = (Map<String, Object>) CosmosCodec.deepClone(d.fields());
            return new CosmosBridgeClient.StoredDoc(id, copy, d.updateTimeNs());
        }

        @Override
        public void set(String collection, String id, Map<String, Object> fields) {
            CosmosBridgeClient.currentRequestReason().ifPresent(recordedReasons::add);
            @SuppressWarnings("unchecked")
            Map<String, Object> copy = (Map<String, Object>) CosmosCodec.deepClone(fields);
            cols.computeIfAbsent(collection, k -> new ConcurrentHashMap<>())
                    .put(id, new CosmosBridgeClient.StoredDoc(id, copy, clock.addAndGet(1_000_000L)));
        }

        @Override
        public void delete(String collection, String id) {
            CosmosBridgeClient.currentRequestReason().ifPresent(recordedReasons::add);
            cols.getOrDefault(collection, Map.of()).remove(id);
        }

        @Override
        public List<CosmosBridgeClient.StoredDoc> list(String collection) {
            CosmosBridgeClient.currentRequestReason().ifPresent(recordedReasons::add);
            List<CosmosBridgeClient.StoredDoc> out = new ArrayList<>();
            for (Map.Entry<String, CosmosBridgeClient.StoredDoc> e :
                    cols.getOrDefault(collection, Map.of()).entrySet()) {
                out.add(new CosmosBridgeClient.StoredDoc(e.getKey(), e.getValue().fields(), e.getValue().updateTimeNs()));
            }
            return out;
        }

        @Override
        public synchronized <T> T runInTransaction(Function<CosmosBridgeClient.TxContext, T> fn) {
            List<Runnable> pending = new ArrayList<>();
            T res = fn.apply(new CosmosBridgeClient.TxContext() {
                @Override
                public CosmosBridgeClient.StoredDoc get(String collection, String id) {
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
        final AtomicLong clockSec = new AtomicLong(1_700_000_000L);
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
                        public void onHalfClose() { delegate.onHalfClose(); }

                        @Override
                        public void onCancel() { delegate.onCancel(); }

                        @Override
                        public void onComplete() { delegate.onComplete(); }

                        @Override
                        public void onReady() { delegate.onReady(); }
                    };
                }
            };

            ServerServiceDefinition fakeFirestoreService = ServerServiceDefinition.builder(
                            "google.firestore.v1.Firestore")
                    .addMethod(commitDesc, ServerCalls.asyncUnaryCall((CommitRequest request, StreamObserver<CommitResponse> obs) -> {
                        for (Write write : request.getWritesList()) {
                            String name = write.hasUpdate() ? write.getUpdate().getName() : write.getDelete();
                            if (!name.isEmpty() && abortOnceCommitTargets.remove(name)) {
                                obs.onError(Status.ABORTED.withDescription("simulated contention").asRuntimeException());
                                return;
                            }
                        }
                        Timestamp ts = Timestamp.newBuilder().setSeconds(clockSec.incrementAndGet()).build();
                        CommitResponse.Builder resp = CommitResponse.newBuilder().setCommitTime(ts);
                        for (Write write : request.getWritesList()) {
                            if (write.hasUpdate()) {
                                Document updated = write.getUpdate().toBuilder().setUpdateTime(ts).build();
                                storedDocs.put(write.getUpdate().getName(), updated);
                            } else if (write.hasDelete()) {
                                storedDocs.remove(write.getDelete());
                            }
                            resp.addWriteResults(WriteResult.newBuilder().setUpdateTime(ts).build());
                        }
                        obs.onNext(resp.build());
                        obs.onCompleted();
                    }))
                    .addMethod(batchGetDesc, ServerCalls.asyncServerStreamingCall(
                            (BatchGetDocumentsRequest request, StreamObserver<BatchGetDocumentsResponse> obs) -> {
                                Timestamp ts = Timestamp.newBuilder().setSeconds(clockSec.get()).build();
                                for (String docName : request.getDocumentsList()) {
                                    Document doc = storedDocs.get(docName);
                                    if (doc != null) {
                                        obs.onNext(BatchGetDocumentsResponse.newBuilder()
                                                .setFound(doc)
                                                .setReadTime(ts)
                                                .build());
                                    } else {
                                        obs.onNext(BatchGetDocumentsResponse.newBuilder()
                                                .setMissing(docName)
                                                .setReadTime(ts)
                                                .build());
                                    }
                                }
                                obs.onCompleted();
                            }))
                    .addMethod(beginTxDesc, ServerCalls.asyncUnaryCall(
                            (BeginTransactionRequest request, StreamObserver<BeginTransactionResponse> obs) -> {
                                obs.onNext(BeginTransactionResponse.newBuilder()
                                        .setTransaction(ByteString.copyFromUtf8("tx-" + txSeq.incrementAndGet()))
                                        .build());
                                obs.onCompleted();
                            }))
                    .addMethod(rollbackDesc, ServerCalls.asyncUnaryCall((RollbackRequest request, StreamObserver<Empty> obs) -> {
                        obs.onNext(Empty.getDefaultInstance());
                        obs.onCompleted();
                    }))
                    .addMethod(runQueryDesc, ServerCalls.asyncServerStreamingCall(
                            (RunQueryRequest request, StreamObserver<RunQueryResponse> obs) -> {
                                StructuredQuery query = request.getStructuredQuery();
                                String collectionId = query.getFromCount() > 0 ? query.getFrom(0).getCollectionId() : "";
                                String needle = "/documents/" + collectionId + "/";
                                Timestamp ts = Timestamp.newBuilder().setSeconds(clockSec.get()).build();
                                boolean emitted = false;
                                for (Map.Entry<String, Document> e : storedDocs.entrySet()) {
                                    if (!collectionId.isEmpty() && !e.getKey().contains(needle)) {
                                        continue;
                                    }
                                    if (matchesQueryFilter(e.getValue(), query)) {
                                        obs.onNext(RunQueryResponse.newBuilder()
                                                .setDocument(e.getValue())
                                                .setReadTime(ts)
                                                .build());
                                        emitted = true;
                                    }
                                }
                                if (!emitted) {
                                    obs.onNext(RunQueryResponse.newBuilder().setReadTime(ts).build());
                                }
                                obs.onCompleted();
                            }))
                    .build();

            this.server = Grpc.newServerBuilderForPort(0, InsecureServerCredentials.create())
                    .addService(ServerInterceptors.intercept(fakeFirestoreService, captureInterceptor))
                    .build()
                    .start();
        }

        int port() { return server.getPort(); }

        private static void extractTargets(Object message, List<String> targets) {
            if (message instanceof CommitRequest commit) {
                for (Write w : commit.getWritesList()) {
                    if (w.hasUpdate()) targets.add(w.getUpdate().getName());
                    else if (w.hasDelete()) targets.add(w.getDelete());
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
            assertTrue(rpc.requestReason().contains("src=cosmos.") || rpc.requestReason().contains("src=table."),
                    "missing src=cosmos./table. in '" + rpc.requestReason() + "' (" + contextLabel + ")");
            for (String headerVal : rpc.allHeaderValues()) {
                assertFalse(headerVal.contains(secret), "oidcToken leaked on gRPC wire (" + contextLabel + ")");
            }
        }
    }

    @Test
    void codecEtagTtlPatchAndStrictModeParity() {
        assertEquals("TENANT#77#~#ord-9001", CosmosCodec.cosmosDocId("TENANT#77", "ord-9001"));
        assertEquals("~b64u~YS9i#~#~b64u~Yy9k", CosmosCodec.cosmosDocId("a/b", "c/d"));
        assertEquals("~b64u~X19wcm90b19f#~#~b64u~X19wcm90b19f", CosmosCodec.cosmosDocId("__proto__", "__proto__"));
        assertEquals("~b64u~Lg#~#~b64u~Li4", CosmosCodec.cosmosDocId(".", ".."));
        assertEquals("p1#~#~x~612f62", CosmosCodec.tableDocId("p1", "a/b"));

        long ns = 1_700_000_000_123_456_789L;
        String etag = CosmosCodec.formatCosmosEtag(ns);
        assertEquals(String.format("\"%020d\"", ns), etag);
        assertEquals(ns, CosmosCodec.parseCosmosEtag(etag));
        assertTrue(CosmosCodec.formatAzureTableEtag(ns).startsWith("\"0x"));

        Map<String, Object> item = new LinkedHashMap<>();
        item.put("id", "ord-1");
        item.put("tenantId", "acme");
        item.put("ttl", -1);
        item.put("total", 42);

        Map<String, Object> bilingual = CosmosCodec.itemToDocumentFields(
                item, "acme", SchemaMode.BILINGUAL_NATIVE, "REJECT_413", false);
        assertEquals(-1, ((Number) bilingual.get("ttl")).intValue());
        assertFalse(bilingual.containsKey(CosmosCodec.EXPIRE_AT_FIELD));
        assertFalse(bilingual.containsKey("pk"));
        Map<String, Object> decodedB = CosmosCodec.documentFieldsToCosmosItem(bilingual, "shop", "orders", "ord-1", ns);
        assertEquals(-1, ((Number) decodedB.get("ttl")).intValue());
        assertEquals(etag, decodedB.get("_etag"));

        Map<String, Object> strict = CosmosCodec.itemToDocumentFields(
                item, "acme", SchemaMode.STRICT_ENVELOPE, "REJECT_413", false);
        assertTrue(strict.containsKey(CosmosCodec.STRICT_RAW_FIELD));
        assertEquals("ord-1", strict.get("id"));
        Map<String, Object> decodedS = CosmosCodec.documentFieldsToCosmosItem(strict, "shop", "orders", "ord-1", ns);
        assertEquals(42, ((Number) decodedS.get("total")).intValue());
        assertEquals(-1, ((Number) decodedS.get("ttl")).intValue());

        assertThrows(CosmosBridgeException.BadRequestException.class, () ->
                CosmosCodec.itemToDocumentFields(Map.of("id", "  "), "p", SchemaMode.BILINGUAL_NATIVE, "AUTO_CHUNK", true));
        assertThrows(CosmosBridgeException.BadRequestException.class, () ->
                CosmosCodec.itemToDocumentFields(Map.of("id", "t1", "ttl", -2), "p", SchemaMode.BILINGUAL_NATIVE, "AUTO_CHUNK", true));
        assertThrows(CosmosBridgeException.BadRequestException.class, () ->
                CosmosCodec.itemToDocumentFields(Map.of("id", "t2", "ttl", 1.5), "p", SchemaMode.BILINGUAL_NATIVE, "AUTO_CHUNK", true));

        Map<String, Object> tooLarge = Map.of("id", "big", "tenantId", "p", "blob", "x".repeat(CosmosCodec.MAX_COSMOS_ITEM_BYTES + 1));
        assertThrows(CosmosBridgeException.PayloadTooLargeException.class, () ->
                CosmosCodec.itemToDocumentFields(tooLarge, "p", SchemaMode.BILINGUAL_NATIVE, "REJECT_413", false));
    }

    @Test
    void cosmosCrudPatchQueryBatchAndTablesInMemory() {
        InMemoryBackend backend = new InMemoryBackend();
        try (CosmosBridgeClient client = CosmosBridgeClient.builder()
                .projectId("test-proj")
                .schemaMode(SchemaMode.BILINGUAL_NATIVE)
                .backend(backend)
                .build()) {
            CosmosBridgeClient.ContainerProxy orders = client.getDatabase("shop").getContainer("orders");
            assertInstanceOf(CosmosBridgeClient.ContainerProxy.class, orders);

            Map<String, Object> created = orders.createItem(Map.of(
                    "id", "o1", "tenantId", "TENANT#77", "total", 10, "ttl", -1,
                    "tags", List.of("vip", "fast"), "legacy", "oldVal"), "TENANT#77");
            assertEquals(-1, ((Number) created.get("ttl")).intValue());
            String etag = (String) created.get("_etag");
            assertNotNull(etag);

            assertThrows(CosmosBridgeException.ConflictException.class, () ->
                    orders.createItem(Map.of("id", "o1", "tenantId", "TENANT#77"), "TENANT#77"));

            assertThrows(CosmosBridgeException.PreconditionFailedException.class, () ->
                    orders.replaceItem("o1", Map.of("id", "o1", "tenantId", "TENANT#77", "total", 20), "TENANT#77", "\"999\""));

            Map<String, Object> patched = orders.patchItem("o1", "TENANT#77", List.of(
                    CosmosCodec.PatchOp.of("incr", "/total", 5),
                    CosmosCodec.PatchOp.of("set", "/note", "ok"),
                    CosmosCodec.PatchOp.move("/legacy", "/archived")), "from c where c.total = 10", etag);
            assertEquals(15, ((Number) patched.get("total")).intValue());
            assertEquals("ok", patched.get("note"));
            assertEquals("oldVal", patched.get("archived"));
            assertFalse(patched.containsKey("legacy"));

            assertThrows(CosmosBridgeException.PreconditionFailedException.class, () ->
                    orders.patchItem("o1", "TENANT#77", List.of(CosmosCodec.PatchOp.of("set", "/note", "no")),
                            "from c where c.total = 10", null));

            List<CosmosCodec.PatchOp> eleven = new ArrayList<>();
            for (int i = 0; i < 11; i++) {
                eleven.add(CosmosCodec.PatchOp.of("set", "/k" + i, i));
            }
            assertThrows(CosmosBridgeException.BadRequestException.class, () ->
                    orders.patchItem("o1", "TENANT#77", eleven, null, null));

            // Create doc in another partition & verify tenantId partitionKey query + SQL WHERE predicates + projections
            orders.createItem(Map.of("id", "o2", "tenantId", "TENANT#88", "total", 99, "tags", List.of("vip")), "TENANT#88");
            List<Object> qRes = orders.queryItems(
                    "SELECT VALUE c.id FROM c WHERE ARRAY_CONTAINS(c.tags, @tag) AND c.total >= 15 AND c.total <> 99 AND STARTSWITH(c.note, 'o') AND NOT IS_NULL(c.archived)",
                    Map.of("@tag", "vip"), "TENANT#77");
            assertEquals(List.of("o1"), qRes);

            List<Object> projRes = orders.queryItems(
                    "SELECT c.id, c.total AS amt FROM c WHERE IS_DEFINED(c.archived) AND CONTAINS(c.archived, 'Val') AND ENDSWITH(c.archived, 'Val')",
                    Map.of(), "TENANT#77");
            assertEquals(1, projRes.size());
            @SuppressWarnings("unchecked")
            Map<String, Object> projRow = (Map<String, Object>) projRes.get(0);
            assertEquals("o1", projRow.get("id"));
            assertEquals(15L, ((Number) projRow.get("amt")).longValue());

            assertThrows(CosmosBridgeException.BadRequestException.class, () ->
                    orders.queryItems("SELECT * FROM c WHERE UNKNOWN_FN(c.id) = 1", Map.of(), "TENANT#77"));
            assertThrows(CosmosBridgeException.BadRequestException.class, () ->
                    orders.queryItems("SELECT * FROM c WHERE (c.total = 1", Map.of(), "TENANT#77"));
            for (String goodSciSql : List.of(
                    "SELECT TOP 1e2 * FROM c",
                    "SELECT * FROM c OFFSET 1e2 LIMIT 1",
                    "SELECT * FROM c OFFSET 0 LIMIT 1e2")) {
                orders.queryItems(goodSciSql, Map.of(), "TENANT#77");
            }
            for (String badSql : List.of(
                    "SELECT TOP 1e-2 * FROM c",
                    "SELECT TOP 1.5 * FROM c",
                    "SELECT TOP 99999999999 * FROM c",
                    "SELECT * FROM c OFFSET 1e-2 LIMIT 1",
                    "SELECT * FROM c OFFSET 0 LIMIT 1.5",
                    "SELECT * FROM c OFFSET 99999999999 LIMIT 1",
                    "SELECT * FROM c OFFSET 0 LIMIT 99999999999",
                    "SELECT * FROM c WHERE c.total = 1e500")) {
                assertThrows(CosmosBridgeException.BadRequestException.class, () ->
                        orders.queryItems(badSql, Map.of(), "TENANT#77"));
            }
            assertEquals(List.of(), orders.queryItems(
                    "SELECT * FROM c WHERE c.total = 999999999999999999999999999",
                    Map.of(), "TENANT#77"));

            // TransactionalBatch Upsert + Patch success
            List<CosmosBridgeException.BatchResultEntry> batchOk = orders.executeTransactionalBatch(List.of(
                    CosmosBridgeClient.BatchOp.upsert(Map.of("id", "u1", "tenantId", "TENANT#77", "count", 1)),
                    CosmosBridgeClient.BatchOp.patch("u1", null, Map.of(
                            "operations", List.of(CosmosCodec.PatchOp.of("incr", "/count", 4))))),
                    "TENANT#77");
            assertEquals(201, batchOk.get(0).statusCode());
            assertEquals(200, batchOk.get(1).statusCode());
            assertEquals(5L, ((Number) orders.readItem("u1", "TENANT#77").get("count")).longValue());

            CosmosBridgeException.BatchFailedException bfe = assertThrows(
                    CosmosBridgeException.BatchFailedException.class,
                    () -> orders.executeTransactionalBatch(List.of(
                            CosmosBridgeClient.BatchOp.create(Map.of("id", "b1", "tenantId", "TENANT#77")),
                            CosmosBridgeClient.BatchOp.replace("o1", "\"stale\"", Map.of("id", "o1", "tenantId", "TENANT#77"))),
                            "TENANT#77"));
            assertEquals(412, bfe.statusCode());
            assertEquals(424, bfe.results().get(0).statusCode());
            assertEquals(412, bfe.results().get(1).statusCode());
            assertThrows(CosmosBridgeException.NotFoundException.class, () -> orders.readItem("b1", "TENANT#77"));

            // _cosmos_overflow AUTO_CHUNK write + read reassembly
            String bigBlob = "z".repeat(1_200_000);
            Map<String, Object> bigOut = orders.createItem(
                    Map.of("id", "big-1", "tenantId", "TENANT#77", "blob", bigBlob), "TENANT#77");
            assertEquals(bigBlob, bigOut.get("blob"));
            assertTrue(backend.cols.containsKey(CosmosCodec.OVERFLOW_COLLECTION));
            assertEquals(bigBlob, orders.readItem("big-1", "TENANT#77").get("blob"));

            CosmosBridgeClient.TableProxy table = client.getTableClient("vectable");
            Map<String, Object> ent = table.createEntity(Map.of("PartitionKey", "p1", "RowKey", "r1", "v", 7));
            assertTrue(String.valueOf(ent.get("odata.etag")).startsWith("\"0x"));
            assertEquals(7, ((Number) table.getEntity("p1", "r1").get("v")).intValue());
            assertThrows(CosmosBridgeException.ConflictException.class, () ->
                    table.submitTransaction(List.of(
                            Map.of("PartitionKey", "p1", "RowKey", "dup"),
                            Map.of("PartitionKey", "p1", "RowKey", "dup"))));
            assertThrows(CosmosBridgeException.BadRequestException.class, () ->
                    table.submitTransaction(List.of(
                            Map.of("PartitionKey", "p1", "RowKey", "a"),
                            Map.of("PartitionKey", "p2", "RowKey", "b"))));
        }
    }

    @Test
    void auditActorPropagationAndConcreteReturnTypesAcrossFirestore() throws Exception {
        String secret = "super-secret-oidc";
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
            @Override public void flush() {}
            @Override public void close() {}
        };
        grpcCtxLogger.addHandler(logCapture);
        bridgeCtxLogger.addHandler(logCapture);
        ExecutorService exec = Executors.newSingleThreadExecutor();
        try (FakeFirestoreHarness harness = new FakeFirestoreHarness();
             CosmosBridgeClient client = CosmosBridgeClient.builder()
                     .projectId("test-proj")
                     .emulatorHost("127.0.0.1:" + harness.port())
                     .build()) {
            assertInstanceOf(Firestore.class, client.nativeClient());

            // forAuditActor returns concrete CosmosBridgeClient and binds actor on nativeClient().
            try (CosmosBridgeClient bound = client.forAuditActor(alice)) {
                assertInstanceOf(CosmosBridgeClient.class, bound);
                bound.getDatabase("shop").getContainer("orders")
                        .createItem(Map.of("id", "c1", "pk", "acme", "v", 42L), "acme");
                var snap = bound.nativeClient(Firestore.class)
                        .collection("orders")
                        .whereEqualTo("v", 42L)
                        .get()
                        .get();
                assertFalse(snap.isEmpty());
            }
            assertAllCapturedHaveReasonAndNoSecret(harness.captured, secret, "forAuditActor");
            assertTrue(harness.captured.stream().allMatch(r -> r.requestReason().contains("actor=alice@corp.com")));

            // Out-of-order close & ApiFuture listener isolation.
            harness.captured.clear();
            AuditScope s1 = client.withAuditActor(alice);
            AuditScope s2 = client.withAuditActor(bob);
            s1.close();
            s2.close();
            assertTrue(AuditContext.current().isEmpty());
            assertTrue(client.effectiveAuditActor().isEmpty());
            assertNull(CosmosBridgeClient.AUDIT_ACTOR_CONTEXT_KEY.get());

            FirestoreRpc rpc = (FirestoreRpc) client.nativeClient().getOptions().getRpc();
            String db = "projects/test-proj/databases/(default)";
            CommitRequest req = CommitRequest.newBuilder()
                    .setDatabase(db)
                    .addWrites(Write.newBuilder().setUpdate(Document.newBuilder()
                            .setName(db + "/documents/orders/rpc_1")
                            .putFields("pk", Value.newBuilder().setStringValue("rpc_1").build())
                            .build()).build())
                    .build();
            CompletableFuture<Void> done = new CompletableFuture<>();
            ApiFuture<CommitResponse> f;
            try (AuditScope bobScope = client.withAuditActor(bob)) {
                assertEquals("bob@corp.com", bobScope.actor().actor());
                f = rpc.commitCallable().futureCall(req);
                f.addListener(() -> {
                    try (AuditScope aliceScope = client.withAuditActor(alice)) {
                        assertEquals("alice@corp.com", aliceScope.actor().actor());
                        client.nativeClient().collection("orders").document("listener_1")
                                .set(Map.of("pk", "listener_1")).get();
                        done.complete(null);
                    } catch (Throwable t) {
                        done.completeExceptionally(t);
                    }
                }, exec);
            }
            f.get(10, TimeUnit.SECONDS);
            done.get(10, TimeUnit.SECONDS);
            assertAllCapturedHaveReasonAndNoSecret(harness.captured, secret, "apiFuture");
            exec.submit(() -> {
                assertTrue(AuditContext.current().isEmpty());
                assertNull(CosmosBridgeClient.AUDIT_ACTOR_CONTEXT_KEY.get());
                assertTrue(client.effectiveAuditActor().isEmpty());
                return null;
            }).get(10, TimeUnit.SECONDS);
            assertTrue(severeLogs.isEmpty(), "unexpected SEVERE logs: " + severeLogs);
        } finally {
            grpcCtxLogger.removeHandler(logCapture);
            bridgeCtxLogger.removeHandler(logCapture);
            exec.shutdownNow();
            assertTrue(exec.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void firestoreEndpointOptionsAndDnsTargetWorkInProcessWithoutEmulatorLeak() throws Exception {
        String secret = "inproc-secret";
        AuditActor alice = AuditActor.builder().actor("alice@corp.com").oidcToken(secret).build();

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
                    try (CosmosBridgeClient client = CosmosBridgeClient.builder()
                            .projectId("test-proj")
                            .firestoreEndpoint(endpoint, false)
                            .build()) {
                        FirestoreOptions opts = client.nativeClient().getOptions();
                        assertNull(opts.getEmulatorHost(), endpoint);
                        assertEquals(endpoint, opts.getHost());
                        try {
                            client.nativeClient().collection("orders").document("TLS_INPROC")
                                    .get().get(2, TimeUnit.SECONDS);
                        } catch (ExecutionException | TimeoutException ignored) {
                            // Expected once probe closes socket.
                        }
                    }
                    accepted.get(10, TimeUnit.SECONDS);
                    assertNull(probeErr.get());
                    byte[] got = helloBytes.get();
                    assertNotNull(got);
                    assertEquals((byte) 0x16, got[0]);
                    assertEquals((byte) 0x03, got[1]);
                } finally {
                    acceptExec.shutdownNow();
                    assertTrue(acceptExec.awaitTermination(5, TimeUnit.SECONDS));
                }
            }
        }

        try (FakeFirestoreHarness harness = new FakeFirestoreHarness()) {
            String dnsTarget = "dns:///localhost:" + harness.port();
            try (CosmosBridgeClient dnsClient = CosmosBridgeClient.builder()
                    .projectId("test-proj")
                    .firestoreEndpoint(dnsTarget, true)
                    .build()) {
                try (AuditScope scope = dnsClient.withAuditActor(alice)) {
                    assertEquals("alice@corp.com", scope.actor().actor());
                    CosmosBridgeClient.ContainerProxy c = dnsClient.getDatabase("shop").getContainer("orders");
                    c.createItem(Map.of("id", "dns1", "pk", "acme", "v", 77), "acme");
                    assertEquals(77, ((Number) c.readItem("dns1", "acme").get("v")).intValue());
                }
                assertAllCapturedHaveReasonAndNoSecret(harness.captured, secret, "inproc:dns");
                assertTrue(harness.captured.stream().noneMatch(r -> r.allHeaderValues().contains("Bearer owner")));
            }
        }
    }

    @Test
    void firestoreEmulatorHostEnvMatrixAndTlsImmunitySubprocess() throws Exception {
        Path tempHome = Files.createTempDirectory("cosmos-env-probe-");
        try {
            for (String mode : List.of("tls-endpoint", "tls-localhost-endpoint")) {
                try (ServerSocket tlsProbe = new ServerSocket(0, 8, InetAddress.getByName("127.0.0.1"));
                     ServerSocket hijackTrap = new ServerSocket(0, 8, InetAddress.getByName("127.0.0.1"))) {
                    tlsProbe.setSoTimeout(30_000);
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
                                helloBytes.set(new byte[] {(byte) in.read(), (byte) in.read()});
                            } catch (Throwable t) {
                                probeErr.set(t);
                            }
                        });
                        Future<?> trapFuture = exec.submit(() -> {
                            while (stopTrap.get() == 0) {
                                try (Socket sock = hijackTrap.accept()) {
                                    if (sock.getLocalPort() >= 0) hijackCount.incrementAndGet();
                                } catch (SocketTimeoutException ignored) {
                                } catch (IOException ignored) {
                                    break;
                                }
                            }
                        });
                        String output = runEnvProbe(tempHome, "127.0.0.1:" + hijackTrap.getLocalPort(),
                                mode, "test-proj", String.valueOf(tlsProbe.getLocalPort()));
                        stopTrap.set(1);
                        tlsFuture.get(30, TimeUnit.SECONDS);
                        trapFuture.get(5, TimeUnit.SECONDS);
                        assertNull(probeErr.get(), output);
                        assertNotNull(helloBytes.get(), output);
                        assertEquals((byte) 0x16, helloBytes.get()[0]);
                        assertEquals((byte) 0x03, helloBytes.get()[1]);
                        assertEquals(0, hijackCount.get(), output);
                    } finally {
                        stopTrap.set(1);
                        exec.shutdownNow();
                        assertTrue(exec.awaitTermination(5, TimeUnit.SECONDS));
                    }
                }
            }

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
                                    if (sock.getLocalPort() >= 0) hijackCount.incrementAndGet();
                                } catch (SocketTimeoutException ignored) {
                                } catch (IOException ignored) {
                                    break;
                                }
                            }
                        });
                        String output = runEnvProbe(tempHome, "127.0.0.1:" + hijackTrap.getLocalPort(),
                                mode, "test-proj", String.valueOf(harness.port()));
                        stopTrap.set(1);
                        trapFuture.get(5, TimeUnit.SECONDS);
                        assertEquals(0, hijackCount.get(), output);
                        assertAllCapturedHaveReasonAndNoSecret(harness.captured, "env-probe-secret", mode);
                        if ("emulator-precedence".equals(mode)) {
                            assertTrue(harness.captured.stream().allMatch(r -> r.allHeaderValues().contains("Bearer owner")));
                        } else {
                            assertTrue(harness.captured.stream().noneMatch(r -> r.allHeaderValues().contains("Bearer owner")));
                        }
                    } finally {
                        stopTrap.set(1);
                        trapExec.shutdownNow();
                        assertTrue(trapExec.awaitTermination(5, TimeUnit.SECONDS));
                    }
                }
            }

            try (FakeFirestoreHarness harness = new FakeFirestoreHarness()) {
                runEnvProbe(tempHome, "127.0.0.1:" + harness.port(),
                        "env-fallback", "test-proj", String.valueOf(harness.port()));
                assertAllCapturedHaveReasonAndNoSecret(harness.captured, "env-probe-secret", "env-fallback");
                assertTrue(harness.captured.stream().allMatch(r -> r.allHeaderValues().contains("Bearer owner")));
            }

            String emptyOut = runEnvProbe(tempHome, "", "empty-env", "test-proj", "0");
            assertTrue(emptyOut.contains("ENV_PROBE_OK:empty-env"), emptyOut);
        } finally {
            try (var stream = Files.walk(tempHome)) {
                stream.sorted(Comparator.reverseOrder()).forEach(path -> {
                    try {
                        Files.deleteIfExists(path);
                    } catch (IOException ignored) {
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
                javaBin, "-Duser.home=" + tempHome.toAbsolutePath(), "-cp", classpath,
                EnvProbe.class.getName(), mode, projectId, portArg);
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
            boolean finished = proc.waitFor(45, TimeUnit.SECONDS);
            String output = new String(outBytes, StandardCharsets.UTF_8);
            assertTrue(finished, "EnvProbe timed out: " + output);
            assertEquals(0, proc.exitValue(), "EnvProbe failed: " + output);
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
                        CosmosBridgeClient.builder().projectId(projectId).emulatorHost("127.0.0.1:" + port).build(),
                        "127.0.0.1:" + port, alice);
                case "env-fallback" -> runEmulatorProbe(
                        CosmosBridgeClient.builder().projectId(projectId).build(),
                        "127.0.0.1:" + port, alice);
                case "empty-env" -> runEmptyEnvProbe(projectId, alice);
                default -> throw new IllegalArgumentException("Unknown mode: " + mode);
            }
            System.out.println("ENV_PROBE_OK:" + mode);
        }

        private static void runTlsProbe(String projectId, String endpoint, AuditActor alice) throws Exception {
            try (CosmosBridgeClient client = CosmosBridgeClient.builder()
                    .projectId(projectId)
                    .firestoreEndpoint(endpoint, false)
                    .build()) {
                assertNonEmulatorOptions(client.nativeClient().getOptions(), endpoint);
                try (CosmosBridgeClient child = client.forAuditActor(alice)) {
                    assertNonEmulatorOptions(child.nativeClient().getOptions(), endpoint);
                }
                try {
                    client.nativeClient().collection("orders").document("TLS_PROBE").get().get(2, TimeUnit.SECONDS);
                } catch (ExecutionException | TimeoutException ignored) {
                }
            }
        }

        private static void runEndpointCrudProbe(String projectId, String endpoint, AuditActor alice) throws Exception {
            try (CosmosBridgeClient client = CosmosBridgeClient.builder()
                    .projectId(projectId)
                    .firestoreEndpoint(endpoint, true)
                    .build()) {
                assertNonEmulatorOptions(client.nativeClient().getOptions(), endpoint);
                exerciseCrudAndChild(client, alice, true, endpoint);
            }
        }

        private static void runEmulatorProbe(
                CosmosBridgeClient client, String expectedEmulator, AuditActor alice) throws Exception {
            try (client) {
                assertEmulatorOptions(client.nativeClient().getOptions(), expectedEmulator);
                exerciseCrudAndChild(client, alice, false, expectedEmulator);
            }
        }

        private static void runEmptyEnvProbe(String projectId, AuditActor alice) throws Exception {
            try (CosmosBridgeClient client = CosmosBridgeClient.builder().projectId(projectId).build()) {
                FirestoreOptions opts = client.nativeClient().getOptions();
                if (opts.getEmulatorHost() != null) {
                    throw new AssertionError("Expected null emulatorHost");
                }
                if (opts.getCredentials() instanceof FirestoreOptions.EmulatorCredentials) {
                    throw new AssertionError("Unexpected EmulatorCredentials");
                }
                try (CosmosBridgeClient child = client.forAuditActor(alice)) {
                    if (child.nativeClient().getOptions().getEmulatorHost() != null) {
                        throw new AssertionError("Expected null emulatorHost on child");
                    }
                }
            }
        }

        private static void exerciseCrudAndChild(
                CosmosBridgeClient client, AuditActor alice, boolean expectNonEmulator, String expectedEndpoint)
                throws Exception {
            try (AuditScope scope = client.withAuditActor(alice)) {
                assertEquals("alice@corp.com", scope.actor().actor());
                CosmosBridgeClient.ContainerProxy c = client.getDatabase("shop").getContainer("orders");
                c.createItem(Map.of("id", "probe-1", "pk", "acme", "v", 42L), "acme");
                Map<String, Object> got = c.readItem("probe-1", "acme");
                if (got == null || ((Number) got.get("v")).longValue() != 42L) {
                    throw new AssertionError("Expected v=42, got " + got);
                }
            }
            try (CosmosBridgeClient child = client.forAuditActor(alice)) {
                FirestoreOptions childOpts = child.nativeClient().getOptions();
                if (expectNonEmulator) assertNonEmulatorOptions(childOpts, expectedEndpoint);
                else assertEmulatorOptions(childOpts, expectedEndpoint);
                var snap = child.nativeClient().collection("orders").whereEqualTo("v", 42L).get().get();
                if (snap.isEmpty()) {
                    throw new AssertionError("Expected non-empty query result from child nativeClient");
                }
            }
        }

        private static void assertNonEmulatorOptions(FirestoreOptions opts, String expectedEndpoint) throws Exception {
            if (opts.getEmulatorHost() != null || !expectedEndpoint.equals(opts.getHost())) {
                throw new AssertionError("Unexpected host/emulator: " + opts.getHost() + " / " + opts.getEmulatorHost());
            }
            Credentials creds = opts.getCredentials();
            if (creds instanceof FirestoreOptions.EmulatorCredentials) {
                throw new AssertionError("Unexpected EmulatorCredentials");
            }
        }

        private static void assertEmulatorOptions(FirestoreOptions opts, String expectedEmulator) throws Exception {
            if (!expectedEmulator.equals(opts.getEmulatorHost())) {
                throw new AssertionError("Expected emulatorHost=" + expectedEmulator);
            }
            if (!"Emulator".equals(opts.getCredentials().getAuthenticationType())) {
                throw new AssertionError("Expected Emulator auth type");
            }
        }
    }
}
