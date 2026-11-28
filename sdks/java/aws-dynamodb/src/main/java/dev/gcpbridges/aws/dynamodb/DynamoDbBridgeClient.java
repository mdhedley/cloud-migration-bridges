package dev.gcpbridges.aws.dynamodb;

import com.google.api.core.ApiFuture;
import com.google.api.core.ForwardingApiFuture;
import com.google.api.gax.core.FixedCredentialsProvider;
import com.google.api.gax.grpc.GrpcCallContext;
import com.google.api.gax.grpc.InstantiatingGrpcChannelProvider;
import com.google.api.gax.rpc.ApiCallContext;
import com.google.api.gax.rpc.BidiStreamingCallable;
import com.google.api.gax.rpc.ClientStream;
import com.google.api.gax.rpc.ClientStreamReadyObserver;
import com.google.api.gax.rpc.ResponseObserver;
import com.google.api.gax.rpc.ServerStreamingCallable;
import com.google.api.gax.rpc.StreamController;
import com.google.api.gax.rpc.UnaryCallable;
import com.google.auth.Credentials;
import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.auth.oauth2.OAuth2Credentials;
import com.google.cloud.firestore.DocumentReference;
import com.google.cloud.firestore.DocumentSnapshot;
import com.google.cloud.firestore.Firestore;
import com.google.cloud.firestore.FirestoreOptions;
import com.google.cloud.firestore.FirestoreRpcFactory;
import com.google.cloud.firestore.spi.v1.FirestoreRpc;
import com.google.cloud.firestore.spi.v1.GrpcFirestoreRpc;
import com.google.cloud.firestore.v1.FirestoreClient;
import com.google.firestore.v1.BatchGetDocumentsRequest;
import com.google.firestore.v1.BatchGetDocumentsResponse;
import com.google.firestore.v1.BatchWriteRequest;
import com.google.firestore.v1.BatchWriteResponse;
import com.google.firestore.v1.BeginTransactionRequest;
import com.google.firestore.v1.BeginTransactionResponse;
import com.google.firestore.v1.CommitRequest;
import com.google.firestore.v1.CommitResponse;
import com.google.firestore.v1.ListCollectionIdsRequest;
import com.google.firestore.v1.ListDocumentsRequest;
import com.google.firestore.v1.ListenRequest;
import com.google.firestore.v1.ListenResponse;
import com.google.firestore.v1.PartitionQueryRequest;
import com.google.firestore.v1.RollbackRequest;
import com.google.firestore.v1.RunAggregationQueryRequest;
import com.google.firestore.v1.RunAggregationQueryResponse;
import com.google.firestore.v1.RunQueryRequest;
import com.google.firestore.v1.RunQueryResponse;
import com.google.protobuf.Empty;
import dev.gcpbridges.core.AuditActor;
import dev.gcpbridges.core.AuditContext;
import dev.gcpbridges.core.AuditHeaderOptions;
import dev.gcpbridges.core.AuditHeaders;
import dev.gcpbridges.core.AuditSanitizer;
import dev.gcpbridges.core.AuditScope;
import dev.gcpbridges.core.BridgeClient;
import dev.gcpbridges.core.SchemaMode;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.Context;
import io.grpc.ForwardingClientCall;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Deque;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Stage 2 DynamoDbBridgeClient wrapping Cloud Firestore with {@link #nativeClient()} escape hatch.
 *
 * <p>Note on asynchronous {@link ApiFuture} listeners: {@link #withAuditActor(AuditActor)} propagates the active actor
 * across Stage 2 calls and {@code FirestoreRpc} calls via {@link io.grpc.Context}, and {@code FirestoreRpc} unary
 * futures ({@code commitCallable().futureCall(...)}) wrap returned futures in {@link ForwardingApiFuture} so
 * {@code addListener} preserves the call-time {@code Context}. High-level {@link Firestore} {@code ApiFuture}s such as
 * {@code DocumentReference.set()} and {@code Query.get()} wrap RPC futures in {@code ApiFutures.transform} /
 * {@code SettableApiFuture}, so callers attaching async listeners ({@code addListener(listener, executor)}) on those
 * high-level futures must wrap the listener or executor with {@code io.grpc.Context.current().wrap(listener)} or
 * {@code io.grpc.Context.currentContextExecutor(executor)}.
 */
public final class DynamoDbBridgeClient extends BridgeClient<Firestore> implements AutoCloseable {
    static final Context.Key<String> REQUEST_REASON_CONTEXT_KEY =
            Context.key("gcp-bridges-request-reason");
    static final Context.Key<AuditActor> AUDIT_ACTOR_CONTEXT_KEY =
            Context.key("gcp-bridges-audit-actor");
    private static final Context.Key<ContextFrame> CONTEXT_FRAME_KEY =
            Context.key("gcp-bridges-context-frame");
    private static final ThreadLocal<String> CURRENT_REQUEST_REASON = new ThreadLocal<>();
    private static final ThreadLocal<Deque<ContextFrame>> CONTEXT_FRAMES = new ThreadLocal<>();

    private static final class ContextFrame {
        final AuditActor baseActor;
        final ContextFrame parentFrame;
        final Thread ownerThread;
        Context nextCtx;
        Context prevCtx;
        boolean bridgeStorage;
        volatile boolean closed;

        ContextFrame(AuditActor baseActor, ContextFrame parentFrame, Thread ownerThread) {
            this.baseActor = baseActor;
            this.parentFrame = parentFrame;
            this.ownerThread = ownerThread;
        }
    }
    private static final HexFormat HEX = HexFormat.of();
    private static final Metadata.Key<String> REQUEST_REASON_KEY =
            Metadata.Key.of(AuditSanitizer.METADATA_REQUEST_REASON, Metadata.ASCII_STRING_MARSHALLER);

    private static final ClientInterceptor REQUEST_REASON_INTERCEPTOR = new ClientInterceptor() {
        @Override
        public <ReqT, RespT> ClientCall<ReqT, RespT> interceptCall(
                MethodDescriptor<ReqT, RespT> method, CallOptions callOptions, Channel next) {
            ClientCall<ReqT, RespT> delegate = next.newCall(method, callOptions);
            String reason = resolveRequestReason(null);
            if (reason == null || reason.isEmpty()) {
                return delegate;
            }
            return new ForwardingClientCall.SimpleForwardingClientCall<>(delegate) {
                @Override
                public void start(Listener<RespT> responseListener, Metadata headers) {
                    if (!headers.containsKey(REQUEST_REASON_KEY)) {
                        headers.put(REQUEST_REASON_KEY, reason);
                    }
                    super.start(responseListener, headers);
                }
            };
        }
    };

    public interface TxContext {
        Map<String, Object> get(String collection, String id);
        void set(String collection, String id, Map<String, Object> fields);
        void delete(String collection, String id);
    }

    public interface DocumentStoreBackend {
        Map<String, Object> get(String collection, String id);
        void set(String collection, String id, Map<String, Object> fields);
        void delete(String collection, String id);

        default <T> T runInTransaction(Function<TxContext, T> fn) {
            List<Runnable> pending = new ArrayList<>();
            TxContext tx = new TxContext() {
                @Override
                public Map<String, Object> get(String collection, String id) {
                    return DocumentStoreBackend.this.get(collection, id);
                }

                @Override
                public void set(String collection, String id, Map<String, Object> fields) {
                    pending.add(() -> DocumentStoreBackend.this.set(collection, id, fields));
                }

                @Override
                public void delete(String collection, String id) {
                    pending.add(() -> DocumentStoreBackend.this.delete(collection, id));
                }
            };
            T res = fn.apply(tx);
            for (Runnable op : pending) {
                op.run();
            }
            return res;
        }
    }

    private static Optional<AuditActor> activeContextActor(Context ctx) {
        AuditActor actor = AUDIT_ACTOR_CONTEXT_KEY.get(ctx);
        if (actor == null) {
            return Optional.empty();
        }
        ContextFrame frame = CONTEXT_FRAME_KEY.get(ctx);
        Thread currentThread = Thread.currentThread();
        while (frame != null && frame.closed && frame.ownerThread == currentThread) {
            if (frame.bridgeStorage) {
                frame.nextCtx.detach(frame.prevCtx);
            }
            actor = frame.baseActor;
            frame = frame.parentFrame;
        }
        return Optional.ofNullable(actor);
    }

    private static String resolveRequestReason(AuditActor boundActor) {
        String reason = REQUEST_REASON_CONTEXT_KEY.get();
        if (reason != null && !reason.isEmpty()) {
            return reason;
        }
        reason = CURRENT_REQUEST_REASON.get();
        if (reason != null && !reason.isEmpty()) {
            return reason;
        }
        AuditActor actor = AuditContext.current().orElse(null);
        if (actor == null) {
            actor = activeContextActor(Context.current()).orElse(null);
        }
        if (actor == null) {
            actor = boundActor;
        }
        if (actor == null) {
            return null;
        }
        AuditHeaders headers = AuditHeaders.build(
                AuditHeaderOptions.builder().actor(actor).srcOp("dynamodb.NativeFirestore").build());
        String built = headers.toGrpcMetadata(false).get(AuditSanitizer.METADATA_REQUEST_REASON);
        return (built == null || built.isEmpty()) ? null : built;
    }

    public static Optional<String> currentRequestReason() {
        String r = REQUEST_REASON_CONTEXT_KEY.get();
        if (r == null || r.isEmpty()) {
            r = CURRENT_REQUEST_REASON.get();
        }
        return (r == null || r.isEmpty()) ? Optional.empty() : Optional.of(r);
    }

    private final String projectId;
    private final String databaseId;
    private final DocumentStoreBackend backend;
    private final boolean strictItemLimit;
    private final Map<String, List<Map<String, Object>>> txTokens;
    private final FirestoreOptions baseOptions;
    private final FirestoreRpc sharedDelegateRpc;
    private final boolean ownsFirestore;
    private final AtomicBoolean closed = new AtomicBoolean(false);

    private DynamoDbBridgeClient(
            Firestore firestore,
            String projectId,
            String databaseId,
            SchemaMode schemaMode,
            AuditActor boundActor,
            DocumentStoreBackend backend,
            boolean strictItemLimit,
            Map<String, List<Map<String, Object>>> txTokens,
            FirestoreOptions baseOptions,
            FirestoreRpc sharedDelegateRpc,
            boolean ownsFirestore) {
        super(firestore, schemaMode, boundActor);
        this.projectId = projectId;
        this.databaseId = databaseId;
        this.backend = backend;
        this.strictItemLimit = strictItemLimit;
        this.txTokens = txTokens;
        this.baseOptions = baseOptions;
        this.sharedDelegateRpc = sharedDelegateRpc;
        this.ownsFirestore = ownsFirestore;
    }

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {
        private String projectId = "gcp-migration-bridges";
        private String databaseId = "(default)";
        private SchemaMode schemaMode = SchemaMode.fromEnv();
        private Firestore firestore;
        private DocumentStoreBackend backend;
        private boolean strictItemLimit = true;
        private String emulatorHost;
        private String firestoreEndpoint;
        private boolean plaintextEndpoint;

        public Builder projectId(String projectId) {
            this.projectId = Objects.requireNonNull(projectId);
            return this;
        }

        public Builder databaseId(String databaseId) {
            this.databaseId = Objects.requireNonNull(databaseId);
            return this;
        }

        public Builder schemaMode(SchemaMode schemaMode) {
            this.schemaMode = Objects.requireNonNull(schemaMode);
            return this;
        }

        public Builder firestore(Firestore firestore) {
            this.firestore = Objects.requireNonNull(firestore);
            return this;
        }

        public Builder backend(DocumentStoreBackend backend) {
            this.backend = Objects.requireNonNull(backend);
            return this;
        }

        public Builder strictItemLimit(boolean strictItemLimit) {
            this.strictItemLimit = strictItemLimit;
            return this;
        }

        public Builder emulatorHost(String emulatorHost) {
            this.emulatorHost = Objects.requireNonNull(emulatorHost);
            return this;
        }

        Builder firestoreEndpoint(String endpoint, boolean plaintext) {
            this.firestoreEndpoint = Objects.requireNonNull(endpoint);
            this.plaintextEndpoint = plaintext;
            return this;
        }

        public DynamoDbBridgeClient build() {
            Firestore fs = this.firestore;
            Firestore backendFs = fs;
            FirestoreOptions baseOpts = null;
            FirestoreRpc sharedDelegate = null;
            boolean ownsFs = false;
            if (fs == null) {
                String effectiveEmulatorHost = this.emulatorHost;
                if (effectiveEmulatorHost == null || effectiveEmulatorHost.isEmpty()) {
                    effectiveEmulatorHost = System.getenv("FIRESTORE_EMULATOR_HOST");
                }
                AtomicReference<FirestoreRpc> delegateRef = new AtomicReference<>();
                FirestoreOptions.Builder optsBuilder = FirestoreOptions.newBuilder()
                        .setProjectId(projectId)
                        .setDatabaseId(databaseId)
                        .setServiceRpcFactory((FirestoreRpcFactory) opts -> {
                            FirestoreRpc raw = createGrpcFirestoreRpc(opts);
                            delegateRef.set(raw);
                            return new RequestReasonFirestoreRpc(raw, null, true);
                        });
                if (effectiveEmulatorHost != null && !effectiveEmulatorHost.isEmpty()) {
                    optsBuilder.setEmulatorHost(effectiveEmulatorHost);
                } else {
                    Credentials creds = resolveCredentials(firestoreEndpoint);
                    optsBuilder
                            .setCredentials(creds)
                            .setCredentialsProvider(FixedCredentialsProvider.create(creds))
                            .setChannelProvider(buildChannelProvider(firestoreEndpoint, plaintextEndpoint));
                }
                baseOpts = optsBuilder.build();
                fs = baseOpts.getService();
                backendFs = fs;
                sharedDelegate = delegateRef.get();
                ownsFs = true;
            } else {
                FirestoreOptions callerOpts = fs.getOptions();
                if (callerOpts != null && callerOpts.getRpc() instanceof FirestoreRpc callerRpc) {
                    baseOpts = callerOpts;
                    sharedDelegate = callerRpc instanceof RequestReasonFirestoreRpc rr
                            ? rr.delegate
                            : callerRpc;
                    if (this.backend == null) {
                        final FirestoreRpc delegateRpc = sharedDelegate;
                        backendFs = baseOpts.toBuilder()
                                .setServiceRpcFactory((FirestoreRpcFactory) ignored ->
                                        new RequestReasonFirestoreRpc(delegateRpc, null, false))
                                .build()
                                .getService();
                    }
                }
            }
            DocumentStoreBackend store = this.backend != null ? this.backend : new FirestoreBackend(backendFs);
            return new DynamoDbBridgeClient(
                    fs,
                    projectId,
                    databaseId,
                    schemaMode,
                    null,
                    store,
                    strictItemLimit,
                    new ConcurrentHashMap<>(),
                    baseOpts,
                    sharedDelegate,
                    ownsFs);
        }

        private static FirestoreRpc createGrpcFirestoreRpc(FirestoreOptions opts) {
            try {
                return new GrpcFirestoreRpc(opts);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        private static Credentials resolveCredentials(String customEndpoint) {
            if (customEndpoint != null && !customEndpoint.isEmpty()) {
                return OAuth2Credentials.create(new AccessToken("offline-stage2-placeholder", null));
            }
            try {
                return GoogleCredentials.getApplicationDefault();
            } catch (IOException ignored) {
                return OAuth2Credentials.create(new AccessToken("offline-stage2-placeholder", null));
            }
        }

        @SuppressWarnings("rawtypes")
        private static InstantiatingGrpcChannelProvider buildChannelProvider(String endpoint, boolean plaintext) {
            InstantiatingGrpcChannelProvider.Builder channelBuilder =
                    FirestoreOptions.getDefaultTransportChannelProviderBuilder()
                            .setInterceptorProvider(() -> List.of(REQUEST_REASON_INTERCEPTOR));
            if (endpoint != null && !endpoint.isEmpty()) {
                channelBuilder.setEndpoint(endpoint);
            }
            if (plaintext) {
                channelBuilder.setChannelConfigurator(ManagedChannelBuilder::usePlaintext);
            }
            return channelBuilder.build();
        }
    }

    /**
     * Returns the underlying native {@link Firestore} client.
     *
     * <p>When attaching asynchronous listeners via {@link ApiFuture#addListener(Runnable, Executor)} to high-level
     * {@link Firestore} futures (such as {@code DocumentReference.set()} or {@code Query.get()}), Firestore wraps
     * underlying RPC futures in {@code ApiFutures.transform} / {@code SettableApiFuture} rather than exposing
     * {@link ForwardingApiFuture} directly; callers must pass {@code io.grpc.Context.current().wrap(listener)} or
     * {@code io.grpc.Context.currentContextExecutor(executor)} to preserve {@link #withAuditActor(AuditActor)} context
     * on the listener thread.
     */
    @Override
    public Firestore nativeClient() {
        return super.nativeClient();
    }

    /**
     * Returns the underlying native client cast to {@code expectedType}.
     *
     * <p>High-level {@link Firestore} {@link ApiFuture}s ({@code DocumentReference.set()}, {@code Query.get()}) wrap
     * RPC futures in {@code ApiFutures.transform} / {@code SettableApiFuture}, so async {@code addListener(...,
     * executor)} callbacks require {@code io.grpc.Context.current().wrap(listener)} or {@code
     * io.grpc.Context.currentContextExecutor(executor)} to propagate {@link #withAuditActor(AuditActor)}.
     */
    @Override
    public <U> U nativeClient(Class<U> expectedType) {
        return super.nativeClient(expectedType);
    }

    @Override
    public Optional<AuditActor> effectiveAuditActor() {
        return AuditContext.current()
                .or(() -> activeContextActor(Context.current()))
                .or(this::boundAuditActor);
    }

    private static ContextFrame pushContextFrame(AuditActor actor) {
        Context cur = Context.current();
        ContextFrame parentFrame = CONTEXT_FRAME_KEY.get(cur);
        AuditActor baseActor = activeContextActor(cur).orElse(null);
        ContextFrame frame = new ContextFrame(baseActor, parentFrame, Thread.currentThread());
        Context next = cur.withValue(AUDIT_ACTOR_CONTEXT_KEY, actor)
                .withValue(CONTEXT_FRAME_KEY, frame);
        Context prev = next.attach();
        frame.nextCtx = next;
        frame.prevCtx = prev;
        frame.bridgeStorage = Context.current() != next;
        Deque<ContextFrame> frames = CONTEXT_FRAMES.get();
        if (frames == null) {
            frames = new ArrayDeque<>();
            CONTEXT_FRAMES.set(frames);
        }
        frames.push(frame);
        return frame;
    }

    private static void closeContextFrame(ContextFrame frame) {
        frame.closed = true;
        Deque<ContextFrame> frames = CONTEXT_FRAMES.get();
        if (frames == null || !frames.contains(frame)) {
            return;
        }
        while (!frames.isEmpty() && frames.peek().closed) {
            ContextFrame top = frames.pop();
            Context cur = Context.current();
            if (top.bridgeStorage ? CONTEXT_FRAME_KEY.get(cur) == top : cur == top.nextCtx) {
                top.nextCtx.detach(top.prevCtx);
            }
        }
        if (frames.isEmpty()) {
            CONTEXT_FRAMES.remove();
        }
    }

    /**
     * Opens a thread-confined {@link AuditScope} attaching {@code actor} to both {@link AuditContext} and
     * {@link io.grpc.Context}.
     *
     * <p>Direct {@link FirestoreRpc} unary {@link ApiFuture}s propagate this {@link io.grpc.Context} to
     * {@code addListener} callbacks, whereas high-level {@link Firestore} futures ({@code DocumentReference.set()},
     * {@code Query.get()}) wrap RPC futures in {@code ApiFutures.transform} / {@code SettableApiFuture} and require
     * callers attaching async listeners to pass {@code io.grpc.Context.current().wrap(listener)} or {@code
     * io.grpc.Context.currentContextExecutor(executor)}.
     */
    @Override
    public AuditScope withAuditActor(AuditActor actor) {
        Objects.requireNonNull(actor, "actor must not be null");
        ContextFrame frame = pushContextFrame(actor);
        try {
            return AuditContext.open(actor, () -> closeContextFrame(frame));
        } catch (RuntimeException | Error e) {
            closeContextFrame(frame);
            throw e;
        }
    }

    /**
     * Executes {@code action} with {@code actor} attached to {@link AuditContext} and {@link io.grpc.Context}.
     *
     * @see #withAuditActor(AuditActor)
     */
    @Override
    public <R> R withAuditActor(AuditActor actor, Supplier<R> action) {
        Objects.requireNonNull(actor, "actor must not be null");
        Objects.requireNonNull(action, "action must not be null");
        ContextFrame frame = pushContextFrame(actor);
        try {
            return super.withAuditActor(actor, action);
        } finally {
            closeContextFrame(frame);
        }
    }

    /**
     * Executes {@code action} with {@code actor} attached to {@link AuditContext} and {@link io.grpc.Context}.
     *
     * @see #withAuditActor(AuditActor)
     */
    @Override
    public void withAuditActor(AuditActor actor, Runnable action) {
        Objects.requireNonNull(actor, "actor must not be null");
        Objects.requireNonNull(action, "action must not be null");
        ContextFrame frame = pushContextFrame(actor);
        try {
            super.withAuditActor(actor, action);
        } finally {
            closeContextFrame(frame);
        }
    }

    @Override
    public DynamoDbBridgeClient forAuditActor(AuditActor actor) {
        Objects.requireNonNull(actor, "actor must not be null");
        Firestore childFs = nativeClient();
        DocumentStoreBackend childBackend = backend;
        FirestoreOptions effectiveBaseOpts = baseOptions;
        FirestoreRpc effectiveDelegate = sharedDelegateRpc;
        if (effectiveBaseOpts == null || effectiveDelegate == null) {
            FirestoreOptions callerOpts = childFs.getOptions();
            if (callerOpts != null && callerOpts.getRpc() instanceof FirestoreRpc callerRpc) {
                effectiveBaseOpts = callerOpts;
                effectiveDelegate = callerRpc instanceof RequestReasonFirestoreRpc rr
                        ? rr.delegate
                        : callerRpc;
            }
        }
        if (effectiveBaseOpts != null && effectiveDelegate != null) {
            final FirestoreRpc delegateRpc = effectiveDelegate;
            FirestoreOptions childOpts = effectiveBaseOpts.toBuilder()
                    .setServiceRpcFactory((FirestoreRpcFactory) ignored ->
                            new RequestReasonFirestoreRpc(delegateRpc, actor, false))
                    .build();
            childFs = childOpts.getService();
            if (backend instanceof FirestoreBackend) {
                childBackend = new FirestoreBackend(childFs);
            }
        }
        return new DynamoDbBridgeClient(
                childFs,
                projectId,
                databaseId,
                schemaMode(),
                actor,
                childBackend,
                strictItemLimit,
                txTokens,
                effectiveBaseOpts,
                effectiveDelegate,
                false);
    }

    @Override
    public void close() {
        if (ownsFirestore && closed.compareAndSet(false, true)) {
            try {
                nativeClient().close();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(e);
            } catch (RuntimeException e) {
                throw e;
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }
    }

    public String projectId() { return projectId; }
    public String databaseId() { return databaseId; }

    private <T> T withRequestReason(String op, String table, Supplier<T> action) {
        AuditActor actor = effectiveAuditActor().orElse(null);
        AuditHeaders headers = buildAuditHeaders(
                AuditHeaderOptions.builder().actor(actor).srcOp("dynamodb." + op).table(table).build());
        String reason = headers.toGrpcMetadata(false).get(AuditSanitizer.METADATA_REQUEST_REASON);
        String prevThreadLocal = CURRENT_REQUEST_REASON.get();
        Context nextContext = Context.current();
        if (reason != null && !reason.isEmpty()) {
            nextContext = nextContext.withValue(REQUEST_REASON_CONTEXT_KEY, reason);
        }
        if (actor != null) {
            nextContext = nextContext.withValue(AUDIT_ACTOR_CONTEXT_KEY, actor)
                    .withValue(CONTEXT_FRAME_KEY, null);
        } else if (AUDIT_ACTOR_CONTEXT_KEY.get(nextContext) != null || CONTEXT_FRAME_KEY.get(nextContext) != null) {
            nextContext = nextContext.withValue(AUDIT_ACTOR_CONTEXT_KEY, null)
                    .withValue(CONTEXT_FRAME_KEY, null);
        }
        Context prevContext = nextContext.attach();
        if (reason != null && !reason.isEmpty()) {
            CURRENT_REQUEST_REASON.set(reason);
        } else {
            CURRENT_REQUEST_REASON.remove();
        }
        try {
            return action.get();
        } finally {
            nextContext.detach(prevContext);
            if (prevThreadLocal != null) {
                CURRENT_REQUEST_REASON.set(prevThreadLocal);
            } else {
                CURRENT_REQUEST_REASON.remove();
            }
        }
    }

    public void putItem(String tableName, Map<String, DynamoAttributeValue> item) {
        putItem(tableName, item, null);
    }

    public void putItem(String tableName, Map<String, DynamoAttributeValue> item, String conditionExpression) {
        if (item == null || item.isEmpty()) {
            throw new DynamoDbBridgeException.ValidationException("Item cannot be empty");
        }
        String id = docIdForKey(extractKey(item));
        Map<String, Object> fields = DynamoDbCodec.itemToDocumentFields(item, schemaMode(), strictItemLimit);
        withRequestReason("PutItem", tableName, () -> {
            if (conditionExpression != null && !conditionExpression.isEmpty()) {
                backend.runInTransaction(tx -> {
                    Map<String, Object> existing = tx.get(tableName, id);
                    String cond = conditionExpression.replace(" ", "");
                    if (cond.contains("attribute_not_exists(") && existing != null) {
                        throw new DynamoDbBridgeException.ConditionalCheckFailedException(
                                "The conditional request failed", DynamoDbCodec.documentFieldsToItem(existing));
                    }
                    if (cond.contains("attribute_exists(") && existing == null) {
                        throw new DynamoDbBridgeException.ConditionalCheckFailedException(
                                "The conditional request failed", null);
                    }
                    tx.set(tableName, id, fields);
                    return null;
                });
            } else {
                backend.set(tableName, id, fields);
            }
            return null;
        });
    }

    public Map<String, DynamoAttributeValue> getItem(String tableName, Map<String, DynamoAttributeValue> key) {
        String id = docIdForKey(key);
        return withRequestReason("GetItem", tableName, () -> {
            Map<String, Object> fields = backend.get(tableName, id);
            return fields == null ? null : DynamoDbCodec.documentFieldsToItem(fields);
        });
    }

    public void deleteItem(String tableName, Map<String, DynamoAttributeValue> key) {
        String id = docIdForKey(key);
        withRequestReason("DeleteItem", tableName, () -> {
            backend.delete(tableName, id);
            return null;
        });
    }

    public record TransactPut(String tableName, Map<String, DynamoAttributeValue> item, String conditionExpression) {}

    public void transactWritePuts(List<TransactPut> puts, String clientRequestToken) {
        List<Map<String, Object>> fingerprint = puts.stream().map(p -> {
            if (p.item() == null || p.item().isEmpty()) {
                throw new DynamoDbBridgeException.ValidationException("Item cannot be empty");
            }
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("table", p.tableName());
            Map<String, Object> wi = new LinkedHashMap<>();
            p.item().forEach((k, v) -> wi.put(k, v.toWireMap()));
            m.put("item", wi);
            return m;
        }).toList();
        if (clientRequestToken != null && !clientRequestToken.isEmpty()) {
            List<Map<String, Object>> prev = txTokens.get(clientRequestToken);
            if (prev != null) {
                if (!prev.equals(fingerprint)) {
                    throw new DynamoDbBridgeException.IdempotentParameterMismatchException("ClientRequestToken reused");
                }
                return;
            }
        }
        withRequestReason("TransactWriteItems", "<tx>", () -> backend.runInTransaction(tx -> {
            List<DynamoDbBridgeException.CancellationReason> reasons = new ArrayList<>();
            boolean failed = false;
            List<Map.Entry<String, Map.Entry<String, Map<String, Object>>>> writes = new ArrayList<>();
            for (TransactPut p : puts) {
                String id = docIdForKey(extractKey(p.item()));
                Map<String, Object> existing = tx.get(p.tableName(), id);
                if (p.conditionExpression() != null
                        && p.conditionExpression().replace(" ", "").contains("attribute_not_exists(")
                        && existing != null) {
                    failed = true;
                    reasons.add(new DynamoDbBridgeException.CancellationReason(
                            "ConditionalCheckFailed", "", DynamoDbCodec.documentFieldsToItem(existing)));
                } else {
                    reasons.add(new DynamoDbBridgeException.CancellationReason("None", "", null));
                    writes.add(Map.entry(
                            p.tableName(),
                            Map.entry(id, DynamoDbCodec.itemToDocumentFields(p.item(), schemaMode(), strictItemLimit))));
                }
            }
            if (failed) {
                throw new DynamoDbBridgeException.TransactionCanceledException("Transaction cancelled", reasons);
            }
            for (var w : writes) {
                tx.set(w.getKey(), w.getValue().getKey(), w.getValue().getValue());
            }
            return null;
        }));
        if (clientRequestToken != null && !clientRequestToken.isEmpty()) {
            txTokens.put(clientRequestToken, fingerprint);
        }
    }

    private static Map<String, DynamoAttributeValue> extractKey(Map<String, DynamoAttributeValue> item) {
        if (item.containsKey("PK")) {
            Map<String, DynamoAttributeValue> k = new LinkedHashMap<>();
            k.put("PK", item.get("PK"));
            if (item.containsKey("SK")) {
                k.put("SK", item.get("SK"));
            }
            return k;
        }
        return item;
    }

    private static String docIdForKey(Map<String, DynamoAttributeValue> key) {
        if (key == null || key.isEmpty()) {
            throw new DynamoDbBridgeException.ValidationException("Key cannot be empty");
        }
        if (key.containsKey("PK")) {
            String pk = encodeKeyAv(key.get("PK"), false);
            return key.containsKey("SK") ? pk + "#~#" + encodeKeyAv(key.get("SK"), true) : pk;
        }
        List<Map.Entry<String, DynamoAttributeValue>> sorted = key.entrySet().stream()
                .sorted(Map.Entry.comparingByKey())
                .toList();
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < sorted.size(); i++) {
            if (i > 0) sb.append("#~#");
            sb.append(encodeKeyAv(sorted.get(i).getValue(), i > 0));
        }
        return sb.toString();
    }

    private static String encodeKeyAv(DynamoAttributeValue av, boolean isSortKey) {
        return switch (av.type()) {
            case S -> isSortKey
                    ? DynamoDbCodec.encodeOrderedStringKey(av.s())
                    : DynamoDbCodec.encodeDocKeyComponent(av.s());
            case N -> DynamoDbCodec.encodeElen(av.n());
            case B -> HEX.formatHex(av.b());
            default -> throw new DynamoDbBridgeException.ValidationException("Unsupported key type: " + av.type());
        };
    }

    private static final class FirestoreBackend implements DocumentStoreBackend {
        private final Firestore fs;

        private FirestoreBackend(Firestore fs) {
            this.fs = fs;
        }

        @Override
        public Map<String, Object> get(String collection, String id) {
            try {
                DocumentSnapshot snap = fs.collection(collection).document(id).get().get();
                return snap.exists() ? snap.getData() : null;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(e);
            } catch (ExecutionException e) {
                throw new RuntimeException(e);
            }
        }

        @Override
        public void set(String collection, String id, Map<String, Object> fields) {
            try {
                fs.collection(collection).document(id).set(fields).get();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(e);
            } catch (ExecutionException e) {
                throw new RuntimeException(e);
            }
        }

        @Override
        public void delete(String collection, String id) {
            try {
                fs.collection(collection).document(id).delete().get();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(e);
            } catch (ExecutionException e) {
                throw new RuntimeException(e);
            }
        }

        @Override
        public <T> T runInTransaction(Function<TxContext, T> fn) {
            try {
                return fs.runTransaction(ftx -> fn.apply(new TxContext() {
                    @Override
                    public Map<String, Object> get(String collection, String id) {
                        try {
                            DocumentReference ref = fs.collection(collection).document(id);
                            DocumentSnapshot snap = ftx.get(ref).get();
                            return snap.exists() ? snap.getData() : null;
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new RuntimeException(e);
                        } catch (ExecutionException e) {
                            throw new RuntimeException(e);
                        }
                    }

                    @Override
                    public void set(String collection, String id, Map<String, Object> fields) {
                        ftx.set(fs.collection(collection).document(id), fields);
                    }

                    @Override
                    public void delete(String collection, String id) {
                        ftx.delete(fs.collection(collection).document(id));
                    }
                })).get();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(e);
            } catch (ExecutionException e) {
                if (e.getCause() instanceof RuntimeException re) {
                    throw re;
                }
                throw new RuntimeException(e);
            }
        }
    }

    private static final class RequestReasonFirestoreRpc implements FirestoreRpc {
        private final FirestoreRpc delegate;
        private final AuditActor boundActor;
        private final boolean ownsDelegate;
        private final ScheduledExecutorService contextExecutor;

        private RequestReasonFirestoreRpc(FirestoreRpc delegate, AuditActor boundActor, boolean ownsDelegate) {
            this.delegate = Objects.requireNonNull(delegate, "delegate must not be null");
            this.boundActor = boundActor;
            this.ownsDelegate = ownsDelegate;
            ScheduledExecutorService delegateExec = delegate.getExecutor();
            this.contextExecutor = delegateExec == null ? null : new ContextPropagatingScheduledExecutorService(delegateExec);
        }

        private String resolveReason() {
            return resolveRequestReason(boundActor);
        }

        private Context effectiveContext() {
            Context baseCtx = Context.current();
            AuditActor effActor = AuditContext.current()
                    .or(() -> activeContextActor(baseCtx))
                    .orElse(boundActor);
            Context ctx = baseCtx;
            if (effActor != null) {
                if (!Objects.equals(effActor, AUDIT_ACTOR_CONTEXT_KEY.get(ctx))
                        || CONTEXT_FRAME_KEY.get(ctx) != null) {
                    ctx = ctx.withValue(AUDIT_ACTOR_CONTEXT_KEY, effActor)
                            .withValue(CONTEXT_FRAME_KEY, null);
                }
            } else if (AUDIT_ACTOR_CONTEXT_KEY.get(ctx) != null || CONTEXT_FRAME_KEY.get(ctx) != null) {
                ctx = ctx.withValue(AUDIT_ACTOR_CONTEXT_KEY, null)
                        .withValue(CONTEXT_FRAME_KEY, null);
            }
            return ctx;
        }

        private static ApiCallContext withReason(ApiCallContext context, String reason) {
            if (reason == null || reason.isEmpty()) {
                return context;
            }
            ApiCallContext base = context != null ? context : GrpcCallContext.createDefault();
            return base.withExtraHeaders(Map.of(AuditSanitizer.METADATA_REQUEST_REASON, List.of(reason)));
        }

        private static <RespT> ResponseObserver<RespT> wrapResponseObserver(
                ResponseObserver<RespT> observer, Context captured) {
            if (observer == null) {
                return null;
            }
            return new ResponseObserver<>() {
                @Override
                public void onStart(StreamController controller) {
                    Context prev = captured.attach();
                    try {
                        observer.onStart(controller);
                    } finally {
                        captured.detach(prev);
                    }
                }

                @Override
                public void onResponse(RespT response) {
                    Context prev = captured.attach();
                    try {
                        observer.onResponse(response);
                    } finally {
                        captured.detach(prev);
                    }
                }

                @Override
                public void onError(Throwable t) {
                    Context prev = captured.attach();
                    try {
                        observer.onError(t);
                    } finally {
                        captured.detach(prev);
                    }
                }

                @Override
                public void onComplete() {
                    Context prev = captured.attach();
                    try {
                        observer.onComplete();
                    } finally {
                        captured.detach(prev);
                    }
                }
            };
        }

        private static <ReqT> ClientStreamReadyObserver<ReqT> wrapReadyObserver(
                ClientStreamReadyObserver<ReqT> observer, Context captured) {
            if (observer == null) {
                return null;
            }
            return stream -> {
                Context prev = captured.attach();
                try {
                    observer.onReady(stream);
                } finally {
                    captured.detach(prev);
                }
            };
        }

        private <ReqT, RespT> UnaryCallable<ReqT, RespT> wrapUnary(UnaryCallable<ReqT, RespT> inner) {
            return new UnaryCallable<>() {
                @Override
                public ApiFuture<RespT> futureCall(ReqT request, ApiCallContext context) {
                    String reason = resolveReason();
                    Context captured = effectiveContext();
                    Context prev = captured.attach();
                    try {
                        ApiFuture<RespT> future = inner.futureCall(request, withReason(context, reason));
                        return new ForwardingApiFuture<>(future) {
                            @Override
                            public void addListener(Runnable listener, Executor executor) {
                                super.addListener(captured.wrap(listener), executor);
                            }
                        };
                    } finally {
                        captured.detach(prev);
                    }
                }
            };
        }

        private <ReqT, RespT> ServerStreamingCallable<ReqT, RespT> wrapServerStreaming(
                ServerStreamingCallable<ReqT, RespT> inner) {
            return new ServerStreamingCallable<>() {
                @Override
                public void call(ReqT request, ResponseObserver<RespT> responseObserver, ApiCallContext context) {
                    String reason = resolveReason();
                    Context captured = effectiveContext();
                    Context prev = captured.attach();
                    try {
                        inner.call(request, wrapResponseObserver(responseObserver, captured), withReason(context, reason));
                    } finally {
                        captured.detach(prev);
                    }
                }
            };
        }

        private <ReqT, RespT> BidiStreamingCallable<ReqT, RespT> wrapBidiStreaming(
                BidiStreamingCallable<ReqT, RespT> inner) {
            return new BidiStreamingCallable<>() {
                @Override
                public ClientStream<ReqT> internalCall(
                        ResponseObserver<RespT> responseObserver,
                        ClientStreamReadyObserver<ReqT> readyObserver,
                        ApiCallContext context) {
                    String reason = resolveReason();
                    Context captured = effectiveContext();
                    Context prev = captured.attach();
                    try {
                        return inner.internalCall(
                                wrapResponseObserver(responseObserver, captured),
                                wrapReadyObserver(readyObserver, captured),
                                withReason(context, reason));
                    } finally {
                        captured.detach(prev);
                    }
                }
            };
        }

        @Override
        public UnaryCallable<CommitRequest, CommitResponse> commitCallable() {
            return wrapUnary(delegate.commitCallable());
        }

        @Override
        public UnaryCallable<BatchWriteRequest, BatchWriteResponse> batchWriteCallable() {
            return wrapUnary(delegate.batchWriteCallable());
        }

        @Override
        public ServerStreamingCallable<BatchGetDocumentsRequest, BatchGetDocumentsResponse>
                batchGetDocumentsCallable() {
            return wrapServerStreaming(delegate.batchGetDocumentsCallable());
        }

        @Override
        public ScheduledExecutorService getExecutor() {
            return contextExecutor;
        }

        @Override
        public ServerStreamingCallable<RunQueryRequest, RunQueryResponse> runQueryCallable() {
            return wrapServerStreaming(delegate.runQueryCallable());
        }

        @Override
        public ServerStreamingCallable<RunAggregationQueryRequest, RunAggregationQueryResponse>
                runAggregationQueryCallable() {
            return wrapServerStreaming(delegate.runAggregationQueryCallable());
        }

        @Override
        public UnaryCallable<BeginTransactionRequest, BeginTransactionResponse> beginTransactionCallable() {
            return wrapUnary(delegate.beginTransactionCallable());
        }

        @Override
        public UnaryCallable<RollbackRequest, Empty> rollbackCallable() {
            return wrapUnary(delegate.rollbackCallable());
        }

        @Override
        public UnaryCallable<ListCollectionIdsRequest, FirestoreClient.ListCollectionIdsPagedResponse>
                listCollectionIdsPagedCallable() {
            return wrapUnary(delegate.listCollectionIdsPagedCallable());
        }

        @Override
        public UnaryCallable<PartitionQueryRequest, FirestoreClient.PartitionQueryPagedResponse>
                partitionQueryPagedCallable() {
            return wrapUnary(delegate.partitionQueryPagedCallable());
        }

        @Override
        public UnaryCallable<ListDocumentsRequest, FirestoreClient.ListDocumentsPagedResponse>
                listDocumentsPagedCallable() {
            return wrapUnary(delegate.listDocumentsPagedCallable());
        }

        @Override
        public BidiStreamingCallable<ListenRequest, ListenResponse> listenCallable() {
            return wrapBidiStreaming(delegate.listenCallable());
        }

        @Override
        public void shutdownNow() {
            if (ownsDelegate) {
                delegate.shutdownNow();
            }
        }

        @Override
        public void shutdown() {
            if (ownsDelegate) {
                delegate.shutdown();
            }
        }

        @Override
        public void close() {
            if (!ownsDelegate) {
                return;
            }
            try {
                delegate.close();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(e);
            } catch (RuntimeException e) {
                throw e;
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }
    }

    private static final class ContextPropagatingScheduledExecutorService implements ScheduledExecutorService {
        private final ScheduledExecutorService delegate;

        private ContextPropagatingScheduledExecutorService(ScheduledExecutorService delegate) {
            this.delegate = Objects.requireNonNull(delegate, "delegate must not be null");
        }

        private static Context snapshotContext() {
            Context baseCtx = Context.current();
            ContextFrame frame = CONTEXT_FRAME_KEY.get(baseCtx);
            if (frame == null) {
                return baseCtx;
            }
            AuditActor effActor = AuditContext.current()
                    .or(() -> activeContextActor(baseCtx))
                    .orElse(null);
            return baseCtx.withValue(AUDIT_ACTOR_CONTEXT_KEY, effActor)
                    .withValue(CONTEXT_FRAME_KEY, null);
        }

        private static <T> List<Callable<T>> wrapCallables(Collection<? extends Callable<T>> tasks) {
            Context ctx = snapshotContext();
            List<Callable<T>> wrapped = new ArrayList<>(tasks.size());
            for (Callable<T> task : tasks) {
                wrapped.add(ctx.wrap(task));
            }
            return wrapped;
        }

        @Override
        public void execute(Runnable command) {
            delegate.execute(snapshotContext().wrap(command));
        }

        @Override
        public void shutdown() {
            delegate.shutdown();
        }

        @Override
        public List<Runnable> shutdownNow() {
            return delegate.shutdownNow();
        }

        @Override
        public boolean isShutdown() {
            return delegate.isShutdown();
        }

        @Override
        public boolean isTerminated() {
            return delegate.isTerminated();
        }

        @Override
        public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
            return delegate.awaitTermination(timeout, unit);
        }

        @Override
        public <T> Future<T> submit(Callable<T> task) {
            return delegate.submit(snapshotContext().wrap(task));
        }

        @Override
        public <T> Future<T> submit(Runnable task, T result) {
            return delegate.submit(snapshotContext().wrap(task), result);
        }

        @Override
        public Future<?> submit(Runnable task) {
            return delegate.submit(snapshotContext().wrap(task));
        }

        @Override
        public <T> List<Future<T>> invokeAll(Collection<? extends Callable<T>> tasks) throws InterruptedException {
            return delegate.invokeAll(wrapCallables(tasks));
        }

        @Override
        public <T> List<Future<T>> invokeAll(Collection<? extends Callable<T>> tasks, long timeout, TimeUnit unit)
                throws InterruptedException {
            return delegate.invokeAll(wrapCallables(tasks), timeout, unit);
        }

        @Override
        public <T> T invokeAny(Collection<? extends Callable<T>> tasks)
                throws InterruptedException, ExecutionException {
            return delegate.invokeAny(wrapCallables(tasks));
        }

        @Override
        public <T> T invokeAny(Collection<? extends Callable<T>> tasks, long timeout, TimeUnit unit)
                throws InterruptedException, ExecutionException, TimeoutException {
            return delegate.invokeAny(wrapCallables(tasks), timeout, unit);
        }

        @Override
        public ScheduledFuture<?> schedule(Runnable command, long delay, TimeUnit unit) {
            return delegate.schedule(snapshotContext().wrap(command), delay, unit);
        }

        @Override
        public <V> ScheduledFuture<V> schedule(Callable<V> callable, long delay, TimeUnit unit) {
            return delegate.schedule(snapshotContext().wrap(callable), delay, unit);
        }

        @Override
        public ScheduledFuture<?> scheduleAtFixedRate(
                Runnable command, long initialDelay, long period, TimeUnit unit) {
            return delegate.scheduleAtFixedRate(snapshotContext().wrap(command), initialDelay, period, unit);
        }

        @Override
        public ScheduledFuture<?> scheduleWithFixedDelay(
                Runnable command, long initialDelay, long delay, TimeUnit unit) {
            return delegate.scheduleWithFixedDelay(snapshotContext().wrap(command), initialDelay, delay, unit);
        }
    }
}
