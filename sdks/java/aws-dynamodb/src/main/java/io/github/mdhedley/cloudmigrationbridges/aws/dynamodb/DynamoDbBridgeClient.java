package io.github.mdhedley.cloudmigrationbridges.aws.dynamodb;

import com.google.api.core.ApiFuture;
import com.google.api.core.ForwardingApiFuture;
import com.google.api.gax.core.CredentialsProvider;
import com.google.api.gax.core.FixedCredentialsProvider;
import com.google.api.gax.grpc.GrpcCallContext;
import com.google.api.gax.grpc.GrpcTransportChannel;
import com.google.api.gax.grpc.InstantiatingGrpcChannelProvider;
import com.google.api.gax.rpc.ApiCallContext;
import com.google.api.gax.rpc.BidiStreamingCallable;
import com.google.api.gax.rpc.ClientStream;
import com.google.api.gax.rpc.ClientStreamReadyObserver;
import com.google.api.gax.rpc.ResponseObserver;
import com.google.api.gax.rpc.ServerStreamingCallable;
import com.google.api.gax.rpc.StreamController;
import com.google.api.gax.rpc.TransportChannel;
import com.google.api.gax.rpc.TransportChannelProvider;
import com.google.api.gax.rpc.UnaryCallable;
import com.google.auth.CredentialTypeForMetrics;
import com.google.auth.Credentials;
import com.google.auth.RequestMetadataCallback;
import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.auth.oauth2.OAuth2Credentials;
import com.google.cloud.firestore.Blob;
import com.google.cloud.firestore.CollectionReference;
import com.google.cloud.firestore.DocumentReference;
import com.google.cloud.firestore.DocumentSnapshot;
import com.google.cloud.firestore.FieldPath;
import com.google.cloud.firestore.Firestore;
import com.google.cloud.firestore.FirestoreOptions;
import com.google.cloud.firestore.FirestoreRpcFactory;
import com.google.cloud.firestore.Query;
import java.util.Comparator;
import com.google.cloud.firestore.spi.v1.FirestoreRpc;
import com.google.cloud.firestore.spi.v1.GrpcFirestoreRpc;
import com.google.cloud.firestore.v1.FirestoreClient;
import com.google.cloud.firestore.v1.stub.FirestoreStubSettings;
import io.github.mdhedley.cloudmigrationbridges.core.wasm.BatchCodec;
import io.github.mdhedley.cloudmigrationbridges.core.wasm.WasmKernelClient;
import io.github.mdhedley.cloudmigrationbridges.core.wasm.WasmKernelException;
import com.google.firestore.v1.BatchGetDocumentsRequest;
import com.google.firestore.v1.BatchGetDocumentsResponse;
import com.google.firestore.v1.BatchWriteRequest;
import com.google.firestore.v1.BatchWriteResponse;
import com.google.firestore.v1.BeginTransactionRequest;
import com.google.firestore.v1.BeginTransactionResponse;
import com.google.firestore.v1.CommitRequest;
import com.google.firestore.v1.CommitResponse;
import com.google.firestore.v1.ExecutePipelineRequest;
import com.google.firestore.v1.ExecutePipelineResponse;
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
import io.github.mdhedley.cloudmigrationbridges.core.AuditActor;
import io.github.mdhedley.cloudmigrationbridges.core.AuditContext;
import io.github.mdhedley.cloudmigrationbridges.core.AuditHeaderOptions;
import io.github.mdhedley.cloudmigrationbridges.core.AuditHeaders;
import io.github.mdhedley.cloudmigrationbridges.core.AuditSanitizer;
import io.github.mdhedley.cloudmigrationbridges.core.AuditScope;
import io.github.mdhedley.cloudmigrationbridges.core.BridgeClient;
import io.github.mdhedley.cloudmigrationbridges.core.SchemaMode;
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
import java.lang.reflect.Field;
import java.net.URI;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Deque;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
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
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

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
    private static final Logger LOGGER = Logger.getLogger(DynamoDbBridgeClient.class.getName());
    private static final String INDEX_DOC_DELIM = "!~!";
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

    public record DocumentEntry(String id, Map<String, Object> fields) {}

    public record ScanRangeResult(List<DocumentEntry> docs, boolean hasMore) {}

    public record QueryResult(
            List<Map<String, DynamoAttributeValue>> items,
            int count,
            int scannedCount,
            Map<String, DynamoAttributeValue> lastEvaluatedKey) {}

    public interface DocumentStoreBackend {
        Map<String, Object> get(String collection, String id);
        void set(String collection, String id, Map<String, Object> fields);
        void delete(String collection, String id);

        default List<Map<String, Object>> list(String collection) {
            return List.of();
        }

        default ScanRangeResult scanRange(String collection, BatchCodec.KeyRange keyRange, int maxReadDocs) {
            List<Map<String, Object>> raw = list(collection);
            List<DocumentEntry> matched = new ArrayList<>();
            int idx = 0;
            for (Map<String, Object> doc : raw) {
                if (doc == null) {
                    continue;
                }
                String docId = tryDocIdForFields(doc).orElse("~" + idx);
                idx++;
                if (matchesKeyRange(docId, keyRange)) {
                    matched.add(new DocumentEntry(docId, doc));
                }
            }
            Comparator<DocumentEntry> cmp = Comparator.comparing(DocumentEntry::id);
            if (keyRange != null && keyRange.descending()) {
                cmp = cmp.reversed();
            }
            matched.sort(cmp);
            boolean hasMore = false;
            if (maxReadDocs > 0 && matched.size() > maxReadDocs) {
                hasMore = true;
                matched = new ArrayList<>(matched.subList(0, maxReadDocs));
            }
            return new ScanRangeResult(matched, hasMore);
        }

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
    private final ConcurrentMap<String, Map<String, Object>> tableSchemas;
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
            ConcurrentMap<String, Map<String, Object>> tableSchemas,
            FirestoreOptions baseOptions,
            FirestoreRpc sharedDelegateRpc,
            boolean ownsFirestore) {
        super(firestore, schemaMode, boundActor);
        this.projectId = projectId;
        this.databaseId = databaseId;
        this.backend = backend;
        this.strictItemLimit = strictItemLimit;
        this.txTokens = txTokens;
        this.tableSchemas = tableSchemas;
        this.baseOptions = baseOptions;
        this.sharedDelegateRpc = sharedDelegateRpc;
        this.ownsFirestore = ownsFirestore;
    }

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {
        private String projectId = "cloud-migration-bridges";
        private String databaseId = "(default)";
        private SchemaMode schemaMode = SchemaMode.fromEnv();
        private Firestore firestore;
        private DocumentStoreBackend backend;
        private boolean strictItemLimit = true;
        private String emulatorHost;
        private String firestoreEndpoint;
        private boolean plaintextEndpoint;
        private final ConcurrentMap<String, Map<String, Object>> tableSchemas = new ConcurrentHashMap<>();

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

        public Builder tableSchema(String tableName, Map<String, Object> schema) {
            if (tableName == null || tableName.isBlank()) {
                throw new DynamoDbBridgeException.ValidationException("TableName is required");
            }
            if (schema == null || schema.isEmpty()) {
                this.tableSchemas.remove(tableName);
            } else {
                this.tableSchemas.put(tableName, copySchemaMap(tableName, schema));
            }
            return this;
        }

        public Builder tableSchemas(Map<String, Map<String, Object>> schemas) {
            Objects.requireNonNull(schemas, "schemas must not be null");
            schemas.forEach(this::tableSchema);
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
                String envEmulatorHost = System.getenv("FIRESTORE_EMULATOR_HOST");
                boolean hasExplicitEmulator = this.emulatorHost != null && !this.emulatorHost.isEmpty();
                boolean hasExplicitEndpoint = this.firestoreEndpoint != null && !this.firestoreEndpoint.isEmpty();
                String effectiveEmulatorHost = null;
                if (hasExplicitEmulator) {
                    effectiveEmulatorHost = this.emulatorHost;
                } else if (!hasExplicitEndpoint && envEmulatorHost != null && !envEmulatorHost.isEmpty()) {
                    effectiveEmulatorHost = envEmulatorHost;
                }

                boolean emulatorMode = effectiveEmulatorHost != null;
                Credentials creds = emulatorMode
                        ? new EmulatorSafeCredentials(new FirestoreOptions.EmulatorCredentials())
                        : resolveCredentials(firestoreEndpoint);
                CredentialsProvider credsProvider = FixedCredentialsProvider.create(creds);
                TransportChannelProvider channelProvider = emulatorMode
                        ? buildChannelProvider(effectiveEmulatorHost, true)
                        : buildChannelProvider(firestoreEndpoint, plaintextEndpoint);

                AtomicReference<FirestoreRpc> delegateRef = new AtomicReference<>();
                FirestoreOptions.Builder optsBuilder = FirestoreOptions.newBuilder()
                        .setProjectId(projectId)
                        .setDatabaseId(databaseId)
                        .setCredentials(creds)
                        .setCredentialsProvider(credsProvider)
                        .setServiceRpcFactory((FirestoreRpcFactory) opts -> {
                            FirestoreRpc raw = createGrpcFirestoreRpc(opts);
                            delegateRef.set(raw);
                            return new RequestReasonFirestoreRpc(raw, null, true);
                        });
                if (hasExplicitEndpoint) {
                    optsBuilder.setHost(firestoreEndpoint);
                }
                if (channelProvider instanceof InstantiatingGrpcChannelProvider) {
                    optsBuilder.setChannelProvider(channelProvider);
                }
                if (emulatorMode) {
                    optsBuilder.setEmulatorHost(
                            effectiveEmulatorHost.contains("://") ? "127.0.0.1:1" : effectiveEmulatorHost);
                } else if (envEmulatorHost != null) {
                    // Prevent FirestoreOptions.Builder.build() from reading FIRESTORE_EMULATOR_HOST
                    // (which hijacks non-emulator endpoints or throws on FIRESTORE_EMULATOR_HOST="").
                    optsBuilder.setEmulatorHost("127.0.0.1:1");
                }
                baseOpts = normalizeFirestoreOptions(
                        optsBuilder.build(),
                        effectiveEmulatorHost,
                        channelProvider,
                        credsProvider);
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
                        backendFs = cloneOptionsWithRpcFactory(
                                baseOpts,
                                (FirestoreRpcFactory) ignored ->
                                        new RequestReasonFirestoreRpc(delegateRpc, null, false))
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
                    new ConcurrentHashMap<>(this.tableSchemas),
                    baseOpts,
                    sharedDelegate,
                    ownsFs);
        }

        private static FirestoreRpc createGrpcFirestoreRpc(FirestoreOptions opts) {
            try {
                FirestoreOptions rpcOpts = opts;
                if (opts.getHost() != null && opts.getHost().contains("localhost")) {
                    // GrpcFirestoreRpc.<init> ignores TransportChannelProvider and forces plaintext
                    // whenever options.getHost() contains "localhost". Swap host on an internal copy
                    // while keeping opts.getHost() intact on client.nativeClient().getOptions().
                    FirestoreOptions.Builder rpcBuilder = opts.toBuilder()
                            .setHost(FirestoreStubSettings.getDefaultEndpoint())
                            .setServiceRpcFactory(null);
                    if ((opts.getEmulatorHost() == null && System.getenv("FIRESTORE_EMULATOR_HOST") != null)
                            || (opts.getEmulatorHost() != null && opts.getEmulatorHost().contains("://"))) {
                        rpcBuilder.setEmulatorHost("127.0.0.1:1");
                    }
                    rpcOpts = normalizeFirestoreOptions(
                            rpcBuilder.build(),
                            opts.getEmulatorHost(),
                            opts.getTransportChannelProvider(),
                            opts.getCredentialsProvider());
                }
                return new GrpcFirestoreRpc(rpcOpts);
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
        private static TransportChannelProvider buildChannelProvider(String endpoint, boolean plaintext) {
            if (endpoint != null && endpoint.contains("://")) {
                return new TargetGrpcChannelProvider(endpoint, plaintext, null, null);
            }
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

    private static final Field FIRESTORE_OPTS_EMULATOR_HOST_FIELD =
            declaredFirestoreOptionField("emulatorHost");
    private static final Field FIRESTORE_OPTS_CHANNEL_PROVIDER_FIELD =
            declaredFirestoreOptionField("channelProvider");
    private static final Field FIRESTORE_OPTS_CREDENTIALS_PROVIDER_FIELD =
            declaredFirestoreOptionField("credentialsProvider");

    private static Field declaredFirestoreOptionField(String name) {
        try {
            Field f = FirestoreOptions.class.getDeclaredField(name);
            f.setAccessible(true);
            return f;
        } catch (NoSuchFieldException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private static FirestoreOptions normalizeFirestoreOptions(
            FirestoreOptions options,
            String emulatorHost,
            TransportChannelProvider channelProvider,
            CredentialsProvider credentialsProvider) {
        try {
            FIRESTORE_OPTS_EMULATOR_HOST_FIELD.set(options, emulatorHost);
            if (channelProvider != null) {
                FIRESTORE_OPTS_CHANNEL_PROVIDER_FIELD.set(options, channelProvider);
            }
            if (credentialsProvider != null) {
                FIRESTORE_OPTS_CREDENTIALS_PROVIDER_FIELD.set(options, credentialsProvider);
            }
            return options;
        } catch (IllegalAccessException e) {
            throw new IllegalStateException("Failed to configure FirestoreOptions", e);
        }
    }

    private static ClientInterceptor staticHeadersInterceptor(Map<String, String> headers) {
        return new ClientInterceptor() {
            @Override
            public <ReqT, RespT> ClientCall<ReqT, RespT> interceptCall(
                    MethodDescriptor<ReqT, RespT> method, CallOptions callOptions, Channel next) {
                ClientCall<ReqT, RespT> delegate = next.newCall(method, callOptions);
                return new ForwardingClientCall.SimpleForwardingClientCall<>(delegate) {
                    @Override
                    public void start(Listener<RespT> responseListener, Metadata callHeaders) {
                        for (Map.Entry<String, String> entry : headers.entrySet()) {
                            if (entry.getKey() != null
                                    && entry.getValue() != null
                                    && !entry.getKey().endsWith(Metadata.BINARY_HEADER_SUFFIX)) {
                                Metadata.Key<String> key =
                                        Metadata.Key.of(entry.getKey(), Metadata.ASCII_STRING_MARSHALLER);
                                if (!callHeaders.containsKey(key)) {
                                    callHeaders.put(key, entry.getValue());
                                }
                            }
                        }
                        super.start(responseListener, callHeaders);
                    }
                };
            }
        };
    }

    private static final class TargetGrpcChannelProvider implements TransportChannelProvider {
        private final String target;
        private final boolean plaintext;
        private final Executor executor;
        private final Map<String, String> headers;

        private TargetGrpcChannelProvider(
                String target, boolean plaintext, Executor executor, Map<String, String> headers) {
            this.target = Objects.requireNonNull(target, "target must not be null");
            this.plaintext = plaintext;
            this.executor = executor;
            this.headers = headers;
        }

        @Override
        public boolean shouldAutoClose() {
            return true;
        }

        @Override
        @Deprecated
        @SuppressWarnings("deprecation")
        public boolean needsExecutor() {
            return executor == null;
        }

        @Override
        public TransportChannelProvider withExecutor(Executor executor) {
            return new TargetGrpcChannelProvider(target, plaintext, executor, headers);
        }

        @Override
        @Deprecated
        @SuppressWarnings("deprecation")
        public TransportChannelProvider withExecutor(ScheduledExecutorService executor) {
            return withExecutor((Executor) executor);
        }

        @Override
        public boolean needsHeaders() {
            return headers == null;
        }

        @Override
        public TransportChannelProvider withHeaders(Map<String, String> headers) {
            return new TargetGrpcChannelProvider(
                    target,
                    plaintext,
                    executor,
                    headers == null ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(headers)));
        }

        @Override
        public boolean needsEndpoint() {
            return false;
        }

        @Override
        public TransportChannelProvider withEndpoint(String endpoint) {
            return this;
        }

        @Override
        @Deprecated
        @SuppressWarnings("deprecation")
        public boolean acceptsPoolSize() {
            return false;
        }

        @Override
        @Deprecated
        @SuppressWarnings("deprecation")
        public TransportChannelProvider withPoolSize(int size) {
            return this;
        }

        @Override
        public boolean needsCredentials() {
            return false;
        }

        @Override
        public TransportChannelProvider withCredentials(Credentials credentials) {
            return this;
        }

        @Override
        public TransportChannel getTransportChannel() {
            ManagedChannelBuilder<?> builder =
                    ManagedChannelBuilder.forTarget(target).intercept(REQUEST_REASON_INTERCEPTOR);
            if (headers != null && !headers.isEmpty()) {
                builder.intercept(staticHeadersInterceptor(headers));
            }
            if (executor != null) {
                builder.executor(executor);
            }
            if (plaintext) {
                builder.usePlaintext();
            }
            return GrpcTransportChannel.create(builder.build());
        }

        @Override
        public String getTransportName() {
            return GrpcTransportChannel.getGrpcTransportName();
        }

        @Override
        public String getEndpoint() {
            return target;
        }
    }

    private static final class EmulatorSafeCredentials extends Credentials {
        private static final long serialVersionUID = 1L;
        private final Credentials delegate;

        private EmulatorSafeCredentials(Credentials delegate) {
            this.delegate = Objects.requireNonNull(delegate, "delegate must not be null");
        }

        @Override
        public String getAuthenticationType() {
            return "Emulator";
        }

        @Override
        public String getUniverseDomain() throws IOException {
            return delegate.getUniverseDomain();
        }

        @Override
        public CredentialTypeForMetrics getMetricsCredentialType() {
            return delegate.getMetricsCredentialType();
        }

        @Override
        public Map<String, List<String>> getRequestMetadata() throws IOException {
            return delegate.getRequestMetadata();
        }

        @Override
        public void getRequestMetadata(URI uri, Executor executor, RequestMetadataCallback callback) {
            delegate.getRequestMetadata(uri, executor, callback);
        }

        @Override
        public Map<String, List<String>> getRequestMetadata(URI uri) throws IOException {
            return delegate.getRequestMetadata(uri);
        }

        @Override
        public boolean hasRequestMetadata() {
            return delegate.hasRequestMetadata();
        }

        @Override
        public boolean hasRequestMetadataOnly() {
            return delegate.hasRequestMetadataOnly();
        }

        @Override
        public void refresh() throws IOException {
            delegate.refresh();
        }
    }

    private static FirestoreOptions cloneOptionsWithRpcFactory(
            FirestoreOptions baseOpts, FirestoreRpcFactory rpcFactory) {
        String preservedEmulatorHost = baseOpts.getEmulatorHost();
        TransportChannelProvider preservedChannelProvider = baseOpts.getTransportChannelProvider();
        CredentialsProvider preservedCredsProvider = baseOpts.getCredentialsProvider();

        FirestoreOptions.Builder builder = baseOpts.toBuilder().setServiceRpcFactory(rpcFactory);
        Credentials currentCreds = baseOpts.getCredentials();
        CredentialsProvider effectiveCredsProvider = preservedCredsProvider;
        if (currentCreds instanceof FirestoreOptions.EmulatorCredentials) {
            builder.setCredentials(new EmulatorSafeCredentials(currentCreds));
        } else if (currentCreds == null && preservedCredsProvider != null) {
            try {
                Credentials provided = preservedCredsProvider.getCredentials();
                if (provided instanceof FirestoreOptions.EmulatorCredentials) {
                    builder.setCredentials(new EmulatorSafeCredentials(provided));
                }
            } catch (IOException ignored) {
                LOGGER.log(
                        Level.FINE,
                        "Preserving default FirestoreOptions behavior for non-emulator credentials provider",
                        ignored);
            }
        }
        if (preservedCredsProvider != null) {
            try {
                Credentials provided = preservedCredsProvider.getCredentials();
                if (provided instanceof FirestoreOptions.EmulatorCredentials) {
                    effectiveCredsProvider = FixedCredentialsProvider.create(new EmulatorSafeCredentials(provided));
                }
            } catch (IOException ignored) {
                LOGGER.log(
                        Level.FINE,
                        "Preserving default FirestoreOptions behavior for non-emulator credentials provider",
                        ignored);
            }
        }
        if (effectiveCredsProvider != null) {
            builder.setCredentialsProvider(effectiveCredsProvider);
        }
        if ((preservedEmulatorHost == null && System.getenv("FIRESTORE_EMULATOR_HOST") != null)
                || (preservedEmulatorHost != null && preservedEmulatorHost.contains("://"))) {
            builder.setEmulatorHost("127.0.0.1:1");
        }
        return normalizeFirestoreOptions(
                builder.build(),
                preservedEmulatorHost,
                preservedChannelProvider,
                effectiveCredsProvider);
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
            FirestoreOptions childOpts = cloneOptionsWithRpcFactory(
                    effectiveBaseOpts,
                    (FirestoreRpcFactory) ignored ->
                            new RequestReasonFirestoreRpc(delegateRpc, actor, false));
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
                tableSchemas,
                effectiveBaseOpts,
                effectiveDelegate,
                false);
    }

    public void setTableSchema(String tableName, Map<String, Object> schema) {
        if (tableName == null || tableName.isBlank()) {
            throw new DynamoDbBridgeException.ValidationException("TableName is required");
        }
        if (schema == null || schema.isEmpty()) {
            tableSchemas.remove(tableName);
        } else {
            tableSchemas.put(tableName, copySchemaMap(tableName, schema));
        }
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
        putItem(tableName, item, null, Map.of(), Map.of(), null);
    }

    public void putItem(String tableName, Map<String, DynamoAttributeValue> item, String conditionExpression) {
        putItem(tableName, item, conditionExpression, Map.of(), Map.of(), null);
    }

    public void putItem(
            String tableName,
            Map<String, DynamoAttributeValue> item,
            String conditionExpression,
            Map<String, String> expressionAttributeNames,
            Map<String, DynamoAttributeValue> expressionAttributeValues) {
        putItem(tableName, item, conditionExpression, expressionAttributeNames, expressionAttributeValues, null);
    }

    public void putItem(
            String tableName,
            Map<String, DynamoAttributeValue> item,
            String conditionExpression,
            Map<String, String> expressionAttributeNames,
            Map<String, DynamoAttributeValue> expressionAttributeValues,
            Map<String, Object> tableSchema) {
        if (tableName == null || tableName.isBlank()) {
            throw new DynamoDbBridgeException.ValidationException("TableName is required");
        }
        if (item == null || item.isEmpty()) {
            throw new DynamoDbBridgeException.ValidationException("Item cannot be empty");
        }
        Map<String, Object> resolvedSchema = resolveExplicitOrRegisteredSchema(tableName, tableSchema);
        String id = docIdForItemOrKey(item, resolvedSchema, true);
        Map<String, Object> fields = DynamoDbCodec.itemToDocumentFields(item, schemaMode(), strictItemLimit);
        boolean hasCondition = conditionExpression != null && !conditionExpression.isEmpty();
        boolean syncIdx = hasIndexes(resolvedSchema);
        if (hasCondition) {
            compileCondition(
                    conditionExpression,
                    expressionAttributeNames,
                    toWireValueMap(expressionAttributeValues));
        }
        withRequestReason("PutItem", tableName, () -> {
            if (hasCondition || syncIdx) {
                backend.runInTransaction(tx -> {
                    Map<String, Object> existing = tx.get(tableName, id);
                    Map<String, DynamoAttributeValue> oldItem =
                            existing == null ? null : DynamoDbCodec.documentFieldsToItem(existing);
                    if (hasCondition) {
                        boolean ok = evaluateCondition(
                                conditionExpression, expressionAttributeNames, expressionAttributeValues, existing);
                        if (!ok) {
                            throw new DynamoDbBridgeException.ConditionalCheckFailedException(
                                    "The conditional request failed", oldItem);
                        }
                    }
                    tx.set(tableName, id, fields);
                    if (syncIdx) {
                        syncIndexesInTx(tx, resolvedSchema, tableName, id, oldItem, item);
                    }
                    return null;
                });
            } else {
                backend.set(tableName, id, fields);
            }
            return null;
        });
    }

    public Map<String, DynamoAttributeValue> getItem(String tableName, Map<String, DynamoAttributeValue> key) {
        return getItem(tableName, key, null);
    }

    public Map<String, DynamoAttributeValue> getItem(
            String tableName, Map<String, DynamoAttributeValue> key, Map<String, Object> tableSchema) {
        if (tableName == null || tableName.isBlank()) {
            throw new DynamoDbBridgeException.ValidationException("TableName is required");
        }
        Map<String, Object> resolvedSchema = resolveExplicitOrRegisteredSchema(tableName, tableSchema);
        String id = docIdForItemOrKey(key, resolvedSchema, false);
        return withRequestReason("GetItem", tableName, () -> {
            Map<String, Object> fields = backend.get(tableName, id);
            return fields == null ? null : DynamoDbCodec.documentFieldsToItem(fields);
        });
    }

    public void deleteItem(String tableName, Map<String, DynamoAttributeValue> key) {
        deleteItem(tableName, key, null, Map.of(), Map.of(), null);
    }

    public void deleteItem(
            String tableName,
            Map<String, DynamoAttributeValue> key,
            String conditionExpression,
            Map<String, String> expressionAttributeNames,
            Map<String, DynamoAttributeValue> expressionAttributeValues) {
        deleteItem(tableName, key, conditionExpression, expressionAttributeNames, expressionAttributeValues, null);
    }

    public void deleteItem(
            String tableName,
            Map<String, DynamoAttributeValue> key,
            String conditionExpression,
            Map<String, String> expressionAttributeNames,
            Map<String, DynamoAttributeValue> expressionAttributeValues,
            Map<String, Object> tableSchema) {
        if (tableName == null || tableName.isBlank()) {
            throw new DynamoDbBridgeException.ValidationException("TableName is required");
        }
        Map<String, Object> resolvedSchema = resolveExplicitOrRegisteredSchema(tableName, tableSchema);
        String id = docIdForItemOrKey(key, resolvedSchema, false);
        boolean hasCondition = conditionExpression != null && !conditionExpression.isEmpty();
        boolean syncIdx = hasIndexes(resolvedSchema);
        if (hasCondition) {
            compileCondition(
                    conditionExpression,
                    expressionAttributeNames,
                    toWireValueMap(expressionAttributeValues));
        }
        withRequestReason("DeleteItem", tableName, () -> {
            if (hasCondition || syncIdx) {
                backend.runInTransaction(tx -> {
                    Map<String, Object> existing = tx.get(tableName, id);
                    Map<String, DynamoAttributeValue> oldItem =
                            existing == null ? null : DynamoDbCodec.documentFieldsToItem(existing);
                    if (hasCondition) {
                        boolean ok = evaluateCondition(
                                conditionExpression, expressionAttributeNames, expressionAttributeValues, existing);
                        if (!ok) {
                            throw new DynamoDbBridgeException.ConditionalCheckFailedException(
                                    "The conditional request failed", oldItem);
                        }
                    }
                    tx.delete(tableName, id);
                    if (syncIdx && oldItem != null) {
                        syncIndexesInTx(tx, resolvedSchema, tableName, id, oldItem, null);
                    }
                    return null;
                });
            } else {
                backend.delete(tableName, id);
            }
            return null;
        });
    }

    public Map<String, DynamoAttributeValue> updateItem(
            String tableName,
            Map<String, DynamoAttributeValue> key,
            String updateExpression) {
        return updateItem(tableName, key, updateExpression, null, Map.of(), Map.of(), null, null);
    }

    public Map<String, DynamoAttributeValue> updateItem(
            String tableName,
            Map<String, DynamoAttributeValue> key,
            String updateExpression,
            Map<String, String> expressionAttributeNames,
            Map<String, DynamoAttributeValue> expressionAttributeValues) {
        return updateItem(
                tableName,
                key,
                updateExpression,
                null,
                expressionAttributeNames,
                expressionAttributeValues,
                null,
                null);
    }

    public Map<String, DynamoAttributeValue> updateItem(
            String tableName,
            Map<String, DynamoAttributeValue> key,
            String updateExpression,
            String conditionExpression,
            Map<String, String> expressionAttributeNames,
            Map<String, DynamoAttributeValue> expressionAttributeValues,
            String returnValues) {
        return updateItem(
                tableName,
                key,
                updateExpression,
                conditionExpression,
                expressionAttributeNames,
                expressionAttributeValues,
                returnValues,
                null);
    }

    public Map<String, DynamoAttributeValue> updateItem(
            String tableName,
            Map<String, DynamoAttributeValue> key,
            String updateExpression,
            String conditionExpression,
            Map<String, String> expressionAttributeNames,
            Map<String, DynamoAttributeValue> expressionAttributeValues,
            String returnValues,
            Map<String, Object> tableSchema) {
        if (tableName == null || tableName.isBlank()) {
            throw new DynamoDbBridgeException.ValidationException("TableName is required");
        }
        if (key == null || key.isEmpty()) {
            throw new DynamoDbBridgeException.ValidationException("Key cannot be empty");
        }
        String rv = validateReturnValues(returnValues);
        DynamoDbUpdateExpression.UpdatePlan plan =
                DynamoDbUpdateExpression.parse(updateExpression, expressionAttributeNames, expressionAttributeValues);
        DynamoDbUpdateExpression.validateAliasesUsed(
                expressionAttributeNames, expressionAttributeValues, conditionExpression, updateExpression);

        boolean hasCondition = conditionExpression != null && !conditionExpression.isBlank();
        Map<String, String> condNames = hasCondition ? subsetNames(conditionExpression, expressionAttributeNames) : Map.of();
        Map<String, Object> condWireValues = hasCondition
                ? subsetValues(conditionExpression, toWireValueMap(expressionAttributeValues))
                : Map.of();
        if (hasCondition) {
            compileCondition(conditionExpression, condNames, condWireValues);
        }

        Map<String, Object> resolvedSchema = resolveExplicitOrRegisteredSchema(tableName, tableSchema);
        validateNoKeyMutation(plan, resolvedSchema, key);
        String docId = docIdForItemOrKey(key, resolvedSchema, false);
        boolean syncIdx = hasIndexes(resolvedSchema);

        return withRequestReason("UpdateItem", tableName, () -> backend.runInTransaction(tx -> {
            Map<String, Object> existing = tx.get(tableName, docId);
            Map<String, DynamoAttributeValue> oldItem =
                    existing == null ? null : DynamoDbCodec.documentFieldsToItem(existing);
            if (hasCondition) {
                boolean ok = evaluateConditionWire(conditionExpression, condNames, condWireValues, existing);
                if (!ok) {
                    throw new DynamoDbBridgeException.ConditionalCheckFailedException(
                            "The conditional request failed", oldItem);
                }
            }
            Map<String, DynamoAttributeValue> base = oldItem != null ? oldItem : new LinkedHashMap<>(key);
            DynamoDbUpdateExpression.UpdateOutcome outcome =
                    DynamoDbUpdateExpression.apply(base, plan, strictItemLimit);
            Map<String, DynamoAttributeValue> newItem = outcome.newItem();
            Map<String, Object> fields = DynamoDbCodec.itemToDocumentFields(newItem, schemaMode(), strictItemLimit);
            tx.set(tableName, docId, fields);
            if (syncIdx) {
                syncIndexesInTx(tx, resolvedSchema, tableName, docId, oldItem, newItem);
            }
            return selectUpdateReturnAttributes(rv, oldItem, newItem, outcome.updatedTopAttrs());
        }));
    }

    public record TransactPut(
            String tableName,
            Map<String, DynamoAttributeValue> item,
            String conditionExpression,
            Map<String, String> expressionAttributeNames,
            Map<String, DynamoAttributeValue> expressionAttributeValues) {
        public TransactPut(String tableName, Map<String, DynamoAttributeValue> item, String conditionExpression) {
            this(tableName, item, conditionExpression, Map.of(), Map.of());
        }
    }

    private record PendingTxWrite(
            String tableName,
            String id,
            Map<String, Object> fields,
            Map<String, Object> schema,
            Map<String, DynamoAttributeValue> oldItem,
            Map<String, DynamoAttributeValue> newItem) {}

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
            List<PendingTxWrite> writes = new ArrayList<>();
            for (TransactPut p : puts) {
                Map<String, Object> resolvedSchema = resolveExplicitOrRegisteredSchema(p.tableName(), null);
                String id = docIdForItemOrKey(p.item(), resolvedSchema, true);
                Map<String, Object> existing = tx.get(p.tableName(), id);
                Map<String, DynamoAttributeValue> oldItem =
                        existing == null ? null : DynamoDbCodec.documentFieldsToItem(existing);
                boolean condOk = true;
                if (p.conditionExpression() != null && !p.conditionExpression().isEmpty()) {
                    condOk = evaluateCondition(
                            p.conditionExpression(),
                            p.expressionAttributeNames(),
                            p.expressionAttributeValues(),
                            existing);
                }
                if (!condOk) {
                    failed = true;
                    reasons.add(new DynamoDbBridgeException.CancellationReason(
                            "ConditionalCheckFailed", "", oldItem));
                } else {
                    reasons.add(new DynamoDbBridgeException.CancellationReason("None", "", null));
                    writes.add(new PendingTxWrite(
                            p.tableName(),
                            id,
                            DynamoDbCodec.itemToDocumentFields(p.item(), schemaMode(), strictItemLimit),
                            resolvedSchema,
                            oldItem,
                            p.item()));
                }
            }
            if (failed) {
                throw new DynamoDbBridgeException.TransactionCanceledException("Transaction cancelled", reasons);
            }
            for (PendingTxWrite w : writes) {
                tx.set(w.tableName(), w.id(), w.fields());
                if (hasIndexes(w.schema())) {
                    syncIndexesInTx(tx, w.schema(), w.tableName(), w.id(), w.oldItem(), w.newItem());
                }
            }
            return null;
        }));
        if (clientRequestToken != null && !clientRequestToken.isEmpty()) {
            txTokens.put(clientRequestToken, fingerprint);
        }
    }

    public List<Map<String, DynamoAttributeValue>> queryItems(
            String tableName,
            String keyConditionExpression,
            String filterExpression,
            Map<String, String> expressionAttributeNames,
            Map<String, DynamoAttributeValue> expressionAttributeValues,
            Map<String, Object> tableSchema,
            String indexName) {
        return queryItems(
                tableName,
                keyConditionExpression,
                filterExpression,
                expressionAttributeNames,
                expressionAttributeValues,
                tableSchema,
                indexName,
                null);
    }

    public QueryResult queryPage(
            String tableName,
            String keyConditionExpression,
            String filterExpression,
            String projectionExpression,
            Map<String, String> expressionAttributeNames,
            Map<String, DynamoAttributeValue> expressionAttributeValues,
            Map<String, Object> tableSchema,
            String indexName,
            Map<String, DynamoAttributeValue> exclusiveStartKey,
            Integer limit,
            Boolean scanIndexForward,
            String select) {
        if (limit != null && limit <= 0) {
            throw new DynamoDbBridgeException.ValidationException("Limit must be greater than or equal to 1");
        }
        return withRequestReason("Query", tableName, () -> executePagedQueryOrScan(
                tableName,
                keyConditionExpression,
                filterExpression,
                projectionExpression,
                expressionAttributeNames,
                expressionAttributeValues,
                tableSchema,
                indexName,
                exclusiveStartKey,
                limit,
                scanIndexForward == null || scanIndexForward,
                select,
                null,
                false));
    }

    public QueryResult scanPage(
            String tableName,
            String filterExpression,
            String projectionExpression,
            Map<String, String> expressionAttributeNames,
            Map<String, DynamoAttributeValue> expressionAttributeValues,
            Map<String, Object> tableSchema,
            String indexName,
            Map<String, DynamoAttributeValue> exclusiveStartKey,
            Integer limit,
            String select) {
        if (limit != null && limit <= 0) {
            throw new DynamoDbBridgeException.ValidationException("Limit must be greater than or equal to 1");
        }
        return withRequestReason("Scan", tableName, () -> executePagedQueryOrScan(
                tableName,
                null,
                filterExpression,
                projectionExpression,
                expressionAttributeNames,
                expressionAttributeValues,
                tableSchema,
                indexName,
                exclusiveStartKey,
                limit,
                true,
                select,
                null,
                true));
    }

    public List<Map<String, DynamoAttributeValue>> scan(String tableName) {
        return scan(tableName, null, Map.of(), Map.of(), null, null);
    }

    public List<Map<String, DynamoAttributeValue>> scan(
            String tableName,
            String filterExpression,
            Map<String, String> expressionAttributeNames,
            Map<String, DynamoAttributeValue> expressionAttributeValues,
            Map<String, Object> tableSchema,
            String indexName) {
        return scanPage(
                        tableName,
                        filterExpression,
                        null,
                        expressionAttributeNames,
                        expressionAttributeValues,
                        tableSchema,
                        indexName,
                        null,
                        null,
                        null)
                .items();
    }

    @SuppressWarnings("unchecked")
    private QueryResult executePagedQueryOrScan(
            String tableName,
            String keyConditionExpression,
            String filterExpression,
            String projectionExpression,
            Map<String, String> expressionAttributeNames,
            Map<String, DynamoAttributeValue> expressionAttributeValues,
            Map<String, Object> tableSchema,
            String indexName,
            Map<String, DynamoAttributeValue> exclusiveStartKey,
            Integer limit,
            boolean scanForward,
            String select,
            List<Map<String, Object>> candidateDocs,
            boolean isScan) {
        Map<String, Object> wireValues = toWireValueMap(expressionAttributeValues);
        Map<String, Object> resolvedSchema = resolveTableSchema(
                tableName,
                resolveExplicitOrRegisteredSchema(tableName, tableSchema),
                keyConditionExpression,
                exclusiveStartKey);
        int maxScanDocs = WasmKernelClient.resolveMaxResidualScanDocs();
        int fetchLimit = computeFetchLimit(limit, maxScanDocs);

        try {
            Map<String, Object> compileReq = new LinkedHashMap<>();
            compileReq.put("dialect", "ddb-expr");
            compileReq.put("query", filterExpression == null ? "" : filterExpression);
            compileReq.put("schemaMode", schemaMode().wireValue());
            compileReq.put("maxScanDocs", (long) maxScanDocs);
            if (resolvedSchema != null && !resolvedSchema.isEmpty()) {
                compileReq.put("tableSchema", resolvedSchema);
            } else if (tableName != null && !tableName.isEmpty()) {
                compileReq.put("table", tableName);
            }
            if (indexName != null && !indexName.isEmpty()) {
                compileReq.put("indexName", indexName);
            }
            if (!isScan && keyConditionExpression != null && !keyConditionExpression.isEmpty()) {
                compileReq.put("keyCondition", keyConditionExpression);
            }
            if (projectionExpression != null && !projectionExpression.isEmpty()) {
                compileReq.put("projection", projectionExpression);
            }
            if (expressionAttributeNames != null && !expressionAttributeNames.isEmpty()) {
                compileReq.put("names", expressionAttributeNames);
            }
            if (!wireValues.isEmpty()) {
                compileReq.put("values", wireValues);
            }
            if (exclusiveStartKey != null && !exclusiveStartKey.isEmpty()) {
                compileReq.put("exclusiveStartKey", toWireValueMap(exclusiveStartKey));
            }
            if (limit != null) {
                compileReq.put("limit", (long) limit);
            }
            compileReq.put("scanForward", !isScan && scanForward);
            if (select != null && !select.isEmpty()) {
                compileReq.put("select", select);
            }
            BatchCodec.CompileResult plan = WasmKernelClient.shared().compileQuery(compileReq);

            BatchCodec.PushdownPlan pushdown = plan.pushdownPlan();
            String collectionName = (indexName != null && !indexName.isEmpty()
                    && pushdown.query().keyRange().collection() != null
                    && !pushdown.query().keyRange().collection().isEmpty())
                    ? pushdown.query().keyRange().collection()
                    : tableName;

            BatchCodec.KeyRange baseKr = pushdown.query().keyRange();
            String startAfter = baseKr.startAfter();
            if ((isScan || keyConditionExpression == null || keyConditionExpression.isEmpty())
                    && (startAfter == null || startAfter.isEmpty())
                    && exclusiveStartKey != null
                    && !exclusiveStartKey.isEmpty()) {
                startAfter = cursorDocIdForSchema(exclusiveStartKey, resolvedSchema, indexName);
            }
            boolean descending = !isScan && (keyConditionExpression == null || keyConditionExpression.isEmpty()
                    ? !scanForward
                    : baseKr.descending());
            BatchCodec.KeyRange effectiveKr = new BatchCodec.KeyRange(
                    collectionName,
                    isScan ? "" : nonNull(baseKr.prefixId()),
                    isScan ? "" : nonNull(baseKr.startAt()),
                    isScan ? "" : nonNull(baseKr.afterId()),
                    nonNull(startAfter),
                    isScan ? "" : nonNull(baseKr.endAt()),
                    isScan ? "" : nonNull(baseKr.endBefore()),
                    limit == null ? 0 : limit,
                    descending);

            boolean skFallback = !isScan && "unsupported_sk_hex_range".equals(pushdown.fallbackReason());
            BatchCodec.KeyRange supX = (!isScan && pushdown.supplementalXRange() != null)
                    ? new BatchCodec.KeyRange(
                            collectionName,
                            nonNull(pushdown.supplementalXRange().prefixId()),
                            nonNull(pushdown.supplementalXRange().startAt()),
                            nonNull(pushdown.supplementalXRange().afterId()),
                            nonNull(pushdown.supplementalXRange().startAfter()),
                            nonNull(pushdown.supplementalXRange().endAt()),
                            nonNull(pushdown.supplementalXRange().endBefore()),
                            pushdown.supplementalXRange().limit(),
                            pushdown.supplementalXRange().descending())
                    : null;

            List<DocumentEntry> rawEntries;
            boolean rangeHasMore = false;
            if (candidateDocs != null) {
                rawEntries = new ArrayList<>(candidateDocs.size());
                for (int i = 0; i < candidateDocs.size(); i++) {
                    Map<String, Object> d = candidateDocs.get(i);
                    String id = tryDocIdForFields(d).orElse("~" + i);
                    rawEntries.add(new DocumentEntry(id, d));
                }
            } else if (skFallback) {
                BatchCodec.KeyRange prefixKr = new BatchCodec.KeyRange(
                        collectionName, effectiveKr.prefixId(), "", "", "", "", "", 0, !scanForward);
                int capRead = maxScanDocs > 0 ? maxScanDocs + 1 : 0;
                ScanRangeResult sr = backend.scanRange(collectionName, prefixKr, capRead);
                rawEntries = sr.docs();
                rangeHasMore = sr.hasMore();
            } else {
                ScanRangeResult primary = backend.scanRange(collectionName, effectiveKr, fetchLimit);
                rangeHasMore = primary.hasMore();
                if (supX != null) {
                    ScanRangeResult extra = backend.scanRange(collectionName, supX, fetchLimit);
                    rangeHasMore = primary.hasMore() || extra.hasMore();
                    Map<String, DocumentEntry> byId = new LinkedHashMap<>();
                    for (DocumentEntry e : primary.docs()) {
                        byId.put(e.id(), e);
                    }
                    for (DocumentEntry e : extra.docs()) {
                        byId.put(e.id(), e);
                    }
                    rawEntries = new ArrayList<>(byId.values());
                } else {
                    rawEntries = primary.docs();
                }
            }

            if (maxScanDocs > 0 && rawEntries.size() > maxScanDocs) {
                throw new DynamoDbBridgeException.ValidationException(
                        "Query residual scan exceeded BRIDGE_MAX_RESIDUAL_SCAN_DOCS ("
                                + maxScanDocs + "); add a partition key or selective indexed predicate.",
                        WasmKernelException.ORIGIN_BRIDGE_SEMANTIC_STRICT);
            }

            List<DocumentEntry> entries = rawEntries;
            if (!isScan && keyConditionExpression != null && !keyConditionExpression.isEmpty()) {
                entries = filterEntriesByExpr(
                        entries, keyConditionExpression, expressionAttributeNames, wireValues, maxScanDocs);
            }

            String skName = sortKeyNameForSchema(resolvedSchema, indexName);
            if (!isScan && (skFallback || supX != null)) {
                entries = new ArrayList<>(entries);
                entries.sort((a, b) -> {
                    int cmp = 0;
                    if (skName != null) {
                        Map<String, DynamoAttributeValue> ia = DynamoDbCodec.documentFieldsToItem(a.fields());
                        Map<String, DynamoAttributeValue> ib = DynamoDbCodec.documentFieldsToItem(b.fields());
                        if (ia.containsKey(skName) && ib.containsKey(skName)) {
                            cmp = compareScalarAv(ia.get(skName), ib.get(skName));
                        }
                    }
                    if (cmp == 0) {
                        cmp = a.id().compareTo(b.id());
                    }
                    return scanForward ? cmp : -cmp;
                });
                if (exclusiveStartKey != null && !exclusiveStartKey.isEmpty()) {
                    int startIdx = -1;
                    for (int i = 0; i < entries.size(); i++) {
                        Map<String, DynamoAttributeValue> it = DynamoDbCodec.documentFieldsToItem(entries.get(i).fields());
                        if (itemMatchesKey(it, exclusiveStartKey)) {
                            startIdx = i + 1;
                            break;
                        }
                    }
                    if (startIdx >= 0) {
                        entries = new ArrayList<>(entries.subList(startIdx, entries.size()));
                    } else if (supX != null && skName != null && exclusiveStartKey.containsKey(skName)) {
                        DynamoAttributeValue eskSk = exclusiveStartKey.get(skName);
                        String cursorId = cursorDocIdForSchema(exclusiveStartKey, resolvedSchema, indexName);
                        List<DocumentEntry> filtered = new ArrayList<>(entries.size());
                        for (DocumentEntry e : entries) {
                            Map<String, DynamoAttributeValue> it = DynamoDbCodec.documentFieldsToItem(e.fields());
                            if (it.containsKey(skName)) {
                                int cmp = compareScalarAv(it.get(skName), eskSk);
                                boolean drop = scanForward
                                        ? (cmp < 0 || (cmp == 0 && e.id().compareTo(cursorId) <= 0))
                                        : (cmp > 0 || (cmp == 0 && e.id().compareTo(cursorId) >= 0));
                                if (drop) {
                                    continue;
                                }
                            }
                            filtered.add(e);
                        }
                        entries = filtered;
                    }
                }
            }

            // Pre-filter Limit window (matches AWS DynamoDB & Stage 1 handler_query.go).
            boolean hasMore = false;
            List<DocumentEntry> windowEntries = entries;
            if (limit != null) {
                if (entries.size() > limit) {
                    hasMore = true;
                    windowEntries = new ArrayList<>(entries.subList(0, limit));
                } else if (entries.size() == limit && rangeHasMore) {
                    hasMore = true;
                }
            }

            int scannedCount = windowEntries.size();
            List<DocumentEntry> matchedEntries = windowEntries;
            if (filterExpression != null && !filterExpression.isEmpty()) {
                matchedEntries = filterEntriesByExpr(
                        windowEntries, filterExpression, expressionAttributeNames, wireValues, maxScanDocs);
            }

            boolean isCount = select != null && "COUNT".equalsIgnoreCase(select);
            List<Map<String, DynamoAttributeValue>> outItems = new ArrayList<>(isCount ? 0 : matchedEntries.size());
            if (!isCount) {
                for (DocumentEntry e : matchedEntries) {
                    Map<String, DynamoAttributeValue> item = DynamoDbCodec.documentFieldsToItem(e.fields());
                    if (projectionExpression != null && !projectionExpression.isEmpty()) {
                        item = applySimpleProjection(item, projectionExpression, expressionAttributeNames);
                    }
                    outItems.add(item);
                }
            }

            Map<String, DynamoAttributeValue> lek = null;
            if (hasMore && !windowEntries.isEmpty()) {
                Map<String, DynamoAttributeValue> lastItem =
                        DynamoDbCodec.documentFieldsToItem(windowEntries.get(windowEntries.size() - 1).fields());
                Map<String, DynamoAttributeValue> candidateLek = extractKeyForSchema(lastItem, resolvedSchema, indexName);
                if (!candidateLek.isEmpty()) {
                    lek = candidateLek;
                }
            }
            return new QueryResult(outItems, matchedEntries.size(), scannedCount, lek);
        } catch (WasmKernelException ex) {
            throw mapKernelException(ex);
        }
    }

    @SuppressWarnings("unchecked")
    private List<DocumentEntry> filterEntriesByExpr(
            List<DocumentEntry> entries,
            String expr,
            Map<String, String> names,
            Map<String, Object> wireValues,
            int maxScanDocs) throws WasmKernelException {
        if (entries.isEmpty()) {
            return entries;
        }
        Map<String, String> subNames = subsetNames(expr, names);
        Map<String, Object> subValues = subsetValues(expr, wireValues);
        Map<String, Object> compileReq = new LinkedHashMap<>();
        compileReq.put("dialect", "ddb-expr");
        compileReq.put("query", expr);
        compileReq.put("schemaMode", schemaMode().wireValue());
        compileReq.put("maxScanDocs", (long) maxScanDocs);
        if (!subNames.isEmpty()) {
            compileReq.put("names", subNames);
        }
        if (!subValues.isEmpty()) {
            compileReq.put("values", subValues);
        }
        BatchCodec.CompileResult plan = WasmKernelClient.shared().compileQuery(compileReq);

        List<Map<String, Object>> docs = new ArrayList<>(entries.size());
        for (DocumentEntry e : entries) {
            docs.add(e.fields());
        }
        Map<String, Object> evalReq = new LinkedHashMap<>();
        evalReq.put("query", expr);
        evalReq.put("schemaMode", schemaMode().wireValue());
        evalReq.put("wireItems", false);
        if (!subNames.isEmpty()) {
            evalReq.put("names", subNames);
        }
        if (!subValues.isEmpty()) {
            evalReq.put("values", subValues);
        }
        List<Object> matched = WasmKernelClient.shared().evalProjectedResidualScan(
                "ddb-expr",
                evalReq,
                plan,
                docs,
                DynamoDbBridgeClient::normalizeFirestoreMap,
                maxScanDocs);
        List<DocumentEntry> out = new ArrayList<>(matched.size());
        int cursor = 0;
        for (Object row : matched) {
            if (row instanceof Map<?, ?> m) {
                Map<String, Object> fields = (Map<String, Object>) m;
                String id = tryDocIdForFields(fields).orElse("~" + cursor);
                out.add(new DocumentEntry(id, fields));
                cursor++;
            }
        }
        return out;
    }

    @SuppressWarnings("unchecked")
    public List<Map<String, DynamoAttributeValue>> queryItems(
            String tableName,
            String keyConditionExpression,
            String filterExpression,
            Map<String, String> expressionAttributeNames,
            Map<String, DynamoAttributeValue> expressionAttributeValues,
            Map<String, Object> tableSchema,
            String indexName,
            List<Map<String, Object>> candidateDocs) {
        return withRequestReason("Query", tableName, () -> executePagedQueryOrScan(
                tableName,
                keyConditionExpression,
                filterExpression,
                null,
                expressionAttributeNames,
                expressionAttributeValues,
                tableSchema,
                indexName,
                null,
                null,
                true,
                null,
                candidateDocs,
                false).items());
    }

    @SuppressWarnings("unchecked")
    public List<Map<String, DynamoAttributeValue>> executePartiQL(
            String statement,
            List<DynamoAttributeValue> parameters,
            Map<String, Object> tableSchema,
            List<Map<String, Object>> candidateDocs) {
        return withRequestReason("ExecuteStatement", "<partiql>", () -> {
            List<Map<String, Object>> wireParams = new ArrayList<>();
            if (parameters != null) {
                for (DynamoAttributeValue av : parameters) {
                    wireParams.add(av.toWireMap());
                }
            }
            try {
                Map<String, Object> resolvedSchema = (tableSchema != null && !tableSchema.isEmpty())
                        ? tableSchema
                        : tableSchemas.get(extractPartiqlTableName(statement));
                Map<String, Object> compileReq = new LinkedHashMap<>();
                compileReq.put("dialect", "ddb-partiql");
                compileReq.put("query", statement == null ? "" : statement);
                compileReq.put("schemaMode", schemaMode().wireValue());
                compileReq.put("maxScanDocs", (long) WasmKernelClient.resolveMaxResidualScanDocs());
                if (!wireParams.isEmpty()) {
                    compileReq.put("params", wireParams);
                }
                if (resolvedSchema != null && !resolvedSchema.isEmpty()) {
                    compileReq.put("tableSchema", resolvedSchema);
                }
                BatchCodec.CompileResult plan = WasmKernelClient.shared().compileQuery(compileReq);

                String baseTableName = null;
                if (resolvedSchema != null && resolvedSchema.get("name") != null) {
                    String schemaName = String.valueOf(resolvedSchema.get("name"));
                    if (!schemaName.isEmpty()) {
                        baseTableName = schemaName;
                    }
                }
                if (baseTableName == null || baseTableName.isEmpty()) {
                    String planCollection = plan.pushdownPlan().query().collection();
                    if (planCollection != null && !planCollection.isEmpty()) {
                        baseTableName = planCollection;
                    }
                }
                if (baseTableName == null || baseTableName.isEmpty()) {
                    baseTableName = extractPartiqlTableName(statement);
                }
                int maxScanDocs = WasmKernelClient.resolveMaxResidualScanDocs();
                List<Map<String, Object>> docs;
                if (candidateDocs != null) {
                    docs = candidateDocs;
                } else if (baseTableName != null && !baseTableName.isEmpty()) {
                    int capRead = maxScanDocs > 0 ? maxScanDocs + 1 : 0;
                    BatchCodec.KeyRange emptyKr = new BatchCodec.KeyRange(
                            baseTableName, "", "", "", "", "", "", 0, false);
                    ScanRangeResult sr = backend.scanRange(baseTableName, emptyKr, capRead);
                    docs = new ArrayList<>(sr.docs().size());
                    for (DocumentEntry e : sr.docs()) {
                        docs.add(e.fields());
                    }
                } else {
                    docs = List.of();
                }

                Map<String, Object> evalReq = new LinkedHashMap<>();
                evalReq.put("query", statement == null ? "" : statement);
                evalReq.put("schemaMode", schemaMode().wireValue());
                evalReq.put("wireItems", false);
                if (!wireParams.isEmpty()) {
                    evalReq.put("params", wireParams);
                }
                List<Object> matched = WasmKernelClient.shared().evalProjectedResidualScan(
                        "ddb-partiql",
                        evalReq,
                        plan,
                        docs,
                        DynamoDbBridgeClient::normalizeFirestoreMap,
                        -1);
                List<Map<String, DynamoAttributeValue>> out = new ArrayList<>(matched.size());
                for (Object row : matched) {
                    if (row instanceof Map<?, ?> m) {
                        out.add(DynamoDbCodec.documentFieldsToItem((Map<String, Object>) m));
                    }
                }
                return out;
            } catch (WasmKernelException ex) {
                throw mapKernelException(ex);
            }
        });
    }

    private void compileCondition(
            String conditionExpression,
            Map<String, String> expressionAttributeNames,
            Map<String, Object> wireValues) {
        try {
            Map<String, Object> compileReq = new LinkedHashMap<>();
            compileReq.put("dialect", "ddb-expr");
            compileReq.put("query", conditionExpression);
            if (expressionAttributeNames != null && !expressionAttributeNames.isEmpty()) {
                compileReq.put("names", expressionAttributeNames);
            }
            if (wireValues != null && !wireValues.isEmpty()) {
                compileReq.put("values", wireValues);
            }
            WasmKernelClient.shared().compileQuery(compileReq);
        } catch (WasmKernelException ex) {
            throw mapKernelException(ex);
        }
    }

    private boolean evaluateCondition(
            String conditionExpression,
            Map<String, String> expressionAttributeNames,
            Map<String, DynamoAttributeValue> expressionAttributeValues,
            Map<String, Object> existingFields) {
        return evaluateConditionWire(
                conditionExpression,
                expressionAttributeNames,
                toWireValueMap(expressionAttributeValues),
                existingFields);
    }

    private boolean evaluateConditionWire(
            String conditionExpression,
            Map<String, String> expressionAttributeNames,
            Map<String, Object> wireValues,
            Map<String, Object> existingFields) {
        try {
            compileCondition(conditionExpression, expressionAttributeNames, wireValues);

            Map<String, Object> doc = existingFields == null
                    ? Map.of()
                    : normalizeFirestoreMap(existingFields);
            Map<String, Object> evalReq = new LinkedHashMap<>();
            evalReq.put("dialect", "ddb-expr");
            evalReq.put("query", conditionExpression);
            evalReq.put("schemaMode", schemaMode().wireValue());
            evalReq.put("wireItems", false);
            if (expressionAttributeNames != null && !expressionAttributeNames.isEmpty()) {
                evalReq.put("names", expressionAttributeNames);
            }
            if (wireValues != null && !wireValues.isEmpty()) {
                evalReq.put("values", wireValues);
            }
            evalReq.put("docs", BatchCodec.encodeBatch(List.of(doc)));
            WasmKernelClient.ResidualBatchResult res = WasmKernelClient.shared().evalResidualBatch(evalReq);
            return res.matchedIndices().length > 0;
        } catch (WasmKernelException ex) {
            throw mapKernelException(ex);
        }
    }

    private static final Pattern PARTIQL_FROM_PATTERN =
            Pattern.compile("\\bFROM\\s+(?:\"([^\"]+)\"|([A-Za-z_][A-Za-z0-9_-]*))", Pattern.CASE_INSENSITIVE);

    private static String extractPartiqlTableName(String statement) {
        if (statement == null || statement.isBlank()) {
            return "";
        }
        Matcher matcher = PARTIQL_FROM_PATTERN.matcher(statement);
        if (!matcher.find()) {
            return "";
        }
        String quoted = matcher.group(1);
        if (quoted != null) {
            return quoted;
        }
        String unquoted = matcher.group(2);
        return unquoted != null ? unquoted : "";
    }

    private static Map<String, Object> toWireValueMap(Map<String, DynamoAttributeValue> values) {
        if (values == null || values.isEmpty()) {
            return Map.of();
        }
        Map<String, Object> out = new LinkedHashMap<>(values.size());
        values.forEach((k, v) -> {
            if (v != null) {
                out.put(k, v.toWireMap());
            }
        });
        return out;
    }

    private static Map<String, Object> normalizeFirestoreMap(Map<String, Object> raw) {
        if (raw == null || raw.isEmpty()) {
            return Map.of();
        }
        Map<String, Object> out = new LinkedHashMap<>(raw.size());
        for (Map.Entry<String, Object> e : raw.entrySet()) {
            out.put(e.getKey(), normalizeFirestoreValue(e.getValue()));
        }
        return out;
    }

    private static Object normalizeFirestoreValue(Object v) {
        if (v instanceof Blob blob) {
            return blob.toBytes();
        }
        if (v instanceof List<?> list) {
            List<Object> out = new ArrayList<>(list.size());
            for (Object item : list) {
                out.add(normalizeFirestoreValue(item));
            }
            return out;
        }
        if (v instanceof Map<?, ?> m) {
            Map<String, Object> out = new LinkedHashMap<>(m.size());
            m.forEach((k, val) -> out.put(String.valueOf(k), normalizeFirestoreValue(val)));
            return out;
        }
        return v;
    }

    private static DynamoDbBridgeException mapKernelException(WasmKernelException ex) {
        if ("ConditionalCheckFailedException".equals(ex.code()) || ex.httpStatus() == 412) {
            return new DynamoDbBridgeException.ConditionalCheckFailedException(
                    ex.getMessage(), null, ex.errorOrigin());
        }
        if (ex.httpStatus() == 400) {
            return new DynamoDbBridgeException.ValidationException(ex.getMessage(), ex.errorOrigin());
        }
        return new DynamoDbBridgeException(ex.code(), ex.getMessage(), ex.httpStatus(), ex.errorOrigin());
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
        if (item.containsKey("pk")) {
            Map<String, DynamoAttributeValue> k = new LinkedHashMap<>();
            k.put("pk", item.get("pk"));
            if (item.containsKey("sk")) {
                k.put("sk", item.get("sk"));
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
        if (key.containsKey("pk")) {
            String pk = encodeKeyAv(key.get("pk"), false);
            return key.containsKey("sk") ? pk + "#~#" + encodeKeyAv(key.get("sk"), true) : pk;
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

    private static String nonNull(String s) {
        return s == null ? "" : s;
    }

    private static int computeFetchLimit(Integer limit, int maxScanDocs) {
        if (limit != null && limit > 0) {
            if (maxScanDocs > 0 && limit > maxScanDocs) {
                return maxScanDocs + 1;
            }
            return limit + 1;
        }
        return maxScanDocs > 0 ? maxScanDocs + 1 : 0;
    }

    private static boolean matchesKeyRange(String docId, BatchCodec.KeyRange kr) {
        if (kr == null) {
            return true;
        }
        if (kr.prefixId() != null && !kr.prefixId().isEmpty() && !docId.startsWith(kr.prefixId())) {
            return false;
        }
        if (kr.startAt() != null && !kr.startAt().isEmpty() && docId.compareTo(kr.startAt()) < 0) {
            return false;
        }
        if (kr.afterId() != null && !kr.afterId().isEmpty() && docId.compareTo(kr.afterId()) <= 0) {
            return false;
        }
        if (kr.endAt() != null && !kr.endAt().isEmpty() && docId.compareTo(kr.endAt()) > 0) {
            return false;
        }
        if (kr.endBefore() != null && !kr.endBefore().isEmpty() && docId.compareTo(kr.endBefore()) >= 0) {
            return false;
        }
        if (kr.startAfter() != null && !kr.startAfter().isEmpty()) {
            if (kr.descending() && docId.compareTo(kr.startAfter()) >= 0) {
                return false;
            }
            if (!kr.descending() && docId.compareTo(kr.startAfter()) <= 0) {
                return false;
            }
        }
        return true;
    }

    private static String inferAvKeyType(DynamoAttributeValue av) {
        if (av == null) {
            return "S";
        }
        return switch (av.type()) {
            case N -> "N";
            case B -> "B";
            default -> "S";
        };
    }

    private Map<String, Object> resolveExplicitOrRegisteredSchema(
            String tableName, Map<String, Object> explicitSchema) {
        if (explicitSchema != null && !explicitSchema.isEmpty()) {
            return explicitSchema;
        }
        if (tableName != null && !tableName.isEmpty()) {
            Map<String, Object> registered = tableSchemas.get(tableName);
            if (registered != null && !registered.isEmpty()) {
                return registered;
            }
        }
        return null;
    }

    private static Map<String, Object> copySchemaMap(String tableName, Map<String, Object> schema) {
        Map<String, Object> copy = new LinkedHashMap<>(schema);
        copy.putIfAbsent("name", tableName);
        return Collections.unmodifiableMap(copy);
    }

    private static String validateReturnValues(String returnValues) {
        if (returnValues == null || returnValues.isBlank()) {
            return "NONE";
        }
        String upper = returnValues.trim().toUpperCase(Locale.ROOT);
        return switch (upper) {
            case "NONE", "ALL_OLD", "UPDATED_OLD", "ALL_NEW", "UPDATED_NEW" -> upper;
            default -> throw new DynamoDbBridgeException.ValidationException(
                    "Invalid ReturnValues: " + returnValues);
        };
    }

    private static void validateNoKeyMutation(
            DynamoDbUpdateExpression.UpdatePlan plan,
            Map<String, Object> schema,
            Map<String, DynamoAttributeValue> key) {
        String pkName = null;
        String skName = null;
        if (schema != null) {
            if (schema.get("pk") instanceof Map<?, ?> pkSpec && pkSpec.get("name") != null) {
                pkName = String.valueOf(pkSpec.get("name"));
            }
            if (schema.get("sk") instanceof Map<?, ?> skSpec && skSpec.get("name") != null) {
                skName = String.valueOf(skSpec.get("name"));
            }
        }
        final String resolvedPk = pkName;
        final String resolvedSk = skName;
        for (DynamoDbUpdateExpression.SetAction sa : plan.sets()) {
            rejectKeyPath(sa.path(), resolvedPk, resolvedSk, key);
        }
        for (List<DynamoDbUpdateExpression.PathSeg> rp : plan.removes()) {
            rejectKeyPath(rp, resolvedPk, resolvedSk, key);
        }
        for (DynamoDbUpdateExpression.AddDeleteAction aa : plan.adds()) {
            rejectKeyPath(aa.path(), resolvedPk, resolvedSk, key);
        }
        for (DynamoDbUpdateExpression.AddDeleteAction da : plan.deletes()) {
            rejectKeyPath(da.path(), resolvedPk, resolvedSk, key);
        }
    }

    private static void rejectKeyPath(
            List<DynamoDbUpdateExpression.PathSeg> path,
            String pkName,
            String skName,
            Map<String, DynamoAttributeValue> key) {
        if (path == null || path.isEmpty() || path.get(0).isIndex()) {
            return;
        }
        String top = path.get(0).attr();
        boolean isKey = pkName != null
                ? (top.equals(pkName) || top.equals(skName))
                : key.containsKey(top);
        if (isKey) {
            throw new DynamoDbBridgeException.ValidationException(
                    "Cannot update primary key attribute: " + top);
        }
    }

    private static Map<String, DynamoAttributeValue> selectUpdateReturnAttributes(
            String rv,
            Map<String, DynamoAttributeValue> oldItem,
            Map<String, DynamoAttributeValue> newItem,
            Set<String> updatedTopAttrs) {
        return switch (rv) {
            case "ALL_OLD" -> oldItem == null ? null : new LinkedHashMap<>(oldItem);
            case "ALL_NEW" -> new LinkedHashMap<>(newItem);
            case "UPDATED_OLD" -> subsetUpdatedAttrs(oldItem, updatedTopAttrs);
            case "UPDATED_NEW" -> subsetUpdatedAttrs(newItem, updatedTopAttrs);
            default -> null;
        };
    }

    private static Map<String, DynamoAttributeValue> subsetUpdatedAttrs(
            Map<String, DynamoAttributeValue> src, Set<String> updatedTopAttrs) {
        if (src == null || src.isEmpty() || updatedTopAttrs == null || updatedTopAttrs.isEmpty()) {
            return null;
        }
        Map<String, DynamoAttributeValue> sub = new LinkedHashMap<>();
        for (String attr : updatedTopAttrs) {
            DynamoAttributeValue v = src.get(attr);
            if (v != null) {
                sub.put(attr, v);
            }
        }
        return sub.isEmpty() ? null : sub;
    }

    private static String docIdForItemOrKey(
            Map<String, DynamoAttributeValue> itemOrKey,
            Map<String, Object> schema,
            boolean isFullItem) {
        if (schema != null) {
            return docIdForKeyWithSchema(extractKeyForSchema(itemOrKey, schema, null), schema);
        }
        return docIdForKey(isFullItem ? extractKey(itemOrKey) : itemOrKey);
    }

    private static boolean hasIndexes(Map<String, Object> schema) {
        if (schema == null || schema.isEmpty()) {
            return false;
        }
        if (schema.get("gsis") instanceof Map<?, ?> gsis && !gsis.isEmpty()) {
            return true;
        }
        return schema.get("lsis") instanceof Map<?, ?> lsis && !lsis.isEmpty();
    }

    private static List<Map.Entry<String, Map<?, ?>>> allTableIndexes(Map<String, Object> schema) {
        if (schema == null) {
            return List.of();
        }
        Map<String, Map<?, ?>> byName = new TreeMap<>();
        for (String section : new String[]{"gsis", "lsis"}) {
            if (schema.get(section) instanceof Map<?, ?> idxMap) {
                for (Map.Entry<?, ?> e : idxMap.entrySet()) {
                    if (e.getValue() instanceof Map<?, ?> spec) {
                        Object rawName = spec.get("name");
                        String name = rawName != null && !String.valueOf(rawName).isEmpty()
                                ? String.valueOf(rawName)
                                : String.valueOf(e.getKey());
                        byName.put(name, spec);
                    }
                }
            }
        }
        return new ArrayList<>(byName.entrySet());
    }

    private static Map<?, ?> lookupIndexSpec(Map<String, Object> schema, String indexName) {
        if (schema == null || indexName == null || indexName.isEmpty()) {
            return null;
        }
        if (schema.get("gsis") instanceof Map<?, ?> gsis && gsis.get(indexName) instanceof Map<?, ?> spec) {
            return spec;
        }
        if (schema.get("lsis") instanceof Map<?, ?> lsis && lsis.get(indexName) instanceof Map<?, ?> spec) {
            return spec;
        }
        return null;
    }

    private static boolean avMatchesKeyType(DynamoAttributeValue av, String keyType) {
        if (av == null) {
            return false;
        }
        return switch (keyType) {
            case "S" -> av.type() == DynamoAttributeValue.Type.S;
            case "N" -> av.type() == DynamoAttributeValue.Type.N;
            case "B" -> av.type() == DynamoAttributeValue.Type.B;
            default -> false;
        };
    }

    private static String computeIndexDocId(
            Map<?, ?> idxSpec,
            Map<String, DynamoAttributeValue> item,
            String baseDocId) {
        if (idxSpec == null || item == null) {
            return null;
        }
        if (!(idxSpec.get("pk") instanceof Map<?, ?> pkSpec) || pkSpec.get("name") == null) {
            return null;
        }
        String pkName = String.valueOf(pkSpec.get("name"));
        String pkType = pkSpec.get("type") != null ? String.valueOf(pkSpec.get("type")) : "S";
        DynamoAttributeValue pkAv = item.get(pkName);
        if (!avMatchesKeyType(pkAv, pkType)) {
            return null;
        }
        String encPk = encodeKeyAv(pkAv, false);
        if (idxSpec.get("sk") instanceof Map<?, ?> skSpec && skSpec.get("name") != null) {
            String skName = String.valueOf(skSpec.get("name"));
            String skType = skSpec.get("type") != null ? String.valueOf(skSpec.get("type")) : "S";
            DynamoAttributeValue skAv = item.get(skName);
            if (!avMatchesKeyType(skAv, skType)) {
                return null;
            }
            String encSk = encodeKeyAv(skAv, true);
            return encPk + INDEX_DOC_DELIM + encSk + INDEX_DOC_DELIM + baseDocId;
        }
        return encPk + INDEX_DOC_DELIM + baseDocId;
    }

    private static String indexDocIdForKey(
            Map<String, Object> schema,
            String indexName,
            Map<String, DynamoAttributeValue> key) {
        Map<?, ?> idxSpec = lookupIndexSpec(schema, indexName);
        if (idxSpec == null) {
            return null;
        }
        String baseDocId = docIdForKeyWithSchema(key, schema);
        return computeIndexDocId(idxSpec, key, baseDocId);
    }

    private static String cursorDocIdForSchema(
            Map<String, DynamoAttributeValue> exclusiveStartKey,
            Map<String, Object> schema,
            String indexName) {
        if (indexName != null && !indexName.isEmpty() && schema != null) {
            String idxCursor = indexDocIdForKey(schema, indexName, exclusiveStartKey);
            if (idxCursor != null) {
                return idxCursor;
            }
        }
        return docIdForKeyWithSchema(exclusiveStartKey, schema);
    }

    private static Map<String, DynamoAttributeValue> projectIndexItem(
            Map<String, Object> schema,
            Map<?, ?> idxSpec,
            Map<String, DynamoAttributeValue> item) {
        if (item == null) {
            return null;
        }
        Object rawProj = idxSpec.get("projectionType");
        String projType = rawProj == null ? "ALL" : String.valueOf(rawProj).trim().toUpperCase(Locale.ROOT);
        if (projType.isEmpty() || "ALL".equals(projType)) {
            return item;
        }
        Map<String, DynamoAttributeValue> out = new LinkedHashMap<>();
        copyKeyAttr(item, out, schema.get("pk"));
        copyKeyAttr(item, out, schema.get("sk"));
        copyKeyAttr(item, out, idxSpec.get("pk"));
        copyKeyAttr(item, out, idxSpec.get("sk"));
        if ("INCLUDE".equals(projType) && idxSpec.get("nonKeyAttributes") instanceof List<?> nonKeys) {
            for (Object attrObj : nonKeys) {
                if (attrObj != null) {
                    String attr = String.valueOf(attrObj);
                    DynamoAttributeValue val = item.get(attr);
                    if (val != null) {
                        out.put(attr, val);
                    }
                }
            }
        }
        return out;
    }

    private static void copyKeyAttr(
            Map<String, DynamoAttributeValue> src,
            Map<String, DynamoAttributeValue> dst,
            Object keySpecObj) {
        if (keySpecObj instanceof Map<?, ?> keySpec && keySpec.get("name") != null) {
            String name = String.valueOf(keySpec.get("name"));
            if (!name.isEmpty()) {
                DynamoAttributeValue val = src.get(name);
                if (val != null) {
                    dst.put(name, val);
                }
            }
        }
    }

    private void syncIndexesInTx(
            TxContext tx,
            Map<String, Object> schema,
            String tableName,
            String baseDocId,
            Map<String, DynamoAttributeValue> oldItem,
            Map<String, DynamoAttributeValue> newItem) {
        for (Map.Entry<String, Map<?, ?>> entry : allTableIndexes(schema)) {
            String idxName = entry.getKey();
            Map<?, ?> idxSpec = entry.getValue();
            String coll = "__idx__" + tableName + "__" + idxName;
            String oldIdxId = computeIndexDocId(idxSpec, oldItem, baseDocId);
            String newIdxId = computeIndexDocId(idxSpec, newItem, baseDocId);
            if (oldIdxId != null && !oldIdxId.equals(newIdxId)) {
                tx.delete(coll, oldIdxId);
            }
            if (newIdxId != null) {
                Map<String, DynamoAttributeValue> projItem = projectIndexItem(schema, idxSpec, newItem);
                Map<String, Object> projFields =
                        DynamoDbCodec.itemToDocumentFields(projItem, schemaMode(), strictItemLimit);
                tx.set(coll, newIdxId, projFields);
            }
        }
    }

    private static Map<String, Object> resolveTableSchema(
            String tableName,
            Map<String, Object> tableSchema,
            String keyConditionExpression,
            Map<String, DynamoAttributeValue> exclusiveStartKey) {
        if (tableSchema != null && !tableSchema.isEmpty()) {
            return tableSchema;
        }
        if ((keyConditionExpression == null || keyConditionExpression.isEmpty())
                && (exclusiveStartKey == null || exclusiveStartKey.isEmpty())) {
            return null;
        }
        Map<String, Object> schema = new LinkedHashMap<>();
        schema.put("name", nonNull(tableName));
        if (exclusiveStartKey != null && !exclusiveStartKey.isEmpty()) {
            if (exclusiveStartKey.containsKey("PK")) {
                schema.put("pk", Map.of("name", "PK", "type", inferAvKeyType(exclusiveStartKey.get("PK"))));
                if (exclusiveStartKey.containsKey("SK")) {
                    schema.put("sk", Map.of("name", "SK", "type", inferAvKeyType(exclusiveStartKey.get("SK"))));
                }
                return schema;
            }
            if (exclusiveStartKey.containsKey("pk")) {
                schema.put("pk", Map.of("name", "pk", "type", inferAvKeyType(exclusiveStartKey.get("pk"))));
                if (exclusiveStartKey.containsKey("sk")) {
                    schema.put("sk", Map.of("name", "sk", "type", inferAvKeyType(exclusiveStartKey.get("sk"))));
                }
                return schema;
            }
            List<String> keys = exclusiveStartKey.keySet().stream().sorted().toList();
            schema.put("pk", Map.of("name", keys.get(0), "type", inferAvKeyType(exclusiveStartKey.get(keys.get(0)))));
            if (keys.size() > 1) {
                schema.put("sk", Map.of("name", keys.get(1), "type", inferAvKeyType(exclusiveStartKey.get(keys.get(1)))));
            }
            return schema;
        }
        if (keyConditionExpression != null
                && keyConditionExpression.matches("(?s).*\\bpk\\b.*")
                && !keyConditionExpression.matches("(?s).*\\bPK\\b.*")) {
            schema.put("pk", Map.of("name", "pk", "type", "S"));
            schema.put("sk", Map.of("name", "sk", "type", "S"));
            return schema;
        }
        schema.put("pk", Map.of("name", "PK", "type", "S"));
        schema.put("sk", Map.of("name", "SK", "type", "S"));
        return schema;
    }

    @SuppressWarnings("unchecked")
    private static String docIdForKeyWithSchema(
            Map<String, DynamoAttributeValue> key,
            Map<String, Object> schema) {
        if (schema != null && schema.get("pk") instanceof Map<?, ?> pkSpec && pkSpec.get("name") != null) {
            String pkName = String.valueOf(pkSpec.get("name"));
            if (key.containsKey(pkName)) {
                String pk = encodeKeyAv(key.get(pkName), false);
                if (schema.get("sk") instanceof Map<?, ?> skSpec && skSpec.get("name") != null) {
                    String skName = String.valueOf(skSpec.get("name"));
                    if (key.containsKey(skName)) {
                        return pk + "#~#" + encodeKeyAv(key.get(skName), true);
                    }
                }
                return pk;
            }
        }
        return docIdForKey(key);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, DynamoAttributeValue> extractKeyForSchema(
            Map<String, DynamoAttributeValue> item,
            Map<String, Object> schema,
            String indexName) {
        Map<String, DynamoAttributeValue> key = new LinkedHashMap<>();
        if (schema != null) {
            if (schema.get("pk") instanceof Map<?, ?> pkSpec && pkSpec.get("name") != null) {
                String pkName = String.valueOf(pkSpec.get("name"));
                if (item.containsKey(pkName)) {
                    key.put(pkName, item.get(pkName));
                }
            }
            if (schema.get("sk") instanceof Map<?, ?> skSpec && skSpec.get("name") != null) {
                String skName = String.valueOf(skSpec.get("name"));
                if (item.containsKey(skName)) {
                    key.put(skName, item.get(skName));
                }
            }
            if (indexName != null && !indexName.isEmpty()) {
                Object idxObj = null;
                if (schema.get("gsis") instanceof Map<?, ?> gsis) {
                    idxObj = gsis.get(indexName);
                }
                if (idxObj == null && schema.get("lsis") instanceof Map<?, ?> lsis) {
                    idxObj = lsis.get(indexName);
                }
                if (idxObj instanceof Map<?, ?> idxSpec) {
                    if (idxSpec.get("pk") instanceof Map<?, ?> ipk && ipk.get("name") != null) {
                        String n = String.valueOf(ipk.get("name"));
                        if (item.containsKey(n)) {
                            key.put(n, item.get(n));
                        }
                    }
                    if (idxSpec.get("sk") instanceof Map<?, ?> isk && isk.get("name") != null) {
                        String n = String.valueOf(isk.get("name"));
                        if (item.containsKey(n)) {
                            key.put(n, item.get(n));
                        }
                    }
                }
            }
            if (!key.isEmpty()) {
                return key;
            }
        }
        if (item.containsKey("PK")) {
            key.put("PK", item.get("PK"));
            if (item.containsKey("SK")) {
                key.put("SK", item.get("SK"));
            }
            return key;
        }
        if (item.containsKey("pk")) {
            key.put("pk", item.get("pk"));
            if (item.containsKey("sk")) {
                key.put("sk", item.get("sk"));
            }
            return key;
        }
        return key;
    }

    private static String sortKeyNameForSchema(Map<String, Object> schema, String indexName) {
        if (schema == null) {
            return null;
        }
        if (indexName != null && !indexName.isEmpty()) {
            Object idxObj = null;
            if (schema.get("gsis") instanceof Map<?, ?> gsis) {
                idxObj = gsis.get(indexName);
            }
            if (idxObj == null && schema.get("lsis") instanceof Map<?, ?> lsis) {
                idxObj = lsis.get(indexName);
            }
            if (idxObj instanceof Map<?, ?> idxSpec && idxSpec.get("sk") instanceof Map<?, ?> isk && isk.get("name") != null) {
                return String.valueOf(isk.get("name"));
            }
            return null;
        }
        if (schema.get("sk") instanceof Map<?, ?> skSpec && skSpec.get("name") != null) {
            return String.valueOf(skSpec.get("name"));
        }
        return null;
    }

    private static int compareScalarAv(DynamoAttributeValue a, DynamoAttributeValue b) {
        if (a.type() == DynamoAttributeValue.Type.S && b.type() == DynamoAttributeValue.Type.S) {
            return a.s().compareTo(b.s());
        }
        if (a.type() == DynamoAttributeValue.Type.N && b.type() == DynamoAttributeValue.Type.N) {
            return new java.math.BigDecimal(a.n()).compareTo(new java.math.BigDecimal(b.n()));
        }
        if (a.type() == DynamoAttributeValue.Type.B && b.type() == DynamoAttributeValue.Type.B) {
            return java.util.Arrays.compareUnsigned(a.b(), b.b());
        }
        return 0;
    }

    private static boolean itemMatchesKey(
            Map<String, DynamoAttributeValue> item,
            Map<String, DynamoAttributeValue> key) {
        for (Map.Entry<String, DynamoAttributeValue> e : key.entrySet()) {
            DynamoAttributeValue got = item.get(e.getKey());
            if (got == null || !got.toWireMap().equals(e.getValue().toWireMap())) {
                return false;
            }
        }
        return true;
    }

    private static boolean isSupportedKeyAv(DynamoAttributeValue av) {
        return av != null && (av.type() == DynamoAttributeValue.Type.S
                || av.type() == DynamoAttributeValue.Type.N
                || av.type() == DynamoAttributeValue.Type.B);
    }

    private static Optional<String> tryDocIdForFields(Map<String, Object> fields) {
        Map<String, DynamoAttributeValue> item = DynamoDbCodec.documentFieldsToItem(fields);
        Map<String, DynamoAttributeValue> key = extractKey(item);
        if (key == null || key.isEmpty()) {
            return Optional.empty();
        }
        for (DynamoAttributeValue av : key.values()) {
            if (!isSupportedKeyAv(av)) {
                return Optional.empty();
            }
        }
        return Optional.of(docIdForKey(key));
    }

    private static boolean hasAliasToken(String expr, String token) {
        if (expr == null || token == null || token.isEmpty()) {
            return false;
        }
        String pattern = java.util.regex.Pattern.quote(token) + "(?![A-Za-z0-9_])";
        return java.util.regex.Pattern.compile(pattern).matcher(expr).find();
    }

    private static Map<String, String> subsetNames(String expr, Map<String, String> names) {
        if (names == null || names.isEmpty() || expr == null || expr.isEmpty()) {
            return Map.of();
        }
        Map<String, String> out = new LinkedHashMap<>();
        for (Map.Entry<String, String> e : names.entrySet()) {
            if (hasAliasToken(expr, e.getKey())) {
                out.put(e.getKey(), e.getValue());
            }
        }
        return out;
    }

    private static Map<String, Object> subsetValues(String expr, Map<String, Object> values) {
        if (values == null || values.isEmpty() || expr == null || expr.isEmpty()) {
            return Map.of();
        }
        Map<String, Object> out = new LinkedHashMap<>();
        for (Map.Entry<String, Object> e : values.entrySet()) {
            if (hasAliasToken(expr, e.getKey())) {
                out.put(e.getKey(), e.getValue());
            }
        }
        return out;
    }

    private static Map<String, DynamoAttributeValue> applySimpleProjection(
            Map<String, DynamoAttributeValue> item,
            String projection,
            Map<String, String> names) {
        String[] parts = projection.split(",");
        Map<String, DynamoAttributeValue> out = new LinkedHashMap<>();
        for (String raw : parts) {
            String part = raw.trim();
            if (part.isEmpty()) {
                continue;
            }
            String top = part.split("[.\\[]", 2)[0].trim();
            String resolved = (names != null && names.containsKey(top)) ? names.get(top) : top;
            if (resolved != null && item.containsKey(resolved)) {
                out.put(resolved, item.get(resolved));
            }
        }
        return out.isEmpty() && projection.isBlank() ? item : out;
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
        public ScanRangeResult scanRange(String collection, BatchCodec.KeyRange keyRange, int maxReadDocs) {
            try {
                CollectionReference col = fs.collection(collection);
                Query.Direction dir = (keyRange != null && keyRange.descending())
                        ? Query.Direction.DESCENDING
                        : Query.Direction.ASCENDING;
                Query q = col.orderBy(FieldPath.documentId(), dir);
                if (keyRange != null) {
                    if (keyRange.prefixId() != null && !keyRange.prefixId().isEmpty()) {
                        q = q.whereGreaterThanOrEqualTo(FieldPath.documentId(), col.document(keyRange.prefixId()))
                                .whereLessThan(FieldPath.documentId(), col.document(keyRange.prefixId() + "\uf8ff"));
                    }
                    if (keyRange.startAt() != null && !keyRange.startAt().isEmpty()) {
                        q = q.whereGreaterThanOrEqualTo(FieldPath.documentId(), col.document(keyRange.startAt()));
                    }
                    if (keyRange.afterId() != null && !keyRange.afterId().isEmpty()) {
                        q = q.whereGreaterThan(FieldPath.documentId(), col.document(keyRange.afterId()));
                    }
                    if (keyRange.endAt() != null && !keyRange.endAt().isEmpty()) {
                        q = q.whereLessThanOrEqualTo(FieldPath.documentId(), col.document(keyRange.endAt()));
                    }
                    if (keyRange.endBefore() != null && !keyRange.endBefore().isEmpty()) {
                        q = q.whereLessThan(FieldPath.documentId(), col.document(keyRange.endBefore()));
                    }
                    if (keyRange.startAfter() != null && !keyRange.startAfter().isEmpty()) {
                        if (keyRange.descending()) {
                            q = q.whereLessThan(FieldPath.documentId(), col.document(keyRange.startAfter()));
                        } else {
                            q = q.whereGreaterThan(FieldPath.documentId(), col.document(keyRange.startAfter()));
                        }
                    }
                }
                if (maxReadDocs > 0) {
                    q = q.limit(maxReadDocs);
                }
                var snaps = q.get().get().getDocuments();
                List<DocumentEntry> out = new ArrayList<>(snaps.size());
                for (var snap : snaps) {
                    out.add(new DocumentEntry(snap.getId(), snap.getData()));
                }
                return new ScanRangeResult(out, false);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(e);
            } catch (ExecutionException e) {
                throw new RuntimeException(e);
            }
        }

        @Override
        public List<Map<String, Object>> list(String collection) {
            try {
                var snaps = fs.collection(collection).get().get().getDocuments();
                List<Map<String, Object>> out = new ArrayList<>(snaps.size());
                for (var snap : snaps) {
                    out.add(snap.getData());
                }
                return out;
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
        public ServerStreamingCallable<ExecutePipelineRequest, ExecutePipelineResponse> executePipelineCallable() {
            return wrapServerStreaming(delegate.executePipelineCallable());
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
