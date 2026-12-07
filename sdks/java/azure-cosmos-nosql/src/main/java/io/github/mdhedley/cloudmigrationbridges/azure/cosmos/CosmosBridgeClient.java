package io.github.mdhedley.cloudmigrationbridges.azure.cosmos;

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
import com.google.cloud.Timestamp;
import com.google.cloud.firestore.DocumentReference;
import com.google.cloud.firestore.DocumentSnapshot;
import com.google.cloud.firestore.Firestore;
import com.google.cloud.firestore.FirestoreOptions;
import com.google.cloud.firestore.FirestoreRpcFactory;
import com.google.cloud.firestore.spi.v1.FirestoreRpc;
import com.google.cloud.firestore.spi.v1.GrpcFirestoreRpc;
import com.google.cloud.firestore.v1.FirestoreClient;
import com.google.cloud.firestore.v1.stub.FirestoreStubSettings;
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
import io.github.mdhedley.cloudmigrationbridges.core.wasm.BatchCodec;
import io.github.mdhedley.cloudmigrationbridges.core.wasm.WasmKernelClient;
import io.github.mdhedley.cloudmigrationbridges.core.wasm.WasmKernelException;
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
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Deque;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Callable;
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
 * Stage 2 CosmosBridgeClient wrapping Cloud Firestore with {@link #nativeClient()} escape hatch
 * and full Strategy C gRPC Context / Emulator-safe FirestoreOptions support.
 */
public final class CosmosBridgeClient extends BridgeClient<Firestore> implements AutoCloseable {
    static final Context.Key<String> REQUEST_REASON_CONTEXT_KEY =
            Context.key("gcp-bridges-cosmos-request-reason");
    static final Context.Key<AuditActor> AUDIT_ACTOR_CONTEXT_KEY =
            Context.key("gcp-bridges-cosmos-audit-actor");
    private static final Context.Key<ContextFrame> CONTEXT_FRAME_KEY =
            Context.key("gcp-bridges-cosmos-context-frame");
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

    public record StoredDoc(String id, Map<String, Object> fields, long updateTimeNs) {
        public StoredDoc(Map<String, Object> fields, long updateTimeNs) {
            this("", fields, updateTimeNs);
        }
    }

    public interface TxContext {
        StoredDoc get(String collection, String id);
        void set(String collection, String id, Map<String, Object> fields);
        void delete(String collection, String id);
    }

    public interface DocumentStoreBackend {
        StoredDoc get(String collection, String id);
        void set(String collection, String id, Map<String, Object> fields);
        void delete(String collection, String id);
        List<StoredDoc> list(String collection);

        default <T> T runInTransaction(Function<TxContext, T> fn) {
            List<Runnable> pending = new ArrayList<>();
            TxContext tx = new TxContext() {
                @Override
                public StoredDoc get(String collection, String id) {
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
                AuditHeaderOptions.builder().actor(actor).srcOp("cosmos.NativeFirestore").build());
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
    private final String overflowMode;
    private final boolean strictLimit;
    private final FirestoreOptions baseOptions;
    private final FirestoreRpc sharedDelegateRpc;
    private final boolean ownsFirestore;
    private final AtomicBoolean closed = new AtomicBoolean(false);

    private CosmosBridgeClient(
            Firestore firestore,
            String projectId,
            String databaseId,
            SchemaMode schemaMode,
            AuditActor boundActor,
            DocumentStoreBackend backend,
            String overflowMode,
            boolean strictLimit,
            FirestoreOptions baseOptions,
            FirestoreRpc sharedDelegateRpc,
            boolean ownsFirestore) {
        super(firestore, schemaMode, boundActor);
        this.projectId = projectId;
        this.databaseId = databaseId;
        this.backend = backend;
        this.overflowMode = overflowMode;
        this.strictLimit = strictLimit;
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
        private String overflowMode = "AUTO_CHUNK";
        private boolean strictLimit = true;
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

        public Builder overflowMode(String overflowMode) {
            this.overflowMode = Objects.requireNonNull(overflowMode);
            return this;
        }

        public Builder strictLimit(boolean strictLimit) {
            this.strictLimit = strictLimit;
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

        public CosmosBridgeClient build() {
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
            return new CosmosBridgeClient(
                    fs,
                    projectId,
                    databaseId,
                    schemaMode,
                    null,
                    store,
                    overflowMode,
                    strictLimit,
                    baseOpts,
                    sharedDelegate,
                    ownsFs);
        }

        private static FirestoreRpc createGrpcFirestoreRpc(FirestoreOptions opts) {
            try {
                FirestoreOptions rpcOpts = opts;
                if (opts.getHost() != null && opts.getHost().contains("localhost")) {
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
                // Preserve default behavior.
            }
        }
        if (preservedCredsProvider != null) {
            try {
                Credentials provided = preservedCredsProvider.getCredentials();
                if (provided instanceof FirestoreOptions.EmulatorCredentials) {
                    effectiveCredsProvider = FixedCredentialsProvider.create(new EmulatorSafeCredentials(provided));
                }
            } catch (IOException ignored) {
                // Preserve default behavior.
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

    @Override
    public Firestore nativeClient() {
        return super.nativeClient();
    }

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
    public CosmosBridgeClient forAuditActor(AuditActor actor) {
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
        return new CosmosBridgeClient(
                childFs,
                projectId,
                databaseId,
                schemaMode(),
                actor,
                childBackend,
                overflowMode,
                strictLimit,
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

    public DatabaseProxy getDatabase(String databaseId) {
        return new DatabaseProxy(this, databaseId);
    }

    public TableProxy getTableClient(String tableName) {
        return new TableProxy(this, tableName);
    }

    private <T> T withRequestReason(String svc, String op, String collection, Supplier<T> action) {
        AuditActor actor = effectiveAuditActor().orElse(null);
        AuditHeaders headers = buildAuditHeaders(
                AuditHeaderOptions.builder().actor(actor).srcOp(svc + "." + op).table(collection).build());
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

    public static final class DatabaseProxy {
        private final CosmosBridgeClient client;
        private final String databaseId;

        private DatabaseProxy(CosmosBridgeClient client, String databaseId) {
            this.client = client;
            this.databaseId = databaseId;
        }

        public String id() { return databaseId; }
        public Firestore nativeClient() { return client.nativeClient(); }

        public ContainerProxy getContainer(String containerId) {
            return new ContainerProxy(client, databaseId, containerId);
        }
    }

    public record BatchOp(String operationType, String id, String ifMatch, Map<String, Object> resourceBody) {
        public static BatchOp create(Map<String, Object> body) {
            return new BatchOp("Create", null, null, body);
        }

        public static BatchOp upsert(Map<String, Object> body) {
            return new BatchOp("Upsert", null, null, body);
        }

        public static BatchOp replace(String id, String ifMatch, Map<String, Object> body) {
            return new BatchOp("Replace", id, ifMatch, body);
        }

        public static BatchOp patch(String id, String ifMatch, Map<String, Object> body) {
            return new BatchOp("Patch", id, ifMatch, body);
        }

        public static BatchOp delete(String id) {
            return new BatchOp("Delete", id, null, null);
        }
    }

    public static final class ContainerProxy {
        private final CosmosBridgeClient client;
        private final String databaseId;
        private final String containerId;

        private ContainerProxy(CosmosBridgeClient client, String databaseId, String containerId) {
            this.client = client;
            this.databaseId = databaseId;
            this.containerId = containerId;
        }

        public String id() { return containerId; }
        public Firestore nativeClient() { return client.nativeClient(); }
        public SchemaMode schemaMode() { return client.schemaMode(); }
        public AuditScope withAuditActor(AuditActor actor) { return client.withAuditActor(actor); }
        public ContainerProxy forAuditActor(AuditActor actor) {
            return new ContainerProxy(client.forAuditActor(actor), databaseId, containerId);
        }

        private StoredDoc getActiveDoc(String docId) {
            StoredDoc sd = client.backend.get(containerId, docId);
            if (sd == null || CosmosCodec.isDocExpired(sd.fields())) {
                return null;
            }
            return sd;
        }

        private CosmosCodec.ChunkFetcher chunkFetcher(TxContext tx) {
            return chunkId -> {
                StoredDoc cdoc = tx != null
                        ? tx.get(CosmosCodec.OVERFLOW_COLLECTION, chunkId)
                        : client.backend.get(CosmosCodec.OVERFLOW_COLLECTION, chunkId);
                return cdoc != null ? cdoc.fields() : null;
            };
        }

        private void saveWithOverflow(String docId, CosmosCodec.EncodedDocument encoded) {
            if (encoded.overflowChunks().isEmpty()) {
                client.backend.set(containerId, docId, encoded.fields());
                return;
            }
            client.backend.runInTransaction(tx -> {
                tx.set(containerId, docId, encoded.fields());
                for (CosmosCodec.OverflowChunk chunk : encoded.overflowChunks()) {
                    tx.set(CosmosCodec.OVERFLOW_COLLECTION, chunk.id(), chunk.fields());
                }
                return null;
            });
        }

        public Map<String, Object> createItem(Map<String, Object> item, Object partitionKey) {
            Object rawId = item != null ? item.get("id") : null;
            if (!(rawId instanceof String itemId) || itemId.trim().isEmpty()) {
                throw new CosmosBridgeException.BadRequestException("Document must contain a non-empty string 'id'");
            }
            String docId = CosmosCodec.cosmosDocId(partitionKey, itemId);
            return client.withRequestReason("cosmos", "CreateItem", containerId, () -> {
                StoredDoc existing = getActiveDoc(docId);
                if (existing != null) {
                    throw new CosmosBridgeException.ConflictException("Entity already exists: " + itemId);
                }
                CosmosCodec.EncodedDocument encoded = CosmosCodec.encodeCosmosDocumentWithOverflow(
                        item, partitionKey, containerId, docId, client.schemaMode(), client.overflowMode, client.strictLimit);
                saveWithOverflow(docId, encoded);
                StoredDoc saved = getActiveDoc(docId);
                long ns = saved != null ? saved.updateTimeNs() : Instant.now().toEpochMilli() * 1_000_000L;
                return CosmosCodec.documentFieldsToCosmosItem(
                        saved != null ? saved.fields() : encoded.fields(),
                        databaseId, containerId, docId, ns, chunkFetcher(null));
            });
        }

        public Map<String, Object> upsertItem(Map<String, Object> item, Object partitionKey) {
            Object rawId = item != null ? item.get("id") : null;
            if (!(rawId instanceof String itemId) || itemId.trim().isEmpty()) {
                throw new CosmosBridgeException.BadRequestException("Document must contain a non-empty string 'id'");
            }
            String docId = CosmosCodec.cosmosDocId(partitionKey, itemId);
            return client.withRequestReason("cosmos", "UpsertItem", containerId, () -> {
                CosmosCodec.EncodedDocument encoded = CosmosCodec.encodeCosmosDocumentWithOverflow(
                        item, partitionKey, containerId, docId, client.schemaMode(), client.overflowMode, client.strictLimit);
                saveWithOverflow(docId, encoded);
                StoredDoc saved = getActiveDoc(docId);
                long ns = saved != null ? saved.updateTimeNs() : Instant.now().toEpochMilli() * 1_000_000L;
                return CosmosCodec.documentFieldsToCosmosItem(
                        saved != null ? saved.fields() : encoded.fields(),
                        databaseId, containerId, docId, ns, chunkFetcher(null));
            });
        }

        public Map<String, Object> readItem(String itemId, Object partitionKey) {
            String docId = CosmosCodec.cosmosDocId(partitionKey, itemId);
            return client.withRequestReason("cosmos", "ReadItem", containerId, () -> {
                StoredDoc found = getActiveDoc(docId);
                if (found == null) {
                    throw new CosmosBridgeException.NotFoundException("Item not found: " + itemId, 0);
                }
                return CosmosCodec.documentFieldsToCosmosItem(
                        found.fields(), databaseId, containerId, docId, found.updateTimeNs(), chunkFetcher(null));
            });
        }

        public Map<String, Object> replaceItem(String itemId, Map<String, Object> item, Object partitionKey, String ifMatch) {
            String docId = CosmosCodec.cosmosDocId(partitionKey, itemId);
            return client.withRequestReason("cosmos", "ReplaceItem", containerId, () -> {
                StoredDoc existing = getActiveDoc(docId);
                if (existing == null) {
                    throw new CosmosBridgeException.NotFoundException("Item not found: " + itemId, 0);
                }
                if (ifMatch != null && !"*".equals(ifMatch)
                        && CosmosCodec.parseCosmosEtag(ifMatch) != existing.updateTimeNs()) {
                    throw new CosmosBridgeException.PreconditionFailedException("ETag mismatch");
                }
                CosmosCodec.EncodedDocument encoded = CosmosCodec.encodeCosmosDocumentWithOverflow(
                        item, partitionKey, containerId, docId, client.schemaMode(), client.overflowMode, client.strictLimit);
                saveWithOverflow(docId, encoded);
                StoredDoc saved = getActiveDoc(docId);
                long ns = saved != null ? saved.updateTimeNs() : Instant.now().toEpochMilli() * 1_000_000L;
                return CosmosCodec.documentFieldsToCosmosItem(
                        saved != null ? saved.fields() : encoded.fields(),
                        databaseId, containerId, docId, ns, chunkFetcher(null));
            });
        }

        public Map<String, Object> patchItem(
                String itemId,
                Object partitionKey,
                List<CosmosCodec.PatchOp> operations,
                String condition,
                String ifMatch) {
            String docId = CosmosCodec.cosmosDocId(partitionKey, itemId);
            return client.withRequestReason("cosmos", "PatchItem", containerId, () -> {
                StoredDoc existing = getActiveDoc(docId);
                if (existing == null) {
                    throw new CosmosBridgeException.NotFoundException("Item not found: " + itemId, 0);
                }
                if (ifMatch != null && !"*".equals(ifMatch)
                        && CosmosCodec.parseCosmosEtag(ifMatch) != existing.updateTimeNs()) {
                    throw new CosmosBridgeException.PreconditionFailedException("ETag mismatch");
                }
                Map<String, Object> decoded = CosmosCodec.documentFieldsToCosmosItem(
                        existing.fields(), databaseId, containerId, docId, existing.updateTimeNs(), chunkFetcher(null));
                Map<String, Object> patched = CosmosCodec.applyPatch(
                        CosmosCodec.stripSystemFields(decoded), operations, condition);
                CosmosCodec.EncodedDocument encoded = CosmosCodec.encodeCosmosDocumentWithOverflow(
                        patched, partitionKey, containerId, docId, client.schemaMode(), client.overflowMode, client.strictLimit);
                saveWithOverflow(docId, encoded);
                StoredDoc saved = getActiveDoc(docId);
                long ns = saved != null ? saved.updateTimeNs() : Instant.now().toEpochMilli() * 1_000_000L;
                return CosmosCodec.documentFieldsToCosmosItem(
                        saved != null ? saved.fields() : encoded.fields(),
                        databaseId, containerId, docId, ns, chunkFetcher(null));
            });
        }

        public void deleteItem(String itemId, Object partitionKey) {
            String docId = CosmosCodec.cosmosDocId(partitionKey, itemId);
            client.withRequestReason("cosmos", "DeleteItem", containerId, () -> {
                StoredDoc existing = getActiveDoc(docId);
                if (existing == null) {
                    throw new CosmosBridgeException.NotFoundException("Item not found: " + itemId, 0);
                }
                client.backend.delete(containerId, docId);
                return null;
            });
        }

        public List<Object> queryItems(String query, Map<String, Object> params, Object partitionKey) {
            String pkPrefix = partitionKey != null
                    ? CosmosCodec.encodeDocKeyComponent(String.valueOf(partitionKey)) + "#~#"
                    : null;
            return client.withRequestReason("cosmos", "QueryItems", containerId, () -> {
                List<StoredDoc> rawDocs = client.backend.list(containerId);
                List<Map<String, Object>> docs = new ArrayList<>();
                for (StoredDoc sd : rawDocs) {
                    if (CosmosCodec.isDocExpired(sd.fields())) {
                        continue;
                    }
                    String sdId = sd.id() != null ? sd.id() : "";
                    if (pkPrefix != null && sdId.contains("#~#") && !sdId.startsWith(pkPrefix)) {
                        continue;
                    }
                    String effectiveDocId = sdId.isEmpty() ? "doc" : sdId;
                    Map<String, Object> doc = CosmosCodec.documentFieldsToCosmosItem(
                            sd.fields(), databaseId, containerId, effectiveDocId, sd.updateTimeNs(), chunkFetcher(null));
                    if (pkPrefix != null && !sdId.contains("#~#") && !Objects.equals(partitionKey, doc.get("pk"))) {
                        continue;
                    }
                    docs.add(doc);
                }
                return CosmosCodec.executeCosmosSql(
                        query, docs, params, containerId, partitionKey, client.schemaMode(), -1);
            });
        }

        @SuppressWarnings("unchecked")
        private static List<CosmosCodec.PatchOp> extractBatchPatchOps(Map<String, Object> body) {
            if (body == null) {
                return List.of();
            }
            Object rawOps = body.get("operations");
            if (!(rawOps instanceof List<?> list)) {
                return List.of();
            }
            List<CosmosCodec.PatchOp> ops = new ArrayList<>(list.size());
            for (Object item : list) {
                if (item instanceof CosmosCodec.PatchOp po) {
                    ops.add(po);
                } else if (item instanceof Map<?, ?> m) {
                    String op = m.get("op") != null ? String.valueOf(m.get("op")) : "";
                    String path = m.get("path") != null ? String.valueOf(m.get("path")) : "";
                    String from = m.get("from") != null ? String.valueOf(m.get("from")) : null;
                    Object val = m.get("value");
                    ops.add(new CosmosCodec.PatchOp(op, path, from, val));
                }
            }
            return ops;
        }

        public List<CosmosBridgeException.BatchResultEntry> executeTransactionalBatch(
                List<BatchOp> ops, Object partitionKey) {
            if (ops == null || ops.isEmpty() || ops.size() > 100) {
                throw new CosmosBridgeException.BadRequestException("TransactionalBatch requires 1..100 ops");
            }
            return client.withRequestReason("cosmos", "TransactionalBatch", containerId, () ->
                    client.backend.runInTransaction(tx -> {
                        List<CosmosBridgeException.BatchResultEntry> results = new ArrayList<>();
                        Map<String, StoredDoc> working = new LinkedHashMap<>();
                        for (int idx = 0; idx < ops.size(); idx++) {
                            BatchOp op = ops.get(idx);
                            String itemId = op.id() != null
                                    ? op.id()
                                    : (op.resourceBody() != null ? String.valueOf(op.resourceBody().getOrDefault("id", "")) : "");
                            String did = CosmosCodec.cosmosDocId(partitionKey, itemId);
                            try {
                                StoredDoc existing = working.containsKey(did)
                                        ? working.get(did)
                                        : tx.get(containerId, did);
                                if (existing != null && CosmosCodec.isDocExpired(existing.fields())) {
                                    existing = null;
                                }
                                switch (op.operationType()) {
                                    case "Create" -> {
                                        if (existing != null) {
                                            throw new CosmosBridgeException.ConflictException("Duplicate id");
                                        }
                                        CosmosCodec.EncodedDocument enc = CosmosCodec.encodeCosmosDocumentWithOverflow(
                                                op.resourceBody(), partitionKey, containerId, did,
                                                client.schemaMode(), client.overflowMode, client.strictLimit);
                                        long ns = Instant.now().toEpochMilli() * 1_000_000L;
                                        working.put(did, new StoredDoc(did, enc.fields(), ns));
                                        tx.set(containerId, did, enc.fields());
                                        for (CosmosCodec.OverflowChunk c : enc.overflowChunks()) {
                                            tx.set(CosmosCodec.OVERFLOW_COLLECTION, c.id(), c.fields());
                                        }
                                        results.add(new CosmosBridgeException.BatchResultEntry(
                                                201, CosmosCodec.formatCosmosEtag(ns)));
                                    }
                                    case "Upsert" -> {
                                        CosmosCodec.EncodedDocument enc = CosmosCodec.encodeCosmosDocumentWithOverflow(
                                                op.resourceBody(), partitionKey, containerId, did,
                                                client.schemaMode(), client.overflowMode, client.strictLimit);
                                        long ns = Instant.now().toEpochMilli() * 1_000_000L;
                                        working.put(did, new StoredDoc(did, enc.fields(), ns));
                                        tx.set(containerId, did, enc.fields());
                                        for (CosmosCodec.OverflowChunk c : enc.overflowChunks()) {
                                            tx.set(CosmosCodec.OVERFLOW_COLLECTION, c.id(), c.fields());
                                        }
                                        results.add(new CosmosBridgeException.BatchResultEntry(
                                                existing != null ? 200 : 201, CosmosCodec.formatCosmosEtag(ns)));
                                    }
                                    case "Replace" -> {
                                        if (existing == null) {
                                            throw new CosmosBridgeException.NotFoundException("Missing item", 0);
                                        }
                                        if (op.ifMatch() != null && !"*".equals(op.ifMatch())
                                                && CosmosCodec.parseCosmosEtag(op.ifMatch()) != existing.updateTimeNs()) {
                                            throw new CosmosBridgeException.PreconditionFailedException("ETag mismatch");
                                        }
                                        CosmosCodec.EncodedDocument enc = CosmosCodec.encodeCosmosDocumentWithOverflow(
                                                op.resourceBody(), partitionKey, containerId, did,
                                                client.schemaMode(), client.overflowMode, client.strictLimit);
                                        long ns = Instant.now().toEpochMilli() * 1_000_000L;
                                        working.put(did, new StoredDoc(did, enc.fields(), ns));
                                        tx.set(containerId, did, enc.fields());
                                        for (CosmosCodec.OverflowChunk c : enc.overflowChunks()) {
                                            tx.set(CosmosCodec.OVERFLOW_COLLECTION, c.id(), c.fields());
                                        }
                                        results.add(new CosmosBridgeException.BatchResultEntry(
                                                200, CosmosCodec.formatCosmosEtag(ns)));
                                    }
                                    case "Patch" -> {
                                        if (existing == null) {
                                            throw new CosmosBridgeException.NotFoundException("Missing item", 0);
                                        }
                                        if (op.ifMatch() != null && !"*".equals(op.ifMatch())
                                                && CosmosCodec.parseCosmosEtag(op.ifMatch()) != existing.updateTimeNs()) {
                                            throw new CosmosBridgeException.PreconditionFailedException("ETag mismatch");
                                        }
                                        Map<String, Object> decoded = CosmosCodec.documentFieldsToCosmosItem(
                                                existing.fields(), databaseId, containerId, did,
                                                existing.updateTimeNs(), chunkFetcher(tx));
                                        Map<String, Object> body = op.resourceBody();
                                        String cond = body != null && body.get("condition") != null
                                                ? String.valueOf(body.get("condition"))
                                                : null;
                                        Map<String, Object> patched = CosmosCodec.applyPatch(
                                                CosmosCodec.stripSystemFields(decoded),
                                                extractBatchPatchOps(body),
                                                cond);
                                        CosmosCodec.EncodedDocument enc = CosmosCodec.encodeCosmosDocumentWithOverflow(
                                                patched, partitionKey, containerId, did,
                                                client.schemaMode(), client.overflowMode, client.strictLimit);
                                        long ns = Instant.now().toEpochMilli() * 1_000_000L;
                                        working.put(did, new StoredDoc(did, enc.fields(), ns));
                                        tx.set(containerId, did, enc.fields());
                                        for (CosmosCodec.OverflowChunk c : enc.overflowChunks()) {
                                            tx.set(CosmosCodec.OVERFLOW_COLLECTION, c.id(), c.fields());
                                        }
                                        results.add(new CosmosBridgeException.BatchResultEntry(
                                                200, CosmosCodec.formatCosmosEtag(ns)));
                                    }
                                    case "Delete" -> {
                                        if (existing == null) {
                                            throw new CosmosBridgeException.NotFoundException("Missing item", 0);
                                        }
                                        working.put(did, null);
                                        tx.delete(containerId, did);
                                        results.add(new CosmosBridgeException.BatchResultEntry(204, null));
                                    }
                                    default -> throw new CosmosBridgeException.BadRequestException(
                                            "Unsupported batch op: " + op.operationType());
                                }
                            } catch (CosmosBridgeException ex) {
                                List<CosmosBridgeException.BatchResultEntry> rb = new ArrayList<>();
                                for (int j = 0; j < ops.size(); j++) {
                                    rb.add(new CosmosBridgeException.BatchResultEntry(
                                            j == idx ? ex.statusCode() : 424, null));
                                }
                                throw new CosmosBridgeException.BatchFailedException(
                                        ex.statusCode(), ex.getMessage(), rb);
                            }
                        }
                        return results;
                    }));
        }
    }

    public static final class TableProxy {
        private final CosmosBridgeClient client;
        private final String tableName;

        private TableProxy(CosmosBridgeClient client, String tableName) {
            this.client = client;
            this.tableName = tableName;
        }

        public Firestore nativeClient() { return client.nativeClient(); }

        public Map<String, Object> createEntity(Map<String, Object> entity) {
            String pk = String.valueOf(entity.get("PartitionKey"));
            String rk = String.valueOf(entity.get("RowKey"));
            String did = CosmosCodec.tableDocId(pk, rk);
            return client.withRequestReason("table", "InsertEntity", tableName, () -> {
                if (client.backend.get(tableName, did) != null) {
                    throw new CosmosBridgeException.ConflictException("Entity already exists");
                }
                @SuppressWarnings("unchecked")
                Map<String, Object> fields = (Map<String, Object>) CosmosCodec.deepClone(entity);
                fields.put("Timestamp", Instant.now().toString());
                client.backend.set(tableName, did, fields);
                fields.put("odata.etag", CosmosCodec.formatAzureTableEtag(System.nanoTime()));
                return fields;
            });
        }

        public Map<String, Object> getEntity(String pk, String rk) {
            String did = CosmosCodec.tableDocId(pk, rk);
            return client.withRequestReason("table", "GetEntity", tableName, () -> {
                StoredDoc sd = client.backend.get(tableName, did);
                if (sd == null) {
                    throw new CosmosBridgeException.NotFoundException("Entity not found", 0);
                }
                @SuppressWarnings("unchecked")
                Map<String, Object> out = (Map<String, Object>) CosmosCodec.deepClone(sd.fields());
                out.put("odata.etag", CosmosCodec.formatAzureTableEtag(sd.updateTimeNs()));
                return out;
            });
        }

        public List<Map<String, Object>> queryEntities(String filter) {
            return queryEntities(filter, List.of());
        }

        @SuppressWarnings("unchecked")
        public List<Map<String, Object>> queryEntities(String filter, List<String> selectFields) {
            return client.withRequestReason("table", "QueryEntities", tableName, () -> {
                try {
                    Map<String, Object> compileReq = new LinkedHashMap<>();
                    compileReq.put("dialect", "table-odata");
                    compileReq.put("table", tableName);
                    compileReq.put("query", filter == null ? "" : filter);
                    if (selectFields != null && !selectFields.isEmpty()) {
                        compileReq.put("selectFields", selectFields);
                    }
                    compileReq.put("maxScanDocs", (long) WasmKernelClient.resolveMaxResidualScanDocs());
                    BatchCodec.CompileResult plan = WasmKernelClient.shared().compileQuery(compileReq);

                    List<StoredDoc> rawDocs = client.backend.list(tableName);
                    List<Map<String, Object>> entities = new ArrayList<>(rawDocs.size());
                    for (StoredDoc sd : rawDocs) {
                        if (CosmosCodec.isDocExpired(sd.fields())) {
                            continue;
                        }
                        Map<String, Object> entity = (Map<String, Object>) CosmosCodec.deepClone(sd.fields());
                        entity.put("odata.etag", CosmosCodec.formatAzureTableEtag(sd.updateTimeNs()));
                        entities.add(entity);
                    }

                    Map<String, Object> evalReq = new LinkedHashMap<>();
                    evalReq.put("query", filter == null ? "" : filter);
                    if (selectFields != null && !selectFields.isEmpty()) {
                        evalReq.put("selectFields", selectFields);
                    }
                    List<Object> rows = WasmKernelClient.shared().evalProjectedResidualScan(
                            "table-odata", evalReq, plan, entities, e -> e, -1);
                    List<Map<String, Object>> out = new ArrayList<>(rows.size());
                    for (Object r : rows) {
                        if (r instanceof Map<?, ?> m) {
                            out.add((Map<String, Object>) m);
                        }
                    }
                    return out;
                } catch (WasmKernelException ex) {
                    throw CosmosCodec.mapKernelException(ex);
                }
            });
        }

        public void submitTransaction(List<Map<String, Object>> entities) {
            if (entities == null || entities.isEmpty() || entities.size() > 100) {
                throw new CosmosBridgeException.BadRequestException("Table transaction requires 1..100 entities");
            }
            Object firstPK = entities.get(0).get("PartitionKey");
            for (Map<String, Object> e : entities) {
                if (!Objects.equals(firstPK, e.get("PartitionKey"))) {
                    throw new CosmosBridgeException.BadRequestException(
                            "Cross-PartitionKey Table $batch is rejected atomically");
                }
            }
            client.withRequestReason("table", "SubmitTransactionBatch", tableName, () ->
                    client.backend.runInTransaction(tx -> {
                        Set<String> seen = new HashSet<>();
                        for (Map<String, Object> e : entities) {
                            String pk = String.valueOf(e.get("PartitionKey"));
                            String rk = String.valueOf(e.get("RowKey"));
                            String did = CosmosCodec.tableDocId(pk, rk);
                            if (!seen.add(did) || tx.get(tableName, did) != null) {
                                throw new CosmosBridgeException.ConflictException("Entity already exists");
                            }
                            @SuppressWarnings("unchecked")
                            Map<String, Object> fields = (Map<String, Object>) CosmosCodec.deepClone(e);
                            fields.put("Timestamp", Instant.now().toString());
                            tx.set(tableName, did, fields);
                        }
                        return null;
                    }));
        }
    }

    private static final class FirestoreBackend implements DocumentStoreBackend {
        private final Firestore fs;

        private FirestoreBackend(Firestore fs) {
            this.fs = fs;
        }

        @Override
        public StoredDoc get(String collection, String id) {
            try {
                DocumentSnapshot snap = fs.collection(collection).document(id).get().get();
                if (!snap.exists()) {
                    return null;
                }
                Map<String, Object> data = snap.getData();
                if (CosmosCodec.isDocExpired(data)) {
                    return null;
                }
                Timestamp ut = snap.getUpdateTime();
                long ns = ut != null ? ut.getSeconds() * 1_000_000_000L + ut.getNanos() : System.nanoTime();
                return new StoredDoc(snap.getId(), data, ns);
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
        public List<StoredDoc> list(String collection) {
            try {
                var snaps = fs.collection(collection).get().get().getDocuments();
                List<StoredDoc> out = new ArrayList<>(snaps.size());
                for (var snap : snaps) {
                    Map<String, Object> data = snap.getData();
                    if (CosmosCodec.isDocExpired(data)) {
                        continue;
                    }
                    Timestamp ut = snap.getUpdateTime();
                    long ns = ut != null ? ut.getSeconds() * 1_000_000_000L + ut.getNanos() : System.nanoTime();
                    out.add(new StoredDoc(snap.getId(), data, ns));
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
                    public StoredDoc get(String collection, String id) {
                        try {
                            DocumentReference ref = fs.collection(collection).document(id);
                            DocumentSnapshot snap = ftx.get(ref).get();
                            if (!snap.exists()) return null;
                            Map<String, Object> data = snap.getData();
                            if (CosmosCodec.isDocExpired(data)) return null;
                            Timestamp ut = snap.getUpdateTime();
                            long ns = ut != null ? ut.getSeconds() * 1_000_000_000L + ut.getNanos() : System.nanoTime();
                            return new StoredDoc(snap.getId(), data, ns);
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
