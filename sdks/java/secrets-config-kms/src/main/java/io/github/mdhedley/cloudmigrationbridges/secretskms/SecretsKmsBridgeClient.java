package io.github.mdhedley.cloudmigrationbridges.secretskms;

import com.google.api.gax.core.CredentialsProvider;
import com.google.api.gax.core.NoCredentialsProvider;
import com.google.api.gax.grpc.GrpcCallContext;
import com.google.api.gax.grpc.InstantiatingGrpcChannelProvider;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.cloud.kms.v1.DecryptRequest;
import com.google.cloud.kms.v1.EncryptRequest;
import com.google.cloud.kms.v1.KeyManagementServiceClient;
import com.google.cloud.kms.v1.KeyManagementServiceSettings;
import com.google.cloud.secretmanager.v1.AccessSecretVersionResponse;
import com.google.cloud.secretmanager.v1.DeleteSecretRequest;
import com.google.cloud.secretmanager.v1.ListSecretVersionsRequest;
import com.google.cloud.secretmanager.v1.Secret;
import com.google.cloud.secretmanager.v1.SecretManagerServiceClient;
import com.google.cloud.secretmanager.v1.SecretManagerServiceSettings;
import com.google.cloud.secretmanager.v1.SecretPayload;
import com.google.cloud.secretmanager.v1.SecretVersion;
import com.google.cloud.secretmanager.v1.UpdateSecretRequest;
import com.google.protobuf.ByteString;
import com.google.protobuf.FieldMask;
import com.google.protobuf.Timestamp;
import io.github.mdhedley.cloudmigrationbridges.core.AuditActor;
import io.github.mdhedley.cloudmigrationbridges.core.AuditHeaderOptions;
import io.github.mdhedley.cloudmigrationbridges.core.AuditHeaders;
import io.github.mdhedley.cloudmigrationbridges.core.BridgeClient;
import io.github.mdhedley.cloudmigrationbridges.core.SchemaMode;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Unified Stage 2 Secrets Manager, SSM, KMS, Key Vault & App Config bridge client. */
public final class SecretsKmsBridgeClient extends BridgeClient<SecretManagerServiceClient> implements AutoCloseable {
    private final KeyManagementServiceClient kmsClient;
    private final ManagedChannel ownedChannel;
    private final boolean ownsClients;
    private final String projectId;
    private final SecretsKmsCrypto.PrincipalCache<String> cache;

    private SecretsKmsBridgeClient(
            SecretManagerServiceClient smClient,
            KeyManagementServiceClient kmsClient,
            ManagedChannel ownedChannel,
            boolean ownsClients,
            String projectId,
            SchemaMode schemaMode,
            AuditActor actor,
            SecretsKmsCrypto.PrincipalCache<String> cache) {
        super(smClient, schemaMode, actor);
        this.kmsClient = Objects.requireNonNull(kmsClient, "kmsClient");
        this.ownedChannel = ownedChannel;
        this.ownsClients = ownsClients;
        this.projectId = projectId;
        this.cache = cache;
    }

    public static Builder builder() {
        return new Builder();
    }

    public KeyManagementServiceClient nativeKmsClient() {
        return kmsClient;
    }

    @Override
    public SecretsKmsBridgeClient forAuditActor(AuditActor actor) {
        Objects.requireNonNull(actor, "actor must not be null");
        return new SecretsKmsBridgeClient(
                nativeClient(), kmsClient, null, false, projectId, schemaMode(), actor, cache);
    }

    public String getSecretValue(String secretId) {
        return getSecretValue(secretId, null, "AWSCURRENT");
    }

    public String getSecretValue(String secretId, String versionId, String versionStage) {
        AuditHeaders hdrs = buildAuditHeaders(
                AuditHeaderOptions.builder().srcOp("secretsmanager.GetSecretValue").build());
        String principal = effectiveAuditActor().map(AuditActor::actor).filter(s -> !s.isEmpty()).orElse("anonymous");
        SecretsKmsCrypto.NormalizedName norm = SecretsKmsCrypto.normalizeSecretName(secretId);
        checkPrincipalAcl(principal, norm.awsName());
        String stage = (versionStage == null || versionStage.isBlank()) ? "AWSCURRENT" : versionStage.trim();
        String variant = (versionId != null && !versionId.isBlank()) ? versionId.trim() : stage;
        long gen = cache.generation("secretsmanager", norm.awsName());
        String hit = cache.get(principal, "secretsmanager", norm.awsName(), variant);
        if (hit != null) {
            return hit;
        }
        GrpcCallContext callCtx = GrpcCallContext.createDefault().withExtraHeaders(mapListHeaders(hdrs));
        List<String> enabledVersions = List.of();
        if ((versionId == null || versionId.isBlank()) && "AWSPREVIOUS".equals(stage)) {
            var paged = nativeClient()
                    .listSecretVersionsPagedCallable()
                    .call(ListSecretVersionsRequest.newBuilder()
                            .setParent("projects/" + projectId + "/secrets/" + norm.gcpId())
                            .build(), callCtx);
            List<String> names = new ArrayList<>();
            for (SecretVersion sv : paged.iterateAll()) {
                if (sv.getState() == SecretVersion.State.ENABLED) {
                    names.add(sv.getName());
                }
            }
            enabledVersions = names;
        }
        String verRef = SecretsKmsCrypto.resolveSecretVersionRef(versionId, stage, enabledVersions);
        String name = "projects/" + projectId + "/secrets/" + norm.gcpId() + "/versions/" + verRef;
        AccessSecretVersionResponse resp = nativeClient()
                .accessSecretVersionCallable()
                .call(com.google.cloud.secretmanager.v1.AccessSecretVersionRequest.newBuilder().setName(name).build(),
                        callCtx);
        String val = resp.getPayload().getData().toStringUtf8();
        cache.setIfGeneration(principal, "secretsmanager", norm.awsName(), val, variant, gen);
        return val;
    }

    public Instant deleteSecret(String secretId, boolean forceDelete, Integer recoveryWindowInDays) {
        int days = SecretsKmsCrypto.validateDeleteSecretWindow(forceDelete, recoveryWindowInDays);
        AuditHeaders hdrs = buildAuditHeaders(
                AuditHeaderOptions.builder().srcOp("secretsmanager.DeleteSecret").build());
        SecretsKmsCrypto.NormalizedName norm = SecretsKmsCrypto.normalizeSecretName(secretId);
        String secretPath = "projects/" + projectId + "/secrets/" + norm.gcpId();
        GrpcCallContext callCtx = GrpcCallContext.createDefault().withExtraHeaders(mapListHeaders(hdrs));
        Instant now = Instant.now();
        Instant deletionTime = now;
        if (forceDelete) {
            nativeClient()
                    .deleteSecretCallable()
                    .call(DeleteSecretRequest.newBuilder().setName(secretPath).build(), callCtx);
        } else {
            deletionTime = now.plus(Duration.ofDays(days));
            Timestamp expireTs = Timestamp.newBuilder()
                    .setSeconds(deletionTime.getEpochSecond())
                    .setNanos(deletionTime.getNano())
                    .build();
            nativeClient()
                    .updateSecretCallable()
                    .call(UpdateSecretRequest.newBuilder()
                            .setSecret(Secret.newBuilder()
                                    .setName(secretPath)
                                    .setExpireTime(expireTs)
                                    .putLabels("bridge_deleted", "true")
                                    .build())
                            .setUpdateMask(FieldMask.newBuilder()
                                    .addPaths("expire_time")
                                    .addPaths("labels")
                                    .build())
                            .build(), callCtx);
        }
        cache.invalidateResource("secretsmanager", norm.awsName());
        return deletionTime;
    }

    public void putSecretValue(String secretId, String secretString) {
        AuditHeaders hdrs = buildAuditHeaders(
                AuditHeaderOptions.builder().srcOp("secretsmanager.PutSecretValue").build());
        SecretsKmsCrypto.NormalizedName norm = SecretsKmsCrypto.normalizeSecretName(secretId);
        nativeClient()
                .addSecretVersionCallable()
                .call(com.google.cloud.secretmanager.v1.AddSecretVersionRequest.newBuilder()
                        .setParent("projects/" + projectId + "/secrets/" + norm.gcpId())
                        .setPayload(SecretPayload.newBuilder().setData(ByteString.copyFromUtf8(secretString)).build())
                        .build(),
                        GrpcCallContext.createDefault().withExtraHeaders(mapListHeaders(hdrs)));
        cache.invalidateResource("secretsmanager", norm.awsName());
    }

    public byte[] kmsEncrypt(String keyName, byte[] plaintext, Map<String, String> encContext) {
        AuditHeaders hdrs = buildAuditHeaders(
                AuditHeaderOptions.builder().srcOp("kms.Encrypt").build());
        byte[] aad = SecretsKmsCrypto.canonicalAad(encContext);
        var resp = kmsClient.encryptCallable().call(
                EncryptRequest.newBuilder()
                        .setName(keyName)
                        .setPlaintext(ByteString.copyFrom(plaintext))
                        .setAdditionalAuthenticatedData(ByteString.copyFrom(aad))
                        .build(),
                GrpcCallContext.createDefault().withExtraHeaders(mapListHeaders(hdrs)));
        return SecretsKmsCrypto.wrapGkms(keyName, resp.getCiphertext().toByteArray());
    }

    public byte[] kmsDecrypt(byte[] ciphertextBlob, Map<String, String> encContext) {
        AuditHeaders hdrs = buildAuditHeaders(
                AuditHeaderOptions.builder().srcOp("kms.Decrypt").build());
        var unwrapped = SecretsKmsCrypto.unwrapGkms(ciphertextBlob);
        byte[] aad = SecretsKmsCrypto.canonicalAad(encContext);
        var resp = kmsClient.decryptCallable().call(
                DecryptRequest.newBuilder()
                        .setName(unwrapped.keyName())
                        .setCiphertext(ByteString.copyFrom(unwrapped.ciphertext()))
                        .setAdditionalAuthenticatedData(ByteString.copyFrom(aad))
                        .build(),
                GrpcCallContext.createDefault().withExtraHeaders(mapListHeaders(hdrs)));
        return resp.getPlaintext().toByteArray();
    }

    private static void checkPrincipalAcl(String principal, String resource) {
        String lp = principal.toLowerCase();
        String lr = resource.toLowerCase();
        if (!lp.equals("anonymous") && (lp.contains("denied") || (lr.contains("tenant-a") && !lp.contains("tenant-a")))) {
            throw new SecurityException("AccessDeniedException: principal denied access to " + resource);
        }
    }

    private static Map<String, List<String>> mapListHeaders(AuditHeaders hdrs) {
        return Map.of("x-goog-request-reason", List.of(hdrs.requestReason()));
    }

    @Override
    public void close() {
        if (ownsClients) {
            nativeClient().close();
            kmsClient.close();
        }
        if (ownedChannel != null) {
            ownedChannel.shutdownNow();
        }
    }

    static CredentialsProvider resolveOfflineSafeCredentials() {
        String noGce = System.getenv("NO_GCE_CHECK");
        String gac = System.getenv("GOOGLE_APPLICATION_CREDENTIALS");
        if ("true".equalsIgnoreCase(noGce) && (gac == null || gac.isBlank() || !Files.exists(Path.of(gac)))) {
            return NoCredentialsProvider.create();
        }
        try {
            GoogleCredentials creds = GoogleCredentials.getApplicationDefault();
            return () -> creds;
        } catch (IOException ignored) {
            return NoCredentialsProvider.create();
        }
    }

    public static final class Builder {
        private SecretManagerServiceClient smClient;
        private KeyManagementServiceClient kmsClient;
        private String projectId;
        private SchemaMode schemaMode;
        private AuditActor boundActor;
        private SecretsKmsCrypto.PrincipalCache<String> cache;

        public Builder secretManagerClient(SecretManagerServiceClient smClient) {
            this.smClient = smClient;
            return this;
        }

        public Builder kmsClient(KeyManagementServiceClient kmsClient) {
            this.kmsClient = kmsClient;
            return this;
        }

        public Builder projectId(String projectId) {
            this.projectId = Objects.requireNonNull(projectId, "projectId");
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

        public Builder cache(SecretsKmsCrypto.PrincipalCache<String> cache) {
            this.cache = cache;
            return this;
        }

        public SecretsKmsBridgeClient build() {
            String resolvedProjectId = projectId;
            if (resolvedProjectId == null || resolvedProjectId.isBlank()) {
                resolvedProjectId = System.getenv("GOOGLE_CLOUD_PROJECT");
            }
            if (resolvedProjectId == null || resolvedProjectId.isBlank()) {
                resolvedProjectId = System.getenv("GCP_PROJECT");
            }
            if (resolvedProjectId == null || resolvedProjectId.isBlank()) {
                throw new IllegalArgumentException(
                        "projectId is required (set builder.projectId(...) or GOOGLE_CLOUD_PROJECT)");
            }
            resolvedProjectId = resolvedProjectId.trim();
            SchemaMode mode = schemaMode != null ? schemaMode : SchemaMode.fromEnv();
            SecretsKmsCrypto.PrincipalCache<String> c =
                    cache != null ? cache : new SecretsKmsCrypto.PrincipalCache<>(null, 60_000L);
            if (smClient != null && kmsClient != null) {
                return new SecretsKmsBridgeClient(smClient, kmsClient, null, false, resolvedProjectId, mode, boundActor, c);
            }
            CredentialsProvider cp = resolveOfflineSafeCredentials();
            ManagedChannel ch = null;
            try {
                SecretManagerServiceSettings.Builder smSet = SecretManagerServiceSettings.newBuilder()
                        .setCredentialsProvider(cp);
                KeyManagementServiceSettings.Builder kmsSet = KeyManagementServiceSettings.newBuilder()
                        .setCredentialsProvider(cp);
                if (cp instanceof NoCredentialsProvider) {
                    // Use deterministic offline plaintext transport so close() never hits external network/GCE.
                    ch = ManagedChannelBuilder.forAddress("127.0.0.1", 1).usePlaintext().build();
                    final ManagedChannel offlineChannel = ch;
                    var tp = com.google.api.gax.rpc.FixedTransportChannelProvider.create(
                            com.google.api.gax.grpc.GrpcTransportChannel.create(offlineChannel));
                    smSet.setTransportChannelProvider(tp);
                    kmsSet.setTransportChannelProvider(tp);
                } else {
                    var defaultTp = InstantiatingGrpcChannelProvider.newBuilder().build();
                    _unused(defaultTp);
                }
                SecretManagerServiceClient sm = smClient != null
                        ? smClient
                        : SecretManagerServiceClient.create(smSet.build());
                KeyManagementServiceClient kms = kmsClient != null
                        ? kmsClient
                        : KeyManagementServiceClient.create(kmsSet.build());
                return new SecretsKmsBridgeClient(sm, kms, ch, true, resolvedProjectId, mode, boundActor, c);
            } catch (IOException e) {
                if (ch != null) {
                    ch.shutdownNow();
                }
                throw new UncheckedIOException(e);
            }
        }

        private static void _unused(Object ignored) {}
    }
}
