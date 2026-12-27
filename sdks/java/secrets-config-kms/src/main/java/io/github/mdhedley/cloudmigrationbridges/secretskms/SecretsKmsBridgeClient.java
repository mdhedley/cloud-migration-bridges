package io.github.mdhedley.cloudmigrationbridges.secretskms;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.api.gax.core.CredentialsProvider;
import com.google.api.gax.core.NoCredentialsProvider;
import com.google.api.gax.grpc.GrpcCallContext;
import com.google.api.gax.grpc.InstantiatingGrpcChannelProvider;
import com.google.api.gax.rpc.AlreadyExistsException;
import com.google.api.gax.rpc.ApiException;
import com.google.api.gax.rpc.NotFoundException;
import com.google.api.gax.rpc.PermissionDeniedException;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.cloud.kms.v1.AsymmetricSignRequest;
import com.google.cloud.kms.v1.AsymmetricSignResponse;
import com.google.cloud.kms.v1.DecryptRequest;
import com.google.cloud.kms.v1.Digest;
import com.google.cloud.kms.v1.EncryptRequest;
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
import com.google.cloud.secretmanager.v1.Replication;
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
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/** Unified Stage 2 Secrets Manager, SSM, KMS, Key Vault &amp; App Config bridge client. */
public final class SecretsKmsBridgeClient extends BridgeClient<SecretManagerServiceClient> implements AutoCloseable {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final SecureRandom SECURE_RANDOM = new SecureRandom();
    private static final String SYNTHETIC_ARN_PREFIX = "arn:aws:secretsmanager:us-east-1:000000000000:secret:";

    public record CreateSecretResult(String arn, String name, String versionId) {}

    public record RestoreSecretResult(String arn, String name) {}

    public record PutParameterResult(int version, String tier) {}

    public record ParameterInfo(String name, String type, String value, int version) {}

    public record GenerateDataKeyResult(byte[] plaintext, byte[] ciphertextBlob, String keyId) {}

    public record SignResult(String keyId, byte[] signature, String signingAlgorithm) {}

    public record KvSecret(String name, String value) {}

    public record KvKey(String name, String pem) {}

    public record KvCertificate(String name, byte[] cer, byte[] x5t) {}

    public record ConfigurationSetting(
            String key,
            String value,
            String label,
            String contentType,
            String etag,
            boolean readOnly,
            Map<String, String> tags) {
        public ConfigurationSetting {
            Objects.requireNonNull(key, "key must not be null");
            Objects.requireNonNull(value, "value must not be null");
            contentType = (contentType == null || contentType.isBlank()) ? "text/plain" : contentType;
            etag = etag == null ? "" : etag;
            tags = tags == null ? Map.of() : Map.copyOf(tags);
        }

        public ConfigurationSetting(String key, String value) {
            this(key, value, null, "text/plain", "", false, Map.of());
        }

        public ConfigurationSetting(String key, String value, String label) {
            this(key, value, label, "text/plain", "", false, Map.of());
        }

        public ConfigurationSetting(
                String key, String value, String label, String contentType, Map<String, String> tags) {
            this(key, value, label, contentType, "", false, tags);
        }
    }

    private final KeyManagementServiceClient kmsClient;
    private final ManagedChannel ownedChannel;
    private final boolean ownsClients;
    private final String projectId;
    private final SecretsKmsCrypto.PrincipalCache<String> cache;
    private final Map<String, Instant> scheduledDeletions;
    private final Map<String, String> paramTypes;

    private SecretsKmsBridgeClient(
            SecretManagerServiceClient smClient,
            KeyManagementServiceClient kmsClient,
            ManagedChannel ownedChannel,
            boolean ownsClients,
            String projectId,
            SchemaMode schemaMode,
            AuditActor actor,
            SecretsKmsCrypto.PrincipalCache<String> cache,
            Map<String, Instant> scheduledDeletions,
            Map<String, String> paramTypes) {
        super(smClient, schemaMode, actor);
        this.kmsClient = Objects.requireNonNull(kmsClient, "kmsClient");
        this.ownedChannel = ownedChannel;
        this.ownsClients = ownsClients;
        this.projectId = projectId;
        this.cache = cache;
        this.scheduledDeletions = scheduledDeletions;
        this.paramTypes = paramTypes;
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
                nativeClient(),
                kmsClient,
                null,
                false,
                projectId,
                schemaMode(),
                actor,
                cache,
                scheduledDeletions,
                paramTypes);
    }

    // -------------------------------------------------------------------------
    // AWS Secrets Manager
    // -------------------------------------------------------------------------

    public CreateSecretResult createSecret(String name, String secretString) {
        return createSecret(name, secretString, "");
    }

    public CreateSecretResult createSecret(String name, String secretString, String description) {
        Objects.requireNonNull(name, "name must not be null");
        Objects.requireNonNull(secretString, "secretString must not be null");
        AuditHeaders hdrs = buildAuditHeaders(
                AuditHeaderOptions.builder().srcOp("secretsmanager.CreateSecret").build());
        SecretsKmsCrypto.NormalizedName norm = SecretsKmsCrypto.normalizeSecretName(name);
        String parent = "projects/" + projectId;
        GrpcCallContext callCtx = callContext(hdrs);
        Secret.Builder secretBuilder = Secret.newBuilder()
                .setReplication(Replication.newBuilder()
                        .setAutomatic(Replication.Automatic.getDefaultInstance())
                        .build());
        if (description != null && !description.isEmpty()) {
            secretBuilder.putAnnotations("bridge_description", description);
        }
        try {
            nativeClient()
                    .createSecretCallable()
                    .call(
                            CreateSecretRequest.newBuilder()
                                    .setParent(parent)
                                    .setSecretId(norm.gcpId())
                                    .setSecret(secretBuilder.build())
                                    .build(),
                            callCtx);
        } catch (AlreadyExistsException ex) {
            throw new SecretsKmsBridgeException(
                    "ResourceExistsException", "Secret '" + norm.awsName() + "' already exists", 400, ex);
        } catch (ApiException ex) {
            throw SecretsKmsBridgeException.mapGaxException(ex, "secretsmanager");
        }
        SecretVersion verResp;
        try {
            verResp = nativeClient()
                    .addSecretVersionCallable()
                    .call(
                            AddSecretVersionRequest.newBuilder()
                                    .setParent(parent + "/secrets/" + norm.gcpId())
                                    .setPayload(SecretPayload.newBuilder()
                                            .setData(ByteString.copyFromUtf8(secretString))
                                            .build())
                                    .build(),
                            callCtx);
        } catch (ApiException ex) {
            throw SecretsKmsBridgeException.mapGaxException(ex, "secretsmanager");
        }
        scheduledDeletions.remove(norm.awsName());
        cache.invalidateResource("secretsmanager", norm.awsName());
        return new CreateSecretResult(
                SYNTHETIC_ARN_PREFIX + norm.awsName() + "-000001",
                norm.awsName(),
                extractVersionId(verResp.getName()));
    }

    public String getSecretValue(String secretId) {
        return getSecretValue(secretId, null, "AWSCURRENT");
    }

    public String getSecretValue(String secretId, String versionId, String versionStage) {
        AuditHeaders hdrs = buildAuditHeaders(
                AuditHeaderOptions.builder().srcOp("secretsmanager.GetSecretValue").build());
        String principal = currentPrincipal();
        SecretsKmsCrypto.NormalizedName norm = SecretsKmsCrypto.normalizeSecretName(secretId);
        if (scheduledDeletions.containsKey(norm.awsName())) {
            throw new SecretsKmsBridgeException(
                    "InvalidRequestException",
                    "You can't perform this operation on the secret '"
                            + norm.awsName()
                            + "' because it was marked for deletion.",
                    400);
        }
        String stage = (versionStage == null || versionStage.isBlank()) ? "AWSCURRENT" : versionStage.trim();
        String variant = (versionId != null && !versionId.isBlank()) ? versionId.trim() : stage;
        long gen = cache.generation("secretsmanager", norm.awsName());
        String hit = cache.get(principal, "secretsmanager", norm.awsName(), variant);
        if (hit != null) {
            return hit;
        }
        GrpcCallContext callCtx = callContext(hdrs);
        List<String> enabledVersions = List.of();
        if ((versionId == null || versionId.isBlank()) && "AWSPREVIOUS".equals(stage)) {
            try {
                var paged = nativeClient()
                        .listSecretVersionsPagedCallable()
                        .call(
                                ListSecretVersionsRequest.newBuilder()
                                        .setParent("projects/" + projectId + "/secrets/" + norm.gcpId())
                                        .build(),
                                callCtx);
                List<String> names = new ArrayList<>();
                for (SecretVersion sv : paged.iterateAll()) {
                    if (sv.getState() == SecretVersion.State.ENABLED) {
                        names.add(sv.getName());
                    }
                }
                enabledVersions = names;
            } catch (ApiException ex) {
                throw SecretsKmsBridgeException.mapGaxException(ex, "secretsmanager");
            }
        }
        String verRef;
        try {
            verRef = SecretsKmsCrypto.resolveSecretVersionRef(versionId, stage, enabledVersions);
        } catch (IllegalArgumentException ex) {
            throw new SecretsKmsBridgeException("ResourceNotFoundException", ex.getMessage(), 400, ex);
        }
        String name = "projects/" + projectId + "/secrets/" + norm.gcpId() + "/versions/" + verRef;
        AccessSecretVersionResponse resp;
        try {
            resp = nativeClient()
                    .accessSecretVersionCallable()
                    .call(AccessSecretVersionRequest.newBuilder().setName(name).build(), callCtx);
        } catch (ApiException ex) {
            throw SecretsKmsBridgeException.mapGaxException(ex, "secretsmanager");
        }
        String val = resp.getPayload().getData().toStringUtf8();
        cache.setIfGeneration(principal, "secretsmanager", norm.awsName(), val, variant, gen);
        return val;
    }

    public Instant deleteSecret(String secretId, boolean forceDelete, Integer recoveryWindowInDays) {
        int days;
        try {
            days = SecretsKmsCrypto.validateDeleteSecretWindow(forceDelete, recoveryWindowInDays);
        } catch (IllegalArgumentException ex) {
            throw new SecretsKmsBridgeException("InvalidParameterException", ex.getMessage(), 400, ex);
        }
        AuditHeaders hdrs = buildAuditHeaders(
                AuditHeaderOptions.builder().srcOp("secretsmanager.DeleteSecret").build());
        SecretsKmsCrypto.NormalizedName norm = SecretsKmsCrypto.normalizeSecretName(secretId);
        String secretPath = "projects/" + projectId + "/secrets/" + norm.gcpId();
        GrpcCallContext callCtx = callContext(hdrs);
        Instant now = Instant.now();
        Instant deletionTime = now;
        try {
            if (forceDelete) {
                nativeClient()
                        .deleteSecretCallable()
                        .call(DeleteSecretRequest.newBuilder().setName(secretPath).build(), callCtx);
                scheduledDeletions.remove(norm.awsName());
            } else {
                deletionTime = now.plus(Duration.ofDays(days));
                Timestamp expireTs = Timestamp.newBuilder()
                        .setSeconds(deletionTime.getEpochSecond())
                        .setNanos(deletionTime.getNano())
                        .build();
                nativeClient()
                        .updateSecretCallable()
                        .call(
                                UpdateSecretRequest.newBuilder()
                                        .setSecret(Secret.newBuilder()
                                                .setName(secretPath)
                                                .setExpireTime(expireTs)
                                                .putLabels("bridge_deleted", "true")
                                                .build())
                                        .setUpdateMask(FieldMask.newBuilder()
                                                .addPaths("expire_time")
                                                .addPaths("labels")
                                                .build())
                                        .build(),
                                callCtx);
                scheduledDeletions.put(norm.awsName(), deletionTime);
            }
        } catch (ApiException ex) {
            throw SecretsKmsBridgeException.mapGaxException(ex, "secretsmanager");
        }
        cache.invalidateResource("secretsmanager", norm.awsName());
        return deletionTime;
    }

    public RestoreSecretResult restoreSecret(String secretId) {
        AuditHeaders hdrs = buildAuditHeaders(
                AuditHeaderOptions.builder().srcOp("secretsmanager.RestoreSecret").build());
        SecretsKmsCrypto.NormalizedName norm = SecretsKmsCrypto.normalizeSecretName(secretId);
        String secretPath = "projects/" + projectId + "/secrets/" + norm.gcpId();
        try {
            nativeClient()
                    .updateSecretCallable()
                    .call(
                            UpdateSecretRequest.newBuilder()
                                    .setSecret(Secret.newBuilder().setName(secretPath).build())
                                    .setUpdateMask(FieldMask.newBuilder()
                                            .addPaths("expire_time")
                                            .addPaths("labels")
                                            .build())
                                    .build(),
                            callContext(hdrs));
        } catch (ApiException ex) {
            throw SecretsKmsBridgeException.mapGaxException(ex, "secretsmanager");
        }
        scheduledDeletions.remove(norm.awsName());
        cache.invalidateResource("secretsmanager", norm.awsName());
        return new RestoreSecretResult(SYNTHETIC_ARN_PREFIX + norm.awsName() + "-000001", norm.awsName());
    }

    public void putSecretValue(String secretId, String secretString) {
        AuditHeaders hdrs = buildAuditHeaders(
                AuditHeaderOptions.builder().srcOp("secretsmanager.PutSecretValue").build());
        SecretsKmsCrypto.NormalizedName norm = SecretsKmsCrypto.normalizeSecretName(secretId);
        if (scheduledDeletions.containsKey(norm.awsName())) {
            throw new SecretsKmsBridgeException(
                    "InvalidRequestException",
                    "You can't perform this operation on the secret '"
                            + norm.awsName()
                            + "' because it was marked for deletion.",
                    400);
        }
        try {
            nativeClient()
                    .addSecretVersionCallable()
                    .call(
                            AddSecretVersionRequest.newBuilder()
                                    .setParent("projects/" + projectId + "/secrets/" + norm.gcpId())
                                    .setPayload(SecretPayload.newBuilder()
                                            .setData(ByteString.copyFromUtf8(secretString))
                                            .build())
                                    .build(),
                            callContext(hdrs));
        } catch (ApiException ex) {
            throw SecretsKmsBridgeException.mapGaxException(ex, "secretsmanager");
        }
        cache.invalidateResource("secretsmanager", norm.awsName());
    }

    // -------------------------------------------------------------------------
    // AWS SSM Parameter Store
    // -------------------------------------------------------------------------

    public PutParameterResult putParameter(String name, String value) {
        return putParameter(name, value, "String", false);
    }

    public PutParameterResult putParameter(String name, String value, String type, boolean overwrite) {
        Objects.requireNonNull(name, "name must not be null");
        Objects.requireNonNull(value, "value must not be null");
        AuditHeaders hdrs = buildAuditHeaders(
                AuditHeaderOptions.builder().srcOp("ssm.PutParameter").build());
        String resolvedType = (type == null || type.isBlank()) ? "String" : type.trim();
        String bridgeType = switch (resolvedType) {
            case "SecureString" -> "secure_string";
            case "StringList" -> "string_list";
            case "String" -> "string";
            default -> throw new SecretsKmsBridgeException(
                    "ValidationException", "Unsupported SSM parameter type: " + resolvedType, 400);
        };
        SecretsKmsCrypto.NormalizedName norm = SecretsKmsCrypto.normalizeSecretName("ssm/" + stripLeadingSlashes(name));
        String parent = "projects/" + projectId;
        String secretPath = parent + "/secrets/" + norm.gcpId();
        GrpcCallContext callCtx = callContext(hdrs);
        try {
            nativeClient()
                    .createSecretCallable()
                    .call(
                            CreateSecretRequest.newBuilder()
                                    .setParent(parent)
                                    .setSecretId(norm.gcpId())
                                    .setSecret(Secret.newBuilder()
                                            .setReplication(Replication.newBuilder()
                                                    .setAutomatic(Replication.Automatic.getDefaultInstance())
                                                    .build())
                                            .putLabels("bridge_type", bridgeType)
                                            .build())
                                    .build(),
                            callCtx);
        } catch (ApiException ex) {
            if (ex instanceof AlreadyExistsException) {
                if (!overwrite) {
                    throw new SecretsKmsBridgeException(
                            "ParameterAlreadyExists", "Parameter '" + name + "' already exists", 400, ex);
                }
                try {
                    nativeClient()
                            .updateSecretCallable()
                            .call(
                                    UpdateSecretRequest.newBuilder()
                                            .setSecret(Secret.newBuilder()
                                                    .setName(secretPath)
                                                    .putLabels("bridge_type", bridgeType)
                                                    .build())
                                            .setUpdateMask(FieldMask.newBuilder()
                                                    .addPaths("labels")
                                                    .build())
                                            .build(),
                                    callCtx);
                } catch (ApiException updateEx) {
                    if (!(updateEx instanceof PermissionDeniedException)) {
                        throw SecretsKmsBridgeException.mapGaxException(updateEx, "ssm");
                    }
                }
            } else {
                throw SecretsKmsBridgeException.mapGaxException(ex, "ssm");
            }
        }
        try {
            nativeClient()
                    .addSecretVersionCallable()
                    .call(
                            AddSecretVersionRequest.newBuilder()
                                    .setParent(parent + "/secrets/" + norm.gcpId())
                                    .setPayload(SecretPayload.newBuilder()
                                            .setData(ByteString.copyFromUtf8(value))
                                            .build())
                                    .build(),
                            callCtx);
        } catch (ApiException ex) {
            throw SecretsKmsBridgeException.mapGaxException(ex, "ssm");
        }
        paramTypes.put(name, resolvedType);
        cache.invalidateResource("ssm", name);
        return new PutParameterResult(1, "Standard");
    }

    public ParameterInfo getParameter(String name) {
        return getParameter(name, false);
    }

    public ParameterInfo getParameter(String name, boolean withDecryption) {
        Objects.requireNonNull(name, "name must not be null");
        AuditHeaders hdrs = buildAuditHeaders(
                AuditHeaderOptions.builder().srcOp("ssm.GetParameter").build());
        String principal = currentPrincipal();
        String variant = withDecryption ? "dec" : "raw";
        long gen = cache.generation("ssm", name);
        String hit = cache.get(principal, "ssm", name, variant);
        if (hit != null) {
            return decodeCachedParameter(name, hit);
        }
        GrpcCallContext callCtx = callContext(hdrs);
        SecretsKmsCrypto.NormalizedName norm = SecretsKmsCrypto.normalizeSecretName("ssm/" + stripLeadingSlashes(name));
        String secretPath = "projects/" + projectId + "/secrets/" + norm.gcpId();
        String pType = paramTypes.get(name);
        if (pType == null) {
            try {
                Secret sec = nativeClient()
                        .getSecretCallable()
                        .call(GetSecretRequest.newBuilder().setName(secretPath).build(), callCtx);
                String lbl = sec.getLabelsMap().get("bridge_type");
                if ("secure_string".equals(lbl)) {
                    pType = "SecureString";
                } else if ("string_list".equals(lbl)) {
                    pType = "StringList";
                } else if ("string".equals(lbl)) {
                    pType = "String";
                }
                if (pType != null) {
                    paramTypes.putIfAbsent(name, pType);
                }
            } catch (ApiException ex) {
                if (ex instanceof NotFoundException) {
                    throw new SecretsKmsBridgeException(
                            "ParameterNotFound", "Parameter '" + name + "' not found", 404, ex);
                }
                if (!(ex instanceof PermissionDeniedException)) {
                    throw SecretsKmsBridgeException.mapGaxException(ex, "ssm");
                }
            }
        }
        String resolvedType = pType != null ? pType : "String";
        if ("SecureString".equals(resolvedType) && !withDecryption) {
            throw new SecretsKmsBridgeException(
                    "UnsupportedOperationException",
                    "GCP Secret Manager does not expose raw ciphertext for SecureString parameters; "
                            + "call getParameter with withDecryption=true",
                    400);
        }
        AccessSecretVersionResponse resp;
        try {
            resp = nativeClient()
                    .accessSecretVersionCallable()
                    .call(AccessSecretVersionRequest.newBuilder().setName(secretPath + "/versions/latest").build(), callCtx);
        } catch (ApiException ex) {
            throw SecretsKmsBridgeException.mapGaxException(ex, "ssm");
        }
        String val = resp.getPayload().getData().toStringUtf8();
        ParameterInfo info = new ParameterInfo(name, resolvedType, val, 1);
        cache.setIfGeneration(principal, "ssm", name, encodeCachedParameter(info), variant, gen);
        return info;
    }

    public void deleteParameter(String name) {
        Objects.requireNonNull(name, "name must not be null");
        AuditHeaders hdrs = buildAuditHeaders(
                AuditHeaderOptions.builder().srcOp("ssm.DeleteParameter").build());
        SecretsKmsCrypto.NormalizedName norm = SecretsKmsCrypto.normalizeSecretName("ssm/" + stripLeadingSlashes(name));
        try {
            nativeClient()
                    .deleteSecretCallable()
                    .call(
                            DeleteSecretRequest.newBuilder()
                                    .setName("projects/" + projectId + "/secrets/" + norm.gcpId())
                                    .build(),
                            callContext(hdrs));
        } catch (ApiException ex) {
            throw SecretsKmsBridgeException.mapGaxException(ex, "ssm");
        }
        paramTypes.remove(name);
        cache.invalidateResource("ssm", name);
    }

    // -------------------------------------------------------------------------
    // AWS KMS
    // -------------------------------------------------------------------------

    public byte[] kmsEncrypt(String keyName, byte[] plaintext, Map<String, String> encContext) {
        AuditHeaders hdrs = buildAuditHeaders(
                AuditHeaderOptions.builder().srcOp("kms.Encrypt").build());
        byte[] aad = SecretsKmsCrypto.canonicalAad(encContext);
        try {
            var resp = kmsClient
                    .encryptCallable()
                    .call(
                            EncryptRequest.newBuilder()
                                    .setName(keyName)
                                    .setPlaintext(ByteString.copyFrom(plaintext))
                                    .setAdditionalAuthenticatedData(ByteString.copyFrom(aad))
                                    .build(),
                            callContext(hdrs));
            return SecretsKmsCrypto.wrapGkms(keyName, resp.getCiphertext().toByteArray());
        } catch (ApiException ex) {
            throw SecretsKmsBridgeException.mapGaxException(ex, "kms");
        }
    }

    public byte[] kmsDecrypt(byte[] ciphertextBlob, Map<String, String> encContext) {
        AuditHeaders hdrs = buildAuditHeaders(
                AuditHeaderOptions.builder().srcOp("kms.Decrypt").build());
        SecretsKmsCrypto.UnwrappedGkms unwrapped;
        try {
            unwrapped = SecretsKmsCrypto.unwrapGkms(ciphertextBlob);
        } catch (IllegalArgumentException ex) {
            throw new SecretsKmsBridgeException("InvalidCiphertextException", ex.getMessage(), 400, ex);
        }
        byte[] aad = SecretsKmsCrypto.canonicalAad(encContext);
        try {
            var resp = kmsClient
                    .decryptCallable()
                    .call(
                            DecryptRequest.newBuilder()
                                    .setName(unwrapped.keyName())
                                    .setCiphertext(ByteString.copyFrom(unwrapped.ciphertext()))
                                    .setAdditionalAuthenticatedData(ByteString.copyFrom(aad))
                                    .build(),
                            callContext(hdrs));
            return resp.getPlaintext().toByteArray();
        } catch (ApiException ex) {
            throw SecretsKmsBridgeException.mapGaxException(ex, "kms");
        }
    }

    public GenerateDataKeyResult kmsGenerateDataKey(String keyName) {
        return kmsGenerateDataKey(keyName, "AES_256", Map.of());
    }

    public GenerateDataKeyResult kmsGenerateDataKey(
            String keyName, String keySpec, Map<String, String> encContext) {
        Objects.requireNonNull(keyName, "keyName must not be null");
        buildAuditHeaders(AuditHeaderOptions.builder().srcOp("kms.GenerateDataKey").build());
        int size = "AES_128".equalsIgnoreCase(keySpec == null ? "" : keySpec.trim()) ? 16 : 32;
        byte[] dek = new byte[size];
        SECURE_RANDOM.nextBytes(dek);
        byte[] ciphertextBlob = kmsEncrypt(keyName, dek, encContext);
        return new GenerateDataKeyResult(dek, ciphertextBlob, keyName);
    }

    public SignResult kmsSign(String keyName, byte[] message) {
        return kmsSign(keyName, message, "RAW", "ECDSA_SHA_256");
    }

    public SignResult kmsSign(String keyName, byte[] message, String messageType, String signingAlgorithm) {
        Objects.requireNonNull(keyName, "keyName must not be null");
        Objects.requireNonNull(message, "message must not be null");
        AuditHeaders hdrs = buildAuditHeaders(
                AuditHeaderOptions.builder().srcOp("kms.Sign").build());
        String alg = (signingAlgorithm == null || signingAlgorithm.isBlank())
                ? "ECDSA_SHA_256"
                : signingAlgorithm.trim();
        String msgType = (messageType == null || messageType.isBlank())
                ? "RAW"
                : messageType.trim().toUpperCase(Locale.ROOT);
        if (!"RAW".equals(msgType) && !"DIGEST".equals(msgType)) {
            throw new SecretsKmsBridgeException(
                    "ValidationException", "Unsupported messageType: " + messageType, 400);
        }
        Digest digest = buildKmsDigest(message, "DIGEST".equals(msgType), alg);
        try {
            AsymmetricSignResponse resp = kmsClient
                    .asymmetricSignCallable()
                    .call(
                            AsymmetricSignRequest.newBuilder()
                                    .setName(keyName)
                                    .setDigest(digest)
                                    .build(),
                            callContext(hdrs));
            return new SignResult(keyName, resp.getSignature().toByteArray(), alg);
        } catch (ApiException ex) {
            throw SecretsKmsBridgeException.mapGaxException(ex, "kms");
        }
    }

    // -------------------------------------------------------------------------
    // Azure Key Vault
    // -------------------------------------------------------------------------

    public KvSecret kvSetSecret(String name, String value) {
        Objects.requireNonNull(name, "name must not be null");
        Objects.requireNonNull(value, "value must not be null");
        AuditHeaders hdrs = buildAuditHeaders(
                AuditHeaderOptions.builder().srcOp("keyvault.SetSecret").build());
        SecretsKmsCrypto.NormalizedName norm = SecretsKmsCrypto.normalizeSecretName("kv/" + name);
        String parent = "projects/" + projectId;
        GrpcCallContext callCtx = callContext(hdrs);
        try {
            nativeClient()
                    .createSecretCallable()
                    .call(
                            CreateSecretRequest.newBuilder()
                                    .setParent(parent)
                                    .setSecretId(norm.gcpId())
                                    .setSecret(Secret.newBuilder()
                                            .setReplication(Replication.newBuilder()
                                                    .setAutomatic(Replication.Automatic.getDefaultInstance())
                                                    .build())
                                            .build())
                                    .build(),
                            callCtx);
        } catch (ApiException ex) {
            if (!(ex instanceof AlreadyExistsException)) {
                throw SecretsKmsBridgeException.mapGaxException(ex, "keyvault");
            }
        }
        try {
            nativeClient()
                    .addSecretVersionCallable()
                    .call(
                            AddSecretVersionRequest.newBuilder()
                                    .setParent(parent + "/secrets/" + norm.gcpId())
                                    .setPayload(SecretPayload.newBuilder()
                                            .setData(ByteString.copyFromUtf8(value))
                                            .build())
                                    .build(),
                            callCtx);
        } catch (ApiException ex) {
            throw SecretsKmsBridgeException.mapGaxException(ex, "keyvault");
        }
        return new KvSecret(name, value);
    }

    public KvSecret kvGetSecret(String name) {
        Objects.requireNonNull(name, "name must not be null");
        AuditHeaders hdrs = buildAuditHeaders(
                AuditHeaderOptions.builder().srcOp("keyvault.GetSecret").build());
        SecretsKmsCrypto.NormalizedName norm = SecretsKmsCrypto.normalizeSecretName("kv/" + name);
        try {
            AccessSecretVersionResponse resp = nativeClient()
                    .accessSecretVersionCallable()
                    .call(
                            AccessSecretVersionRequest.newBuilder()
                                    .setName("projects/" + projectId + "/secrets/" + norm.gcpId() + "/versions/latest")
                                    .build(),
                            callContext(hdrs));
            return new KvSecret(name, resp.getPayload().getData().toStringUtf8());
        } catch (NotFoundException ex) {
            throw new SecretsKmsBridgeException("SecretNotFound", ex.getMessage(), 404, ex);
        } catch (ApiException ex) {
            throw SecretsKmsBridgeException.mapGaxException(ex, "keyvault");
        }
    }

    public KvKey kvGetKey(String keyName) {
        Objects.requireNonNull(keyName, "keyName must not be null");
        AuditHeaders hdrs = buildAuditHeaders(
                AuditHeaderOptions.builder().srcOp("keyvault.GetKey").build());
        try {
            PublicKey pub = kmsClient
                    .getPublicKeyCallable()
                    .call(GetPublicKeyRequest.newBuilder().setName(keyName).build(), callContext(hdrs));
            return new KvKey(keyName, pub.getPem());
        } catch (NotFoundException ex) {
            throw new SecretsKmsBridgeException("KeyNotFound", ex.getMessage(), 404, ex);
        } catch (ApiException ex) {
            throw SecretsKmsBridgeException.mapGaxException(ex, "keyvault_key");
        }
    }

    public byte[] kvSign(String keyName, byte[] digest) {
        Objects.requireNonNull(keyName, "keyName must not be null");
        Objects.requireNonNull(digest, "digest must not be null");
        AuditHeaders hdrs = buildAuditHeaders(
                AuditHeaderOptions.builder().srcOp("keyvault.Sign").build());
        try {
            AsymmetricSignResponse resp = kmsClient
                    .asymmetricSignCallable()
                    .call(
                            AsymmetricSignRequest.newBuilder()
                                    .setName(keyName)
                                    .setDigest(Digest.newBuilder().setSha256(ByteString.copyFrom(digest)).build())
                                    .build(),
                            callContext(hdrs));
            return resp.getSignature().toByteArray();
        } catch (NotFoundException ex) {
            throw new SecretsKmsBridgeException("KeyNotFound", ex.getMessage(), 404, ex);
        } catch (ApiException ex) {
            throw SecretsKmsBridgeException.mapGaxException(ex, "keyvault_key");
        }
    }

    public KvCertificate kvGetCertificate(String name) {
        Objects.requireNonNull(name, "name must not be null");
        AuditHeaders hdrs = buildAuditHeaders(
                AuditHeaderOptions.builder().srcOp("keyvault.GetCertificate").build());
        SecretsKmsCrypto.NormalizedName norm = SecretsKmsCrypto.normalizeSecretName("cert/" + name);
        try {
            AccessSecretVersionResponse resp = nativeClient()
                    .accessSecretVersionCallable()
                    .call(
                            AccessSecretVersionRequest.newBuilder()
                                    .setName("projects/" + projectId + "/secrets/" + norm.gcpId() + "/versions/latest")
                                    .build(),
                            callContext(hdrs));
            byte[] cer = resp.getPayload().getData().toByteArray();
            byte[] x5t = sha1(cer);
            return new KvCertificate(name, cer, x5t);
        } catch (NotFoundException ex) {
            throw new SecretsKmsBridgeException("CertificateNotFound", ex.getMessage(), 404, ex);
        } catch (ApiException ex) {
            throw SecretsKmsBridgeException.mapGaxException(ex, "keyvault");
        }
    }

    // -------------------------------------------------------------------------
    // Azure App Configuration
    // -------------------------------------------------------------------------

    public ConfigurationSetting setConfigurationSetting(ConfigurationSetting setting) {
        return setConfigurationSetting(setting, null);
    }

    public ConfigurationSetting setConfigurationSetting(ConfigurationSetting setting, String ifMatchEtag) {
        Objects.requireNonNull(setting, "setting must not be null");
        AuditHeaders hdrs = buildAuditHeaders(
                AuditHeaderOptions.builder().srcOp("appconfig.SetConfigurationSetting").build());
        GrpcCallContext callCtx = callContext(hdrs);
        ConfigurationSetting cur = fetchAppConfigLatest(setting.key(), setting.label(), callCtx);
        if (cur != null) {
            if (cur.readOnly()) {
                throw new SecretsKmsBridgeException("Conflict", "Configuration setting is locked", 409);
            }
            if (ifMatchEtag != null && !ifMatchEtag.equals(cur.etag())) {
                throw new SecretsKmsBridgeException("PreconditionFailed", "ETag mismatch", 412);
            }
        } else if (ifMatchEtag != null) {
            throw new SecretsKmsBridgeException("PreconditionFailed", "ETag mismatch", 412);
        }
        ConfigurationSetting next = new ConfigurationSetting(
                setting.key(),
                setting.value(),
                setting.label(),
                setting.contentType(),
                UUID.randomUUID().toString().replace("-", ""),
                false,
                setting.tags());
        persistAppConfigSetting(next, cur == null, callCtx);
        return next;
    }

    public ConfigurationSetting getConfigurationSetting(String key) {
        return getConfigurationSetting(key, null, null);
    }

    public ConfigurationSetting getConfigurationSetting(String key, String label) {
        return getConfigurationSetting(key, label, null);
    }

    public ConfigurationSetting getConfigurationSetting(String key, String label, String ifNoneMatchEtag) {
        Objects.requireNonNull(key, "key must not be null");
        AuditHeaders hdrs = buildAuditHeaders(
                AuditHeaderOptions.builder().srcOp("appconfig.GetConfigurationSetting").build());
        ConfigurationSetting cur = fetchAppConfigLatest(key, label, callContext(hdrs));
        if (cur == null) {
            throw new SecretsKmsBridgeException("NotFound", "Setting '" + key + "' not found", 404);
        }
        if (ifNoneMatchEtag != null && !ifNoneMatchEtag.isEmpty() && ifNoneMatchEtag.equals(cur.etag())) {
            return null;
        }
        return cur;
    }

    public ConfigurationSetting setReadOnly(ConfigurationSetting setting, boolean readOnly) {
        Objects.requireNonNull(setting, "setting must not be null");
        return setReadOnly(setting.key(), setting.label(), readOnly);
    }

    public ConfigurationSetting setReadOnly(String key, String label, boolean readOnly) {
        Objects.requireNonNull(key, "key must not be null");
        AuditHeaders hdrs = buildAuditHeaders(
                AuditHeaderOptions.builder().srcOp("appconfig.SetReadOnly").build());
        GrpcCallContext callCtx = callContext(hdrs);
        ConfigurationSetting cur = fetchAppConfigLatest(key, label, callCtx);
        if (cur == null) {
            throw new SecretsKmsBridgeException("NotFound", "Setting '" + key + "' not found", 404);
        }
        ConfigurationSetting updated = new ConfigurationSetting(
                cur.key(),
                cur.value(),
                cur.label(),
                cur.contentType(),
                UUID.randomUUID().toString().replace("-", ""),
                readOnly,
                cur.tags());
        persistAppConfigSetting(updated, false, callCtx);
        return updated;
    }

    public boolean deleteConfigurationSetting(String key) {
        return deleteConfigurationSetting(key, null);
    }

    public boolean deleteConfigurationSetting(String key, String label) {
        Objects.requireNonNull(key, "key must not be null");
        AuditHeaders hdrs = buildAuditHeaders(
                AuditHeaderOptions.builder().srcOp("appconfig.DeleteConfigurationSetting").build());
        GrpcCallContext callCtx = callContext(hdrs);
        ConfigurationSetting cur = fetchAppConfigLatest(key, label, callCtx);
        if (cur == null) {
            return false;
        }
        if (cur.readOnly()) {
            throw new SecretsKmsBridgeException("Conflict", "Setting is locked", 409);
        }
        String secretName = appConfigSecretPath(key, label);
        try {
            nativeClient()
                    .deleteSecretCallable()
                    .call(DeleteSecretRequest.newBuilder().setName(secretName).build(), callCtx);
            return true;
        } catch (NotFoundException ex) {
            return false;
        } catch (ApiException ex) {
            throw SecretsKmsBridgeException.mapGaxException(ex, "appconfig");
        }
    }

    // -------------------------------------------------------------------------
    // Internal Helpers
    // -------------------------------------------------------------------------

    private String currentPrincipal() {
        return effectiveAuditActor().map(AuditActor::actor).filter(s -> !s.isEmpty()).orElse("anonymous");
    }

    private GrpcCallContext callContext(AuditHeaders hdrs) {
        return GrpcCallContext.createDefault().withExtraHeaders(mapListHeaders(hdrs));
    }

    private static Map<String, List<String>> mapListHeaders(AuditHeaders hdrs) {
        return Map.of("x-goog-request-reason", List.of(hdrs.requestReason()));
    }

    private static String extractVersionId(String fullVersionName) {
        if (fullVersionName != null) {
            int idx = fullVersionName.lastIndexOf("/versions/");
            if (idx >= 0) {
                return fullVersionName.substring(idx + "/versions/".length());
            }
        }
        return UUID.randomUUID().toString();
    }

    private static String stripLeadingSlashes(String raw) {
        int i = 0;
        while (i < raw.length() && raw.charAt(i) == '/') {
            i++;
        }
        return raw.substring(i);
    }

    private static Digest buildKmsDigest(byte[] message, boolean isDigest, String signingAlgorithm) {
        String upper = signingAlgorithm.toUpperCase(Locale.ROOT);
        try {
            if (upper.contains("512")) {
                byte[] d = isDigest ? message : MessageDigest.getInstance("SHA-512").digest(message);
                return Digest.newBuilder().setSha512(ByteString.copyFrom(d)).build();
            }
            if (upper.contains("384")) {
                byte[] d = isDigest ? message : MessageDigest.getInstance("SHA-384").digest(message);
                return Digest.newBuilder().setSha384(ByteString.copyFrom(d)).build();
            }
            byte[] d = isDigest ? message : MessageDigest.getInstance("SHA-256").digest(message);
            return Digest.newBuilder().setSha256(ByteString.copyFrom(d)).build();
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private static byte[] sha1(byte[] data) {
        try {
            return MessageDigest.getInstance("SHA-1").digest(data);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private static String encodeCachedParameter(ParameterInfo info) {
        ObjectNode node = JSON.createObjectNode();
        node.put("type", info.type());
        node.put("value", info.value());
        node.put("version", info.version());
        try {
            return JSON.writeValueAsString(node);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }

    private static ParameterInfo decodeCachedParameter(String name, String encoded) {
        try {
            JsonNode node = JSON.readTree(encoded);
            return new ParameterInfo(
                    name,
                    node.path("type").asText("String"),
                    node.path("value").asText(""),
                    node.path("version").asInt(1));
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Corrupt cached SSM parameter", e);
        }
    }

    private String appConfigSecretPath(String key, String label) {
        return "projects/" + projectId + "/secrets/" + SecretsKmsCrypto.appConfigSecretId(key, label);
    }

    private ConfigurationSetting fetchAppConfigLatest(String key, String label, GrpcCallContext callCtx) {
        String name = appConfigSecretPath(key, label) + "/versions/latest";
        AccessSecretVersionResponse resp;
        try {
            resp = nativeClient()
                    .accessSecretVersionCallable()
                    .call(AccessSecretVersionRequest.newBuilder().setName(name).build(), callCtx);
        } catch (NotFoundException ex) {
            return null;
        } catch (ApiException ex) {
            throw SecretsKmsBridgeException.mapGaxException(ex, "appconfig");
        }
        String raw = resp.getPayload().getData().toStringUtf8();
        try {
            JsonNode node = JSON.readTree(raw);
            String k = node.path("key").asText(key);
            String v = node.path("value").asText("");
            JsonNode lblNode = node.get("label");
            String lbl = (lblNode != null && !lblNode.isNull()) ? lblNode.asText() : null;
            String ct = node.hasNonNull("contentType")
                    ? node.get("contentType").asText()
                    : node.path("content_type").asText("text/plain");
            String etag = node.path("etag").asText("");
            boolean readOnly = node.has("readOnly")
                    ? node.get("readOnly").asBoolean(false)
                    : (node.has("read_only")
                            ? node.get("read_only").asBoolean(false)
                            : node.path("isReadOnly").asBoolean(false));
            Map<String, String> tags = new LinkedHashMap<>();
            JsonNode tagsNode = node.get("tags");
            if (tagsNode != null && tagsNode.isObject()) {
                tagsNode.properties().forEach(e -> tags.put(e.getKey(), e.getValue().asText()));
            }
            return new ConfigurationSetting(k, v, lbl, ct, etag, readOnly, tags);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Malformed App Configuration JSON payload", ex);
        }
    }

    private void createAppConfigContainer(ConfigurationSetting setting, GrpcCallContext callCtx) {
        Secret.Builder sb = Secret.newBuilder()
                .setReplication(Replication.newBuilder()
                        .setAutomatic(Replication.Automatic.getDefaultInstance())
                        .build())
                .putLabels("bridge_locked", setting.readOnly() ? "true" : "false");
        if (setting.label() != null && !setting.label().isEmpty()) {
            sb.putLabels("appconfig_label", sanitizeLabelValue(setting.label()));
        }
        try {
            nativeClient()
                    .createSecretCallable()
                    .call(
                            CreateSecretRequest.newBuilder()
                                    .setParent("projects/" + projectId)
                                    .setSecretId(SecretsKmsCrypto.appConfigSecretId(setting.key(), setting.label()))
                                    .setSecret(sb.build())
                                    .build(),
                            callCtx);
        } catch (ApiException ex) {
            if (!(ex instanceof AlreadyExistsException)) {
                throw SecretsKmsBridgeException.mapGaxException(ex, "appconfig");
            }
        }
    }

    private void persistAppConfigSetting(
            ConfigurationSetting setting, boolean ensureSecret, GrpcCallContext callCtx) {
        if (ensureSecret) {
            createAppConfigContainer(setting, callCtx);
        }
        ObjectNode doc = JSON.createObjectNode();
        doc.put("key", setting.key());
        doc.put("value", setting.value());
        if (setting.label() == null) {
            doc.putNull("label");
        } else {
            doc.put("label", setting.label());
        }
        doc.put("contentType", setting.contentType());
        doc.put("etag", setting.etag());
        doc.put("readOnly", setting.readOnly());
        ObjectNode tagsNode = doc.putObject("tags");
        setting.tags().forEach(tagsNode::put);

        byte[] payloadBytes;
        try {
            payloadBytes = JSON.writeValueAsBytes(doc);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
        String parent = appConfigSecretPath(setting.key(), setting.label());
        AddSecretVersionRequest req = AddSecretVersionRequest.newBuilder()
                .setParent(parent)
                .setPayload(SecretPayload.newBuilder().setData(ByteString.copyFrom(payloadBytes)).build())
                .build();
        try {
            nativeClient().addSecretVersionCallable().call(req, callCtx);
        } catch (NotFoundException ex) {
            if (ensureSecret) {
                throw SecretsKmsBridgeException.mapGaxException(ex, "appconfig");
            }
            createAppConfigContainer(setting, callCtx);
            try {
                nativeClient().addSecretVersionCallable().call(req, callCtx);
            } catch (ApiException retryEx) {
                throw SecretsKmsBridgeException.mapGaxException(retryEx, "appconfig");
            }
        } catch (ApiException ex) {
            throw SecretsKmsBridgeException.mapGaxException(ex, "appconfig");
        }
    }

    private static String sanitizeLabelValue(String label) {
        String lower = label.toLowerCase(Locale.ROOT);
        StringBuilder sb = new StringBuilder(Math.min(lower.length(), 63));
        for (int i = 0; i < lower.length() && sb.length() < 63; i++) {
            char c = lower.charAt(i);
            if ((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' || c == '_') {
                sb.append(c);
            } else {
                sb.append('_');
            }
        }
        return sb.toString();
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
            Map<String, Instant> deletions = new ConcurrentHashMap<>();
            Map<String, String> pTypes = new ConcurrentHashMap<>();
            if (smClient != null && kmsClient != null) {
                return new SecretsKmsBridgeClient(
                        smClient, kmsClient, null, false, resolvedProjectId, mode, boundActor, c, deletions, pTypes);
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
                return new SecretsKmsBridgeClient(
                        sm, kms, ch, true, resolvedProjectId, mode, boundActor, c, deletions, pTypes);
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
