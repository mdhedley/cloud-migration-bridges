using System.Security.Cryptography;
using System.Text;
using CloudMigrationBridges.Core;
using CloudMigrationBridges.SecretsConfigKms;
using Google.Cloud.Kms.V1;
using Google.Cloud.SecretManager.V1;
using Google.Protobuf;
using Google.Protobuf.WellKnownTypes;
using Grpc.Core;
using Xunit;

namespace CloudMigrationBridges.SecretsConfigKms.Tests;

public class SecretsKmsBridgeClientTests
{
    private sealed class SecretVersionEntry
    {
        public int VersionNumber { get; init; }
        public ByteString Payload { get; init; } = ByteString.Empty;
        public SecretVersion.Types.State State { get; init; } = SecretVersion.Types.State.Enabled;
    }

    private sealed class SecretState
    {
        public Secret Secret { get; set; } = new();
        public List<SecretVersionEntry> Versions { get; } = new();
    }

    private sealed class RecordingCallInvoker : CallInvoker
    {
        private readonly object _lock = new();
        private readonly Dictionary<string, SecretState> _secrets = new(StringComparer.Ordinal);
        private readonly Dictionary<string, ECDsa> _asymmetricKeys = new(StringComparer.Ordinal);

        public List<(string Method, string Reason)> Calls { get; } = new();
        public List<(string KeyName, Digest.DigestOneofCase DigestCase, int DigestLength)> SignCalls { get; } = new();

        public void SeedSecret(string projectId, string secretId, string value)
        {
            var (_, gcpId) = SecretsKmsCrypto.NormalizeSecretName(secretId);
            string path = $"projects/{projectId}/secrets/{gcpId}";
            lock (_lock)
            {
                var state = new SecretState
                {
                    Secret = new Secret
                    {
                        Name = path,
                        Replication = new Replication { Automatic = new Replication.Types.Automatic() },
                    },
                };
                state.Versions.Add(new SecretVersionEntry
                {
                    VersionNumber = 1,
                    Payload = ByteString.CopyFromUtf8(value),
                    State = SecretVersion.Types.State.Enabled,
                });
                _secrets[path] = state;
            }
        }

        public void SeedRawBytesSecret(string projectId, string secretId, byte[] rawBytes)
        {
            var (_, gcpId) = SecretsKmsCrypto.NormalizeSecretName(secretId);
            string path = $"projects/{projectId}/secrets/{gcpId}";
            lock (_lock)
            {
                var state = new SecretState
                {
                    Secret = new Secret
                    {
                        Name = path,
                        Replication = new Replication { Automatic = new Replication.Types.Automatic() },
                    },
                };
                state.Versions.Add(new SecretVersionEntry
                {
                    VersionNumber = 1,
                    Payload = ByteString.CopyFrom(rawBytes),
                    State = SecretVersion.Types.State.Enabled,
                });
                _secrets[path] = state;
            }
        }

        public override TResponse BlockingUnaryCall<TRequest, TResponse>(
            Method<TRequest, TResponse> method,
            string? host,
            CallOptions options,
            TRequest request)
        {
            string reason = options.Headers?.GetValue("x-goog-request-reason") ?? string.Empty;
            lock (_lock)
            {
                Calls.Add((method.Name, reason));
            }

            if (request is CreateSecretRequest createReq)
            {
                string path = $"{createReq.Parent}/secrets/{createReq.SecretId}";
                lock (_lock)
                {
                    if (_secrets.ContainsKey(path))
                    {
                        throw new RpcException(new Status(StatusCode.AlreadyExists, $"Secret {path} already exists"));
                    }
                    Secret stored = createReq.Secret?.Clone() ?? new Secret();
                    stored.Name = path;
                    _secrets[path] = new SecretState { Secret = stored };
                    return (TResponse)(object)stored.Clone();
                }
            }

            if (request is AddSecretVersionRequest addReq)
            {
                lock (_lock)
                {
                    if (!_secrets.TryGetValue(addReq.Parent, out SecretState? state))
                    {
                        throw new RpcException(new Status(StatusCode.NotFound, $"Secret {addReq.Parent} not found"));
                    }
                    int nextVer = state.Versions.Count == 0 ? 1 : state.Versions[^1].VersionNumber + 1;
                    state.Versions.Add(new SecretVersionEntry
                    {
                        VersionNumber = nextVer,
                        Payload = addReq.Payload?.Data ?? ByteString.Empty,
                        State = SecretVersion.Types.State.Enabled,
                    });
                    var sv = new SecretVersion
                    {
                        Name = $"{addReq.Parent}/versions/{nextVer}",
                        State = SecretVersion.Types.State.Enabled,
                    };
                    return (TResponse)(object)sv;
                }
            }

            if (request is GetSecretRequest getSecretReq)
            {
                if (getSecretReq.Name.Contains("restricted-meta", StringComparison.Ordinal))
                {
                    throw new RpcException(new Status(StatusCode.PermissionDenied, "iam.secrets.get denied"));
                }
                lock (_lock)
                {
                    if (!_secrets.TryGetValue(getSecretReq.Name, out SecretState? state))
                    {
                        throw new RpcException(new Status(StatusCode.NotFound, $"Secret {getSecretReq.Name} not found"));
                    }
                    return (TResponse)(object)state.Secret.Clone();
                }
            }

            if (request is ListSecretVersionsRequest listReq)
            {
                lock (_lock)
                {
                    if (!_secrets.TryGetValue(listReq.Parent, out SecretState? state))
                    {
                        throw new RpcException(new Status(StatusCode.NotFound, $"Secret {listReq.Parent} not found"));
                    }
                    var resp = new ListSecretVersionsResponse();
                    foreach (SecretVersionEntry entry in state.Versions)
                    {
                        resp.Versions.Add(new SecretVersion
                        {
                            Name = $"{listReq.Parent}/versions/{entry.VersionNumber}",
                            State = entry.State,
                        });
                    }
                    return (TResponse)(object)resp;
                }
            }

            if (request is AccessSecretVersionRequest accessReq)
            {
                if (accessReq.Name.Contains("/restricted/", StringComparison.Ordinal))
                {
                    throw new RpcException(new Status(StatusCode.PermissionDenied, "iam denied"));
                }
                const string marker = "/versions/";
                int idx = accessReq.Name.LastIndexOf(marker, StringComparison.Ordinal);
                if (idx < 0)
                {
                    throw new RpcException(new Status(StatusCode.InvalidArgument, "invalid version resource name"));
                }
                string secretPath = accessReq.Name[..idx];
                string verRef = accessReq.Name[(idx + marker.Length)..];
                lock (_lock)
                {
                    if (!_secrets.TryGetValue(secretPath, out SecretState? state) || state.Versions.Count == 0)
                    {
                        throw new RpcException(new Status(StatusCode.NotFound, $"Secret {secretPath} not found"));
                    }
                    SecretVersionEntry? match = null;
                    if (string.Equals(verRef, "latest", StringComparison.Ordinal))
                    {
                        for (int i = state.Versions.Count - 1; i >= 0; i--)
                        {
                            if (state.Versions[i].State == SecretVersion.Types.State.Enabled)
                            {
                                match = state.Versions[i];
                                break;
                            }
                        }
                    }
                    else if (int.TryParse(verRef, out int num))
                    {
                        match = state.Versions.FirstOrDefault(v => v.VersionNumber == num);
                    }
                    if (match is null || match.State != SecretVersion.Types.State.Enabled)
                    {
                        throw new RpcException(new Status(StatusCode.NotFound, $"Version {accessReq.Name} not found"));
                    }
                    return (TResponse)(object)new AccessSecretVersionResponse
                    {
                        Name = $"{secretPath}/versions/{match.VersionNumber}",
                        Payload = new SecretPayload { Data = match.Payload },
                    };
                }
            }

            if (request is UpdateSecretRequest updReq)
            {
                if (updReq.Secret.Name.Contains("readonly-labels", StringComparison.Ordinal)
                    && updReq.UpdateMask?.Paths.Contains("labels") == true)
                {
                    throw new RpcException(new Status(StatusCode.PermissionDenied, "iam.secrets.update denied"));
                }
                lock (_lock)
                {
                    if (!_secrets.TryGetValue(updReq.Secret.Name, out SecretState? state))
                    {
                        throw new RpcException(new Status(StatusCode.NotFound, $"Secret {updReq.Secret.Name} not found"));
                    }
                    if (updReq.UpdateMask?.Paths.Contains("expire_time") == true)
                    {
                        state.Secret.ExpireTime = updReq.Secret.ExpireTime;
                    }
                    if (updReq.UpdateMask?.Paths.Contains("labels") == true)
                    {
                        state.Secret.Labels.Clear();
                        foreach (var kv in updReq.Secret.Labels)
                        {
                            state.Secret.Labels[kv.Key] = kv.Value;
                        }
                    }
                    return (TResponse)(object)state.Secret.Clone();
                }
            }

            if (request is DeleteSecretRequest delReq)
            {
                lock (_lock)
                {
                    if (!_secrets.Remove(delReq.Name))
                    {
                        throw new RpcException(new Status(StatusCode.NotFound, $"Secret {delReq.Name} not found"));
                    }
                    return (TResponse)(object)new Empty();
                }
            }

            if (request is EncryptRequest encReq)
            {
                byte[] key = SHA256.HashData(Encoding.UTF8.GetBytes(encReq.Name));
                byte[] nonce = RandomNumberGenerator.GetBytes(AesGcm.NonceByteSizes.MaxSize);
                byte[] plaintext = encReq.Plaintext.ToByteArray();
                byte[] ciphertext = new byte[plaintext.Length];
                byte[] tag = new byte[AesGcm.TagByteSizes.MaxSize];
                byte[] aad = encReq.AdditionalAuthenticatedData.ToByteArray();
                using var aes = new AesGcm(key, AesGcm.TagByteSizes.MaxSize);
                aes.Encrypt(nonce, plaintext, ciphertext, tag, aad);
                byte[] combined = new byte[nonce.Length + tag.Length + ciphertext.Length];
                nonce.CopyTo(combined, 0);
                tag.CopyTo(combined, nonce.Length);
                ciphertext.CopyTo(combined, nonce.Length + tag.Length);
                return (TResponse)(object)new EncryptResponse
                {
                    Name = encReq.Name,
                    Ciphertext = ByteString.CopyFrom(combined),
                };
            }

            if (request is DecryptRequest decReq)
            {
                byte[] combined = decReq.Ciphertext.ToByteArray();
                int nonceLen = AesGcm.NonceByteSizes.MaxSize;
                int tagLen = AesGcm.TagByteSizes.MaxSize;
                if (combined.Length < nonceLen + tagLen)
                {
                    throw new RpcException(new Status(StatusCode.InvalidArgument, "ciphertext too short"));
                }
                byte[] key = SHA256.HashData(Encoding.UTF8.GetBytes(decReq.Name));
                ReadOnlySpan<byte> span = combined;
                ReadOnlySpan<byte> nonce = span[..nonceLen];
                ReadOnlySpan<byte> tag = span.Slice(nonceLen, tagLen);
                ReadOnlySpan<byte> ct = span[(nonceLen + tagLen)..];
                byte[] plaintext = new byte[ct.Length];
                byte[] aad = decReq.AdditionalAuthenticatedData.ToByteArray();
                try
                {
                    using var aes = new AesGcm(key, tagLen);
                    aes.Decrypt(nonce, ct, tag, plaintext, aad);
                }
                catch (CryptographicException ex)
                {
                    throw new RpcException(new Status(StatusCode.InvalidArgument, $"decryption failed: {ex.Message}"));
                }
                return (TResponse)(object)new DecryptResponse
                {
                    Plaintext = ByteString.CopyFrom(plaintext),
                };
            }

            if (request is AsymmetricSignRequest signReq)
            {
                if (signReq.Name.Contains("missing", StringComparison.Ordinal))
                {
                    throw new RpcException(new Status(StatusCode.NotFound, $"Key {signReq.Name} not found"));
                }
                byte[] hash = signReq.Digest.DigestCase switch
                {
                    Digest.DigestOneofCase.Sha512 when signReq.Digest.Sha512.Length == 64 =>
                        signReq.Digest.Sha512.ToByteArray(),
                    Digest.DigestOneofCase.Sha384 when signReq.Digest.Sha384.Length == 48 =>
                        signReq.Digest.Sha384.ToByteArray(),
                    Digest.DigestOneofCase.Sha256 when signReq.Digest.Sha256.Length == 32 =>
                        signReq.Digest.Sha256.ToByteArray(),
                    _ => throw new RpcException(
                        new Status(StatusCode.InvalidArgument, $"Invalid digest {signReq.Digest.DigestCase}")),
                };
                lock (_lock)
                {
                    SignCalls.Add((signReq.Name, signReq.Digest.DigestCase, hash.Length));
                }
                ECDsa ecdsa = GetOrCreateEcdsa(signReq.Name);
                byte[] sig = ecdsa.SignHash(hash, DSASignatureFormat.Rfc3279DerSequence);
                return (TResponse)(object)new AsymmetricSignResponse
                {
                    Name = signReq.Name,
                    Signature = ByteString.CopyFrom(sig),
                };
            }

            if (request is GetPublicKeyRequest pubReq)
            {
                if (pubReq.Name.Contains("missing", StringComparison.Ordinal))
                {
                    throw new RpcException(new Status(StatusCode.NotFound, $"Key {pubReq.Name} not found"));
                }
                ECDsa ecdsa = GetOrCreateEcdsa(pubReq.Name);
                return (TResponse)(object)new PublicKey
                {
                    Name = pubReq.Name,
                    Pem = ecdsa.ExportSubjectPublicKeyInfoPem(),
                };
            }

            throw new NotSupportedException($"Unexpected RPC {method.FullName}");
        }

        private ECDsa GetOrCreateEcdsa(string keyName)
        {
            lock (_lock)
            {
                if (!_asymmetricKeys.TryGetValue(keyName, out ECDsa? ecdsa))
                {
                    ECCurve curve = keyName.Contains("512", StringComparison.Ordinal)
                        ? ECCurve.NamedCurves.nistP521
                        : keyName.Contains("384", StringComparison.Ordinal)
                            ? ECCurve.NamedCurves.nistP384
                            : ECCurve.NamedCurves.nistP256;
                    ecdsa = ECDsa.Create(curve);
                    _asymmetricKeys[keyName] = ecdsa;
                }
                return ecdsa;
            }
        }

        public override AsyncUnaryCall<TResponse> AsyncUnaryCall<TRequest, TResponse>(
            Method<TRequest, TResponse> method,
            string? host,
            CallOptions options,
            TRequest request)
        {
            try
            {
                TResponse response = BlockingUnaryCall(method, host, options, request);
                return new AsyncUnaryCall<TResponse>(
                    Task.FromResult(response),
                    Task.FromResult(new Metadata()),
                    static () => Status.DefaultSuccess,
                    static () => new Metadata(),
                    static () => { });
            }
            catch (RpcException ex)
            {
                return new AsyncUnaryCall<TResponse>(
                    Task.FromException<TResponse>(ex),
                    Task.FromResult(new Metadata()),
                    () => ex.Status,
                    () => ex.Trailers,
                    static () => { });
            }
        }

        public override AsyncServerStreamingCall<TResponse> AsyncServerStreamingCall<TRequest, TResponse>(
            Method<TRequest, TResponse> method, string? host, CallOptions options, TRequest request) =>
            throw new NotSupportedException();

        public override AsyncClientStreamingCall<TRequest, TResponse> AsyncClientStreamingCall<TRequest, TResponse>(
            Method<TRequest, TResponse> method, string? host, CallOptions options) =>
            throw new NotSupportedException();

        public override AsyncDuplexStreamingCall<TRequest, TResponse> AsyncDuplexStreamingCall<TRequest, TResponse>(
            Method<TRequest, TResponse> method, string? host, CallOptions options) =>
            throw new NotSupportedException();
    }

    private static (SecretsKmsBridgeClient Client, RecordingCallInvoker Invoker) CreateClient(
        string projectId = "test-project",
        AuditActor? actor = null)
    {
        var invoker = new RecordingCallInvoker();
        var sm = new SecretManagerServiceClientBuilder { CallInvoker = invoker }.Build();
        var kms = new KeyManagementServiceClientBuilder { CallInvoker = invoker }.Build();
        var client = new SecretsKmsBridgeClient(sm, kms, projectId, boundAuditActor: actor);
        return (client, invoker);
    }

    [Fact]
    public void CanonicalAadGkmsAndPrincipalCacheIsolationWork()
    {
        byte[] a1 = SecretsKmsCrypto.CanonicalAad(new Dictionary<string, string> { ["z"] = "2", ["a"] = "1" });
        byte[] a2 = SecretsKmsCrypto.CanonicalAad(new Dictionary<string, string> { ["a"] = "1", ["z"] = "2" });
        Assert.Equal(a1, a2);
        Assert.Equal("{\"a\":\"1\",\"z\":\"2\"}", Encoding.UTF8.GetString(a1));

        byte[] rfc8785 = SecretsKmsCrypto.CanonicalAad(new Dictionary<string, string>
        {
            ["utf8"] = "café-€-🚀",
            ["expr"] = "a<b&c+d'e>f",
        });
        Assert.Equal("{\"expr\":\"a<b&c+d'e>f\",\"utf8\":\"café-€-🚀\"}", Encoding.UTF8.GetString(rfc8785));

        byte[] wrapped = SecretsKmsCrypto.WrapGkms("k1", new byte[] { 1, 2, 3 });
        var (key, ct) = SecretsKmsCrypto.UnwrapGkms(wrapped);
        Assert.Equal("k1", key);
        Assert.Equal(new byte[] { 1, 2, 3 }, ct);
        Assert.Throws<FormatException>(() => SecretsKmsCrypto.UnwrapGkms(new byte[] { 1, 2, 3 }));

        var cache = new PrincipalCache<string>(new byte[32]);
        long gen = cache.Generation("secretsmanager", "e2e/tenant-a-secret");
        Assert.True(cache.SetIfGeneration("tenant-a@corp.com", "secretsmanager", "e2e/tenant-a-secret", "val-a", gen, "AWSCURRENT"));
        Assert.Equal(1, cache.TrackedKeyCount("secretsmanager", "e2e/tenant-a-secret"));
        Assert.True(cache.TryGet("tenant-a@corp.com", "secretsmanager", "e2e/tenant-a-secret", out string? hit, "AWSCURRENT"));
        Assert.Equal("val-a", hit);
        Assert.False(cache.TryGet("tenant-b@corp.com", "secretsmanager", "e2e/tenant-a-secret", out _, "AWSCURRENT"));
        cache.InvalidateResource("secretsmanager", "e2e/tenant-a-secret");
        Assert.False(cache.SetIfGeneration("tenant-a@corp.com", "secretsmanager", "e2e/tenant-a-secret", "stale", gen, "AWSCURRENT"));
        Assert.False(cache.TryGet("tenant-a@corp.com", "secretsmanager", "e2e/tenant-a-secret", out _, "AWSCURRENT"));
    }

    [Fact]
    public void AppConfigSecretIdMatchesCanonicalEncodingAndTruncation()
    {
        Assert.Equal("appconfig_--_app_2e_port__nolbl__", SecretsKmsCrypto.AppConfigSecretId("app.port"));
        Assert.Equal("appconfig_--_db_3a_host__lbl__prod-us-1", SecretsKmsCrypto.AppConfigSecretId("db:host", "prod-us-1"));
        Assert.Equal("appconfig_--_k__nolbl__", SecretsKmsCrypto.AppConfigSecretId("k", ""));

        string longKey = new('a', 300);
        string truncated = SecretsKmsCrypto.AppConfigSecretId(longKey, "v1");
        Assert.Equal(248, truncated.Length);
        Assert.True(truncated.Length <= 255);
        Assert.NotEqual(truncated, SecretsKmsCrypto.AppConfigSecretId(longKey + "x", "v1"));
    }

    [Fact]
    public void DelegatesAuthToServerAndPropagatesAuditHeaders()
    {
        var (baseClient, invoker) = CreateClient();
        using var _base = baseClient;
        invoker.SeedSecret("test-project", "e2e/tenant-a-secret", "server-val");
        invoker.SeedSecret("test-project", "e2e/tenant-a-soft", "soft-val");
        using var caller = baseClient.ForAuditActor(new AuditActor { Actor = "tenant-analytics-denied@corp.com" });

        // Non-matching or "denied"-substring actors reach the server instead of being denied client-side.
        Assert.Equal("server-val", caller.GetSecretValue("e2e/tenant-a-secret"));
        Assert.Throws<UnauthorizedAccessException>(() => caller.GetSecretValue("restricted"));
        caller.DeleteSecret("e2e/tenant-a-secret", forceDelete: true);
        caller.DeleteSecret("e2e/tenant-a-soft", forceDelete: false, recoveryWindowInDays: 14);

        Assert.Contains(invoker.Calls, c => c.Method == "AccessSecretVersion" && c.Reason.Contains("tenant-analytics-denied@corp.com", StringComparison.Ordinal));
        Assert.Contains(invoker.Calls, c => c.Method == "DeleteSecret" && c.Reason.Contains("tenant-analytics-denied@corp.com", StringComparison.Ordinal));
        Assert.Contains(invoker.Calls, c => c.Method == "UpdateSecret" && c.Reason.Contains("tenant-analytics-denied@corp.com", StringComparison.Ordinal));
    }

    [Fact]
    public void DoubleDisposeAndOfflineValidationWork()
    {
        using var baseClient = SecretsKmsBridgeClient.CreateOfflineUnauthenticated("test-project", "127.0.0.1:1");
        using var caller = baseClient.ForAuditActor(new AuditActor { Actor = "tenant-b-denied@corp.com" });
        Assert.Throws<RpcException>(() => caller.GetSecretValue("e2e/tenant-a-secret"));

        Assert.Throws<ArgumentException>(() => SecretsKmsBridgeClient.CreateOfflineUnauthenticated("", "127.0.0.1:1"));
        Assert.Throws<ArgumentException>(() => SecretsKmsBridgeClient.CreateOfflineUnauthenticated("test-project", ""));

        caller.Dispose();
        caller.Dispose();
        Assert.Throws<ObjectDisposedException>(() => caller.GetSecretValue("e2e/tenant-a-secret"));
        baseClient.Dispose();
        baseClient.Dispose();
    }

    [Fact]
    public async Task SecretsManagerSyncAndAsyncParityWorks()
    {
        var (baseClient, invoker) = CreateClient();
        using var _base = baseClient;
        using var actorA = baseClient.ForAuditActor(new AuditActor { Actor = "svc-a@corp.com", Cloud = "aws", Reason = "sm-sync" });
        using var actorB = baseClient.ForAuditActor(new AuditActor { Actor = "svc-b@corp.com", Cloud = "aws", Reason = "sm-async" });

        // Sync flow
        CreateSecretResult created = actorA.CreateSecret("/prod/db/pass", "v1-secret", "db pass");
        Assert.Equal("/prod/db/pass", created.Name);
        Assert.Equal("1", created.VersionId);
        Assert.Contains("/prod/db/pass", created.Arn, StringComparison.Ordinal);

        var dupEx = Assert.Throws<SecretsKmsBridgeException>(() => actorA.CreateSecret("/prod/db/pass", "v1"));
        Assert.Equal("ResourceExistsException", dupEx.Code);

        var missingPrev = Assert.Throws<SecretsKmsBridgeException>(() =>
            actorA.GetSecretValue("/prod/db/pass", null, "AWSPREVIOUS"));
        Assert.Equal("ResourceNotFoundException", missingPrev.Code);

        PutSecretValueResult put2 = actorA.PutSecretValue("/prod/db/pass", "v2-secret");
        Assert.Equal("2", put2.VersionId);

        Assert.Equal("v2-secret", actorA.GetSecretValue("/prod/db/pass"));
        Assert.Equal("v1-secret", actorA.GetSecretValue("/prod/db/pass", null, "AWSPREVIOUS"));
        Assert.Equal("v1-secret", actorA.GetSecretValue("/prod/db/pass", "1", null));

        // Soft delete shared across ForAuditActor clones
        var badWindow = Assert.Throws<SecretsKmsBridgeException>(() =>
            actorA.DeleteSecret("/prod/db/pass", forceDelete: false, recoveryWindowInDays: 3));
        Assert.Equal("InvalidParameterException", badWindow.Code);

        actorA.DeleteSecret("/prod/db/pass", forceDelete: false, recoveryWindowInDays: 10);
        var blockedGet = await Assert.ThrowsAsync<SecretsKmsBridgeException>(() =>
            actorB.GetSecretValueAsync("/prod/db/pass"));
        Assert.Equal("InvalidRequestException", blockedGet.Code);
        var blockedPut = await Assert.ThrowsAsync<SecretsKmsBridgeException>(() =>
            actorB.PutSecretValueAsync("/prod/db/pass", "v3"));
        Assert.Equal("InvalidRequestException", blockedPut.Code);

        // Restore async + read async + put async + force delete async
        RestoreSecretResult restored = await actorB.RestoreSecretAsync("/prod/db/pass");
        Assert.Equal("/prod/db/pass", restored.Name);
        Assert.Equal("v2-secret", await actorB.GetSecretValueAsync("/prod/db/pass"));

        PutSecretValueResult put3 = await actorB.PutSecretValueAsync("/prod/db/pass", "v3-secret");
        Assert.Equal("3", put3.VersionId);
        Assert.Equal("v3-secret", await actorB.GetSecretValueAsync("/prod/db/pass"));
        Assert.Equal("v2-secret", await actorB.GetSecretValueAsync("/prod/db/pass", null, "AWSPREVIOUS"));

        await actorB.DeleteSecretAsync("/prod/db/pass", forceDelete: true);
        var gone = await Assert.ThrowsAsync<SecretsKmsBridgeException>(() =>
            actorB.GetSecretValueAsync("/prod/db/pass"));
        Assert.Equal("ResourceNotFoundException", gone.Code);

        // Async CreateSecret + sync RestoreSecret
        CreateSecretResult createdAsync = await actorB.CreateSecretAsync("/prod/async/key", "async-v1");
        Assert.Equal("1", createdAsync.VersionId);
        actorA.DeleteSecret("/prod/async/key", forceDelete: false, recoveryWindowInDays: 7);
        RestoreSecretResult syncRestored = actorA.RestoreSecret("/prod/async/key");
        Assert.Equal("/prod/async/key", syncRestored.Name);
        Assert.Equal("async-v1", actorA.GetSecretValue("/prod/async/key"));

        Assert.Contains(invoker.Calls, c => c.Method == "CreateSecret" && c.Reason.Contains("svc-a@corp.com", StringComparison.Ordinal));
        Assert.Contains(invoker.Calls, c => c.Method == "CreateSecret" && c.Reason.Contains("svc-b@corp.com", StringComparison.Ordinal));
    }

    [Fact]
    public async Task SsmSyncAndAsyncParityAndSecureStringHardeningWork()
    {
        var (baseClient, invoker) = CreateClient();
        using var _base = baseClient;
        using var writer = baseClient.ForAuditActor(new AuditActor { Actor = "ssm-writer@corp.com" });

        PutParameterResult p1 = writer.PutParameter("/app/url", "https://example.test", "String", overwrite: false);
        Assert.Equal(1, p1.Version);
        Assert.Equal("Standard", p1.Tier);

        var existsEx = Assert.Throws<SecretsKmsBridgeException>(() =>
            writer.PutParameter("/app/url", "other", "String", overwrite: false));
        Assert.Equal("ParameterAlreadyExists", existsEx.Code);

        await writer.PutParameterAsync("/app/url", "https://updated.test", "String", overwrite: true);
        ParameterInfo gotSync = writer.GetParameter("/app/url");
        Assert.Equal("https://updated.test", gotSync.Value);
        Assert.Equal("String", gotSync.Type);

        // SecureString written with writer, read from a cold client sharing the same invoker
        await writer.PutParameterAsync("/app/token", "s3cr3t-token", "SecureString", overwrite: false);
        var sm2 = new SecretManagerServiceClientBuilder { CallInvoker = invoker }.Build();
        var kms2 = new KeyManagementServiceClientBuilder { CallInvoker = invoker }.Build();
        using var coldClient = new SecretsKmsBridgeClient(sm2, kms2, "test-project",
            boundAuditActor: new AuditActor { Actor = "ssm-reader@corp.com" });

        var secDenied = Assert.Throws<SecretsKmsBridgeException>(() =>
            coldClient.GetParameter("/app/token", withDecryption: false));
        Assert.Equal("UnsupportedOperationException", secDenied.Code);

        var secDeniedAsync = await Assert.ThrowsAsync<SecretsKmsBridgeException>(() =>
            coldClient.GetParameterAsync("/app/token", withDecryption: false));
        Assert.Equal("UnsupportedOperationException", secDeniedAsync.Code);

        ParameterInfo decAsync = await coldClient.GetParameterAsync("/app/token", withDecryption: true);
        Assert.Equal("s3cr3t-token", decAsync.Value);
        Assert.Equal("SecureString", decAsync.Type);

        // Fresh cold clients calling withDecryption: true directly (before any withDecryption: false call)
        // must still report Type="SecureString" and cache the discovered type.
        var sm3 = new SecretManagerServiceClientBuilder { CallInvoker = invoker }.Build();
        var kms3 = new KeyManagementServiceClientBuilder { CallInvoker = invoker }.Build();
        using var coldSync = new SecretsKmsBridgeClient(sm3, kms3, "test-project",
            boundAuditActor: new AuditActor { Actor = "ssm-cold-sync@corp.com" });
        ParameterInfo coldSyncInfo = coldSync.GetParameter("/app/token", withDecryption: true);
        Assert.Equal("SecureString", coldSyncInfo.Type);
        Assert.Equal("s3cr3t-token", coldSyncInfo.Value);
        Assert.Throws<SecretsKmsBridgeException>(() => coldSync.GetParameter("/app/token", withDecryption: false));

        var sm4 = new SecretManagerServiceClientBuilder { CallInvoker = invoker }.Build();
        var kms4 = new KeyManagementServiceClientBuilder { CallInvoker = invoker }.Build();
        using var coldAsync = new SecretsKmsBridgeClient(sm4, kms4, "test-project",
            boundAuditActor: new AuditActor { Actor = "ssm-cold-async@corp.com" });
        ParameterInfo coldAsyncInfo = await coldAsync.GetParameterAsync("/app/token", withDecryption: true);
        Assert.Equal("SecureString", coldAsyncInfo.Type);
        Assert.Equal("s3cr3t-token", coldAsyncInfo.Value);
        await Assert.ThrowsAsync<SecretsKmsBridgeException>(() =>
            coldAsync.GetParameterAsync("/app/token", withDecryption: false));

        writer.DeleteParameter("/app/url");
        await writer.DeleteParameterAsync("/app/token");

        var notFound = await Assert.ThrowsAsync<SecretsKmsBridgeException>(() =>
            writer.GetParameterAsync("/app/token", withDecryption: true));
        Assert.Equal("ParameterNotFound", notFound.Code);
    }

    [Fact]
    public async Task KmsSyncAndAsyncParityWorks()
    {
        var (baseClient, invoker) = CreateClient();
        using var _base = baseClient;
        using var caller = baseClient.ForAuditActor(new AuditActor { Actor = "kms-app@corp.com" });

        const string symKey = "projects/test-project/locations/global/keyRings/kr/cryptoKeys/sym";
        const string signKey = "projects/test-project/locations/global/keyRings/kr/cryptoKeys/asym/cryptoKeyVersions/1";
        var aad = new Dictionary<string, string> { ["tenant"] = "t1", ["env"] = "prod" };
        byte[] msg = Encoding.UTF8.GetBytes("hello-kms-ga");

        KmsEncryptResult enc = caller.KmsEncrypt(symKey, msg, aad);
        Assert.Equal(symKey, enc.KeyId);
        Assert.StartsWith("GKMS\u0001", Encoding.Latin1.GetString(enc.CiphertextBlob), StringComparison.Ordinal);

        KmsDecryptResult dec = caller.KmsDecrypt(enc.CiphertextBlob, encryptionContext: aad);
        Assert.Equal(msg, dec.Plaintext);
        Assert.Equal("sym", dec.KeyMaterialId);

        KmsEncryptResult encAsync = await caller.KmsEncryptAsync(symKey, msg, aad);
        KmsDecryptResult decAsync = await caller.KmsDecryptAsync(encAsync.CiphertextBlob, encryptionContext: aad);
        Assert.Equal(msg, decAsync.Plaintext);

        var badAad = Assert.Throws<SecretsKmsBridgeException>(() =>
            caller.KmsDecrypt(enc.CiphertextBlob, encryptionContext: new Dictionary<string, string> { ["tenant"] = "t2" }));
        Assert.Equal("InvalidCiphertextException", badAad.Code);

        var badBlob = await Assert.ThrowsAsync<SecretsKmsBridgeException>(() =>
            caller.KmsDecryptAsync(new byte[] { 1, 2, 3 }));
        Assert.Equal("InvalidCiphertextException", badBlob.Code);

        GenerateDataKeyResult dek256 = caller.KmsGenerateDataKey(symKey, "AES_256", aad);
        Assert.Equal(32, dek256.Plaintext.Length);
        Assert.Equal(dek256.Plaintext, caller.KmsDecrypt(dek256.CiphertextBlob, encryptionContext: aad).Plaintext);

        GenerateDataKeyResult dek128 = await caller.KmsGenerateDataKeyAsync(symKey, "AES_128", aad);
        Assert.Equal(16, dek128.Plaintext.Length);
        Assert.Equal(dek128.Plaintext, (await caller.KmsDecryptAsync(dek128.CiphertextBlob, encryptionContext: aad)).Plaintext);

        byte[] payload = Encoding.UTF8.GetBytes("sign-this-payload");
        SignResult sigSync = caller.KmsSign(signKey, payload, "RAW");
        byte[] digest = SHA256.HashData(payload);
        SignResult sigAsync = await caller.KmsSignAsync(signKey, digest, "DIGEST");

        KvKeyResult pub = caller.KvGetKey(signKey);
        using var ecdsa = ECDsa.Create();
        ecdsa.ImportFromPem(pub.Pem);
        Assert.True(ecdsa.VerifyHash(digest, sigSync.Signature, DSASignatureFormat.Rfc3279DerSequence));
        Assert.True(ecdsa.VerifyHash(digest, sigAsync.Signature, DSASignatureFormat.Rfc3279DerSequence));

        Assert.Contains(invoker.Calls, c => c.Method == "Encrypt" && c.Reason.Contains("kms-app@corp.com", StringComparison.Ordinal));
        Assert.Contains(invoker.Calls, c => c.Method == "AsymmetricSign" && c.Reason.Contains("kms-app@corp.com", StringComparison.Ordinal));
    }

    [Fact]
    public async Task KeyVaultSyncAndAsyncParityWorks()
    {
        var (baseClient, invoker) = CreateClient();
        using var _base = baseClient;
        using var caller = baseClient.ForAuditActor(new AuditActor { Actor = "kv-app@corp.com" });

        KvSecretResult setSync = caller.KvSetSecret("api-secret", "val-1");
        Assert.Equal("val-1", setSync.Value);
        Assert.Equal("val-1", caller.KvGetSecret("api-secret").Value);

        KvSecretResult setAsync = await caller.KvSetSecretAsync("api-secret", "val-2");
        Assert.Equal("val-2", setAsync.Value);
        Assert.Equal("val-2", (await caller.KvGetSecretAsync("api-secret")).Value);

        var secMissing = await Assert.ThrowsAsync<SecretsKmsBridgeException>(() => caller.KvGetSecretAsync("missing"));
        Assert.Equal("SecretNotFound", secMissing.Code);
        Assert.Equal(404, secMissing.StatusCode);

        const string kvKey = "projects/test-project/locations/global/keyRings/kr/cryptoKeys/kv/cryptoKeyVersions/1";
        KvKeyResult keySync = caller.KvGetKey(kvKey);
        KvKeyResult keyAsync = await caller.KvGetKeyAsync(kvKey);
        Assert.Equal(keySync.Pem, keyAsync.Pem);

        byte[] digest = SHA256.HashData(Encoding.UTF8.GetBytes("kv-sign"));
        byte[] sigSync = caller.KvSign(kvKey, digest);
        byte[] sigAsync = await caller.KvSignAsync(kvKey, digest);
        using var ecdsa = ECDsa.Create();
        ecdsa.ImportFromPem(keySync.Pem);
        Assert.True(ecdsa.VerifyHash(digest, sigSync, DSASignatureFormat.Rfc3279DerSequence));
        Assert.True(ecdsa.VerifyHash(digest, sigAsync, DSASignatureFormat.Rfc3279DerSequence));

        byte[] fakeCer = Encoding.UTF8.GetBytes("DER-CERT-BYTES");
        invoker.SeedRawBytesSecret("test-project", "cert/tls-edge", fakeCer);
        KvCertificateResult certSync = caller.KvGetCertificate("tls-edge");
        KvCertificateResult certAsync = await caller.KvGetCertificateAsync("tls-edge");
        Assert.Equal(fakeCer, certSync.Cer);
        Assert.Equal(fakeCer, certAsync.Cer);
        Assert.Equal(20, certSync.X5t.Length);
        Assert.Equal(certSync.X5t, certAsync.X5t);

        var certMissing = Assert.Throws<SecretsKmsBridgeException>(() => caller.KvGetCertificate("nope"));
        Assert.Equal("CertificateNotFound", certMissing.Code);
        Assert.Equal(404, certMissing.StatusCode);
    }

    [Fact]
    public async Task AppConfigSyncAndAsyncParityWorks()
    {
        var (baseClient, invoker) = CreateClient();
        using var _base = baseClient;
        using var caller = baseClient.ForAuditActor(new AuditActor { Actor = "appcfg-app@corp.com" });

        var initial = new ConfigurationSetting(
            Key: "feature.checkout",
            Value: "enabled",
            Label: "prod",
            ContentType: "text/plain",
            Tags: new Dictionary<string, string> { ["team"] = "payments" });

        ConfigurationSetting created = caller.SetConfigurationSetting(initial);
        Assert.False(string.IsNullOrEmpty(created.ETag));
        Assert.False(created.IsReadOnly);

        ConfigurationSetting? fetched = caller.GetConfigurationSetting("feature.checkout", "prod");
        Assert.NotNull(fetched);
        Assert.Equal("enabled", fetched.Value);
        Assert.Equal("payments", fetched.Tags?["team"]);

        // 304 Not Modified on matching ETag
        Assert.Null(caller.GetConfigurationSetting("feature.checkout", "prod", created.ETag));
        Assert.Null(await caller.GetConfigurationSettingAsync("feature.checkout", "prod", created.ETag));

        // 412 PreconditionFailed on mismatched ETag
        var precond = Assert.Throws<SecretsKmsBridgeException>(() =>
            caller.SetConfigurationSetting(initial with { Value = "v2" }, ifMatchEtag: "wrong-etag"));
        Assert.Equal("PreconditionFailed", precond.Code);
        Assert.Equal(412, precond.StatusCode);

        // Lock via SetReadOnly -> 409 Conflict on write/delete
        ConfigurationSetting locked = await caller.SetReadOnlyAsync("feature.checkout", "prod", readOnly: true);
        Assert.True(locked.IsReadOnly);

        var writeConflict = await Assert.ThrowsAsync<SecretsKmsBridgeException>(() =>
            caller.SetConfigurationSettingAsync(initial with { Value = "blocked" }));
        Assert.Equal("Conflict", writeConflict.Code);
        Assert.Equal(409, writeConflict.StatusCode);

        var deleteConflict = Assert.Throws<SecretsKmsBridgeException>(() =>
            caller.DeleteConfigurationSetting("feature.checkout", "prod"));
        Assert.Equal("Conflict", deleteConflict.Code);

        // Unlock sync -> update async -> delete async
        ConfigurationSetting unlocked = caller.SetReadOnly("feature.checkout", "prod", readOnly: false);
        Assert.False(unlocked.IsReadOnly);

        ConfigurationSetting updated = await caller.SetConfigurationSettingAsync(
            initial with { Value = "v2-async" },
            ifMatchEtag: unlocked.ETag);
        Assert.Equal("v2-async", updated.Value);

        ConfigurationSetting? fetchedAsync = await caller.GetConfigurationSettingAsync("feature.checkout", "prod");
        Assert.NotNull(fetchedAsync);
        Assert.Equal("v2-async", fetchedAsync.Value);

        Assert.True(await caller.DeleteConfigurationSettingAsync("feature.checkout", "prod"));
        Assert.False(caller.DeleteConfigurationSetting("feature.checkout", "prod"));

        var missing = await Assert.ThrowsAsync<SecretsKmsBridgeException>(() =>
            caller.GetConfigurationSettingAsync("feature.checkout", "prod"));
        Assert.Equal("NotFound", missing.Code);
        Assert.Equal(404, missing.StatusCode);

        Assert.Contains(invoker.Calls, c => c.Reason.Contains("appcfg-app@corp.com", StringComparison.Ordinal));
    }

    [Fact]
    public async Task SsmPutParameterOverwriteTransitionsTypeAndHandlesPermissionDenied()
    {
        var (baseClient, invoker) = CreateClient();
        using var _base = baseClient;
        using var writer = baseClient.ForAuditActor(new AuditActor { Actor = "ssm-writer@corp.com" });

        // Sync: String -> SecureString overwrite updates bridge_type label for cold readers
        writer.PutParameter("/app/trans-sync", "plain-v1", "String", overwrite: false);
        writer.PutParameter("/app/trans-sync", "secret-v2", "SecureString", overwrite: true);

        var smCold1 = new SecretManagerServiceClientBuilder { CallInvoker = invoker }.Build();
        var kmsCold1 = new KeyManagementServiceClientBuilder { CallInvoker = invoker }.Build();
        using var coldSync = new SecretsKmsBridgeClient(smCold1, kmsCold1, "test-project");
        var deniedSync = Assert.Throws<SecretsKmsBridgeException>(() =>
            coldSync.GetParameter("/app/trans-sync", withDecryption: false));
        Assert.Equal("UnsupportedOperationException", deniedSync.Code);
        ParameterInfo decSync = coldSync.GetParameter("/app/trans-sync", withDecryption: true);
        Assert.Equal("SecureString", decSync.Type);
        Assert.Equal("secret-v2", decSync.Value);

        // Async: String -> SecureString -> String transitions update bridge_type label
        await writer.PutParameterAsync("/app/trans-async", "plain-v1", "String", overwrite: false);
        await writer.PutParameterAsync("/app/trans-async", "secret-v2", "SecureString", overwrite: true);

        var smCold2 = new SecretManagerServiceClientBuilder { CallInvoker = invoker }.Build();
        var kmsCold2 = new KeyManagementServiceClientBuilder { CallInvoker = invoker }.Build();
        using var coldAsync = new SecretsKmsBridgeClient(smCold2, kmsCold2, "test-project");
        var deniedAsync = await Assert.ThrowsAsync<SecretsKmsBridgeException>(() =>
            coldAsync.GetParameterAsync("/app/trans-async", withDecryption: false));
        Assert.Equal("UnsupportedOperationException", deniedAsync.Code);
        ParameterInfo decAsync = await coldAsync.GetParameterAsync("/app/trans-async", withDecryption: true);
        Assert.Equal("SecureString", decAsync.Type);
        Assert.Equal("secret-v2", decAsync.Value);

        await writer.PutParameterAsync("/app/trans-async", "plain-v3", "String", overwrite: true);
        var smCold3 = new SecretManagerServiceClientBuilder { CallInvoker = invoker }.Build();
        var kmsCold3 = new KeyManagementServiceClientBuilder { CallInvoker = invoker }.Build();
        using var coldAsync2 = new SecretsKmsBridgeClient(smCold3, kmsCold3, "test-project");
        ParameterInfo downgraded = await coldAsync2.GetParameterAsync("/app/trans-async", withDecryption: false);
        Assert.Equal("String", downgraded.Type);
        Assert.Equal("plain-v3", downgraded.Value);

        // PermissionDenied on UpdateSecret (overwrite) and GetSecret (metadata) fall back cleanly
        writer.PutParameter("/app/readonly-labels", "v1", "String", overwrite: false);
        writer.PutParameter("/app/readonly-labels", "v2", "String", overwrite: true);
        await writer.PutParameterAsync("/app/readonly-labels", "v3", "String", overwrite: true);
        Assert.Equal("v3", (await writer.GetParameterAsync("/app/readonly-labels")).Value);

        writer.PutParameter("/app/restricted-meta", "meta-val", "String", overwrite: false);
        var smCold4 = new SecretManagerServiceClientBuilder { CallInvoker = invoker }.Build();
        var kmsCold4 = new KeyManagementServiceClientBuilder { CallInvoker = invoker }.Build();
        using var coldRestricted = new SecretsKmsBridgeClient(smCold4, kmsCold4, "test-project");
        ParameterInfo fbSync = coldRestricted.GetParameter("/app/restricted-meta", withDecryption: true);
        Assert.Equal("String", fbSync.Type);
        Assert.Equal("meta-val", fbSync.Value);
        ParameterInfo fbAsync = await coldRestricted.GetParameterAsync("/app/restricted-meta", withDecryption: false);
        Assert.Equal("String", fbAsync.Type);
        Assert.Equal("meta-val", fbAsync.Value);
    }

    [Fact]
    public async Task KmsSignAndSignAsyncDispatchSha384AndSha512ForRawAndDigest()
    {
        var (baseClient, invoker) = CreateClient();
        using var _base = baseClient;
        using var caller = baseClient.ForAuditActor(new AuditActor { Actor = "kms-alg@corp.com" });

        byte[] payload = Encoding.UTF8.GetBytes("sign-sha384-and-sha512-payload");

        // SHA-384: RAW & DIGEST across sync & async
        const string key384 = "projects/test-project/locations/global/keyRings/kr/cryptoKeys/asym-384/cryptoKeyVersions/1";
        byte[] digest384 = SHA384.HashData(payload);
        SignResult syncRaw384 = caller.KmsSign(key384, payload, "RAW", "ECDSA_SHA_384");
        SignResult syncDig384 = caller.KmsSign(key384, digest384, "DIGEST", "ECDSA_SHA_384");
        SignResult asyncRaw384 = await caller.KmsSignAsync(key384, payload, "RAW", "ECDSA_SHA_384");
        SignResult asyncDig384 = await caller.KmsSignAsync(key384, digest384, "DIGEST", "ECDSA_SHA_384");

        Assert.Equal("ECDSA_SHA_384", syncRaw384.SigningAlgorithm);
        Assert.Equal("ECDSA_SHA_384", asyncDig384.SigningAlgorithm);
        using (var ecdsa384 = ECDsa.Create())
        {
            ecdsa384.ImportFromPem(caller.KvGetKey(key384).Pem);
            Assert.True(ecdsa384.VerifyHash(digest384, syncRaw384.Signature, DSASignatureFormat.Rfc3279DerSequence));
            Assert.True(ecdsa384.VerifyHash(digest384, syncDig384.Signature, DSASignatureFormat.Rfc3279DerSequence));
            Assert.True(ecdsa384.VerifyHash(digest384, asyncRaw384.Signature, DSASignatureFormat.Rfc3279DerSequence));
            Assert.True(ecdsa384.VerifyHash(digest384, asyncDig384.Signature, DSASignatureFormat.Rfc3279DerSequence));
        }

        // SHA-512: RAW & DIGEST across sync & async
        const string key512 = "projects/test-project/locations/global/keyRings/kr/cryptoKeys/asym-512/cryptoKeyVersions/1";
        byte[] digest512 = SHA512.HashData(payload);
        SignResult syncRaw512 = caller.KmsSign(key512, payload, "RAW", "ECDSA_SHA_512");
        SignResult syncDig512 = caller.KmsSign(key512, digest512, "DIGEST", "ECDSA_SHA_512");
        SignResult asyncRaw512 = await caller.KmsSignAsync(key512, payload, "RAW", "ECDSA_SHA_512");
        SignResult asyncDig512 = await caller.KmsSignAsync(key512, digest512, "DIGEST", "ECDSA_SHA_512");

        Assert.Equal("ECDSA_SHA_512", syncRaw512.SigningAlgorithm);
        Assert.Equal("ECDSA_SHA_512", asyncDig512.SigningAlgorithm);
        using (var ecdsa512 = ECDsa.Create())
        {
            ecdsa512.ImportFromPem(caller.KvGetKey(key512).Pem);
            Assert.True(ecdsa512.VerifyHash(digest512, syncRaw512.Signature, DSASignatureFormat.Rfc3279DerSequence));
            Assert.True(ecdsa512.VerifyHash(digest512, syncDig512.Signature, DSASignatureFormat.Rfc3279DerSequence));
            Assert.True(ecdsa512.VerifyHash(digest512, asyncRaw512.Signature, DSASignatureFormat.Rfc3279DerSequence));
            Assert.True(ecdsa512.VerifyHash(digest512, asyncDig512.Signature, DSASignatureFormat.Rfc3279DerSequence));
        }

        Assert.Equal(4, invoker.SignCalls.Count(c =>
            c.KeyName == key384 && c.DigestCase == Digest.DigestOneofCase.Sha384 && c.DigestLength == 48));
        Assert.Equal(4, invoker.SignCalls.Count(c =>
            c.KeyName == key512 && c.DigestCase == Digest.DigestOneofCase.Sha512 && c.DigestLength == 64));
    }

    [Fact]
    public async Task KeyVaultMissingKeyMapsToKeyNotFound404()
    {
        var (baseClient, _) = CreateClient();
        using var _base = baseClient;
        using var caller = baseClient.ForAuditActor(new AuditActor { Actor = "kv-404@corp.com" });

        const string missingKey = "projects/test-project/locations/global/keyRings/kr/cryptoKeys/missing-key/cryptoKeyVersions/1";
        byte[] digest = SHA256.HashData(Encoding.UTF8.GetBytes("kv-404"));

        var getSyncEx = Assert.Throws<SecretsKmsBridgeException>(() => caller.KvGetKey(missingKey));
        Assert.Equal("KeyNotFound", getSyncEx.Code);
        Assert.Equal(404, getSyncEx.StatusCode);

        var getAsyncEx = await Assert.ThrowsAsync<SecretsKmsBridgeException>(() => caller.KvGetKeyAsync(missingKey));
        Assert.Equal("KeyNotFound", getAsyncEx.Code);
        Assert.Equal(404, getAsyncEx.StatusCode);

        var signSyncEx = Assert.Throws<SecretsKmsBridgeException>(() => caller.KvSign(missingKey, digest));
        Assert.Equal("KeyNotFound", signSyncEx.Code);
        Assert.Equal(404, signSyncEx.StatusCode);

        var signAsyncEx = await Assert.ThrowsAsync<SecretsKmsBridgeException>(() => caller.KvSignAsync(missingKey, digest));
        Assert.Equal("KeyNotFound", signAsyncEx.Code);
        Assert.Equal(404, signAsyncEx.StatusCode);
    }
}
