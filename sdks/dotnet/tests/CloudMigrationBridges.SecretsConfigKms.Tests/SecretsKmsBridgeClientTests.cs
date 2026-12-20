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
    private sealed class RecordingCallInvoker : CallInvoker
    {
        public List<(string Method, string Reason)> Calls { get; } = new();

        public override TResponse BlockingUnaryCall<TRequest, TResponse>(
            Method<TRequest, TResponse> method,
            string? host,
            CallOptions options,
            TRequest request)
        {
            string reason = options.Headers?.GetValue("x-goog-request-reason") ?? string.Empty;
            Calls.Add((method.Name, reason));

            if (request is AccessSecretVersionRequest accessReq)
            {
                if (accessReq.Name.Contains("/restricted/", StringComparison.Ordinal))
                {
                    throw new RpcException(new Status(StatusCode.PermissionDenied, "iam denied"));
                }
                object resp = new AccessSecretVersionResponse
                {
                    Name = accessReq.Name,
                    Payload = new SecretPayload { Data = ByteString.CopyFromUtf8("server-val") },
                };
                return (TResponse)resp;
            }
            if (request is DeleteSecretRequest)
            {
                return (TResponse)(object)new Empty();
            }
            if (request is UpdateSecretRequest updReq)
            {
                return (TResponse)(object)updReq.Secret;
            }
            throw new NotSupportedException($"Unexpected RPC {method.FullName}");
        }

        public override AsyncUnaryCall<TResponse> AsyncUnaryCall<TRequest, TResponse>(
            Method<TRequest, TResponse> method, string? host, CallOptions options, TRequest request) =>
            throw new NotSupportedException();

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
        cache.Set("tenant-a@corp.com", "secretsmanager", "e2e/tenant-a-secret", "val-a", "AWSCURRENT");
        Assert.True(cache.TryGet("tenant-a@corp.com", "secretsmanager", "e2e/tenant-a-secret", out string? hit, "AWSCURRENT"));
        Assert.Equal("val-a", hit);
        Assert.False(cache.TryGet("tenant-b@corp.com", "secretsmanager", "e2e/tenant-a-secret", out _, "AWSCURRENT"));
        cache.InvalidateResource("secretsmanager", "e2e/tenant-a-secret");
        Assert.False(cache.TryGet("tenant-a@corp.com", "secretsmanager", "e2e/tenant-a-secret", out _, "AWSCURRENT"));
    }

    [Fact]
    public void DelegatesAuthToServerAndPropagatesAuditHeaders()
    {
        var invoker = new RecordingCallInvoker();
        var sm = new SecretManagerServiceClientBuilder { CallInvoker = invoker }.Build();
        var kms = new KeyManagementServiceClientBuilder { CallInvoker = invoker }.Build();
        using var baseClient = new SecretsKmsBridgeClient(sm, kms, "test-project");
        using var caller = baseClient.ForAuditActor(new AuditActor { Actor = "tenant-analytics-denied@corp.com" });

        // Non-matching or "denied"-substring actors reach the server instead of being denied client-side.
        Assert.Equal("server-val", caller.GetSecretValue("e2e/tenant-a-secret"));
        Assert.Throws<UnauthorizedAccessException>(() => caller.GetSecretValue("restricted"));
        caller.DeleteSecret("e2e/tenant-a-secret", forceDelete: true);
        caller.DeleteSecret("e2e/tenant-a-secret", forceDelete: false, recoveryWindowInDays: 14);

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
        baseClient.Dispose();
        baseClient.Dispose();
    }
}
