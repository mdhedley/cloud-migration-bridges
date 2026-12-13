using System.Text;
using CloudMigrationBridges.Core;
using CloudMigrationBridges.SecretsConfigKms;
using Xunit;

namespace CloudMigrationBridges.SecretsConfigKms.Tests;

public class SecretsKmsBridgeClientTests
{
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
    public void DoubleDisposeAndPrincipalAclDenyWorkOffline()
    {
        using var baseClient = SecretsKmsBridgeClient.CreateOfflineUnauthenticated("test-project", "127.0.0.1:1");
        using var denied = baseClient.ForAuditActor(new AuditActor { Actor = "tenant-b-denied@corp.com" });
        Assert.Throws<UnauthorizedAccessException>(() => denied.GetSecretValue("e2e/tenant-a-secret"));

        Assert.Throws<ArgumentException>(() => SecretsKmsBridgeClient.CreateOfflineUnauthenticated("", "127.0.0.1:1"));
        Assert.Throws<ArgumentException>(() => SecretsKmsBridgeClient.CreateOfflineUnauthenticated("test-project", ""));

        denied.Dispose();
        denied.Dispose();
        baseClient.Dispose();
        baseClient.Dispose();
    }
}
