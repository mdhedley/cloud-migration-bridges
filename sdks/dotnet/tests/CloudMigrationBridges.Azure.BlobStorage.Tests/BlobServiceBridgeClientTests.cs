using System.Text;
using CloudMigrationBridges.Azure.BlobStorage;
using CloudMigrationBridges.Core;
using Xunit;

namespace CloudMigrationBridges.Azure.BlobStorage.Tests;

public class BlobServiceBridgeClientTests
{
    [Fact]
    public void Crc64NvmeAzureMatchesGoldenVector()
    {
        byte[] vec = Encoding.UTF8.GetBytes("hello-gcp-bridge");
        Assert.Equal("z+QzxxH3fnY=", BlobBridgeChecksums.Crc64NvmeAzureBase64(vec));
    }

    [Fact]
    public void DoubleDisposeAndCloneWithActorForwardingAreSafe()
    {
        using var baseClient = BlobServiceBridgeClient.CreateOfflineUnauthenticated();
        var actor = new AuditActor { Actor = "alice@corp.com", OidcToken = "secret-tok" };
        using var cloned = baseClient.ForAuditActor(actor);

        Assert.Equal("alice@corp.com", cloned.EffectiveAuditActor?.Actor);
        Assert.Throws<AzureBlobBridgeException>(() => cloned.ValidatePageRange(0, 100));
        cloned.ValidatePageRange(512, 512);

        var lease = new BlobLeaseHandle();
        Assert.NotEmpty(lease.Acquire(30));
        lease.Release();

        // Idempotent double Dispose across clone & base
        cloned.Dispose();
        cloned.Dispose();
        baseClient.Dispose();
        baseClient.Dispose();
    }
}
