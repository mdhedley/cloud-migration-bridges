using System.Text.Json;
using CloudMigrationBridges.Azure.BlobStorage;
using Xunit;

namespace CloudMigrationBridges.Azure.BlobStorage.Tests;

public sealed class GoldenVectorTests
{
    private static JsonDocument LoadVectors()
    {
        var cur = new DirectoryInfo(AppContext.BaseDirectory);
        for (int i = 0; i < 10 && cur is not null; i++, cur = cur.Parent)
        {
            var candidate = Path.Combine(cur.FullName, "conformance", "vectors", "tier-a", "azure-blob-storage.golden.json");
            if (File.Exists(candidate))
            {
                return JsonDocument.Parse(File.ReadAllText(candidate));
            }
        }
        throw new FileNotFoundException("azure-blob-storage.golden.json not found");
    }

    [Fact]
    public void TierAGoldenVectors()
    {
        using var doc = LoadVectors();
        var root = doc.RootElement;
        Assert.Equal("tier-a.vectors.v1", root.GetProperty("schemaVersion").GetString());
        Assert.Equal("azure-blob-storage", root.GetProperty("bridgeId").GetString());

        foreach (var c in root.GetProperty("crc64NvmeAzure").EnumerateArray())
        {
            byte[] raw = Convert.FromBase64String(c.GetProperty("inputBase64").GetString()!);
            Assert.Equal(c.GetProperty("expected").GetString()!, BlobBridgeChecksums.Crc64NvmeAzureBase64(raw));
        }

        foreach (var c in root.GetProperty("md5Base64").EnumerateArray())
        {
            byte[] raw = Convert.FromBase64String(c.GetProperty("inputBase64").GetString()!);
            Assert.Equal(c.GetProperty("expected").GetString()!, BlobBridgeChecksums.Md5Base64(raw));
        }

        using var client = BlobServiceBridgeClient.CreateOfflineUnauthenticated();
        foreach (var c in root.GetProperty("pageRangeValidation").EnumerateArray())
        {
            long offset = c.GetProperty("offset").GetInt64();
            long length = c.GetProperty("length").GetInt64();
            if (c.GetProperty("expectError").GetBoolean())
            {
                Assert.Throws<AzureBlobBridgeException>(() => client.ValidatePageRange(offset, length));
            }
            else
            {
                client.ValidatePageRange(offset, length);
            }
        }

        foreach (var c in root.GetProperty("rangeCrc64Validation").EnumerateArray())
        {
            long length = c.GetProperty("length").GetInt64();
            if (c.GetProperty("expectError").GetBoolean())
            {
                Assert.Throws<ArgumentOutOfRangeException>(() => BlobBridgeChecksums.ValidateRangeCrc64Length(length));
            }
            else
            {
                BlobBridgeChecksums.ValidateRangeCrc64Length(length);
            }
        }
    }
}
