using System.Text;
using System.Text.Json;
using CloudMigrationBridges.Aws.S3Advanced;
using Xunit;

namespace CloudMigrationBridges.Aws.S3Advanced.Tests;

public sealed class GoldenVectorTests
{
    private static JsonDocument LoadVectors()
    {
        var cur = new DirectoryInfo(AppContext.BaseDirectory);
        for (int i = 0; i < 10 && cur is not null; i++, cur = cur.Parent)
        {
            var candidate = Path.Combine(cur.FullName, "conformance", "vectors", "tier-a", "aws-s3-advanced.golden.json");
            if (File.Exists(candidate))
            {
                return JsonDocument.Parse(File.ReadAllText(candidate));
            }
        }
        throw new FileNotFoundException("aws-s3-advanced.golden.json not found");
    }

    [Fact]
    public void TierAGoldenVectors()
    {
        using var doc = LoadVectors();
        var root = doc.RootElement;
        Assert.Equal("tier-a.vectors.v1", root.GetProperty("schemaVersion").GetString());
        Assert.Equal("aws-s3-advanced", root.GetProperty("bridgeId").GetString());

        foreach (var c in root.GetProperty("checksums").EnumerateArray())
        {
            byte[] raw = Convert.FromBase64String(c.GetProperty("inputBase64").GetString()!);
            Assert.Equal(c.GetProperty("crc32Base64").GetString()!, S3BridgeChecksums.Crc32Base64(raw));
            Assert.Equal(c.GetProperty("crc32cBase64").GetString()!, S3BridgeChecksums.Crc32CBase64(raw));
            Assert.Equal(c.GetProperty("crc64NvmeS3Base64").GetString()!, S3BridgeChecksums.Crc64NvmeS3Base64(raw));
        }

        foreach (var c in root.GetProperty("stripAwsChunkedEncoding").EnumerateArray())
        {
            Assert.Equal(
                c.GetProperty("expected").GetString()!,
                S3BridgeChecksums.StripAwsChunkedEncoding(c.GetProperty("input").GetString()!));
        }

        foreach (var c in root.GetProperty("decodeAwsChunked").EnumerateArray())
        {
            byte[] raw = Encoding.UTF8.GetBytes(c.GetProperty("raw").GetString()!);
            if (c.GetProperty("expectError").GetBoolean())
            {
                Assert.Throws<S3BridgeException>(() => S3BridgeChecksums.DecodeAwsChunked(raw));
            }
            else
            {
                var (body, trailers) = S3BridgeChecksums.DecodeAwsChunked(raw);
                Assert.Equal(c.GetProperty("expectedBody").GetString()!, Encoding.UTF8.GetString(body));
                var expectedTrailers = new Dictionary<string, string>(StringComparer.Ordinal);
                foreach (var prop in c.GetProperty("expectedTrailers").EnumerateObject())
                {
                    expectedTrailers[prop.Name] = prop.Value.GetString()!;
                }
                Assert.Equal(expectedTrailers, trailers);
            }
        }
    }
}
