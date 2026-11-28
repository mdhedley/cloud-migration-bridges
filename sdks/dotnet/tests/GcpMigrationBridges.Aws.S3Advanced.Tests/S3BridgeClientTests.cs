using System.Text;
using GcpMigrationBridges.Aws.S3Advanced;
using GcpMigrationBridges.Core;
using Xunit;

namespace GcpMigrationBridges.Aws.S3Advanced.Tests;

public class S3BridgeClientTests
{
    [Fact]
    public void S3ChecksumsAndAwsChunkedDecodeMatchGolden()
    {
        byte[] vec = Encoding.UTF8.GetBytes("123456789");
        Assert.Equal("rosUhgp5mIg=", S3BridgeChecksums.Crc64NvmeS3Base64(vec));
        string c32c = S3BridgeChecksums.Crc32CBase64(vec);
        string framed = $"9\r\n123456789\r\n0\r\nx-amz-checksum-crc32c:{c32c}\r\n\r\n";
        var (body, trailers) = S3BridgeChecksums.DecodeAwsChunked(Encoding.ASCII.GetBytes(framed));
        Assert.Equal(vec, body);
        Assert.Equal(c32c, trailers["x-amz-checksum-crc32c"]);
        Assert.Equal("gzip", S3BridgeChecksums.StripAwsChunkedEncoding("aws-chunked, gzip"));
    }

    [Fact]
    public void DoubleDisposeAndMultipartValidationWork()
    {
        using var baseClient = S3BridgeClient.CreateOfflineUnauthenticated();
        using var scoped = baseClient.ForAuditActor(new AuditActor { Actor = "s3@corp.com" });
        Assert.Equal("s3@corp.com", scoped.EffectiveAuditActor?.Actor);

        var ordEx = Assert.Throws<S3BridgeException>(() => scoped.ValidateMultipartParts(new[]
        {
            new CompletedPartInfo(2, "\"e2\"", 1024),
            new CompletedPartInfo(1, "\"e1\"", 1024),
        }));
        Assert.Equal("InvalidPartOrder", ordEx.Code);

        var smallEx = Assert.Throws<S3BridgeException>(() => scoped.ValidateMultipartParts(new[]
        {
            new CompletedPartInfo(1, "\"e1\"", 1024),
            new CompletedPartInfo(2, "\"e2\"", 1024),
        }));
        Assert.Equal("EntityTooSmall", smallEx.Code);

        scoped.Dispose();
        scoped.Dispose();
        baseClient.Dispose();
        baseClient.Dispose();
    }
}
