using System.Text;
using CloudMigrationBridges.Aws.S3Advanced;
using CloudMigrationBridges.Core;
using Xunit;

namespace CloudMigrationBridges.Aws.S3Advanced.Tests;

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
        var empty = S3BridgeChecksums.DecodeAwsChunked(Encoding.ASCII.GetBytes("0\r\n\r\n"));
        Assert.Empty(empty.Body);
        Assert.Empty(empty.Trailers);
    }

    [Theory]
    [InlineData("-6\r\nhi\r\n")]
    [InlineData("-5\r\nhello\r\n0\r\n\r\n")]
    [InlineData("10\r\nhi\r\n0\r\n\r\n")]
    [InlineData("nothex\r\n")]
    [InlineData("ffffffff\r\nhi\r\n0\r\n\r\n")]
    [InlineData("2\r\nhiXX0\r\n\r\n")]
    [InlineData("0\r\n")]
    [InlineData("")]
    public void DecodeAwsChunkedRejectsMalformedFramesWithS3BridgeException(string raw)
    {
        Assert.Throws<S3BridgeException>(() => S3BridgeChecksums.DecodeAwsChunked(Encoding.ASCII.GetBytes(raw)));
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
