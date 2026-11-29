using System.Numerics;
using System.Security.Cryptography;
using System.Text;

namespace GcpMigrationBridges.Aws.Kinesis;

public sealed record ShardDescriptor(
    string ShardId,
    string StartingHashKey,
    string EndingHashKey,
    string StartingSequenceNumber);

public sealed record RoutedShard(int ShardIndex, string ShardId);

public sealed record ParsedSequence(int ShardIndex, long PublishEpochMs, long Sequence);

public sealed class ShardRing
{
    private static readonly BigInteger Two128 = BigInteger.One << 128;
    private static readonly BigInteger MaxUint128 = Two128 - BigInteger.One;

    private readonly BigInteger _step;

    public int Count { get; }

    public ShardRing(int count = 4)
    {
        if (count < 1)
        {
            throw new ArgumentOutOfRangeException(nameof(count), "Virtual shard count must be >= 1.");
        }
        Count = count;
        _step = Two128 / count;
    }

    public static string FormatShardId(int idx) => $"shardId-{idx:D12}";

    public static int? ParseShardIndex(string? shardId)
    {
        if (string.IsNullOrEmpty(shardId) || !shardId.StartsWith("shardId-", StringComparison.Ordinal))
        {
            return null;
        }
        var suffix = shardId["shardId-".Length..];
        if (suffix.Length == 0 || !suffix.All(char.IsAsciiDigit))
        {
            return null;
        }
        return int.TryParse(suffix, out var idx) ? idx : null;
    }

    public static string FormatSequenceNumber(int shardIdx, long publishEpochMs, long seq) =>
        $"496582{Math.Max(0, shardIdx):D13}{Math.Max(0L, publishEpochMs):D13}{Math.Max(0L, seq):D24}";

    public static ParsedSequence? ParseSequenceNumber(string? seqStr)
    {
        if (string.IsNullOrEmpty(seqStr)
            || seqStr.Length != 56
            || !seqStr.StartsWith("496582", StringComparison.Ordinal)
            || !seqStr.All(char.IsAsciiDigit))
        {
            return null;
        }
        return new ParsedSequence(
            int.Parse(seqStr.AsSpan(6, 13)),
            long.Parse(seqStr.AsSpan(19, 13)),
            long.Parse(seqStr.AsSpan(32, 24)));
    }

    public IReadOnlyList<ShardDescriptor> Shards()
    {
        var list = new List<ShardDescriptor>(Count);
        for (var i = 0; i < Count; i++)
        {
            var start = _step * i;
            var end = i == Count - 1 ? MaxUint128 : (_step * (i + 1)) - BigInteger.One;
            list.Add(new ShardDescriptor(
                FormatShardId(i),
                start.ToString(),
                end.ToString(),
                FormatSequenceNumber(i, 0, 0)));
        }
        return list;
    }

    public RoutedShard Route(string partitionKey, string? explicitHashKey = null)
    {
        BigInteger hashKey;
        if (!string.IsNullOrEmpty(explicitHashKey))
        {
            if (!BigInteger.TryParse(explicitHashKey.Trim(), out hashKey)
                || hashKey < BigInteger.Zero
                || hashKey > MaxUint128)
            {
                throw new KinesisInvalidArgumentException("ExplicitHashKey out of uint128 range.");
            }
        }
        else
        {
            var md5 = MD5.HashData(Encoding.UTF8.GetBytes(partitionKey));
            hashKey = new BigInteger(md5, isUnsigned: true, isBigEndian: true);
        }

        var idx = (int)(hashKey / _step);
        if (idx < 0) idx = 0;
        if (idx >= Count) idx = Count - 1;
        return new RoutedShard(idx, FormatShardId(idx));
    }
}
