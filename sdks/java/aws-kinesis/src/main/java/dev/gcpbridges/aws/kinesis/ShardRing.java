package dev.gcpbridges.aws.kinesis;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.List;

/** 128-bit MD5 shard ring and 56-digit monotonic SequenceNumber utilities. */
public final class ShardRing {
    private static final BigInteger TWO_128 = BigInteger.ONE.shiftLeft(128);
    private static final BigInteger MAX_UINT128 = TWO_128.subtract(BigInteger.ONE);

    public record ShardDescriptor(
            String shardId,
            String startingHashKey,
            String endingHashKey,
            String startingSequenceNumber) {}

    public record RoutedShard(int shardIdx, String shardId) {}

    public record ParsedSequence(int shardIdx, long publishEpochMs, long seq) {}

    private final int count;
    private final BigInteger step;

    public ShardRing(int count) {
        if (count < 1) {
            throw new IllegalArgumentException("virtualShardCount must be >= 1");
        }
        this.count = count;
        this.step = TWO_128.divide(BigInteger.valueOf(count));
    }

    public int count() {
        return count;
    }

    public static String shardId(int idx) {
        return String.format("shardId-%012d", idx);
    }

    public static Integer parseShardIndex(String rawShardId) {
        if (rawShardId == null || !rawShardId.startsWith("shardId-")) {
            return null;
        }
        String suffix = rawShardId.substring("shardId-".length());
        if (suffix.isEmpty()) {
            return null;
        }
        for (int i = 0; i < suffix.length(); i++) {
            if (!Character.isDigit(suffix.charAt(i))) {
                return null;
            }
        }
        return Integer.parseInt(suffix);
    }

    public static String formatSequenceNumber(int shardIdx, long publishEpochMs, long seq) {
        return String.format(
                "496582%013d%013d%024d",
                Math.max(0, shardIdx),
                Math.max(0L, publishEpochMs),
                Math.max(0L, seq));
    }

    public static ParsedSequence parseSequenceNumber(String seqStr) {
        if (seqStr == null || seqStr.length() != 56 || !seqStr.startsWith("496582")) {
            return null;
        }
        for (int i = 0; i < seqStr.length(); i++) {
            if (!Character.isDigit(seqStr.charAt(i))) {
                return null;
            }
        }
        return new ParsedSequence(
                Integer.parseInt(seqStr.substring(6, 19)),
                Long.parseLong(seqStr.substring(19, 32)),
                Long.parseLong(seqStr.substring(32, 56)));
    }

    public List<ShardDescriptor> shards() {
        List<ShardDescriptor> out = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            BigInteger start = step.multiply(BigInteger.valueOf(i));
            BigInteger end = (i == count - 1)
                    ? MAX_UINT128
                    : step.multiply(BigInteger.valueOf(i + 1)).subtract(BigInteger.ONE);
            out.add(new ShardDescriptor(
                    shardId(i),
                    start.toString(10),
                    end.toString(10),
                    formatSequenceNumber(i, 0L, 0L)));
        }
        return List.copyOf(out);
    }

    public RoutedShard route(String partitionKey, String explicitHashKey) {
        BigInteger hashKey;
        if (explicitHashKey != null && !explicitHashKey.isEmpty()) {
            try {
                hashKey = new BigInteger(explicitHashKey.trim(), 10);
            } catch (NumberFormatException e) {
                throw new KinesisBridgeException.InvalidArgumentException("Invalid ExplicitHashKey");
            }
            if (hashKey.signum() < 0 || hashKey.compareTo(MAX_UINT128) > 0) {
                throw new KinesisBridgeException.InvalidArgumentException("ExplicitHashKey out of uint128 range");
            }
        } else {
            byte[] digest;
            try {
                digest = MessageDigest.getInstance("MD5")
                        .digest(partitionKey.getBytes(StandardCharsets.UTF_8));
            } catch (NoSuchAlgorithmException e) {
                throw new IllegalStateException("MD5 unavailable", e);
            }
            hashKey = new BigInteger(1, digest);
        }
        int idx = hashKey.divide(step).intValue();
        if (idx < 0) {
            idx = 0;
        }
        if (idx >= count) {
            idx = count - 1;
        }
        return new RoutedShard(idx, shardId(idx));
    }
}
