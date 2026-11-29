package kinesis

import (
	"crypto/md5"
	"fmt"
	"math/big"
	"strconv"
	"strings"
)

var (
	two128     = new(big.Int).Lsh(big.NewInt(1), 128)
	maxUint128 = new(big.Int).Sub(two128, big.NewInt(1))
)

// ShardRing partitions [0, 2^128 - 1] evenly across N virtual shards.
type ShardRing struct {
	Count int
	Step  *big.Int
}

// NewShardRing builds a deterministic 128-bit shard ring for count virtual shards.
func NewShardRing(count int) *ShardRing {
	if count <= 0 {
		count = DefaultVirtualShardCount
	}
	step := new(big.Int).Div(two128, big.NewInt(int64(count)))
	return &ShardRing{
		Count: count,
		Step:  step,
	}
}

// ShardID returns the canonical AWS Kinesis shard ID for index k (e.g. shardId-000000000000).
func ShardID(idx int) string {
	return fmt.Sprintf("shardId-%012d", idx)
}

// ParseShardIndex parses "shardId-000000000002" into 2.
func ParseShardIndex(shardID string) (int, bool) {
	if !strings.HasPrefix(shardID, "shardId-") {
		return 0, false
	}
	raw := strings.TrimPrefix(shardID, "shardId-")
	if raw == "" {
		return 0, false
	}
	idx, err := strconv.Atoi(raw)
	if err != nil || idx < 0 {
		return 0, false
	}
	return idx, true
}

// HashKeyRange returns [StartingHashKey, EndingHashKey] decimal strings for shard idx.
func (r *ShardRing) HashKeyRange(idx int) HashKeyRange {
	start := new(big.Int).Mul(big.NewInt(int64(idx)), r.Step)
	var end *big.Int
	if idx == r.Count-1 {
		end = new(big.Int).Set(maxUint128)
	} else {
		nextStart := new(big.Int).Mul(big.NewInt(int64(idx+1)), r.Step)
		end = new(big.Int).Sub(nextStart, big.NewInt(1))
	}
	return HashKeyRange{
		StartingHashKey: start.String(),
		EndingHashKey:   end.String(),
	}
}

// Shards returns the complete ordered slice of virtual Shard descriptors.
func (r *ShardRing) Shards() []Shard {
	out := make([]Shard, r.Count)
	for i := 0; i < r.Count; i++ {
		out[i] = Shard{
			ShardId:      ShardID(i),
			HashKeyRange: r.HashKeyRange(i),
			SequenceNumberRange: SequenceNumberRange{
				StartingSequenceNumber: FormatSequenceNumber(i, 0, 0),
			},
		}
	}
	return out
}

// Route resolves (shardIdx, shardID) using ExplicitHashKey if non-empty,
// or uint128BE(md5(PartitionKey)) otherwise.
func (r *ShardRing) Route(partitionKey, explicitHashKey string) (int, string, error) {
	var hashKey *big.Int
	if explicitHashKey != "" {
		parsed, ok := new(big.Int).SetString(strings.TrimSpace(explicitHashKey), 10)
		if !ok || parsed.Sign() < 0 || parsed.Cmp(maxUint128) > 0 {
			return 0, "", fmt.Errorf("ExplicitHashKey %q must be a decimal integer in [0, 2^128-1]", explicitHashKey)
		}
		hashKey = parsed
	} else {
		sum := md5.Sum([]byte(partitionKey))
		hashKey = new(big.Int).SetBytes(sum[:])
	}

	idxBig := new(big.Int).Div(hashKey, r.Step)
	idx := int(idxBig.Int64())
	if idx < 0 {
		idx = 0
	}
	if idx >= r.Count {
		idx = r.Count - 1
	}
	return idx, ShardID(idx), nil
}

// FormatSequenceNumber produces a fixed 56-digit strictly numeric monotonic decimal
// SequenceNumber: "496582" + shardIdx(13d) + publishEpochMs(13d) + seq(24d).
func FormatSequenceNumber(shardIdx int, publishEpochMs int64, seq uint64) string {
	if shardIdx < 0 {
		shardIdx = 0
	}
	if publishEpochMs < 0 {
		publishEpochMs = 0
	}
	return fmt.Sprintf("496582%013d%013d%024d", shardIdx, publishEpochMs, seq)
}

// ParseSequenceNumber extracts (shardIdx, publishEpochMs, seq) from a 56-digit SequenceNumber.
func ParseSequenceNumber(s string) (shardIdx int, publishEpochMs int64, seq uint64, ok bool) {
	if len(s) != 56 || !strings.HasPrefix(s, "496582") {
		return 0, 0, 0, false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, 0, 0, false
		}
	}
	sh, err1 := strconv.Atoi(s[6:19])
	ms, err2 := strconv.ParseInt(s[19:32], 10, 64)
	sq, err3 := strconv.ParseUint(s[32:56], 10, 64)
	if err1 != nil || err2 != nil || err3 != nil {
		return 0, 0, 0, false
	}
	return sh, ms, sq, true
}

// IsValidNumericSequence checks that s is a non-empty ASCII decimal integer string.
func IsValidNumericSequence(s string) bool {
	if len(s) == 0 || len(s) > 128 {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}
