package awskinesis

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

type ShardDescriptor struct {
	ShardID                string
	StartingHashKey        string
	EndingHashKey          string
	StartingSequenceNumber string
}

type ShardRing struct {
	Count int
	Step  *big.Int
}

func NewShardRing(count int) *ShardRing {
	if count <= 0 {
		count = 4
	}
	return &ShardRing{
		Count: count,
		Step:  new(big.Int).Div(two128, big.NewInt(int64(count))),
	}
}

func ShardID(idx int) string {
	return fmt.Sprintf("shardId-%012d", idx)
}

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

func FormatSequenceNumber(shardIdx int, publishEpochMs int64, seq uint64) string {
	if shardIdx < 0 {
		shardIdx = 0
	}
	if publishEpochMs < 0 {
		publishEpochMs = 0
	}
	return fmt.Sprintf("496582%013d%013d%024d", shardIdx, publishEpochMs, seq)
}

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

func (r *ShardRing) Shards() []ShardDescriptor {
	out := make([]ShardDescriptor, r.Count)
	for i := 0; i < r.Count; i++ {
		start := new(big.Int).Mul(big.NewInt(int64(i)), r.Step)
		var end *big.Int
		if i == r.Count-1 {
			end = new(big.Int).Set(maxUint128)
		} else {
			nextStart := new(big.Int).Mul(big.NewInt(int64(i+1)), r.Step)
			end = new(big.Int).Sub(nextStart, big.NewInt(1))
		}
		out[i] = ShardDescriptor{
			ShardID:                ShardID(i),
			StartingHashKey:        start.String(),
			EndingHashKey:          end.String(),
			StartingSequenceNumber: FormatSequenceNumber(i, 0, 0),
		}
	}
	return out
}

func (r *ShardRing) Route(partitionKey, explicitHashKey string) (int, string, error) {
	var hashKey *big.Int
	if explicitHashKey != "" {
		parsed, ok := new(big.Int).SetString(strings.TrimSpace(explicitHashKey), 10)
		if !ok || parsed.Sign() < 0 || parsed.Cmp(maxUint128) > 0 {
			return 0, "", &BridgeError{Code: "InvalidArgumentException", Message: "ExplicitHashKey out of uint128 range", StatusCode: 400}
		}
		hashKey = parsed
	} else {
		sum := md5.Sum([]byte(partitionKey))
		hashKey = new(big.Int).SetBytes(sum[:])
	}
	idx := int(new(big.Int).Div(hashKey, r.Step).Int64())
	if idx < 0 {
		idx = 0
	}
	if idx >= r.Count {
		idx = r.Count - 1
	}
	return idx, ShardID(idx), nil
}
