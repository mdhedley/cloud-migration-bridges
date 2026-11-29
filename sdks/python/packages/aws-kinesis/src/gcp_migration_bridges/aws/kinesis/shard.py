"""128-bit MD5 shard ring and 56-digit monotonic SequenceNumber helpers."""

from __future__ import annotations

import hashlib

TWO_128 = 1 << 128
MAX_UINT128 = TWO_128 - 1


def shard_id(idx: int) -> str:
    return f"shardId-{idx:012d}"


def parse_shard_index(raw_shard_id: str) -> int | None:
    if not raw_shard_id.startswith("shardId-"):
        return None
    suffix = raw_shard_id[len("shardId-") :]
    if not suffix.isdigit():
        return None
    return int(suffix)


def format_sequence_number(shard_idx: int, publish_epoch_ms: int, seq: int) -> str:
    return f"496582{max(0, shard_idx):013d}{max(0, publish_epoch_ms):013d}{max(0, seq):024d}"


def parse_sequence_number(seq_str: str) -> tuple[int, int, int] | None:
    if len(seq_str) != 56 or not seq_str.startswith("496582") or not seq_str.isdigit():
        return None
    return int(seq_str[6:19]), int(seq_str[19:32]), int(seq_str[32:56])


class ShardRing:
    """Partitions [0, 2^128 - 1] evenly across `count` virtual Kinesis shards."""

    def __init__(self, count: int = 4) -> None:
        if count < 1:
            raise ValueError("virtual shard count must be >= 1")
        self.count = count
        self.step = TWO_128 // count

    def hash_key_range(self, idx: int) -> dict[str, str]:
        start = idx * self.step
        end = MAX_UINT128 if idx == self.count - 1 else ((idx + 1) * self.step) - 1
        return {"StartingHashKey": str(start), "EndingHashKey": str(end)}

    def shards(self) -> list[dict[str, object]]:
        return [
            {
                "ShardId": shard_id(i),
                "HashKeyRange": self.hash_key_range(i),
                "SequenceNumberRange": {
                    "StartingSequenceNumber": format_sequence_number(i, 0, 0),
                },
            }
            for i in range(self.count)
        ]

    def route(self, partition_key: str, explicit_hash_key: str | None = None) -> tuple[int, str]:
        if explicit_hash_key is not None and explicit_hash_key != "":
            try:
                val = int(explicit_hash_key, 10)
            except ValueError as exc:
                raise ValueError(f"Invalid ExplicitHashKey: {explicit_hash_key!r}") from exc
            if val < 0 or val > MAX_UINT128:
                raise ValueError("ExplicitHashKey out of [0, 2^128 - 1] range")
            hash_key = val
        else:
            digest = hashlib.md5(partition_key.encode("utf-8")).digest()
            hash_key = int.from_bytes(digest, "big")

        idx = min(self.count - 1, hash_key // self.step)
        return idx, shard_id(idx)
