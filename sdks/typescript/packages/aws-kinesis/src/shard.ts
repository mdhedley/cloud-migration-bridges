import { createHash } from "node:crypto";

const TWO_128 = 1n << 128n;
const MAX_UINT128 = TWO_128 - 1n;

export function shardId(idx: number): string {
  return `shardId-${String(idx).padStart(12, "0")}`;
}

export function parseShardIndex(rawShardId: string): number | null {
  if (!rawShardId.startsWith("shardId-")) {
    return null;
  }
  const suffix = rawShardId.slice("shardId-".length);
  if (!/^\d+$/.test(suffix)) {
    return null;
  }
  return Number.parseInt(suffix, 10);
}

export function formatSequenceNumber(shardIdx: number, publishEpochMs: number, seq: number): string {
  return (
    "496582" +
    String(Math.max(0, shardIdx)).padStart(13, "0") +
    String(Math.max(0, publishEpochMs)).padStart(13, "0") +
    String(Math.max(0, seq)).padStart(24, "0")
  );
}

export function parseSequenceNumber(
  seq: string,
): { shardIdx: number; publishEpochMs: number; seq: number } | null {
  if (seq.length !== 56 || !seq.startsWith("496582") || !/^\d+$/.test(seq)) {
    return null;
  }
  return {
    shardIdx: Number.parseInt(seq.slice(6, 19), 10),
    publishEpochMs: Number.parseInt(seq.slice(19, 32), 10),
    seq: Number.parseInt(seq.slice(32, 56), 10),
  };
}

export interface ShardDescriptor {
  readonly ShardId: string;
  readonly HashKeyRange: {
    readonly StartingHashKey: string;
    readonly EndingHashKey: string;
  };
  readonly SequenceNumberRange: {
    readonly StartingSequenceNumber: string;
  };
}

export class ShardRing {
  readonly count: number;
  readonly step: bigint;

  constructor(count = 4) {
    if (count < 1) {
      throw new Error("virtual shard count must be >= 1");
    }
    this.count = count;
    this.step = TWO_128 / BigInt(count);
  }

  hashKeyRange(idx: number): { StartingHashKey: string; EndingHashKey: string } {
    const start = BigInt(idx) * this.step;
    const end = idx === this.count - 1 ? MAX_UINT128 : BigInt(idx + 1) * this.step - 1n;
    return {
      StartingHashKey: start.toString(10),
      EndingHashKey: end.toString(10),
    };
  }

  shards(): ShardDescriptor[] {
    const out: ShardDescriptor[] = [];
    for (let i = 0; i < this.count; i++) {
      out.push({
        ShardId: shardId(i),
        HashKeyRange: this.hashKeyRange(i),
        SequenceNumberRange: {
          StartingSequenceNumber: formatSequenceNumber(i, 0, 0),
        },
      });
    }
    return out;
  }

  route(partitionKey: string, explicitHashKey?: string): { shardIdx: number; shardId: string } {
    let hashKey: bigint;
    if (explicitHashKey !== undefined && explicitHashKey !== "") {
      if (!/^\d+$/.test(explicitHashKey.trim())) {
        throw new Error(`Invalid ExplicitHashKey: ${explicitHashKey}`);
      }
      hashKey = BigInt(explicitHashKey.trim());
      if (hashKey < 0n || hashKey > MAX_UINT128) {
        throw new Error("ExplicitHashKey out of [0, 2^128 - 1] range");
      }
    } else {
      const hex = createHash("md5").update(partitionKey, "utf8").digest("hex");
      hashKey = BigInt(`0x${hex}`);
    }
    let idx = Number(hashKey / this.step);
    if (idx < 0) idx = 0;
    if (idx >= this.count) idx = this.count - 1;
    return { shardIdx: idx, shardId: shardId(idx) };
  }
}
