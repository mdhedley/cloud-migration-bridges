"""C-05 Adapter: aws-samples/amazon-kinesis-socket-server-sample (Kinesis + KCL DDB lease)."""

from __future__ import annotations

import json
import time
import uuid
from typing import Any

from .base import AdapterContext, AdapterResult, ddb_composite_doc_id, run_adapter


def _execute(ctx: AdapterContext, checks: list[str]) -> dict[str, Any]:
    primary = ctx.checkout.primary_dir
    assert (primary / "pom.xml").is_file() or any(primary.rglob("*.java")), (
        "C-05 checkout missing Java/Maven sources"
    )
    checks.append("kcl_sample_sources_present")

    tag = uuid.uuid4().hex[:8]
    actor = f"c05-{ctx.run_id}-{tag}@corp.com"

    kin = ctx.make_boto3_client("kinesis", "aws-kinesis", audit_op="kinesis.PutRecords", actor=actor)
    stream = ctx.kinesis_stream()
    shards = kin.list_shards(StreamName=stream).get("Shards") or []
    if not shards:
        raise AssertionError(f"C-05 ListShards returned empty for {stream}")
    known_shards = {s["ShardId"] for s in shards}

    expected_bytes = f"kcl-socket-event-{ctx.run_id}-{tag}".encode("utf-8")
    put_res = kin.put_record(
        StreamName=stream,
        Data=expected_bytes,
        PartitionKey=f"kcl-{tag}",
    )
    shard_id = put_res["ShardId"]
    if shard_id not in known_shards:
        raise AssertionError(
            f"C-05 PutRecord returned unexpected ShardId {shard_id!r}; known={sorted(known_shards)!r}"
        )
    seq = put_res["SequenceNumber"]

    it = kin.get_shard_iterator(
        StreamName=stream,
        ShardId=shard_id,
        ShardIteratorType="AT_SEQUENCE_NUMBER",
        StartingSequenceNumber=seq,
    )["ShardIterator"]

    deadline = time.monotonic() + 15.0
    found = False
    last_recs: list[dict[str, Any]] = []
    for attempt in range(15):
        resp = kin.get_records(ShardIterator=it, Limit=10)
        recs = resp.get("Records") or []
        last_recs = recs
        if any(expected_bytes == r.get("Data") for r in recs):
            found = True
            break
        it = resp.get("NextShardIterator") or it
        if attempt < 14 and time.monotonic() < deadline:
            time.sleep(0.5)
        else:
            break
    if not found:
        raise AssertionError(f"C-05 GetRecords did not return written record: {last_recs!r}")
    checks.append("kinesis_put_iterator_get_records")

    # KCL lease checkpoint table update in DynamoDB
    ddb = ctx.make_boto3_client("dynamodb", "aws-dynamodb", audit_op="dynamodb.PutItem", actor=actor)
    table = ctx.ensure_ddb_table(ddb, actor=actor)
    pk_val = f"c05-kcl-{tag}"
    ddb.put_item(
        TableName=table,
        Item={
            "PK": {"S": pk_val},
            "SK": {"S": shard_id},
            "checkpoint": {"S": str(seq)},
            "leaseOwner": {"S": f"worker-{tag}"},
        },
        ConditionExpression="attribute_not_exists(PK)",
    )
    ctx.evidence.record_firestore(
        database_id=ctx.firestore_database_id(),
        collection=table,
        doc_id=ddb_composite_doc_id(pk_val, shard_id),
        expected_fields={"PK": pk_val, "SK": shard_id, "checkpoint": str(seq)},
        bridge="aws-dynamodb",
    )
    checks.append("kcl_dynamodb_lease_checkpoint")
    return {"shard_id": shard_id, "sequence_number": str(seq)}


def run(ctx: AdapterContext) -> AdapterResult:
    return run_adapter("C-05", _execute, ctx)
