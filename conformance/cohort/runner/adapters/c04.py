"""C-04 Adapter: aws-samples/sample-bulk-sms-and-scheduling + amazon-s3-endedupe."""

from __future__ import annotations

import json
import uuid
from typing import Any

from .base import AdapterContext, AdapterResult, ddb_composite_doc_id, run_adapter


def _execute(ctx: AdapterContext, checks: list[str]) -> dict[str, Any]:
    primary = ctx.checkout.primary_dir
    endedupe = next(iter(ctx.checkout.companion_dirs.values()))
    assert any(primary.rglob("*.py")), "C-04 primary missing Python sources"
    assert any(endedupe.rglob("*.py")), "C-04 companion amazon-s3-endedupe missing Python sources"
    checks.append("upstream_python_pipelines_present")

    tag = uuid.uuid4().hex[:8]
    actor = f"c04-{ctx.run_id}-{tag}@corp.com"

    # S3 upload -> KMS envelope -> EventBridge notification -> DynamoDB dedupe -> SQS dispatch
    s3 = ctx.make_boto3_client("s3", "aws-s3-advanced", audit_op="s3.PutObject", actor=actor)
    obj_key = f"cohort/{ctx.run_id}/c04-endedupe-{tag}.csv"
    csv_bytes = f"id,phone\n1,+1555000{tag[:4]}\n".encode("utf-8")
    s3.put_object(Bucket=ctx.s3_bucket(), Key=obj_key, Body=csv_bytes, ContentType="text/csv")
    ctx.evidence.record_gcs(
        bucket=ctx.s3_bucket(), object_name=obj_key, data=csv_bytes, bridge="aws-s3-advanced"
    )

    kms = ctx.make_boto3_client(
        "kms", "secrets-config-kms", audit_op="kms.GenerateDataKey", actor=actor
    )
    dk = kms.generate_data_key(KeyId=ctx.kms_key_id(), KeySpec="AES_256")
    if len(dk.get("Plaintext", b"")) != 32:
        raise AssertionError("C-04 KMS GenerateDataKey did not return 256-bit key")

    eb = ctx.make_boto3_client(
        "events", "aws-eventbridge", audit_op="events.PutEvents", actor=actor
    )
    eb.put_events(
        Entries=[
            {
                "Source": "aws.s3",
                "DetailType": "Object Created",
                "Detail": json.dumps({"bucket": ctx.s3_bucket(), "key": obj_key}),
                "EventBusName": "default",
            }
        ]
    )

    ddb = ctx.make_boto3_client("dynamodb", "aws-dynamodb", audit_op="dynamodb.PutItem", actor=actor)
    table = ctx.ensure_ddb_table(ddb, actor=actor)
    pk_val = f"c04-dedupe-{tag}"
    ddb.put_item(
        TableName=table,
        Item={"PK": {"S": pk_val}, "SK": {"S": obj_key}, "deduped": {"BOOL": True}},
        ConditionExpression="attribute_not_exists(PK)",
    )
    ctx.evidence.record_firestore(
        database_id=ctx.firestore_database_id(),
        collection=table,
        doc_id=ddb_composite_doc_id(pk_val, obj_key),
        expected_fields={"PK": pk_val, "SK": obj_key, "deduped": True},
        bridge="aws-dynamodb",
    )

    sqs = ctx.make_boto3_client("sqs", "aws-sqs-sns", audit_op="sqs.SendMessage", actor=actor)
    q_url = sqs.get_queue_url(QueueName=ctx.sqs_queue())["QueueUrl"]
    sqs.send_message(QueueUrl=q_url, MessageBody=json.dumps({"s3_key": obj_key, "tag": tag}))
    checks.append("s3_kms_eventbridge_ddb_sqs_pipeline")
    return {"s3_key": obj_key, "ddb_pk": pk_val}


def run(ctx: AdapterContext) -> AdapterResult:
    return run_adapter("C-04", _execute, ctx)
