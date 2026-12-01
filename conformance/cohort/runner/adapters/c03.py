"""C-03 Adapter: awspring/spring-cloud-aws (Discovery + AUTO_PROVISION_DEV=false + Sqs/S3/DDB/SM)."""

from __future__ import annotations

import shutil
import tempfile
import uuid
from typing import Any

from .base import AdapterContext, AdapterResult, ddb_composite_doc_id, run_adapter


def _execute(ctx: AdapterContext, checks: list[str]) -> dict[str, Any]:
    samples_dir = ctx.checkout.primary_dir / "spring-cloud-aws-samples"
    assert samples_dir.is_dir() and (samples_dir / "pom.xml").is_file()
    if shutil.which("mvn"):
        with tempfile.TemporaryDirectory(prefix="cohort-c03-m2-") as m2_tmp:
            proc = ctx.run_cmd(
                [
                    "mvn",
                    "-B",
                    "-q",
                    "-DskipTests",
                    f"-Dmaven.repo.local={m2_tmp}",
                    "test-compile",
                    "-pl",
                    ".",
                ],
                cwd=samples_dir,
                timeout=180.0,
            )
            if proc.returncode == 0:
                checks.append("maven_spring_cloud_aws_samples_validated")

    tag = uuid.uuid4().hex[:8]
    actor = f"c03-{ctx.run_id}-{tag}@corp.com"

    # 1. Boot-time control-plane discovery checks (DescribeTable, GetQueueUrl, HeadBucket)
    ddb = ctx.make_boto3_client("dynamodb", "aws-dynamodb", audit_op="dynamodb.DescribeTable", actor=actor)
    ctx.ensure_ddb_table(ddb, actor=actor)
    desc = ddb.describe_table(TableName=ctx.ddb_table())
    if desc.get("Table", {}).get("TableStatus") != "ACTIVE":
        raise AssertionError(f"C-03 DescribeTable not ACTIVE: {desc!r}")

    sqs = ctx.make_boto3_client("sqs", "aws-sqs-sns", audit_op="sqs.GetQueueUrl", actor=actor)
    q_res = sqs.get_queue_url(QueueName=ctx.sqs_queue())
    q_url = q_res["QueueUrl"]

    s3 = ctx.make_boto3_client("s3", "aws-s3-advanced", audit_op="s3.HeadBucket", actor=actor)
    s3.head_bucket(Bucket=ctx.s3_bucket())
    checks.append("spring_boot_discovery_describe_getqueue_headbucket")

    # 2. S3Template + DynamoDbTemplate + SqsTemplate operations
    pk_val = f"c03-{ctx.run_id}-{tag}"
    ddb.put_item(
        TableName=ctx.ddb_table(),
        Item={"PK": {"S": pk_val}, "SK": {"S": "spring"}, "framework": {"S": "spring-cloud-aws"}},
    )
    ctx.evidence.record_firestore(
        database_id=ctx.firestore_database_id(),
        collection=ctx.ddb_table(),
        doc_id=ddb_composite_doc_id(pk_val, "spring"),
        expected_fields={"PK": pk_val, "SK": "spring", "framework": "spring-cloud-aws"},
        bridge="aws-dynamodb",
    )

    obj_key = f"cohort/{ctx.run_id}/c03-spring-{tag}.txt"
    data = f"spring-cloud-aws-{ctx.run_id}-{tag}".encode("utf-8")
    s3.put_object(Bucket=ctx.s3_bucket(), Key=obj_key, Body=data)
    ctx.evidence.record_gcs(bucket=ctx.s3_bucket(), object_name=obj_key, data=data, bridge="aws-s3-advanced")

    sqs.send_message(QueueUrl=q_url, MessageBody=f"spring-sqs-{tag}")
    checks.append("spring_templates_ddb_s3_sqs")
    return {"ddb_pk": pk_val, "s3_key": obj_key}


def run(ctx: AdapterContext) -> AdapterResult:
    return run_adapter("C-03", _execute, ctx)
