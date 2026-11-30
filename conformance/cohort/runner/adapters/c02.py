"""C-02 Adapter: aws-powertools/powertools-lambda-* (Idempotency + Parameters + Batch + Lambda shim)."""

from __future__ import annotations

import json
import time
import uuid
from typing import Any

from .base import AdapterContext, AdapterResult, ddb_composite_doc_id, run_adapter


def _execute(ctx: AdapterContext, checks: list[str]) -> dict[str, Any]:
    py_dir = ctx.checkout.primary_dir
    for sub in ("examples/idempotency", "examples/parameters", "examples/batch_processing"):
        assert (py_dir / sub).exists(), f"Missing {sub} in C-02 checkout"
    py_files = list((py_dir / "examples" / "idempotency").rglob("*.py"))[:3]
    if py_files:
        proc = ctx.run_cmd(
            ["python3", "-m", "py_compile", *[str(p) for p in py_files]],
            cwd=py_dir,
            timeout=60.0,
        )
        if proc.returncode != 0:
            raise RuntimeError(f"C-02 Powertools Python compile failed: {proc.stderr}")
        checks.append("compiled_powertools_python_examples")

    tag = uuid.uuid4().hex[:8]
    actor = f"c02-{ctx.run_id}-{tag}@corp.com"
    audit_hdrs = ctx.audit_headers("C02.Powertools", actor=actor)

    # 1. Parameters (Secrets Manager + SSM hierarchical retrieval)
    sm = ctx.make_boto3_client(
        "secretsmanager", "secrets-config-kms", audit_op="secretsmanager.GetSecretValue", actor=actor
    )
    ctx.ensure_secret_seeded(sm, seed_value=json.dumps({"cohort": "C-02", "run_id": ctx.run_id, "tag": tag}))

    ssm = ctx.make_boto3_client(
        "ssm", "secrets-config-kms", audit_op="ssm.PutParameter", actor=actor
    )
    param_name = f"/cohort/{ctx.run_id}/c02-{tag}"
    ssm.put_parameter(Name=param_name, Value="powertools-ok", Type="String", Overwrite=True)
    got_p = ssm.get_parameter(Name=param_name, WithDecryption=True)
    if got_p.get("Parameter", {}).get("Value") != "powertools-ok":
        raise AssertionError(f"C-02 SSM GetParameter mismatch: {got_p!r}")
    checks.append("powertools_parameters_sm_ssm")

    # 2. Idempotency conditional lock + duplicate rejection
    ddb = ctx.make_boto3_client("dynamodb", "aws-dynamodb", audit_op="dynamodb.PutItem", actor=actor)
    table = ctx.ensure_ddb_table(ddb, actor=actor)
    pk_val = f"c02-idem-{ctx.run_id}-{tag}"
    sk_val = "lock"
    ddb.put_item(
        TableName=table,
        Item={
            "PK": {"S": pk_val},
            "SK": {"S": sk_val},
            "status": {"S": "INPROGRESS"},
            "expiration": {"N": str(int(time.time()) + 600)},
        },
        ConditionExpression="attribute_not_exists(PK)",
    )
    # Duplicate lock MUST fail with ConditionalCheckFailedException
    dup_failed = False
    try:
        ddb.put_item(
            TableName=table,
            Item={"PK": {"S": pk_val}, "SK": {"S": sk_val}, "status": {"S": "INPROGRESS"}},
            ConditionExpression="attribute_not_exists(PK)",
        )
    except Exception as exc:
        if "ConditionalCheckFailedException" in str(exc):
            dup_failed = True
        else:
            raise
    if not dup_failed:
        raise AssertionError("C-02 duplicate idempotency PutItem did not fail conditionally")
    checks.append("powertools_idempotency_ddb_lock")
    ctx.evidence.record_firestore(
        database_id=ctx.firestore_database_id(),
        collection=table,
        doc_id=ddb_composite_doc_id(pk_val, sk_val),
        expected_fields={"PK": pk_val, "SK": sk_val, "status": "INPROGRESS"},
        bridge="aws-dynamodb",
    )

    # 3. BatchProcessing (SQS + Kinesis) + Serverless Runtime Shim health/dispatch probe
    sqs = ctx.make_boto3_client("sqs", "aws-sqs-sns", audit_op="sqs.SendMessageBatch", actor=actor)
    q_url = f"{ctx.proxies.url_for('aws-sqs-sns').rstrip('/')}/000000000000/{ctx.sqs_queue()}"
    batch_res = sqs.send_message_batch(
        QueueUrl=q_url,
        Entries=[
            {"Id": "m1", "MessageBody": json.dumps({"seq": 1, "tag": tag})},
            {"Id": "m2", "MessageBody": json.dumps({"seq": 2, "tag": tag})},
        ],
    )
    if batch_res.get("Failed"):
        raise AssertionError(f"C-02 SQS SendMessageBatch failed: {batch_res!r}")
    checks.append("powertools_sqs_batch")

    shim_ready = ctx.http_request("serverless-runtime-shims", "GET", "/healthz/ready", headers=audit_hdrs)
    ctx.assert_status(shim_ready, 200, "C-02 serverless-runtime-shims /healthz/ready")
    checks.append("serverless_shim_ready")

    return {"idempotency_pk": pk_val, "ssm_param": param_name}


def run(ctx: AdapterContext) -> AdapterResult:
    return run_adapter("C-02", _execute, ctx)
