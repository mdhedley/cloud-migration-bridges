"""C-01 Adapter: awsdocs/aws-doc-sdk-examples (Multi-language AWS SDKs -> 6 live bridges)."""

from __future__ import annotations

import base64
import json
import os
import shutil
import tempfile
import urllib.parse
import uuid
from pathlib import Path
from typing import Any

from .base import (
    AdapterContext,
    AdapterResult,
    ddb_composite_doc_id,
    run_adapter,
)


def _execute(ctx: AdapterContext, checks: list[str]) -> dict[str, Any]:
    primary = ctx.checkout.primary_dir
    # Verify multi-language subpaths & compile/syntax-check upstream code from pinned commit.
    py_dir = primary / "python" / "example_code" / "dynamodb"
    go_dir = primary / "gov2" / "dynamodb" / "scenarios"
    assert py_dir.is_dir() and any(py_dir.rglob("*.py")), f"Missing Python examples in {py_dir}"
    assert go_dir.is_dir() and any(go_dir.rglob("*.go")), f"Missing Go examples in {go_dir}"

    py_samples = sorted(py_dir.glob("*.py"))[:5]
    if py_samples:
        proc = ctx.run_cmd(
            ["python3", "-m", "py_compile", *[str(p) for p in py_samples]],
            cwd=py_dir,
            timeout=60.0,
        )
        if proc.returncode != 0:
            raise RuntimeError(f"C-01 Python sample compile failed: {proc.stderr}")
        checks.append(f"compiled_python_samples:{len(py_samples)}")

    if shutil.which("go") and (go_dir / "go.mod").is_file():
        go_tmp = Path(tempfile.mkdtemp(prefix="cohort-c01-go-"))
        try:
            existing_flags = os.environ.get("GOFLAGS", "").strip()
            go_flags = f"{existing_flags} -modcacherw".strip() if "-modcacherw" not in existing_flags else existing_flags
            go_env = {
                "GOCACHE": str(go_tmp / "gocache"),
                "GOMODCACHE": str(go_tmp / "gomodcache"),
                "GOPATH": str(go_tmp / "gopath"),
                "GOFLAGS": go_flags,
            }
            proc = ctx.run_cmd(["go", "build", "./..."], cwd=go_dir, env=go_env, timeout=180.0)
            if proc.returncode == 0:
                checks.append("compiled_gov2_dynamodb_scenarios")
        finally:
            for root_p, dirs, files in os.walk(go_tmp):
                for d in dirs:
                    try:
                        os.chmod(os.path.join(root_p, d), 0o700)
                    except OSError:
                        pass
                for f in files:
                    try:
                        os.chmod(os.path.join(root_p, f), 0o600)
                    except OSError:
                        pass
            shutil.rmtree(go_tmp, ignore_errors=True)

    tag = uuid.uuid4().hex[:8]
    actor = f"c01-{ctx.run_id}-{tag}@corp.com"
    audit_hdrs = ctx.audit_headers("C01.MultiServiceFlow", actor=actor)

    # 1. DynamoDB CRUD + BatchWrite via boto3 against live aws-dynamodb Cloud Run proxy
    ddb = ctx.make_boto3_client("dynamodb", "aws-dynamodb", audit_op="dynamodb.PutItem", actor=actor)
    table = ctx.ensure_ddb_table(ddb, actor=actor)
    pk_val = f"c01-{ctx.run_id}-{tag}"
    sk_val = "v1"
    ddb.put_item(
        TableName=table,
        Item={
            "PK": {"S": pk_val},
            "SK": {"S": sk_val},
            "cohort": {"S": "C-01"},
            "qty": {"N": "42"},
            "run_id": {"S": ctx.run_id},
        },
    )
    got = ddb.get_item(TableName=table, Key={"PK": {"S": pk_val}, "SK": {"S": sk_val}})
    item = got.get("Item") or {}
    if item.get("cohort", {}).get("S") != "C-01":
        raise AssertionError(f"C-01 DynamoDB GetItem mismatch: {got!r}")
    checks.append("dynamodb_boto3_put_get")

    ctx.evidence.record_firestore(
        database_id=ctx.firestore_database_id(),
        collection=table,
        doc_id=ddb_composite_doc_id(pk_val, sk_val),
        expected_fields={"PK": pk_val, "SK": sk_val, "cohort": "C-01", "qty": 42},
        bridge="aws-dynamodb",
    )

    # 2. S3 PutObject + GetObject + Presigned URL via boto3 against live aws-s3-advanced
    s3 = ctx.make_boto3_client("s3", "aws-s3-advanced", audit_op="s3.PutObject", actor=actor)
    bucket = ctx.s3_bucket()
    obj_key = f"cohort/{ctx.run_id}/c01-{tag}.txt"
    payload = f"c01-s3-payload-{ctx.run_id}-{tag}".encode("utf-8")
    s3.put_object(Bucket=bucket, Key=obj_key, Body=payload, ContentType="text/plain")
    s3_got = s3.get_object(Bucket=bucket, Key=obj_key)
    if s3_got["Body"].read() != payload:
        raise AssertionError("C-01 S3 GetObject body mismatch")
    presigned = s3.generate_presigned_url(
        "get_object", Params={"Bucket": bucket, "Key": obj_key}, ExpiresIn=120
    )
    if not presigned:
        raise AssertionError("C-01 S3 presigned URL empty")
    checks.append("s3_boto3_put_get_presign")
    ctx.evidence.record_gcs(
        bucket=bucket, object_name=obj_key, data=payload, bridge="aws-s3-advanced"
    )

    # 3. KMS Encrypt / Decrypt + Secrets Manager + SSM via secrets-config-kms
    kms = ctx.make_boto3_client("kms", "secrets-config-kms", audit_op="kms.Encrypt", actor=actor)
    enc = kms.encrypt(KeyId=ctx.kms_key_id(), Plaintext=b"c01-envelope-secret")
    dec = kms.decrypt(CiphertextBlob=enc["CiphertextBlob"])
    if dec.get("Plaintext") != b"c01-envelope-secret":
        raise AssertionError("C-01 KMS Encrypt/Decrypt roundtrip mismatch")
    checks.append("kms_encrypt_decrypt")

    sm = ctx.make_boto3_client(
        "secretsmanager", "secrets-config-kms", audit_op="secretsmanager.GetSecretValue", actor=actor
    )
    ctx.ensure_secret_seeded(sm, seed_value=json.dumps({"cohort": "C-01", "run_id": ctx.run_id, "tag": tag}))
    checks.append("secretsmanager_get")

    # 4. EventBridge PutEvents + Kinesis PutRecord + SQS SendMessage/ReceiveMessage
    eb = ctx.make_boto3_client(
        "events", "aws-eventbridge", audit_op="events.PutEvents", actor=actor
    )
    eb_res = eb.put_events(
        Entries=[
            {
                "Source": "c01.sdk.examples",
                "DetailType": "CohortProbe",
                "Detail": json.dumps({"run_id": ctx.run_id, "tag": tag}),
                "EventBusName": "default",
            }
        ]
    )
    if eb_res.get("FailedEntryCount", 1) != 0:
        raise AssertionError(f"C-01 EventBridge PutEvents failed: {eb_res!r}")
    checks.append("eventbridge_put_events")

    kin = ctx.make_boto3_client(
        "kinesis", "aws-kinesis", audit_op="kinesis.PutRecord", actor=actor
    )
    kin_res = kin.put_record(
        StreamName=ctx.kinesis_stream(),
        Data=f"c01-kin-{tag}".encode("utf-8"),
        PartitionKey=pk_val,
    )
    if not kin_res.get("SequenceNumber"):
        raise AssertionError(f"C-01 Kinesis PutRecord missing SequenceNumber: {kin_res!r}")
    checks.append("kinesis_put_record")

    sqs = ctx.make_boto3_client("sqs", "aws-sqs-sns", audit_op="sqs.SendMessage", actor=actor)
    q_url = f"{ctx.proxies.url_for('aws-sqs-sns').rstrip('/')}/000000000000/{ctx.sqs_queue()}"
    msg_body = json.dumps({"cohort": "C-01", "run_id": ctx.run_id, "tag": tag})
    send_res = sqs.send_message(QueueUrl=q_url, MessageBody=msg_body)
    msg_id = send_res.get("MessageId", "")
    if not msg_id:
        raise AssertionError(f"C-01 SQS SendMessage missing MessageId: {send_res!r}")
    checks.append("sqs_send_message")

    # Also test STS AssumeRoleWithWebIdentity with signed RS256 OIDC JWT
    web_tok = ctx.mint_jwt(actor)
    sts_form = (
        "Action=AssumeRoleWithWebIdentity&Version=2011-06-15"
        f"&RoleArn=arn:aws:iam::000000000000:role/cohort-{ctx.run_id}"
        f"&RoleSessionName=c01-{tag}"
        f"&WebIdentityToken={urllib.parse.quote(web_tok, safe='')}"
    )
    sts_reply = ctx.http_request(
        "aws-dynamodb",
        "POST",
        "/",
        headers={"Content-Type": "application/x-www-form-urlencoded", **audit_hdrs},
        body=sts_form,
    )
    ctx.assert_status(sts_reply, 200, "C-01 STS AssumeRoleWithWebIdentity")
    if "AccessKeyId" not in sts_reply.text():
        raise AssertionError(f"C-01 STS AssumeRoleWithWebIdentity missing AccessKeyId: {sts_reply.text()[:300]}")
    checks.append("sts_assume_role_with_web_identity")
    ctx.evidence.record_audit_marker(
        cohort_id="C-01",
        request_reason=audit_hdrs["X-Goog-Request-Reason"],
        custom_actor=actor,
        federated_subject=actor,
    )

    return {
        "dynamodb_table": table,
        "s3_key": obj_key,
        "sqs_message_id": msg_id,
        "actor": actor,
    }


def run(ctx: AdapterContext) -> AdapterResult:
    return run_adapter("C-01", _execute, ctx)
