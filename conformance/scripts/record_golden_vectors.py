#!/usr/bin/env python3
"""Live AWS & Azure Golden Wire-Vector Recorder & Weekly Drift Detector.

Used in two scenarios:
1. Initial Bridge Creation (`--mode seed`): Captures authoritative raw HTTP/wire
   request & response envelopes (status codes, headers, checksum formats, error bodies)
   from live ephemeral `gcp-bridge-vec-<run_id>` AWS and Azure resources and writes
   normalized golden JSON vectors into `conformance/vectors/golden/`.
2. Weekly Automated Drift Detection (`--mode verify`): Re-runs the exact SDK calls
   with the latest upstream `boto3` and `azure-*` client releases against live AWS &
   Azure APIs, normalizes volatile fields (RequestIds, Dates, account IDs), and diffs
   against committed golden vectors—exiting with code 2 and emitting a Markdown diff
   report whenever upstream cloud behavior or default SDK wire headers change!

Guaranteed Cleanup: Every ephemeral resource is prefixed with `gcp-bridge-vec-<run_id>`
and destroyed inside `finally:` blocks even if an assertion or network call fails.
"""

from __future__ import annotations

import argparse
import difflib
import json
import os
import pathlib
import sys
import uuid
from typing import Any

VOLATILE_HEADERS = {
    "date",
    "last-modified",
    "x-amzn-requestid",
    "x-amz-sts-extended-request-id",
    "x-amz-request-id",
    "x-amz-id-2",
    "x-ms-request-id",
    "x-ms-client-request-id",
    "x-ms-gateway-service-instanceid",
    "x-ms-activity-id",
    "x-ms-date",
    "x-ms-creation-time",
    "x-ms-time-next-visible",
    "server",
    "content-length",
}


def normalize_headers(headers: dict[str, Any]) -> dict[str, str]:
    out: dict[str, str] = {}
    for k, v in headers.items():
        lk = k.lower()
        if lk in VOLATILE_HEADERS:
            out[lk] = "<VOLATILE>"
        elif lk == "x-amz-crc32":
            out[lk] = "<CRC32_PRESENT>"
        elif lk == "etag":
            out[lk] = "<ETAG_PRESENT>"
        else:
            out[lk] = str(v)
    return dict(sorted(out.items()))


def capture_aws_vectors(run_id: str, region: str, kms_key_arn: str) -> dict[str, Any]:
    """Captures raw wire traces across STS, DynamoDB, SQS, SNS, S3, SSM, SecretsManager & KMS using botocore hooks."""
    import boto3  # type: ignore

    session = boto3.Session(region_name=region)
    recorded: dict[str, Any] = {"sdkVersion": boto3.__version__, "probes": {}}

    def attach_recorder(client: Any, probe_prefix: str) -> None:
        def _on_after_call(parsed: dict, context: dict, **kwargs: Any) -> None:
            err = parsed.get("Error")
            if isinstance(err, dict) and "service control policy" in str(err.get("Message", "")).lower():
                return
            http_resp = parsed.get("ResponseMetadata", {})
            op_model = kwargs.get("model") or context.get("operation_model")
            op_name = op_model.name if op_model else "Unknown"
            status_code = http_resp.get("HTTPStatusCode", 0)
            clean_parsed = {k: v for k, v in parsed.items() if k != "ResponseMetadata"}
            clean_err = {"Code": err.get("Code"), "Type": err.get("Type")} if isinstance(err, dict) else None
            recorded["probes"][f"{probe_prefix}.{op_name}.{status_code}"] = {
                "httpStatusCode": status_code,
                "headers": normalize_headers(http_resp.get("HTTPHeaders", {})),
                "errorShape": clean_err,
                "topLevelKeys": sorted(clean_parsed.keys()),
            }

        client.meta.events.register("after-call.*.*", _on_after_call)

    from botocore.exceptions import ClientError  # type: ignore

    def _is_scp_deny(exc: Exception) -> bool:
        return isinstance(exc, ClientError) and "service control policy" in str(exc).lower()

    # 0. STS (captures live AWS Query XML + SigV4 wire headers for the Stage 1 STS Broker)
    sts = session.client("sts")
    attach_recorder(sts, "sts")
    sts.get_caller_identity()

    # 1. DynamoDB (On-Demand PAY_PER_REQUEST — Free Tier / fractions of a cent, deleted in finally)
    ddb = session.client("dynamodb")
    attach_recorder(ddb, "dynamodb")
    table_name = f"gcp-bridge-vec-{run_id}"
    try:
        ddb.create_table(
            TableName=table_name,
            KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
            BillingMode="PAY_PER_REQUEST",
        )
        ddb.get_waiter("table_exists").wait(TableName=table_name)
        ddb.put_item(TableName=table_name, Item={"pk": {"S": "v1"}, "qty": {"N": "42"}})
        ddb.get_item(TableName=table_name, Key={"pk": {"S": "v1"}}, ConsistentRead=True)
        try:
            ddb.put_item(
                TableName=table_name,
                Item={"pk": {"S": "v1"}},
                ConditionExpression="attribute_not_exists(pk)",
            )
        except ddb.exceptions.ConditionalCheckFailedException:
            pass
    except Exception as exc:
        if not _is_scp_deny(exc):
            raise
        print(f"[scp-skip] DynamoDB skipped due to AWS Org SCP: {exc}")
    finally:
        try:
            ddb.delete_table(TableName=table_name)
        except Exception:
            pass

    # 2. SQS (captures current default AWS JSON 1.0 vs Query protocol headers & MD5 behavior)
    sqs = session.client("sqs")
    attach_recorder(sqs, "sqs")
    q_url = ""
    try:
        q_url = sqs.create_queue(QueueName=f"gcp-bridge-vec-{run_id}")["QueueUrl"]
        sqs.send_message(
            QueueUrl=q_url,
            MessageBody='{"hello":"bridge"}',
            MessageAttributes={"env": {"DataType": "String", "StringValue": "ci"}},
        )
        msgs = sqs.receive_message(QueueUrl=q_url, MaxNumberOfMessages=1, MessageAttributeNames=["All"]).get("Messages", [])
        if msgs:
            sqs.delete_message(QueueUrl=q_url, ReceiptHandle=msgs[0]["ReceiptHandle"])
    except Exception as exc:
        if not _is_scp_deny(exc):
            raise
        print(f"[scp-skip] SQS skipped due to AWS Org SCP: {exc}")
    finally:
        if q_url:
            try:
                sqs.delete_queue(QueueUrl=q_url)
            except Exception:
                pass

    # 3. SNS (captures AWS Query XML wire response & TopicArn envelope)
    sns = session.client("sns")
    attach_recorder(sns, "sns")
    topic_arn = ""
    try:
        topic_arn = sns.create_topic(Name=f"gcp-bridge-vec-{run_id}")["TopicArn"]
        sns.publish(TopicArn=topic_arn, Message="hello-sns-bridge")
    except Exception as exc:
        if not _is_scp_deny(exc):
            raise
        print(f"[scp-skip] SNS skipped due to AWS Org SCP: {exc}")
    finally:
        if topic_arn:
            try:
                sns.delete_topic(TopicArn=topic_arn)
            except Exception:
                pass

    # 4. S3 (captures REST-XML headers, ETag quoting, and default x-amz-checksum-* behavior)
    s3 = session.client("s3")
    attach_recorder(s3, "s3")
    bucket_name = f"gcp-bridge-vec-{run_id}"
    try:
        create_kwargs: dict[str, Any] = {"Bucket": bucket_name}
        if region != "us-east-1":
            create_kwargs["CreateBucketConfiguration"] = {"LocationConstraint": region}
        s3.create_bucket(**create_kwargs)
        s3.put_object(Bucket=bucket_name, Key="probe.txt", Body=b"hello-s3-bridge")
        obj = s3.get_object(Bucket=bucket_name, Key="probe.txt")
        obj["Body"].read()
        s3.delete_object(Bucket=bucket_name, Key="probe.txt")
    except Exception as exc:
        if not _is_scp_deny(exc):
            raise
        print(f"[scp-skip] S3 skipped due to AWS Org SCP: {exc}")
    finally:
        try:
            s3.delete_bucket(Bucket=bucket_name)
        except Exception:
            pass

    # 5. EventBridge, SSM Parameter Store & Secrets Manager
    ev = session.client("events")
    attach_recorder(ev, "events")
    bus_name = f"gcp-bridge-vec-{run_id}"
    try:
        ev.create_event_bus(Name=bus_name)
        ev.put_events(
            Entries=[
                {
                    "Source": "com.gcp.bridge.ci",
                    "DetailType": "VectorProbe",
                    "Detail": '{"ok":true}',
                    "EventBusName": bus_name,
                }
            ]
        )
    except Exception as exc:
        if not _is_scp_deny(exc):
            raise
        print(f"[scp-skip] EventBridge skipped due to AWS Org SCP: {exc}")
    finally:
        try:
            ev.delete_event_bus(Name=bus_name)
        except Exception:
            pass

    ssm = session.client("ssm")
    attach_recorder(ssm, "ssm")
    param_name = f"/gcp-bridge-vec/{run_id}/cfg"
    try:
        ssm.put_parameter(Name=param_name, Value="v1", Type="String", Overwrite=True)
        ssm.get_parameter(Name=param_name)
    except Exception as exc:
        if not _is_scp_deny(exc):
            raise
        print(f"[scp-skip] SSM skipped due to AWS Org SCP: {exc}")
    finally:
        try:
            ssm.delete_parameter(Name=param_name)
        except Exception:
            pass

    sm = session.client("secretsmanager")
    attach_recorder(sm, "secretsmanager")
    sec_name = f"gcp-bridge-vec-{run_id}"
    try:
        sm.create_secret(Name=sec_name, SecretString='{"token":"test"}')
        sm.get_secret_value(SecretId=sec_name)
    except Exception as exc:
        if not _is_scp_deny(exc):
            raise
        print(f"[scp-skip] SecretsManager skipped due to AWS Org SCP: {exc}")
    finally:
        try:
            sm.delete_secret(SecretId=sec_name, ForceDeleteWithoutRecovery=True)
        except Exception:
            pass

    # 6. KMS (uses persistent CI KMS key when create_kms_key=true)
    if kms_key_arn:
        kms = session.client("kms")
        attach_recorder(kms, "kms")
        ct = kms.encrypt(
            KeyId=kms_key_arn,
            Plaintext=b"vector-probe",
            EncryptionContext={"tenant": "ci"},
        )["CiphertextBlob"]
        kms.decrypt(CiphertextBlob=ct, EncryptionContext={"tenant": "ci"})

    return recorded


def capture_azure_vectors(run_id: str, rg: str, location: str, sub_id: str) -> dict[str, Any]:
    """Captures raw wire traces from Azure Storage (Blob, Queue & Table) using Entra OIDC credentials."""
    from azure.core.credentials import AzureNamedKeyCredential  # type: ignore
    from azure.data.tables import TableServiceClient  # type: ignore
    from azure.identity import DefaultAzureCredential  # type: ignore
    from azure.mgmt.storage import StorageManagementClient  # type: ignore
    from azure.storage.blob import BlobServiceClient  # type: ignore
    from azure.storage.queue import QueueServiceClient  # type: ignore

    cred = DefaultAzureCredential()
    storage_mgmt = StorageManagementClient(cred, sub_id)
    acct_name = f"gcpvec{run_id[:10]}".lower()
    recorded: dict[str, Any] = {"probes": {}}

    def make_hook(svc_prefix: str):
        def _on_response(response: Any) -> None:
            http_req = response.http_request
            http_resp = response.http_response
            x_ms_headers = {
                k.lower(): v
                for k, v in http_resp.headers.items()
                if k.lower().startswith("x-ms-") or k.lower() in ("etag", "content-type")
            }
            ver = x_ms_headers.get("x-ms-version", "unknown")
            recorded["probes"][f"{svc_prefix}.{http_req.method}.{http_resp.status_code}.{ver}"] = {
                "statusCode": http_resp.status_code,
                "headers": normalize_headers(x_ms_headers),
            }

        return _on_response

    try:
        poller = storage_mgmt.storage_accounts.begin_create(
            rg,
            acct_name,
            {
                "location": location,
                "kind": "StorageV2",
                "sku": {"name": "Standard_LRS"},
                "properties": {"allowBlobPublicAccess": False},
            },
        )
        acct = poller.result()
        keys_resp = storage_mgmt.storage_accounts.list_keys(rg, acct_name)
        keys_dict = keys_resp.as_dict() if hasattr(keys_resp, "as_dict") else dict(keys_resp)
        acct_key = keys_dict["keys"][0]["value"]

        # 1. Azure Blob Storage
        blob_svc = BlobServiceClient(
            account_url=f"https://{acct_name}.blob.core.windows.net",
            credential=acct_key,
            raw_response_hook=make_hook("azure-blob"),
        )
        container = blob_svc.create_container("vec-test", raw_response_hook=make_hook("azure-blob"))
        blob = container.get_blob_client("probe.txt")
        blob.upload_blob(b"hello-gcp-bridge", overwrite=True, raw_response_hook=make_hook("azure-blob"))
        blob.download_blob(raw_response_hook=make_hook("azure-blob")).readall()

        # 2. Azure Queue Storage
        q_svc = QueueServiceClient(
            account_url=f"https://{acct_name}.queue.core.windows.net",
            credential=acct_key,
        )
        q_client = q_svc.create_queue("vec-queue", raw_response_hook=make_hook("azure-queue"))
        msg = q_client.send_message("hello-queue-bridge", raw_response_hook=make_hook("azure-queue"))
        q_client.delete_message(msg.id, msg.pop_receipt, raw_response_hook=make_hook("azure-queue"))

        # 3. Azure Table Storage
        tbl_svc = TableServiceClient(
            endpoint=f"https://{acct_name}.table.core.windows.net",
            credential=AzureNamedKeyCredential(acct_name, acct_key),
        )
        tbl = tbl_svc.create_table("vectable", raw_response_hook=make_hook("azure-table"))
        tbl.upsert_entity(
            {"PartitionKey": "pk1", "RowKey": "rk1", "qty": 42},
            raw_response_hook=make_hook("azure-table"),
        )
        tbl.get_entity("pk1", "rk1", raw_response_hook=make_hook("azure-table"))
        _ = acct
    finally:
        try:
            storage_mgmt.storage_accounts.delete(rg, acct_name)
        except Exception:
            pass

    return recorded


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["seed", "verify"], default="verify")
    parser.add_argument("--cloud", choices=["aws", "azure", "both"], default="both")
    parser.add_argument("--vectors-dir", default="conformance/vectors/golden")
    parser.add_argument("--diff-report", default="/tmp/golden-vector-diff.md")
    args = parser.parse_args()

    run_id = uuid.uuid4().hex[:10]
    vec_dir = pathlib.Path(args.vectors_dir)
    vec_dir.mkdir(parents=True, exist_ok=True)

    results: dict[str, dict[str, Any]] = {}
    if args.cloud in ("aws", "both"):
        results["aws-live-wire"] = capture_aws_vectors(
            run_id=run_id,
            region=os.environ.get("AWS_VECTOR_REGION", "us-east-1"),
            kms_key_arn=os.environ.get("AWS_VECTOR_KMS_KEY_ARN", ""),
        )
    if args.cloud in ("azure", "both"):
        results["azure-live-wire"] = capture_azure_vectors(
            run_id=run_id,
            rg=os.environ.get("AZURE_VECTOR_RG", "rg-gcp-bridge-vectors"),
            location=os.environ.get("AZURE_VECTOR_LOCATION", "eastus"),
            sub_id=os.environ["AZURE_SUBSCRIPTION_ID"],
        )

    diffs: list[str] = []
    for name, payload in results.items():
        # Strip SDK patch version string when comparing wire structure so minor bumps only alert on actual wire changes
        wire_only = {"probes": payload["probes"]}
        target = vec_dir / f"{name}.golden.json"
        formatted = json.dumps(wire_only, indent=2, sort_keys=True) + "\n"

        if args.mode == "seed" or not target.exists():
            target.write_text(formatted, encoding="utf-8")
            print(f"Seeded golden vector file: {target}")
            continue

        committed = target.read_text(encoding="utf-8")
        if committed != formatted:
            udiff = "".join(
                difflib.unified_diff(
                    committed.splitlines(keepends=True),
                    formatted.splitlines(keepends=True),
                    fromfile=f"a/{target}",
                    tofile=f"b/{target} (live SDK {payload.get('sdkVersion', 'latest')})",
                )
            )
            diffs.append(f"### `{target}`\n```diff\n{udiff}\n```")

    if diffs:
        report = (
            "## Live Cloud Golden Test Vector Drift Detected\n\n"
            "The weekly live AWS/Azure wire-probe detected changes in actual SDK wire headers, status codes, or response shapes:\n\n"
            + "\n\n".join(diffs)
            + "\n\n### Next Steps\n"
            "1. Inspect the wire diff above (e.g., new default checksum headers, protocol version bump, or error shape change).\n"
            "2. Update the affected Stage 1 Go bridge (`bridges/`) and Stage 2 SDKs (`sdks/`) if needed.\n"
            "3. Refresh golden vectors via `gh workflow run weekly-golden-vectors.yml -f mode=seed_pr`.\n"
        )
        pathlib.Path(args.diff_report).write_text(report, encoding="utf-8")
        print(report)
        return 2

    print("All live cloud wire probes match committed golden vectors 100%.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
