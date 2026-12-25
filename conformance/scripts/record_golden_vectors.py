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
import base64
import difflib
import hashlib
import hmac
import json
import os
import pathlib
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from typing import Any

VOLATILE_HEADERS = {
    "date",
    "last-modified",
    "x-amzn-requestid",
    "x-amz-sts-extended-request-id",
    "x-amz-request-id",
    "x-amz-id-2",
    "x-amz-bucket-arn",
    "x-ms-request-id",
    "x-ms-client-request-id",
    "x-ms-gateway-service-instanceid",
    "x-ms-activity-id",
    "x-ms-date",
    "x-ms-creation-time",
    "x-ms-time-next-visible",
    "x-ms-request-charge",
    "x-ms-session-token",
    "x-ms-cosmos-llsn",
    "x-ms-cosmos-item-llsn",
    "x-ms-global-committed-lsn",
    "x-ms-last-state-change-utc",
    "x-ms-keyvault-region",
    "x-ms-keyvault-network-info",
    "location",
    "server",
    "content-length",
}


_EPHEMERAL_RUN_RE = re.compile(r"gcp-bridge-vec-[0-9a-zA-Z_-]+")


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
        elif lk == "x-ms-continuation":
            out[lk] = "<CONTINUATION_PRESENT>"
        elif lk == "brokerproperties":
            try:
                bp = json.loads(str(v))
                out[lk] = f"<BROKER_PROPS:{','.join(sorted(bp.keys()))}>"
            except Exception:  # noqa: BLE001 — preserve placeholder on non-JSON broker properties
                out[lk] = "<BROKER_PROPS>"
        else:
            out[lk] = _EPHEMERAL_RUN_RE.sub("gcp-bridge-vec-<RUN_ID>", str(v))
    return dict(sorted(out.items()))


def _is_scp_deny(exc: Exception) -> bool:
    return "service control policy" in str(exc).lower()


def _attach_botocore_recorder(client: Any, probe_prefix: str, recorded: dict[str, Any]) -> None:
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


def probe_aws_kinesis(session: Any, run_id: str, recorded: dict[str, Any]) -> None:
    """Probes ephemeral AWS Kinesis On-Demand stream lifecycle and wire framing."""
    kin = session.client("kinesis")
    _attach_botocore_recorder(kin, "kinesis", recorded)
    stream_name = f"gcp-bridge-vec-{run_id}"
    try:
        kin.create_stream(
            StreamName=stream_name,
            StreamModeDetails={"StreamMode": "ON_DEMAND"},
        )
        kin.get_waiter("stream_exists").wait(StreamName=stream_name)
        summary = kin.describe_stream_summary(StreamName=stream_name)
        put_resp = kin.put_record(
            StreamName=stream_name,
            Data=b'{"probe":"kinesis"}',
            PartitionKey="pk1",
        )
        shard_id = put_resp.get("ShardId")
        if not shard_id:
            shards = kin.list_shards(StreamName=stream_name).get("Shards", [])
            shard_id = shards[0]["ShardId"] if shards else "shardId-000000000000"
        it = kin.get_shard_iterator(
            StreamName=stream_name,
            ShardId=shard_id,
            ShardIteratorType="TRIM_HORIZON",
        )["ShardIterator"]
        kin.get_records(ShardIterator=it, Limit=1)
        _ = summary
    except Exception as exc:
        if not _is_scp_deny(exc):
            raise
        print(f"[scp-skip] Kinesis skipped due to AWS Org SCP: {exc}")
    finally:
        try:
            kin.delete_stream(StreamName=stream_name, EnforceConsumerDeletion=True)
        except Exception as cleanup_exc:  # noqa: BLE001 — best-effort ephemeral teardown
            print(f"[cleanup-warn] {cleanup_exc}", file=sys.stderr)


def capture_aws_vectors(run_id: str, region: str, kms_key_arn: str) -> dict[str, Any]:
    """Captures raw wire traces across STS, DynamoDB, SQS, SNS, S3, EventBridge, Kinesis, SSM, SecretsManager & KMS."""
    import boto3  # type: ignore

    session = boto3.Session(region_name=region)
    recorded: dict[str, Any] = {"sdkVersion": boto3.__version__, "probes": {}}

    # 0. STS (captures live AWS Query XML + SigV4 wire headers for the Stage 1 STS Broker)
    sts = session.client("sts")
    _attach_botocore_recorder(sts, "sts", recorded)
    sts.get_caller_identity()

    # 1. DynamoDB (On-Demand PAY_PER_REQUEST — Free Tier / fractions of a cent, deleted in finally)
    ddb = session.client("dynamodb")
    _attach_botocore_recorder(ddb, "dynamodb", recorded)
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
        except Exception as cleanup_exc:  # noqa: BLE001 — best-effort ephemeral teardown
            print(f"[cleanup-warn] {cleanup_exc}", file=sys.stderr)

    # 2. SQS (captures current default AWS JSON 1.0 vs Query protocol headers & MD5 behavior)
    sqs = session.client("sqs")
    _attach_botocore_recorder(sqs, "sqs", recorded)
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
            except Exception as cleanup_exc:  # noqa: BLE001 — best-effort ephemeral teardown
                print(f"[cleanup-warn] {cleanup_exc}", file=sys.stderr)

    # 3. SNS (captures AWS Query XML wire response & TopicArn envelope)
    sns = session.client("sns")
    _attach_botocore_recorder(sns, "sns", recorded)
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
            except Exception as cleanup_exc:  # noqa: BLE001 — best-effort ephemeral teardown
                print(f"[cleanup-warn] {cleanup_exc}", file=sys.stderr)

    # 4. S3 (captures REST-XML headers, ETag quoting, and default x-amz-checksum-* behavior)
    s3 = session.client("s3")
    _attach_botocore_recorder(s3, "s3", recorded)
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
            s3.delete_object(Bucket=bucket_name, Key="probe.txt")
        except Exception as cleanup_exc:  # noqa: BLE001 — best-effort ephemeral teardown
            print(f"[cleanup-warn] {cleanup_exc}", file=sys.stderr)
        try:
            s3.delete_bucket(Bucket=bucket_name)
        except Exception as cleanup_exc:  # noqa: BLE001 — best-effort ephemeral teardown
            print(f"[cleanup-warn] {cleanup_exc}", file=sys.stderr)

    # 5. EventBridge, Kinesis, SSM Parameter Store & Secrets Manager
    ev = session.client("events")
    _attach_botocore_recorder(ev, "events", recorded)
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
        except Exception as cleanup_exc:  # noqa: BLE001 — best-effort ephemeral teardown
            print(f"[cleanup-warn] {cleanup_exc}", file=sys.stderr)

    probe_aws_kinesis(session, run_id, recorded)

    ssm = session.client("ssm")
    _attach_botocore_recorder(ssm, "ssm", recorded)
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
        except Exception as cleanup_exc:  # noqa: BLE001 — best-effort ephemeral teardown
            print(f"[cleanup-warn] {cleanup_exc}", file=sys.stderr)

    sm = session.client("secretsmanager")
    _attach_botocore_recorder(sm, "secretsmanager", recorded)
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
        except Exception as cleanup_exc:  # noqa: BLE001 — best-effort ephemeral teardown
            print(f"[cleanup-warn] {cleanup_exc}", file=sys.stderr)

    # 6. KMS (uses persistent CI KMS key when create_kms_key=true)
    if kms_key_arn:
        kms = session.client("kms")
        _attach_botocore_recorder(kms, "kms", recorded)
        try:
            ct = kms.encrypt(
                KeyId=kms_key_arn,
                Plaintext=b"vector-probe",
                EncryptionContext={"tenant": "ci"},
            )["CiphertextBlob"]
            kms.decrypt(CiphertextBlob=ct, EncryptionContext={"tenant": "ci"})
        except Exception as exc:
            if not _is_scp_deny(exc):
                raise
            print(f"[scp-skip] KMS skipped due to AWS Org SCP: {exc}")

    return recorded


def _make_azure_hook(svc_prefix: str, recorded: dict[str, Any]):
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


def _build_servicebus_sas_token(resource_uri: str, key_name: str, key_value: str, ttl: int = 300) -> str:
    expiry = int(time.time()) + ttl
    encoded_uri = urllib.parse.quote_plus(resource_uri)
    string_to_sign = f"{encoded_uri}\n{expiry}".encode("utf-8")
    sig = base64.b64encode(hmac.new(key_value.encode("utf-8"), string_to_sign, hashlib.sha256).digest()).decode("utf-8")
    return f"SharedAccessSignature sr={encoded_uri}&sig={urllib.parse.quote_plus(sig)}&se={expiry}&skn={key_name}"


def probe_azure_cosmos(
    cred: Any, sub_id: str, rg: str, location: str, run_id: str, recorded: dict[str, Any]
) -> None:
    """Probes ephemeral Azure Cosmos DB Serverless account for SQL headers, _etag preconditions, and 409/412 errors."""
    from azure.core import MatchConditions  # type: ignore
    from azure.cosmos import CosmosClient, PartitionKey, exceptions as cosmos_exc  # type: ignore
    from azure.mgmt.cosmosdb import CosmosDBManagementClient  # type: ignore

    cosmos_mgmt = CosmosDBManagementClient(cred, sub_id)
    acct_name = f"gcp-bridge-vec-{run_id[:10]}".lower()
    try:
        poller = cosmos_mgmt.database_accounts.begin_create_or_update(
            rg,
            acct_name,
            {
                "location": location,
                "kind": "GlobalDocumentDB",
                "properties": {
                    "databaseAccountOfferType": "Standard",
                    "capabilities": [{"name": "EnableServerless"}],
                    "locations": [{"locationName": location, "failoverPriority": 0}],
                },
            },
        )
        acct = poller.result()
        keys = cosmos_mgmt.database_accounts.list_keys(rg, acct_name)
        master_key = keys.primary_master_key
        acct_props = getattr(acct, "properties", None)
        doc_endpoint = getattr(acct, "document_endpoint", None) or (
            getattr(acct_props, "document_endpoint", None) if acct_props is not None else None
        )
        if not doc_endpoint:
            raise RuntimeError(f"Cosmos DB account {acct_name} response missing document_endpoint")
        client = CosmosClient(doc_endpoint, credential=master_key)
        db = client.create_database_if_not_exists("vec-db")
        container = db.create_container_if_not_exists(id="items", partition_key=PartitionKey(path="/pk"))

        hook = _make_azure_hook("azure-cosmos", recorded)
        upserted = container.upsert_item(
            {"id": "item1", "pk": "pk1", "qty": 42},
            raw_response_hook=hook,
        )
        etag = upserted.get("_etag", "")
        container.read_item(item="item1", partition_key="pk1", raw_response_hook=hook)
        try:
            container.read_item(
                item="item1",
                partition_key="pk1",
                if_none_match=etag,
                raw_response_hook=hook,
            )
        except cosmos_exc.CosmosHttpResponseError:
            pass
        try:
            container.create_item({"id": "item1", "pk": "pk1", "qty": 1}, raw_response_hook=hook)
        except cosmos_exc.CosmosResourceExistsError:
            pass
        try:
            container.replace_item(
                item="item1",
                body={"id": "item1", "pk": "pk1", "qty": 99},
                etag='"00000000-0000-0000-0000-000000000000"',
                match_condition=MatchConditions.IfNotModified,
                raw_response_hook=hook,
            )
        except cosmos_exc.CosmosAccessConditionFailedError:
            pass

        items = list(
            container.query_items(
                query="SELECT * FROM c WHERE c.qty > @q",
                parameters=[{"name": "@q", "value": 10}],
                enable_cross_partition_query=True,
                max_item_count=1,
                raw_response_hook=hook,
            )
        )
        _ = items
    finally:
        try:
            cosmos_mgmt.database_accounts.begin_delete(rg, acct_name).result()
        except Exception as cleanup_exc:  # noqa: BLE001 — best-effort ephemeral teardown
            print(f"[cleanup-warn] {cleanup_exc}", file=sys.stderr)


def probe_azure_servicebus(
    cred: Any, sub_id: str, rg: str, location: str, run_id: str, recorded: dict[str, Any]
) -> None:
    """Probes ephemeral Azure Service Bus namespace over AMQP 5671, AMQP-over-WebSockets 443, and HTTP REST PeekLock."""
    from azure.mgmt.servicebus import ServiceBusManagementClient  # type: ignore
    from azure.servicebus import ServiceBusClient, ServiceBusMessage, TransportType  # type: ignore

    sb_mgmt = ServiceBusManagementClient(cred, sub_id)
    ns_name = f"gcp-bridge-vec-sb-{run_id[:8]}".lower()
    queue_name = "vec-q"
    try:
        sb_mgmt.namespaces.begin_create_or_update(
            rg,
            ns_name,
            {"location": location, "sku": {"name": "Standard", "tier": "Standard"}},
        ).result()
        sb_mgmt.queues.create_or_update(rg, ns_name, queue_name, {})
        keys = sb_mgmt.namespaces.list_keys(rg, ns_name, "RootManageSharedAccessKey")
        conn_str = keys.primary_connection_string

        # 1. AMQP 1.0 (port 5671)
        with ServiceBusClient.from_connection_string(conn_str, transport_type=TransportType.Amqp) as client:
            with client.get_queue_sender(queue_name) as sender:
                sender.send_messages(ServiceBusMessage("probe-amqp-5671"))
            with client.get_queue_receiver(queue_name, max_wait_time=5) as receiver:
                msgs = receiver.receive_messages(max_message_count=1, max_wait_time=5)
                for m in msgs:
                    receiver.complete_message(m)
            recorded["probes"]["azure-servicebus.AMQP.5671"] = {
                "statusCode": 200,
                "transport": "Amqp",
                "headers": {"protocol": "amqp-1.0"},
            }

        # 2. AMQP-over-WebSockets (port 443)
        with ServiceBusClient.from_connection_string(conn_str, transport_type=TransportType.AmqpOverWebsocket) as ws_client:
            with ws_client.get_queue_sender(queue_name) as sender:
                sender.send_messages(ServiceBusMessage("probe-ws-443"))
            with ws_client.get_queue_receiver(queue_name, max_wait_time=5) as receiver:
                msgs = receiver.receive_messages(max_message_count=1, max_wait_time=5)
                for m in msgs:
                    receiver.complete_message(m)
            recorded["probes"]["azure-servicebus.AMQP_WS.443"] = {
                "statusCode": 200,
                "transport": "AmqpOverWebsocket",
                "headers": {"protocol": "amqp-1.0-ws"},
            }

        # 3. HTTPS REST PeekLock capturing BrokerProperties JSON header
        base_url = f"https://{ns_name}.servicebus.windows.net/{queue_name}"
        sas = _build_servicebus_sas_token(base_url, keys.key_name, keys.primary_key)
        send_req = urllib.request.Request(
            f"{base_url}/messages",
            data=b'{"probe":"rest"}',
            method="POST",
            headers={
                "Authorization": sas,
                "Content-Type": "application/json",
                "BrokerProperties": json.dumps({"Label": "vector-probe"}),
            },
        )
        with urllib.request.urlopen(send_req, timeout=15) as resp:
            recorded["probes"][f"azure-servicebus-rest.POST.{resp.status}"] = {
                "statusCode": resp.status,
                "headers": normalize_headers(dict(resp.headers.items())),
            }
        peek_req = urllib.request.Request(
            f"{base_url}/messages/head?timeout=5",
            data=b"",
            method="POST",
            headers={"Authorization": sas},
        )
        with urllib.request.urlopen(peek_req, timeout=15) as resp:
            hdrs = dict(resp.headers.items())
            recorded["probes"][f"azure-servicebus-rest.PEEK_LOCK.{resp.status}"] = {
                "statusCode": resp.status,
                "headers": normalize_headers(hdrs),
            }
            loc = hdrs.get("Location") or hdrs.get("location")
            if loc:
                del_req = urllib.request.Request(loc, method="DELETE", headers={"Authorization": sas})
                with urllib.request.urlopen(del_req, timeout=15) as del_resp:
                    _ = del_resp.status
    finally:
        try:
            sb_mgmt.namespaces.begin_delete(rg, ns_name).result()
        except Exception as cleanup_exc:  # noqa: BLE001 — best-effort ephemeral teardown
            print(f"[cleanup-warn] {cleanup_exc}", file=sys.stderr)


def probe_azure_keyvault(
    cred: Any, sub_id: str, rg: str, location: str, run_id: str, recorded: dict[str, Any]
) -> None:
    """Probes ephemeral Azure Key Vault (Secrets & Keys) and purges soft-deleted vault in finally:."""
    from azure.keyvault.keys import KeyClient  # type: ignore
    from azure.keyvault.keys.crypto import CryptographyClient, EncryptionAlgorithm  # type: ignore
    from azure.keyvault.secrets import SecretClient  # type: ignore
    from azure.mgmt.keyvault import KeyVaultManagementClient  # type: ignore

    kv_mgmt = KeyVaultManagementClient(cred, sub_id)
    vault_name = f"gcpvec-kv-{run_id[:8]}".lower()
    tenant_id = os.environ.get("AZURE_TENANT_ID", "00000000-0000-0000-0000-000000000000")
    try:
        vault = kv_mgmt.vaults.begin_create_or_update(
            rg,
            vault_name,
            {
                "location": location,
                "properties": {
                    "tenantId": tenant_id,
                    "sku": {"family": "A", "name": "standard"},
                    "enableRbacAuthorization": True,
                    "enableSoftDelete": True,
                    "softDeleteRetentionInDays": 7,
                },
            },
        ).result()
        vault_url = vault.properties.vault_uri
        hook = _make_azure_hook("azure-keyvault", recorded)

        sec_client = SecretClient(vault_url=vault_url, credential=cred)
        sec_client.set_secret("vec-sec", "probe-val", raw_response_hook=hook)
        sec_client.get_secret("vec-sec", raw_response_hook=hook)

        key_client = KeyClient(vault_url=vault_url, credential=cred)
        key = key_client.create_rsa_key("vec-key", size=2048, raw_response_hook=hook)
        crypto_client = CryptographyClient(key, credential=cred)
        enc = crypto_client.encrypt(EncryptionAlgorithm.rsa_oaep_256, b"vector-probe", raw_response_hook=hook)
        crypto_client.decrypt(EncryptionAlgorithm.rsa_oaep_256, enc.ciphertext, raw_response_hook=hook)
    finally:
        try:
            kv_mgmt.vaults.delete(rg, vault_name)
        except Exception as cleanup_exc:  # noqa: BLE001 — best-effort ephemeral teardown
            print(f"[cleanup-warn] {cleanup_exc}", file=sys.stderr)
        try:
            kv_mgmt.vaults.begin_purge_deleted(vault_name, location).result()
        except Exception as cleanup_exc:  # noqa: BLE001 — best-effort ephemeral teardown
            print(f"[cleanup-warn] {cleanup_exc}", file=sys.stderr)


def probe_azure_appconfig(
    cred: Any, sub_id: str, rg: str, location: str, run_id: str, recorded: dict[str, Any]
) -> None:
    """Probes ephemeral Azure App Configuration store with conditional etag read."""
    from azure.appconfiguration import AzureAppConfigurationClient, ConfigurationSetting  # type: ignore
    from azure.core import MatchConditions  # type: ignore
    from azure.core.exceptions import ResourceNotModifiedError  # type: ignore
    from azure.mgmt.appconfiguration import AppConfigurationManagementClient  # type: ignore

    appcfg_mgmt = AppConfigurationManagementClient(cred, sub_id)
    store_name = f"gcpvec-cfg-{run_id[:8]}".lower()
    try:
        store = appcfg_mgmt.configuration_stores.begin_create(
            rg,
            store_name,
            {"location": location, "sku": {"name": "Free"}},
        ).result()
        hook = _make_azure_hook("azure-appconfig", recorded)
        client = AzureAppConfigurationClient(base_url=store.endpoint, credential=cred)
        saved = client.set_configuration_setting(
            ConfigurationSetting(key="vec:k", label="ci", value="v1"),
            raw_response_hook=hook,
        )
        client.get_configuration_setting(key="vec:k", label="ci", raw_response_hook=hook)
        try:
            client.get_configuration_setting(
                key="vec:k",
                label="ci",
                etag=saved.etag,
                match_condition=MatchConditions.IfNotModified,
                raw_response_hook=hook,
            )
        except ResourceNotModifiedError:
            pass
    finally:
        try:
            appcfg_mgmt.configuration_stores.begin_delete(rg, store_name).result()
        except Exception as cleanup_exc:  # noqa: BLE001 — best-effort ephemeral teardown
            print(f"[cleanup-warn] {cleanup_exc}", file=sys.stderr)


def capture_azure_vectors(run_id: str, rg: str, location: str, sub_id: str) -> dict[str, Any]:
    """Captures raw wire traces from Azure Storage, Cosmos DB Serverless, Service Bus, Key Vault & App Configuration."""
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
            raw_response_hook=_make_azure_hook("azure-blob", recorded),
        )
        container = blob_svc.create_container("vec-test", raw_response_hook=_make_azure_hook("azure-blob", recorded))
        blob = container.get_blob_client("probe.txt")
        blob.upload_blob(b"hello-gcp-bridge", overwrite=True, raw_response_hook=_make_azure_hook("azure-blob", recorded))
        blob.download_blob(raw_response_hook=_make_azure_hook("azure-blob", recorded)).readall()

        # 2. Azure Queue Storage
        q_svc = QueueServiceClient(
            account_url=f"https://{acct_name}.queue.core.windows.net",
            credential=acct_key,
        )
        q_client = q_svc.create_queue("vec-queue", raw_response_hook=_make_azure_hook("azure-queue", recorded))
        msg = q_client.send_message("hello-queue-bridge", raw_response_hook=_make_azure_hook("azure-queue", recorded))
        q_client.delete_message(msg.id, msg.pop_receipt, raw_response_hook=_make_azure_hook("azure-queue", recorded))

        # 3. Azure Table Storage
        tbl_svc = TableServiceClient(
            endpoint=f"https://{acct_name}.table.core.windows.net",
            credential=AzureNamedKeyCredential(acct_name, acct_key),
        )
        tbl = tbl_svc.create_table("vectable", raw_response_hook=_make_azure_hook("azure-table", recorded))
        tbl.upsert_entity(
            {"PartitionKey": "pk1", "RowKey": "rk1", "qty": 42},
            raw_response_hook=_make_azure_hook("azure-table", recorded),
        )
        tbl.get_entity("pk1", "rk1", raw_response_hook=_make_azure_hook("azure-table", recorded))
        _ = acct
    finally:
        try:
            storage_mgmt.storage_accounts.delete(rg, acct_name)
        except Exception as cleanup_exc:  # noqa: BLE001 — best-effort ephemeral teardown
            print(f"[cleanup-warn] {cleanup_exc}", file=sys.stderr)

    # 4. Cosmos DB Serverless, Service Bus, Key Vault, App Configuration
    probe_azure_cosmos(cred, sub_id, rg, location, run_id, recorded)
    probe_azure_servicebus(cred, sub_id, rg, location, run_id, recorded)
    probe_azure_keyvault(cred, sub_id, rg, location, run_id, recorded)
    probe_azure_appconfig(cred, sub_id, rg, location, run_id, recorded)

    return recorded


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["seed", "verify"], default="verify")
    parser.add_argument("--cloud", choices=["aws", "azure", "both"], default="both")
    parser.add_argument("--vectors-dir", default="conformance/vectors/golden")
    parser.add_argument("--diff-report", default="/tmp/golden-vector-diff.md")
    args = parser.parse_args(argv)

    run_id = uuid.uuid4().hex[:10]
    vec_dir = pathlib.Path(args.vectors_dir)
    vec_dir.mkdir(parents=True, exist_ok=True)

    results: dict[str, dict[str, Any]] = {}
    if args.cloud in ("aws", "both"):
        results["aws-live-wire"] = capture_aws_vectors(
            run_id=run_id,
            region=os.environ.get("AWS_VECTOR_REGION", "us-east-2"),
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
