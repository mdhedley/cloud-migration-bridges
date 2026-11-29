#!/usr/bin/env python3
"""Python official AWS & Azure SDK 12-operation wire-tap canary."""

from __future__ import annotations

import importlib.metadata
import io
import json
import os
import sys

from azure.core.exceptions import ResourceNotFoundError
from azure.cosmos import CosmosClient, PartitionKey
from azure.servicebus import ServiceBusClient, ServiceBusMessage
from azure.storage.blob import BlobServiceClient
import boto3
from botocore.config import Config
from botocore.exceptions import ClientError


def _step(msg: str) -> None:
    print(f"[py-canary] {msg}", file=sys.stderr, flush=True)


def main() -> int:
    run_id = os.environ["CANARY_RUN_ID"]
    ops: dict[str, bool] = {}

    # 1-3. DynamoDB: PutItem, GetItem, ConditionalCheckFailedException
    _step("ddb")
    ddb = boto3.client("dynamodb", endpoint_url=os.environ["CANARY_DDB_ENDPOINT"])
    table_name = f"canary-tbl-{run_id}"
    ddb.create_table(
        TableName=table_name,
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        BillingMode="PAY_PER_REQUEST",
    )
    ddb.put_item(
        TableName=table_name,
        Item={"pk": {"S": f"item-{run_id}"}, "payload": {"S": "hello-ddb"}},
    )
    ops["ddb_put_item"] = True

    got = ddb.get_item(TableName=table_name, Key={"pk": {"S": f"item-{run_id}"}})
    assert got["Item"]["payload"]["S"] == "hello-ddb"
    ops["ddb_get_item"] = True

    try:
        ddb.put_item(
            TableName=table_name,
            Item={"pk": {"S": f"item-{run_id}"}, "payload": {"S": "dup"}},
            ConditionExpression="attribute_not_exists(pk)",
        )
        raise AssertionError("Expected ConditionalCheckFailedException")
    except ClientError as exc:
        assert exc.response["Error"]["Code"] == "ConditionalCheckFailedException", exc.response
        ops["ddb_conditional_fail"] = True

    # 4-5. SQS: SendMessage, ReceiveMessage + DeleteMessage
    sqs = boto3.client("sqs", endpoint_url=os.environ["CANARY_SQS_ENDPOINT"])
    q_url = sqs.create_queue(QueueName=f"canary-q-{run_id}")["QueueUrl"]
    send_resp = sqs.send_message(QueueUrl=q_url, MessageBody=f"sqs-{run_id}")
    assert send_resp.get("MessageId")
    ops["sqs_send"] = True

    recv = sqs.receive_message(QueueUrl=q_url, MaxNumberOfMessages=1, WaitTimeSeconds=1)
    msgs = recv.get("Messages", [])
    assert len(msgs) == 1 and msgs[0]["Body"] == f"sqs-{run_id}"
    sqs.delete_message(QueueUrl=q_url, ReceiptHandle=msgs[0]["ReceiptHandle"])
    ops["sqs_receive_delete"] = True

    # 6. S3: buffered PutObject + streaming/checksum PutObject (unsigned trailer) + GetObject
    s3 = boto3.client(
        "s3",
        endpoint_url=os.environ["CANARY_S3_ENDPOINT"],
        config=Config(
            s3={"addressing_style": "path", "payload_signing_enabled": False},
            request_checksum_calculation="when_supported",
        ),
    )
    bucket = f"canary-bkt-{run_id}"
    s3.create_bucket(Bucket=bucket)
    put_buf = s3.put_object(Bucket=bucket, Key="buffered.txt", Body=b"buffered-payload")
    assert put_buf.get("ETag")

    stream_data = b"streaming-checksum-payload-" * 64
    put_stream = s3.put_object(
        Bucket=bucket,
        Key="streaming.txt",
        Body=io.BytesIO(stream_data),
        ChecksumAlgorithm="CRC32",
    )
    assert put_stream.get("ETag")
    got_obj = s3.get_object(Bucket=bucket, Key="streaming.txt")
    assert got_obj["Body"].read() == stream_data
    ops["s3_put_get"] = True

    # 7. Secrets Manager: CreateSecret + GetSecretValue
    _step("secrets")
    sm = boto3.client("secretsmanager", endpoint_url=os.environ["CANARY_SECRETS_ENDPOINT"])
    sec_name = f"canary-sec-{run_id}"
    sm.create_secret(Name=sec_name, SecretString=f"super-secret-{run_id}")
    sec_val = sm.get_secret_value(SecretId=sec_name)
    assert sec_val["SecretString"] == f"super-secret-{run_id}"
    ops["secrets_create_get"] = True

    # 8. KMS: CreateKey + Encrypt + Decrypt
    _step("kms")
    kms = boto3.client("kms", endpoint_url=os.environ["CANARY_SECRETS_ENDPOINT"])
    key_id = kms.create_key(Description="canary-key")["KeyMetadata"]["KeyId"]
    plaintext = f"kms-plaintext-{run_id}".encode("utf-8")
    enc = kms.encrypt(KeyId=key_id, Plaintext=plaintext)
    dec = kms.decrypt(CiphertextBlob=enc["CiphertextBlob"], KeyId=key_id)
    assert dec["Plaintext"] == plaintext
    ops["kms_encrypt_decrypt"] = True

    # 9. Azure Cosmos DB: Gateway mode CRUD + Query
    _step("cosmos")
    cosmos = CosmosClient(
        os.environ["CANARY_COSMOS_ENDPOINT"],
        credential=os.environ["CANARY_COSMOS_KEY"],
        connection_mode="Gateway",
    )
    db = cosmos.create_database_if_not_exists(id=f"canary_db_{run_id}")
    container = db.create_container_if_not_exists(
        id="items",
        partition_key=PartitionKey(path="/pk"),
    )
    container.upsert_item({"id": f"doc-{run_id}", "pk": "tenant-1", "val": 123})
    queried = list(
        container.query_items(
            query="SELECT * FROM c WHERE c.pk = @pk",
            parameters=[{"name": "@pk", "value": "tenant-1"}],
            enable_cross_partition_query=False,
        )
    )
    assert len(queried) >= 1 and any(d["id"] == f"doc-{run_id}" for d in queried)
    ops["cosmos_crud_query"] = True

    # 10. Azure Service Bus: AMQP Send + Receive + Complete
    _step("servicebus")
    sb_queue = os.environ["CANARY_SB_QUEUE"]
    with ServiceBusClient.from_connection_string(
        os.environ["CANARY_SB_CONNECTION_STRING"]
    ) as sb_client:
        with sb_client.get_queue_sender(queue_name=sb_queue) as sender:
            sender.send_messages(ServiceBusMessage(f"sb-msg-{run_id}"))
        with sb_client.get_queue_receiver(queue_name=sb_queue, max_wait_time=5) as receiver:
            received = receiver.receive_messages(max_message_count=1, max_wait_time=5)
            assert len(received) == 1
            assert f"sb-msg-{run_id}" in str(received[0])
            receiver.complete_message(received[0])
    ops["servicebus_amqp"] = True

    # 11. Azure Blob: CreateContainer + Upload + Download
    _step("blob")
    blob_svc = BlobServiceClient.from_connection_string(
        os.environ["CANARY_BLOB_CONNECTION_STRING"]
    )
    cont_name = f"canary-blob-{run_id}".lower()
    cont_client = blob_svc.create_container(cont_name)
    blob_client = cont_client.get_blob_client("hello.txt")
    blob_client.upload_blob(b"hello-azblob", overwrite=True)
    downloaded = blob_client.download_blob().readall()
    assert downloaded == b"hello-azblob"
    ops["blob_upload_download"] = True

    # 12. Azure Error Round-Trip (404 BlobNotFound)
    missing_blob = cont_client.get_blob_client("does-not-exist.txt")
    try:
        missing_blob.download_blob().readall()
        raise AssertionError("Expected ResourceNotFoundError")
    except ResourceNotFoundError as exc:
        assert exc.status_code == 404
        ops["azure_error_roundtrip"] = True

    sdk_versions = {}
    for pkg in ("boto3", "botocore", "azure-cosmos", "azure-servicebus", "azure-storage-blob"):
        try:
            sdk_versions[pkg] = importlib.metadata.version(pkg)
        except importlib.metadata.PackageNotFoundError:
            sdk_versions[pkg] = "unknown"

    print(
        json.dumps(
            {
                "language": "python",
                "status": "pass",
                "operations": ops,
                "sdkVersions": sdk_versions,
            }
        ),
        flush=True,
    )
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        print(
            json.dumps({"language": "python", "status": "fail", "error": repr(exc)}),
            file=sys.stderr,
        )
        raise
