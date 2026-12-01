"""Python ORM & framework conformance suite against Stage 1 Cloud Migration Bridges (F34).

Tests unmodified official Python frameworks:
- PynamoDB (Model CRUD, GlobalSecondaryIndex query, VersionAttribute optimistic locking)
- boto3.resource('dynamodb') (Table.batch_writer() >25 items, paginator LastEvaluatedKey)
- Kombu SQS broker transport (enqueue, consume, ack, long-polling empty queue timing)
- AWS Lambda Powertools (DynamoDBPersistenceLayer Idempotency + SQS BatchProcessor)
- Strict semantic fidelity guards (ddb.gsi_consistent_read, sqs.visibility_exceeds_max_heartbeat)
"""

from __future__ import annotations

import json
import os
import time
from typing import Any
from urllib.parse import urlsplit

from aws_lambda_powertools.utilities.batch import BatchProcessor, EventType, process_partial_response
from aws_lambda_powertools.utilities.data_classes.sqs_event import SQSRecord
from aws_lambda_powertools.utilities.idempotency import DynamoDBPersistenceLayer, idempotent
from aws_lambda_powertools.utilities.typing import LambdaContext
import boto3
from botocore.exceptions import ClientError
import kombu
from pynamodb.attributes import NumberAttribute, UnicodeAttribute, VersionAttribute
from pynamodb.exceptions import PutError
from pynamodb.indexes import AllProjection, GlobalSecondaryIndex
from pynamodb.models import Model
import pytest


def _run_id() -> str:
    return os.environ["FRAMEWORKS_RUN_ID"]


def _ddb_endpoint() -> str:
    return os.environ["FRAMEWORKS_DDB_ENDPOINT"]


def _sqs_endpoint() -> str:
    return os.environ["FRAMEWORKS_SQS_ENDPOINT"]


def _ddb_client() -> Any:
    return boto3.client(
        "dynamodb",
        endpoint_url=_ddb_endpoint(),
        region_name=os.environ.get("AWS_REGION", "us-east-1"),
        aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID", "test"),
        aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY", "test"),
    )


def _sqs_client() -> Any:
    return boto3.client(
        "sqs",
        endpoint_url=_sqs_endpoint(),
        region_name=os.environ.get("AWS_REGION", "us-east-1"),
        aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID", "test"),
        aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY", "test"),
    )


def test_pynamodb_model_crud_gsi_and_optimistic_lock() -> None:
    rid = _run_id()
    tbl_name = f"fw-pynamodb-{rid}"

    class StatusIndex(GlobalSecondaryIndex["OrderItem"]):
        class Meta:
            index_name = "status-index"
            read_capacity_units = 1
            write_capacity_units = 1
            projection = AllProjection()

        status = UnicodeAttribute(hash_key=True)
        created_at = NumberAttribute(range_key=True)

    class OrderItem(Model):
        class Meta:
            table_name = tbl_name
            host = _ddb_endpoint()
            region = os.environ.get("AWS_REGION", "us-east-1")
            aws_access_key_id = os.environ.get("AWS_ACCESS_KEY_ID", "test")
            aws_secret_access_key = os.environ.get("AWS_SECRET_ACCESS_KEY", "test")

        pk = UnicodeAttribute(hash_key=True)
        sk = UnicodeAttribute(range_key=True)
        status = UnicodeAttribute()
        created_at = NumberAttribute()
        amount = NumberAttribute()
        version = VersionAttribute()
        status_index = StatusIndex()

    OrderItem.create_table(read_capacity_units=1, write_capacity_units=1, wait=True)

    item = OrderItem(pk="acct#1", sk="ord#100", status="PENDING", created_at=1001, amount=42)
    item.save()
    assert item.version == 1

    fetched = OrderItem.get("acct#1", "ord#100")
    assert fetched.amount == 42
    assert fetched.version == 1

    # Stale copy must fail optimistic lock via ConditionalCheckFailedException -> PutError
    stale = OrderItem.get("acct#1", "ord#100")
    fetched.amount = 99
    fetched.status = "PAID"
    fetched.save()
    assert fetched.version == 2

    stale.amount = 77
    with pytest.raises(PutError) as exc_info:
        stale.save()
    assert exc_info.value.cause_response_code == "ConditionalCheckFailedException"

    # GSI query
    gsi_hits = list(OrderItem.status_index.query("PAID", OrderItem.created_at >= 1000))
    assert len(gsi_hits) == 1
    assert gsi_hits[0].pk == "acct#1"
    assert gsi_hits[0].amount == 99


def test_boto3_resource_batch_writer_and_paginator() -> None:
    rid = _run_id()
    tbl_name = f"fw-boto3-res-{rid}"
    ddb_res = boto3.resource(
        "dynamodb",
        endpoint_url=_ddb_endpoint(),
        region_name=os.environ.get("AWS_REGION", "us-east-1"),
        aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID", "test"),
        aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY", "test"),
    )
    table = ddb_res.create_table(
        TableName=tbl_name,
        AttributeDefinitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"},
        ],
        KeySchema=[
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
        BillingMode="PAY_PER_REQUEST",
    )
    table.wait_until_exists()

    # Write 30 items (>25 BatchWriteItem limit) to exercise chunked batch_writer
    with table.batch_writer() as batch:
        for i in range(30):
            batch.put_item(Item={"pk": "batch#1", "sk": f"item#{i:03d}", "seq": i})

    # Paginate with PageSize=7 to exercise LastEvaluatedKey round-trip serialization
    client = _ddb_client()
    paginator = client.get_paginator("query")
    pages = list(
        paginator.paginate(
            TableName=tbl_name,
            KeyConditionExpression="pk = :pk",
            ExpressionAttributeValues={":pk": {"S": "batch#1"}},
            PaginationConfig={"PageSize": 7},
        )
    )
    assert len(pages) >= 5
    items = [it for page in pages for it in page.get("Items", [])]
    assert len(items) == 30
    assert [it["sk"]["S"] for it in items] == [f"item#{i:03d}" for i in range(30)]


def test_kombu_sqs_broker_and_long_polling() -> None:
    rid = _run_id()
    q_name = f"fw-kombu-{rid}"
    sqs_parts = urlsplit(_sqs_endpoint())
    broker_url = f"sqs://test:test@{sqs_parts.hostname}:{sqs_parts.port}/"

    conn = kombu.Connection(
        broker_url,
        transport_options={
            "is_secure": sqs_parts.scheme == "https",
            "region": os.environ.get("AWS_REGION", "us-east-1"),
            "wait_time_seconds": 1,
            "visibility_timeout": 30,
        },
    )
    with conn:
        queue = kombu.Queue(q_name, routing_key=q_name)
        producer = conn.Producer()
        producer.publish({"task": "reconcile", "runId": rid}, routing_key=q_name, declare=[queue])

        consumed: list[dict[str, Any]] = []

        def on_message(body: Any, message: kombu.Message) -> None:
            consumed.append(body)
            message.ack()

        with conn.Consumer(queue, callbacks=[on_message], accept=["json"]):
            conn.drain_events(timeout=5)

        assert len(consumed) == 1
        assert consumed[0]["runId"] == rid

    # Verify empty-queue long-polling wait timing directly
    sqs = _sqs_client()
    empty_url = sqs.create_queue(QueueName=f"fw-longpoll-{rid}")["QueueUrl"]
    t0 = time.monotonic()
    resp = sqs.receive_message(QueueUrl=empty_url, MaxNumberOfMessages=1, WaitTimeSeconds=1)
    elapsed = time.monotonic() - t0
    assert resp.get("Messages", []) == []
    assert elapsed >= 0.85, f"expected >=0.85s long-poll wait, got {elapsed:.3f}s"


def test_aws_lambda_powertools_idempotency_and_batch_processor() -> None:
    rid = _run_id()
    ddb = _ddb_client()
    idem_tbl = f"fw-powertools-idem-{rid}"
    ddb.create_table(
        TableName=idem_tbl,
        AttributeDefinitions=[{"AttributeName": "id", "AttributeType": "S"}],
        KeySchema=[{"AttributeName": "id", "KeyType": "HASH"}],
        BillingMode="PAY_PER_REQUEST",
    )

    persistence_store = DynamoDBPersistenceLayer(
        table_name=idem_tbl,
        boto3_client=ddb,
    )
    side_effects = {"count": 0}

    @idempotent(persistence_store=persistence_store)
    def handle_payment(event: dict[str, Any], context: LambdaContext) -> dict[str, Any]:
        side_effects["count"] += 1
        return {"charged": event["amount"], "orderId": event["orderId"], "exec": side_effects["count"]}

    ctx = LambdaContext()
    ctx._function_name = "fw-payment-fn"
    ctx._aws_request_id = f"req-{rid}"
    ev = {"orderId": f"ord-{rid}", "amount": 125}

    first = handle_payment(ev, ctx)
    second = handle_payment(ev, ctx)
    assert side_effects["count"] == 1
    assert first == second
    assert first["charged"] == 125

    # SQS BatchProcessor partial batch failure contract
    sqs = _sqs_client()
    q_url = sqs.create_queue(QueueName=f"fw-powertools-batch-{rid}")["QueueUrl"]
    m1 = sqs.send_message(QueueUrl=q_url, MessageBody=json.dumps({"ok": True}))["MessageId"]
    m2 = sqs.send_message(QueueUrl=q_url, MessageBody=json.dumps({"ok": False}))["MessageId"]
    recv = sqs.receive_message(QueueUrl=q_url, MaxNumberOfMessages=10, WaitTimeSeconds=1)
    msgs = recv["Messages"]
    assert len(msgs) == 2

    sqs_event = {
        "Records": [
            {
                "messageId": msg["MessageId"],
                "receiptHandle": msg["ReceiptHandle"],
                "body": msg["Body"],
                "attributes": {},
                "messageAttributes": {},
                "md5OfBody": msg["MD5OfBody"],
                "eventSource": "aws:sqs",
                "eventSourceARN": "arn:aws:sqs:us-east-1:000000000000:fw-batch",
                "awsRegion": "us-east-1",
            }
            for msg in msgs
        ]
    }
    processor = BatchProcessor(event_type=EventType.SQS)

    def record_handler(record: SQSRecord) -> None:
        payload = json.loads(record.body)
        if not payload["ok"]:
            raise ValueError("intentional poison pill")

    batch_resp = process_partial_response(
        event=sqs_event,
        record_handler=record_handler,
        processor=processor,
        context=ctx,
    )
    assert batch_resp == {"batchItemFailures": [{"itemIdentifier": m2}]}
    assert m1 != m2


def test_strict_semantic_guards_ddb_and_sqs() -> None:
    rid = _run_id()
    ddb = _ddb_client()
    tbl_name = f"fw-guard-ddb-{rid}"
    ddb.create_table(
        TableName=tbl_name,
        AttributeDefinitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "gsi_pk", "AttributeType": "S"},
        ],
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        GlobalSecondaryIndexes=[
            {
                "IndexName": "gsi1",
                "KeySchema": [{"AttributeName": "gsi_pk", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"},
            }
        ],
        BillingMode="PAY_PER_REQUEST",
    )

    # Capture raw HTTP headers via botocore event hook AND assert ClientError
    captured_headers: list[dict[str, str]] = []

    def _capture_http(response: Any, **kwargs: Any) -> None:
        http_resp = response[0] if isinstance(response, tuple) else response
        if hasattr(http_resp, "headers"):
            captured_headers.append({k.lower(): v for k, v in http_resp.headers.items()})

    ddb.meta.events.register("after-call-http.dynamodb.Query", _capture_http)
    with pytest.raises(ClientError) as ddb_exc:
        ddb.query(
            TableName=tbl_name,
            IndexName="gsi1",
            ConsistentRead=True,
            KeyConditionExpression="gsi_pk = :v",
            ExpressionAttributeValues={":v": {"S": "x"}},
        )
    assert ddb_exc.value.response["Error"]["Code"] == "ValidationException"
    assert ddb_exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400
    assert (
        ddb_exc.value.response["ResponseMetadata"]["HTTPHeaders"].get("x-bridge-error-origin")
        == "bridge-semantic-strict"
    )

    # SQS visibility_exceeds_max_heartbeat: >43200s (BRIDGE_MAX_LEASE_DURATION=12h)
    sqs = _sqs_client()
    q_url = sqs.create_queue(QueueName=f"fw-guard-sqs-{rid}")["QueueUrl"]
    with pytest.raises(ClientError) as sqs_exc:
        sqs.receive_message(QueueUrl=q_url, VisibilityTimeout=43201)
    assert sqs_exc.value.response["Error"]["Code"] == "InvalidParameterValue"
    assert sqs_exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400
    assert (
        sqs_exc.value.response["ResponseMetadata"]["HTTPHeaders"].get("x-bridge-error-origin")
        == "bridge-semantic-strict"
    )
