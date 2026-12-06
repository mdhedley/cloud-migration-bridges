"""SQS + SNS -> Pub/Sub quickstart snippet using Python 3.12 stdlib only."""

from __future__ import annotations

import json
import os
import urllib.parse
import urllib.request
import uuid
import xml.etree.ElementTree as ET
from typing import Any


def sqs_json(endpoint: str, op: str, payload: dict[str, Any]) -> dict[str, Any]:
    req = urllib.request.Request(
        endpoint.rstrip("/") + "/",
        data=json.dumps(payload).encode("utf-8"),
        headers={
            "Content-Type": "application/x-amz-json-1.0",
            "X-Amz-Target": f"AmazonSQS.{op}",
        },
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=15) as resp:
        if resp.status != 200:
            raise AssertionError(f"SQS {op} returned HTTP {resp.status}")
        raw = resp.read().decode("utf-8")
        return json.loads(raw) if raw else {}


def sns_publish(endpoint: str, topic_arn: str, message: str, event_type: str) -> str:
    form = urllib.parse.urlencode(
        {
            "Action": "Publish",
            "Version": "2010-03-31",
            "TopicArn": topic_arn,
            "Message": message,
            "MessageAttributes.entry.1.Name": "event_type",
            "MessageAttributes.entry.1.Value.DataType": "String",
            "MessageAttributes.entry.1.Value.StringValue": event_type,
        }
    ).encode("utf-8")
    req = urllib.request.Request(
        endpoint.rstrip("/") + "/",
        data=form,
        headers={"Content-Type": "application/x-www-form-urlencoded"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=15) as resp:
        if resp.status != 200:
            raise AssertionError(f"SNS Publish returned HTTP {resp.status}")
        xml_text = resp.read().decode("utf-8")
    root = ET.fromstring(xml_text)
    msg_id_elem = root.find(".//{http://sns.amazonaws.com/doc/2010-03-31/}MessageId")
    if msg_id_elem is None or not (msg_id_elem.text or "").strip():
        raise AssertionError(f"Missing MessageId in SNS response: {xml_text}")
    return (msg_id_elem.text or "").strip()


def receive_matching(endpoint: str, queue_url: str, needle: str) -> dict[str, Any]:
    for _ in range(10):
        res = sqs_json(
            endpoint,
            "ReceiveMessage",
            {
                "QueueUrl": queue_url,
                "MaxNumberOfMessages": 10,
                "WaitTimeSeconds": 1,
                "MessageAttributeNames": ["All"],
            },
        )
        for msg in res.get("Messages", []):
            body = str(msg.get("Body", ""))
            if needle in body:
                return msg
    raise AssertionError(f"Did not receive message containing {needle!r} from {queue_url}")


def main() -> None:
    endpoint = os.environ.get("AWS_ENDPOINT_URL_SQS", "http://127.0.0.1:8083")
    run_id = os.environ.get("QUICKSTART_RUN_ID", f"py-{uuid.uuid4().hex[:8]}")

    q_info = sqs_json(endpoint, "GetQueueUrl", {"QueueName": "orders"})
    queue_url = str(q_info.get("QueueUrl", ""))
    if not queue_url.endswith("/orders"):
        raise AssertionError(f"Unexpected QueueUrl: {queue_url!r}")

    direct_body = json.dumps({"run_id": run_id, "source": "sqs-direct"})
    sent = sqs_json(
        endpoint,
        "SendMessage",
        {
            "QueueUrl": queue_url,
            "MessageBody": direct_body,
            "MessageAttributes": {
                "origin": {"DataType": "String", "StringValue": "quickstart"}
            },
        },
    )
    if not sent.get("MessageId"):
        raise AssertionError(f"SendMessage missing MessageId: {sent}")

    got_direct = receive_matching(endpoint, queue_url, run_id)
    sqs_json(
        endpoint,
        "DeleteMessage",
        {"QueueUrl": queue_url, "ReceiptHandle": got_direct["ReceiptHandle"]},
    )

    fanout_marker = f"{run_id}-sns-fanout"
    sns_msg_id = sns_publish(
        endpoint,
        "arn:aws:sns:us-east-1:000000000000:order-events",
        json.dumps({"run_id": fanout_marker, "order": "ord-1001"}),
        "order.created",
    )
    if not sns_msg_id:
        raise AssertionError("Empty SNS MessageId")

    got_fanout = receive_matching(endpoint, queue_url, fanout_marker)
    sqs_json(
        endpoint,
        "DeleteMessage",
        {"QueueUrl": queue_url, "ReceiptHandle": got_fanout["ReceiptHandle"]},
    )

    print(f"Python SQS+SNS quickstart OK (run_id={run_id}, queue_url={queue_url})")


if __name__ == "__main__":
    main()
