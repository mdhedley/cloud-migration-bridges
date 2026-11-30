#!/usr/bin/env python3
"""Official aws_lambda_powertools event-envelope validator (F43)."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import sys
from typing import Any

from aws_lambda_powertools.utilities.batch.types import PartialItemFailureResponse
from aws_lambda_powertools.utilities.data_classes import (
    APIGatewayProxyEvent,
    APIGatewayProxyEventV2,
    DynamoDBStreamEvent,
    EventBridgeEvent,
    S3Event,
    SNSEvent,
    SQSEvent,
)

EVENTS_DIR = Path(__file__).resolve().parents[1] / "events"


def validate_case(case: dict[str, Any]) -> None:
    case_id = str(case.get("id", "unknown"))
    ev_type = str(case.get("eventType", ""))
    payload = case.get("payload")

    if ev_type.startswith("azure_"):
        return

    if not isinstance(payload, dict):
        raise ValueError(f"{case_id}: payload must be a JSON object, got {type(payload).__name__}")

    if ev_type == "apigw_v1":
        ev = APIGatewayProxyEvent(payload)
        assert ev.http_method, f"{case_id}: empty http_method"
        assert ev.path, f"{case_id}: empty path"
        assert ev.request_context is not None
    elif ev_type == "apigw_v2":
        ev = APIGatewayProxyEventV2(payload)
        assert ev.version == "2.0", f"{case_id}: unexpected version {ev.version!r}"
        assert ev.request_context.http.method, f"{case_id}: empty request_context.http.method"
        assert ev.raw_path, f"{case_id}: empty raw_path"
    elif ev_type == "sqs":
        ev = SQSEvent(payload)
        records = list(ev.records)
        assert records, f"{case_id}: empty SQS records"
        for rec in records:
            assert rec.message_id, f"{case_id}: missing message_id"
            assert rec.body is not None, f"{case_id}: missing body"
    elif ev_type == "sns":
        ev = SNSEvent(payload)
        records = list(ev.records)
        assert records, f"{case_id}: empty SNS records"
        for rec in records:
            assert rec.sns.message_id, f"{case_id}: missing sns.message_id"
            assert rec.sns.message is not None, f"{case_id}: missing sns.message"
    elif ev_type == "s3":
        ev = S3Event(payload)
        records = list(ev.records)
        assert records, f"{case_id}: empty S3 records"
        for rec in records:
            assert rec.s3.bucket.name, f"{case_id}: missing s3.bucket.name"
            assert rec.s3.get_object.key, f"{case_id}: missing s3.object.key"
    elif ev_type == "dynamodb":
        ev = DynamoDBStreamEvent(payload)
        records = list(ev.records)
        assert records, f"{case_id}: empty DynamoDB records"
        for rec in records:
            assert rec.event_source == "aws:dynamodb", f"{case_id}: unexpected event_source {rec.event_source!r}"
            assert rec.dynamodb is not None
    elif ev_type == "eventbridge":
        ev = EventBridgeEvent(payload)
        assert ev.detail_type, f"{case_id}: empty detail_type"
        assert ev.source, f"{case_id}: empty source"
        assert ev.detail is not None, f"{case_id}: missing detail"
    elif ev_type == "sqs_batch_response":
        resp: PartialItemFailureResponse = {
            "batchItemFailures": [
                {"itemIdentifier": str(item["itemIdentifier"])}
                for item in payload.get("batchItemFailures", [])
            ]
        }
        assert len(resp["batchItemFailures"]) == len(payload.get("batchItemFailures", []))
    else:
        raise ValueError(f"{case_id}: unsupported eventType {ev_type!r}")


def collect_fixture_cases(events_dir: Path) -> list[dict[str, Any]]:
    cases: list[dict[str, Any]] = []
    for fpath in sorted(events_dir.glob("*.json")):
        doc = json.loads(fpath.read_text(encoding="utf-8"))
        for c in [*doc.get("upstreamCases", []), *doc.get("batchItemFailureCases", [])]:
            if not str(c.get("eventType", "")).startswith("azure_"):
                cases.append(c)
    return cases


def main() -> int:
    parser = argparse.ArgumentParser(description="Validate event payloads via aws-lambda-powertools")
    parser.add_argument("--batch", type=Path, default=None)
    parser.add_argument("--event-type", type=str, default=None)
    parser.add_argument("--file", type=str, default=None)
    args = parser.parse_args()

    batch_path = args.batch or (Path(os.environ["ASL_EVENTS_BATCH_FILE"]) if os.environ.get("ASL_EVENTS_BATCH_FILE") else None)
    ev_type = args.event_type or os.environ.get("ASL_EVENT_TYPE")
    ev_file = args.file or os.environ.get("ASL_EVENT_FILE")

    if batch_path is not None:
        batch = json.loads(batch_path.read_text(encoding="utf-8"))
        cases = batch.get("cases", [])
    elif ev_type:
        raw = sys.stdin.read() if (not ev_file or ev_file == "-") else Path(ev_file).read_text(encoding="utf-8")
        cases = [{"id": f"single-{ev_type}", "eventType": ev_type, "payload": json.loads(raw)}]
    else:
        cases = collect_fixture_cases(EVENTS_DIR)

    if not cases:
        raise ValueError("No event cases found to validate")
    for c in cases:
        validate_case(c)
    print(f"python powertools validated {len(cases)} event cases.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
