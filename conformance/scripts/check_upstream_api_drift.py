#!/usr/bin/env python3
"""Zero-cloud-cost upstream AWS Botocore (Smithy) API specification drift detector.

Uses official `botocore.session` service models (installed via `pip install -U botocore`)
to inspect the latest AWS wire protocols, checksum traits, target prefixes, and
operation catalogs against `conformance/vectors/upstream-spec-lock.json`.
Exits with code 2 and writes a Markdown drift report to `--report-out` when
upstream AWS service models add/remove operations or change wire protocols.
"""

from __future__ import annotations

import argparse
import json
import pathlib
import sys

TRACKED_AWS_SERVICES = [
    "dynamodb",
    "dynamodbstreams",
    "sqs",
    "sns",
    "events",
    "kinesis",
    "s3",
    "secretsmanager",
    "ssm",
    "kms",
]


def load_botocore_snapshot() -> dict[str, dict]:
    import botocore.session  # type: ignore

    sess = botocore.session.get_session()
    snapshot: dict[str, dict] = {}
    for svc in TRACKED_AWS_SERVICES:
        model = sess.get_service_model(svc)
        meta = model.metadata
        snapshot[f"aws:{svc}:{model.api_version}"] = {
            "protocol": meta.get("protocol"),
            "protocols": meta.get("protocols", []),
            "targetPrefix": meta.get("targetPrefix", ""),
            "checksumFormat": meta.get("checksumFormat", ""),
            "operationCount": len(model.operation_names),
            "operations": sorted(model.operation_names),
        }
    return snapshot


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--baseline-file", default="conformance/vectors/upstream-spec-lock.json")
    parser.add_argument("--update-lock", action="store_true")
    parser.add_argument("--report-out", default="/tmp/upstream-drift-report.md")
    args = parser.parse_args()

    snapshot = load_botocore_snapshot()
    lock_path = pathlib.Path(args.baseline_file)

    if args.update_lock or not lock_path.exists():
        lock_path.parent.mkdir(parents=True, exist_ok=True)
        lock_path.write_text(json.dumps(snapshot, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        print(f"Wrote upstream API lockfile to {lock_path} ({len(snapshot)} service models).")
        return 0

    previous = json.loads(lock_path.read_text(encoding="utf-8"))
    drifts: list[str] = []

    for key, cur in sorted(snapshot.items()):
        prev = previous.get(key)
        if not prev:
            drifts.append(f"- **{key}**: Newly tracked service model (`{cur['operationCount']}` ops).")
            continue
        added_ops = sorted(set(cur["operations"]) - set(prev["operations"]))
        removed_ops = sorted(set(prev["operations"]) - set(cur["operations"]))
        if cur["protocols"] != prev.get("protocols"):
            drifts.append(
                f"- **{key}**: Upstream wire `protocols` list changed from `{prev.get('protocols')}` to `{cur['protocols']}`!"
            )
        if added_ops:
            drifts.append(f"- **{key}**: Upstream added {len(added_ops)} new API operation(s): `{', '.join(added_ops)}`")
        if removed_ops:
            drifts.append(f"- **{key}**: Upstream removed API operation(s): `{', '.join(removed_ops)}`")

    if drifts:
        report = (
            "## Upstream AWS API Specification Drift Detected\n\n"
            "The weekly specification monitor detected upstream Botocore/Smithy wire model updates:\n\n"
            + "\n".join(drifts)
            + "\n\n### Recommended Action\n"
            "1. Review whether newly added operations belong in `manifests/*.manifest.json` (`supported`, `discovery_only`, or `unsupported`).\n"
            "2. Run `gh workflow run weekly-golden-vectors.yml -f mode=seed_pr` if new data-plane vectors are needed.\n"
        )
        pathlib.Path(args.report_out).write_text(report, encoding="utf-8")
        print(report)
        return 2

    print("No upstream API specification drift detected.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
