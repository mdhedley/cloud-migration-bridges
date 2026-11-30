#!/usr/bin/env python3
"""Clean-room upstream serverless event & ASL corpus importer (F43).

Enforces the strict SPDX license firewall (Apache-2.0, MIT, MIT-0, BSD-3-Clause
only; rejects AGPL-3.0, GPL, LGPL, SSPL, BSL) and pinned 40-character commit
SHAs before normalizing upstream event payloads into
conformance/asl-and-events/events/*.json.
"""

from __future__ import annotations

import argparse
import base64
import json
from pathlib import Path
import re
import subprocess
import tempfile
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[2]
CORPUS_DIR = Path(__file__).resolve().parent
EVENTS_DIR = CORPUS_DIR / "events"

ALLOWED_SPDX_LICENSES = frozenset({"Apache-2.0", "MIT", "MIT-0", "BSD-3-Clause"})
PROHIBITED_LICENSE_TOKENS = ("AGPL", "GPL", "LGPL", "SSPL", "BSL")
PROHIBITED_REPO_SUBSTRINGS = ("scylladb/scylla", "alternator")

PINNED_UPSTREAM_SOURCES: list[dict[str, Any]] = [
    {
        "name": "powertools-lambda-python",
        "repo": "https://github.com/aws-powertools/powertools-lambda-python.git",
        "spdx": "MIT-0",
        "sha": "0bbc252e8bebba15057e3a7e9dff73fb6e6725ec",
        "sparse_paths": ["tests/events"],
        "scope": "events",
    },
    {
        "name": "powertools-lambda-typescript",
        "repo": "https://github.com/aws-powertools/powertools-lambda-typescript.git",
        "spdx": "MIT-0",
        "sha": "afc9daacf1bdd3f44973bb000652ca4c6da08b19",
        "sparse_paths": ["packages/parser/tests/events"],
        "scope": "events",
    },
    {
        "name": "powertools-lambda-java",
        "repo": "https://github.com/aws-powertools/powertools-lambda-java.git",
        "spdx": "MIT-0",
        "sha": "16f8e71a83aaa23c29e509549557a2ffb703edb7",
        "sparse_paths": ["powertools-serialization/src/test/resources"],
        "scope": "events",
    },
    {
        "name": "powertools-lambda-dotnet",
        "repo": "https://github.com/aws-powertools/powertools-lambda-dotnet.git",
        "spdx": "MIT-0",
        "sha": "75edaa33b1513c5d7e8e20fca7577a20b99c9a71",
        "sparse_paths": ["libraries/tests"],
        "scope": "events",
    },
    {
        "name": "aws-lambda-go",
        "repo": "https://github.com/aws/aws-lambda-go.git",
        "spdx": "Apache-2.0",
        "sha": "41118539f90fa1989458560031d82a16b3686722",
        "sparse_paths": ["events/testdata"],
        "scope": "events",
    },
    {
        "name": "aws-stepfunctions-examples",
        "repo": "https://github.com/aws-samples/aws-stepfunctions-examples.git",
        "spdx": "MIT-0",
        "sha": "88855b62216b71d45ec7a3fd1e8ec44ff5f0d683",
        "sparse_paths": ["sam"],
        "scope": "asl",
    },
]

# Mapping of target fixture filename -> list of upstream (source_name, rel_path, case_id, event_type)
UPSTREAM_EVENT_MAPPING: dict[str, list[tuple[str, str, str, str]]] = {
    "apigw_v1_proxy.json": [
        ("powertools-lambda-python", "tests/events/apiGatewayProxyEvent.json", "powertools-apigw-v1-proxy", "apigw_v1"),
        ("aws-lambda-go", "events/testdata/apigw-request.json", "aws-lambda-go-apigw-v1-proxy", "apigw_v1"),
    ],
    "apigw_v2_http.json": [
        ("powertools-lambda-python", "tests/events/apiGatewayProxyV2Event.json", "powertools-apigw-v2-http", "apigw_v2"),
        ("aws-lambda-go", "events/testdata/apigw-v2-request-no-authorizer.json", "aws-lambda-go-apigw-v2-http", "apigw_v2"),
    ],
    "sqs_batch.json": [
        ("powertools-lambda-python", "tests/events/sqsEvent.json", "powertools-sqs-batch", "sqs"),
        ("aws-lambda-go", "events/testdata/sqs-event.json", "aws-lambda-go-sqs-single", "sqs"),
        ("powertools-lambda-python", "tests/events/snsSqsEvent.json", "powertools-sns-in-sqs", "sqs"),
    ],
    "sns_envelope.json": [
        ("powertools-lambda-python", "tests/events/snsEvent.json", "powertools-sns-envelope", "sns"),
        ("aws-lambda-go", "events/testdata/sns-event.json", "aws-lambda-go-sns-envelope", "sns"),
    ],
    "s3_object_created.json": [
        ("powertools-lambda-python", "tests/events/s3Event.json", "powertools-s3-object-created", "s3"),
        ("aws-lambda-go", "events/testdata/s3-event.json", "aws-lambda-go-s3-object-created", "s3"),
    ],
    "dynamodb_stream_record.json": [
        ("powertools-lambda-python", "tests/events/dynamoStreamEvent.json", "powertools-dynamodb-stream", "dynamodb"),
        ("aws-lambda-go", "events/testdata/dynamodb-event.json", "aws-lambda-go-dynamodb-stream", "dynamodb"),
    ],
    "eventbridge_cloudwatch.json": [
        ("powertools-lambda-python", "tests/events/eventBridgeEvent.json", "powertools-eventbridge-ec2", "eventbridge"),
        ("powertools-lambda-python", "tests/events/s3EventBridgeNotificationObjectCreatedEvent.json", "powertools-eventbridge-s3-notification", "eventbridge"),
    ],
}

EXPECTED_EVENT_FILES = tuple(sorted([*UPSTREAM_EVENT_MAPPING.keys(), "azure_functions_triggers.json"]))


def validate_source_license_and_pin(src: dict[str, Any], repo_dir: Path | None = None) -> None:
    repo = str(src.get("repo", ""))
    spdx = str(src.get("spdx", ""))
    sha = str(src.get("sha", ""))

    for bad in PROHIBITED_REPO_SUBSTRINGS:
        if bad in repo.lower():
            raise ValueError(f"Clean-room firewall rejected prohibited repository: {repo}")
    # Check prohibited tokens as standalone words/prefixes without matching MIT-0 etc.
    spdx_tokens = re.split(r"[^A-Z0-9]+", spdx.upper())
    for bad_lic in PROHIBITED_LICENSE_TOKENS:
        if bad_lic in spdx_tokens:
            raise ValueError(f"Clean-room firewall rejected prohibited license {spdx!r} on {repo}")
    if spdx not in ALLOWED_SPDX_LICENSES:
        raise ValueError(f"SPDX license {spdx!r} is not in allowlist {sorted(ALLOWED_SPDX_LICENSES)}")
    if not re.fullmatch(r"[0-9a-f]{40}", sha):
        raise ValueError(f"Upstream commit SHA must be 40 hex chars, got {sha!r} for {repo}")

    if repo_dir is not None and repo_dir.is_dir():
        lic_texts = []
        for fname in ("LICENSE", "LICENSE.txt", "LICENSE.md", "license.md", "NOTICE"):
            p = repo_dir / fname
            if p.is_file():
                lic_texts.append(p.read_text(encoding="utf-8", errors="replace"))
        joined = "\n".join(lic_texts)
        if not joined.strip():
            raise ValueError(f"No LICENSE/NOTICE found in {repo_dir}")
        upper = joined.upper()
        for bad in (
            "AFFERO GENERAL PUBLIC",
            "GNU GENERAL PUBLIC LICENSE",
            "GNU LESSER GENERAL PUBLIC",
            "SERVER SIDE PUBLIC LICENSE",
            "BUSINESS SOURCE LICENSE",
        ):
            if bad in upper:
                raise ValueError(f"Prohibited license marker {bad!r} detected in {repo_dir}")


def verify_event_fixtures(events_dir: Path) -> list[str]:
    pinned_by_repo_slug: dict[str, dict[str, Any]] = {}
    for src in PINNED_UPSTREAM_SOURCES:
        repo_url = str(src["repo"]).removesuffix(".git")
        slug = repo_url.removeprefix("https://github.com/")
        pinned_by_repo_slug[slug] = src

    verified_files: list[str] = []
    for fname in EXPECTED_EVENT_FILES:
        fpath = events_dir / fname
        if not fpath.is_file():
            raise FileNotFoundError(f"Missing required event fixture: {fpath}")
        doc = json.loads(fpath.read_text(encoding="utf-8"))
        if doc.get("schemaVersion") != "bridge.serverless.event-fixture.v1":
            raise ValueError(f"{fname}: invalid schemaVersion {doc.get('schemaVersion')!r}")
        cases = doc.get("upstreamCases")
        if not isinstance(cases, list) or not cases:
            raise ValueError(f"{fname}: upstreamCases must be a non-empty list")
        for case in cases:
            lic = str(case.get("license", ""))
            if lic not in ALLOWED_SPDX_LICENSES:
                raise ValueError(f"{fname} case {case.get('id')}: disallowed license {lic!r}")
            source_ref = str(case.get("source", ""))
            if "@" in source_ref:
                slug, sha = source_ref.split("@", 1)
                if slug in pinned_by_repo_slug:
                    expected_sha = pinned_by_repo_slug[slug]["sha"]
                    if sha != expected_sha:
                        raise ValueError(
                            f"{fname} case {case.get('id')}: SHA mismatch {sha!r} != {expected_sha!r}"
                        )
                    expected_lic = pinned_by_repo_slug[slug]["spdx"]
                    if lic != expected_lic:
                        raise ValueError(
                            f"{fname} case {case.get('id')}: SPDX mismatch {lic!r} != {expected_lic!r}"
                        )
        verified_files.append(fname)
    return verified_files


def _normalize_upstream_payload(obj: Any) -> Any:
    """Normalize non-base64 placeholder binaryValue fields (e.g. 'base64Str') so strict SDK decoders succeed."""
    if isinstance(obj, dict):
        out: dict[str, Any] = {}
        for k, v in obj.items():
            if k == "binaryValue" and isinstance(v, str) and v:
                try:
                    base64.b64decode(v.encode("ascii"), validate=True)
                    out[k] = v
                except Exception:
                    out[k] = base64.b64encode(v.encode("utf-8")).decode("ascii")
            else:
                out[k] = _normalize_upstream_payload(v)
        return out
    if isinstance(obj, list):
        return [_normalize_upstream_payload(item) for item in obj]
    return obj


def _fetch_sources(dest_dir: Path) -> None:
    for src in PINNED_UPSTREAM_SOURCES:
        validate_source_license_and_pin(src)
        target = dest_dir / src["name"]
        subprocess.run(["git", "init", "--quiet", str(target)], check=True)
        subprocess.run(["git", "-C", str(target), "remote", "add", "origin", src["repo"]], check=True)
        subprocess.run(["git", "-C", str(target), "sparse-checkout", "init", "--cone"], check=True)
        sparse = list(src.get("sparse_paths", []))
        if sparse:
            subprocess.run(["git", "-C", str(target), "sparse-checkout", "set", *sparse], check=True)
        subprocess.run(
            ["git", "-C", str(target), "fetch", "--depth", "1", "--quiet", "origin", src["sha"]],
            check=True,
        )
        subprocess.run(["git", "-C", str(target), "checkout", "--quiet", src["sha"]], check=True)


def import_events(sources_dir: Path | None, fetch: bool, events_dir: Path) -> dict[str, int]:
    for src in PINNED_UPSTREAM_SOURCES:
        validate_source_license_and_pin(src)

    by_name = {src["name"]: src for src in PINNED_UPSTREAM_SOURCES}
    tmp_ctx: tempfile.TemporaryDirectory[str] | None = None
    try:
        if fetch:
            tmp_ctx = tempfile.TemporaryDirectory(prefix="f43-upstream-")
            sources_dir = Path(tmp_ctx.name)
            _fetch_sources(sources_dir)

        if sources_dir is None:
            raise ValueError("Either --sources-dir or --fetch must be specified")

        for src in PINNED_UPSTREAM_SOURCES:
            validate_source_license_and_pin(src, sources_dir / src["name"])

        events_dir.mkdir(parents=True, exist_ok=True)
        counts: dict[str, int] = {}
        for fname, mappings in UPSTREAM_EVENT_MAPPING.items():
            fpath = events_dir / fname
            existing: dict[str, Any] = {}
            if fpath.is_file():
                existing = json.loads(fpath.read_text(encoding="utf-8"))

            upstream_cases: list[dict[str, Any]] = []
            sources_meta: list[dict[str, str]] = []
            for src_name, rel_path, case_id, ev_type in mappings:
                src = by_name[src_name]
                payload_path = sources_dir / src_name / rel_path
                if not payload_path.is_file():
                    raise FileNotFoundError(f"Upstream event file not found: {payload_path}")
                payload = json.loads(payload_path.read_text(encoding="utf-8"))
                payload = _normalize_upstream_payload(payload)
                slug = str(src["repo"]).removesuffix(".git").removeprefix("https://github.com/")
                upstream_cases.append(
                    {
                        "id": case_id,
                        "source": f"{slug}@{src['sha']}",
                        "upstreamPath": rel_path,
                        "license": src["spdx"],
                        "eventType": ev_type,
                        "payload": payload,
                    }
                )
                sources_meta.append(
                    {
                        "repo": slug,
                        "sha": src["sha"],
                        "spdx": src["spdx"],
                        "path": rel_path,
                    }
                )

            doc: dict[str, Any] = {
                "schemaVersion": "bridge.serverless.event-fixture.v1",
                "eventType": existing.get("eventType", mappings[0][3]),
                "description": existing.get("description", f"Clean-room event fixture for {fname}"),
                "sources": sources_meta,
                "upstreamCases": upstream_cases,
            }
            if "batchItemFailureCases" in existing:
                doc["batchItemFailureCases"] = existing["batchItemFailureCases"]
            if "gcpIngressCases" in existing:
                doc["gcpIngressCases"] = existing["gcpIngressCases"]

            fpath.write_text(json.dumps(doc, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
            counts[fname] = len(upstream_cases)
        return counts
    finally:
        if tmp_ctx is not None:
            tmp_ctx.cleanup()


def main() -> int:
    parser = argparse.ArgumentParser(description="Clean-room upstream serverless event & ASL corpus importer (F43)")
    parser.add_argument("--sources-dir", type=Path, default=None, help="Directory of shallowly cloned upstream repos")
    parser.add_argument("--fetch", action="store_true", help="Shallow-fetch pinned SHAs into temp dir and clean up")
    parser.add_argument("--verify-only", action="store_true", help="Verify SPDX firewall, pinned SHAs, and existing fixtures")
    parser.add_argument("--events-dir", type=Path, default=EVENTS_DIR, help="Target events directory")
    args = parser.parse_args()

    if args.verify_only:
        for src in PINNED_UPSTREAM_SOURCES:
            validate_source_license_and_pin(src)
        if args.events_dir.is_dir():
            verified = verify_event_fixtures(args.events_dir)
            print(
                f"Verified {len(PINNED_UPSTREAM_SOURCES)} upstream sources against SPDX allowlist "
                f"and {len(verified)} event fixtures in {args.events_dir}."
            )
        else:
            print(f"Verified {len(PINNED_UPSTREAM_SOURCES)} upstream sources against SPDX allowlist.")
        return 0

    counts = import_events(args.sources_dir, args.fetch, args.events_dir)
    print(f"Imported clean-room upstream event cases across {len(counts)} fixtures: {counts}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
