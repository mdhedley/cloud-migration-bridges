"""Strictly isolated harness self-test suite (``run_e2e.py --self-test``).

NEVER consulted or used during normal ``--tier`` E2E execution.
Verifies:
  1. Catalog completeness & schema hygiene (F01-F28 >= 5 T1 & >= 5 T2 each, T3 >= 32, T4 >= 14, total >= 326).
  2. All 31 live AWS golden wire vectors + all 8 live Azure golden wire vectors (39 total).
  3. All pure-Python wire.py codecs against independent known vectors & tamper tests.
  4. Ephemeral loopback HTTP + WebSocket contract server dry-run (both PASS and FAIL paths).
  5. CLI exit codes (0 / 1 / 2) and JSON report output schema.
"""

from __future__ import annotations

import ast
import http.server
import inspect
import json
import re
import socket
import struct
import sys
import tempfile
import threading
import urllib.parse
import uuid
from pathlib import Path
from typing import Any

from . import wire
from .framework import (
    HttpResponse,
    Runner,
    TargetConfig,
    TestCase,
    TestContext,
    TestResult,
    _ensure_http_scheme,
    _format_host_header,
    _parse_host_port,
)
from .suites import all_tests

sys.dont_write_bytecode = True

# Full E2E-2 catalog enforcement constants (F01-F28 + Tier 3 + Tier 4).
EXPECTED_FEATURES: tuple[str, ...] = tuple(f"F{i:02d}" for i in range(1, 29))
MIN_TIER1_PER_FEATURE = 5
MIN_TIER2_PER_FEATURE = 5
MIN_TIER3_TOTAL = 32
MIN_TIER4_TOTAL = 14
MIN_TOTAL_TESTS = 326

EXPECTED_SUITE_MODULES: tuple[str, ...] = (
    "__init__.py",
    "wave0_foundation.py",
    "wave1_nosql_queues.py",
    "wave2_storage_sec.py",
    "wave3_events_shims.py",
    "wave4_ga_tier2.py",
    "tier3_pairwise.py",
    "tier4_scenarios.py",
)

EXPECTED_CANONICAL_BRIDGES: tuple[str, ...] = (
    "aws-dynamodb",
    "azure-cosmos-nosql",
    "aws-sqs-sns",
    "azure-servicebus-queues",
    "aws-eventbridge",
    "azure-eventgrid",
    "aws-kinesis",
    "azure-eventhubs",
    "azure-blob-storage",
    "aws-s3-advanced",
    "secrets-config-kms",
    "serverless-runtime-shims",
    "genai-bedrock-aoai",
    "workflows-stepfunctions",
    "identity-cognito-entra",
)

EXPECTED_AWS_PROBES: tuple[str, ...] = (
    "dynamodb.CreateTable.200",
    "dynamodb.DeleteTable.200",
    "dynamodb.DescribeTable.200",
    "dynamodb.GetItem.200",
    "dynamodb.PutItem.200",
    "dynamodb.PutItem.400",
    "events.CreateEventBus.200",
    "events.DeleteEventBus.200",
    "events.PutEvents.200",
    "kms.Decrypt.200",
    "kms.Encrypt.200",
    "s3.CreateBucket.200",
    "s3.DeleteBucket.204",
    "s3.DeleteObject.204",
    "s3.GetObject.200",
    "s3.PutObject.200",
    "secretsmanager.CreateSecret.200",
    "secretsmanager.DeleteSecret.200",
    "secretsmanager.GetSecretValue.200",
    "sns.CreateTopic.200",
    "sns.DeleteTopic.200",
    "sns.Publish.200",
    "sqs.CreateQueue.200",
    "sqs.DeleteMessage.200",
    "sqs.DeleteQueue.200",
    "sqs.ReceiveMessage.200",
    "sqs.SendMessage.200",
    "ssm.DeleteParameter.200",
    "ssm.GetParameter.200",
    "ssm.PutParameter.200",
    "sts.GetCallerIdentity.200",
)

EXPECTED_AZURE_PROBES: tuple[str, ...] = (
    "azure-blob.GET.206.2026-10-06",
    "azure-blob.PUT.201.2026-10-06",
    "azure-queue.DELETE.204.2026-10-06",
    "azure-queue.POST.201.2026-10-06",
    "azure-queue.PUT.201.2026-10-06",
    "azure-table.GET.200.2019-02-02",
    "azure-table.PATCH.204.2019-02-02",
    "azure-table.POST.201.2019-02-02",
)

MANDATORY_PROMETHEUS_METRICS: tuple[str, ...] = (
    "gcp_bridge_requests_total",
    "gcp_bridge_translation_duration_seconds",
    "gcp_bridge_backend_duration_seconds",
    "gcp_bridge_unmapped_feature_warnings_total",
    "gcp_bridge_active_leases",
)


# ---------------------------------------------------------------------------
# ST-01: Catalog Completeness & Hygiene
# ---------------------------------------------------------------------------

def _st_catalog(ctx: TestContext) -> None:
    tests = all_tests()
    ctx.assert_true(
        len(tests) >= MIN_TOTAL_TESTS,
        f"Expected at least {MIN_TOTAL_TESTS} tests, found {len(tests)}",
    )

    seen_ids: set[str] = set()
    seen_bridges: set[str] = set()
    slug_re = re.compile(r"^[a-z0-9][a-z0-9-]*$")
    per_feature_tier: dict[str, dict[int, int]] = {}
    tier3_count = 0
    tier4_count = 0

    for tc in tests:
        ctx.assert_true(isinstance(tc, TestCase), f"Non-TestCase entry: {tc!r}")
        ctx.assert_not_in(tc.id, seen_ids, label="duplicate TestCase.id")
        seen_ids.add(tc.id)
        ctx.assert_in(tc.tier, (1, 2, 3, 4), label=f"{tc.id}.tier")
        ctx.assert_in(tc.feature, EXPECTED_FEATURES, label=f"{tc.id}.feature")
        ctx.assert_true(bool(tc.name.strip()), f"{tc.id} empty name")
        ctx.assert_true(bool(tc.description.strip()), f"{tc.id} empty description")
        ctx.assert_true(bool(slug_re.match(tc.bridge)), f"{tc.id} invalid bridge slug: {tc.bridge!r}")
        ctx.assert_true(callable(tc.run), f"{tc.id}.run is not callable")
        seen_bridges.add(tc.bridge)

        if tc.tier in (1, 2):
            per_feature_tier.setdefault(tc.feature, {1: 0, 2: 0})
            per_feature_tier[tc.feature][tc.tier] += 1
        elif tc.tier == 3:
            tier3_count += 1
        elif tc.tier == 4:
            tier4_count += 1

    for feat in EXPECTED_FEATURES:
        counts = per_feature_tier.get(feat, {1: 0, 2: 0})
        ctx.assert_true(
            counts[1] >= MIN_TIER1_PER_FEATURE,
            f"Feature {feat} has {counts[1]} Tier 1 tests (need >= {MIN_TIER1_PER_FEATURE})",
        )
        ctx.assert_true(
            counts[2] >= MIN_TIER2_PER_FEATURE,
            f"Feature {feat} has {counts[2]} Tier 2 tests (need >= {MIN_TIER2_PER_FEATURE})",
        )

    for bridge in EXPECTED_CANONICAL_BRIDGES:
        ctx.assert_in(bridge, seen_bridges, label="missing canonical bridge coverage")

    ctx.assert_true(tier3_count >= MIN_TIER3_TOTAL, f"Tier 3 count {tier3_count} < {MIN_TIER3_TOTAL}")
    ctx.assert_true(tier4_count >= MIN_TIER4_TOTAL, f"Tier 4 count {tier4_count} < {MIN_TIER4_TOTAL}")
    _audit_suite_call_signatures(ctx)


def _audit_suite_call_signatures(ctx: TestContext) -> None:
    """AST + inspect.signature audit of every ctx.*, ctx.targets.*, and wire.* call across all 12 E2E Python files."""
    core_files = [
        ctx.require_file("conformance", "e2e", "framework.py"),
        ctx.require_file("conformance", "e2e", "wire.py"),
        ctx.require_file("conformance", "e2e", "run_e2e.py"),
        ctx.require_file("conformance", "e2e", "selftest.py"),
    ]
    suites_dir = ctx.repo_path("conformance", "e2e", "suites")
    suite_files = sorted(suites_dir.glob("*.py"))
    suite_names = {p.name for p in suite_files}
    for req_mod in EXPECTED_SUITE_MODULES:
        ctx.assert_in(req_mod, suite_names, label="missing expected E2E suite module")
    audit_files = core_files + suite_files
    ctx.assert_true(len(audit_files) >= 12, f"Expected >= 12 E2E Python files to audit, got {len(audit_files)}")

    sig_cache: dict[tuple[str, str], inspect.Signature] = {}
    errors: list[str] = []

    def _resolve_target(recv: str, attr: str) -> Any:
        if recv == "ctx":
            return getattr(ctx, attr, None)
        if recv == "ctx.targets":
            return getattr(ctx.targets, attr, None)
        if recv == "wire":
            return getattr(wire, attr, None)
        return None

    for path in audit_files:
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call) or not isinstance(node.func, ast.Attribute):
                continue
            attr = node.func.attr
            recv: str | None = None
            if isinstance(node.func.value, ast.Name) and node.func.value.id in ("ctx", "wire"):
                recv = node.func.value.id
            elif (
                isinstance(node.func.value, ast.Attribute)
                and isinstance(node.func.value.value, ast.Name)
                and node.func.value.value.id == "ctx"
                and node.func.value.attr == "targets"
            ):
                recv = "ctx.targets"
            if recv is None:
                continue

            target = _resolve_target(recv, attr)
            if target is None or not callable(target):
                errors.append(f"{path.name}:{node.lineno}: unknown/non-callable {recv}.{attr}")
                continue

            key = (recv, attr)
            sig = sig_cache.get(key)
            if sig is None:
                sig = inspect.signature(target)
                sig_cache[key] = sig

            has_star = any(isinstance(a, ast.Starred) for a in node.args)
            has_kwstar = any(kw.arg is None for kw in node.keywords)
            if not has_star and not has_kwstar:
                pos_args = [object() for _ in node.args]
                kw_args: dict[str, Any] = {}
                dup_kw = False
                for kw in node.keywords:
                    assert kw.arg is not None
                    if kw.arg in kw_args:
                        errors.append(f"{path.name}:{node.lineno}: duplicate keyword {kw.arg!r} in {recv}.{attr}")
                        dup_kw = True
                        break
                    kw_args[kw.arg] = object()
                if dup_kw:
                    continue
                try:
                    sig.bind(*pos_args, **kw_args)
                except TypeError as exc:
                    errors.append(f"{path.name}:{node.lineno}: {recv}.{attr}(...) -> {exc}")
            else:
                accepts_var_kw = any(
                    p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()
                )
                if not accepts_var_kw:
                    for kw in node.keywords:
                        if kw.arg is not None and kw.arg not in sig.parameters:
                            errors.append(
                                f"{path.name}:{node.lineno}: unexpected keyword {kw.arg!r} in {recv}.{attr}"
                            )

    ctx.assert_eq(
        errors,
        [],
        f"Static AST/signature audit found {len(errors)} mismatch(es): {errors[:5]}",
    )


# ---------------------------------------------------------------------------
# ST-02: All 31 Live AWS Golden Wire Vectors
# ---------------------------------------------------------------------------

def _st_golden_aws(ctx: TestContext) -> None:
    vectors = ctx.load_golden_vectors()
    probes = vectors["aws"]
    ctx.assert_true(len(probes) >= 31, f"Expected >= 31 AWS golden probes, got {len(probes)}")
    for name in EXPECTED_AWS_PROBES:
        ctx.assert_in(name, probes, label="missing AWS golden probe")
        p = probes[name]
        ctx.assert_true(isinstance(p.get("httpStatusCode"), int), f"{name}: missing httpStatusCode")
        ctx.assert_true(isinstance(p.get("headers"), dict), f"{name}: missing headers")
        ctx.assert_true(isinstance(p.get("topLevelKeys"), list), f"{name}: missing topLevelKeys")

    # DynamoDB (6 probes)
    for op in ("CreateTable.200", "DeleteTable.200", "DescribeTable.200", "GetItem.200", "PutItem.200", "PutItem.400"):
        p = probes[f"dynamodb.{op}"]
        ctx.assert_eq(p["headers"]["content-type"], "application/x-amz-json-1.0", f"dynamodb.{op} ct")
        ctx.assert_eq(p["headers"]["x-amz-crc32"], "<CRC32_PRESENT>", f"dynamodb.{op} crc32")
        ctx.assert_in("x-amzn-requestid", p["headers"], f"dynamodb.{op} reqid")
    ctx.assert_eq(
        probes["dynamodb.PutItem.400"]["errorShape"]["Code"],
        "ConditionalCheckFailedException",
        "dynamodb.PutItem.400 errorShape.Code",
    )

    # S3 (5 probes) + mathematical CRC32 cross-check
    expected_s3_crc = wire.s3_crc32_b64(b"hello-s3-bridge")
    ctx.assert_eq(expected_s3_crc, "Jjiemw==", "s3_crc32_b64(hello-s3-bridge)")
    for op in ("PutObject.200", "GetObject.200"):
        hdrs = probes[f"s3.{op}"]["headers"]
        ctx.assert_eq(hdrs["x-amz-checksum-crc32"], expected_s3_crc, f"s3.{op} crc32")
        ctx.assert_eq(hdrs["x-amz-checksum-type"], "FULL_OBJECT", f"s3.{op} checksum-type")
        ctx.assert_eq(hdrs["x-amz-server-side-encryption"], "AES256", f"s3.{op} sse")
    ctx.assert_eq(probes["s3.DeleteBucket.204"]["httpStatusCode"], 204, "s3.DeleteBucket.204")
    ctx.assert_eq(probes["s3.DeleteObject.204"]["httpStatusCode"], 204, "s3.DeleteObject.204")

    # SQS (5 probes)
    for op in ("CreateQueue.200", "DeleteMessage.200", "DeleteQueue.200", "ReceiveMessage.200", "SendMessage.200"):
        ctx.assert_eq(probes[f"sqs.{op}"]["headers"]["content-type"], "application/x-amz-json-1.0", f"sqs.{op}")
    ctx.assert_eq(
        probes["sqs.SendMessage.200"]["topLevelKeys"],
        ["MD5OfMessageAttributes", "MD5OfMessageBody", "MessageId"],
        "sqs.SendMessage.200 keys",
    )

    # SNS (3 probes) + STS (1 probe)
    for key in ("sns.CreateTopic.200", "sns.DeleteTopic.200", "sns.Publish.200", "sts.GetCallerIdentity.200"):
        ctx.assert_eq(probes[key]["headers"]["content-type"], "text/xml", f"{key} ct")
    ctx.assert_eq(probes["sts.GetCallerIdentity.200"]["topLevelKeys"], ["Account", "Arn", "UserId"], "sts keys")

    # JSON 1.1 services (EventBridge, KMS, Secrets Manager, SSM)
    for key in (
        "events.CreateEventBus.200",
        "events.DeleteEventBus.200",
        "events.PutEvents.200",
        "kms.Encrypt.200",
        "kms.Decrypt.200",
        "secretsmanager.CreateSecret.200",
        "secretsmanager.DeleteSecret.200",
        "secretsmanager.GetSecretValue.200",
        "ssm.DeleteParameter.200",
        "ssm.GetParameter.200",
        "ssm.PutParameter.200",
    ):
        ctx.assert_eq(probes[key]["headers"]["content-type"], "application/x-amz-json-1.1", f"{key} ct")
    for key in ("kms.Encrypt.200", "kms.Decrypt.200"):
        ctx.assert_in("no-store", probes[key]["headers"]["cache-control"], f"{key} cache-control")
        ctx.assert_eq(probes[key]["headers"]["pragma"], "no-cache", f"{key} pragma")
    for key in ("ssm.DeleteParameter.200", "ssm.GetParameter.200", "ssm.PutParameter.200"):
        ctx.assert_eq(probes[key]["headers"]["cache-control"], "no-store", f"{key} cache-control")


# ---------------------------------------------------------------------------
# ST-03: All 8 Live Azure Golden Wire Vectors
# ---------------------------------------------------------------------------

def _st_golden_azure(ctx: TestContext) -> None:
    vectors = ctx.load_golden_vectors()
    probes = vectors["azure"]
    ctx.assert_true(len(probes) >= 8, f"Expected >= 8 Azure golden probes, got {len(probes)}")
    for name in EXPECTED_AZURE_PROBES:
        ctx.assert_in(name, probes, label="missing Azure golden probe")
        p = probes[name]
        ctx.assert_true(isinstance(p.get("statusCode"), int), f"{name}: missing statusCode")
        ctx.assert_true(isinstance(p.get("headers"), dict), f"{name}: missing headers")

    # Mathematical checksum parity with live Azure Storage responses
    blob_put = probes["azure-blob.PUT.201.2026-10-06"]
    ctx.assert_eq(blob_put["statusCode"], 201, "azure-blob PUT status")
    ctx.assert_eq(
        blob_put["headers"]["x-ms-content-crc64"],
        wire.azure_crc64_b64(b"hello-gcp-bridge"),
        "azure-blob PUT x-ms-content-crc64",
    )
    ctx.assert_eq(blob_put["headers"]["x-ms-content-crc64"], "z+QzxxH3fnY=", "azure-blob PUT crc64 literal")

    blob_get = probes["azure-blob.GET.206.2026-10-06"]
    ctx.assert_eq(blob_get["statusCode"], 206, "azure-blob GET status")
    ctx.assert_eq(
        blob_get["headers"]["x-ms-blob-content-md5"],
        wire.md5_b64(b"hello-gcp-bridge"),
        "azure-blob GET md5",
    )
    ctx.assert_eq(blob_get["headers"]["x-ms-blob-content-md5"], "jNFT8+OvEZ6lVVfsE7+3Cg==", "azure-blob GET md5 literal")

    # Azure Queue & Table invariants
    ctx.assert_eq(probes["azure-queue.POST.201.2026-10-06"]["headers"]["content-type"], "application/xml", "azure-queue POST ct")
    for qname in ("azure-queue.PUT.201.2026-10-06", "azure-queue.POST.201.2026-10-06", "azure-queue.DELETE.204.2026-10-06"):
        ctx.assert_eq(probes[qname]["headers"]["x-ms-version"], "2026-10-06", f"{qname} version")
    for tname in ("azure-table.GET.200.2019-02-02", "azure-table.PATCH.204.2019-02-02", "azure-table.POST.201.2019-02-02"):
        ctx.assert_eq(probes[tname]["headers"]["x-ms-version"], "2019-02-02", f"{tname} version")
    for tname in ("azure-table.GET.200.2019-02-02", "azure-table.POST.201.2019-02-02"):
        ctx.assert_eq(
            probes[tname]["headers"]["content-type"],
            "application/json;odata=minimalmetadata;streaming=true;charset=utf-8",
            f"{tname} ct",
        )


# ---------------------------------------------------------------------------
# ST-04: Pure-Python Wire Codecs Known-Answer & Round-Trip Verification
# ---------------------------------------------------------------------------

def _st_wire_codecs(ctx: TestContext) -> None:
    # 1. Checksums
    ctx.assert_eq(wire.crc32_ieee_table(b"hello-s3-bridge"), wire.crc32_ieee(b"hello-s3-bridge"), "crc32 table vs zlib")
    ctx.assert_eq(wire.crc32_ieee_decimal(b"hello-s3-bridge"), "641244827", "crc32 decimal")
    ctx.assert_eq(wire.crc32_ieee_decimal(b'{"Table":{}}'), "1173196994", "crc32 ddb sample")
    ctx.assert_eq(wire.s3_crc32_b64(b"hello-s3-bridge"), "Jjiemw==", "s3 crc32 b64")
    ctx.assert_eq(wire.crc32c(b"123456789"), 0xE3069283, "crc32c standard check")
    ctx.assert_eq(wire.s3_crc32c_b64(b"123456789"), "4waSgw==", "s3 crc32c b64")
    ctx.assert_eq(wire.crc64_nvme(b"123456789"), 0xAE8B14860A799888, "crc64_nvme check")
    ctx.assert_eq(wire.s3_crc64nvme_b64(b"123456789"), "rosUhgp5mIg=", "s3 crc64nvme b64")
    ctx.assert_eq(wire.s3_crc64nvme_b64(b"hello-gcp-bridge"), "dn73Eccz5M8=", "s3 crc64nvme BE")
    ctx.assert_eq(wire.azure_crc64_b64(b"hello-gcp-bridge"), "z+QzxxH3fnY=", "azure crc64 LE")
    ctx.assert_eq(wire.md5_b64(b"hello-gcp-bridge"), "jNFT8+OvEZ6lVVfsE7+3Cg==", "md5 b64")
    ctx.assert_true(len(wire.sha1_b64(b"abc")) > 0 and len(wire.sha256_b64(b"abc")) > 0, "sha1/sha256 b64")

    # 2. Official AWS SigV4 S3 GetObject known-answer vector
    _, sig, k_sign, scope = wire.sigv4_sign_headers(
        method="GET",
        path="/test.txt",
        query="",
        headers={
            "Host": "examplebucket.s3.amazonaws.com",
            "Range": "bytes=0-9",
        },
        payload_hash=wire.EMPTY_SHA256,
        access_key="AKIAIOSFODNN7EXAMPLE",
        secret_key="wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
        region="us-east-1",
        service="s3",
        amz_date="20130524T000000Z",
    )
    ctx.assert_eq(
        sig,
        "f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41",
        "Official AWS SigV4 vector",
    )
    # 2b. SigV4 duplicate case-insensitive header merging ([MED-1])
    dup_hdrs, dup_sig, _, _ = wire.sigv4_sign_headers(
        method="GET",
        path="/",
        query="",
        headers={"Host": "example.amazonaws.com", "X-Custom": "alpha", "x-custom": "beta"},
        payload_hash=wire.EMPTY_SHA256,
        access_key="AKIDEXAMPLE",
        secret_key="wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY",
        region="us-east-1",
        service="service",
        amz_date="20150830T123600Z",
        include_content_sha256=False,
    )
    ctx.assert_in("SignedHeaders=host;x-amz-date;x-custom", dup_hdrs["Authorization"], "SigV4 deduplicated SignedHeaders")
    ctx.assert_eq(
        dup_sig,
        "c1ea4e867c92127829e6d8c041c32c19f2f9a73841f4087f66da7de1b87e72c7",
        "SigV4 duplicate header merge vector",
    )

    # 3. All 3 aws-chunked modes + tamper rejection
    sample = b"chunked-streaming-payload-" * 400
    trailers = {"x-amz-checksum-crc32c": wire.s3_crc32c_b64(sample)}
    for mode in (
        wire.AWS_CHUNKED_SIGNED_PAYLOAD,
        wire.AWS_CHUNKED_SIGNED_TRAILER,
        wire.AWS_CHUNKED_UNSIGNED_TRAILER,
    ):
        framed = wire.encode_aws_chunked(
            sample,
            chunk_size=1024,
            mode=mode,
            seed_sig=sig,
            k_sign=k_sign,
            amz_date="20130524T000000Z",
            scope=scope,
            trailers=trailers if mode != wire.AWS_CHUNKED_SIGNED_PAYLOAD else None,
        )
        decoded, dec_trailers = wire.decode_aws_chunked(
            framed,
            mode=mode,
            seed_sig=sig,
            k_sign=k_sign,
            amz_date="20130524T000000Z",
            scope=scope,
        )
        ctx.assert_eq(decoded, sample, f"aws-chunked round-trip ({mode})")
        if mode != wire.AWS_CHUNKED_SIGNED_PAYLOAD:
            ctx.assert_eq(dec_trailers.get("x-amz-checksum-crc32c"), trailers["x-amz-checksum-crc32c"], f"trailer ({mode})")

    # Tamper a signed chunk byte and confirm SignatureDoesNotMatch
    signed_framed = bytearray(
        wire.encode_aws_chunked(
            b"abcdef0123456789",
            chunk_size=8,
            mode=wire.AWS_CHUNKED_SIGNED_TRAILER,
            seed_sig=sig,
            k_sign=k_sign,
            amz_date="20130524T000000Z",
            scope=scope,
            trailers={"x-amz-checksum-crc32": wire.s3_crc32_b64(b"abcdef0123456789")},
        )
    )
    tampered_chunk = bytes(signed_framed).replace(b"abcdef01", b"Xbcdef01", 1)
    caught_chunk = False
    try:
        wire.decode_aws_chunked(
            tampered_chunk,
            mode=wire.AWS_CHUNKED_SIGNED_TRAILER,
            seed_sig=sig,
            k_sign=k_sign,
            amz_date="20130524T000000Z",
            scope=scope,
        )
    except ValueError as exc:
        caught_chunk = "SignatureDoesNotMatch" in str(exc)
    ctx.assert_true(caught_chunk, "aws-chunked failed to detect tampered chunk data")

    tampered_trailer = bytes(signed_framed).replace(
        wire.s3_crc32_b64(b"abcdef0123456789").encode("ascii"),
        b"AAAAAAAA",
        1,
    )
    caught_trailer = False
    try:
        wire.decode_aws_chunked(
            tampered_trailer,
            mode=wire.AWS_CHUNKED_SIGNED_TRAILER,
            seed_sig=sig,
            k_sign=k_sign,
            amz_date="20130524T000000Z",
            scope=scope,
        )
    except ValueError as exc:
        caught_trailer = "SignatureDoesNotMatch" in str(exc)
    ctx.assert_true(caught_trailer, "aws-chunked failed to detect tampered trailer")

    # Non-ASCII UTF-8 x-amz-trailer-signature must raise ValueError (never TypeError)
    non_ascii_tsig = bytes(signed_framed).split(b"x-amz-trailer-signature:", 1)[0] + "x-amz-trailer-signature:café\r\n\r\n".encode("utf-8")
    caught_non_ascii_tsig = False
    try:
        wire.decode_aws_chunked(
            non_ascii_tsig,
            mode=wire.AWS_CHUNKED_SIGNED_TRAILER,
            seed_sig=sig,
            k_sign=k_sign,
            amz_date="20130524T000000Z",
            scope=scope,
        )
    except ValueError as exc:
        caught_non_ascii_tsig = "SignatureDoesNotMatch" in str(exc)
    ctx.assert_true(caught_non_ascii_tsig, "aws-chunked failed to safely reject non-ASCII trailer signature")

    # Stripped trailers + x-amz-trailer-signature in AWS_CHUNKED_SIGNED_TRAILER MUST fail ([HIGH-1])
    zero_marker = b"\r\n0;chunk-signature="
    z_idx = bytes(signed_framed).index(zero_marker)
    z_end = bytes(signed_framed).index(b"\r\n", z_idx + 2)
    stripped_framed = bytes(signed_framed)[: z_end + 2] + b"\r\n"
    caught_stripped = False
    try:
        wire.decode_aws_chunked(
            stripped_framed,
            mode=wire.AWS_CHUNKED_SIGNED_TRAILER,
            seed_sig=sig,
            k_sign=k_sign,
            amz_date="20130524T000000Z",
            scope=scope,
        )
    except ValueError as exc:
        caught_stripped = "SignatureDoesNotMatch" in str(exc)
    ctx.assert_true(caught_stripped, "aws-chunked failed to reject stripped x-amz-trailer-signature")

    # Empty trailers in AWS_CHUNKED_SIGNED_TRAILER still emit & verify x-amz-trailer-signature
    empty_t_framed = wire.encode_aws_chunked(
        b"abc",
        chunk_size=8,
        mode=wire.AWS_CHUNKED_SIGNED_TRAILER,
        seed_sig=sig,
        k_sign=k_sign,
        amz_date="20130524T000000Z",
        scope=scope,
        trailers=None,
    )
    ctx.assert_in(b"x-amz-trailer-signature:", empty_t_framed, "Empty trailers must emit x-amz-trailer-signature")
    ctx.assert_eq(
        wire.decode_aws_chunked(
            empty_t_framed,
            mode=wire.AWS_CHUNKED_SIGNED_TRAILER,
            seed_sig=sig,
            k_sign=k_sign,
            amz_date="20130524T000000Z",
            scope=scope,
        ),
        (b"abc", {}),
        "Empty-trailer signed aws-chunked round-trip",
    )

    # Missing terminating CRLF, trailing garbage, unexpected trailers & negative chunk length ([HIGH-2])
    sp_framed = wire.encode_aws_chunked(
        b"hello",
        chunk_size=8,
        mode=wire.AWS_CHUNKED_SIGNED_PAYLOAD,
        seed_sig=sig,
        k_sign=k_sign,
        amz_date="20130524T000000Z",
        scope=scope,
    )
    for bad_label, bad_bytes, bad_mode in (
        ("missing terminating CRLF", sp_framed[:-2], wire.AWS_CHUNKED_SIGNED_PAYLOAD),
        ("trailing garbage", sp_framed + b"EXTRA_GARBAGE", wire.AWS_CHUNKED_SIGNED_PAYLOAD),
        ("unexpected trailer in SIGNED_PAYLOAD", sp_framed[:-2] + b"x-foo:bar\r\n\r\n", wire.AWS_CHUNKED_SIGNED_PAYLOAD),
        ("negative chunk length", b"-1\r\n0\r\n\r\n", wire.AWS_CHUNKED_UNSIGNED_TRAILER),
        (
            "duplicate chunk-signature extension on data chunk",
            sp_framed.replace(b";chunk-signature=", b";chunk-signature=" + b"0" * 64 + b";chunk-signature=", 1),
            wire.AWS_CHUNKED_SIGNED_PAYLOAD,
        ),
        (
            "duplicate chunk-signature extension on zero chunk",
            sp_framed.replace(b"\r\n0;chunk-signature=", b"\r\n0;chunk-signature=" + b"0" * 64 + b";chunk-signature=", 1),
            wire.AWS_CHUNKED_SIGNED_PAYLOAD,
        ),
    ):
        caught = False
        try:
            wire.decode_aws_chunked(
                bad_bytes,
                mode=bad_mode,
                seed_sig=sig,
                k_sign=k_sign,
                amz_date="20130524T000000Z",
                scope=scope,
            )
        except ValueError:
            caught = True
        ctx.assert_true(caught, f"aws-chunked failed to reject {bad_label}")

    # 3b. Azure User-Delegation SAS 24-line GA (2024-11-04) & 28-line SDK (2026-04-06) vectors
    udk_common: dict[str, Any] = {
        "account_name": "e2e",
        "container_name": "testcontainer",
        "blob_name": "missing.txt",
        "permissions": "r",
        "start": "2026-01-01T00:00:00Z",
        "expiry": "2026-01-01T01:00:00Z",
        "skoid": "11111111-2222-3333-4444-555555555555",
        "sktid": "66666666-7777-8888-9999-aaaaaaaaaaaa",
        "skt": "2026-01-01T00:00:00Z",
        "ske": "2026-01-02T00:00:00Z",
        "sks": "b",
        "delegation_key_b64": "dGVzdC11c2VyLWRlbGVnYXRpb24ta2V5LTMyLWJ5dGVz",
        "spr": "https,http",
    }
    qs_24, sig_24, sts_24 = wire.azure_user_delegation_sas_sign(**udk_common, sv="2024-11-04", skv="2024-11-04")
    ctx.assert_eq(len(sts_24.split("\n")), 24, "Azure UDK SAS 2024-11-04 line count")
    ctx.assert_eq(sig_24, "6ihqMUcNb4lWyG/Baz6eH5cf7X2epbjL+TRKu3cLYo0=", "Azure UDK SAS 2024-11-04 known-answer sig")
    ctx.assert_in("spr=https%2Chttp", qs_24, "Azure UDK SAS query includes spr")
    ctx.assert_true(
        wire.azure_user_delegation_sas_verify(
            account_name="e2e",
            container_name="testcontainer",
            blob_name="missing.txt",
            query_string=qs_24,
            delegation_key_b64=udk_common["delegation_key_b64"],
        ),
        "Azure UDK SAS 2024-11-04 verify",
    )
    qs_28, sig_28, sts_28 = wire.azure_user_delegation_sas_sign(**udk_common, sv="2026-04-06", skv="2026-04-06")
    ctx.assert_eq(len(sts_28.split("\n")), 28, "Azure UDK SAS 2026-04-06 line count")
    ctx.assert_eq(sig_28, "sHfoB3huEuVpgthM/Z9MgrNcvRbyMPfw9HVFd8zzqLY=", "Azure UDK SAS 2026-04-06 known-answer sig")
    ctx.assert_true(
        wire.azure_user_delegation_sas_verify(
            account_name="e2e",
            container_name="testcontainer",
            blob_name="missing.txt",
            query_string=qs_28,
            delegation_key_b64=udk_common["delegation_key_b64"],
        ),
        "Azure UDK SAS 2026-04-06 verify",
    )
    def _drop_qs_keys(qs: str, *drop_keys: str) -> str:
        drop_set = set(drop_keys)
        kept = [(k, v) for k, v in urllib.parse.parse_qsl(qs, keep_blank_values=True) if k not in drop_set]
        return urllib.parse.urlencode(kept, quote_via=urllib.parse.quote)

    def _blank_qs_key(qs: str, target_key: str) -> str:
        pairs = [
            (k, "" if k == target_key else v)
            for k, v in urllib.parse.parse_qsl(qs, keep_blank_values=True)
        ]
        return urllib.parse.urlencode(pairs, quote_via=urllib.parse.quote)

    udk_cont = dict(udk_common)
    udk_cont["blob_name"] = None
    qs_cont, _, _ = wire.azure_user_delegation_sas_sign(**udk_cont, sv="2024-11-04", skv="2024-11-04")
    ctx.assert_true(
        wire.azure_user_delegation_sas_verify(
            account_name="e2e",
            container_name="testcontainer",
            blob_name=None,
            query_string=qs_cont,
            delegation_key_b64=udk_common["delegation_key_b64"],
        ),
        "Azure UDK container SAS 2024-11-04 verify on container",
    )
    ctx.assert_true(
        wire.azure_user_delegation_sas_verify(
            account_name="e2e",
            container_name="testcontainer",
            blob_name="missing.txt",
            query_string=qs_cont,
            delegation_key_b64=udk_common["delegation_key_b64"],
        ),
        "Azure UDK container SAS (sr=c) must verify for any blob in same container",
    )
    ctx.assert_false(
        wire.azure_user_delegation_sas_verify(
            account_name="e2e",
            container_name="othercontainer",
            blob_name="missing.txt",
            query_string=qs_cont,
            delegation_key_b64=udk_common["delegation_key_b64"],
        ),
        "Azure UDK container SAS (sr=c) must fail against different container",
    )

    udk_dir = dict(udk_common)
    udk_dir["blob_name"] = "subdir"
    qs_dir, _, _ = wire.azure_user_delegation_sas_sign(**udk_dir, sv="2024-11-04", skv="2024-11-04", sr="d")
    ctx.assert_true(
        wire.azure_user_delegation_sas_verify(
            account_name="e2e",
            container_name="testcontainer",
            blob_name="subdir",
            query_string=qs_dir,
            delegation_key_b64=udk_common["delegation_key_b64"],
        ),
        "Azure UDK directory SAS (sr=d) verify on directory path",
    )

    sas_reject_cases: list[tuple[str, str | None, str]] = [
        ("stripped spr", "missing.txt", qs_24.replace("&spr=https%2Chttp", "")),
        ("escalated permissions", "missing.txt", qs_24.replace("sp=r&", "sp=rw&")),
        ("stripped sv (2024-11-04)", "missing.txt", _drop_qs_keys(qs_24, "sv")),
        ("stripped sr (2024-11-04)", "missing.txt", _drop_qs_keys(qs_24, "sr")),
        ("stripped both sv and sr", "missing.txt", _drop_qs_keys(qs_24, "sv", "sr")),
        ("stripped sr (2026-04-06)", "missing.txt", _drop_qs_keys(qs_28, "sr")),
        ("container SAS stripped sr", None, _drop_qs_keys(qs_cont, "sr")),
        ("duplicate sp=r&sp=racwdl pollution", "missing.txt", qs_24 + "&sp=racwdl"),
        ("case-variant duplicate SP=racwdl pollution", "missing.txt", qs_24 + "&SP=racwdl"),
        ("container SAS tampered sr=c -> sr=b", "missing.txt", qs_cont.replace("sr=c", "sr=b")),
        ("blob SAS tampered sr=b -> sr=c", "missing.txt", qs_24.replace("sr=b", "sr=c")),
        ("blob SAS verified as container", None, qs_24),
        ("blob SAS verified against another blob", "other.txt", qs_24),
        ("directory SAS (sr=d) verified against container root", None, qs_dir),
    ]
    for mandatory_key in ("skoid", "sktid", "skt", "ske", "sks", "skv", "sp", "se", "sig", "sv", "sr"):
        sas_reject_cases.append((f"stripped {mandatory_key}", "missing.txt", _drop_qs_keys(qs_24, mandatory_key)))
        sas_reject_cases.append((f"empty {mandatory_key}", "missing.txt", _blank_qs_key(qs_24, mandatory_key)))

    sas_reject_cases.append(("non-ASCII percent-encoded sig", "missing.txt", _drop_qs_keys(qs_24, "sig") + "&sig=%C3%A9"))

    for tampered_label, check_blob, tampered_qs in sas_reject_cases:
        ctx.assert_false(
            wire.azure_user_delegation_sas_verify(
                account_name="e2e",
                container_name="testcontainer",
                blob_name=check_blob,
                query_string=tampered_qs,
                delegation_key_b64=udk_common["delegation_key_b64"],
            ),
            f"Azure UDK SAS verify must reject {tampered_label}",
        )

    # 4. RFC 8949 CBOR
    ctx.assert_eq(wire.cbor_encode(-1000).hex(), "3903e7", "CBOR -1000")
    ctx.assert_eq(wire.cbor_encode(wire.CborTag(1, 1363896240)).hex(), "c11a514b67b0", "CBOR Tag 1")
    ddb_obj = {
        "Item": {
            "pk": {"S": "v1"},
            "bin": {"B": b"\x00\xde\xad\xbe\xef"},
            "flag": True,
            "nil": None,
            "neg": -42,
            "flt": 3.5,
            "ts": wire.CborTag(1, 1700000000),
        }
    }
    dec_ddb = wire.cbor_decode(wire.cbor_encode(ddb_obj))
    ctx.assert_eq(dec_ddb, ddb_obj, "CBOR round-trip")
    ctx.assert_true(isinstance(dec_ddb["Item"]["bin"]["B"], bytes), "CBOR B attribute must stay bytes")
    # Indefinite-length array [1, "hi"]
    ctx.assert_eq(wire.cbor_decode(b"\x9f\x01\x62hi\xff"), [1, "hi"], "CBOR indefinite array")
    # Indefinite-length map {"a": 1}
    ctx.assert_eq(wire.cbor_decode(b"\xbf\x61a\x01\xff"), {"a": 1}, "CBOR indefinite map")
    # Valid definite-chunked indefinite strings & simple value >= 32
    ctx.assert_eq(wire.cbor_decode(b"\x5f\x41\xaa\x41\xbb\xff"), b"\xaa\xbb", "CBOR valid indefinite bstr")
    ctx.assert_eq(wire.cbor_decode(b"\x7f\x61a\x61b\xff"), "ab", "CBOR valid indefinite tstr")
    ctx.assert_eq(wire.cbor_decode(b"\xf8\x20"), 32, "CBOR valid 1-byte simple value 32")
    # RFC 8949 §3.2.3 & §3.3 rejections ([MED-2] + [LOW])
    for bad_label, bad_cbor in (
        ("nested indefinite bstr", b"\x5f\x5f\x41\xaa\xff\xff"),
        ("nested indefinite tstr", b"\x7f\x7f\x61a\xff\xff"),
        ("1-byte simple value 16", b"\xf8\x10"),
        ("1-byte simple value 31", b"\xf8\x1f"),
    ):
        caught = False
        try:
            wire.cbor_decode(bad_cbor)
        except ValueError:
            caught = True
        ctx.assert_true(caught, f"CBOR decoder failed to reject {bad_label}")

    # 5. AWS Binary EventStream + CRC32 tamper rejection
    es_uid = uuid.UUID("01020304-0506-0708-090a-0b0c0d0e0f10")
    es_hdrs = {
        ":message-type": "event",
        ":event-type": "chunk",
        "flag_t": True,
        "flag_f": False,
        "count": 42,
        "raw": b"\x01\x02",
        "ts": wire.EventStreamTimestamp(1700000000123),
        "id": es_uid,
    }
    es_frame = wire.eventstream_encode(es_hdrs, b'{"delta":"hello"}')
    decoded_frames = wire.eventstream_decode(es_frame + es_frame)
    ctx.assert_eq(len(decoded_frames), 2, "EventStream multi-frame count")
    ctx.assert_eq(decoded_frames[0][0], es_hdrs, "EventStream headers round-trip")
    ctx.assert_eq(decoded_frames[0][1], b'{"delta":"hello"}', "EventStream payload round-trip")
    bad_es = bytearray(es_frame)
    bad_es[-5] ^= 0xFF
    es_tamper_caught = False
    try:
        wire.eventstream_decode(bytes(bad_es))
    except ValueError:
        es_tamper_caught = True
    ctx.assert_true(es_tamper_caught, "EventStream failed to reject corrupted message CRC32")
    # Valid-CRC header bleed past hend into payload MUST be rejected ([MED-3])
    bleed_hdrs = b"\x01a\x06\x00\x0aXX"
    bleed_payload = b"SECRET_PAYLOAD_BYTES"
    bleed_total = 12 + len(bleed_hdrs) + len(bleed_payload) + 4
    bleed_prelude = struct.pack(">II", bleed_total, len(bleed_hdrs))
    bleed_pcrc = struct.pack(">I", wire.crc32_ieee(bleed_prelude))
    bleed_body = bleed_prelude + bleed_pcrc + bleed_hdrs + bleed_payload
    bleed_frame = bleed_body + struct.pack(">I", wire.crc32_ieee(bleed_body))
    es_bleed_caught = False
    try:
        wire.eventstream_decode(bleed_frame)
    except ValueError:
        es_bleed_caught = True
    ctx.assert_true(es_bleed_caught, "EventStream failed to reject header bleed past hend")

    # 6. Mixed-endian .NET Guid
    raw_guid = wire.dotnet_guid_encode("01020304-0506-0708-090a-0b0c0d0e0f10")
    ctx.assert_eq(raw_guid.hex(), "0403020106050807090a0b0c0d0e0f10", ".NET Guid mixed-endian bytes")
    ctx.assert_eq(wire.dotnet_guid_decode(raw_guid), "01020304-0506-0708-090a-0b0c0d0e0f10", ".NET Guid decode")

    # 7. SQS MD5OfMessageAttributes & internal-attribute exclusion
    user_attrs = {"env": {"DataType": "String", "StringValue": "ci"}}
    with_internal = {
        "env": {"DataType": "String", "StringValue": "ci"},
        "_bridge_meta": {"DataType": "String", "StringValue": "skip"},
        "ce-actorsubject": {"DataType": "String", "StringValue": "alice@corp.com"},
        "googclient_trace": {"DataType": "String", "StringValue": "123"},
        "x-bridge-hop": {"DataType": "String", "StringValue": "1"},
    }
    ctx.assert_eq(wire.sqs_md5_attributes(user_attrs), "f10dda4726058489b97ca26e2fb9d0e1", "SQS MD5 exact vector")
    ctx.assert_eq(wire.sqs_md5_attributes(with_internal), "f10dda4726058489b97ca26e2fb9d0e1", "SQS internal exclusion")
    ctx.assert_eq(
        wire.sqs_md5_attributes({"ce-actorsubject": {"DataType": "String", "StringValue": "a"}}),
        None,
        "SQS empty after exclusion returns None",
    )

    # 8. EventBridge 256 KiB calculator
    eb_entry = {"Time": 1700000000, "Source": "a" * 10, "DetailType": "b" * 10, "Detail": "c" * 262110}
    ctx.assert_eq(wire.eventbridge_entry_size(eb_entry), 262144, "EventBridge exact 262144 boundary")
    ctx.assert_eq(wire.eventbridge_batch_size([eb_entry, {"Detail": "x"}]), 262145, "EventBridge 262145 overflow")

    # 9. KMS RFC 8785 AAD
    ctx.assert_eq(wire.kms_canonical_aad(None), b"", "KMS empty AAD")
    ctx.assert_eq(wire.kms_canonical_aad({"z": "1", "a": "2"}), b'{"a":"2","z":"1"}', "KMS canonical AAD")

    # 10. Azure OpenAI SSE parser (including standalone CR per WHATWG §9.2.6)
    sse_raw = ': keepalive\n\ndata: {"id":"1","choices":[{"delta":{"content":"hi"}}]}\n\ndata: [DONE]\n\n'
    sse_events, sse_done = wire.parse_sse_stream(sse_raw)
    ctx.assert_eq(len(sse_events), 1, "SSE event count")
    ctx.assert_true(sse_done, "SSE [DONE] sentinel")
    ctx.assert_eq(wire.parse_sse_stream('data: {"a":1}\r\rdata: [DONE]\r\r'), ([{"a": 1}], True), "SSE standalone CR")

    # 11. Azure OData $batch encode + decode (including extra parameters before boundary=)
    ct, batch_body = wire.odata_batch_encode(
        [{"method": "POST", "url": "http://127.0.0.1:8082/t", "body": {"PartitionKey": "p", "RowKey": "r"}}]
    )
    ctx.assert_in("multipart/mixed; boundary=", ct, "OData batch Content-Type")
    ctx.assert_in(b"Content-Type: application/http", batch_body, "OData batch inner part")
    mock_resp = (
        b"--batchresp\r\n"
        b"Content-Type: multipart/mixed; charset=utf-8; boundary=csresp\r\n\r\n"
        b"--csresp\r\n"
        b"Content-Type: application/http\r\n\r\n"
        b"HTTP/1.1 201 Created\r\nETag: W/\"1\"\r\n\r\n{\"PartitionKey\":\"p\"}\r\n"
        b"--csresp--\r\n"
        b"--batchresp--\r\n"
    )
    decoded_batch = wire.odata_batch_decode("multipart/mixed; boundary=batchresp", mock_resp)
    ctx.assert_eq(len(decoded_batch), 1, "OData batch decode count")
    ctx.assert_eq(decoded_batch[0]["status"], 201, "OData batch inner status")

    # 12. AMQP 1.0 + RFC 6455 AMQPWSB10 + Trace helpers
    ctx.assert_eq(wire.amqp_protocol_header(False), b"AMQP\x00\x01\x00\x00", "AMQP core header")
    ctx.assert_eq(wire.amqp_protocol_header(True), b"AMQP\x03\x01\x00\x00", "AMQP SASL header")
    frame = wire.amqp_encode_frame(0x10, ["container-e2e", "localhost", 65536], channel=0)
    dec_frame = wire.amqp_decode_frame(frame)
    ctx.assert_eq(dec_frame["descriptor"], 0x10, "AMQP open descriptor")
    ctx.assert_eq(dec_frame["fields"][0], "container-e2e", "AMQP open container-id")

    # AMQP negative int round-trip, attach, TRANSFER + message sections, array8, uuid & bounds checks ([MED-4] + OASIS)
    neg_vals = [-1, -128, -50000, -(1 << 40)]
    neg_dec = wire.amqp_decode_frame(wire.amqp_encode_frame(0x10, neg_vals, channel=0))
    ctx.assert_eq(neg_dec["fields"], neg_vals, "AMQP negative ints round-trip")

    att_frame = wire.amqp_encode_frame(
        0x12,
        ["rx-1", 0, True, ("ubyte", 0), ("ubyte", 1), ("described", 0x28, ["orders"]), ("described", 0x29, [])],
        channel=0,
    )
    att_dec = wire.amqp_decode_frame(att_frame)
    ctx.assert_eq(att_dec["descriptor"], 0x12, "AMQP attach descriptor")
    ctx.assert_eq(att_dec["fields"][3], 0, "AMQP attach snd-settle-mode ubyte")
    ctx.assert_eq(att_dec["fields"][4], 1, "AMQP attach rcv-settle-mode ubyte")
    ctx.assert_eq(att_dec["fields"][5], ("described", 0x28, ["orders"]), "AMQP attach source")
    ctx.assert_eq(att_dec["fields"][6], ("described", 0x29, []), "AMQP attach target")

    tag_bytes = wire.dotnet_guid_encode("12345678-9abc-def0-1234-56789abcdef0")
    ann_sec = wire._amqp_encode_value(("described", 0x72, {("symbol", "x-opt-sequence-number"): ("long", 42)}))
    xfer_frame = wire.amqp_encode_frame(0x14, [0, 0, tag_bytes, 0, False], channel=0, payload=ann_sec)
    xfer_dec = wire.amqp_decode_frame(xfer_frame)
    ctx.assert_eq(xfer_dec["fields"][2], tag_bytes, "AMQP TRANSFER 16-byte .NET Guid delivery-tag")
    sections = wire.amqp_decode_message_sections(xfer_dec["payload"])
    ctx.assert_eq(sections[0x72]["x-opt-sequence-number"], 42, "AMQP TRANSFER message-annotations seq")

    # AMQP array8 of symbols (offered-capabilities) & uuid (0x98)
    cap_sym = b"\x04cap1\x04cap2"
    arr8_buf = bytes([0xE0, 1 + 1 + len(cap_sym), 2, 0xA3]) + cap_sym
    ctx.assert_eq(wire._amqp_decode_value(arr8_buf, 0), (["cap1", "cap2"], len(arr8_buf)), "AMQP array8 symbols")
    uuid_raw = bytes(range(16))
    ctx.assert_eq(wire._amqp_decode_value(b"\x98" + uuid_raw, 0), (uuid_raw, 17), "AMQP uuid 0x98")

    # AMQP array8/array32 empty valid arrays & bounds checks
    ctx.assert_eq(wire._amqp_decode_value(b"\xe0\x02\x00\x40", 0), ([], 4), "AMQP valid empty array8")
    empty_arr32 = b"\xf0" + struct.pack(">II", 5, 0) + b"\x40"
    ctx.assert_eq(wire._amqp_decode_value(empty_arr32, 0), ([], 10), "AMQP valid empty array32")
    ctx.assert_eq(wire._amqp_decode_value(wire._amqp_encode_value(("ubyte", 255)), 0), (255, 2), "AMQP ubyte max")
    ctx.assert_eq(wire._amqp_decode_value(wire._amqp_encode_value(("ushort", 65535)), 0), (65535, 3), "AMQP ushort max")

    # Truncated/malformed AMQP frames, out-of-range encoders, array8/32 & message section checks MUST raise ValueError
    bad_vbin_body = b"\x00\x53\x10\xc0\x06\x01\xa0\x10abc"
    bad_vbin_frame = struct.pack(">IBBH", 8 + len(bad_vbin_body), 2, 0, 0) + bad_vbin_body
    amp_arr32 = b"\xf0" + struct.pack(">II", 5, 200_000) + b"\x40"
    for bad_label, fn in (
        ("truncated vbin8 frame", lambda: wire.amqp_decode_frame(bad_vbin_frame)),
        ("invalid doff<2 frame", lambda: wire.amqp_decode_frame(struct.pack(">IBBH", 8, 1, 0, 0))),
        ("truncated uint32", lambda: wire._amqp_decode_value(b"\x70\x00\x01", 0)),
        ("truncated str8", lambda: wire._amqp_decode_value(b"\xa1\x05hi", 0)),
        ("odd map8 count", lambda: wire._amqp_decode_value(b"\xc1\x02\x01\x40", 0)),
        ("ubyte -1", lambda: wire._amqp_encode_value(("ubyte", -1))),
        ("ubyte 256", lambda: wire._amqp_encode_value(("ubyte", 256))),
        ("ubyte float 1.9", lambda: wire._amqp_encode_value(("ubyte", 1.9))),
        ("ubyte str 42", lambda: wire._amqp_encode_value(("ubyte", "42"))),
        ("long float 1.5", lambda: wire._amqp_encode_value(("long", 1.5))),
        ("ushort -1", lambda: wire._amqp_encode_value(("ushort", -1))),
        ("ushort 65536", lambda: wire._amqp_encode_value(("ushort", 65536))),
        ("uint -1", lambda: wire._amqp_encode_value(("uint", -1))),
        ("ulong 1<<64", lambda: wire._amqp_encode_value(("ulong", 1 << 64))),
        ("frame descriptor -1", lambda: wire.amqp_encode_frame(-1, [])),
        ("frame descriptor 0x110", lambda: wire.amqp_encode_frame(0x110, [])),
        ("unhashable map8 list key", lambda: wire._amqp_decode_value(b"\xc1\x03\x02\x45\x40", 0)),
        ("unhashable map32 list key", lambda: wire._amqp_decode_value(b"\xd1" + struct.pack(">II", 6, 2) + b"\x45\x40", 0)),
        ("array8 count==0 missing constructor", lambda: wire._amqp_decode_value(b"\xe0\x01\x00", 0)),
        ("array8 count==0 trailing garbage", lambda: wire._amqp_decode_value(b"\xe0\x05\x00\xde\xad\xbe\xef", 0)),
        ("array8 count==0 valid ctor + trailing garbage", lambda: wire._amqp_decode_value(b"\xe0\x05\x00\x40\xad\xbe\xef", 0)),
        ("array32 zero-width amplification count=200000", lambda: wire._amqp_decode_value(amp_arr32, 0)),
        ("bare non-described message section", lambda: wire.amqp_decode_message_sections(b"\xa1\x05hello")),
    ):
        caught = False
        try:
            fn()
        except ValueError:
            caught = True
        ctx.assert_true(caught, f"AMQP codec failed to raise ValueError on {bad_label}")

    # 13. TargetConfig, _ensure_http_scheme, _parse_host_port, IPv6 & RFC 9110 Host header checks
    tc_http_only = TargetConfig(env={}, overrides={"azure-servicebus-queues": "http://127.0.0.1:18084"})
    ctx.assert_eq(
        tc_http_only.endpoint("azure-servicebus-queues"),
        "http://127.0.0.1:18084",
        "TargetConfig.endpoint honors HTTP override",
    )
    ctx.assert_eq(
        tc_http_only.tcp_addr("azure-servicebus-queues"),
        ("127.0.0.1", 5672),
        "TargetConfig.tcp_addr ignores http:// override and uses canonical AMQP port",
    )
    tc_http_with_env = TargetConfig(
        env={"AZURE_SERVICEBUS_AMQP_ADDR": "10.0.0.9:15672"},
        overrides={"azure-servicebus-queues": "http://127.0.0.1:18084"},
    )
    ctx.assert_eq(
        tc_http_with_env.tcp_addr("azure-servicebus-queues"),
        ("10.0.0.9", 15672),
        "TargetConfig.tcp_addr ignores http:// override and honors AZURE_SERVICEBUS_AMQP_ADDR",
    )
    tc_amqp_override = TargetConfig(env={}, overrides={"azure-servicebus-queues": "amqp://127.0.0.1:25672"})
    ctx.assert_eq(
        tc_amqp_override.tcp_addr("azure-servicebus-queues"),
        ("127.0.0.1", 25672),
        "TargetConfig.tcp_addr honors explicit amqp:// override",
    )
    ctx.assert_eq(
        tc_amqp_override.endpoint("azure-servicebus-queues"),
        "http://127.0.0.1:8084",
        "TargetConfig.endpoint ignores amqp:// override",
    )
    tc_explicit_tcp = TargetConfig(
        env={},
        overrides={"azure-servicebus-queues": "http://127.0.0.1:18084"},
        tcp_overrides={"azure-servicebus-queues": "127.0.0.1:35672"},
    )
    ctx.assert_eq(
        tc_explicit_tcp.tcp_addr("azure-servicebus-queues"),
        ("127.0.0.1", 35672),
        "TargetConfig.tcp_addr honors tcp_overrides",
    )
    tc_ws_tcp_override = TargetConfig(
        env={"AZURE_SERVICEBUS_AMQP_ADDR": "127.0.0.1:15672"},
        tcp_overrides={"azure-servicebus-queues": "   "},
    )
    ctx.assert_eq(
        tc_ws_tcp_override.tcp_addr("azure-servicebus-queues"),
        ("127.0.0.1", 15672),
        "TargetConfig.tcp_addr whitespace-only tcp_overrides falls through cleanly",
    )

    # Case-insensitive HTTP/HTTPS scheme normalization ([MED-1])
    ctx.assert_eq(_ensure_http_scheme("HTTP://127.0.0.1:18084/"), "http://127.0.0.1:18084", "uppercase HTTP://")
    ctx.assert_eq(_ensure_http_scheme("HTTPS://127.0.0.1:18443/"), "https://127.0.0.1:18443", "uppercase HTTPS://")
    tc_upper_env = TargetConfig(env={"AWS_ENDPOINT_URL_DYNAMODB": "HTTP://127.0.0.1:18081/"})
    ctx.assert_eq(tc_upper_env.endpoint("aws-dynamodb"), "http://127.0.0.1:18081", "TargetConfig uppercase env URL")
    tc_upper_ov = TargetConfig(env={}, overrides={"aws-dynamodb": "HTTPS://127.0.0.1:18443/"})
    ctx.assert_eq(tc_upper_ov.endpoint("aws-dynamodb"), "https://127.0.0.1:18443", "TargetConfig uppercase override URL")

    # Hardened _parse_host_port ([MED-2])
    ctx.assert_eq(_parse_host_port("[::1]:5672"), ("::1", 5672), "_parse_host_port bracketed IPv6")
    ctx.assert_eq(_parse_host_port("AMQPS://[::1]:5671"), ("::1", 5671), "_parse_host_port uppercase AMQPS IPv6")
    for bad_addr in (
        "::1",
        "2001:db8::1",
        ":5672",
        "[]:5672",
        "[::1]",
        "127.0.0.1:0",
        "127.0.0.1:-1",
        "127.0.0.1:+80",
        "127.0.0.1:99999",
        "amqp://127.0.0.1:0",
        "amqp://127.0.0.1:+80",
        "amqp://127.0.0.1:99999",
        "127.0.0.1:5672/path",
        "127.0.0.1: 5672",
    ):
        caught = False
        try:
            _parse_host_port(bad_addr)
        except ValueError:
            caught = True
        ctx.assert_true(caught, f"_parse_host_port failed to reject {bad_addr!r}")

    # IPv6 E2E_TARGET_HOST & RFC 9110 bracketed Host header ([MED-3])
    for raw_ipv6_env in ("::1", "[::1]"):
        tc_v6 = TargetConfig(env={"E2E_TARGET_HOST": raw_ipv6_env})
        ctx.assert_eq(
            tc_v6.endpoint("aws-dynamodb"),
            "http://[::1]:8081",
            f"TargetConfig.endpoint IPv6 ({raw_ipv6_env})",
        )
        ctx.assert_eq(
            tc_v6.tcp_addr("azure-servicebus-queues"),
            ("::1", 5672),
            f"TargetConfig.tcp_addr IPv6 ({raw_ipv6_env})",
        )
    ctx.assert_eq(_format_host_header("::1", 8081), "[::1]:8081", "RFC 9110 Host header bare IPv6")
    ctx.assert_eq(_format_host_header("[::1]", 8081), "[::1]:8081", "RFC 9110 Host header bracketed IPv6")
    ctx.assert_eq(_format_host_header("127.0.0.1", 8081), "127.0.0.1:8081", "RFC 9110 Host header IPv4")

    ctx.assert_eq(
        wire.ws_accept_key("dGhlIHNhbXBsZSBub25jZQ=="),
        "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=",
        "RFC 6455 Sec-WebSocket-Accept vector",
    )
    ctx.assert_eq(
        wire.xray_to_w3c_trace_id("Root=1-6747a1b2-abcdef0123456789abcdef01;Parent=53995c3f42cd8ad8"),
        "6747a1b2abcdef0123456789abcdef01",
        "X-Ray -> W3C trace ID",
    )
    ctx.assert_eq(
        wire.diagnostic_id_to_w3c_trace_id("|a1b2c3d4e5f60718293a4b5c6d7e8f90.12345678."),
        "a1b2c3d4e5f60718293a4b5c6d7e8f90",
        "Azure Diagnostic-Id -> W3C trace ID",
    )


# ---------------------------------------------------------------------------
# ST-05: Ephemeral Loopback HTTP + WebSocket Contract Server (PASS + FAIL)
# ---------------------------------------------------------------------------

def _st_loopback_contract(ctx: TestContext) -> None:
    faults: dict[str, bool] = {
        "bad_status": False,
        "bad_crc32": False,
        "bad_x_ms_version": False,
        "bad_error_body": False,
        "bad_ws_proto": False,
    }

    class _ContractHandler(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: Any) -> None:
            return

        def _send(self, status: int, headers: dict[str, str], body: bytes) -> None:
            self.send_response(status)
            for k, v in headers.items():
                safe_k = k.replace("\r", "").replace("\n", "")
                safe_v = v.replace("\r", "").replace("\n", "")
                self.send_header(safe_k, safe_v)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if body:
                self.wfile.write(body)

        def do_GET(self) -> None:
            if self.path == "/healthz/ready":
                status = 503 if faults["bad_status"] else 200
                self._send(status, {"Content-Type": "application/json"}, b'{"status":"ok"}')
                return
            if self.path == "/metrics":
                lines = "\n".join(f"{m} 1" for m in MANDATORY_PROMETHEUS_METRICS) + "\n"
                self._send(200, {"Content-Type": "text/plain; version=0.0.4"}, lines.encode("utf-8"))
                return
            if self.path == "/$servicebus/websocket":
                host_hdr_count = len(self.headers.get_all("Host") or [])
                ws_key = self.headers.get("Sec-WebSocket-Key", "")
                accept = wire.ws_accept_key(ws_key)
                proto = "WRONG-PROTO" if faults["bad_ws_proto"] else wire.AMQP_WS_SUBPROTOCOL
                resp = (
                    "HTTP/1.1 101 Switching Protocols\r\n"
                    "Upgrade: websocket\r\n"
                    "Connection: Upgrade\r\n"
                    f"Sec-WebSocket-Accept: {accept}\r\n"
                    f"Sec-WebSocket-Protocol: {proto}\r\n"
                    f"X-Observed-Host-Count: {host_hdr_count}\r\n\r\n"
                ).encode("ascii")
                self.connection.sendall(resp)
                if not faults["bad_ws_proto"]:
                    try:
                        _op, data = wire.ws_decode_frame(self.connection)
                        if data == wire.AMQP_PROTO_HEADER:
                            self.connection.sendall(wire.ws_encode_frame(wire.AMQP_PROTO_HEADER, opcode=0x02, masked=False))
                    except (OSError, ValueError):
                        return
                return
            if self.path == "/$servicebus/websocket-coalesced":
                ws_key = self.headers.get("Sec-WebSocket-Key", "")
                accept = wire.ws_accept_key(ws_key)
                resp = (
                    "HTTP/1.1 101 Switching Protocols\r\n"
                    "Upgrade: websocket\r\n"
                    "Connection: Upgrade\r\n"
                    f"Sec-WebSocket-Accept: {accept}\r\n"
                    f"Sec-WebSocket-Protocol: {wire.AMQP_WS_SUBPROTOCOL}\r\n\r\n"
                ).encode("ascii")
                # Coalesce 101 upgrade headers + first WS frame in a single TCP sendall ([HIGH-3])
                self.connection.sendall(resp + wire.ws_encode_frame(wire.AMQP_PROTO_HEADER, opcode=0x02, masked=False))
                return
            self._send(404, {"Content-Type": "text/plain"}, b"not found")

        def do_PUT(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            body = self.rfile.read(length) if length else b""
            req_ver = self.headers.get("x-ms-version", "2026-10-06")
            echo_ver = "1999-01-01" if faults["bad_x_ms_version"] else req_ver
            self._send(
                201,
                {
                    "x-ms-version": echo_ver,
                    "x-ms-request-id": "req-selftest-1",
                    "x-ms-client-request-id": self.headers.get("x-ms-client-request-id", "cid-1"),
                    "x-ms-content-crc64": wire.azure_crc64_b64(body),
                    "ETag": '"0x1"',
                },
                b"",
            )

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            _ = self.rfile.read(length) if length else b""
            target = self.headers.get("X-Amz-Target", "")
            if target == "DynamoDB_20120810.PutItem":
                err_body = (
                    b'{"__type":"WrongError","message":"bad"}'
                    if faults["bad_error_body"]
                    else b'{"__type":"com.amazonaws.dynamodb.v20120810#ConditionalCheckFailedException","message":"cond failed"}'
                )
                self._send(
                    400,
                    {
                        "Content-Type": "application/x-amz-json-1.0",
                        "x-amzn-requestid": "req-ddb-err",
                        "x-amz-crc32": wire.crc32_ieee_decimal(err_body),
                    },
                    err_body,
                )
                return
            payload = b'{"TableNames":["Orders"]}'
            crc = "0" if faults["bad_crc32"] else wire.crc32_ieee_decimal(payload)
            self._send(
                200,
                {
                    "Content-Type": "application/x-amz-json-1.0",
                    "x-amzn-requestid": "req-ddb-ok",
                    "x-amz-crc32": crc,
                },
                payload,
            )

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _ContractHandler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    # Reserve and close a port for deterministic connection-refused negative test
    closed_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    closed_sock.bind(("127.0.0.1", 0))
    closed_port = closed_sock.getsockname()[1]
    closed_sock.close()

    try:
        base_url = f"http://127.0.0.1:{port}"
        local_ctx = TestContext(
            repo_root=ctx.repo_root,
            targets=TargetConfig(overrides={"aws-dynamodb": base_url, "azure-blob-storage": base_url, "azure-servicebus-queues": base_url}),
            timeout=5.0,
        )

        def tc_health(c: TestContext) -> None:
            r = c.http_request("GET", c.url("aws-dynamodb", "/healthz/ready"))
            c.assert_status(r, 200)
            c.assert_eq(r.json().get("status"), "ok")

        def tc_metrics(c: TestContext) -> None:
            r = c.http_request("GET", c.url("aws-dynamodb", "/metrics"))
            c.assert_status(r, 200)
            txt = r.text()
            for metric in MANDATORY_PROMETHEUS_METRICS:
                c.assert_in(metric, txt, label="missing prometheus metric")

        def tc_ddb_json(c: TestContext) -> None:
            r = c.http_request(
                "POST",
                c.url("aws-dynamodb", "/"),
                headers={"Content-Type": "application/x-amz-json-1.0", "X-Amz-Target": "DynamoDB_20120810.ListTables"},
                body=b"{}",
            )
            c.assert_status(r, 200)
            c.assert_ddb_crc32(r)
            c.assert_eq(r.json().get("TableNames"), ["Orders"])

        def tc_ddb_err(c: TestContext) -> None:
            r = c.http_request(
                "POST",
                c.url("aws-dynamodb", "/"),
                headers={"Content-Type": "application/x-amz-json-1.0", "X-Amz-Target": "DynamoDB_20120810.PutItem"},
                body=b"{}",
            )
            c.assert_status(r, 400)
            c.assert_ddb_crc32(r)
            c.assert_in("ConditionalCheckFailedException", r.json().get("__type", ""))

        def tc_azure_put(c: TestContext) -> None:
            r = c.http_request(
                "PUT",
                c.url("azure-blob-storage", "/c/b"),
                headers={"x-ms-version": "2026-10-06", "x-ms-client-request-id": "cid-1"},
                body=b"hello-gcp-bridge",
            )
            c.assert_status(r, 201)
            c.assert_header(r, "x-ms-version", expected="2026-10-06")
            c.assert_header(r, "x-ms-content-crc64", expected="z+QzxxH3fnY=")

        def tc_ws_amqp(c: TestContext) -> None:
            sock, status, hdrs = c.ws_handshake(
                c.url("azure-servicebus-queues", "/$servicebus/websocket"),
                extra_headers={"host": f"127.0.0.1:{port}"},
            )
            try:
                c.assert_eq(status, 101, "WS upgrade status")
                c.assert_eq(hdrs.get("sec-websocket-protocol"), wire.AMQP_WS_SUBPROTOCOL, "WS subprotocol")
                c.assert_eq(hdrs.get("x-observed-host-count"), "1", "Lowercase host override must not emit duplicate Host header")
                sock.sendall(wire.ws_encode_frame(wire.AMQP_PROTO_HEADER, opcode=0x02, masked=True))
                op, data = wire.ws_decode_frame(sock)
                c.assert_eq(op, 0x02, "WS binary opcode")
                c.assert_eq(data, wire.AMQP_PROTO_HEADER, "AMQP protocol header echo")
            finally:
                sock.close()

        def tc_ws_coalesced(c: TestContext) -> None:
            sock, status, hdrs = c.ws_handshake(c.url("azure-servicebus-queues", "/$servicebus/websocket-coalesced"))
            try:
                c.assert_eq(status, 101, "Coalesced WS upgrade status")
                c.assert_eq(hdrs.get("sec-websocket-protocol"), wire.AMQP_WS_SUBPROTOCOL, "Coalesced WS subprotocol")
                op, data = wire.ws_decode_frame(sock)
                c.assert_eq(op, 0x02, "Coalesced WS binary opcode")
                c.assert_eq(data, wire.AMQP_PROTO_HEADER, "Coalesced AMQP protocol header preserved")
            finally:
                sock.close()

        happy_cases = [
            TestCase("ST-LB-1", 1, "ST", "aws-dynamodb", "health", "health", tc_health),
            TestCase("ST-LB-2", 1, "ST", "aws-dynamodb", "metrics", "metrics", tc_metrics),
            TestCase("ST-LB-3", 1, "ST", "aws-dynamodb", "ddb-json", "ddb", tc_ddb_json),
            TestCase("ST-LB-4", 1, "ST", "aws-dynamodb", "ddb-err", "ddb-err", tc_ddb_err),
            TestCase("ST-LB-5", 1, "ST", "azure-blob-storage", "azure-put", "azure", tc_azure_put),
            TestCase("ST-LB-6", 1, "ST", "azure-servicebus-queues", "ws-amqp", "ws", tc_ws_amqp),
            TestCase("ST-LB-7", 1, "ST", "azure-servicebus-queues", "ws-coalesced", "ws-coalesced", tc_ws_coalesced),
        ]
        happy_results = Runner(happy_cases, local_ctx).run(happy_cases)
        for res in happy_results:
            ctx.assert_eq(res.status, "PASS", f"Loopback happy path {res.id} failed: {res.message}")

        # Intentional negative fault injection: EVERY broken contract MUST FAIL!
        fault_matrix = [
            ("bad_status", happy_cases[0]),
            ("bad_crc32", happy_cases[2]),
            ("bad_error_body", happy_cases[3]),
            ("bad_x_ms_version", happy_cases[4]),
            ("bad_ws_proto", happy_cases[5]),
        ]
        for flag, case in fault_matrix:
            faults[flag] = True
            try:
                neg = Runner([case], local_ctx).run([case])[0]
                ctx.assert_eq(
                    neg.status,
                    "FAIL",
                    f"Loopback negative fault {flag!r} was NOT caught (got {neg.status})",
                )
            finally:
                faults[flag] = False

        # Closed port MUST fail cleanly
        closed_ctx = TestContext(
            repo_root=ctx.repo_root,
            targets=TargetConfig(overrides={"aws-dynamodb": f"http://127.0.0.1:{closed_port}"}),
            timeout=1.5,
        )
        closed_res = Runner([happy_cases[0]], closed_ctx).run([happy_cases[0]])[0]
        ctx.assert_eq(closed_res.status, "FAIL", "Closed port probe must FAIL")
        ctx.assert_in("Target unreachable", closed_res.message, "Closed port diagnostic")

        # IPv6 loopback live RFC 9110 bracketed Host header verification (HTTP + WS)
        if socket.has_ipv6:
            seen_v6_hosts: dict[str, str] = {}

            class _IPv6HTTPServer(http.server.ThreadingHTTPServer):
                address_family = socket.AF_INET6

            class _IPv6HostHandler(http.server.BaseHTTPRequestHandler):
                protocol_version = "HTTP/1.1"

                def log_message(self, format: str, *args: Any) -> None:
                    return

                def do_GET(self) -> None:
                    seen_v6_hosts[self.path] = self.headers.get("Host", "")
                    if self.path == "/$servicebus/websocket":
                        accept = wire.ws_accept_key(self.headers.get("Sec-WebSocket-Key", ""))
                        resp = (
                            "HTTP/1.1 101 Switching Protocols\r\n"
                            "Upgrade: websocket\r\n"
                            "Connection: Upgrade\r\n"
                            f"Sec-WebSocket-Accept: {accept}\r\n"
                            f"Sec-WebSocket-Protocol: {wire.AMQP_WS_SUBPROTOCOL}\r\n\r\n"
                        ).encode("ascii")
                        self.connection.sendall(resp)
                        return
                    body = b'{"status":"ok"}'
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)

            v6_server: http.server.ThreadingHTTPServer | None = None
            try:
                v6_server = _IPv6HTTPServer(("::1", 0), _IPv6HostHandler)
            except OSError:
                v6_server = None
            if v6_server is not None:
                v6_port = v6_server.server_address[1]
                v6_thread = threading.Thread(target=v6_server.serve_forever, daemon=True)
                v6_thread.start()
                try:
                    v6_ctx = TestContext(
                        repo_root=ctx.repo_root,
                        targets=TargetConfig(env={"E2E_TARGET_HOST": "::1"}),
                        timeout=5.0,
                    )
                    v6_url = f"http://[::1]:{v6_port}/healthz/ready"
                    v6_resp = v6_ctx.http_request("GET", v6_url)
                    ctx.assert_status(v6_resp, 200)
                    ctx.assert_eq(
                        seen_v6_hosts.get("/healthz/ready"),
                        f"[::1]:{v6_port}",
                        "IPv6 HTTP request must send RFC 9110 bracketed Host header",
                    )
                    v6_ws, v6_ws_status, _ = v6_ctx.ws_handshake(f"http://[::1]:{v6_port}/$servicebus/websocket")
                    v6_ws.close()
                    ctx.assert_eq(v6_ws_status, 101, "IPv6 WS handshake status")
                    ctx.assert_eq(
                        seen_v6_hosts.get("/$servicebus/websocket"),
                        f"[::1]:{v6_port}",
                        "IPv6 WS handshake must send RFC 9110 bracketed Host header",
                    )
                    v6_tcp = v6_ctx.tcp_connect("[::1]", v6_port)
                    v6_tcp.close()
                finally:
                    v6_server.shutdown()
                    v6_server.server_close()

        # HttpResponse.json_dict() unit checks: accepts dict, rejects list/null/primitives/invalid JSON with AssertionError
        ok_resp = HttpResponse(200, {}, [], b'{"k":"v"}', 1.0)
        ctx.assert_eq(ok_resp.json_dict(), {"k": "v"}, "HttpResponse.json_dict() valid dict")
        for bad_label, bad_body in (
            ("list", b"[1, 2, 3]"),
            ("null", b"null"),
            ("string", b'"hello"'),
            ("number", b"42"),
            ("invalid_json", b"{not-json"),
        ):
            bad_resp = HttpResponse(200, {}, [], bad_body, 1.0)
            raised_assert = False
            try:
                bad_resp.json_dict()
            except AssertionError:
                raised_assert = True
            ctx.assert_true(raised_assert, f"HttpResponse.json_dict() must raise AssertionError on {bad_label}")
    finally:
        server.shutdown()
        server.server_close()


# ---------------------------------------------------------------------------
# ST-06: CLI Exit Codes & JSON Report Output Schema
# ---------------------------------------------------------------------------

def _st_cli_and_report(ctx: TestContext) -> None:
    runner_script = str(ctx.repo_path("conformance", "e2e", "run_e2e.py"))

    # 1. --list exits 0 and prints >= 326 tests (full 328-test catalog)
    r_list = ctx.run_cmd([sys.executable, runner_script, "--list", "--list-format", "json"])
    ctx.assert_exit_code(r_list, 0, "--list json")
    listed = json.loads(r_list.stdout)
    ctx.assert_true(len(listed) >= MIN_TOTAL_TESTS, f"Expected >= {MIN_TOTAL_TESTS} listed tests, got {len(listed)}")

    # 2. --list filter checks across waves, tiers, features, and bridges
    r_f08 = ctx.run_cmd([sys.executable, runner_script, "--list", "--feature", "F08", "--list-format", "json"])
    ctx.assert_exit_code(r_f08, 0, "--list F08")
    ctx.assert_true(len(json.loads(r_f08.stdout)) >= 10, "F08 should have >= 10 tests")

    r_t3 = ctx.run_cmd([sys.executable, runner_script, "--list", "--tier", "3", "--list-format", "json"])
    ctx.assert_exit_code(r_t3, 0, "--list tier 3")
    ctx.assert_true(len(json.loads(r_t3.stdout)) >= MIN_TIER3_TOTAL, f"Tier 3 should have >= {MIN_TIER3_TOTAL} tests")

    r_t4 = ctx.run_cmd([sys.executable, runner_script, "--list", "--tier", "4", "--list-format", "json"])
    ctx.assert_exit_code(r_t4, 0, "--list tier 4")
    ctx.assert_true(len(json.loads(r_t4.stdout)) >= MIN_TIER4_TOTAL, f"Tier 4 should have >= {MIN_TIER4_TOTAL} tests")

    r_f28 = ctx.run_cmd([sys.executable, runner_script, "--list", "--feature", "F28", "--list-format", "json"])
    ctx.assert_exit_code(r_f28, 0, "--list F28")
    ctx.assert_true(len(json.loads(r_f28.stdout)) >= 10, "F28 should have >= 10 tests")

    r_genai = ctx.run_cmd([sys.executable, runner_script, "--list", "--bridge", "genai-bedrock-aoai", "--list-format", "json"])
    ctx.assert_exit_code(r_genai, 0, "--list bridge genai-bedrock-aoai")
    ctx.assert_true(len(json.loads(r_genai.stdout)) >= 1, "genai-bedrock-aoai should have >= 1 test")

    # 3. Unknown feature exits 2
    r_bad_feat = ctx.run_cmd([sys.executable, runner_script, "--list", "--feature", "F99"])
    ctx.assert_exit_code(r_bad_feat, 2, "--list unknown feature F99")

    # 4. Invalid --tier exits 2
    r_bad_tier = ctx.run_cmd([sys.executable, runner_script, "--tier", "bogus"])
    ctx.assert_exit_code(r_bad_tier, 2, "--tier bogus")

    # 5. Invalid --timeout (0, nan, inf, -inf) exits 2
    for bad_timeout in ("0", "nan", "inf", "-inf"):
        r_bad_timeout = ctx.run_cmd([sys.executable, runner_script, "--list", "--timeout", bad_timeout])
        ctx.assert_exit_code(r_bad_timeout, 2, f"--timeout {bad_timeout}")

    # 6. Closed-port real --tier run exits 1 and writes valid e2e.report.v1 JSON report
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as closed_sock:
        closed_sock.bind(("127.0.0.1", 0))
        closed_port = closed_sock.getsockname()[1]

    with tempfile.TemporaryDirectory(prefix="e2e-selftest-report-") as tmp:
        fail_report_path = Path(tmp) / "fail-report.json"
        closed_url = f"http://127.0.0.1:{closed_port}"
        r_fail = ctx.run_cmd(
            [
                sys.executable,
                runner_script,
                "--tier",
                "1",
                "--feature",
                "F13",
                "--timeout",
                "1.0",
                "--json-report",
                str(fail_report_path),
            ],
            env={
                "AWS_ENDPOINT_URL_DYNAMODB": closed_url,
                "AWS_ENDPOINT_URL_DYNAMODB_STREAMS": closed_url,
            },
            timeout=max(ctx.timeout, 15.0),
        )
        ctx.assert_exit_code(r_fail, 1, "CLI closed-port F13 run must exit 1")
        fail_parsed = json.loads(fail_report_path.read_text(encoding="utf-8"))
        ctx.assert_eq(fail_parsed["schemaVersion"], "e2e.report.v1", "fail report schemaVersion")
        ctx.assert_eq(fail_parsed["mode"], "e2e", "fail report mode")
        ctx.assert_json_keys(
            fail_parsed,
            ("schemaVersion", "mode", "timestampUtc", "repoRoot", "summary", "results"),
            "fail report top-level",
        )
        ctx.assert_eq(fail_parsed["summary"]["total"], 5, "closed-port F13 T1 total")
        ctx.assert_eq(fail_parsed["summary"]["passed"], 0, "closed-port F13 T1 passed")
        ctx.assert_eq(fail_parsed["summary"]["failed"], 5, "closed-port F13 T1 failed")
        ctx.assert_eq(fail_parsed["summary"]["errored"], 0, "closed-port F13 T1 errored")

        # 7. Direct self-test report writer schema check
        report_path = Path(tmp) / "report.json"
        sample_res = [TestResult("ST-SAMPLE", 1, "F01", "bridgecore", "sample", "PASS", 1.2)]
        Runner([], ctx).write_json_report(report_path, sample_res, mode="self-test")
        parsed = json.loads(report_path.read_text(encoding="utf-8"))
        ctx.assert_eq(parsed["schemaVersion"], "e2e.report.v1", "report schemaVersion")
        ctx.assert_eq(parsed["mode"], "self-test", "report mode")
        ctx.assert_json_keys(parsed, ("schemaVersion", "mode", "timestampUtc", "repoRoot", "summary", "results"))
        ctx.assert_eq(parsed["summary"]["passed"], 1, "report summary.passed")
        ctx.assert_eq(len(parsed["results"]), 1, "report results len")


def run_selftest(ctx: TestContext) -> list[TestResult]:
    """Execute all harness self-test groups and return structured ``TestResult``s."""
    cases = [
        TestCase("ST-01-CATALOG", 1, "SELF", "e2e-harness", "Catalog completeness & schema hygiene (F01-F28, Tiers 1-4)", "Verify >=5 T1 & >=5 T2 per feature F01-F28, T3>=32, T4>=14, all 15 bridges, unique IDs, 12-file AST arity.", _st_catalog),
        TestCase("ST-02-GOLDEN-AWS", 1, "SELF", "e2e-harness", "31 live AWS golden wire vectors parity", "Validate all 31 live AWS probes & S3 CRC32 math.", _st_golden_aws),
        TestCase("ST-03-GOLDEN-AZURE", 1, "SELF", "e2e-harness", "8 live Azure golden wire vectors parity", "Validate all 8 live Azure probes & CRC64/MD5 math.", _st_golden_azure),
        TestCase("ST-04-WIRE-CODECS", 1, "SELF", "e2e-harness", "Pure-Python wire.py codec known-answer & tamper checks", "Verify CRC32/32C/64, SigV4, aws-chunked, Azure UDK SAS, CBOR, EventStream, Guid, SQS MD5, EB, KMS, SSE, OData, AMQP/WS.", _st_wire_codecs),
        TestCase("ST-05-LOOPBACK", 1, "SELF", "e2e-harness", "Loopback HTTP + WebSocket contract dry-run (PASS & FAIL)", "Verify real socket assertions pass on valid wire responses and fail on injected faults.", _st_loopback_contract),
        TestCase("ST-06-CLI-REPORT", 1, "SELF", "e2e-harness", "CLI exit codes (0/1/2) & JSON report schema", "Verify run_e2e.py CLI flag handling, exit codes, and report output.", _st_cli_and_report),
    ]
    return Runner(cases, ctx).run(cases)
