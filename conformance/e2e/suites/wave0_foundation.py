"""Wave 0 Foundation Opaque-Box E2E Tests: Features F01–F12 (120 tests: 60 T1 + 60 T2).

Covers:
  - F01: bridgecore/protocol (10 tests)
  - F02: bridgecore/auth 3-Mode Identity (10 tests)
  - F03: bridgecore/audit 4-Layer Attribution (10 tests)
  - F04: bridgecore/cpguard Control-Plane Guard (10 tests)
  - F05: bridgecore/errmap Wire Error/Retry Mapper (10 tests)
  - F06: bridgecore/telemetry Health, Metrics & Trace Propagation (10 tests)
  - F07: bridgecore/gcpclient, codec, lease, cache (10 tests)
  - F08: 5-Language Stage 2 SDK Workspaces & Core (10 tests)
  - F09: Composable Terraform Base terraform/modules/_shared (10 tests)
  - F10: Layer 1/2 Conformance Harness & mockgcp (10 tests)
  - F11: bridge-compass CLI MVP (10 tests)
  - F12: Manifest Reconciliation & Wave 0 CI Upgrade (10 tests)

Every test strictly exercises public wire/CLI/Terraform/SDK/manifest contracts
with zero internal Go imports and zero dummy/mock passes.
"""

from __future__ import annotations

import base64
import concurrent.futures
import contextlib
import datetime
import json
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.parse
import uuid
import xml.etree.ElementTree as ET
from collections.abc import Iterator
from pathlib import Path
from typing import Any

from .. import wire
from ..framework import (
    CANONICAL_HTTP_TARGETS,
    CmdResult,
    HttpResponse,
    TestCase,
    TestContext,
    _ensure_http_scheme,
)

sys.dont_write_bytecode = True

MANDATORY_METRICS = (
    "gcp_bridge_requests_total",
    "gcp_bridge_translation_duration_seconds",
    "gcp_bridge_backend_duration_seconds",
    "gcp_bridge_unmapped_feature_warnings_total",
    "gcp_bridge_active_leases",
)


# ---------------------------------------------------------------------------
# Shared Helpers (Wire, Process, Terraform, Bridge-Compass)
# ---------------------------------------------------------------------------

def _ddb_table(ctx: TestContext) -> str:
    return ctx.env.get("E2E_DDB_TABLE", "Orders")


def _ddb_rpc(
    ctx: TestContext,
    op: str,
    payload: dict[str, Any],
    *,
    base_url: str | None = None,
    extra_headers: dict[str, str] | None = None,
    target_prefix: str = "DynamoDB_20120810",
) -> HttpResponse:
    url = base_url if base_url is not None else ctx.url("aws-dynamodb", "/")
    hdrs = {
        "Content-Type": "application/x-amz-json-1.0",
        "X-Amz-Target": f"{target_prefix}.{op}",
    }
    if extra_headers:
        hdrs.update(extra_headers)
    return ctx.http_request("POST", url, headers=hdrs, body=json.dumps(payload, separators=(",", ":")))


def _aws_query(
    ctx: TestContext,
    slug: str,
    params: dict[str, str],
    *,
    path: str = "/",
    base_url: str | None = None,
    extra_headers: dict[str, str] | None = None,
) -> HttpResponse:
    body = urllib.parse.urlencode(params)
    hdrs = {"Content-Type": "application/x-www-form-urlencoded"}
    if extra_headers:
        hdrs.update(extra_headers)
    url = f"{base_url.rstrip('/')}{path}" if base_url is not None else ctx.url(slug, path)
    return ctx.http_request("POST", url, headers=hdrs, body=body)


def _xml_text(xml_bytes: bytes, local_tag: str) -> str | None:
    try:
        root = ET.fromstring(xml_bytes)
    except ET.ParseError as exc:
        raise AssertionError(f"Invalid XML body: {exc}; raw={xml_bytes[:300]!r}") from exc
    for elem in root.iter():
        tag = elem.tag.split("}", 1)[-1] if "}" in elem.tag else elem.tag
        if tag == local_tag and elem.text is not None:
            return elem.text.strip()
    return None


def _parse_prom_metric_sum(
    metrics_text: str,
    metric_name: str,
    *,
    default: float | None = None,
) -> float:
    total = 0.0
    found = False
    for line in metrics_text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith(metric_name) and (
            len(line) == len(metric_name) or line[len(metric_name)] in (" ", "{", "\t")
        ):
            parts = line.rsplit(None, 1)
            if len(parts) == 2:
                try:
                    total += float(parts[1])
                    found = True
                except ValueError:
                    pass
    if not found:
        if default is not None:
            return default
        raise AssertionError(f"Prometheus metric {metric_name!r} not found in /metrics output")
    return total


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _resolve_bridge_binary(ctx: TestContext, slug: str, build_dir: Path) -> Path:
    env_key = f"E2E_BIN_{slug.upper().replace('-', '_')}"
    for key in (env_key, "E2E_BRIDGE_BIN"):
        cand = ctx.env.get(key, "").strip()
        if cand:
            p = Path(cand)
            if not p.is_file():
                ctx.fail(f"{key} points to missing binary: {cand!r}")
            return p
    local_bin = ctx.repo_path("bin", slug)
    if local_bin.is_file():
        return local_bin
    ctx.require_file("bridges", "go.mod")
    cmd_dir = ctx.repo_path("bridges", "cmd", slug)
    if not cmd_dir.is_dir():
        ctx.fail(
            f"Bridge binary for {slug!r} not found ({local_bin}) and source dir missing ({cmd_dir})"
        )
    out_bin = build_dir / slug
    res = ctx.run_cmd(
        ["go", "build", "-o", str(out_bin), f"./cmd/{slug}"],
        cwd=ctx.repo_path("bridges"),
        timeout=max(ctx.timeout, 60.0),
    )
    ctx.assert_exit_code(res, 0, f"go build {slug}")
    ctx.assert_true(out_bin.is_file(), f"go build did not produce binary at {out_bin}")
    return out_bin


def _start_ephemeral_bridge(
    ctx: TestContext,
    slug: str,
    build_dir: Path,
    extra_env: dict[str, str],
) -> tuple[subprocess.Popen[str], str]:
    bin_path = _resolve_bridge_binary(ctx, slug, build_dir)
    port = _free_port()
    addr = f"127.0.0.1:{port}"
    env = dict(ctx.env)
    env.update(extra_env)
    env["BRIDGE_LISTEN_ADDR"] = addr
    proc = subprocess.Popen(
        [str(bin_path)],
        cwd=str(ctx.repo_root),
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    base_url = f"http://{addr}"
    deadline = time.monotonic() + min(ctx.timeout, 8.0)
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            out, err = proc.communicate(timeout=2)
            ctx.fail(
                f"Ephemeral bridge {slug!r} exited early with rc={proc.returncode}; "
                f"stdout={out[:200]!r}; stderr={err[:300]!r}"
            )
        try:
            r = ctx.http_request("GET", f"{base_url}/healthz/live", timeout=0.5)
            if r.status == 200:
                return proc, base_url
        except AssertionError:
            time.sleep(0.1)
    proc.terminate()
    try:
        out, err = proc.communicate(timeout=3)
    except subprocess.TimeoutExpired:
        proc.kill()
        out, err = proc.communicate()
    ctx.fail(
        f"Ephemeral bridge {slug!r} failed to become live at {base_url}/healthz/live; "
        f"stdout={out[:200]!r}; stderr={err[:300]!r}"
    )
    raise AssertionError("unreachable")


_FEDERATED_ENV_ALIASES: dict[str, tuple[str, ...]] = {
    "aws-dynamodb": ("E2E_FEDERATED_AWS_DYNAMODB_ENDPOINT", "E2E_FEDERATED_DYNAMODB_ENDPOINT"),
    "azure-blob-storage": ("E2E_FEDERATED_AZURE_BLOB_STORAGE_ENDPOINT", "E2E_FEDERATED_BLOB_ENDPOINT"),
}


def _has_local_bridge_artifact(ctx: TestContext, slug: str) -> bool:
    env_key = f"E2E_BIN_{slug.upper().replace('-', '_')}"
    for key in (env_key, "E2E_BRIDGE_BIN"):
        cand = ctx.env.get(key, "").strip()
        if cand and Path(cand).is_file():
            return True
    if ctx.repo_path("bin", slug).is_file():
        return True
    return ctx.repo_path("bridges", "go.mod").is_file() and ctx.repo_path("bridges", "cmd", slug).is_dir()


@contextlib.contextmanager
def _federated_endpoint(ctx: TestContext, slug: str) -> Iterator[str]:
    aliases = _FEDERATED_ENV_ALIASES.get(
        slug, (f"E2E_FEDERATED_{slug.upper().replace('-', '_')}_ENDPOINT",)
    )
    for env_name in aliases:
        val = ctx.env.get(env_name, "").strip()
        if val:
            yield _ensure_http_scheme(val)
            return

    auth_mode = ctx.env.get("E2E_AUTH_MODE", "").strip().upper()
    if auth_mode == "FEDERATED_PRINCIPAL":
        yield ctx.targets.endpoint(slug)
        return

    default_env_overridden = slug in ctx.targets.overrides or any(
        bool(ctx.env.get(k, "").strip())
        for k in CANONICAL_HTTP_TARGETS.get(slug, (0, ()))[1]
    )
    if auth_mode == "WORKLOAD_PASSTHROUGH" or (_has_local_bridge_artifact(ctx, slug) and not default_env_overridden):
        with tempfile.TemporaryDirectory(prefix=f"e2e-fed-{slug}-") as tmp:
            extra_env = {
                "AUTH_MODE": "FEDERATED_PRINCIPAL",
                "MOCKGCP_ENDPOINT": ctx.targets.endpoint("mockgcp"),
                "OIDC_ISSUER": ctx.env.get("OIDC_ISSUER", "https://issuer.e2e.local"),
            }
            proc, base_url = _start_ephemeral_bridge(ctx, slug, Path(tmp), extra_env)
            try:
                yield base_url.rstrip("/")
            finally:
                proc.terminate()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=5)
        return

    yield ctx.targets.endpoint(slug)


def _mockgcp_get_audit(ctx: TestContext) -> Any:
    for path in ("/_debug/audit-logs", "/_debug/audit", "/_mockgcp/audit", "/audit/records"):
        resp = ctx.http_request("GET", ctx.url("mockgcp", path))
        if resp.status == 200:
            return resp.json()
    ctx.fail("mockgcp audit inspection endpoint not found (tried /_debug/audit-logs, /_debug/audit, /_mockgcp/audit, /audit/records)")
    return None


def _mockgcp_set_fault(ctx: TestContext, payload: dict[str, Any]) -> None:
    for path in ("/_debug/faults", "/_mockgcp/faults"):
        resp = ctx.http_request(
            "POST",
            ctx.url("mockgcp", path),
            headers={"Content-Type": "application/json"},
            body=json.dumps(payload),
        )
        if resp.status in (200, 201, 204):
            return
    ctx.fail(f"mockgcp fault-injection endpoint rejected fault payload {payload!r}")


def _mockgcp_clear_faults(ctx: TestContext) -> None:
    for path in ("/_debug/faults", "/_mockgcp/faults"):
        try:
            resp = ctx.http_request("DELETE", ctx.url("mockgcp", path))
            if resp.status in (200, 204):
                return
        except AssertionError:
            pass


def _valid_test_oidc_jwt(subject: str = "alice@corp.com") -> str:
    now = int(time.time())
    return wire.make_test_jwt(
        {
            "iss": "https://issuer.e2e.local",
            "sub": subject,
            "email": subject,
            "aud": "cloud-migration-bridges",
            "iat": now - 10,
            "exp": now + 3600,
        },
        kid="e2e-test-key",
        alg="HS256",
    )


def _signed_ddb_headers(
    ctx: TestContext,
    op: str,
    body_bytes: bytes,
    access_key: str,
    secret_key: str,
    session_token: str | None = None,
    amz_date: str | None = None,
    *,
    base_url: str | None = None,
) -> dict[str, str]:
    parsed = urllib.parse.urlparse(base_url if base_url is not None else ctx.url("aws-dynamodb", "/"))
    host = parsed.netloc
    base = {
        "Host": host,
        "Content-Type": "application/x-amz-json-1.0",
        "X-Amz-Target": f"DynamoDB_20120810.{op}",
    }
    signed, _, _, _ = wire.sigv4_sign_headers(
        method="POST",
        path="/",
        query="",
        headers=base,
        payload_hash=wire.sha256_hex(body_bytes),
        access_key=access_key,
        secret_key=secret_key,
        region="us-east-1",
        service="dynamodb",
        amz_date=amz_date,
        session_token=session_token,
    )
    return signed


# ===========================================================================
# F01 — bridgecore/protocol (10 Tests: 5 T1 + 5 T2)
# ===========================================================================

def _t1_f01_01(ctx: TestContext) -> None:
    resp = _ddb_rpc(ctx, "ListTables", {})
    ctx.assert_status(resp, 200, "DDB ListTables")
    ctx.assert_header(resp, "content-type", contains="application/x-amz-json-1.0")
    ctx.assert_ddb_crc32(resp)
    data = resp.json()
    ctx.assert_true(isinstance(data.get("TableNames"), list), f"TableNames must be list: {data!r}")


def _t1_f01_02(ctx: TestContext) -> None:
    resp = ctx.http_request(
        "POST",
        ctx.url("aws-eventbridge", "/"),
        headers={
            "Content-Type": "application/x-amz-json-1.1",
            "X-Amz-Target": "AWSEvents.ListEventBuses",
        },
        body=b"{}",
    )
    ctx.assert_status(resp, 200, "EventBridge ListEventBuses")
    ctx.assert_header(resp, "content-type", contains="application/x-amz-json-1.1")
    ctx.assert_header(resp, "x-amzn-requestid")
    data = resp.json()
    ctx.assert_true(isinstance(data.get("EventBuses"), list), f"EventBuses must be list: {data!r}")


def _t1_f01_03(ctx: TestContext) -> None:
    resp = ctx.http_request(
        "POST",
        ctx.url("aws-kinesis", "/"),
        headers={
            "Content-Type": "application/x-amz-cbor-1.1",
            "Accept": "application/x-amz-cbor-1.1",
            "X-Amz-Target": "Kinesis_20131202.ListStreams",
        },
        body=wire.cbor_encode({}),
    )
    ctx.assert_status(resp, 200, "Kinesis CBOR ListStreams")
    ctx.assert_header(resp, "content-type", contains="cbor")
    decoded = wire.cbor_decode(resp.body)
    ctx.assert_true(isinstance(decoded, dict), f"Expected CBOR dict, got {type(decoded).__name__}")
    ctx.assert_true(isinstance(decoded.get("StreamNames"), list), f"Missing StreamNames list: {decoded!r}")


def _t1_f01_04(ctx: TestContext) -> None:
    resp = _aws_query(
        ctx,
        "aws-sqs-sns",
        {"Action": "GetCallerIdentity", "Version": "2011-06-15"},
    )
    ctx.verify_golden_headers(resp, "aws", "sts.GetCallerIdentity.200", skip_headers=("connection", "date", "server", "content-length", "x-amz-sts-extended-request-id"))
    for tag in ("Account", "Arn", "UserId"):
        val = _xml_text(resp.body, tag)
        ctx.assert_true(bool(val), f"STS XML missing <{tag}>")


def _t1_f01_05(ctx: TestContext) -> None:
    cid = str(uuid.uuid4())
    resp = ctx.http_request(
        "GET",
        ctx.url("azure-blob-storage", "/?comp=list"),
        headers={"x-ms-version": "2026-10-06", "x-ms-client-request-id": cid},
    )
    ctx.assert_status(resp, 200, "Azure Blob list containers")
    ctx.assert_header(resp, "x-ms-version", expected="2026-10-06")
    ctx.assert_header(resp, "x-ms-request-id")
    ctx.assert_header(resp, "x-ms-client-request-id", expected=cid)
    root = ET.fromstring(resp.body)
    ctx.assert_true(root.tag.endswith("EnumerationResults"), f"Expected <EnumerationResults>, got {root.tag!r}")


def _t2_f01_01(ctx: TestContext) -> None:
    resp = _ddb_rpc(ctx, "NoSuchOp", {})
    ctx.assert_status(resp, 400, "DDB UnknownOperation")
    ctx.assert_ddb_crc32(resp)
    ctx.assert_in("UnknownOperationException", str(resp.json().get("__type", "")), "error __type")


def _t2_f01_02(ctx: TestContext) -> None:
    resp = ctx.http_request(
        "POST",
        ctx.url("aws-dynamodb", "/"),
        headers={
            "Content-Type": "application/x-amz-json-1.0",
            "X-Amz-Target": "DynamoDB_20120810.GetItem",
        },
        body=b"{bad-json",
    )
    ctx.assert_status(resp, 400, "Malformed JSON")
    ctx.assert_ddb_crc32(resp)
    err_type = str(resp.json().get("__type", ""))
    ctx.assert_true(
        "SerializationException" in err_type or "ValidationException" in err_type,
        f"Expected SerializationException/ValidationException, got {err_type!r}",
    )


def _t2_f01_03(ctx: TestContext) -> None:
    resp = ctx.http_request(
        "POST",
        ctx.url("aws-kinesis", "/"),
        headers={
            "Content-Type": "application/x-amz-cbor-1.1",
            "X-Amz-Target": "Kinesis_20131202.ListStreams",
        },
        body=b"\xff\xfe\xfd",
    )
    ctx.assert_status(resp, 400, "Corrupted CBOR must return 400")
    ctx.assert_true(len(resp.body) > 0, "Corrupted CBOR must return structured error body")


def _t2_f01_04(ctx: TestContext) -> None:
    r_ok = ctx.http_request(
        "GET",
        ctx.url("azure-blob-storage", "/?comp=list"),
        headers={"x-ms-version": "2019-02-02"},
    )
    ctx.assert_status(r_ok, 200, "Azure valid older x-ms-version")
    ctx.assert_header(r_ok, "x-ms-version", expected="2019-02-02")

    r_bad = ctx.http_request(
        "GET",
        ctx.url("azure-blob-storage", "/?comp=list"),
        headers={"x-ms-version": "bad-ver-99"},
    )
    ctx.assert_status(r_bad, 400, "Azure malformed x-ms-version")
    ctx.assert_header(r_bad, "x-ms-request-id")
    ctx.assert_eq(_xml_text(r_bad.body, "Code"), "InvalidHeaderValue", "Azure error Code")


def _t2_f01_05(ctx: TestContext) -> None:
    resp = ctx.http_request(
        "POST",
        ctx.url("aws-dynamodb", "/"),
        headers={"Content-Type": "text/plain"},
        body=b"raw",
    )
    ctx.assert_status(resp, (400, 415), "Unsupported Content-Type")
    ctx.assert_header(resp, "x-amzn-requestid")
    ctx.assert_not_in("<html", resp.text().lower(), "Must not emit HTML traceback")


# ===========================================================================
# F02 — bridgecore/auth 3-Mode Identity (10 Tests: 5 T1 + 5 T2)
# ===========================================================================

def _sts_assume_web_identity(
    ctx: TestContext,
    session_name: str = "alice@corp.com",
    *,
    base_url: str | None = None,
) -> tuple[str, str, str]:
    resp = _aws_query(
        ctx,
        "aws-dynamodb",
        {
            "Action": "AssumeRoleWithWebIdentity",
            "Version": "2011-06-15",
            "RoleArn": "arn:aws:iam::000000000000:role/e2e-federated",
            "RoleSessionName": session_name,
            "WebIdentityToken": _valid_test_oidc_jwt(session_name),
        },
        base_url=base_url,
    )
    ctx.assert_status(resp, 200, "STS AssumeRoleWithWebIdentity")
    ak = _xml_text(resp.body, "AccessKeyId") or ""
    sk = _xml_text(resp.body, "SecretAccessKey") or ""
    st = _xml_text(resp.body, "SessionToken") or ""
    ctx.assert_true(ak.startswith("ASIA"), f"Expected temporary ASIA* AccessKeyId, got {ak!r}")
    ctx.assert_true(bool(sk) and bool(st), "STS response missing SecretAccessKey or SessionToken")
    return ak, sk, st


def _t1_f02_01(ctx: TestContext) -> None:
    with _federated_endpoint(ctx, "aws-dynamodb") as base_url:
        ak, sk, st = _sts_assume_web_identity(ctx, base_url=base_url)
        body = b"{}"
        hdrs = _signed_ddb_headers(ctx, "ListTables", body, ak, sk, session_token=st, base_url=base_url)
        resp = ctx.http_request("POST", f"{base_url}/", headers=hdrs, body=body)
        ctx.assert_status(resp, 200, "SigV4 ListTables with STS credentials")
        ctx.assert_ddb_crc32(resp)


def _t1_f02_02(ctx: TestContext) -> None:
    with _federated_endpoint(ctx, "azure-blob-storage") as base_url:
        token = _valid_test_oidc_jwt(f"cache-burst-{uuid.uuid4().hex[:8]}@corp.com")
        url = f"{base_url}/?comp=list"

        stats_before = ctx.http_request("GET", ctx.url("mockgcp", "/_debug/stats"))
        ctx.assert_status(stats_before, 200, "mockgcp /_debug/stats before")
        before_sts = int(stats_before.json().get("sts_exchanges", 0))

        def _call() -> HttpResponse:
            return ctx.http_request(
                "GET",
                url,
                headers={"Authorization": f"Bearer {token}", "x-ms-version": "2026-10-06"},
            )

        with concurrent.futures.ThreadPoolExecutor(max_workers=5) as pool:
            resps = list(pool.map(lambda _: _call(), range(5)))
        for r in resps:
            ctx.assert_status(r, 200, "Concurrent Bearer list containers")

        stats_after = ctx.http_request("GET", ctx.url("mockgcp", "/_debug/stats"))
        ctx.assert_status(stats_after, 200, "mockgcp /_debug/stats after")
        after_sts = int(stats_after.json().get("sts_exchanges", 0))
        delta = after_sts - before_sts
        ctx.assert_true(
            delta <= 1,
            f"Expected <= 1 singleflight STS exchange delta, got {delta} ({before_sts} -> {after_sts})",
        )


def _t1_f02_03(ctx: TestContext) -> None:
    actor_jwt = _valid_test_oidc_jwt("alice@corp.com")
    resp = _ddb_rpc(ctx, "ListTables", {}, extra_headers={"X-Bridge-Actor-Token": actor_jwt})
    ctx.assert_status(resp, 200, "ListTables with X-Bridge-Actor-Token")
    ctx.assert_ddb_crc32(resp)
    audit = _mockgcp_get_audit(ctx)
    ctx.assert_in("alice@corp.com", json.dumps(audit), "Actor identity must appear in mockgcp audit")


def _t1_f02_04(ctx: TestContext) -> None:
    with _federated_endpoint(ctx, "azure-blob-storage") as base_url:
        acct = ctx.env.get("E2E_AZURE_ACCOUNT", "e2e")
        now = datetime.datetime.now(datetime.timezone.utc)
        start = (now - datetime.timedelta(minutes=5)).strftime("%Y-%m-%dT%H:%M:%SZ")
        expiry = (now + datetime.timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
        key_req = f"<KeyInfo><Start>{start}</Start><Expiry>{expiry}</Expiry></KeyInfo>"
        r_key = ctx.http_request(
            "POST",
            f"{base_url}/?restype=service&comp=userdelegationkey",
            headers={
                "Authorization": f"Bearer {_valid_test_oidc_jwt('sas-minter@corp.com')}",
                "x-ms-version": "2024-11-04",
                "Content-Type": "application/xml",
            },
            body=key_req,
        )
        ctx.assert_status(r_key, 200, "Mint UserDelegationKey")
        skoid = _xml_text(r_key.body, "SignedOid") or ""
        sktid = _xml_text(r_key.body, "SignedTid") or ""
        raw_skt = _xml_text(r_key.body, "SignedStart") or ""
        raw_ske = _xml_text(r_key.body, "SignedExpiry") or ""
        skt = raw_skt or start
        ske = raw_ske or expiry
        sks = _xml_text(r_key.body, "SignedService") or "b"
        skv = _xml_text(r_key.body, "SignedVersion") or "2024-11-04"
        key_val = _xml_text(r_key.body, "Value") or ""
        ctx.assert_true(
            bool(skoid) and bool(sktid) and bool(key_val),
            "UserDelegationKey missing SignedOid/SignedTid/Value",
        )
        ctx.assert_true(
            bool(raw_skt) and bool(raw_ske),
            "UserDelegationKey missing SignedStart/SignedExpiry",
        )

        qs, _, _ = wire.azure_user_delegation_sas_sign(
            account_name=acct,
            container_name="testcontainer",
            blob_name="missing.txt",
            permissions="r",
            start=start,
            expiry=expiry,
            skoid=skoid,
            sktid=sktid,
            skt=skt,
            ske=ske,
            sks=sks,
            skv=skv,
            delegation_key_b64=key_val,
            sv="2024-11-04",
            spr="https,http",
        )
        r_sas = ctx.http_request(
            "GET",
            f"{base_url}/{acct}/testcontainer/missing.txt?{qs}",
            headers={"x-ms-version": "2024-11-04"},
        )
        ctx.assert_status(r_sas, (200, 404), "User-Delegation SAS must be authorized (not 403)")


def _t1_f02_05(ctx: TestContext) -> None:
    with _federated_endpoint(ctx, "aws-dynamodb") as base_url:
        assume_params = {
            "Action": "AssumeRole",
            "Version": "2011-06-15",
            "RoleArn": "arn:aws:iam::000000000000:role/e2e-svc",
            "RoleSessionName": "svc-e2e",
            "Tags.member.1.Key": "tenant",
            "Tags.member.1.Value": "acme",
        }
        # Preserve bridgecore fail-closed 403 MissingAuthenticationToken on unsigned AssumeRole.
        r_unsigned = _aws_query(ctx, "aws-dynamodb", assume_params, base_url=base_url)
        ctx.assert_status(r_unsigned, 403, "Unsigned STS AssumeRole must fail closed")
        ctx.assert_eq(_xml_text(r_unsigned.body, "Code"), "MissingAuthenticationToken", "Unsigned AssumeRole error Code")

        web_ak, web_sk, web_st = _sts_assume_web_identity(ctx, base_url=base_url)
        assume_body = urllib.parse.urlencode(assume_params).encode("utf-8")
        parsed = urllib.parse.urlparse(f"{base_url}/")
        ass_hdrs, _, _, _ = wire.sigv4_sign_headers(
            method="POST",
            path="/",
            query="",
            headers={"Host": parsed.netloc, "Content-Type": "application/x-www-form-urlencoded"},
            payload_hash=wire.sha256_hex(assume_body),
            access_key=web_ak,
            secret_key=web_sk,
            region="us-east-1",
            service="sts",
            session_token=web_st,
        )
        r_ass = ctx.http_request("POST", f"{base_url}/", headers=ass_hdrs, body=assume_body)
        ctx.assert_status(r_ass, 200, "STS AssumeRole")
        ak = _xml_text(r_ass.body, "AccessKeyId") or ""
        sk = _xml_text(r_ass.body, "SecretAccessKey") or ""
        st = _xml_text(r_ass.body, "SessionToken") or ""
        ctx.assert_true(bool(ak) and bool(sk) and bool(st), "AssumeRole credentials missing")

        body_b = urllib.parse.urlencode({"Action": "GetCallerIdentity", "Version": "2011-06-15"}).encode("utf-8")
        parsed = urllib.parse.urlparse(f"{base_url}/")
        hdrs, _, _, _ = wire.sigv4_sign_headers(
            method="POST",
            path="/",
            query="",
            headers={"Host": parsed.netloc, "Content-Type": "application/x-www-form-urlencoded"},
            payload_hash=wire.sha256_hex(body_b),
            access_key=ak,
            secret_key=sk,
            region="us-east-1",
            service="sts",
            session_token=st,
        )
        r_id = ctx.http_request("POST", f"{base_url}/", headers=hdrs, body=body_b)
        ctx.assert_status(r_id, 200, "STS GetCallerIdentity")
        arn = _xml_text(r_id.body, "Arn") or ""
        ctx.assert_in("svc-e2e", arn, "GetCallerIdentity Arn should include session name")
        ctx.assert_true(bool(_xml_text(r_id.body, "Account")), "Missing Account")
        ctx.assert_true(bool(_xml_text(r_id.body, "UserId")), "Missing UserId")


def _t2_f02_01(ctx: TestContext) -> None:
    with _federated_endpoint(ctx, "aws-dynamodb") as base_url:
        ak, sk, st = _sts_assume_web_identity(ctx, base_url=base_url)
        body = b"{}"
        hdrs = _signed_ddb_headers(ctx, "ListTables", body, ak, sk, session_token=st, base_url=base_url)
        auth = hdrs["Authorization"]
        flipped = ("0" if auth[-1] != "0" else "1")
        hdrs["Authorization"] = auth[:-1] + flipped
        resp = ctx.http_request("POST", f"{base_url}/", headers=hdrs, body=body)
        ctx.assert_status(resp, (400, 403), "Tampered SigV4 signature must be rejected")
        txt = resp.text()
        ctx.assert_true(
            "SignatureDoesNotMatch" in txt or "InvalidSignatureException" in txt,
            f"Expected SignatureDoesNotMatch/InvalidSignatureException, got: {txt[:250]!r}",
        )


def _t2_f02_02(ctx: TestContext) -> None:
    with _federated_endpoint(ctx, "aws-dynamodb") as base_url:
        ak, sk, st = _sts_assume_web_identity(ctx, base_url=base_url)
        skewed = (datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(minutes=10)).strftime("%Y%m%dT%H%M%SZ")
        body = b"{}"
        hdrs = _signed_ddb_headers(ctx, "ListTables", body, ak, sk, session_token=st, amz_date=skewed, base_url=base_url)
        resp = ctx.http_request("POST", f"{base_url}/", headers=hdrs, body=body)
        ctx.assert_status(resp, (400, 403), "Skewed X-Amz-Date (>5m) must be rejected")
        txt = resp.text()
        ctx.assert_true(
            "RequestTimeTooSkewed" in txt or "InvalidSignatureException" in txt,
            f"Expected RequestTimeTooSkewed/InvalidSignatureException, got: {txt[:250]!r}",
        )


def _t2_f02_03(ctx: TestContext) -> None:
    with _federated_endpoint(ctx, "aws-dynamodb") as base_url:
        ak, sk, st = _sts_assume_web_identity(ctx, base_url=base_url)
        tampered_st = st[:-2] + ("AA" if not st.endswith("AA") else "BB")
        body = b"{}"
        hdrs = _signed_ddb_headers(ctx, "ListTables", body, ak, sk, session_token=tampered_st, base_url=base_url)
        resp = ctx.http_request("POST", f"{base_url}/", headers=hdrs, body=body)
        ctx.assert_status(resp, (400, 403), "Tampered AEAD X-Amz-Security-Token must be rejected")
        txt = resp.text()
        ctx.assert_true(
            any(e in txt for e in ("InvalidClientTokenId", "ExpiredTokenException", "UnrecognizedClientException")),
            f"Expected STS token error, got: {txt[:250]!r}",
        )


def _t2_f02_04(ctx: TestContext) -> None:
    with _federated_endpoint(ctx, "azure-blob-storage") as base_url:
        url = f"{base_url}/?comp=list"
        expired_jwt = wire.make_test_jwt({"sub": "expired@corp.com", "exp": int(time.time()) - 3600}, alg="HS256")
        none_jwt = wire.make_test_jwt({"sub": "none@corp.com", "exp": int(time.time()) + 3600}, alg="none")

        for label, tok in (("expired JWT", expired_jwt), ("alg=none JWT", none_jwt)):
            r = ctx.http_request("GET", url, headers={"Authorization": f"Bearer {tok}", "x-ms-version": "2026-10-06"})
            ctx.assert_status(r, (401, 403), f"{label} must be rejected")

        for idx in range(5):
            unk = wire.make_test_jwt(
                {"sub": f"u{idx}@corp.com", "exp": int(time.time()) + 3600},
                kid=f"unknown-kid-{idx}-{uuid.uuid4().hex[:6]}",
                alg="RS256",
            )
            r = ctx.http_request("GET", url, headers={"Authorization": f"Bearer {unk}", "x-ms-version": "2026-10-06"})
            ctx.assert_status(r, (401, 403), f"Unknown kid #{idx} must be rejected")

        live = ctx.http_request("GET", f"{base_url}/healthz/live")
        ctx.assert_status(live, 200, "Bridge must stay healthy after unknown-kid burst")


def _t2_f02_05(ctx: TestContext) -> None:
    with tempfile.TemporaryDirectory(prefix="e2e-f02-passthrough-") as tmp:
        bin_path = _resolve_bridge_binary(ctx, "aws-dynamodb", Path(tmp))
        port = _free_port()
        res = ctx.run_cmd(
            [str(bin_path)],
            env={
                "AUTH_MODE": "WORKLOAD_PASSTHROUGH",
                "BRIDGE_LISTEN_ADDR": f"0.0.0.0:{port}",
                "BRIDGE_ALLOW_NON_LOOPBACK_PASSTHROUGH": "false",
            },
            timeout=5.0,
        )
        ctx.assert_ne(res.returncode, 0, "WORKLOAD_PASSTHROUGH on 0.0.0.0 must FATAL exit non-zero")
        combined = (res.stderr + res.stdout).lower()
        ctx.assert_not_in(
            "panic:",
            combined,
            "Non-loopback passthrough guard must exit cleanly via FATAL log, not Go panic",
        )
        ctx.assert_true(
            "passthrough" in combined or "loopback" in combined,
            f"Expected WORKLOAD_PASSTHROUGH/loopback guard message, got: {combined[:300]!r}",
        )


# ===========================================================================
# F03 — bridgecore/audit 4-Layer Attribution (10 Tests: 5 T1 + 5 T2)
# ===========================================================================

def _t1_f03_01(ctx: TestContext) -> None:
    key_val = f"audit-l1-{uuid.uuid4().hex[:8]}"
    resp = _ddb_rpc(
        ctx,
        "PutItem",
        {"TableName": _ddb_table(ctx), "Item": {"PK": {"S": key_val}, "SK": {"S": "v1"}}},
        extra_headers={"X-Bridge-Actor-Token": _valid_test_oidc_jwt("l1-actor@corp.com")},
    )
    ctx.assert_status(resp, 200, "Federated PutItem")
    audit = _mockgcp_get_audit(ctx)
    dump = json.dumps(audit)
    ctx.assert_true(
        "principalSubject" in dump or "l1-actor@corp.com" in dump,
        "L1 IAM principalSubject attribution missing from mockgcp audit",
    )


def _t1_f03_02(ctx: TestContext) -> None:
    trace_id = "4bf92f3577b34da6a3ce929d0e0e4736"
    resp = _ddb_rpc(
        ctx,
        "ListTables",
        {},
        extra_headers={
            "traceparent": f"00-{trace_id}-00f067aa0ba902b7-01",
            "X-Bridge-Actor-Token": _valid_test_oidc_jwt("l2-actor@corp.com"),
        },
    )
    ctx.assert_status(resp, 200)
    dump = json.dumps(_mockgcp_get_audit(ctx))
    ctx.assert_in(f"trace={trace_id}", dump, "X-Goog-Request-Reason missing trace=<traceId>")
    ctx.assert_in("actor=", dump, "X-Goog-Request-Reason missing actor=")
    ctx.assert_in("src=", dump, "X-Goog-Request-Reason missing src=")


def _t1_f03_03(ctx: TestContext) -> None:
    tok = _valid_test_oidc_jwt("l3-actor@corp.com")
    acct = ctx.env.get("E2E_AZURE_ACCOUNT", "e2e")
    r_blob = ctx.http_request(
        "PUT",
        ctx.url("azure-blob-storage", f"/{acct}/testcontainer/audit-{uuid.uuid4().hex[:8]}.txt"),
        headers={
            "Authorization": f"Bearer {tok}",
            "x-ms-version": "2026-10-06",
            "x-ms-blob-type": "BlockBlob",
        },
        body=b"audit-l3",
    )
    ctx.assert_status(r_blob, (200, 201), "Azure Blob PUT for L3 audit")
    r_sqs = ctx.http_request(
        "POST",
        ctx.url("aws-sqs-sns", "/"),
        headers={
            "Content-Type": "application/x-amz-json-1.0",
            "X-Amz-Target": "AmazonSQS.SendMessage",
            "X-Bridge-Actor-Token": tok,
        },
        body=json.dumps({"QueueUrl": f"{ctx.url('aws-sqs-sns', '/000000000000/orders')}", "MessageBody": "l3"}),
    )
    ctx.assert_status(r_sqs, 200, "SQS SendMessage for L3 audit")
    dump = json.dumps(_mockgcp_get_audit(ctx))
    ctx.assert_in("x-goog-custom-audit-actor", dump.lower(), "GCS custom audit actor header missing")
    ctx.assert_in("ce-actorsubject", dump.lower(), "Pub/Sub ce-actorsubject attribute missing")


def _t1_f03_04(ctx: TestContext) -> None:
    key_val = f"audit-l4-{uuid.uuid4().hex[:8]}"
    resp = _ddb_rpc(
        ctx,
        "PutItem",
        {"TableName": _ddb_table(ctx), "Item": {"PK": {"S": key_val}, "SK": {"S": "v1"}}},
        extra_headers={"X-Bridge-Actor-Token": _valid_test_oidc_jwt("l4-actor@corp.com")},
    )
    ctx.assert_status(resp, 200)
    logs = _mockgcp_get_audit(ctx)
    records = logs if isinstance(logs, list) else logs.get("records", logs.get("logs", []))
    matched = [r for r in records if isinstance(r, dict) and r.get("schemaVersion") == "bridge.audit.v1" and r.get("decision") == "ALLOW"]
    ctx.assert_true(len(matched) >= 1, "No bridge.audit.v1 ALLOW record found")
    rec = matched[-1]
    ctx.assert_json_keys(
        rec,
        ("schemaVersion", "decision", "authMode", "actorVerified", "sourcePrincipal", "gcpIdentity", "sourceOperation", "gcpTarget", "traceId"),
        "bridge.audit.v1",
    )
    ctx.assert_eq(rec["actorVerified"], True, "actorVerified")
    kh = str((rec.get("sourceOperation") or {}).get("keyHash", ""))
    ctx.assert_true(kh.startswith("sha256:"), f"Expected sha256: keyHash, got {kh!r}")


def _t1_f03_05(ctx: TestContext) -> None:
    with _federated_endpoint(ctx, "aws-dynamodb") as base_url:
        body = b"{}"
        hdrs = _signed_ddb_headers(ctx, "ListTables", body, "AKIAFAKE000000000000", "bad-secret", base_url=base_url)
        hdrs["Authorization"] = hdrs["Authorization"][:-4] + "0000"
        resp = ctx.http_request("POST", f"{base_url}/", headers=hdrs, body=body)
        ctx.assert_status(resp, (400, 403), "Tampered SigV4 must be denied")
        logs = _mockgcp_get_audit(ctx)
        records = logs if isinstance(logs, list) else logs.get("records", logs.get("logs", []))
        denies = [r for r in records if isinstance(r, dict) and r.get("schemaVersion") == "bridge.audit.v1" and r.get("decision") == "DENY"]
        ctx.assert_true(len(denies) >= 1, "Expected bridge.audit.v1 DENY record after auth failure")
        ctx.assert_eq(denies[-1].get("actorVerified"), False, "DENY record must set actorVerified=false")


def _t2_f03_01(ctx: TestContext) -> None:
    pii_key = "SSN-123-45-6789"
    resp = _ddb_rpc(
        ctx,
        "GetItem",
        {"TableName": _ddb_table(ctx), "Key": {"PK": {"S": pii_key}, "SK": {"S": "v1"}}},
        extra_headers={"X-Bridge-Actor-Token": _valid_test_oidc_jwt("pii-test@corp.com")},
    )
    ctx.assert_status(resp, 200, "GetItem with PII key")
    logs = _mockgcp_get_audit(ctx)
    dump = json.dumps(logs)
    ctx.assert_not_in(pii_key, dump, "Raw PII key MUST NOT appear in Layer 4 audit logs")
    ctx.assert_true(bool(re.search(r"sha256:[0-9a-f]{64}", dump)), "Salted sha256:<64hex> keyHash missing")


def _t2_f03_02(ctx: TestContext) -> None:
    with _federated_endpoint(ctx, "azure-blob-storage") as base_url:
        resp = ctx.http_request(
            "GET",
            f"{base_url}/?comp=list",
            headers={
                "x-ms-version": "2026-10-06",
                "x-goog-custom-audit-actor": "ceo@corp.com",
                "X-Goog-Request-Reason": "actor=ceo@corp.com",
                "X-Bridge-Actor-Token": "forged.jwt.token",
            },
        )
        ctx.assert_status(resp, (401, 403), "Spoofed audit headers + forged token must be rejected")
        dump = json.dumps(_mockgcp_get_audit(ctx))
        ctx.assert_not_in('"actor": "ceo@corp.com"', dump, "Spoofed ceo@corp.com must not be trusted")


def _t2_f03_03(ctx: TestContext) -> None:
    key_val = f"audit-profile-{uuid.uuid4().hex[:8]}"
    r_write = _ddb_rpc(
        ctx,
        "PutItem",
        {"TableName": _ddb_table(ctx), "Item": {"PK": {"S": key_val}, "SK": {"S": "v1"}}},
    )
    ctx.assert_status(r_write, 200)
    logs = _mockgcp_get_audit(ctx)
    records = logs if isinstance(logs, list) else logs.get("records", logs.get("logs", []))
    v1_recs = [r for r in records if isinstance(r, dict) and r.get("schemaVersion") == "bridge.audit.v1"]
    ctx.assert_true(len(v1_recs) >= 1, "mutations_and_denials must emit bridge.audit.v1 on writes")
    ctx.assert_true(bool(v1_recs[-1].get("traceId")), "Audit record must contain non-empty traceId")


def _t2_f03_04(ctx: TestContext) -> None:
    resp = _ddb_rpc(ctx, "DeleteTable", {"TableName": _ddb_table(ctx)})
    ctx.assert_status(resp, (400, 403), "Blocked DeleteTable must be denied")
    ctx.assert_in("AccessDeniedException", resp.text(), "Expected AccessDeniedException")
    logs = _mockgcp_get_audit(ctx)
    dump = json.dumps(logs)
    ctx.assert_in("DENY", dump, "Blocked DeleteTable must emit DENY audit record")
    ctx.assert_in("DeleteTable", dump, "Audit record must name DeleteTable")


def _t2_f03_05(ctx: TestContext) -> None:
    user_attrs = {"env": {"DataType": "String", "StringValue": "ci"}}
    resp = ctx.http_request(
        "POST",
        ctx.url("aws-sqs-sns", "/"),
        headers={
            "Content-Type": "application/x-amz-json-1.0",
            "X-Amz-Target": "AmazonSQS.SendMessage",
            "X-Bridge-Actor-Token": _valid_test_oidc_jwt("sqs-actor@corp.com"),
        },
        body=json.dumps(
            {
                "QueueUrl": ctx.url("aws-sqs-sns", "/000000000000/orders"),
                "MessageBody": "hello-audit-md5",
                "MessageAttributes": user_attrs,
            }
        ),
    )
    ctx.assert_status(resp, 200, "SQS SendMessage")
    data = resp.json()
    ctx.assert_eq(
        data.get("MD5OfMessageAttributes"),
        "f10dda4726058489b97ca26e2fb9d0e1",
        "MD5OfMessageAttributes must exclude internal ce-actorsubject/x-bridge-* attributes",
    )


# ===========================================================================
# F04 — bridgecore/cpguard Control-Plane Guard (10 Tests: 5 T1 + 5 T2)
# ===========================================================================

def _t1_f04_01(ctx: TestContext) -> None:
    pk = f"cpguard-{uuid.uuid4().hex[:8]}"
    r_put = _ddb_rpc(ctx, "PutItem", {"TableName": _ddb_table(ctx), "Item": {"PK": {"S": pk}, "SK": {"S": "1"}}})
    ctx.assert_status(r_put, 200, "Data-plane PutItem")
    ctx.assert_ddb_crc32(r_put)
    r_get = _ddb_rpc(ctx, "GetItem", {"TableName": _ddb_table(ctx), "Key": {"PK": {"S": pk}, "SK": {"S": "1"}}})
    ctx.assert_status(r_get, 200, "Data-plane GetItem")
    ctx.assert_ddb_crc32(r_get)


def _t1_f04_02(ctx: TestContext) -> None:
    r_list = _ddb_rpc(ctx, "ListTables", {})
    ctx.assert_status(r_list, 200)
    ctx.assert_json_keys(r_list.json(), ("TableNames",))
    r_desc = _ddb_rpc(ctx, "DescribeTable", {"TableName": _ddb_table(ctx)})
    ctx.assert_status(r_desc, 200)
    ctx.assert_ddb_crc32(r_desc)
    ctx.assert_json_keys(r_desc.json(), ("Table",))


def _t1_f04_03(ctx: TestContext) -> None:
    resp = _ddb_rpc(
        ctx,
        "CreateTable",
        {
            "TableName": _ddb_table(ctx),
            "KeySchema": [{"AttributeName": "PK", "KeyType": "HASH"}, {"AttributeName": "SK", "KeyType": "RANGE"}],
            "AttributeDefinitions": [
                {"AttributeName": "PK", "AttributeType": "S"},
                {"AttributeName": "SK", "AttributeType": "S"},
            ],
            "BillingMode": "PAY_PER_REQUEST",
        },
    )
    ctx.assert_status(resp, 200, "Idempotent CreateTable on already-provisioned table")
    ctx.assert_ddb_crc32(resp)
    ctx.assert_json_keys(resp.json(), ("TableDescription",))


def _t1_f04_04(ctx: TestContext) -> None:
    with tempfile.TemporaryDirectory(prefix="e2e-f04-dev-create-") as tmp:
        proc, base_url = _start_ephemeral_bridge(
            ctx, "aws-dynamodb", Path(tmp), {"AUTO_PROVISION_DEV": "true", "AUTH_MODE": "WORKLOAD_PASSTHROUGH"}
        )
        try:
            tbl = f"e2e-dev-{uuid.uuid4().hex[:8]}"
            r_cr = _ddb_rpc(
                ctx,
                "CreateTable",
                {
                    "TableName": tbl,
                    "KeySchema": [{"AttributeName": "PK", "KeyType": "HASH"}],
                    "AttributeDefinitions": [{"AttributeName": "PK", "AttributeType": "S"}],
                    "BillingMode": "PAY_PER_REQUEST",
                },
                base_url=f"{base_url}/",
            )
            ctx.assert_status(r_cr, 200, "Dev CreateTable")
            r_desc = _ddb_rpc(ctx, "DescribeTable", {"TableName": tbl}, base_url=f"{base_url}/")
            ctx.assert_status(r_desc, 200, "Dev DescribeTable")
            ctx.assert_eq((r_desc.json().get("Table") or {}).get("TableStatus"), "ACTIVE")
        finally:
            proc.terminate()
            proc.wait(timeout=5)


def _t1_f04_05(ctx: TestContext) -> None:
    with tempfile.TemporaryDirectory(prefix="e2e-f04-dev-delete-") as tmp:
        proc, base_url = _start_ephemeral_bridge(
            ctx,
            "aws-dynamodb",
            Path(tmp),
            {"AUTO_PROVISION_DEV": "true", "ALLOW_DESTRUCTIVE_DEV": "true", "AUTH_MODE": "WORKLOAD_PASSTHROUGH"},
        )
        try:
            tbl = f"e2e-del-{uuid.uuid4().hex[:8]}"
            _ddb_rpc(
                ctx,
                "CreateTable",
                {
                    "TableName": tbl,
                    "KeySchema": [{"AttributeName": "PK", "KeyType": "HASH"}],
                    "AttributeDefinitions": [{"AttributeName": "PK", "AttributeType": "S"}],
                    "BillingMode": "PAY_PER_REQUEST",
                },
                base_url=f"{base_url}/",
            )
            r_del = _ddb_rpc(ctx, "DeleteTable", {"TableName": tbl}, base_url=f"{base_url}/")
            ctx.assert_status(r_del, 200, "Dev DeleteTable with ALLOW_DESTRUCTIVE_DEV=true")
            ctx.assert_json_keys(r_del.json(), ("TableDescription",))
        finally:
            proc.terminate()
            proc.wait(timeout=5)


def _t2_f04_01(ctx: TestContext) -> None:
    resp = _ddb_rpc(
        ctx,
        "CreateTable",
        {
            "TableName": f"e2e-unprovisioned-{uuid.uuid4().hex[:6]}",
            "KeySchema": [{"AttributeName": "PK", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "PK", "AttributeType": "S"}],
            "BillingMode": "PAY_PER_REQUEST",
        },
    )
    ctx.assert_status(resp, (400, 403), "CreateTable unprovisioned with AUTO_PROVISION_DEV=false")
    txt = resp.text()
    ctx.assert_in("AccessDeniedException", txt)
    ctx.assert_in("terraform", txt.lower(), "Error message should reference Terraform lifecycle ownership")


def _t2_f04_02(ctx: TestContext) -> None:
    tbl = _ddb_table(ctx)
    r_del = _ddb_rpc(ctx, "DeleteTable", {"TableName": tbl})
    ctx.assert_status(r_del, (400, 403), "DeleteTable blocked in prod")
    ctx.assert_in("AccessDeniedException", r_del.text())
    r_desc = _ddb_rpc(ctx, "DescribeTable", {"TableName": tbl})
    ctx.assert_status(r_desc, 200, "Provisioned table must remain intact after denied DeleteTable")


def _t2_f04_03(ctx: TestContext) -> None:
    with tempfile.TemporaryDirectory(prefix="e2e-f04-destructive-gate-") as tmp:
        proc, base_url = _start_ephemeral_bridge(
            ctx,
            "aws-dynamodb",
            Path(tmp),
            {"AUTO_PROVISION_DEV": "true", "ALLOW_DESTRUCTIVE_DEV": "false", "AUTH_MODE": "WORKLOAD_PASSTHROUGH"},
        )
        try:
            tbl = f"e2e-gate-{uuid.uuid4().hex[:8]}"
            _ddb_rpc(
                ctx,
                "CreateTable",
                {
                    "TableName": tbl,
                    "KeySchema": [{"AttributeName": "PK", "KeyType": "HASH"}],
                    "AttributeDefinitions": [{"AttributeName": "PK", "AttributeType": "S"}],
                    "BillingMode": "PAY_PER_REQUEST",
                },
                base_url=f"{base_url}/",
            )
            r_del = _ddb_rpc(ctx, "DeleteTable", {"TableName": tbl}, base_url=f"{base_url}/")
            ctx.assert_status(r_del, (400, 403), "DeleteTable must be blocked when ALLOW_DESTRUCTIVE_DEV=false")
            ctx.assert_in("AccessDeniedException", r_del.text())
        finally:
            proc.terminate()
            proc.wait(timeout=5)


def _t2_f04_04(ctx: TestContext) -> None:
    resp = ctx.http_request(
        "DELETE",
        ctx.url("azure-blob-storage", "/existing-container?restype=container"),
        headers={"x-ms-version": "2026-10-06"},
    )
    ctx.assert_status(resp, 403, "Azure DeleteContainer blocked with AUTO_PROVISION_DEV=false")
    ctx.assert_header(resp, "x-ms-request-id")
    code = _xml_text(resp.body, "Code") or ""
    ctx.assert_true(
        code in ("AuthorizationPermissionMismatch", "Forbidden", "AccessDenied"),
        f"Unexpected Azure error Code: {code!r}",
    )


def _t2_f04_05(ctx: TestContext) -> None:
    resp = ctx.http_request(
        "POST",
        ctx.url("secrets-config-kms", "/"),
        headers={
            "Content-Type": "application/x-amz-json-1.1",
            "X-Amz-Target": "TrentService.ScheduleKeyDeletion",
        },
        body=json.dumps({"KeyId": "alias/e2e-key", "PendingWindowInDays": 7}),
    )
    ctx.assert_status(resp, (400, 403), "KMS ScheduleKeyDeletion blocked in prod")
    txt = resp.text()
    ctx.assert_in("AccessDeniedException", txt)
    ctx.assert_in("terraform", txt.lower())


# ===========================================================================
# F05 — bridgecore/errmap Wire Error/Retry Mapper (10 Tests: 5 T1 + 5 T2)
# ===========================================================================

def _t1_f05_01(ctx: TestContext) -> None:
    pk = f"errmap-cond-{uuid.uuid4().hex[:8]}"
    r1 = _ddb_rpc(ctx, "PutItem", {"TableName": _ddb_table(ctx), "Item": {"PK": {"S": pk}, "SK": {"S": "1"}}})
    ctx.assert_status(r1, 200)
    r2 = _ddb_rpc(
        ctx,
        "PutItem",
        {
            "TableName": _ddb_table(ctx),
            "Item": {"PK": {"S": pk}, "SK": {"S": "1"}},
            "ConditionExpression": "attribute_not_exists(PK)",
        },
    )
    ctx.assert_status(r2, 400, "DDB PutItem conditional failure")
    ctx.assert_header(r2, "content-type", contains="application/x-amz-json-1.0")
    ctx.assert_ddb_crc32(r2)
    body = r2.json()
    ctx.assert_in("ConditionalCheckFailedException", str(body.get("__type", "")))
    ctx.assert_true(bool(body.get("message") or body.get("Message")), "Missing error message")


def _t1_f05_02(ctx: TestContext) -> None:
    _mockgcp_set_fault(ctx, {"code": "RESOURCE_EXHAUSTED", "service": "*"})
    try:
        r_s3 = ctx.http_request("GET", ctx.url("aws-s3-advanced", "/test-bucket/obj.txt"))
        ctx.assert_status(r_s3, 503, "S3 RESOURCE_EXHAUSTED -> 503 SlowDown")
        ctx.assert_eq(_xml_text(r_s3.body, "Code"), "SlowDown", "S3 SlowDown Code")

        r_ddb = _ddb_rpc(ctx, "GetItem", {"TableName": _ddb_table(ctx), "Key": {"PK": {"S": "k"}, "SK": {"S": "1"}}})
        ctx.assert_status(r_ddb, 400, "DDB RESOURCE_EXHAUSTED -> 400 Throttle")
        err_t = str(r_ddb.json().get("__type", ""))
        ctx.assert_true(
            "ProvisionedThroughputExceededException" in err_t or "ThrottlingException" in err_t,
            f"Unexpected DDB throttle type: {err_t!r}",
        )
    finally:
        _mockgcp_clear_faults(ctx)


def _t1_f05_03(ctx: TestContext) -> None:
    doc_url = ctx.url("azure-cosmos-nosql", "/dbs/shop/colls/orders/docs/doc1")
    hdrs = {"x-ms-version": "2020-07-15", "x-ms-documentdb-partitionkey": '["TENANT#1"]'}
    try:
        _mockgcp_set_fault(ctx, {"code": "RESOURCE_EXHAUSTED", "service": "*"})
        r_429 = ctx.http_request("GET", doc_url, headers=hdrs)
        ctx.assert_status(r_429, 429, "Cosmos RESOURCE_EXHAUSTED -> 429")
        ctx.assert_header(r_429, "x-ms-substatus", expected="3200")
        retry_ms = int(ctx.assert_header(r_429, "x-ms-retry-after-ms"))
        ctx.assert_true(retry_ms > 0, f"Expected x-ms-retry-after-ms > 0, got {retry_ms}")

        _mockgcp_set_fault(ctx, {"code": "ABORTED", "service": "*"})
        r_449 = ctx.http_request("GET", doc_url, headers=hdrs)
        ctx.assert_status(r_449, 449, "Cosmos ABORTED -> 449 RetryWith")
        ctx.assert_header(r_449, "x-ms-substatus", expected="0")
    finally:
        _mockgcp_clear_faults(ctx)


def _t1_f05_04(ctx: TestContext) -> None:
    pk = f"TENANT#{uuid.uuid4().hex[:8]}"
    doc_id = f"existing-{uuid.uuid4().hex[:8]}"
    hdrs = {
        "x-ms-version": "2020-07-15",
        "x-ms-documentdb-partitionkey": json.dumps([pk]),
    }
    r_seed = ctx.http_request(
        "POST",
        ctx.url("azure-cosmos-nosql", "/dbs/shop/colls/orders/docs"),
        headers={**hdrs, "Content-Type": "application/json"},
        body=json.dumps({"id": doc_id, "pk": pk, "v": 1}),
    )
    ctx.assert_status(r_seed, 201, "Seed Cosmos document before stale If-Match check")

    r_412 = ctx.http_request(
        "PUT",
        ctx.url("azure-cosmos-nosql", f"/dbs/shop/colls/orders/docs/{doc_id}"),
        headers={**hdrs, "If-Match": '"stale-etag-0000"', "Content-Type": "application/json"},
        body=json.dumps({"id": doc_id, "pk": pk, "v": 2}),
    )
    ctx.assert_status(r_412, 412, "Stale If-Match on existing Cosmos document must return 412 PreconditionFailed")

    r_doc_404 = ctx.http_request(
        "GET",
        ctx.url("azure-cosmos-nosql", f"/dbs/shop/colls/orders/docs/missing-{uuid.uuid4().hex[:8]}"),
        headers=hdrs,
    )
    ctx.assert_status(r_doc_404, 404, "Missing Cosmos doc must return 404")
    ctx.assert_header(r_doc_404, "x-ms-substatus", expected="0")

    r_coll_404 = ctx.http_request(
        "GET",
        ctx.url("azure-cosmos-nosql", f"/dbs/shop/colls/missing-coll-{uuid.uuid4().hex[:8]}/docs/d1"),
        headers=hdrs,
    )
    ctx.assert_status(r_coll_404, 404, "Missing Cosmos collection must return 404")
    ctx.assert_header(r_coll_404, "x-ms-substatus", expected="1003")


def _t1_f05_05(ctx: TestContext) -> None:
    resp = ctx.http_request("GET", ctx.url("aws-s3-advanced", f"/e2e-missing-bucket-{uuid.uuid4().hex[:8]}/key.txt"))
    ctx.assert_status(resp, 404, "S3 NoSuchBucket")
    ctx.assert_header(resp, "content-type", contains="xml")
    ctx.assert_header(resp, "x-amz-request-id")
    ctx.assert_header(resp, "x-amz-id-2")
    ctx.assert_eq(_xml_text(resp.body, "Code"), "NoSuchBucket")


def _t2_f05_01(ctx: TestContext) -> None:
    pk0 = f"tx-ok-{uuid.uuid4().hex[:8]}"
    pk1 = f"tx-fail-{uuid.uuid4().hex[:8]}"
    resp = _ddb_rpc(
        ctx,
        "TransactWriteItems",
        {
            "TransactItems": [
                {"Put": {"TableName": _ddb_table(ctx), "Item": {"PK": {"S": pk0}, "SK": {"S": "1"}}}},
                {
                    "ConditionCheck": {
                        "TableName": _ddb_table(ctx),
                        "Key": {"PK": {"S": pk1}, "SK": {"S": "1"}},
                        "ConditionExpression": "attribute_exists(PK)",
                    }
                },
            ]
        },
    )
    ctx.assert_status(resp, 400, "TransactWriteItems conditional cancel")
    ctx.assert_ddb_crc32(resp)
    body = resp.json()
    ctx.assert_in("TransactionCanceledException", str(body.get("__type", "")))
    reasons = body.get("CancellationReasons") or []
    ctx.assert_eq(len(reasons), 2, "CancellationReasons length")
    ctx.assert_eq(reasons[0].get("Code"), "None")
    ctx.assert_eq(reasons[1].get("Code"), "ConditionalCheckFailed")


def _t2_f05_02(ctx: TestContext) -> None:
    try:
        for fault in ("UNAVAILABLE", "DEADLINE_EXCEEDED"):
            _mockgcp_set_fault(ctx, {"code": fault, "service": "*"})
            r_ddb = _ddb_rpc(ctx, "ListTables", {})
            ctx.assert_status(r_ddb, (500, 503), f"DDB {fault}")
            for leak in ("goroutine ", "rpc error: code ="):
                ctx.assert_not_in(leak, r_ddb.text(), f"Leaked Go/gRPC internal detail on DDB {fault}")

            r_cos = ctx.http_request(
                "GET",
                ctx.url("azure-cosmos-nosql", "/dbs/shop/colls/orders/docs/d1"),
                headers={"x-ms-version": "2020-07-15", "x-ms-documentdb-partitionkey": '["p"]'},
            )
            ctx.assert_status(r_cos, 503, f"Cosmos {fault}")
            ctx.assert_header(r_cos, "x-ms-retry-after-ms")
            for leak in ("goroutine ", "rpc error: code ="):
                ctx.assert_not_in(leak, r_cos.text(), f"Leaked Go/gRPC internal detail on Cosmos {fault}")
    finally:
        _mockgcp_clear_faults(ctx)


def _t2_f05_03(ctx: TestContext) -> None:
    r_enc = ctx.http_request(
        "POST",
        ctx.url("secrets-config-kms", "/"),
        headers={"Content-Type": "application/x-amz-json-1.1", "X-Amz-Target": "TrentService.Encrypt"},
        body=json.dumps(
            {
                "KeyId": "alias/e2e-key",
                "Plaintext": base64.b64encode(b"secret-aad-test").decode("ascii"),
                "EncryptionContext": {"tenant": "a"},
            }
        ),
    )
    ctx.assert_status(r_enc, 200, "KMS Encrypt")
    ct_blob = r_enc.json().get("CiphertextBlob")
    ctx.assert_true(bool(ct_blob), "Missing CiphertextBlob")

    r_dec = ctx.http_request(
        "POST",
        ctx.url("secrets-config-kms", "/"),
        headers={"Content-Type": "application/x-amz-json-1.1", "X-Amz-Target": "TrentService.Decrypt"},
        body=json.dumps({"CiphertextBlob": ct_blob, "EncryptionContext": {"tenant": "b"}}),
    )
    ctx.assert_status(r_dec, 400, "KMS Decrypt with mismatched AAD")
    ctx.assert_header(r_dec, "content-type", contains="application/x-amz-json-1.1")
    ctx.assert_in("InvalidCiphertextException", str(r_dec.json().get("__type", "")))


def _t2_f05_04(ctx: TestContext) -> None:
    blob_path = f"/testcontainer/bad-hash-{uuid.uuid4().hex[:8]}.txt"
    r_put = ctx.http_request(
        "PUT",
        ctx.url("azure-blob-storage", blob_path),
        headers={
            "x-ms-version": "2026-10-06",
            "x-ms-blob-type": "BlockBlob",
            "Content-MD5": wire.md5_b64(b"wrong-content"),
            "x-ms-content-crc64": wire.azure_crc64_b64(b"wrong-content"),
        },
        body=b"actual-content",
    )
    ctx.assert_status(r_put, 400, "Azure Blob bad MD5/CRC64 must return 400")
    code = _xml_text(r_put.body, "Code") or ""
    ctx.assert_in(code, ("Md5Mismatch", "Crc64Mismatch", "InvalidMd5"), "Azure checksum error Code")
    r_get = ctx.http_request("GET", ctx.url("azure-blob-storage", blob_path), headers={"x-ms-version": "2026-10-06"})
    ctx.assert_status(r_get, 404, "Rejected blob must not be created")


def _t2_f05_05(ctx: TestContext) -> None:
    key_path = f"/test-bucket/bad-chk-{uuid.uuid4().hex[:8]}.txt"
    r_bad = ctx.http_request(
        "PUT",
        ctx.url("aws-s3-advanced", key_path),
        headers={"x-amz-checksum-crc32c": wire.s3_crc32c_b64(b"different")},
        body=b"payload",
    )
    ctx.assert_status(r_bad, 400, "S3 mismatched CRC32C")
    ctx.assert_in(_xml_text(r_bad.body, "Code"), ("BadDigest", "InvalidDigest", "XAmzContentChecksumMismatch"))

    r_ok = ctx.http_request("PUT", ctx.url("aws-s3-advanced", key_path), body=b"payload")
    ctx.assert_status(r_ok, 200, "S3 valid PutObject")
    r_pre = ctx.http_request("GET", ctx.url("aws-s3-advanced", key_path), headers={"If-Match": '"0000000000000000"'})
    ctx.assert_status(r_pre, 412, "S3 mismatched If-Match")
    ctx.assert_eq(_xml_text(r_pre.body, "Code"), "PreconditionFailed")


# ===========================================================================
# F06 — bridgecore/telemetry (10 Tests: 5 T1 + 5 T2)
# ===========================================================================

def _t1_f06_01(ctx: TestContext) -> None:
    r_live = ctx.http_request("GET", ctx.url("aws-dynamodb", "/healthz/live"))
    ctx.assert_status(r_live, 200, "/healthz/live")
    r_ready = ctx.http_request("GET", ctx.url("aws-dynamodb", "/healthz/ready"))
    ctx.assert_status(r_ready, 200, "/healthz/ready")
    ctx.assert_true(r_ready.elapsed_ms < 500.0, f"/healthz/ready took {r_ready.elapsed_ms:.1f}ms (>= 500ms)")
    ctx.assert_true(isinstance(r_ready.json(), dict), "/healthz/ready must return JSON object")


def _t1_f06_02(ctx: TestContext) -> None:
    _ = _ddb_rpc(ctx, "ListTables", {})
    r_m = ctx.http_request("GET", ctx.url("aws-dynamodb", "/metrics"))
    ctx.assert_status(r_m, 200, "/metrics")
    txt = r_m.text()
    for metric in MANDATORY_METRICS:
        ctx.assert_in(metric, txt, f"Mandatory Prometheus metric {metric!r} missing")


def _t1_f06_03(ctx: TestContext) -> None:
    tid = "4bf92f3577b34da6a3ce929d0e0e4736"
    r = _ddb_rpc(ctx, "ListTables", {}, extra_headers={"traceparent": f"00-{tid}-00f067aa0ba902b7-01"})
    ctx.assert_status(r, 200)
    ctx.assert_in(tid, json.dumps(_mockgcp_get_audit(ctx)), "W3C traceparent traceId not propagated")


def _t1_f06_04(ctx: TestContext) -> None:
    xray = "Root=1-6747a1b2-abcdef0123456789abcdef01;Parent=53995c3f42cd8ad8;Sampled=1"
    expected_w3c = wire.xray_to_w3c_trace_id(xray)
    r = _ddb_rpc(ctx, "ListTables", {}, extra_headers={"X-Amzn-Trace-Id": xray})
    ctx.assert_status(r, 200)
    ctx.assert_in(expected_w3c, json.dumps(_mockgcp_get_audit(ctx)), "Converted X-Ray traceId not propagated")


def _t1_f06_05(ctx: TestContext) -> None:
    diag = "|a1b2c3d4e5f60718293a4b5c6d7e8f90.12345678."
    expected_w3c = wire.diagnostic_id_to_w3c_trace_id(diag)
    r = ctx.http_request(
        "GET",
        ctx.url("azure-blob-storage", "/?comp=list"),
        headers={"x-ms-version": "2026-10-06", "Diagnostic-Id": diag},
    )
    ctx.assert_status(r, 200)
    ctx.assert_in(expected_w3c, json.dumps(_mockgcp_get_audit(ctx)), "Converted Azure Diagnostic-Id not propagated")


def _t2_f06_01(ctx: TestContext) -> None:
    for path in ("/healthz/live", "/healthz/ready", "/metrics"):
        r = ctx.http_request("GET", ctx.url("aws-dynamodb", path), headers={})
        ctx.assert_status(r, 200, f"Unauthenticated {path} must not be blocked by auth middleware")


def _t2_f06_02(ctx: TestContext) -> None:
    r = _ddb_rpc(
        ctx,
        "ListTables",
        {},
        extra_headers={"traceparent": "not-a-trace", "X-Amzn-Trace-Id": "Root=invalid"},
    )
    ctx.assert_status(r, 200, "Malformed trace headers must not cause 500")
    dump = json.dumps(_mockgcp_get_audit(ctx))
    ctx.assert_true(bool(re.search(r"[0-9a-f]{32}", dump)), "Expected freshly generated 32-hex trace ID")


def _t2_f06_03(ctx: TestContext) -> None:
    r_m_before = ctx.http_request("GET", ctx.url("aws-dynamodb", "/metrics"))
    ctx.assert_status(r_m_before, 200, "/metrics before")
    before = _parse_prom_metric_sum(
        r_m_before.text(),
        "gcp_bridge_requests_total",
        default=0.0,
    )
    for _ in range(3):
        ctx.assert_status(_ddb_rpc(ctx, "ListTables", {}), 200)
    r_m_after = ctx.http_request("GET", ctx.url("aws-dynamodb", "/metrics"))
    ctx.assert_status(r_m_after, 200, "/metrics after")
    after_txt = r_m_after.text()
    after = _parse_prom_metric_sum(after_txt, "gcp_bridge_requests_total")
    ctx.assert_true(after >= before + 3.0, f"Expected requests_total to rise by >=3 ({before} -> {after})")
    for label in ("bridge=", "source_op=", "status_code=", "gcp_backend="):
        ctx.assert_in(label, after_txt, f"Missing required label {label!r} in /metrics")
    for suffix in ("_bucket", "_count", "_sum"):
        ctx.assert_in(f"gcp_bridge_translation_duration_seconds{suffix}", after_txt)


def _t2_f06_04(ctx: TestContext) -> None:
    dead_port = _free_port()
    with tempfile.TemporaryDirectory(prefix="e2e-f06-unready-") as tmp:
        proc, base_url = _start_ephemeral_bridge(
            ctx,
            "aws-dynamodb",
            Path(tmp),
            {
                "AUTH_MODE": "WORKLOAD_PASSTHROUGH",
                "FIRESTORE_EMULATOR_HOST": f"127.0.0.1:{dead_port}",
                "MOCKGCP_ENDPOINT": f"http://127.0.0.1:{dead_port}",
            },
        )
        try:
            r_live = ctx.http_request("GET", f"{base_url}/healthz/live")
            ctx.assert_status(r_live, 200, "Live probe must stay 200 when backend down")
            r_ready = ctx.http_request("GET", f"{base_url}/healthz/ready")
            ctx.assert_status(r_ready, 503, "Ready probe must return 503 when backend unreachable")
        finally:
            proc.terminate()
            proc.wait(timeout=5)


def _t2_f06_05(ctx: TestContext) -> None:
    r_m_before = ctx.http_request("GET", ctx.url("aws-dynamodb", "/metrics"))
    ctx.assert_status(r_m_before, 200, "/metrics before")
    before = _parse_prom_metric_sum(
        r_m_before.text(),
        "gcp_bridge_unmapped_feature_warnings_total",
        default=0.0,
    )
    r = _ddb_rpc(
        ctx,
        "GetItem",
        {
            "TableName": _ddb_table(ctx),
            "Key": {"PK": {"S": "warn-k"}, "SK": {"S": "1"}},
            "ReturnConsumedCapacity": "INDEXES",
        },
    )
    ctx.assert_status(r, 200)
    r_m_after = ctx.http_request("GET", ctx.url("aws-dynamodb", "/metrics"))
    ctx.assert_status(r_m_after, 200, "/metrics after")
    after = _parse_prom_metric_sum(
        r_m_after.text(),
        "gcp_bridge_unmapped_feature_warnings_total",
    )
    ctx.assert_true(after >= before + 1.0, f"Expected unmapped_feature_warnings_total to increment ({before} -> {after})")


# ===========================================================================
# F07 — bridgecore/gcpclient, codec, lease, cache (10 Tests: 5 T1 + 5 T2)
# ===========================================================================

def _t1_f07_01(ctx: TestContext) -> None:
    pk = f"bilingual-{uuid.uuid4().hex[:8]}"
    r_put = _ddb_rpc(
        ctx,
        "PutItem",
        {
            "TableName": _ddb_table(ctx),
            "Item": {
                "PK": {"S": pk},
                "SK": {"S": "1"},
                "title": {"S": "native-visible"},
                "qty": {"N": "7"},
                "active": {"BOOL": True},
                "meta": {"M": {"region": {"S": "us"}}},
                "tags": {"L": [{"S": "a"}, {"S": "b"}]},
            },
        },
    )
    ctx.assert_status(r_put, 200)
    proj = ctx.env.get("GCP_PROJECT_ID", "demo-project")
    fs_url = ctx.url(
        "firestore-emulator",
        f"/v1/projects/{proj}/databases/(default)/documents/{_ddb_table(ctx)}?pageSize=1000",
    )
    r_fs = ctx.http_request("GET", fs_url)
    ctx.assert_status(r_fs, 200, "Direct Firestore emulator readback for BILINGUAL_NATIVE")
    fs_txt = r_fs.text()
    ctx.assert_in(pk, fs_txt, "BILINGUAL_NATIVE document PK missing in Firestore readback")
    ctx.assert_in("native-visible", fs_txt, "BILINGUAL_NATIVE must store readable top-level fields in GCP")


def _t1_f07_02(ctx: TestContext) -> None:
    num38 = "123456789012345678901234567890.12345678"
    pk = f"prec38-{uuid.uuid4().hex[:8]}"
    r_put = _ddb_rpc(
        ctx,
        "PutItem",
        {"TableName": _ddb_table(ctx), "Item": {"PK": {"S": pk}, "SK": {"S": "1"}, "amount": {"N": num38}}},
    )
    ctx.assert_status(r_put, 200)
    r_get = _ddb_rpc(ctx, "GetItem", {"TableName": _ddb_table(ctx), "Key": {"PK": {"S": pk}, "SK": {"S": "1"}}})
    ctx.assert_status(r_get, 200)
    got = ((r_get.json().get("Item") or {}).get("amount") or {}).get("N")
    ctx.assert_eq(got, num38, "38-digit decimal N must round-trip without float64 precision loss")


def _t1_f07_03(ctx: TestContext) -> None:
    url = ctx.url("secrets-config-kms", "/")
    body = json.dumps({"SecretId": ctx.env.get("E2E_SECRET_ID", "e2e/db-password")})
    hdrs = {
        "Content-Type": "application/x-amz-json-1.1",
        "X-Amz-Target": "secretsmanager.GetSecretValue",
        "X-Bridge-Actor-Token": _valid_test_oidc_jwt("cache-user@corp.com"),
    }
    stats_before = ctx.http_request("GET", ctx.url("mockgcp", "/_debug/stats"))
    ctx.assert_status(stats_before, 200, "mockgcp /_debug/stats before")
    before_calls = int(stats_before.json().get("secret_access_calls", 0))

    with concurrent.futures.ThreadPoolExecutor(max_workers=20) as pool:
        resps = list(pool.map(lambda _: ctx.http_request("POST", url, headers=hdrs, body=body), range(20)))
    vals = []
    for r in resps:
        ctx.assert_status(r, 200, "Concurrent GetSecretValue")
        vals.append(r.json().get("SecretString"))
    ctx.assert_eq(len(set(vals)), 1, "All 20 responses must return identical SecretString")
    stats_after = ctx.http_request("GET", ctx.url("mockgcp", "/_debug/stats"))
    ctx.assert_status(stats_after, 200, "mockgcp /_debug/stats")
    delta = int(stats_after.json().get("secret_access_calls", 999)) - before_calls
    ctx.assert_true(delta <= 2, f"Expected <= 2 backend AccessSecretVersion calls via singleflight cache, got {delta}")


def _t1_f07_04(ctx: TestContext) -> None:
    q_url = ctx.url("aws-sqs-sns", "/000000000000/orders")
    sqs_url = ctx.url("aws-sqs-sns", "/")
    h_send = {"Content-Type": "application/x-amz-json-1.0", "X-Amz-Target": "AmazonSQS.SendMessage"}
    ctx.assert_status(ctx.http_request("POST", sqs_url, headers=h_send, body=json.dumps({"QueueUrl": q_url, "MessageBody": "lease-900"})), 200)

    r_m_base = ctx.http_request("GET", ctx.url("aws-sqs-sns", "/metrics"))
    ctx.assert_status(r_m_base, 200, "SQS /metrics baseline")
    base_leases = _parse_prom_metric_sum(r_m_base.text(), "gcp_bridge_active_leases", default=0.0)
    r_recv = ctx.http_request(
        "POST",
        sqs_url,
        headers={"Content-Type": "application/x-amz-json-1.0", "X-Amz-Target": "AmazonSQS.ReceiveMessage"},
        body=json.dumps({"QueueUrl": q_url, "MaxNumberOfMessages": 1, "VisibilityTimeout": 900, "WaitTimeSeconds": 2}),
    )
    ctx.assert_status(r_recv, 200)
    msgs = r_recv.json().get("Messages") or []
    ctx.assert_true(len(msgs) >= 1, "Expected received message for >600s lease test")
    rh = msgs[0]["ReceiptHandle"]
    r_m_during = ctx.http_request("GET", ctx.url("aws-sqs-sns", "/metrics"))
    ctx.assert_status(r_m_during, 200, "SQS /metrics during lease")
    during_leases = _parse_prom_metric_sum(r_m_during.text(), "gcp_bridge_active_leases")
    ctx.assert_true(during_leases >= base_leases + 1.0, f"Active leases did not increment ({base_leases} -> {during_leases})")

    ctx.assert_status(
        ctx.http_request(
            "POST",
            sqs_url,
            headers={"Content-Type": "application/x-amz-json-1.0", "X-Amz-Target": "AmazonSQS.DeleteMessage"},
            body=json.dumps({"QueueUrl": q_url, "ReceiptHandle": rh}),
        ),
        200,
    )
    r_m_after = ctx.http_request("GET", ctx.url("aws-sqs-sns", "/metrics"))
    ctx.assert_status(r_m_after, 200, "SQS /metrics after delete")
    after_leases = _parse_prom_metric_sum(r_m_after.text(), "gcp_bridge_active_leases", default=0.0)
    ctx.assert_true(after_leases <= base_leases, f"Active leases did not return to baseline ({after_leases} > {base_leases})")


def _t1_f07_05(ctx: TestContext) -> None:
    payload = (b"0123456789abcdef" * 64) * 4096  # 4 MiB deterministic binary payload
    expected_crc32c = wire.s3_crc32c_b64(payload)
    expected_sha256 = wire.sha256_hex(payload)
    framed = wire.encode_aws_chunked(
        payload,
        chunk_size=65536,
        mode=wire.AWS_CHUNKED_UNSIGNED_TRAILER,
        trailers={"x-amz-checksum-crc32c": expected_crc32c},
    )
    key_path = f"/test-bucket/stream-4m-{uuid.uuid4().hex[:8]}.bin"
    r_put = ctx.http_request(
        "PUT",
        ctx.url("aws-s3-advanced", key_path),
        headers={
            "Content-Encoding": "aws-chunked",
            "x-amz-content-sha256": wire.AWS_CHUNKED_UNSIGNED_TRAILER,
            "x-amz-decoded-content-length": str(len(payload)),
            "x-amz-trailer": "x-amz-checksum-crc32c",
            "x-amz-sdk-checksum-algorithm": "CRC32C",
        },
        body=framed,
        timeout=max(ctx.timeout, 30.0),
    )
    ctx.assert_status(r_put, 200, "S3 4MiB aws-chunked PUT")
    ctx.assert_header(r_put, "x-amz-checksum-crc32c", expected=expected_crc32c)
    r_get = ctx.http_request("GET", ctx.url("aws-s3-advanced", key_path), timeout=max(ctx.timeout, 30.0))
    ctx.assert_status(r_get, 200, "S3 4MiB GET")
    ctx.assert_eq(wire.sha256_hex(r_get.body), expected_sha256, "Downloaded 4MiB SHA-256 mismatch")


def _t2_f07_01(ctx: TestContext) -> None:
    url = ctx.url("secrets-config-kms", "/")
    body = json.dumps({"SecretId": ctx.env.get("E2E_SECRET_ID", "e2e/tenant-a-secret")})
    base_h = {"Content-Type": "application/x-amz-json-1.1", "X-Amz-Target": "secretsmanager.GetSecretValue"}
    r_a = ctx.http_request("POST", url, headers={**base_h, "X-Bridge-Actor-Token": _valid_test_oidc_jwt("tenant-a@corp.com")}, body=body)
    ctx.assert_status(r_a, 200, "Principal A authorized fetch")
    r_b = ctx.http_request("POST", url, headers={**base_h, "X-Bridge-Actor-Token": _valid_test_oidc_jwt("tenant-b-denied@corp.com")}, body=body)
    ctx.assert_status(r_b, (400, 403), "Principal B must be denied (no cross-principal cache bleed)")
    ctx.assert_in("AccessDeniedException", r_b.text())


def _t2_f07_02(ctx: TestContext) -> None:
    url = ctx.url("secrets-config-kms", "/")
    sid = ctx.env.get("E2E_SECRET_MUTABLE_ID", "e2e/mutable-secret")
    tok = _valid_test_oidc_jwt("secret-writer@corp.com")
    base_h = {"Content-Type": "application/x-amz-json-1.1", "X-Bridge-Actor-Token": tok}
    v1, v2 = f"v1-{uuid.uuid4().hex[:6]}", f"v2-{uuid.uuid4().hex[:6]}"
    ctx.assert_status(ctx.http_request("POST", url, headers={**base_h, "X-Amz-Target": "secretsmanager.PutSecretValue"}, body=json.dumps({"SecretId": sid, "SecretString": v1})), 200)
    r1 = ctx.http_request("POST", url, headers={**base_h, "X-Amz-Target": "secretsmanager.GetSecretValue"}, body=json.dumps({"SecretId": sid}))
    ctx.assert_status(r1, 200)
    ctx.assert_eq(r1.json().get("SecretString"), v1)
    ctx.assert_status(ctx.http_request("POST", url, headers={**base_h, "X-Amz-Target": "secretsmanager.PutSecretValue"}, body=json.dumps({"SecretId": sid, "SecretString": v2})), 200)
    r2 = ctx.http_request("POST", url, headers={**base_h, "X-Amz-Target": "secretsmanager.GetSecretValue"}, body=json.dumps({"SecretId": sid}))
    ctx.assert_status(r2, 200)
    ctx.assert_eq(r2.json().get("SecretString"), v2, "PutSecretValue must invalidate cache immediately")


def _t2_f07_03(ctx: TestContext) -> None:
    prefix = f"pool64-{uuid.uuid4().hex[:6]}"

    def _roundtrip(i: int) -> None:
        pk = f"{prefix}-{i}"
        rp = _ddb_rpc(ctx, "PutItem", {"TableName": _ddb_table(ctx), "Item": {"PK": {"S": pk}, "SK": {"S": "1"}, "idx": {"N": str(i)}}})
        ctx.assert_status(rp, 200, f"PutItem #{i}")
        rg = _ddb_rpc(ctx, "GetItem", {"TableName": _ddb_table(ctx), "Key": {"PK": {"S": pk}, "SK": {"S": "1"}}})
        ctx.assert_status(rg, 200, f"GetItem #{i}")
        ctx.assert_eq(((rg.json().get("Item") or {}).get("idx") or {}).get("N"), str(i), f"Item #{i}")

    with concurrent.futures.ThreadPoolExecutor(max_workers=16) as pool:
        futs = [pool.submit(_roundtrip, i) for i in range(64)]
        for f in futs:
            f.result()


def _t2_f07_04(ctx: TestContext) -> None:
    q_url = ctx.url("aws-sqs-sns", "/000000000000/orders")
    sqs_url = ctx.url("aws-sqs-sns", "/")
    ctx.assert_status(
        ctx.http_request("POST", sqs_url, headers={"Content-Type": "application/x-amz-json-1.0", "X-Amz-Target": "AmazonSQS.SendMessage"}, body=json.dumps({"QueueUrl": q_url, "MessageBody": "double-del"})),
        200,
    )
    r_recv = ctx.http_request(
        "POST",
        sqs_url,
        headers={"Content-Type": "application/x-amz-json-1.0", "X-Amz-Target": "AmazonSQS.ReceiveMessage"},
        body=json.dumps({"QueueUrl": q_url, "MaxNumberOfMessages": 1, "WaitTimeSeconds": 2}),
    )
    ctx.assert_status(r_recv, 200)
    msgs = r_recv.json().get("Messages") or []
    ctx.assert_true(len(msgs) >= 1, "Expected message for double-delete check")
    rh = msgs[0]["ReceiptHandle"]
    h_del = {"Content-Type": "application/x-amz-json-1.0", "X-Amz-Target": "AmazonSQS.DeleteMessage"}
    ctx.assert_status(ctx.http_request("POST", sqs_url, headers=h_del, body=json.dumps({"QueueUrl": q_url, "ReceiptHandle": rh})), 200)
    r_del2 = ctx.http_request("POST", sqs_url, headers=h_del, body=json.dumps({"QueueUrl": q_url, "ReceiptHandle": rh}))
    ctx.assert_status(r_del2, (200, 400), "Second DeleteMessage must not 500")
    r_m_leases = ctx.http_request("GET", ctx.url("aws-sqs-sns", "/metrics"))
    ctx.assert_status(r_m_leases, 200, "SQS /metrics after double delete")
    leases = _parse_prom_metric_sum(r_m_leases.text(), "gcp_bridge_active_leases", default=0.0)
    ctx.assert_true(leases >= 0.0, f"gcp_bridge_active_leases must never go negative: {leases}")


def _t2_f07_05(ctx: TestContext) -> None:
    pk = f"ss-vs-l-{uuid.uuid4().hex[:8]}"
    r_put = _ddb_rpc(
        ctx,
        "PutItem",
        {
            "TableName": _ddb_table(ctx),
            "Item": {
                "PK": {"S": pk},
                "SK": {"S": "1"},
                "as_set": {"SS": ["a", "b"]},
                "as_list": {"L": [{"S": "a"}, {"S": "b"}]},
            },
        },
    )
    ctx.assert_status(r_put, 200)
    r_get = _ddb_rpc(ctx, "GetItem", {"TableName": _ddb_table(ctx), "Key": {"PK": {"S": pk}, "SK": {"S": "1"}}})
    ctx.assert_status(r_get, 200)
    item = r_get.json().get("Item") or {}
    ctx.assert_eq(sorted(item.get("as_set", {}).get("SS", [])), ["a", "b"], "SS must round-trip as SS")
    ctx.assert_eq(item.get("as_list", {}).get("L"), [{"S": "a"}, {"S": "b"}], "L must round-trip as L")


# ===========================================================================
# F08 — 5-Language Stage 2 SDK Workspaces & Core (10 Tests: 5 T1 + 5 T2)
# ===========================================================================

def _run_py_sdk_snippet(ctx: TestContext, snippet: str, label: str) -> CmdResult:
    py_dir = ctx.require_dir("sdks", "python")
    core_src = ctx.require_dir("sdks", "python", "packages", "core", "src")
    cmd = ["uv", "run", "python", "-c", snippet] if shutil.which("uv") else [sys.executable, "-c", snippet]
    res = ctx.run_cmd(cmd, cwd=py_dir, env={"PYTHONPATH": str(core_src)}, timeout=max(ctx.timeout, 60.0))
    ctx.assert_exit_code(res, 0, label)
    return res


def _t1_f08_01(ctx: TestContext) -> None:
    ctx.require_file("sdks", "python", "pyproject.toml")
    core_toml = ctx.require_file("sdks", "python", "packages", "core", "pyproject.toml").read_text(encoding="utf-8")
    ctx.assert_in("cloud-migration-bridges-core", core_toml)
    py_dir = ctx.repo_path("sdks", "python")
    if shutil.which("uv"):
        res = ctx.run_cmd(["uv", "run", "pytest"], cwd=py_dir, timeout=max(ctx.timeout, 90.0))
    else:
        res = ctx.run_cmd([sys.executable, "-m", "pytest"], cwd=py_dir, timeout=max(ctx.timeout, 90.0))
    ctx.assert_exit_code(res, 0, "Python SDK core tests")

    snippet = (
        "import inspect\n"
        "import cloud_migration_bridges_core as core\n"
        "assert hasattr(core, 'SchemaMode')\n"
        "assert hasattr(core.SchemaMode, 'BILINGUAL_NATIVE')\n"
        "assert hasattr(core.SchemaMode, 'STRICT_ENVELOPE')\n"
        "assert hasattr(core, 'BridgeClient')\n"
        "assert hasattr(core.BridgeClient, 'native') or 'native' in dir(core.BridgeClient)\n"
        "assert hasattr(core.BridgeClient, 'with_audit_actor') or hasattr(core, 'with_audit_actor')\n"
    )
    _run_py_sdk_snippet(ctx, snippet, "Python core public API contract")


def _t1_f08_02(ctx: TestContext) -> None:
    ctx.require_file("sdks", "typescript", "pnpm-workspace.yaml")
    pkg = ctx.read_json("sdks", "typescript", "packages", "core", "package.json")
    ctx.assert_eq(pkg.get("name"), "@cloud-migration-bridges/core", "TS core package name")
    core_files = list(ctx.repo_path("sdks", "typescript", "packages", "core").rglob("*.ts"))
    ctx.assert_true(len(core_files) > 0, "TS core has no .ts source files")
    combined = "\n".join(f.read_text(encoding="utf-8", errors="ignore") for f in core_files)
    for sym in ("native", "withAuditActor", "SchemaMode", "BILINGUAL_NATIVE", "STRICT_ENVELOPE"):
        ctx.assert_in(sym, combined, f"TS core missing symbol {sym!r}")
    res = ctx.run_cmd(
        ["pnpm", "--dir", str(ctx.repo_path("sdks", "typescript")), "--filter", "@cloud-migration-bridges/core", "test"],
        timeout=max(ctx.timeout, 120.0),
    )
    ctx.assert_exit_code(res, 0, "TypeScript core pnpm test")


def _t1_f08_03(ctx: TestContext) -> None:
    root_pom = ctx.require_file("sdks", "java", "pom.xml").read_text(encoding="utf-8")
    ctx.assert_in("<module>core</module>", root_pom, "Java parent pom missing core module")
    ctx.assert_true("21" in root_pom, "Java parent pom must target Java 21")
    core_pom = ctx.require_file("sdks", "java", "core", "pom.xml").read_text(encoding="utf-8")
    ctx.assert_in("io.github.mdhedley", core_pom)
    ctx.assert_in("<artifactId>core</artifactId>", core_pom)
    java_files = list(ctx.repo_path("sdks", "java", "core", "src").rglob("*.java"))
    ctx.assert_true(len(java_files) > 0, "Java core missing .java files")
    combined = "\n".join(f.read_text(encoding="utf-8", errors="ignore") for f in java_files)
    for sym in ("nativeClient", "withAuditActor", "SchemaMode", "BILINGUAL_NATIVE", "STRICT_ENVELOPE"):
        ctx.assert_in(sym, combined, f"Java core missing symbol {sym!r}")
    res = ctx.run_cmd(
        ["mvn", "-B", "-q", "-f", str(ctx.repo_path("sdks", "java", "pom.xml")), "-pl", "core", "test"],
        timeout=max(ctx.timeout, 180.0),
    )
    ctx.assert_exit_code(res, 0, "Java core mvn test")


def _t1_f08_04(ctx: TestContext) -> None:
    dotnet_dir = ctx.require_dir("sdks", "dotnet")
    slns = list(dotnet_dir.glob("*.sln"))
    ctx.assert_true(len(slns) >= 1, "No .sln file under sdks/dotnet/")
    csproj = ctx.require_file("sdks", "dotnet", "src", "CloudMigrationBridges.Core", "CloudMigrationBridges.Core.csproj").read_text(encoding="utf-8")
    ctx.assert_in("net8.0", csproj, "C# core must target net8.0")
    cs_files = list(ctx.repo_path("sdks", "dotnet", "src", "CloudMigrationBridges.Core").rglob("*.cs"))
    ctx.assert_true(len(cs_files) > 0, "C# core missing .cs files")
    combined = "\n".join(f.read_text(encoding="utf-8", errors="ignore") for f in cs_files)
    for sym in ("NativeClient", "WithAuditActor", "SchemaMode", "BilingualNative", "StrictEnvelope"):
        ctx.assert_true(
            sym in combined or sym.upper() in combined,
            f"C# core missing symbol {sym!r}",
        )
    res = ctx.run_cmd(["dotnet", "test", "--nologo"], cwd=dotnet_dir, timeout=max(ctx.timeout, 180.0))
    ctx.assert_exit_code(res, 0, "C#/.NET core dotnet test")


def _t1_f08_05(ctx: TestContext) -> None:
    go_core = ctx.require_dir("sdks", "go", "core")
    gomod = ctx.require_file("sdks", "go", "core", "go.mod").read_text(encoding="utf-8")
    ctx.assert_in("module github.com/mdhedley/cloud-migration-bridges/sdks/go/core", gomod)
    ctx.assert_in("go 1.24", gomod)
    doc = ctx.run_cmd(["go", "doc", "-all", "."], cwd=go_core, timeout=max(ctx.timeout, 60.0))
    ctx.assert_exit_code(doc, 0, "go doc sdks/go/core")
    for sym in ("Native", "WithAuditActor", "SchemaMode"):
        ctx.assert_in(sym, doc.stdout, f"Go core missing exported symbol {sym!r}")
    res = ctx.run_cmd(["go", "test", "-race", "./..."], cwd=go_core, timeout=max(ctx.timeout, 120.0))
    ctx.assert_exit_code(res, 0, "Go core go test -race")


def _t2_f08_01(ctx: TestContext) -> None:
    sdk_dirs = [
        ctx.require_dir("sdks", "python", "packages", "core"),
        ctx.require_dir("sdks", "typescript", "packages", "core"),
        ctx.require_dir("sdks", "java", "core"),
        ctx.require_dir("sdks", "dotnet", "src", "CloudMigrationBridges.Core"),
        ctx.require_dir("sdks", "go", "core"),
    ]
    forbidden = re.compile(
        r'(import\s+"C"|\bctypes\b|\bcffi\b|ffi-napi|node-gyp|\bkoffi\b|com\.sun\.jna|System\.loadLibrary|\[DllImport)'
    )
    for d in sdk_dirs:
        scanned = 0
        for p in d.rglob("*"):
            if not p.is_file() or p.suffix not in (".py", ".ts", ".js", ".java", ".cs", ".go"):
                continue
            if "test" in p.name.lower() or "node_modules" in p.parts:
                continue
            scanned += 1
            txt = p.read_text(encoding="utf-8", errors="ignore")
            m = forbidden.search(txt)
            if m:
                ctx.fail(f"Forbidden FFI/Cgo pattern {m.group(0)!r} found in {p.relative_to(ctx.repo_root)}")
        ctx.assert_true(
            scanned >= 1,
            f"SDK core dir {d.relative_to(ctx.repo_root)} contains 0 source files to scan",
        )


def _run_go_core_schema_mode_check(ctx: TestContext) -> None:
    go_core = ctx.require_dir("sdks", "go", "core").resolve()
    with tempfile.TemporaryDirectory(prefix="e2e-go-schemamode-") as tmp:
        tmp_path = Path(tmp)
        (tmp_path / "go.mod").write_text(
            "module schemamodecheck\n\n"
            "go 1.24.0\n\n"
            "require github.com/mdhedley/cloud-migration-bridges/sdks/go/core v0.0.0\n\n"
            f"replace github.com/mdhedley/cloud-migration-bridges/sdks/go/core => {go_core}\n",
            encoding="utf-8",
        )
        (tmp_path / "main.go").write_text(
            "package main\n\n"
            'import (\n\t"fmt"\n\t"os"\n\t"github.com/mdhedley/cloud-migration-bridges/sdks/go/core"\n)\n\n'
            "func fail(msg string) { fmt.Fprintln(os.Stderr, msg); os.Exit(1) }\n\n"
            "func main() {\n"
            '\tm, err := core.ParseSchemaMode("")\n'
            "\tif err != nil || m != core.BilingualNative {\n"
            '\t\tfail(fmt.Sprintf("empty ParseSchemaMode got (%q, %v)", m, err))\n'
            "\t}\n"
            '\tm, err = core.SchemaModeFromLookup(func(string) (string, bool) { return "", false })\n'
            "\tif err != nil || m != core.BilingualNative {\n"
            '\t\tfail(fmt.Sprintf("default SchemaModeFromLookup got (%q, %v)", m, err))\n'
            "\t}\n"
            '\tm, err = core.ParseSchemaMode("STRICT_ENVELOPE")\n'
            "\tif err != nil || m != core.StrictEnvelope {\n"
            '\t\tfail(fmt.Sprintf("STRICT_ENVELOPE ParseSchemaMode got (%q, %v)", m, err))\n'
            "\t}\n"
            '\tif _, err = core.ParseSchemaMode("INVALID_MODE"); err == nil {\n'
            '\t\tfail("expected error for ParseSchemaMode(INVALID_MODE)")\n'
            "\t}\n"
            '\tif _, err = core.SchemaModeFromLookup(func(k string) (string, bool) {\n'
            '\t\tif k == core.EnvSchemaMode { return "INVALID_MODE", true }\n'
            '\t\treturn "", false\n'
            "\t}); err == nil {\n"
            '\t\tfail("expected error for SchemaModeFromLookup(SCHEMA_MODE=INVALID_MODE)")\n'
            "\t}\n"
            "}\n",
            encoding="utf-8",
        )
        res = ctx.run_cmd(
            ["go", "run", "."],
            cwd=tmp_path,
            env={"GOWORK": "off", "GOTOOLCHAIN": "local"},
            timeout=max(ctx.timeout, 120.0),
        )
        ctx.assert_exit_code(res, 0, "Go SchemaMode default & invalid rejection")


def _run_ts_core_schema_mode_check(ctx: TestContext) -> None:
    ts_root = ctx.require_dir("sdks", "typescript").resolve()
    if not (ts_root / "node_modules").is_dir():
        inst = ctx.run_cmd(
            ["pnpm", "install", "--frozen-lockfile"],
            cwd=ts_root,
            timeout=max(ctx.timeout, 180.0),
        )
        ctx.assert_exit_code(inst, 0, "TypeScript workspace pnpm install")
    dist_entry = ts_root / "packages" / "core" / "dist" / "index.js"
    if not dist_entry.is_file():
        bld = ctx.run_cmd(
            ["pnpm", "--filter", "@cloud-migration-bridges/core", "build"],
            cwd=ts_root,
            timeout=max(ctx.timeout, 120.0),
        )
        ctx.assert_exit_code(bld, 0, "TypeScript core build")
    ctx.assert_true(dist_entry.is_file(), f"Missing built TS core module: {dist_entry}")
    snippet = (
        "import assert from 'node:assert/strict';\n"
        "import { pathToFileURL } from 'node:url';\n"
        f"const core = await import(pathToFileURL({str(dist_entry)!r}).href);\n"
        "assert.equal(core.parseSchemaMode(undefined), core.SchemaMode.BILINGUAL_NATIVE);\n"
        "assert.equal(core.parseSchemaMode(''), core.SchemaMode.BILINGUAL_NATIVE);\n"
        "assert.equal(core.schemaModeFromEnv({}), core.SchemaMode.BILINGUAL_NATIVE);\n"
        "assert.equal(core.parseSchemaMode('STRICT_ENVELOPE'), core.SchemaMode.STRICT_ENVELOPE);\n"
        "assert.throws(() => core.parseSchemaMode('INVALID_MODE'));\n"
        "assert.throws(() => core.schemaModeFromEnv({ SCHEMA_MODE: 'INVALID_MODE' }));\n"
    )
    res = ctx.run_cmd(
        ["node", "--input-type=module", "-e", snippet],
        cwd=ts_root,
        timeout=max(ctx.timeout, 60.0),
    )
    ctx.assert_exit_code(res, 0, "TypeScript SchemaMode default & invalid rejection")


def _run_java_core_schema_mode_check(ctx: TestContext) -> None:
    java_root = ctx.require_dir("sdks", "java").resolve()
    core_classes = java_root / "core" / "target" / "classes"
    schema_cls = core_classes / "io" / "github" / "mdhedley" / "cloudmigrationbridges" / "core" / "SchemaMode.class"
    if not schema_cls.is_file():
        bld = ctx.run_cmd(
            ["mvn", "-B", "-q", "-f", str(java_root / "pom.xml"), "-pl", "core", "compile"],
            cwd=java_root,
            timeout=max(ctx.timeout, 180.0),
        )
        ctx.assert_exit_code(bld, 0, "Java core mvn compile")
    ctx.assert_true(schema_cls.is_file(), f"Missing compiled Java SchemaMode.class: {schema_cls}")
    with tempfile.TemporaryDirectory(prefix="e2e-java-schemamode-") as tmp:
        tmp_path = Path(tmp)
        src = tmp_path / "SchemaModeCheck.java"
        src.write_text(
            "import io.github.mdhedley.cloudmigrationbridges.core.SchemaMode;\n"
            "public final class SchemaModeCheck {\n"
            "    public static void main(String[] args) {\n"
            "        if (SchemaMode.parse(null) != SchemaMode.BILINGUAL_NATIVE) throw new AssertionError(\"null default\");\n"
            "        if (SchemaMode.parse(\"\") != SchemaMode.BILINGUAL_NATIVE) throw new AssertionError(\"empty default\");\n"
            "        if (SchemaMode.fromEnv(k -> null) != SchemaMode.BILINGUAL_NATIVE) throw new AssertionError(\"env default\");\n"
            "        if (SchemaMode.parse(\"STRICT_ENVELOPE\") != SchemaMode.STRICT_ENVELOPE) throw new AssertionError(\"strict parse\");\n"
            "        boolean rejectedParse = false;\n"
            "        try { SchemaMode.parse(\"INVALID_MODE\"); } catch (IllegalArgumentException ex) { rejectedParse = true; }\n"
            "        if (!rejectedParse) throw new AssertionError(\"parse did not reject INVALID_MODE\");\n"
            "        boolean rejectedEnv = false;\n"
            "        try {\n"
            "            SchemaMode.fromEnv(k -> \"SCHEMA_MODE\".equals(k) ? \"INVALID_MODE\" : null);\n"
            "        } catch (IllegalArgumentException ex) {\n"
            "            rejectedEnv = true;\n"
            "        }\n"
            "        if (!rejectedEnv) throw new AssertionError(\"fromEnv did not reject INVALID_MODE\");\n"
            "    }\n"
            "}\n",
            encoding="utf-8",
        )
        comp = ctx.run_cmd(
            ["javac", "-cp", str(core_classes), str(src)],
            cwd=tmp_path,
            timeout=max(ctx.timeout, 60.0),
        )
        ctx.assert_exit_code(comp, 0, "Java SchemaMode snippet javac")
        run_res = ctx.run_cmd(
            ["java", "-cp", f"{tmp_path}{':'}{core_classes}", "SchemaModeCheck"],
            cwd=tmp_path,
            timeout=max(ctx.timeout, 60.0),
        )
        ctx.assert_exit_code(run_res, 0, "Java SchemaMode default & invalid rejection")


def _run_dotnet_core_schema_mode_check(ctx: TestContext) -> None:
    dotnet_root = ctx.require_dir("sdks", "dotnet").resolve()
    core_csproj = ctx.require_file("sdks", "dotnet", "src", "CloudMigrationBridges.Core", "CloudMigrationBridges.Core.csproj").resolve()
    core_dll = (
        dotnet_root
        / "src"
        / "CloudMigrationBridges.Core"
        / "bin"
        / "Release"
        / "net8.0"
        / "CloudMigrationBridges.Core.dll"
    )
    if not core_dll.is_file():
        bld = ctx.run_cmd(
            ["dotnet", "build", str(core_csproj), "--configuration", "Release", "--nologo"],
            cwd=dotnet_root,
            timeout=max(ctx.timeout, 180.0),
        )
        ctx.assert_exit_code(bld, 0, "C#/.NET core dotnet build")
    ctx.assert_true(core_dll.is_file(), f"Missing built .NET core assembly: {core_dll}")
    with tempfile.TemporaryDirectory(prefix="e2e-dotnet-schemamode-") as tmp:
        tmp_path = Path(tmp)
        (tmp_path / "SchemaModeCheck.csproj").write_text(
            "<Project Sdk=\"Microsoft.NET.Sdk\">\n"
            "  <PropertyGroup>\n"
            "    <OutputType>Exe</OutputType>\n"
            "    <TargetFramework>net8.0</TargetFramework>\n"
            "    <ImplicitUsings>enable</ImplicitUsings>\n"
            "    <Nullable>enable</Nullable>\n"
            "  </PropertyGroup>\n"
            "  <ItemGroup>\n"
            "    <Reference Include=\"CloudMigrationBridges.Core\">\n"
            f"      <HintPath>{core_dll}</HintPath>\n"
            "    </Reference>\n"
            "  </ItemGroup>\n"
            "</Project>\n",
            encoding="utf-8",
        )
        (tmp_path / "Program.cs").write_text(
            "using CloudMigrationBridges.Core;\n\n"
            "void Assert(bool cond, string msg) { if (!cond) throw new InvalidOperationException(msg); }\n\n"
            "Assert(SchemaModeExtensions.ParseSchemaMode(null) == SchemaMode.BilingualNative, \"null default\");\n"
            "Assert(SchemaModeExtensions.ParseSchemaMode(\"\") == SchemaMode.BilingualNative, \"empty default\");\n"
            "Assert(SchemaModeExtensions.FromEnvironment(_ => null) == SchemaMode.BilingualNative, \"env default\");\n"
            "Assert(SchemaModeExtensions.ParseSchemaMode(\"STRICT_ENVELOPE\") == SchemaMode.StrictEnvelope, \"strict parse\");\n\n"
            "bool rejectedParse = false;\n"
            "try { SchemaModeExtensions.ParseSchemaMode(\"INVALID_MODE\"); } catch (ArgumentException) { rejectedParse = true; }\n"
            "Assert(rejectedParse, \"ParseSchemaMode did not reject INVALID_MODE\");\n\n"
            "bool rejectedEnv = false;\n"
            "try { SchemaModeExtensions.FromEnvironment(k => k == \"SCHEMA_MODE\" ? \"INVALID_MODE\" : null); } catch (ArgumentException) { rejectedEnv = true; }\n"
            "Assert(rejectedEnv, \"FromEnvironment did not reject INVALID_MODE\");\n",
            encoding="utf-8",
        )
        res = ctx.run_cmd(
            ["dotnet", "run", "--project", str(tmp_path / "SchemaModeCheck.csproj"), "--configuration", "Release", "--nologo"],
            cwd=tmp_path,
            timeout=max(ctx.timeout, 120.0),
        )
        ctx.assert_exit_code(res, 0, "C#/.NET SchemaMode default & invalid rejection")


def _t2_f08_02(ctx: TestContext) -> None:
    py_check = (
        "from cloud_migration_bridges.core import SchemaMode, parse_schema_mode, schema_mode_from_env\n"
        "import cloud_migration_bridges_core as core_alias\n"
        "assert core_alias.SchemaMode is SchemaMode\n"
        "assert parse_schema_mode(None) == SchemaMode.BILINGUAL_NATIVE\n"
        "assert parse_schema_mode('') == SchemaMode.BILINGUAL_NATIVE\n"
        "assert schema_mode_from_env({}) == SchemaMode.BILINGUAL_NATIVE\n"
        "assert parse_schema_mode('STRICT_ENVELOPE') == SchemaMode.STRICT_ENVELOPE\n"
        "for fn, arg in (\n"
        "    (SchemaMode, 'INVALID_MODE'),\n"
        "    (parse_schema_mode, 'INVALID_MODE'),\n"
        "    (schema_mode_from_env, {'SCHEMA_MODE': 'INVALID_MODE'}),\n"
        "):\n"
        "    rejected = False\n"
        "    try:\n"
        "        fn(arg)\n"
        "    except ValueError:\n"
        "        rejected = True\n"
        "    assert rejected, f'Expected ValueError for {fn.__name__}({arg!r})'\n"
    )
    _run_py_sdk_snippet(ctx, py_check, "Python SchemaMode default & invalid rejection")
    _run_go_core_schema_mode_check(ctx)
    _run_ts_core_schema_mode_check(ctx)
    _run_java_core_schema_mode_check(ctx)
    _run_dotnet_core_schema_mode_check(ctx)


def _t2_f08_03(ctx: TestContext) -> None:
    secret_sig = "SuperSecretSignatureSegmentXYZ999"
    fake_jwt = f"eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJhbGljZSJ9.{secret_sig}"
    py_check = (
        "import cloud_migration_bridges_core as core\n"
        f"tok = {fake_jwt!r}\n"
        f"sig = {secret_sig!r}\n"
        "fn = getattr(core, 'with_audit_actor', None) or getattr(core.BridgeClient, 'with_audit_actor', None)\n"
        "assert fn is not None, 'with_audit_actor missing'\n"
        "checked = False\n"
        "actor_cls = getattr(core, 'AuditActor', None)\n"
        "if actor_cls is not None:\n"
        "    a = actor_cls(oidc_token=tok, reason='test')\n"
        "    assert sig not in repr(a) and sig not in str(a), 'AuditActor leaked raw JWT signature'\n"
        "    checked = True\n"
        "if not checked and callable(getattr(core, 'with_audit_actor', None)):\n"
        "    ctx_obj = core.with_audit_actor(oidc_token=tok, reason='test')\n"
        "    assert sig not in repr(ctx_obj) and sig not in str(ctx_obj), 'with_audit_actor leaked raw JWT signature'\n"
        "    checked = True\n"
        "assert checked, 'No inspectable AuditActor or top-level with_audit_actor found to verify redaction'\n"
    )
    _run_py_sdk_snippet(ctx, py_check, "Python audit actor secret redaction")


def _t2_f08_04(ctx: TestContext) -> None:
    lang_roots = {
        "python": ctx.require_dir("sdks", "python", "packages", "core"),
        "typescript": ctx.require_dir("sdks", "typescript", "packages", "core"),
        "java": ctx.require_dir("sdks", "java", "core"),
        "dotnet": ctx.require_dir("sdks", "dotnet"),
        "go": ctx.require_dir("sdks", "go", "core"),
    }
    for lang, root in lang_roots.items():
        test_files = [
            p
            for p in root.rglob("*")
            if p.is_file()
            and ("test" in p.name.lower() or "spec" in p.name.lower())
            and p.suffix in (".py", ".ts", ".js", ".java", ".cs", ".go")
            and "node_modules" not in p.parts
        ]
        ctx.assert_true(len(test_files) >= 1, f"{lang} SDK core has 0 test files")
        combined = "\n".join(p.read_text(encoding="utf-8", errors="ignore") for p in test_files)
        ctx.assert_true(
            "vectors" in combined.lower() or "golden" in combined.lower() or "audit" in combined.lower(),
            f"{lang} SDK core tests appear empty/unwired to vectors or audit contracts",
        )


def _t2_f08_05(ctx: TestContext) -> None:
    manifests = [
        ctx.require_file("sdks", "python", "packages", "core", "pyproject.toml"),
        ctx.require_file("sdks", "typescript", "packages", "core", "package.json"),
        ctx.require_file("sdks", "java", "core", "pom.xml"),
        ctx.require_file("sdks", "dotnet", "src", "CloudMigrationBridges.Core", "CloudMigrationBridges.Core.csproj"),
        ctx.require_file("sdks", "go", "core", "go.mod"),
    ]
    heavy_sdks = re.compile(
        r"(google-cloud-spanner|google-cloud-bigtable|google-cloud-firestore|google-cloud-pubsub|google-cloud-storage|"
        r"@google-cloud/(spanner|bigtable|firestore|pubsub|storage)|"
        r"cloud\.google\.com/go/(spanner|bigtable|firestore|pubsub|storage)|"
        r"Google\.Cloud\.(Spanner|Bigtable|Firestore|PubSub|Storage))"
    )
    for m in manifests:
        txt = m.read_text(encoding="utf-8", errors="ignore")
        hit = heavy_sdks.search(txt)
        if hit:
            ctx.fail(f"SDK core manifest {m.relative_to(ctx.repo_root)} pulls heavy data-plane SDK: {hit.group(0)!r}")


# ===========================================================================
# F09 — Composable Terraform Base terraform/modules/_shared (10 Tests)
# ===========================================================================

def _tf_hermetic_env(ctx: TestContext) -> dict[str, str]:
    env = dict(ctx.env)
    env["GOOGLE_APPLICATION_CREDENTIALS"] = ""
    env["GOOGLE_OAUTH_ACCESS_TOKEN"] = ""
    env["CLOUDSDK_AUTH_CREDENTIAL_FILE_OVERRIDE"] = ""
    env["TF_IN_AUTOMATION"] = "1"
    return env


def _tf_copy_and_init(ctx: TestContext, tmp_dir: Path) -> Path:
    src = ctx.require_dir("terraform", "modules", "_shared")
    dst = tmp_dir / "_shared"
    shutil.copytree(src, dst, ignore=shutil.ignore_patterns(".terraform", "*.tfstate*"))
    r_init = ctx.run_cmd(
        ["terraform", "init", "-backend=false", "-input=false", "-no-color"],
        cwd=dst,
        env=_tf_hermetic_env(ctx),
        timeout=max(ctx.timeout, 60.0),
    )
    ctx.assert_exit_code(r_init, 0, "terraform init _shared")
    r_val = ctx.run_cmd(
        ["terraform", "validate", "-no-color"],
        cwd=dst,
        env=_tf_hermetic_env(ctx),
        timeout=max(ctx.timeout, 60.0),
    )
    ctx.assert_exit_code(r_val, 0, "terraform validate _shared")
    return dst


def _tf_run_dynamic_test(ctx: TestContext, hcl_content: str, label: str) -> CmdResult:
    with tempfile.TemporaryDirectory(prefix="e2e-f09-tf-") as tmp:
        dst = _tf_copy_and_init(ctx, Path(tmp))
        test_file = dst / "e2e_dynamic.tftest.hcl"
        test_file.write_text(hcl_content, encoding="utf-8")
        return ctx.run_cmd(
            ["terraform", "test", "-filter=e2e_dynamic.tftest.hcl", "-no-color"],
            cwd=dst,
            env=_tf_hermetic_env(ctx),
            timeout=max(ctx.timeout, 60.0),
        )


def _tf_assert_validation_failure(
    ctx: TestContext,
    res: CmdResult,
    expected_tokens: tuple[str, ...],
    label: str,
) -> None:
    ctx.assert_ne(res.returncode, 0, f"{label}: Terraform must reject invalid configuration")
    combined = (res.stdout + "\n" + res.stderr).strip()
    low = combined.lower()
    ctx.assert_true(
        any(
            marker in low
            for marker in (
                "invalid value for variable",
                "precondition failed",
                "checked by the validation rule",
                "custom condition",
            )
        ),
        f"{label}: expected Terraform validation/precondition error (not syntax/runtime error); got:\n{combined[:500]}",
    )
    ctx.assert_true(
        any(tok in low for tok in expected_tokens),
        f"{label}: validation error must reference {expected_tokens!r}; got:\n{combined[:500]}",
    )


def _t1_f09_01(ctx: TestContext) -> None:
    shared_dir = ctx.require_dir("terraform", "modules", "_shared")
    for fname in ("variables.tf", "main.tf", "outputs.tf"):
        ctx.require_file("terraform", "modules", "_shared", fname)
    tests_dir = ctx.require_dir("terraform", "modules", "_shared", "tests")
    ctx.assert_true(len(list(tests_dir.glob("*.tftest.hcl"))) >= 1, "Missing tests/*.tftest.hcl in _shared")
    r_fmt = ctx.run_cmd(["terraform", "fmt", "-check", "-diff", str(shared_dir)])
    ctx.assert_exit_code(r_fmt, 0, "terraform fmt -check _shared")
    with tempfile.TemporaryDirectory(prefix="e2e-f09-val-") as tmp:
        dst = _tf_copy_and_init(ctx, Path(tmp))
        r_val = ctx.run_cmd(["terraform", "validate", "-json"], cwd=dst, env=_tf_hermetic_env(ctx))
        ctx.assert_exit_code(r_val, 0, "terraform validate _shared")
        ctx.assert_eq(json.loads(r_val.stdout).get("valid"), True, "terraform validate valid==true")


def _t1_f09_02(ctx: TestContext) -> None:
    tests_dir = ctx.require_dir("terraform", "modules", "_shared", "tests")
    hcl = "\n".join(p.read_text(encoding="utf-8") for p in tests_dir.glob("*.tftest.hcl"))
    ctx.assert_in('mock_provider "google"', hcl, "_shared tests must use mock_provider \"google\"")
    with tempfile.TemporaryDirectory(prefix="e2e-f09-test-") as tmp:
        dst = _tf_copy_and_init(ctx, Path(tmp))
        r_test = ctx.run_cmd(["terraform", "test", "-no-color"], cwd=dst, env=_tf_hermetic_env(ctx), timeout=max(ctx.timeout, 60.0))
        ctx.assert_exit_code(r_test, 0, "terraform test _shared")
        ctx.assert_in("passed", r_test.stdout.lower())
        ctx.assert_in("0 failed", r_test.stdout.lower())


def _t1_f09_03(ctx: TestContext) -> None:
    vars_txt = ctx.require_file("terraform", "modules", "_shared", "variables.tf").read_text(encoding="utf-8")
    required_vars = (
        "project_id",
        "region",
        "name_prefix",
        "deployment_topology",
        "auth_mode",
        "workforce_identity_pool_id",
        "oidc_jwks_uri",
        "oidc_issuer",
        "sts_session_kms_key_id",
        "audit_profile",
        "immutable_audit_retention_days",
        "backend_profile",
        "schema_mode",
        "auto_provision_dev",
        "workload_sa_email",
        "bridge_image_tag",
        "vpc_network_id",
        "labels",
    )
    for var in required_vars:
        ctx.assert_true(
            bool(re.search(rf'variable\s+"{re.escape(var)}"', vars_txt)),
            f"_shared/variables.tf missing canonical variable {var!r}",
        )
    for default_val in ('"sidecar_spec"', '"FEDERATED_PRINCIPAL"', '"mutations_and_denials"', '"BILINGUAL_NATIVE"'):
        ctx.assert_in(default_val, vars_txt, f"_shared/variables.tf missing default {default_val}")


def _t1_f09_04(ctx: TestContext) -> None:
    outs_txt = ctx.require_file("terraform", "modules", "_shared", "outputs.tf").read_text(encoding="utf-8")
    for out_name in (
        "app_env_vars",
        "cloud_run_sidecar_container",
        "k8s_native_sidecar_spec",
        "internal_service_uri",
        "stage2_sdk_config",
        "gcp_resource_ids",
    ):
        ctx.assert_true(
            bool(re.search(rf'output\s+"{re.escape(out_name)}"', outs_txt)),
            f"_shared/outputs.tf missing output {out_name!r}",
        )
    hcl = """
mock_provider "google" {}
run "sidecar_spec_rendering" {
  command = plan
  variables {
    project_id          = "e2e-proj"
    region              = "us-central1"
    name_prefix         = "e2e"
    deployment_topology = "sidecar_spec"
    auth_mode           = "FEDERATED_PRINCIPAL"
    backend_profile     = "firestore-native"
    workload_sa_email   = "sa@e2e-proj.iam.gserviceaccount.com"
  }
  assert {
    condition     = output.cloud_run_sidecar_container != null
    error_message = "cloud_run_sidecar_container must be non-null in sidecar_spec topology"
  }
  assert {
    condition     = output.k8s_native_sidecar_spec != null
    error_message = "k8s_native_sidecar_spec must be non-null in sidecar_spec topology"
  }
  assert {
    condition     = output.internal_service_uri == null
    error_message = "internal_service_uri must be null in sidecar_spec topology"
  }
}
"""
    res = _tf_run_dynamic_test(ctx, hcl, "sidecar_spec")
    ctx.assert_exit_code(res, 0, "sidecar_spec dynamic terraform test")


def _t1_f09_05(ctx: TestContext) -> None:
    hcl = """
mock_provider "google" {}
run "resources_only_stage2" {
  command = plan
  variables {
    project_id          = "e2e-proj"
    region              = "us-central1"
    name_prefix         = "e2e"
    deployment_topology = "resources_only"
    auth_mode           = "FEDERATED_PRINCIPAL"
    backend_profile     = "firestore-native"
    workload_sa_email   = "sa@e2e-proj.iam.gserviceaccount.com"
  }
  assert {
    condition     = output.cloud_run_sidecar_container == null && output.internal_service_uri == null
    error_message = "resources_only must omit sidecar and internal URI"
  }
  assert {
    condition     = output.stage2_sdk_config != null
    error_message = "resources_only must emit stage2_sdk_config"
  }
}
"""
    res = _tf_run_dynamic_test(ctx, hcl, "resources_only")
    ctx.assert_exit_code(res, 0, "resources_only dynamic terraform test")


def _t2_f09_01(ctx: TestContext) -> None:
    hcl = """
mock_provider "google" {}
run "reject_internal_passthrough" {
  command = plan
  variables {
    project_id          = "e2e-proj"
    region              = "us-central1"
    name_prefix         = "e2e"
    deployment_topology = "cloud_run_internal"
    auth_mode           = "WORKLOAD_PASSTHROUGH"
    vpc_network_id      = "projects/e2e-proj/global/networks/vpc"
    backend_profile     = "firestore-native"
    workload_sa_email   = "sa@e2e-proj.iam.gserviceaccount.com"
  }
}
"""
    res = _tf_run_dynamic_test(ctx, hcl, "reject cloud_run_internal + WORKLOAD_PASSTHROUGH")
    _tf_assert_validation_failure(
        ctx,
        res,
        ("passthrough", "workload_passthrough", "cloud_run_internal"),
        "reject cloud_run_internal + WORKLOAD_PASSTHROUGH",
    )


def _t2_f09_02(ctx: TestContext) -> None:
    invalid_cases = (
        ("topology", "deployment_topology", 'deployment_topology = "public_internet"'),
        ("auth", "auth_mode", 'auth_mode = "ANONYMOUS"'),
        ("audit", "audit_profile", 'audit_profile = "debug_all"'),
        ("schema", "schema_mode", 'schema_mode = "LEGACY_BLOB"'),
    )
    for label, var_name, override in invalid_cases:
        hcl = f"""
mock_provider "google" {{}}
run "invalid_{label}" {{
  command = plan
  variables {{
    project_id        = "e2e-proj"
    region            = "us-central1"
    name_prefix       = "e2e"
    backend_profile   = "firestore-native"
    workload_sa_email = "sa@e2e-proj.iam.gserviceaccount.com"
    {override}
  }}
  expect_failures = [var.{var_name}]
}}
"""
        res = _tf_run_dynamic_test(ctx, hcl, f"invalid {label}")
        ctx.assert_exit_code(res, 0, f"Terraform expect_failures[var.{var_name}] for {override}")
        ctx.assert_in("1 passed", res.stdout.lower(), f"invalid {label} passed summary")
        ctx.assert_in("0 failed", res.stdout.lower(), f"invalid {label} failed summary")


def _t2_f09_03(ctx: TestContext) -> None:
    hcl_missing_vpc = """
mock_provider "google" {}
run "internal_missing_vpc" {
  command = plan
  variables {
    project_id          = "e2e-proj"
    region              = "us-central1"
    name_prefix         = "e2e"
    deployment_topology = "cloud_run_internal"
    auth_mode           = "FEDERATED_PRINCIPAL"
    vpc_network_id      = null
    backend_profile     = "firestore-native"
    workload_sa_email   = "sa@e2e-proj.iam.gserviceaccount.com"
  }
}
"""
    r_bad = _tf_run_dynamic_test(ctx, hcl_missing_vpc, "cloud_run_internal missing vpc")
    _tf_assert_validation_failure(
        ctx,
        r_bad,
        ("vpc_network_id", "vpc", "cloud_run_internal"),
        "cloud_run_internal missing vpc_network_id",
    )

    hcl_ok = """
mock_provider "google" {}
run "internal_with_vpc" {
  command = plan
  variables {
    project_id          = "e2e-proj"
    region              = "us-central1"
    name_prefix         = "e2e"
    deployment_topology = "cloud_run_internal"
    auth_mode           = "FEDERATED_PRINCIPAL"
    vpc_network_id      = "projects/e2e-proj/global/networks/vpc"
    backend_profile     = "firestore-native"
    workload_sa_email   = "sa@e2e-proj.iam.gserviceaccount.com"
  }
  assert {
    condition     = output.internal_service_uri != null
    error_message = "cloud_run_internal with vpc_network_id must expose internal_service_uri"
  }
}
"""
    r_ok = _tf_run_dynamic_test(ctx, hcl_ok, "cloud_run_internal with vpc")
    ctx.assert_exit_code(r_ok, 0, "cloud_run_internal with vpc_network_id")


def _t2_f09_04(ctx: TestContext) -> None:
    hcl_ok = """
mock_provider "google" {}
run "compliance_strict_ok" {
  command = plan
  variables {
    project_id                     = "e2e-proj"
    region                         = "us-central1"
    name_prefix                    = "e2e"
    audit_profile                  = "compliance_strict"
    immutable_audit_retention_days = 2555
    backend_profile                = "firestore-native"
    workload_sa_email              = "sa@e2e-proj.iam.gserviceaccount.com"
  }
}
"""
    ctx.assert_exit_code(_tf_run_dynamic_test(ctx, hcl_ok, "compliance_strict 2555"), 0)
    hcl_bad = """
mock_provider "google" {}
run "retention_zero_invalid" {
  command = plan
  variables {
    project_id                     = "e2e-proj"
    region                         = "us-central1"
    name_prefix                    = "e2e"
    audit_profile                  = "compliance_strict"
    immutable_audit_retention_days = 0
    backend_profile                = "firestore-native"
    workload_sa_email              = "sa@e2e-proj.iam.gserviceaccount.com"
  }
}
"""
    r_bad = _tf_run_dynamic_test(ctx, hcl_bad, "retention 0")
    _tf_assert_validation_failure(
        ctx,
        r_bad,
        ("retention", "immutable_audit_retention_days", "compliance_strict"),
        "immutable_audit_retention_days=0",
    )


def _t2_f09_05(ctx: TestContext) -> None:
    hcl = """
mock_provider "google" {}
run "labels_and_safe_defaults" {
  command = plan
  variables {
    project_id        = "e2e-proj"
    region            = "us-central1"
    name_prefix       = "e2e"
    backend_profile   = "firestore-native"
    workload_sa_email = "sa@e2e-proj.iam.gserviceaccount.com"
    labels            = { env = "prod", cost_center = "cc42" }
  }
  assert {
    condition     = output.stage2_sdk_config != null
    error_message = "stage2_sdk_config missing"
  }
}
"""
    ctx.assert_exit_code(_tf_run_dynamic_test(ctx, hcl, "labels propagation"), 0)
    main_tf = ctx.require_file("terraform", "modules", "_shared", "main.tf").read_text(encoding="utf-8")
    ctx.assert_in("AUTO_PROVISION_DEV", main_tf, "_shared/main.tf must wire AUTO_PROVISION_DEV")


# ===========================================================================
# F10 — Layer 1/2 Conformance Harness & mockgcp (10 Tests: 5 T1 + 5 T2)
# ===========================================================================

def _t1_f10_01(ctx: TestContext) -> None:
    compose = ctx.require_file("conformance", "emulators", "docker-compose.emulators.yml").read_text(encoding="utf-8")
    low = compose.lower()
    for emu in ("firestore", "spanner", "bigtable", "pubsub", "fake-gcs-server"):
        ctx.assert_in(emu, low, f"docker-compose.emulators.yml missing emulator {emu!r}")
    ctx.assert_in("ports:", low, "docker-compose.emulators.yml missing port mappings")
    ctx.assert_not_in("BEGIN PRIVATE KEY", compose, "Must never embed hardcoded GCP credentials")


def _t1_f10_02(ctx: TestContext) -> None:
    r_h = ctx.http_request("GET", ctx.url("mockgcp", "/healthz/ready"))
    if r_h.status == 404:
        r_h = ctx.http_request("GET", ctx.url("mockgcp", "/healthz"))
    ctx.assert_status(r_h, 200, "mockgcp health")

    r_tok = ctx.http_request(
        "POST",
        ctx.url("mockgcp", "/v1/token"),
        headers={"Content-Type": "application/json"},
        body=json.dumps(
            {
                "grant_type": "urn:ietf:params:oauth:grant-type:token-exchange",
                "subject_token": _valid_test_oidc_jwt("sts-e2e@corp.com"),
                "subject_token_type": "urn:ietf:params:oauth:token-type:jwt",
                "audience": "//iam.googleapis.com/locations/global/workforcePools/e2e/providers/oidc",
                "requested_token_type": "urn:ietf:params:oauth:token-type:access_token",
                "scope": "https://www.googleapis.com/auth/cloud-platform",
            }
        ),
    )
    ctx.assert_status(r_tok, 200, "mockgcp RFC 8693 /v1/token")
    data = r_tok.json()
    ctx.assert_true(bool(data.get("access_token")), "Missing access_token")
    ctx.assert_eq(data.get("token_type"), "Bearer")
    ctx.assert_true(int(data.get("expires_in", 0)) > 0, "expires_in must be > 0")


def _t1_f10_03(ctx: TestContext) -> None:
    pt = base64.b64encode(b"mockgcp-kms-roundtrip").decode("ascii")
    aad = base64.b64encode(wire.kms_canonical_aad({"tenant": "e2e"})).decode("ascii")
    key_path = "/v1/projects/e2e/locations/us-central1/keyRings/ring1/cryptoKeys/key1"
    r_enc = ctx.http_request(
        "POST",
        ctx.url("mockgcp", f"{key_path}:encrypt"),
        headers={"Content-Type": "application/json"},
        body=json.dumps({"plaintext": pt, "additionalAuthenticatedData": aad}),
    )
    ctx.assert_status(r_enc, 200, "mockgcp KMS encrypt")
    ct = r_enc.json().get("ciphertext")
    ctx.assert_true(bool(ct) and ct != pt, "KMS ciphertext must be non-empty and != plaintext")

    r_dec = ctx.http_request(
        "POST",
        ctx.url("mockgcp", f"{key_path}:decrypt"),
        headers={"Content-Type": "application/json"},
        body=json.dumps({"ciphertext": ct, "additionalAuthenticatedData": aad}),
    )
    ctx.assert_status(r_dec, 200, "mockgcp KMS decrypt")
    ctx.assert_eq(r_dec.json().get("plaintext"), pt, "KMS decrypt plaintext mismatch")

    sec_id = f"sec-{uuid.uuid4().hex[:8]}"
    r_cr = ctx.http_request(
        "POST",
        ctx.url("mockgcp", f"/v1/projects/e2e/secrets?secretId={sec_id}"),
        headers={"Content-Type": "application/json"},
        body=json.dumps({"replication": {"automatic": {}}}),
    )
    ctx.assert_status(r_cr, (200, 201), "mockgcp Secret Manager create")
    r_add = ctx.http_request(
        "POST",
        ctx.url("mockgcp", f"/v1/projects/e2e/secrets/{sec_id}:addVersion"),
        headers={"Content-Type": "application/json"},
        body=json.dumps({"payload": {"data": pt}}),
    )
    ctx.assert_status(r_add, 200, "mockgcp Secret Manager addVersion")
    r_acc = ctx.http_request("GET", ctx.url("mockgcp", f"/v1/projects/e2e/secrets/{sec_id}/versions/latest:access"))
    ctx.assert_status(r_acc, 200, "mockgcp Secret Manager access")
    ctx.assert_eq((r_acc.json().get("payload") or {}).get("data"), pt)


def _t1_f10_04(ctx: TestContext) -> None:
    vectors = ctx.load_golden_vectors()
    ctx.assert_true(len(vectors["aws"]) >= 31, f"Expected >= 31 AWS probes, got {len(vectors['aws'])}")
    ctx.assert_true(len(vectors["azure"]) >= 8, f"Expected >= 8 Azure probes, got {len(vectors['azure'])}")
    ctx.assert_eq(
        vectors["aws"]["s3.PutObject.200"]["headers"]["x-amz-checksum-crc32"],
        wire.s3_crc32_b64(b"hello-s3-bridge"),
    )
    ctx.assert_eq(
        vectors["azure"]["azure-blob.PUT.201.2026-10-06"]["headers"]["x-ms-content-crc64"],
        wire.azure_crc64_b64(b"hello-gcp-bridge"),
    )
    ctx.assert_eq(
        vectors["azure"]["azure-blob.GET.206.2026-10-06"]["headers"]["x-ms-blob-content-md5"],
        wire.md5_b64(b"hello-gcp-bridge"),
    )
    lock = ctx.read_json("conformance", "vectors", "upstream-spec-lock.json")
    ctx.assert_true(len(lock) >= 9, f"Expected >= 9 services in upstream-spec-lock.json, got {len(lock)}")
    cohort = ctx.read_json("conformance", "cohort", "cohort-catalog.json")
    apps = cohort.get("cohortApplications", [])
    ctx.assert_true(len(apps) >= 10, f"Expected >= 10 cohort apps, got {len(apps)}")
    covered = {b for app in apps for b in app.get("bridgesCovered", [])}
    ctx.assert_true(len(covered) >= 12, f"Expected all 12 Tier-1 bridge slugs covered, got {len(covered)}")


def _t1_f10_05(ctx: TestContext) -> None:
    mk = ctx.require_file("Makefile").read_text(encoding="utf-8")
    for target in ("test-unit", "test-integration", "lint", "fmt-check", "cohort-up", "cohort-verify", "cohort-destroy"):
        ctx.assert_true(
            bool(re.search(rf"^{re.escape(target)}\s*:", mk, flags=re.MULTILINE)),
            f"Root Makefile missing target {target!r}",
        )
    ctx.assert_exit_code(ctx.run_cmd(["make", "-n", "test-unit"]), 0, "make -n test-unit")
    ctx.assert_exit_code(ctx.run_cmd(["make", "-n", "fmt-check"]), 0, "make -n fmt-check")


def _t2_f10_01(ctx: TestContext) -> None:
    marker = f"e2e-user-{uuid.uuid4().hex[:6]}@corp.com"
    r = ctx.http_request(
        "GET",
        ctx.url("mockgcp", "/healthz/ready"),
        headers={
            "X-Goog-Request-Reason": f"actor={marker};src=kms.Encrypt",
            "x-goog-custom-audit-actor": marker,
        },
    )
    ctx.assert_status(r, (200, 404))
    dump = json.dumps(_mockgcp_get_audit(ctx))
    ctx.assert_in(marker, dump, "mockgcp Audit Verifier did not capture X-Goog-Request-Reason/custom actor")


def _t2_f10_02(ctx: TestContext) -> None:
    _mockgcp_set_fault(ctx, {"code": "RESOURCE_EXHAUSTED", "httpStatus": 429, "service": "kms"})
    try:
        key_path = "/v1/projects/e2e/locations/us-central1/keyRings/ring1/cryptoKeys/key1:encrypt"
        r_429 = ctx.http_request(
            "POST",
            ctx.url("mockgcp", key_path),
            headers={"Content-Type": "application/json"},
            body=json.dumps({"plaintext": base64.b64encode(b"x").decode("ascii")}),
        )
        ctx.assert_status(r_429, 429, "Injected 429 fault must trigger HTTP 429")
    finally:
        _mockgcp_clear_faults(ctx)
    r_ok = ctx.http_request(
        "POST",
        ctx.url("mockgcp", "/v1/projects/e2e/locations/us-central1/keyRings/ring1/cryptoKeys/key1:encrypt"),
        headers={"Content-Type": "application/json"},
        body=json.dumps({"plaintext": base64.b64encode(b"x").decode("ascii")}),
    )
    ctx.assert_status(r_ok, 200, "Endpoint must recover to 200 after clearing faults")


def _t2_f10_03(ctx: TestContext) -> None:
    key_path = "/v1/projects/e2e/locations/us-central1/keyRings/ring1/cryptoKeys/key1"
    aad_a = base64.b64encode(wire.kms_canonical_aad({"tenant": "alpha"})).decode("ascii")
    aad_b = base64.b64encode(wire.kms_canonical_aad({"tenant": "beta"})).decode("ascii")
    r_enc = ctx.http_request(
        "POST",
        ctx.url("mockgcp", f"{key_path}:encrypt"),
        headers={"Content-Type": "application/json"},
        body=json.dumps({"plaintext": base64.b64encode(b"aead-check").decode("ascii"), "additionalAuthenticatedData": aad_a}),
    )
    ctx.assert_status(r_enc, 200)
    raw_ct = bytearray(base64.b64decode(r_enc.json()["ciphertext"]))
    raw_ct[-1] ^= 0xFF
    bad_ct = base64.b64encode(bytes(raw_ct)).decode("ascii")

    r_tamper = ctx.http_request(
        "POST",
        ctx.url("mockgcp", f"{key_path}:decrypt"),
        headers={"Content-Type": "application/json"},
        body=json.dumps({"ciphertext": bad_ct, "additionalAuthenticatedData": aad_a}),
    )
    ctx.assert_status(r_tamper, (400, 403), "Tampered ciphertext must fail AEAD verification")

    r_bad_aad = ctx.http_request(
        "POST",
        ctx.url("mockgcp", f"{key_path}:decrypt"),
        headers={"Content-Type": "application/json"},
        body=json.dumps({"ciphertext": r_enc.json()["ciphertext"], "additionalAuthenticatedData": aad_b}),
    )
    ctx.assert_status(r_bad_aad, (400, 403), "Mismatched AAD must fail AEAD verification")


def _t2_f10_04(ctx: TestContext) -> None:
    r_bad_grant = ctx.http_request(
        "POST",
        ctx.url("mockgcp", "/v1/token"),
        headers={"Content-Type": "application/json"},
        body=json.dumps({"grant_type": "password", "subject_token": "tok"}),
    )
    ctx.assert_status(r_bad_grant, 400, "Invalid grant_type")
    ctx.assert_in("error", r_bad_grant.json(), "OAuth2 error field required")

    r_missing = ctx.http_request(
        "POST",
        ctx.url("mockgcp", "/v1/token"),
        headers={"Content-Type": "application/json"},
        body=json.dumps({"grant_type": "urn:ietf:params:oauth:grant-type:token-exchange"}),
    )
    ctx.assert_status(r_missing, 400, "Missing subject_token")
    ctx.assert_in("error", r_missing.json(), "OAuth2 error field required")


def _t2_f10_05(ctx: TestContext) -> None:
    cat = ctx.read_json("conformance", "cohort", "cohort-catalog.json")
    finops = cat.get("finopsPolicy") or {}
    ctx.assert_true(float(finops.get("hardMonthlyBudgetKillSwitchUsd", 999)) <= 25.0, "Budget cap > $25")
    ctx.assert_true(int(finops.get("maxSpannerProcessingUnits", 999)) <= 100, "Spanner PUs > 100")
    ctx.assert_true(int(finops.get("maxBigtableNodesEphemeral", 999)) <= 1, "Bigtable nodes > 1")
    ctx.assert_true(int(finops.get("resourceTtlSeconds", 99999)) <= 3600, "TTL > 3600s")
    ctx.assert_true(int(finops.get("reaperCronMinutes", 999)) <= 30, "Reaper cron > 30m")
    allowed = set(cat.get("allowedLicenses") or [])
    ctx.assert_true({"Apache-2.0", "MIT", "MIT-0", "BSD-3-Clause"}.issubset(allowed), "Missing allowed SPDX licenses")
    for app in cat.get("cohortApplications") or []:
        ctx.assert_in(app.get("spdxLicense"), allowed, f"Disallowed license in {app.get('cohortId')}")


# ===========================================================================
# F11 — bridge-compass CLI MVP (10 Tests: 5 T1 + 5 T2)
# ===========================================================================

def _resolve_compass_binary(ctx: TestContext, build_dir: Path) -> Path:
    env_bin = ctx.env.get("BRIDGE_COMPASS_BIN", "").strip()
    if env_bin:
        p = Path(env_bin)
        if not p.is_file():
            ctx.fail(f"BRIDGE_COMPASS_BIN points to missing file: {env_bin!r}")
        return p
    local_bin = ctx.repo_path("bin", "bridge-compass")
    if local_bin.is_file():
        return local_bin
    tool_dir = ctx.require_dir("tools", "bridge-compass")
    ctx.require_file("tools", "bridge-compass", "go.mod")
    cmd_pkg = "./cmd/bridge-compass" if (tool_dir / "cmd" / "bridge-compass").is_dir() else "."
    out_bin = build_dir / "bridge-compass"
    res = ctx.run_cmd(
        ["go", "build", "-o", str(out_bin), cmd_pkg],
        cwd=tool_dir,
        timeout=max(ctx.timeout, 60.0),
    )
    ctx.assert_exit_code(res, 0, "go build bridge-compass")
    ctx.assert_true(out_bin.is_file(), f"go build did not produce binary at {out_bin}")
    return out_bin


def _run_compass(ctx: TestContext, args: list[str], cwd: Path | None = None) -> CmdResult:
    with tempfile.TemporaryDirectory(prefix="e2e-f11-bin-") as tmp:
        bin_path = _resolve_compass_binary(ctx, Path(tmp))
        return ctx.run_cmd([str(bin_path), *args], cwd=cwd, timeout=max(ctx.timeout, 30.0))


def _seed_5lang_repo(root: Path) -> None:
    (root / "app.py").write_text(
        'import boto3\nddb = boto3.client("dynamodb")\nddb.put_item(TableName="Orders", Item={"PK": {"S": "1"}})\n',
        encoding="utf-8",
    )
    (root / "worker.ts").write_text(
        'import { SQSClient, SendMessageCommand } from "@aws-sdk/client-sqs";\n'
        'const c = new SQSClient({}); c.send(new SendMessageCommand({QueueUrl:"q", MessageBody:"hi"}));\n',
        encoding="utf-8",
    )
    (root / "Orders.java").write_text(
        'import software.amazon.awssdk.services.dynamodb.DynamoDbClient;\n'
        'class Orders { DynamoDbClient c = DynamoDbClient.create(); }\n',
        encoding="utf-8",
    )
    (root / "Storage.cs").write_text(
        'using Azure.Storage.Blobs;\nclass Storage { void Run(BlobClient b) { b.UploadAsync("a"); } }\n',
        encoding="utf-8",
    )
    (root / "main.go").write_text(
        'package main\nimport "github.com/aws/aws-sdk-go-v2/service/s3"\nfunc f(c *s3.Client) { _ = c }\n',
        encoding="utf-8",
    )


def _t1_f11_01(ctx: TestContext) -> None:
    with tempfile.TemporaryDirectory(prefix="e2e-f11-5lang-") as tmp:
        _seed_5lang_repo(Path(tmp))
        res = _run_compass(ctx, ["scan", tmp, "--format", "json"])
        ctx.assert_exit_code(res, 0, "bridge-compass scan --format json")
        data = json.loads(res.stdout)
        dump = json.dumps(data)
        for slug in ("aws-dynamodb", "aws-sqs-sns", "azure-blob-storage", "aws-s3-advanced"):
            ctx.assert_in(slug, dump, f"bridge-compass failed to detect {slug}")
        ctx.assert_in("PASS_STAGE1", dump, "Expected PASS_STAGE1 verdict")


def _t1_f11_02(ctx: TestContext) -> None:
    with tempfile.TemporaryDirectory(prefix="e2e-f11-out-") as tmp:
        root = Path(tmp)
        app = root / "app"
        app.mkdir()
        _seed_5lang_repo(app)
        md_path = root / "report.md"
        html_path = root / "report.html"
        ctx.assert_exit_code(_run_compass(ctx, ["scan", str(app), "--format", "markdown", "--output", str(md_path)]), 0)
        ctx.assert_exit_code(_run_compass(ctx, ["scan", str(app), "--format", "html", "--output", str(html_path)]), 0)
        md_txt = md_path.read_text(encoding="utf-8")
        html_txt = html_path.read_text(encoding="utf-8").lower()
        ctx.assert_in("#", md_txt, "Markdown report missing heading")
        ctx.assert_true("<html" in html_txt or "<table" in html_txt or "<body" in html_txt, "Invalid HTML report")


def _t1_f11_03(ctx: TestContext) -> None:
    with tempfile.TemporaryDirectory(prefix="e2e-f11-tiers-") as tmp:
        (Path(tmp) / "mixed.py").write_text(
            "import pymongo, boto3\n"
            'm = pymongo.MongoClient("mongodb://localhost")\n'
            'ddb = boto3.client("dynamodb")\n'
            'ddb.put_item(TableName="T", Item={})\n'
            'ddb.transact_write_items(TransactItems=[])\n'
            'sqs = boto3.client("sqs")\n'
            'sqs.change_message_visibility(QueueUrl="q", ReceiptHandle="r", VisibilityTimeout=7200)\n'
            's3 = boto3.client("s3")\n'
            's3.select_object_content(Bucket="b", Key="k", Expression="SELECT * FROM s3object")\n',
            encoding="utf-8",
        )
        res = _run_compass(ctx, ["scan", tmp, "--format", "json"])
        ctx.assert_exit_code(res, 0)
        for verdict in ("PASS_NATIVE_GCP", "PASS_STAGE1", "WARN_CONFIG_OR_SCALE", "BLOCKER_UNSUPPORTED"):
            ctx.assert_in(verdict, res.stdout, f"Missing readiness verdict {verdict!r}")


def _t1_f11_04(ctx: TestContext) -> None:
    with tempfile.TemporaryDirectory(prefix="e2e-f11-tf-") as tmp:
        root = Path(tmp)
        app, out_tf = root / "app", root / "tf"
        app.mkdir()
        (app / "app.py").write_text(
            'import boto3\nboto3.client("dynamodb").put_item()\nboto3.client("sqs").send_message()\n',
            encoding="utf-8",
        )
        res = _run_compass(ctx, ["init-terraform", str(app), "--out-dir", str(out_tf)])
        ctx.assert_exit_code(res, 0, "bridge-compass init-terraform")
        tf_files = list(out_tf.rglob("*.tf"))
        ctx.assert_true(len(tf_files) >= 1, "init-terraform generated no .tf files")
        combined = "\n".join(f.read_text(encoding="utf-8") for f in tf_files)
        ctx.assert_in("aws-dynamodb", combined)
        ctx.assert_in("aws-sqs-sns", combined)
        ctx.assert_in("app_env_vars", combined)
        ctx.assert_exit_code(ctx.run_cmd(["terraform", "fmt", "-check", str(out_tf)]), 0, "terraform fmt generated files")


def _t1_f11_05(ctx: TestContext) -> None:
    with tempfile.TemporaryDirectory(prefix="e2e-f11-plan-") as tmp:
        (Path(tmp) / "orders.py").write_text(
            'import boto3\nddb = boto3.client("dynamodb")\nddb.put_item(TableName="Orders", Item={})\n',
            encoding="utf-8",
        )
        res = _run_compass(ctx, ["plan-evolution", tmp, "--target-stage", "2"])
        ctx.assert_exit_code(res, 0, "bridge-compass plan-evolution")
        ctx.assert_in("orders.py", res.stdout)
        ctx.assert_in("cloud-migration-bridges", res.stdout)


def _t2_f11_01(ctx: TestContext) -> None:
    with tempfile.TemporaryDirectory(prefix="e2e-f11-empty-") as tmp:
        res = _run_compass(ctx, ["scan", tmp, "--format", "json"])
        ctx.assert_exit_code(res, 0, "Empty dir scan")
        data = json.loads(res.stdout)
        ctx.assert_not_in("NaN", res.stdout, "Must not emit NaN on empty repo")
        findings = data.get("findings") if isinstance(data, dict) else []
        ctx.assert_eq(len(findings or []), 0, "Expected 0 findings on empty repo")


def _assert_compass_cli_error(
    ctx: TestContext,
    res: CmdResult,
    expected_tokens: tuple[str, ...],
    label: str,
) -> None:
    ctx.assert_ne(res.returncode, 0, f"{label}: must exit non-zero")
    combined = (res.stderr + "\n" + res.stdout).strip()
    ctx.assert_true(bool(combined), f"{label}: non-zero exit must emit CLI diagnostic message")
    ctx.assert_not_in("panic:", combined, f"{label}: must not Go panic")
    ctx.assert_false(
        combined.lstrip().startswith("go:"),
        f"{label}: unexpected Go toolchain error instead of CLI diagnostic: {combined[:200]!r}",
    )
    low = combined.lower()
    ctx.assert_true(
        any(tok in low for tok in expected_tokens),
        f"{label}: CLI diagnostic missing expected keywords {expected_tokens!r}; got {combined[:250]!r}",
    )


def _t2_f11_02(ctx: TestContext) -> None:
    missing_path = f"/tmp/nonexistent-e2e-{uuid.uuid4().hex}"
    r_missing = _run_compass(ctx, ["scan", missing_path, "--format", "json"])
    _assert_compass_cli_error(
        ctx,
        r_missing,
        ("no such file", "not found", "does not exist", "nonexistent", "stat ", "path", "open "),
        "Missing path scan",
    )
    with tempfile.TemporaryDirectory(prefix="e2e-f11-badfmt-") as tmp:
        r_fmt = _run_compass(ctx, ["scan", tmp, "--format", "bogus"])
        _assert_compass_cli_error(
            ctx,
            r_fmt,
            ("format", "bogus", "unsupported", "invalid", "unknown"),
            "Invalid --format scan",
        )


def _t2_f11_03(ctx: TestContext) -> None:
    with tempfile.TemporaryDirectory(prefix="e2e-f11-iac-") as tmp:
        (Path(tmp) / "main.tf").write_text(
            'resource "aws_dynamodb_table" "t" {}\n'
            'resource "aws_sqs_queue" "q" {}\n'
            'resource "azurerm_storage_account" "s" {}\n',
            encoding="utf-8",
        )
        (Path(tmp) / "template.yaml").write_text(
            "Resources:\n  MyBucket:\n    Type: AWS::S3::Bucket\n",
            encoding="utf-8",
        )
        res = _run_compass(ctx, ["scan", tmp, "--format", "json"])
        ctx.assert_exit_code(res, 0, "IaC-only scan")
        for slug in ("aws-dynamodb", "aws-sqs-sns", "azure-blob-storage", "aws-s3-advanced"):
            ctx.assert_in(slug, res.stdout, f"IaC scanner missed {slug}")


def _t2_f11_04(ctx: TestContext) -> None:
    with tempfile.TemporaryDirectory(prefix="e2e-f11-vendor-") as tmp:
        root = Path(tmp)
        (root / "app.py").write_text("print('clean')\n", encoding="utf-8")
        (root / "blob.bin").write_bytes(b"\x00\xff\xfe\xfdselect_object_content\x00")
        nm = root / "node_modules" / "pkg"
        nm.mkdir(parents=True)
        (nm / "index.js").write_text("s3.select_object_content()\n", encoding="utf-8")
        res = _run_compass(ctx, ["scan", tmp, "--format", "json"])
        ctx.assert_exit_code(res, 0, "Scan skipping binary & node_modules")
        ctx.assert_not_in("node_modules", res.stdout, "Must skip node_modules/")
        ctx.assert_not_in("blob.bin", res.stdout, "Must skip binary files")


def _t2_f11_05(ctx: TestContext) -> None:
    with tempfile.TemporaryDirectory(prefix="e2e-f11-det-") as tmp:
        _seed_5lang_repo(Path(tmp))
        r1 = _run_compass(ctx, ["scan", tmp, "--format", "json"])
        r2 = _run_compass(ctx, ["scan", tmp, "--format", "json"])
        ctx.assert_exit_code(r1, 0)
        ctx.assert_exit_code(r2, 0)
        d1, d2 = json.loads(r1.stdout), json.loads(r2.stdout)
        for d in (d1, d2):
            if isinstance(d, dict):
                for ts_key in ("timestamp", "timestampUtc", "scannedAt", "generatedAt"):
                    d.pop(ts_key, None)
        ctx.assert_eq(d1, d2, "bridge-compass scan output must be deterministic across runs")


# ===========================================================================
# F12 — Manifest Reconciliation & Wave 0 CI Upgrade (10 Tests: 5 T1 + 5 T2)
# ===========================================================================

def _load_all_manifests(ctx: TestContext) -> list[tuple[Path, dict[str, Any]]]:
    paths = sorted(ctx.repo_path("manifests").glob("*.manifest.json"))
    ctx.assert_true(len(paths) >= 1, "No manifests/*.manifest.json found")
    return [(p, json.loads(p.read_text(encoding="utf-8"))) for p in paths]


def _validate_schema_node(val: Any, schema: dict[str, Any], defs: dict[str, Any], path: str) -> None:
    if "$ref" in schema:
        ref = schema["$ref"].split("/")[-1]
        schema = defs[ref]
    if "const" in schema and val != schema["const"]:
        raise AssertionError(f"{path}: expected const {schema['const']!r}, got {val!r}")
    if "enum" in schema and val not in schema["enum"]:
        raise AssertionError(f"{path}: {val!r} not in enum {schema['enum']!r}")
    t = schema.get("type")
    if t == "object":
        if not isinstance(val, dict):
            raise AssertionError(f"{path}: expected object, got {type(val).__name__}")
        for req in schema.get("required", []):
            if req not in val:
                raise AssertionError(f"{path}: missing required key {req!r}")
        props = schema.get("properties", {})
        if schema.get("additionalProperties") is False:
            extra = set(val.keys()) - set(props.keys())
            if extra:
                raise AssertionError(f"{path}: unexpected keys {sorted(extra)!r}")
        for k, v in val.items():
            if k in props:
                _validate_schema_node(v, props[k], defs, f"{path}.{k}")
    elif t == "array":
        if not isinstance(val, list):
            raise AssertionError(f"{path}: expected array, got {type(val).__name__}")
        if "minItems" in schema and len(val) < schema["minItems"]:
            raise AssertionError(f"{path}: len {len(val)} < minItems {schema['minItems']}")
        if "items" in schema:
            for idx, item in enumerate(val):
                _validate_schema_node(item, schema["items"], defs, f"{path}[{idx}]")
    elif t == "string":
        if not isinstance(val, str):
            raise AssertionError(f"{path}: expected string, got {type(val).__name__}")
        if "minLength" in schema and len(val) < schema["minLength"]:
            raise AssertionError(f"{path}: len < minLength {schema['minLength']}")
        if "pattern" in schema and not re.search(schema["pattern"], val):
            raise AssertionError(f"{path}: {val!r} does not match pattern {schema['pattern']!r}")
    elif t == "integer":
        if not isinstance(val, int) or isinstance(val, bool):
            raise AssertionError(f"{path}: expected integer, got {type(val).__name__}")
        if "minimum" in schema and val < schema["minimum"]:
            raise AssertionError(f"{path}: {val} < minimum {schema['minimum']}")
        if "maximum" in schema and val > schema["maximum"]:
            raise AssertionError(f"{path}: {val} > maximum {schema['maximum']}")
    elif t == "boolean":
        if not isinstance(val, bool):
            raise AssertionError(f"{path}: expected boolean, got {type(val).__name__}")


def _t1_f12_01(ctx: TestContext) -> None:
    schema = ctx.read_json("manifests", "schema.json")
    defs = schema.get("$defs", {})
    for p, m in _load_all_manifests(ctx):
        _validate_schema_node(m, schema, defs, p.name)


def _t1_f12_02(ctx: TestContext) -> None:
    referenced: set[str] = set()
    for p, m in _load_all_manifests(ctx):
        for sp in m.get("specPaths", []):
            full = ctx.repo_path(sp)
            ctx.assert_true(full.is_file(), f"Broken specPath in {p.name}: {sp!r}")
            referenced.add(sp)
    tier1_specs = sorted(ctx.repo_path("docs", "specs", "tier-1").glob("[0-1][0-9]-*.md"))
    ctx.assert_eq(len(tier1_specs), 12, "Expected 12 Tier-1 spec files")
    for spec in tier1_specs:
        rel = str(spec.relative_to(ctx.repo_root))
        ctx.assert_in(rel, referenced, f"Tier-1 spec {rel!r} not referenced by any manifest")


def _t1_f12_03(ctx: TestContext) -> None:
    manifests = _load_all_manifests(ctx)
    all_env_vars: set[str] = set()
    all_tf_mods: set[str] = set()
    for p, m in manifests:
        for eo in m.get("envOverrides", []):
            var = eo.get("variable", "")
            ctx.assert_ne(
                var,
                "AWS_ENDPOINT_URL_EVENTS",
                f"Invalid non-botocore env var AWS_ENDPOINT_URL_EVENTS in {p.name} (must be AWS_ENDPOINT_URL_EVENTBRIDGE)",
            )
            ctx.assert_ne(
                var,
                "AWS_ENDPOINT_URL_DYNAMODBSTREAMS",
                f"Invalid non-botocore env var AWS_ENDPOINT_URL_DYNAMODBSTREAMS in {p.name} (must be AWS_ENDPOINT_URL_DYNAMODB_STREAMS)",
            )
            all_env_vars.add(var)
        for mod in m.get("terraformModules", []):
            all_tf_mods.add(mod)
    ctx.assert_in(
        "AWS_ENDPOINT_URL_EVENTBRIDGE",
        all_env_vars,
        "Canonical botocore env var AWS_ENDPOINT_URL_EVENTBRIDGE missing from manifests",
    )
    ctx.assert_in(
        "AWS_ENDPOINT_URL_DYNAMODB_STREAMS",
        all_env_vars,
        "Canonical botocore env var AWS_ENDPOINT_URL_DYNAMODB_STREAMS missing from manifests",
    )

    expected_mods = {
        "//terraform/modules/aws-dynamodb",
        "//terraform/modules/azure-cosmos-nosql",
        "//terraform/modules/aws-sqs-sns",
        "//terraform/modules/azure-servicebus-queues",
        "//terraform/modules/aws-eventbridge",
        "//terraform/modules/azure-eventgrid",
        "//terraform/modules/aws-kinesis",
        "//terraform/modules/azure-eventhubs",
        "//terraform/modules/azure-blob-storage",
        "//terraform/modules/aws-s3-advanced",
        "//terraform/modules/secrets-config-kms",
        "//terraform/modules/serverless-runtime-shims",
    }
    legacy_mods = {
        "//terraform/modules/aws-eventbridge-kinesis",
        "//terraform/modules/azure-eventgrid-eventhubs",
        "//terraform/modules/storage-s3-azureblob",
        "//terraform/modules/serverless-shim",
    }
    ctx.assert_eq(all_tf_mods & legacy_mods, set(), "Legacy combined terraformModules still present")
    missing = expected_mods - all_tf_mods
    ctx.assert_eq(missing, set(), f"Missing canonical Tier-1 terraformModules: {sorted(missing)}")


def _t1_f12_04(ctx: TestContext) -> None:
    manifests = _load_all_manifests(ctx)
    port_owners: dict[int, set[str]] = {}
    for _p, m in manifests:
        if m.get("tier") != "tier-1":
            continue
        bid = m["bridgeId"]
        for wp in m.get("wireProtocols", []):
            port = int(wp["defaultSidecarPort"])
            port_owners.setdefault(port, set()).add(bid)
    collisions = {port: sorted(owners) for port, owners in port_owners.items() if len(owners) > 1}
    ctx.assert_eq(collisions, {}, f"Sidecar port collisions across Tier-1 bridges: {collisions}")
    for expected_port in (8081, 8082, 8083, 8084, 8085, 8086, 8087, 8088, 8089, 8090, 8091):
        ctx.assert_in(expected_port, port_owners, f"Canonical Tier-1 sidecar port {expected_port} unassigned")


def _t1_f12_05(ctx: TestContext) -> None:
    wf = ctx.require_file(".github", "workflows", "pr-layer1-layer2.yml").read_text(encoding="utf-8")
    ctx.assert_in("1.26", wf, "pr-layer1-layer2.yml must pin Go 1.26")
    ctx.assert_in("terraform", wf.lower(), "pr-layer1-layer2.yml must include Terraform checks")
    ctx.assert_in("bridge-compass", wf, "pr-layer1-layer2.yml must test bridge-compass")
    ctx.assert_in("mockgcp", wf, "pr-layer1-layer2.yml must test mockgcp")
    ctx.assert_true("sdks/" in wf or "pytest" in wf or "pnpm" in wf, "pr-layer1-layer2.yml must test Stage 2 SDKs")
    ctx.assert_not_in("google-github-actions/auth", wf, "PR CI must remain $0 with zero live GCP auth")


def _t2_f12_01(ctx: TestContext) -> None:
    all_ops: list[dict[str, Any]] = []
    for _p, m in _load_all_manifests(ctx):
        all_ops.extend(m.get("operations", []))
    by_name = {op.get("operation", ""): op for op in all_ops}

    if "PageBlobAndAppendBlob" in by_name:
        ctx.assert_ne(by_name["PageBlobAndAppendBlob"].get("status"), "unsupported", "PageBlobAndAppendBlob must not be unsupported")
    else:
        ctx.assert_true(
            any("AppendBlock" in k or "PutPage" in k or "PageBlob" in k for k in by_name),
            "Missing PageBlob/AppendBlob operations",
        )
    ctx.assert_true(any("Table" in (op.get("subService") or "") for op in all_ops), "Missing Azure Table API operations")
    for op_hint in ("Tagging", "UploadPartCopy", "ObjectLock", "TestEventPattern"):
        ctx.assert_true(
            any(op_hint.lower() in (op.get("operation", "") + op.get("subService", "")).lower() for op in all_ops),
            f"Missing reconciled operation matching {op_hint!r}",
        )
    ctx.assert_true(
        any("namespace" in (op.get("subService", "") + op.get("operation", "") + op.get("notes", "")).lower() for op in all_ops),
        "Missing Event Grid Namespaces pull delivery operations",
    )
    ctx.assert_in("PurgeQueue", by_name, "Missing SQS PurgeQueue operation")
    ctx.assert_eq(by_name["PurgeQueue"].get("status"), "supported", "SQS PurgeQueue must be status='supported'")


def _t2_f12_02(ctx: TestContext) -> None:
    link_re = re.compile(r"\[[^\]]+\]\(([^)#]+)(?:#[^)]*)?\)")
    skip_dirs = {".agents", "node_modules", ".venv", ".git"}
    broken: list[str] = []
    for md_path in sorted(ctx.repo_root.rglob("*.md")):
        if any(part in skip_dirs for part in md_path.relative_to(ctx.repo_root).parts):
            continue
        txt = md_path.read_text(encoding="utf-8", errors="replace")
        for m in link_re.finditer(txt):
            link = m.group(1).strip()
            if not link or link.startswith(("http://", "https://", "mailto:", "file://")):
                continue
            target = (md_path.parent / link).resolve()
            if not target.exists():
                broken.append(f"{md_path.relative_to(ctx.repo_root)} -> {link}")
    ctx.assert_eq(broken, [], f"Broken relative Markdown links: {broken}")


def _t2_f12_03(ctx: TestContext) -> None:
    gi = ctx.require_file(".gitignore").read_text(encoding="utf-8")
    for pat in ("*.tfstate", ".terraform", "__pycache__", "node_modules"):
        ctx.assert_in(pat, gi, f".gitignore missing rule for {pat!r}")
    r_ls = ctx.run_cmd(["git", "ls-files"], cwd=ctx.repo_root)
    ctx.assert_exit_code(r_ls, 0, "git ls-files")
    forbidden = [
        f
        for f in r_ls.stdout.splitlines()
        if f.endswith((".tfstate", ".tfstate.backup", ".pyc", ".pyo")) or "/.terraform/" in f or f.startswith(".terraform/")
    ]
    ctx.assert_eq(forbidden, [], f"Tracked build/state artifacts found in git: {forbidden}")


def _t2_f12_04(ctx: TestContext) -> None:
    broad_roles = {"roles/owner", "roles/editor", "roles/admin"}
    for p, m in _load_all_manifests(ctx):
        ctx.assert_eq(m["authModes"]["defaultMode"], "FEDERATED_PRINCIPAL", f"{p.name} defaultMode")
        for wp in m["wireProtocols"]:
            ctx.assert_ne(wp["defaultAuthMode"], "WORKLOAD_PASSTHROUGH", f"{p.name} wireProtocol defaultAuthMode")
        profiles = [m["gcpTargets"]["defaultProfile"]] + list(m["gcpTargets"].get("pluggableProfiles", []))
        for prof in profiles:
            bad = set(prof.get("leastPrivilegeIamRoles", [])) & broad_roles
            ctx.assert_eq(bad, set(), f"{p.name} profile {prof.get('profileId')} uses broad IAM roles: {bad}")


def _t2_f12_05(ctx: TestContext) -> None:
    seen_bids: set[str] = set()
    seen_lim: set[str] = set()
    seen_alerts: set[str] = set()
    for p, m in _load_all_manifests(ctx):
        bid = m["bridgeId"]
        ctx.assert_not_in(bid, seen_bids, f"Duplicate bridgeId {bid!r}")
        seen_bids.add(bid)
        for lim in m.get("knownLimitations", []):
            ctx.assert_not_in(lim["id"], seen_lim, f"Duplicate knownLimitation id {lim['id']!r}")
            seen_lim.add(lim["id"])
        for al in m.get("scalingAlerts", []):
            ctx.assert_not_in(al["id"], seen_alerts, f"Duplicate scalingAlert id {al['id']!r}")
            seen_alerts.add(al["id"])
        sdks = m.get("sdkIdentifiers") or {}
        for lang in ("python", "typescript", "java", "csharp", "go"):
            entry = sdks.get(lang) or {}
            ctx.assert_true(bool(entry.get("packageNames")), f"{p.name} {lang} empty packageNames")
            ctx.assert_true(bool(entry.get("astImportPatterns")), f"{p.name} {lang} empty astImportPatterns")
            ctx.assert_true(bool(entry.get("clientInitSignatures")), f"{p.name} {lang} empty clientInitSignatures")
            ctx.assert_true(bool(entry.get("stage2WrapperPackage")), f"{p.name} {lang} empty stage2WrapperPackage")
            ctx.assert_true(bool(entry.get("nativeEscapeHatchType")), f"{p.name} {lang} empty nativeEscapeHatchType")


# ===========================================================================
# Suite Registration (120 Tests: F01–F12)
# ===========================================================================

def get_tests() -> list[TestCase]:
    return [
        # F01 — bridgecore/protocol
        TestCase("E2E-T1-F01-01", 1, "F01", "aws-dynamodb", "AWS JSON 1.0 + exact x-amz-crc32", "Verify DynamoDB JSON 1.0 framing and IEEE CRC32.", _t1_f01_01),
        TestCase("E2E-T1-F01-02", 1, "F01", "aws-eventbridge", "AWS JSON 1.1 protocol framing", "Verify EventBridge JSON 1.1 framing and request ID.", _t1_f01_02),
        TestCase("E2E-T1-F01-03", 1, "F01", "aws-kinesis", "AWS CBOR 1.1 protocol framing", "Verify Kinesis x-amz-cbor-1.1 round-trip.", _t1_f01_03),
        TestCase("E2E-T1-F01-04", 1, "F01", "aws-sqs-sns", "AWS Query/XML STS GetCallerIdentity", "Verify Query/XML response matching live STS golden probe.", _t1_f01_04),
        TestCase("E2E-T1-F01-05", 1, "F01", "azure-blob-storage", "Azure REST dynamic x-ms-version echo", "Verify 2026-10-06 x-ms-version & client request ID echo.", _t1_f01_05),
        TestCase("E2E-T2-F01-01", 2, "F01", "aws-dynamodb", "Unknown X-Amz-Target operation returns 400 + CRC32", "Verify UnknownOperationException with valid x-amz-crc32.", _t2_f01_01),
        TestCase("E2E-T2-F01-02", 2, "F01", "aws-dynamodb", "Malformed JSON body returns 400 SerializationException", "Verify invalid JSON never causes 500.", _t2_f01_02),
        TestCase("E2E-T2-F01-03", 2, "F01", "aws-kinesis", "Corrupted CBOR bytes return structured 400", "Verify malformed CBOR returns 400 cleanly.", _t2_f01_03),
        TestCase("E2E-T2-F01-04", 2, "F01", "azure-blob-storage", "Azure x-ms-version 2019-02-02 echo & malformed rejection", "Verify older version echo and InvalidHeaderValue 400.", _t2_f01_04),
        TestCase("E2E-T2-F01-05", 2, "F01", "aws-dynamodb", "Unsupported text/plain without X-Amz-Target rejected", "Verify 400/415 structured error without HTML traceback.", _t2_f01_05),

        # F02 — bridgecore/auth
        TestCase("E2E-T1-F02-01", 1, "F02", "aws-dynamodb", "STS AssumeRoleWithWebIdentity -> SigV4 data call", "Mint ASIA* session creds and execute signed ListTables.", _t1_f02_01),
        TestCase("E2E-T1-F02-02", 1, "F02", "azure-blob-storage", "Concurrent Bearer JWT singleflight STS cache", "5 concurrent Bearer requests share <=1 RFC 8693 exchange.", _t1_f02_02),
        TestCase("E2E-T1-F02-03", 1, "F02", "aws-dynamodb", "X-Bridge-Actor-Token local JWKS actor attribution", "Verify actor JWT propagates verified actor to audit.", _t1_f02_03),
        TestCase("E2E-T1-F02-04", 1, "F02", "azure-blob-storage", "Azure User-Delegation Key mint & SAS authorization", "Mint UserDelegationKey and authorize Blob GET via SAS.", _t1_f02_04),
        TestCase("E2E-T1-F02-05", 1, "F02", "aws-dynamodb", "STS AssumeRole with session tags -> GetCallerIdentity", "Verify AssumeRole session name appears in CallerIdentity ARN.", _t1_f02_05),
        TestCase("E2E-T2-F02-01", 2, "F02", "aws-dynamodb", "Tampered SigV4 signature rejected with 403", "Flip 1 hex char in SigV4 signature and verify rejection.", _t2_f02_01),
        TestCase("E2E-T2-F02-02", 2, "F02", "aws-dynamodb", "SigV4 X-Amz-Date skewed >5m rejected", "Verify replay window rejects +10m timestamp skew.", _t2_f02_02),
        TestCase("E2E-T2-F02-03", 2, "F02", "aws-dynamodb", "Tampered AEAD X-Amz-Security-Token rejected", "Verify KMS AES-256-GCM token integrity check.", _t2_f02_03),
        TestCase("E2E-T2-F02-04", 2, "F02", "azure-blob-storage", "Expired/alg=none/unknown-kid JWTs rejected safely", "Verify 401/403 and JWKS unknown-kid rate-limit stability.", _t2_f02_04),
        TestCase("E2E-T2-F02-05", 2, "F02", "bridgecore", "WORKLOAD_PASSTHROUGH non-loopback FATAL guard", "Process must exit non-zero on 0.0.0.0 passthrough boot.", _t2_f02_05),

        # F03 — bridgecore/audit
        TestCase("E2E-T1-F03-01", 1, "F03", "aws-dynamodb", "Layer 1 federated principalSubject propagation", "Verify federated principalSubject in downstream GCP RPC.", _t1_f03_01),
        TestCase("E2E-T1-F03-02", 1, "F03", "aws-dynamodb", "Layer 2 X-Goog-Request-Reason structured header", "Verify actor=, src=, and trace= in X-Goog-Request-Reason.", _t1_f03_02),
        TestCase("E2E-T1-F03-03", 1, "F03", "azure-blob-storage", "Layer 3 service-native GCS & Pub/Sub audit tags", "Verify x-goog-custom-audit-actor and ce-actorsubject.", _t1_f03_03),
        TestCase("E2E-T1-F03-04", 1, "F03", "aws-dynamodb", "Layer 4 bridge.audit.v1 ALLOW JSON record", "Verify bridge.audit.v1 fields and sha256: keyHash.", _t1_f03_04),
        TestCase("E2E-T1-F03-05", 1, "F03", "aws-dynamodb", "Layer 4 bridge.audit.v1 DENY on auth failure", "Verify DENY record with actorVerified=false.", _t1_f03_05),
        TestCase("E2E-T2-F03-01", 2, "F03", "aws-dynamodb", "Raw PII key redaction (AUDIT_LOG_RAW_KEYS=false)", "Ensure raw SSN key never leaks into Layer 4 JSON.", _t2_f03_01),
        TestCase("E2E-T2-F03-02", 2, "F03", "azure-blob-storage", "Client-spoofed audit headers stripped & rejected", "Ensure forged x-goog-custom-audit-* headers are never trusted.", _t2_f03_02),
        TestCase("E2E-T2-F03-03", 2, "F03", "aws-dynamodb", "AUDIT_PROFILE=mutations_and_denials write coverage", "Verify writes emit bridge.audit.v1 with non-empty traceId.", _t2_f03_03),
        TestCase("E2E-T2-F03-04", 2, "F03", "aws-dynamodb", "Blocked DeleteTable emits DENY audit record", "Verify cpguard denial emits bridge.audit.v1 DENY.", _t2_f03_04),
        TestCase("E2E-T2-F03-05", 2, "F03", "aws-sqs-sns", "SQS MD5OfMessageAttributes excludes audit attrs", "Verify ce-actorsubject/x-bridge-* excluded from SQS MD5.", _t2_f03_05),

        # F04 — bridgecore/cpguard
        TestCase("E2E-T1-F04-01", 1, "F04", "aws-dynamodb", "Data-plane PutItem/GetItem permitted in prod", "Verify data operations succeed with AUTO_PROVISION_DEV=false.", _t1_f04_01),
        TestCase("E2E-T1-F04-02", 1, "F04", "aws-dynamodb", "control_read discovery permitted in prod", "Verify ListTables and DescribeTable succeed in prod.", _t1_f04_02),
        TestCase("E2E-T1-F04-03", 1, "F04", "aws-dynamodb", "Idempotent CreateTable verify-only passes in prod", "CreateTable on existing provisioned table returns 200.", _t1_f04_03),
        TestCase("E2E-T1-F04-04", 1, "F04", "bridgecore", "AUTO_PROVISION_DEV=true allows ephemeral CreateTable", "Verify dev bridge provisions fresh table cleanly.", _t1_f04_04),
        TestCase("E2E-T1-F04-05", 1, "F04", "bridgecore", "ALLOW_DESTRUCTIVE_DEV=true allows ephemeral DeleteTable", "Verify dev destructive gate allows DeleteTable.", _t1_f04_05),
        TestCase("E2E-T2-F04-01", 2, "F04", "aws-dynamodb", "Unprovisioned CreateTable denied in prod", "Verify AccessDeniedException referencing Terraform.", _t2_f04_01),
        TestCase("E2E-T2-F04-02", 2, "F04", "aws-dynamodb", "DeleteTable denied in prod leaving table intact", "Verify DeleteTable returns AccessDeniedException.", _t2_f04_02),
        TestCase("E2E-T2-F04-03", 2, "F04", "bridgecore", "ALLOW_DESTRUCTIVE_DEV=false blocks DeleteTable in dev", "Verify independent destructive gate blocks DeleteTable.", _t2_f04_03),
        TestCase("E2E-T2-F04-04", 2, "F04", "azure-blob-storage", "Azure DeleteContainer denied in prod (403 XML)", "Verify 403 XML error on container delete in prod.", _t2_f04_04),
        TestCase("E2E-T2-F04-05", 2, "F04", "secrets-config-kms", "KMS ScheduleKeyDeletion denied in prod", "Verify KMS destructive DDL returns AccessDeniedException.", _t2_f04_05),

        # F05 — bridgecore/errmap
        TestCase("E2E-T1-F05-01", 1, "F05", "aws-dynamodb", "DDB ConditionalCheckFailedException + CRC32", "Verify 400 ConditionalCheckFailedException matching golden probe.", _t1_f05_01),
        TestCase("E2E-T1-F05-02", 1, "F05", "aws-s3-advanced", "RESOURCE_EXHAUSTED -> S3 503 SlowDown & DDB throttle", "Inject RESOURCE_EXHAUSTED via mockgcp and verify mappings.", _t1_f05_02),
        TestCase("E2E-T1-F05-03", 1, "F05", "azure-cosmos-nosql", "Cosmos 429 (substatus 3200) & 449 RetryWith", "Inject RESOURCE_EXHAUSTED and ABORTED and verify Cosmos headers.", _t1_f05_03),
        TestCase("E2E-T1-F05-04", 1, "F05", "azure-cosmos-nosql", "Cosmos 412 ETag & 404 substatus 0 vs 1003", "Verify Cosmos precondition and 404 substatus discriminator.", _t1_f05_04),
        TestCase("E2E-T1-F05-05", 1, "F05", "aws-s3-advanced", "S3 404 NoSuchBucket XML envelope", "Verify S3 XML error envelope and request ID headers.", _t1_f05_05),
        TestCase("E2E-T2-F05-01", 2, "F05", "aws-dynamodb", "TransactionCanceledException positional CancellationReasons", "Verify 2-element CancellationReasons [None, ConditionalCheckFailed].", _t2_f05_01),
        TestCase("E2E-T2-F05-02", 2, "F05", "aws-dynamodb", "UNAVAILABLE/DEADLINE_EXCEEDED never leak Go stack traces", "Verify clean 500/503 wire errors without internal details.", _t2_f05_02),
        TestCase("E2E-T2-F05-03", 2, "F05", "secrets-config-kms", "KMS Decrypt mismatched AAD -> InvalidCiphertextException", "Verify 400 InvalidCiphertextException on AAD mismatch.", _t2_f05_03),
        TestCase("E2E-T2-F05-04", 2, "F05", "azure-blob-storage", "Azure Blob wrong MD5/CRC64 -> 400 Md5/Crc64Mismatch", "Verify rejected upload does not persist blob.", _t2_f05_04),
        TestCase("E2E-T2-F05-05", 2, "F05", "aws-s3-advanced", "S3 wrong CRC32C (400 BadDigest) & If-Match (412)", "Verify S3 checksum and precondition failure envelopes.", _t2_f05_05),

        # F06 — bridgecore/telemetry
        TestCase("E2E-T1-F06-01", 1, "F06", "aws-dynamodb", "/healthz/live and /healthz/ready (<500ms JSON)", "Verify liveness and readiness probe contracts.", _t1_f06_01),
        TestCase("E2E-T1-F06-02", 1, "F06", "aws-dynamodb", "/metrics exports all 5 mandatory Prometheus metrics", "Verify all 5 canonical gcp_bridge_* metric names.", _t1_f06_02),
        TestCase("E2E-T1-F06-03", 1, "F06", "aws-dynamodb", "W3C traceparent end-to-end propagation", "Verify W3C traceparent trace ID reaches mockgcp.", _t1_f06_03),
        TestCase("E2E-T1-F06-04", 1, "F06", "aws-dynamodb", "AWS X-Amzn-Trace-Id -> W3C trace ID conversion", "Verify X-Ray trace header converts to 32-hex W3C ID.", _t1_f06_04),
        TestCase("E2E-T1-F06-05", 1, "F06", "azure-blob-storage", "Azure Diagnostic-Id -> W3C trace ID conversion", "Verify Azure Diagnostic-Id converts to 32-hex W3C ID.", _t1_f06_05),
        TestCase("E2E-T2-F06-01", 2, "F06", "aws-dynamodb", "Ops probes bypass auth middleware cleanly", "Verify unauthenticated /healthz/* and /metrics return 200.", _t2_f06_01),
        TestCase("E2E-T2-F06-02", 2, "F06", "aws-dynamodb", "Malformed trace headers handled with fresh trace ID", "Verify bad traceparent/X-Ray never 500s.", _t2_f06_02),
        TestCase("E2E-T2-F06-03", 2, "F06", "aws-dynamodb", "Prometheus request counters, labels & histograms increment", "Verify requests_total rises >=3 with required labels.", _t2_f06_03),
        TestCase("E2E-T2-F06-04", 2, "F06", "bridgecore", "Unreachable backend: /healthz/live 200 vs /healthz/ready 503", "Verify readiness degrades to 503 while liveness stays 200.", _t2_f06_04),
        TestCase("E2E-T2-F06-05", 2, "F06", "aws-dynamodb", "Approximated option increments unmapped_feature_warnings_total", "Verify ReturnConsumedCapacity=INDEXES increments warning counter.", _t2_f06_05),

        # F07 — bridgecore/gcpclient, codec, lease, cache
        TestCase("E2E-T1-F07-01", 1, "F07", "aws-dynamodb", "BILINGUAL_NATIVE direct Firestore emulator readback", "Verify Stage 3 native client can read Stage 1 written fields.", _t1_f07_01),
        TestCase("E2E-T1-F07-02", 1, "F07", "aws-dynamodb", "38-digit decimal N lossless round-trip", "Verify arbitrary-precision numeric string survives round-trip.", _t1_f07_02),
        TestCase("E2E-T1-F07-03", 1, "F07", "secrets-config-kms", "20 concurrent GetSecretValue singleflight cache coalescing", "Verify <=2 backend AccessSecretVersion calls across 20 concurrent callers.", _t1_f07_03),
        TestCase("E2E-T1-F07-04", 1, "F07", "aws-sqs-sns", ">600s SQS lease renewer updates gcp_bridge_active_leases", "Verify VisibilityTimeout=900 increments and cleans up active leases.", _t1_f07_04),
        TestCase("E2E-T1-F07-05", 1, "F07", "aws-s3-advanced", "4 MiB aws-chunked streaming upload & SHA-256 download", "Verify streaming CRC32C trailer and bit-exact download.", _t1_f07_05),
        TestCase("E2E-T2-F07-01", 2, "F07", "secrets-config-kms", "Principal-partitioned cache prevents cross-tenant bleed", "Verify denied Principal B gets 403 despite Principal A cache hit.", _t2_f07_01),
        TestCase("E2E-T2-F07-02", 2, "F07", "secrets-config-kms", "PutSecretValue write-through cache invalidation", "Verify immediate GetSecretValue returns updated secret v2.", _t2_f07_02),
        TestCase("E2E-T2-F07-03", 2, "F07", "aws-dynamodb", "64 concurrent mixed PutItem/GetItem gRPC pool stress", "Verify 100% 200 OK under concurrent multiplexing.", _t2_f07_03),
        TestCase("E2E-T2-F07-04", 2, "F07", "aws-sqs-sns", "Double DeleteMessage keeps gcp_bridge_active_leases >= 0", "Verify idempotent/clean handling and non-negative lease gauge.", _t2_f07_04),
        TestCase("E2E-T2-F07-05", 2, "F07", "aws-dynamodb", "BILINGUAL_NATIVE preserves SS vs L type distinction", "Verify companion type metadata distinguishes SS from L.", _t2_f07_05),

        # F08 — 5-Language Stage 2 SDK Workspaces & Core
        TestCase("E2E-T1-F08-01", 1, "F08", "sdks-core", "Python uv workspace & cloud-migration-bridges-core", "Verify Python core workspace, unit tests, and BridgeClient contract.", _t1_f08_01),
        TestCase("E2E-T1-F08-02", 1, "F08", "sdks-core", "TypeScript pnpm workspace & @cloud-migration-bridges/core", "Verify TS core workspace, exported symbols, and pnpm test.", _t1_f08_02),
        TestCase("E2E-T1-F08-03", 1, "F08", "sdks-core", "Java 21 Maven multi-module & io.github.mdhedley:core", "Verify Java 21 parent/core POMs, symbols, and mvn test.", _t1_f08_03),
        TestCase("E2E-T1-F08-04", 1, "F08", "sdks-core", "C#/.NET 8 solution & CloudMigrationBridges.Core", "Verify .NET 8 solution, symbols, and dotnet test.", _t1_f08_04),
        TestCase("E2E-T1-F08-05", 1, "F08", "sdks-core", "Go 1.24 sdks/go/core module & go test -race", "Verify Go 1.24 core go.mod, go doc symbols, and race tests.", _t1_f08_05),
        TestCase("E2E-T2-F08-01", 2, "F08", "sdks-core", "Zero FFI / Zero Cgo across all 5 SDK cores", "Scan all 5 core source trees for forbidden FFI/Cgo patterns.", _t2_f08_01),
        TestCase("E2E-T2-F08-02", 2, "F08", "sdks-core", "SchemaMode defaults to BILINGUAL_NATIVE & rejects invalid", "Verify default mode and rejection of invalid enum values.", _t2_f08_02),
        TestCase("E2E-T2-F08-03", 2, "F08", "sdks-core", "with_audit_actor redacts raw JWT signature secrets", "Verify actor repr/str never leaks raw token signature.", _t2_f08_03),
        TestCase("E2E-T2-F08-04", 2, "F08", "sdks-core", "Cross-language golden vector test runner wiring", "Verify all 5 SDK core test suites exist and test contracts.", _t2_f08_04),
        TestCase("E2E-T2-F08-05", 2, "F08", "sdks-core", "Micro-package dependency isolation in core", "Verify core manifests pull zero heavy data-plane GCP SDKs.", _t2_f08_05),

        # F09 — Composable Terraform Base (_shared)
        TestCase("E2E-T1-F09-01", 1, "F09", "terraform-shared", "_shared layout, terraform fmt -check & validate", "Verify _shared files, formatting, and hermetic validation.", _t1_f09_01),
        TestCase("E2E-T1-F09-02", 1, "F09", "terraform-shared", "Hermetic terraform test (mock_provider google)", "Run _shared terraform test with cleared GCP credentials.", _t1_f09_02),
        TestCase("E2E-T1-F09-03", 1, "F09", "terraform-shared", "All 18 canonical variables & safe defaults", "Verify variables.tf declares all 18 canonical inputs and defaults.", _t1_f09_03),
        TestCase("E2E-T1-F09-04", 1, "F09", "terraform-shared", "6 canonical outputs & sidecar_spec rendering", "Verify sidecar_spec outputs Cloud Run + GKE native sidecar specs.", _t1_f09_04),
        TestCase("E2E-T1-F09-05", 1, "F09", "terraform-shared", "resources_only emits stage2_sdk_config without sidecar", "Verify Stage 2 migration topology output contract.", _t1_f09_05),
        TestCase("E2E-T2-F09-01", 2, "F09", "terraform-shared", "Reject cloud_run_internal + WORKLOAD_PASSTHROUGH", "Verify security guardrail blocks passthrough on internal gateway.", _t2_f09_01),
        TestCase("E2E-T2-F09-02", 2, "F09", "terraform-shared", "Reject invalid topology/auth/audit/schema enums", "Verify all 4 invalid enum inputs fail Terraform validation.", _t2_f09_02),
        TestCase("E2E-T2-F09-03", 2, "F09", "terraform-shared", "cloud_run_internal requires vpc_network_id", "Verify null vpc fails while supplied vpc renders internal_service_uri.", _t2_f09_03),
        TestCase("E2E-T2-F09-04", 2, "F09", "terraform-shared", "compliance_strict & immutable_audit_retention_days bounds", "Verify 2555 days succeeds and 0 days fails validation.", _t2_f09_04),
        TestCase("E2E-T2-F09-05", 2, "F09", "terraform-shared", "FinOps labels propagation & auto_provision_dev=false", "Verify labels pass cleanly and AUTO_PROVISION_DEV defaults false.", _t2_f09_05),

        # F10 — Layer 1/2 Conformance Harness & mockgcp
        TestCase("E2E-T1-F10-01", 1, "F10", "mockgcp", "docker-compose.emulators.yml defines all 5 emulators", "Verify Firestore, Spanner, Bigtable, Pub/Sub, fake-gcs-server.", _t1_f10_01),
        TestCase("E2E-T1-F10-02", 1, "F10", "mockgcp", "Live mockgcp health & RFC 8693 /v1/token exchange", "Verify mockgcp healthz and Bearer token minting.", _t1_f10_02),
        TestCase("E2E-T1-F10-03", 1, "F10", "mockgcp", "Live mockgcp KMS & Secret Manager round-trip", "Verify mockgcp encrypt/decrypt with AAD and secret access.", _t1_f10_03),
        TestCase("E2E-T1-F10-04", 1, "F10", "mockgcp", "All 39 live golden wire vectors & cohort coverage", "Verify 31 AWS + 8 Azure probes, spec lock, and 10+ cohort apps.", _t1_f10_04),
        TestCase("E2E-T1-F10-05", 1, "F10", "mockgcp", "Root Makefile conformance targets & dry-run", "Verify required Makefile targets and make -n execution.", _t1_f10_05),
        TestCase("E2E-T2-F10-01", 2, "F10", "mockgcp", "mockgcp Audit Verifier records request reason & actor", "Verify X-Goog-Request-Reason and custom actor capture.", _t2_f10_01),
        TestCase("E2E-T2-F10-02", 2, "F10", "mockgcp", "mockgcp Fault Injector triggers 429 & resets cleanly", "Verify POST/DELETE fault injection lifecycle.", _t2_f10_02),
        TestCase("E2E-T2-F10-03", 2, "F10", "mockgcp", "mockgcp KMS rejects tampered ciphertext & wrong AAD", "Verify authentic AEAD rejection on decrypt.", _t2_f10_03),
        TestCase("E2E-T2-F10-04", 2, "F10", "mockgcp", "mockgcp STS rejects invalid grant_type & missing token", "Verify OAuth2 400 error JSON responses.", _t2_f10_04),
        TestCase("E2E-T2-F10-05", 2, "F10", "mockgcp", "Layer 3 Cohort FinOps caps & SPDX license enforcement", "Verify <=$25 cap, <=100 Spanner PUs, <=1 BT node, permissive licenses.", _t2_f10_05),

        # F11 — bridge-compass CLI MVP
        TestCase("E2E-T1-F11-01", 1, "F11", "bridge-compass", "scan --format json detects all 5 SDK languages", "Scan synthetic 5-language repo and verify detected bridges.", _t1_f11_01),
        TestCase("E2E-T1-F11-02", 1, "F11", "bridge-compass", "scan emits Markdown & HTML reports via --output", "Verify Markdown headings and HTML tags written to files.", _t1_f11_02),
        TestCase("E2E-T1-F11-03", 1, "F11", "bridge-compass", "scan classifies all 4 readiness tiers accurately", "Verify PASS_NATIVE_GCP, PASS_STAGE1, WARN_CONFIG_OR_SCALE, BLOCKER_UNSUPPORTED.", _t1_f11_03),
        TestCase("E2E-T1-F11-04", 1, "F11", "bridge-compass", "init-terraform generates formatted starter wiring", "Verify module references, app_env_vars, and terraform fmt -check.", _t1_f11_04),
        TestCase("E2E-T1-F11-05", 1, "F11", "bridge-compass", "plan-evolution --target-stage 2 maps call sites", "Verify Stage 2 wrapper package mapping output.", _t1_f11_05),
        TestCase("E2E-T2-F11-01", 2, "F11", "bridge-compass", "scan handles empty directory cleanly (0 findings, no NaN)", "Verify clean JSON on empty directory.", _t2_f11_01),
        TestCase("E2E-T2-F11-02", 2, "F11", "bridge-compass", "scan rejects nonexistent path & bogus --format cleanly", "Verify non-zero exit without Go panic.", _t2_f11_02),
        TestCase("E2E-T2-F11-03", 2, "F11", "bridge-compass", "scan detects IaC-only Terraform & CloudFormation templates", "Verify aws_* / azurerm_* / AWS::* resource detection.", _t2_f11_03),
        TestCase("E2E-T2-F11-04", 2, "F11", "bridge-compass", "scan skips binary files & node_modules vendor noise", "Verify zero findings from binary files or node_modules.", _t2_f11_04),
        TestCase("E2E-T2-F11-05", 2, "F11", "bridge-compass", "scan produces deterministic JSON across repeated runs", "Verify identical JSON findings across 2 consecutive runs.", _t2_f11_05),

        # F12 — Manifest Reconciliation & Wave 0 CI Upgrade
        TestCase("E2E-T1-F12-01", 1, "F12", "manifests-ci", "All manifests conform strictly to manifests/schema.json", "Validate every manifest against schema.json constraints.", _t1_f12_01),
        TestCase("E2E-T1-F12-02", 1, "F12", "manifests-ci", "Zero broken specPaths & 100% Tier-1 spec coverage", "Verify all specPaths exist and all 12 Tier-1 specs are referenced.", _t1_f12_02),
        TestCase("E2E-T1-F12-03", 1, "F12", "manifests-ci", "Canonical AWS_ENDPOINT_URL_EVENTBRIDGE / DYNAMODB_STREAMS & 12 modules", "Verify botocore canonical env vars and zero legacy combined modules.", _t1_f12_03),
        TestCase("E2E-T1-F12-04", 1, "F12", "manifests-ci", "Collision-free canonical sidecar ports (D-5)", "Verify distinct sidecar ports 8081..8091 across Tier-1 bridges.", _t1_f12_04),
        TestCase("E2E-T1-F12-05", 1, "F12", "manifests-ci", "pr-layer1-layer2.yml Wave 0 CI gates & $0 invariant", "Verify Go 1.26, bridge-compass, mockgcp, SDKs, tf test, zero live GCP auth.", _t1_f12_05),
        TestCase("E2E-T2-F12-01", 2, "F12", "manifests-ci", "Reconciled feature parity (no Phase-1 contradictions)", "Verify PageBlob/AppendBlob, Table API, S3 Tagging/Copy/Lock, TestEventPattern, PurgeQueue.", _t2_f12_01),
        TestCase("E2E-T2-F12-02", 2, "F12", "manifests-ci", "Zero broken relative Markdown links repo-wide", "Run exact PR CI relative markdown link check across repo.", _t2_f12_02),
        TestCase("E2E-T2-F12-03", 2, "F12", "manifests-ci", ".gitignore hygiene & zero tracked state/bytecode files", "Verify .gitignore patterns and git ls-files cleanliness.", _t2_f12_03),
        TestCase("E2E-T2-F12-04", 2, "F12", "manifests-ci", "Security defaults & least-privilege IAM across manifests", "Verify FEDERATED_PRINCIPAL default and no owner/editor/admin roles.", _t2_f12_04),
        TestCase("E2E-T2-F12-05", 2, "F12", "manifests-ci", "Global ID uniqueness & 5-language sdkIdentifiers completeness", "Verify unique bridge/limitation/alert IDs and all 5 SDK languages populated.", _t2_f12_05),
    ]
