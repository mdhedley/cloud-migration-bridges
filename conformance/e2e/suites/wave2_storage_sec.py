"""Wave 2 Storage, Secrets & KMS Opaque-Box E2E Tests: Features F17–F19 (30 tests).

Covers:
  - F17: azure-blob-storage (:8089) — 5 Tier 1 + 5 Tier 2 (2 live azure-blob.* golden probes)
  - F18: aws-s3-advanced (:8090) — 5 Tier 1 + 5 Tier 2 (3 live s3.* golden probes)
  - F19: secrets-config-kms (:8091) — 5 Tier 1 + 5 Tier 2 (8 live SM/SSM/KMS golden probes)

Pure Python 3.12 stdlib; zero internal Go imports; zero dummy/mock passes.
"""

from __future__ import annotations

import base64
import datetime
import gzip
import hashlib
import json
import sys
import time
import urllib.parse
import uuid
import xml.etree.ElementTree as ET
from typing import Any, Callable

sys.dont_write_bytecode = True

from .. import wire
from ..framework import HttpResponse, TestCase, TestContext


# ---------------------------------------------------------------------------
# Shared Wave 2 Helpers
# ---------------------------------------------------------------------------

def _run_id() -> str:
    return uuid.uuid4().hex[:8]


def _rfc1123_now() -> str:
    return datetime.datetime.now(datetime.timezone.utc).strftime("%a, %d %b %Y %H:%M:%S GMT")


def _iso_utc(delta_seconds: int = 0) -> str:
    dt = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(seconds=delta_seconds)
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def _xml_parse(xml_bytes: bytes, label: str = "XML") -> ET.Element:
    try:
        return ET.fromstring(xml_bytes)
    except ET.ParseError as exc:
        raise AssertionError(f"Malformed {label}: {exc}; raw={xml_bytes[:300]!r}") from exc


def _xml_local(tag: str) -> str:
    return tag.split("}", 1)[-1] if "}" in tag else tag


def _xml_find_text(xml_bytes: bytes, local_name: str, label: str = "XML") -> str | None:
    root = _xml_parse(xml_bytes, label=label)
    for el in root.iter():
        if _xml_local(el.tag) == local_name and el.text is not None:
            return el.text.strip()
    return None


def _xml_find_all_texts(xml_bytes: bytes, local_name: str, label: str = "XML") -> list[str]:
    root = _xml_parse(xml_bytes, label=label)
    out: list[str] = []
    for el in root.iter():
        if _xml_local(el.tag) == local_name and el.text is not None:
            out.append(el.text.strip())
    return out


def _xml_find_elements(root: ET.Element, local_name: str) -> list[ET.Element]:
    return [el for el in root.iter() if _xml_local(el.tag) == local_name]


def _b64_decode(ctx: TestContext, raw: Any, label: str) -> bytes:
    if not isinstance(raw, str) or not raw:
        ctx.fail(f"{label}: expected non-empty base64 string, got {raw!r}")
        raise AssertionError("unreachable")
    try:
        return base64.b64decode(raw, validate=True)
    except (ValueError, TypeError) as exc:
        ctx.fail(f"{label}: invalid base64 {raw!r}: {exc}")
        raise AssertionError("unreachable")


def _b64url_encode(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _b64url_decode(ctx: TestContext, raw: Any, label: str) -> bytes:
    if not isinstance(raw, str) or not raw:
        ctx.fail(f"{label}: expected non-empty base64url string, got {raw!r}")
        raise AssertionError("unreachable")
    pad = "=" * ((4 - len(raw) % 4) % 4)
    try:
        return base64.urlsafe_b64decode(raw + pad)
    except (ValueError, TypeError) as exc:
        ctx.fail(f"{label}: invalid base64url {raw!r}: {exc}")
        raise AssertionError("unreachable")


def _assert_no_internal_leak(ctx: TestContext, resp: HttpResponse, label: str) -> None:
    txt = resp.text()
    ctx.assert_not_in("goroutine ", txt, f"{label}: leaked Go stack trace")
    ctx.assert_not_in("rpc error: code =", txt, f"{label}: leaked raw gRPC error")


def _assert_positive_int(ctx: TestContext, raw_val: str, label: str) -> None:
    try:
        val = int(raw_val.strip())
    except ValueError as exc:
        ctx.fail(f"{label}: expected integer header, got {raw_val!r} ({exc})")
        return
    ctx.assert_true(val > 0, f"{label}: expected positive integer, got {val}")


def _safe_cleanup(fn: Callable[[], None]) -> None:
    try:
        fn()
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


def _mockgcp_fault(ctx: TestContext, payload: dict[str, Any]) -> None:
    for path in ("/_debug/faults", "/_mockgcp/faults"):
        r = ctx.http_request(
            "POST",
            ctx.url("mockgcp", path),
            headers={"Content-Type": "application/json"},
            body=json.dumps(payload),
        )
        if r.status in (200, 201, 204):
            return
    ctx.fail(f"mockgcp fault injection rejected {payload!r}")


def _mockgcp_clear(ctx: TestContext) -> None:
    for path in ("/_debug/faults", "/_mockgcp/faults"):
        try:
            r = ctx.http_request("DELETE", ctx.url("mockgcp", path))
            if r.status in (200, 204):
                return
        except AssertionError:
            pass


# ---- Azure Blob Helpers ---------------------------------------------------

def _blob_acct(ctx: TestContext) -> str:
    return ctx.env.get("E2E_AZURE_ACCOUNT", "e2e").strip() or "e2e"


def _blob_container(ctx: TestContext) -> str:
    return (
        ctx.env.get("E2E_AZURE_BLOB_CONTAINER", "").strip()
        or ctx.env.get("E2E_BLOB_CONTAINER", "").strip()
        or "testcontainer"
    )


def _blob_url(ctx: TestContext, container: str, blob: str | None = None, query: str = "") -> str:
    base = ctx.targets.endpoint("azure-blob-storage")
    parsed_path = urllib.parse.urlparse(base).path.rstrip("/")
    acct = _blob_acct(ctx)
    prefix = "" if parsed_path.endswith(f"/{acct}") else f"/{acct}"
    path = f"{prefix}/{container}" if blob is None else f"{prefix}/{container}/{blob.lstrip('/')}"
    if query:
        path = f"{path}?{query.lstrip('?')}"
    return f"{base.rstrip('/')}{path}"


def _blob_service_url(ctx: TestContext, query: str) -> str:
    base = ctx.targets.endpoint("azure-blob-storage").rstrip("/")
    parsed_path = urllib.parse.urlparse(base).path.rstrip("/")
    acct = _blob_acct(ctx)
    prefix = "" if parsed_path.endswith(f"/{acct}") else f"/{acct}"
    return f"{base}{prefix}/?{query.lstrip('?')}"


def _blob_hdrs(version: str = "2026-10-06", extra: dict[str, str] | None = None) -> dict[str, str]:
    h = {
        "x-ms-version": version,
        "x-ms-date": _rfc1123_now(),
        "x-ms-client-request-id": str(uuid.uuid4()),
    }
    if extra:
        h.update(extra)
    return h


def _mint_udk(ctx: TestContext, subject: str = "udk-e2e@corp.com") -> dict[str, str]:
    start = _iso_utc(-60)
    expiry = _iso_utc(3600)
    body = f"<KeyInfo><Start>{start}</Start><Expiry>{expiry}</Expiry></KeyInfo>".encode("utf-8")
    r = ctx.http_request(
        "POST",
        _blob_service_url(ctx, "restype=service&comp=userdelegationkey"),
        headers=_blob_hdrs(
            version="2024-11-04",
            extra={
                "Authorization": f"Bearer {_valid_test_oidc_jwt(subject)}",
                "Content-Type": "application/xml",
            },
        ),
        body=body,
    )
    ctx.assert_status(r, 200, "GetUserDelegationKey")
    fields: dict[str, str] = {}
    for tag in ("SignedOid", "SignedTid", "SignedStart", "SignedExpiry", "SignedService", "SignedVersion", "Value"):
        val = _xml_find_text(r.body, tag, label="UserDelegationKey XML")
        ctx.assert_true(bool(val), f"UserDelegationKey missing <{tag}>: {r.text()[:300]!r}")
        fields[tag] = val or ""
    return fields


def _assert_azure_xml_error(
    ctx: TestContext,
    resp: HttpResponse,
    expected_status: int | tuple[int, ...],
    expected_codes: tuple[str, ...],
    label: str,
) -> str:
    ctx.assert_status(resp, expected_status, label)
    err_hdr = ctx.assert_header(resp, "x-ms-error-code")
    ctx.assert_in(err_hdr, expected_codes, f"{label}: x-ms-error-code")
    xml_code = _xml_find_text(resp.body, "Code", label=f"{label} XML")
    ctx.assert_eq(xml_code, err_hdr, f"{label}: XML <Code> must match x-ms-error-code")
    msg = _xml_find_text(resp.body, "Message", label=f"{label} XML")
    ctx.assert_true(bool(msg), f"{label}: missing XML <Message>")
    _assert_no_internal_leak(ctx, resp, label)
    return err_hdr


# ---- AWS S3 Helpers -------------------------------------------------------

def _s3_bucket(ctx: TestContext) -> str:
    return ctx.env.get("E2E_S3_BUCKET", "test-bucket").strip() or "test-bucket"


def _s3_lock_bucket(ctx: TestContext) -> str:
    return ctx.env.get("E2E_S3_LOCK_BUCKET", "").strip() or _s3_bucket(ctx)


def _s3_url(ctx: TestContext, bucket: str, key: str = "", query: str = "") -> str:
    path = f"/{bucket}" if not key else f"/{bucket}/{key.lstrip('/')}"
    if query:
        path = f"{path}?{query.lstrip('?')}"
    return ctx.url("aws-s3-advanced", path)


def _assert_s3_xml_error(
    ctx: TestContext,
    resp: HttpResponse,
    expected_status: int | tuple[int, ...],
    expected_codes: tuple[str, ...],
    label: str,
) -> str:
    ctx.assert_status(resp, expected_status, label)
    ctx.assert_header(resp, "x-amz-request-id")
    ctx.assert_header(resp, "x-amz-id-2")
    code = _xml_find_text(resp.body, "Code", label=f"{label} S3 error XML")
    ctx.assert_in(code, expected_codes, f"{label}: S3 XML <Code>")
    msg = _xml_find_text(resp.body, "Message", label=f"{label} S3 error XML")
    ctx.assert_true(bool(msg), f"{label}: S3 XML error missing <Message>")
    _assert_no_internal_leak(ctx, resp, label)
    return code or ""


def _sts_creds_for_s3(ctx: TestContext, subject: str = "s3-chunked@corp.com") -> tuple[str, str, str]:
    token = _valid_test_oidc_jwt(subject)
    form = urllib.parse.urlencode(
        {
            "Action": "AssumeRoleWithWebIdentity",
            "Version": "2011-06-15",
            "RoleArn": "arn:aws:iam::000000000000:role/e2e-s3-role",
            "RoleSessionName": f"e2e-{_run_id()}",
            "WebIdentityToken": token,
        }
    )
    sts_url = ctx.url("aws-s3-advanced", "/", subservice_env="AWS_ENDPOINT_URL_STS")
    r = ctx.http_request(
        "POST",
        sts_url,
        headers={"Content-Type": "application/x-www-form-urlencoded"},
        body=form.encode("utf-8"),
    )
    ctx.assert_status(r, 200, "S3 built-in STS AssumeRoleWithWebIdentity")
    ak = _xml_find_text(r.body, "AccessKeyId", label="STS XML") or ""
    sk = _xml_find_text(r.body, "SecretAccessKey", label="STS XML") or ""
    st = _xml_find_text(r.body, "SessionToken", label="STS XML") or ""
    ctx.assert_true(ak.startswith("ASIA"), f"Expected ephemeral ASIA* AccessKeyId, got {ak!r}")
    ctx.assert_true(bool(sk) and bool(st), "STS response missing SecretAccessKey or SessionToken")
    return ak, sk, st


# ---- F19 Secrets / SSM / KMS / KV / AppConfig Helpers ---------------------

def _sm_secret(ctx: TestContext) -> str:
    return ctx.env.get("E2E_SECRET_MUTABLE_ID", "e2e/mutable-secret")


def _sm_tenant_secret(ctx: TestContext) -> str:
    return ctx.env.get("E2E_SECRET_ID", "e2e/tenant-a-secret")


def _kms_sym_key(ctx: TestContext) -> str:
    return ctx.env.get("E2E_KMS_KEY_ID", "alias/e2e-sym-key")


def _kms_sign_key(ctx: TestContext) -> str:
    return ctx.env.get("E2E_KMS_SIGN_KEY_ID", "alias/e2e-sign-key")


def _kv_key(ctx: TestContext) -> str:
    return ctx.env.get("E2E_KV_KEY_NAME", "e2e-signing-key")


def _kv_cert(ctx: TestContext) -> str:
    return ctx.env.get("E2E_KV_CERT_NAME", "e2e-tls-cert")


def _aws_json11(
    ctx: TestContext,
    target: str,
    payload: dict[str, Any],
    *,
    subservice_env: str,
    extra_headers: dict[str, str] | None = None,
) -> HttpResponse:
    hdrs = {
        "Content-Type": "application/x-amz-json-1.1",
        "X-Amz-Target": target,
    }
    if extra_headers:
        hdrs.update(extra_headers)
    return ctx.http_request(
        "POST",
        ctx.url("secrets-config-kms", "/", subservice_env=subservice_env),
        headers=hdrs,
        body=json.dumps(payload, separators=(",", ":")),
    )


def _assert_aws_json11_error(
    ctx: TestContext,
    resp: HttpResponse,
    expected_status: int | tuple[int, ...],
    expected_suffix: str,
    label: str,
) -> dict[str, Any]:
    ctx.assert_status(resp, expected_status, label)
    ctx.assert_header(resp, "content-type", contains="application/x-amz-json-1.1")
    ctx.assert_header(resp, "x-amzn-requestid")
    doc = resp.json_dict()
    err_type = str(doc.get("__type", ""))
    ctx.assert_true(
        err_type.endswith(expected_suffix),
        f"{label}: expected __type ending with {expected_suffix!r}, got {err_type!r}",
    )
    msg = doc.get("Message") or doc.get("message") or ""
    ctx.assert_true(isinstance(msg, str) and bool(msg.strip()), f"{label}: missing error message in {doc!r}")
    _assert_no_internal_leak(ctx, resp, label)
    return doc


# ===========================================================================
# F17 — azure-blob-storage (10 Tests: 5 T1 + 5 T2)
# ===========================================================================

def _t1_f17_01(ctx: TestContext) -> None:
    run = _run_id()
    cont = _blob_container(ctx)
    blob = f"t1-01-{run}.bin"
    payload = b"hello-gcp-bridge"
    cid = str(uuid.uuid4())
    url = _blob_url(ctx, cont, blob)
    try:
        r_put = ctx.http_request(
            "PUT",
            url,
            headers=_blob_hdrs(
                version="2026-10-06",
                extra={
                    "x-ms-blob-type": "BlockBlob",
                    "Content-Type": "application/octet-stream",
                    "x-ms-client-request-id": cid,
                    "x-ms-meta-author": "ada",
                },
            ),
            body=payload,
        )
        ctx.verify_golden_headers(r_put, "azure", "azure-blob.PUT.201.2026-10-06")
        ctx.assert_eq(r_put.header("x-ms-client-request-id"), cid, "PUT client-request-id echo")
        ctx.assert_eq(wire.azure_crc64_b64(payload), "z+QzxxH3fnY=", "CRC64 sanity")

        r_full = ctx.http_request("GET", url, headers=_blob_hdrs(version="2026-10-06"))
        ctx.assert_status(r_full, 200, "BlockBlob full GET")
        ctx.assert_eq(r_full.body, payload, "BlockBlob body round-trip")
        ctx.assert_header(r_full, "content-md5", expected=wire.md5_b64(payload))
        ctx.assert_header(r_full, "x-ms-meta-author", expected="ada")
        ctx.assert_header(r_full, "x-ms-blob-type", expected="BlockBlob")

        cid2 = str(uuid.uuid4())
        r_range = ctx.http_request(
            "GET",
            url,
            headers=_blob_hdrs(
                version="2026-10-06",
                extra={
                    "x-ms-range": "bytes=0-4",
                    "x-ms-range-get-content-crc64": "true",
                    "x-ms-client-request-id": cid2,
                },
            ),
        )
        ctx.verify_golden_headers(r_range, "azure", "azure-blob.GET.206.2026-10-06")
        ctx.assert_eq(r_range.body, b"hello", "BlockBlob range bytes")
        ctx.assert_header(r_range, "content-range", expected="bytes 0-4/16")
        ctx.assert_header(r_range, "x-ms-content-crc64", expected=wire.azure_crc64_b64(b"hello"))
        ctx.assert_eq(r_range.header("x-ms-client-request-id"), cid2, "Range GET client-request-id echo")

        r_head = ctx.http_request("HEAD", url, headers=_blob_hdrs(version="2024-11-04"))
        ctx.assert_status(r_head, 200, "BlockBlob HEAD dynamic version")
        ctx.assert_header(r_head, "x-ms-version", expected="2024-11-04")
        ctx.assert_header(r_head, "content-length", expected="16")
    finally:
        _safe_cleanup(lambda: ctx.http_request("DELETE", url, headers=_blob_hdrs()))


def _t1_f17_02(ctx: TestContext) -> None:
    run = _run_id()
    cont = _blob_container(ctx)
    blob = f"t1-02-tree-{run}.bin"
    url = _blob_url(ctx, cont, blob)
    block_ids: list[str] = []
    expected_parts: list[bytes] = []
    try:
        for i in range(35):
            bid = base64.b64encode(f"blk-{i:04d}".encode("ascii")).decode("ascii")
            blk_bytes = f"chunk-{i:04d}-".encode("ascii") + bytes([i % 251]) * 128
            block_ids.append(bid)
            expected_parts.append(blk_bytes)
            r_blk = ctx.http_request(
                "PUT",
                _blob_url(ctx, cont, blob, f"comp=block&blockid={urllib.parse.quote(bid, safe='')}"),
                headers=_blob_hdrs(extra={"Content-Type": "application/octet-stream"}),
                body=blk_bytes,
            )
            ctx.assert_status(r_blk, 201, f"StageBlock #{i}")
            ctx.assert_header(r_blk, "x-ms-content-crc64", expected=wire.azure_crc64_b64(blk_bytes))
            ctx.assert_header(r_blk, "x-ms-request-server-encrypted", expected="true")

        xml_items = "".join(f"<Latest>{bid}</Latest>" for bid in block_ids)
        commit_xml = f'<?xml version="1.0" encoding="utf-8"?><BlockList>{xml_items}</BlockList>'.encode("utf-8")
        r_commit = ctx.http_request(
            "PUT",
            _blob_url(ctx, cont, blob, "comp=blocklist"),
            headers=_blob_hdrs(
                extra={
                    "Content-Type": "application/xml",
                    "x-ms-blob-content-type": "application/octet-stream",
                }
            ),
            body=commit_xml,
            timeout=max(ctx.timeout, 20.0),
        )
        ctx.assert_status(r_commit, 201, "CommitBlockList (35 blocks)")
        ctx.assert_header(r_commit, "etag")
        ctx.assert_header(r_commit, "x-ms-request-id")

        r_bl = ctx.http_request(
            "GET",
            _blob_url(ctx, cont, blob, "comp=blocklist&blocklisttype=committed"),
            headers=_blob_hdrs(),
        )
        ctx.assert_status(r_bl, 200, "GetBlockList committed")
        root = _xml_parse(r_bl.body, label="BlockList XML")
        committed_nodes = _xml_find_elements(root, "CommittedBlocks")
        ctx.assert_true(len(committed_nodes) == 1, "Expected <CommittedBlocks> section")
        names = [el.text.strip() for el in _xml_find_elements(committed_nodes[0], "Name") if el.text]
        ctx.assert_eq(names, block_ids, "Committed block IDs must match 35 staged blocks")

        r_get = ctx.http_request("GET", url, headers=_blob_hdrs())
        ctx.assert_status(r_get, 200, "GET composed 35-block blob")
        expected_bytes = b"".join(expected_parts)
        ctx.assert_eq(len(r_get.body), len(expected_bytes), "Composed blob byte length")
        ctx.assert_eq(wire.sha256_hex(r_get.body), wire.sha256_hex(expected_bytes), "Composed blob SHA-256")
    finally:
        _safe_cleanup(lambda: ctx.http_request("DELETE", url, headers=_blob_hdrs()))


def _t1_f17_03(ctx: TestContext) -> None:
    run = _run_id()
    cont = _blob_container(ctx)
    blob = f"append-{run}.log"
    url = _blob_url(ctx, cont, blob)
    try:
        r_create = ctx.http_request(
            "PUT",
            url,
            headers=_blob_hdrs(extra={"x-ms-blob-type": "AppendBlob", "Content-Length": "0"}),
            body=b"",
        )
        ctx.assert_status(r_create, 201, "Create AppendBlob")
        ctx.assert_header(r_create, "etag")

        r_a1 = ctx.http_request(
            "PUT",
            _blob_url(ctx, cont, blob, "comp=appendblock"),
            headers=_blob_hdrs(
                extra={
                    "x-ms-blob-condition-appendpos": "0",
                    "x-ms-blob-condition-maxsize": "1024",
                }
            ),
            body=b"line-1\n",
        )
        ctx.assert_status(r_a1, 201, "AppendBlock #1")
        ctx.assert_header(r_a1, "x-ms-blob-append-offset", expected="0")
        ctx.assert_header(r_a1, "x-ms-blob-committed-block-count", expected="1")

        r_a2 = ctx.http_request(
            "PUT",
            _blob_url(ctx, cont, blob, "comp=appendblock"),
            headers=_blob_hdrs(extra={"x-ms-blob-condition-appendpos": "7"}),
            body=b"line-2\n",
        )
        ctx.assert_status(r_a2, 201, "AppendBlock #2")
        ctx.assert_header(r_a2, "x-ms-blob-append-offset", expected="7")
        ctx.assert_header(r_a2, "x-ms-blob-committed-block-count", expected="2")

        r_a3 = ctx.http_request(
            "PUT",
            _blob_url(ctx, cont, blob, "comp=appendblock"),
            headers=_blob_hdrs(),
            body=b"line-3\n",
        )
        ctx.assert_status(r_a3, 201, "AppendBlock #3")
        ctx.assert_header(r_a3, "x-ms-blob-append-offset", expected="14")
        ctx.assert_header(r_a3, "x-ms-blob-committed-block-count", expected="3")

        r_get = ctx.http_request("GET", url, headers=_blob_hdrs())
        ctx.assert_status(r_get, 200, "GET AppendBlob")
        ctx.assert_header(r_get, "x-ms-blob-type", expected="AppendBlob")
        ctx.assert_header(r_get, "x-ms-blob-committed-block-count", expected="3")
        ctx.assert_eq(r_get.body, b"line-1\nline-2\nline-3\n", "AppendBlob concatenated content")
    finally:
        _safe_cleanup(lambda: ctx.http_request("DELETE", url, headers=_blob_hdrs()))


def _parse_page_ranges(ctx: TestContext, xml_bytes: bytes) -> list[tuple[int, int]]:
    root = _xml_parse(xml_bytes, label="PageList XML")
    ranges: list[tuple[int, int]] = []
    for pr in _xml_find_elements(root, "PageRange"):
        s_els = _xml_find_elements(pr, "Start")
        e_els = _xml_find_elements(pr, "End")
        ctx.assert_true(bool(s_els and e_els and s_els[0].text and e_els[0].text), "Malformed <PageRange>")
        try:
            ranges.append((int((s_els[0].text or "").strip()), int((e_els[0].text or "").strip())))
        except ValueError as exc:
            ctx.fail(f"Non-integer PageRange bounds: {exc}")
    return ranges


def _t1_f17_04(ctx: TestContext) -> None:
    run = _run_id()
    cont = _blob_container(ctx)
    blob = f"page-{run}.bin"
    url = _blob_url(ctx, cont, blob)
    try:
        r_create = ctx.http_request(
            "PUT",
            url,
            headers=_blob_hdrs(
                extra={
                    "x-ms-blob-type": "PageBlob",
                    "x-ms-blob-content-length": "4096",
                    "Content-Length": "0",
                }
            ),
            body=b"",
        )
        ctx.assert_status(r_create, 201, "Create PageBlob")
        ctx.assert_header(r_create, "etag")

        r_p1 = ctx.http_request(
            "PUT",
            _blob_url(ctx, cont, blob, "comp=page"),
            headers=_blob_hdrs(extra={"x-ms-range": "bytes=0-511", "x-ms-page-write": "update"}),
            body=b"A" * 512,
        )
        ctx.assert_status(r_p1, 201, "PutPage extent 1")
        ctx.assert_header(r_p1, "x-ms-blob-sequence-number")

        r_p2 = ctx.http_request(
            "PUT",
            _blob_url(ctx, cont, blob, "comp=page"),
            headers=_blob_hdrs(extra={"x-ms-range": "bytes=2048-2559", "x-ms-page-write": "update"}),
            body=b"B" * 512,
        )
        ctx.assert_status(r_p2, 201, "PutPage extent 2")

        r_pl1 = ctx.http_request("GET", _blob_url(ctx, cont, blob, "comp=pagelist"), headers=_blob_hdrs())
        ctx.assert_status(r_pl1, 200, "GetPageRanges initial")
        ctx.assert_eq(_parse_page_ranges(ctx, r_pl1.body), [(0, 511), (2048, 2559)], "Sparse page extents")

        r_read = ctx.http_request(
            "GET",
            url,
            headers=_blob_hdrs(extra={"x-ms-range": "bytes=0-2559"}),
        )
        ctx.assert_status(r_read, (200, 206), "PageBlob sparse range read")
        ctx.assert_eq(len(r_read.body), 2560, "PageBlob read length")
        ctx.assert_eq(r_read.body[0:512], b"A" * 512, "PageBlob extent 1 bytes")
        ctx.assert_eq(r_read.body[512:2048], b"\x00" * 1536, "PageBlob unallocated zero-filled gap")
        ctx.assert_eq(r_read.body[2048:2560], b"B" * 512, "PageBlob extent 2 bytes")

        r_clr = ctx.http_request(
            "PUT",
            _blob_url(ctx, cont, blob, "comp=page"),
            headers=_blob_hdrs(
                extra={
                    "x-ms-range": "bytes=0-511",
                    "x-ms-page-write": "clear",
                    "Content-Length": "0",
                }
            ),
            body=b"",
        )
        ctx.assert_status(r_clr, 201, "PutPage clear extent 1")

        r_pl2 = ctx.http_request("GET", _blob_url(ctx, cont, blob, "comp=pagelist"), headers=_blob_hdrs())
        ctx.assert_status(r_pl2, 200, "GetPageRanges after clear")
        ctx.assert_eq(_parse_page_ranges(ctx, r_pl2.body), [(2048, 2559)], "Only extent 2 should remain")
    finally:
        _safe_cleanup(lambda: ctx.http_request("DELETE", url, headers=_blob_hdrs()))


def _t1_f17_05(ctx: TestContext) -> None:
    run = _run_id()
    acct = _blob_acct(ctx)
    cont = _blob_container(ctx)
    blob = f"t1-05-{run}.txt"
    payload = b"lease-tier-tag-sas"
    url = _blob_url(ctx, cont, blob)
    lease_id = ""
    try:
        r_put = ctx.http_request(
            "PUT",
            url,
            headers=_blob_hdrs(extra={"x-ms-blob-type": "BlockBlob", "Content-Type": "text/plain"}),
            body=payload,
        )
        ctx.assert_status(r_put, 201, "PUT blob for lease/tier/tag/SAS")

        # 1. Lease lifecycle
        r_acq = ctx.http_request(
            "PUT",
            _blob_url(ctx, cont, blob, "comp=lease"),
            headers=_blob_hdrs(extra={"x-ms-lease-action": "acquire", "x-ms-lease-duration": "15"}),
        )
        ctx.assert_status(r_acq, 201, "Acquire lease")
        lease_id = ctx.assert_header(r_acq, "x-ms-lease-id")

        r_h1 = ctx.http_request("HEAD", url, headers=_blob_hdrs())
        ctx.assert_status(r_h1, 200, "HEAD while leased")
        ctx.assert_header(r_h1, "x-ms-lease-state", expected="leased")
        ctx.assert_header(r_h1, "x-ms-lease-status", expected="locked")

        r_ren = ctx.http_request(
            "PUT",
            _blob_url(ctx, cont, blob, "comp=lease"),
            headers=_blob_hdrs(extra={"x-ms-lease-action": "renew", "x-ms-lease-id": lease_id}),
        )
        ctx.assert_status(r_ren, 200, "Renew lease")
        ctx.assert_header(r_ren, "x-ms-lease-id", expected=lease_id)

        r_rel = ctx.http_request(
            "PUT",
            _blob_url(ctx, cont, blob, "comp=lease"),
            headers=_blob_hdrs(extra={"x-ms-lease-action": "release", "x-ms-lease-id": lease_id}),
        )
        ctx.assert_status(r_rel, 200, "Release lease")
        lease_id = ""

        r_h2 = ctx.http_request("HEAD", url, headers=_blob_hdrs())
        ctx.assert_status(r_h2, 200, "HEAD after release")
        ctx.assert_header(r_h2, "x-ms-lease-state", expected="available")
        ctx.assert_header(r_h2, "x-ms-lease-status", expected="unlocked")

        # 2. Access Tiers
        for tier in ("Cool", "Hot"):
            r_tier = ctx.http_request(
                "PUT",
                _blob_url(ctx, cont, blob, "comp=tier"),
                headers=_blob_hdrs(extra={"x-ms-access-tier": tier}),
            )
            ctx.assert_status(r_tier, 200, f"SetBlobTier {tier}")
            r_ht = ctx.http_request("HEAD", url, headers=_blob_hdrs())
            ctx.assert_status(r_ht, 200, f"HEAD after tier {tier}")
            ctx.assert_header(r_ht, "x-ms-access-tier", expected=tier)

        # 3. Blob Tags
        tags_xml = (
            b'<?xml version="1.0" encoding="utf-8"?>'
            b"<Tags><TagSet>"
            b"<Tag><Key>env</Key><Value>prod</Value></Tag>"
            b"<Tag><Key>team</Key><Value>core</Value></Tag>"
            b"</TagSet></Tags>"
        )
        r_pt = ctx.http_request(
            "PUT",
            _blob_url(ctx, cont, blob, "comp=tags"),
            headers=_blob_hdrs(extra={"Content-Type": "application/xml"}),
            body=tags_xml,
        )
        ctx.assert_status(r_pt, 204, "SetBlobTags")
        r_gt = ctx.http_request("GET", _blob_url(ctx, cont, blob, "comp=tags"), headers=_blob_hdrs())
        ctx.assert_status(r_gt, 200, "GetBlobTags")
        tag_root = _xml_parse(r_gt.body, label="Blob Tags XML")
        parsed_tags: dict[str, str] = {}
        for t_el in _xml_find_elements(tag_root, "Tag"):
            k_els = _xml_find_elements(t_el, "Key")
            v_els = _xml_find_elements(t_el, "Value")
            if k_els and v_els and k_els[0].text is not None and v_els[0].text is not None:
                parsed_tags[k_els[0].text.strip()] = v_els[0].text.strip()
        ctx.assert_eq(parsed_tags, {"env": "prod", "team": "core"}, "Blob tags round-trip")

        # 4. User-Delegation SAS (sr=c and sr=b)
        udk = _mint_udk(ctx, subject="udk-t1@corp.com")
        sas_start = _iso_utc(-60)
        sas_exp = _iso_utc(1800)
        qs_c, _, _ = wire.azure_user_delegation_sas_sign(
            account_name=acct,
            container_name=cont,
            blob_name=None,
            permissions="rl",
            start=sas_start,
            expiry=sas_exp,
            skoid=udk["SignedOid"],
            sktid=udk["SignedTid"],
            skt=udk["SignedStart"],
            ske=udk["SignedExpiry"],
            sks=udk["SignedService"],
            skv=udk["SignedVersion"],
            delegation_key_b64=udk["Value"],
            sv="2024-11-04",
            sr="c",
        )
        r_list_c = ctx.http_request(
            "GET",
            _blob_url(ctx, cont, None, f"restype=container&comp=list&{qs_c}"),
            headers={"x-ms-version": "2024-11-04"},
        )
        ctx.assert_status(r_list_c, 200, "Container SAS (sr=c) list blobs")
        ctx.assert_in(blob, _xml_find_all_texts(r_list_c.body, "Name", label="Container list XML"), "Container SAS list contains blob")

        r_get_c = ctx.http_request(
            "GET",
            _blob_url(ctx, cont, blob, qs_c),
            headers={"x-ms-version": "2024-11-04"},
        )
        ctx.assert_status(r_get_c, 200, "Container SAS (sr=c) GET blob")
        ctx.assert_eq(r_get_c.body, payload, "Container SAS GET blob body")

        qs_b, _, _ = wire.azure_user_delegation_sas_sign(
            account_name=acct,
            container_name=cont,
            blob_name=blob,
            permissions="r",
            start=sas_start,
            expiry=sas_exp,
            skoid=udk["SignedOid"],
            sktid=udk["SignedTid"],
            skt=udk["SignedStart"],
            ske=udk["SignedExpiry"],
            sks=udk["SignedService"],
            skv=udk["SignedVersion"],
            delegation_key_b64=udk["Value"],
            sv="2024-11-04",
            sr="b",
        )
        r_get_b = ctx.http_request(
            "GET",
            _blob_url(ctx, cont, blob, qs_b),
            headers={"x-ms-version": "2024-11-04"},
        )
        ctx.assert_status(r_get_b, 200, "Blob SAS (sr=b) GET blob")
        ctx.assert_eq(r_get_b.body, payload, "Blob SAS GET blob body")
    finally:
        if lease_id:
            _safe_cleanup(
                lambda: ctx.http_request(
                    "PUT",
                    _blob_url(ctx, cont, blob, "comp=lease"),
                    headers=_blob_hdrs(extra={"x-ms-lease-action": "release", "x-ms-lease-id": lease_id}),
                )
            )
        _safe_cleanup(lambda: ctx.http_request("DELETE", url, headers=_blob_hdrs()))


def _t2_f17_01(ctx: TestContext) -> None:
    run = _run_id()
    cont = _blob_container(ctx)
    bad_url = _blob_url(ctx, cont, f"bad-page-{run}.bin")
    r_bad_len = ctx.http_request(
        "PUT",
        bad_url,
        headers=_blob_hdrs(
            extra={
                "x-ms-blob-type": "PageBlob",
                "x-ms-blob-content-length": "1000",
                "Content-Length": "0",
            }
        ),
        body=b"",
    )
    _assert_azure_xml_error(
        ctx, r_bad_len, 400, ("InvalidHeaderValue", "InvalidPageRange"), "Unaligned PageBlob length"
    )

    good_blob = f"good-page-{run}.bin"
    good_url = _blob_url(ctx, cont, good_blob)
    try:
        r_ok = ctx.http_request(
            "PUT",
            good_url,
            headers=_blob_hdrs(
                extra={
                    "x-ms-blob-type": "PageBlob",
                    "x-ms-blob-content-length": "4096",
                    "Content-Length": "0",
                }
            ),
            body=b"",
        )
        ctx.assert_status(r_ok, 201, "Create valid PageBlob")

        r_unaligned_start = ctx.http_request(
            "PUT",
            _blob_url(ctx, cont, good_blob, "comp=page"),
            headers=_blob_hdrs(extra={"x-ms-range": "bytes=1-512", "x-ms-page-write": "update"}),
            body=b"X" * 512,
        )
        _assert_azure_xml_error(ctx, r_unaligned_start, 400, ("InvalidPageRange",), "Unaligned start offset")

        r_unaligned_len = ctx.http_request(
            "PUT",
            _blob_url(ctx, cont, good_blob, "comp=page"),
            headers=_blob_hdrs(extra={"x-ms-range": "bytes=0-100", "x-ms-page-write": "update"}),
            body=b"Y" * 101,
        )
        _assert_azure_xml_error(ctx, r_unaligned_len, 400, ("InvalidPageRange",), "Unaligned page length")
    finally:
        _safe_cleanup(lambda: ctx.http_request("DELETE", good_url, headers=_blob_hdrs()))


def _t2_f17_02(ctx: TestContext) -> None:
    run = _run_id()
    cont = _blob_container(ctx)
    blob = f"bad-cksum-{run}.bin"
    url = _blob_url(ctx, cont, blob)
    r_md5 = ctx.http_request(
        "PUT",
        url,
        headers=_blob_hdrs(
            extra={
                "x-ms-blob-type": "BlockBlob",
                "Content-MD5": wire.md5_b64(b"wrong-payload"),
            }
        ),
        body=b"real-payload",
    )
    _assert_azure_xml_error(ctx, r_md5, 400, ("Md5Mismatch",), "Content-MD5 mismatch")

    r_crc = ctx.http_request(
        "PUT",
        url,
        headers=_blob_hdrs(
            extra={
                "x-ms-blob-type": "BlockBlob",
                "x-ms-content-crc64": wire.azure_crc64_b64(b"wrong-payload"),
            }
        ),
        body=b"real-payload",
    )
    _assert_azure_xml_error(ctx, r_crc, 400, ("Crc64Mismatch",), "x-ms-content-crc64 mismatch")

    r_get = ctx.http_request("GET", url, headers=_blob_hdrs())
    _assert_azure_xml_error(ctx, r_get, 404, ("BlobNotFound",), "Rejected blob must not exist")


def _t2_f17_03(ctx: TestContext) -> None:
    run = _run_id()
    cont = _blob_container(ctx)
    blob = f"leased-{run}.txt"
    url = _blob_url(ctx, cont, blob)
    lease_id = ""
    try:
        r_put = ctx.http_request(
            "PUT",
            url,
            headers=_blob_hdrs(extra={"x-ms-blob-type": "BlockBlob"}),
            body=b"protected-body",
        )
        ctx.assert_status(r_put, 201, "PUT blob for lease fence test")

        r_acq = ctx.http_request(
            "PUT",
            _blob_url(ctx, cont, blob, "comp=lease"),
            headers=_blob_hdrs(extra={"x-ms-lease-action": "acquire", "x-ms-lease-duration": "30"}),
        )
        ctx.assert_status(r_acq, 201, "Acquire lease")
        lease_id = ctx.assert_header(r_acq, "x-ms-lease-id")

        r_no_id = ctx.http_request(
            "PUT",
            url,
            headers=_blob_hdrs(extra={"x-ms-blob-type": "BlockBlob"}),
            body=b"overwrite-attempt",
        )
        _assert_azure_xml_error(ctx, r_no_id, 412, ("LeaseIdMissing",), "Overwrite without x-ms-lease-id")

        r_wrong_id = ctx.http_request(
            "DELETE",
            url,
            headers=_blob_hdrs(extra={"x-ms-lease-id": "00000000-0000-0000-0000-000000000000"}),
        )
        _assert_azure_xml_error(
            ctx, r_wrong_id, 412, ("LeaseIdMismatchWithBlobOperation",), "DELETE with wrong x-ms-lease-id"
        )

        r_chk = ctx.http_request("GET", url, headers=_blob_hdrs())
        ctx.assert_status(r_chk, 200, "Protected blob still readable")
        ctx.assert_eq(r_chk.body, b"protected-body", "Protected blob untouched")
    finally:
        if lease_id:
            _safe_cleanup(
                lambda: ctx.http_request(
                    "PUT",
                    _blob_url(ctx, cont, blob, "comp=lease"),
                    headers=_blob_hdrs(extra={"x-ms-lease-action": "release", "x-ms-lease-id": lease_id}),
                )
            )
        _safe_cleanup(lambda: ctx.http_request("DELETE", url, headers=_blob_hdrs()))


def _t2_f17_04(ctx: TestContext) -> None:
    run = _run_id()
    cont = _blob_container(ctx)
    blob = f"append-precond-{run}.log"
    url = _blob_url(ctx, cont, blob)
    try:
        r_cr = ctx.http_request(
            "PUT",
            url,
            headers=_blob_hdrs(extra={"x-ms-blob-type": "AppendBlob", "Content-Length": "0"}),
            body=b"",
        )
        ctx.assert_status(r_cr, 201, "Create AppendBlob for precondition test")
        r_ap = ctx.http_request("PUT", _blob_url(ctx, cont, blob, "comp=appendblock"), headers=_blob_hdrs(), body=b"hello")
        ctx.assert_status(r_ap, 201, "Initial append 5B")

        r_bad_pos = ctx.http_request(
            "PUT",
            _blob_url(ctx, cont, blob, "comp=appendblock"),
            headers=_blob_hdrs(extra={"x-ms-blob-condition-appendpos": "99"}),
            body=b"!",
        )
        _assert_azure_xml_error(ctx, r_bad_pos, 412, ("AppendPositionConditionNotMet",), "AppendPos mismatch")

        r_bad_max = ctx.http_request(
            "PUT",
            _blob_url(ctx, cont, blob, "comp=appendblock"),
            headers=_blob_hdrs(extra={"x-ms-blob-condition-maxsize": "8"}),
            body=b"0123456789",
        )
        _assert_azure_xml_error(ctx, r_bad_max, 412, ("MaxBlobSizeConditionNotMet",), "MaxBlobSize exceeded")

        r_nc = ctx.http_request("GET", _blob_url(ctx, f"missing-cont-{run}", "x.txt"), headers=_blob_hdrs(version="2026-10-06"))
        _assert_azure_xml_error(ctx, r_nc, 404, ("ContainerNotFound",), "Missing container 404")
        ctx.assert_header(r_nc, "x-ms-version", expected="2026-10-06")
        ctx.assert_header(r_nc, "x-ms-request-id")

        r_nb = ctx.http_request("GET", _blob_url(ctx, cont, f"missing-blob-{run}.txt"), headers=_blob_hdrs(version="2026-10-06"))
        _assert_azure_xml_error(ctx, r_nb, 404, ("BlobNotFound",), "Missing blob 404")
        ctx.assert_header(r_nb, "x-ms-version", expected="2026-10-06")
        ctx.assert_header(r_nb, "x-ms-request-id")
    finally:
        _safe_cleanup(lambda: ctx.http_request("DELETE", url, headers=_blob_hdrs()))


def _t2_f17_05(ctx: TestContext) -> None:
    run = _run_id()
    acct = _blob_acct(ctx)
    cont = _blob_container(ctx)
    blob = f"sas-neg-{run}.txt"
    url = _blob_url(ctx, cont, blob)
    try:
        r_put = ctx.http_request(
            "PUT",
            url,
            headers=_blob_hdrs(extra={"x-ms-blob-type": "BlockBlob"}),
            body=b"sas-guarded",
        )
        ctx.assert_status(r_put, 201, "PUT blob for SAS rejection test")
        udk = _mint_udk(ctx, subject="udk-t2@corp.com")

        # 1. Expired SAS
        qs_exp, _, _ = wire.azure_user_delegation_sas_sign(
            account_name=acct,
            container_name=cont,
            blob_name=blob,
            permissions="r",
            start=_iso_utc(-7200),
            expiry=_iso_utc(-3600),
            skoid=udk["SignedOid"],
            sktid=udk["SignedTid"],
            skt=udk["SignedStart"],
            ske=udk["SignedExpiry"],
            sks=udk["SignedService"],
            skv=udk["SignedVersion"],
            delegation_key_b64=udk["Value"],
            sv="2024-11-04",
            sr="b",
        )
        r_exp = ctx.http_request("GET", _blob_url(ctx, cont, blob, qs_exp), headers={"x-ms-version": "2024-11-04"})
        _assert_azure_xml_error(ctx, r_exp, 403, ("AuthenticationFailed",), "Expired User-Delegation SAS")

        # 2. Tampered permissions without re-signing
        qs_ok, _, _ = wire.azure_user_delegation_sas_sign(
            account_name=acct,
            container_name=cont,
            blob_name=blob,
            permissions="r",
            start=_iso_utc(-60),
            expiry=_iso_utc(1800),
            skoid=udk["SignedOid"],
            sktid=udk["SignedTid"],
            skt=udk["SignedStart"],
            ske=udk["SignedExpiry"],
            sks=udk["SignedService"],
            skv=udk["SignedVersion"],
            delegation_key_b64=udk["Value"],
            sv="2024-11-04",
            sr="b",
        )
        tampered_qs = qs_ok.replace("sp=r&", "sp=rw&")
        ctx.assert_false(
            wire.azure_user_delegation_sas_verify(
                account_name=acct,
                container_name=cont,
                blob_name=blob,
                query_string=tampered_qs,
                delegation_key_b64=udk["Value"],
            ),
            "Local SAS verify must confirm tampered query is invalid",
        )
        r_tamp = ctx.http_request("GET", _blob_url(ctx, cont, blob, tampered_qs), headers={"x-ms-version": "2024-11-04"})
        _assert_azure_xml_error(ctx, r_tamp, 403, ("AuthenticationFailed",), "Tampered User-Delegation SAS")
    finally:
        _safe_cleanup(lambda: ctx.http_request("DELETE", url, headers=_blob_hdrs()))


# ===========================================================================
# F18 — aws-s3-advanced (10 Tests: 5 T1 + 5 T2)
# ===========================================================================

def _t1_f18_01(ctx: TestContext) -> None:
    run = _run_id()
    bkt = _s3_bucket(ctx)
    k1 = f"t1-01-crc32-{run}.bin"
    k2 = f"t1-01-crc32c-{run}.bin"
    k3 = f"t1-01-crc64-{run}.bin"
    payload = b"hello-s3-bridge"
    expected_crc32 = wire.s3_crc32_b64(payload)
    ctx.assert_eq(expected_crc32, "Jjiemw==", "s3_crc32_b64 sanity")
    try:
        r_put = ctx.http_request(
            "PUT",
            _s3_url(ctx, bkt, k1),
            headers={
                "Content-Type": "binary/octet-stream",
                "x-amz-sdk-checksum-algorithm": "CRC32",
                "x-amz-checksum-crc32": expected_crc32,
            },
            body=payload,
        )
        ctx.verify_golden_headers(r_put, "aws", "s3.PutObject.200")

        r_get = ctx.http_request("GET", _s3_url(ctx, bkt, k1), headers={"x-amz-checksum-mode": "ENABLED"})
        ctx.verify_golden_headers(r_get, "aws", "s3.GetObject.200")
        ctx.assert_eq(r_get.body, payload, "S3 GetObject body")

        r_head = ctx.http_request("HEAD", _s3_url(ctx, bkt, k1), headers={"x-amz-checksum-mode": "ENABLED"})
        ctx.assert_status(r_head, 200, "S3 HeadObject CRC32")
        ctx.assert_header(r_head, "x-amz-checksum-crc32", expected=expected_crc32)
        ctx.assert_header(r_head, "content-length", expected=str(len(payload)))
        ctx.assert_header(r_head, "etag")

        r_del = ctx.http_request("DELETE", _s3_url(ctx, bkt, k1))
        ctx.verify_golden_headers(r_del, "aws", "s3.DeleteObject.204")

        # CRC32C & CRC64NVME round-trips
        vec = b"123456789"
        crc32c_val = wire.s3_crc32c_b64(vec)
        r_p2 = ctx.http_request(
            "PUT",
            _s3_url(ctx, bkt, k2),
            headers={"x-amz-sdk-checksum-algorithm": "CRC32C", "x-amz-checksum-crc32c": crc32c_val},
            body=vec,
        )
        ctx.assert_status(r_p2, 200, "S3 PutObject CRC32C")
        ctx.assert_header(r_p2, "x-amz-checksum-crc32c", expected=crc32c_val)
        r_h2 = ctx.http_request("HEAD", _s3_url(ctx, bkt, k2), headers={"x-amz-checksum-mode": "ENABLED"})
        ctx.assert_status(r_h2, 200, "S3 HeadObject CRC32C")
        ctx.assert_header(r_h2, "x-amz-checksum-crc32c", expected=crc32c_val)

        crc64_val = wire.s3_crc64nvme_b64(vec)
        r_p3 = ctx.http_request(
            "PUT",
            _s3_url(ctx, bkt, k3),
            headers={"x-amz-sdk-checksum-algorithm": "CRC64NVME", "x-amz-checksum-crc64nvme": crc64_val},
            body=vec,
        )
        ctx.assert_status(r_p3, 200, "S3 PutObject CRC64NVME")
        ctx.assert_header(r_p3, "x-amz-checksum-crc64nvme", expected=crc64_val)
        r_g3 = ctx.http_request("GET", _s3_url(ctx, bkt, k3), headers={"x-amz-checksum-mode": "ENABLED"})
        ctx.assert_status(r_g3, 200, "S3 GetObject CRC64NVME")
        ctx.assert_header(r_g3, "x-amz-checksum-crc64nvme", expected=crc64_val)
        ctx.assert_eq(r_g3.body, vec, "S3 GetObject CRC64NVME body")
    finally:
        for k in (k1, k2, k3):
            _safe_cleanup(lambda key=k: ctx.http_request("DELETE", _s3_url(ctx, bkt, key)))


def _put_s3_aws_chunked(
    ctx: TestContext,
    bkt: str,
    key: str,
    payload: bytes,
    *,
    content_encoding: str,
    ak: str,
    sk: str,
    st: str,
) -> tuple[HttpResponse, str]:
    url = _s3_url(ctx, bkt, key)
    parsed = urllib.parse.urlparse(url)
    crc32c_val = wire.s3_crc32c_b64(payload)
    amz_date = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    base_hdrs = {
        "Host": parsed.netloc,
        "Content-Encoding": content_encoding,
        "x-amz-decoded-content-length": str(len(payload)),
        "x-amz-sdk-checksum-algorithm": "CRC32C",
        "x-amz-trailer": "x-amz-checksum-crc32c",
    }
    signed_hdrs, seed_sig, k_sign, scope = wire.sigv4_sign_headers(
        method="PUT",
        path=parsed.path,
        query="",
        headers=base_hdrs,
        payload_hash=wire.AWS_CHUNKED_SIGNED_TRAILER,
        access_key=ak,
        secret_key=sk,
        region="us-east-1",
        service="s3",
        amz_date=amz_date,
        session_token=st,
    )
    framed = wire.encode_aws_chunked(
        payload,
        chunk_size=1024,
        mode=wire.AWS_CHUNKED_SIGNED_TRAILER,
        seed_sig=seed_sig,
        k_sign=k_sign,
        amz_date=amz_date,
        scope=scope,
        trailers={"x-amz-checksum-crc32c": crc32c_val},
    )
    resp = ctx.http_request("PUT", url, headers=signed_hdrs, body=framed)
    return resp, crc32c_val


def _t1_f18_02(ctx: TestContext) -> None:
    run = _run_id()
    bkt = _s3_bucket(ctx)
    k1 = f"t1-02-chunked-{run}.json"
    k2 = f"t1-02-gzip-{run}.gz"
    ak, sk, st = _sts_creds_for_s3(ctx)
    try:
        p1 = (b'{"event":"signup","run":"' + run.encode("ascii") + b'"}') * 200
        r_p1, crc1 = _put_s3_aws_chunked(
            ctx, bkt, k1, p1, content_encoding="aws-chunked", ak=ak, sk=sk, st=st
        )
        ctx.assert_status(r_p1, 200, "S3 aws-chunked PUT")
        ctx.assert_header(r_p1, "x-amz-checksum-crc32c", expected=crc1)
        r_g1 = ctx.http_request("GET", _s3_url(ctx, bkt, k1))
        ctx.assert_status(r_g1, 200, "S3 aws-chunked GET")
        ctx.assert_eq(r_g1.body, p1, "S3 aws-chunked decoded payload")
        ctx.assert_not_in("aws-chunked", (r_g1.header("content-encoding") or "").lower(), "aws-chunked must be stripped")

        p2 = gzip.compress(b"compressed-s3-payload-" + run.encode("ascii"))
        r_p2, _ = _put_s3_aws_chunked(
            ctx, bkt, k2, p2, content_encoding="gzip,aws-chunked", ak=ak, sk=sk, st=st
        )
        ctx.assert_status(r_p2, 200, "S3 gzip,aws-chunked PUT")
        r_g2 = ctx.http_request("GET", _s3_url(ctx, bkt, k2))
        ctx.assert_status(r_g2, 200, "S3 gzip,aws-chunked GET")
        ctx.assert_eq(r_g2.body, p2, "S3 gzip payload preserved")
        ctx.assert_header(r_g2, "content-encoding", expected="gzip")
    finally:
        for k in (k1, k2):
            _safe_cleanup(lambda key=k: ctx.http_request("DELETE", _s3_url(ctx, bkt, key)))


def _t1_f18_03(ctx: TestContext) -> None:
    run = _run_id()
    bkt = _s3_bucket(ctx)
    src_key = f"src-{run}.bin"
    mpu_key = f"mpu-{run}.bin"
    src_bytes = bytes((i * 31) % 256 for i in range(128 * 1024))
    part1_bytes = (b"P1-" + run.encode("ascii") + b"-") * ((5 * 1024 * 1024) // 12 + 1)
    part1_bytes = part1_bytes[: 5 * 1024 * 1024]
    upload_id = ""
    completed = False
    try:
        r_src = ctx.http_request("PUT", _s3_url(ctx, bkt, src_key), body=src_bytes)
        ctx.assert_status(r_src, 200, "PUT source object for UploadPartCopy")

        r_init = ctx.http_request("POST", _s3_url(ctx, bkt, mpu_key, "uploads"))
        ctx.assert_status(r_init, 200, "CreateMultipartUpload")
        upload_id = _xml_find_text(r_init.body, "UploadId", label="CreateMultipartUpload XML") or ""
        ctx.assert_true(bool(upload_id), "CreateMultipartUpload missing <UploadId>")

        r_p1 = ctx.http_request(
            "PUT",
            _s3_url(ctx, bkt, mpu_key, f"partNumber=1&uploadId={urllib.parse.quote(upload_id, safe='')}"),
            body=part1_bytes,
            timeout=max(ctx.timeout, 30.0),
        )
        ctx.assert_status(r_p1, 200, "UploadPart 1 (5 MiB)")
        etag1 = ctx.assert_header(r_p1, "etag")

        r_p2 = ctx.http_request(
            "PUT",
            _s3_url(ctx, bkt, mpu_key, f"partNumber=2&uploadId={urllib.parse.quote(upload_id, safe='')}"),
            headers={
                "x-amz-copy-source": f"/{bkt}/{src_key}",
                "x-amz-copy-source-range": "bytes=1024-66559",
            },
        )
        ctx.assert_status(r_p2, 200, "UploadPartCopy 2 (64 KiB slice)")
        etag2 = _xml_find_text(r_p2.body, "ETag", label="UploadPartCopy XML") or ""
        ctx.assert_true(bool(etag2), "UploadPartCopy missing <ETag>")

        comp_xml = (
            f"<CompleteMultipartUpload>"
            f"<Part><PartNumber>1</PartNumber><ETag>{etag1}</ETag></Part>"
            f"<Part><PartNumber>2</PartNumber><ETag>{etag2}</ETag></Part>"
            f"</CompleteMultipartUpload>"
        ).encode("utf-8")
        r_comp = ctx.http_request(
            "POST",
            _s3_url(ctx, bkt, mpu_key, f"uploadId={urllib.parse.quote(upload_id, safe='')}"),
            headers={"Content-Type": "application/xml"},
            body=comp_xml,
            timeout=max(ctx.timeout, 30.0),
        )
        ctx.assert_status(r_comp, 200, "CompleteMultipartUpload")
        ctx.assert_true(bool(_xml_find_text(r_comp.body, "ETag", label="CompleteMultipartUpload XML")), "Missing final ETag")
        completed = True

        r_get = ctx.http_request("GET", _s3_url(ctx, bkt, mpu_key), timeout=max(ctx.timeout, 30.0))
        ctx.assert_status(r_get, 200, "GET assembled MPU object")
        expected_full = part1_bytes + src_bytes[1024:66560]
        ctx.assert_eq(len(r_get.body), len(expected_full), "Assembled MPU byte length")
        ctx.assert_eq(wire.sha256_hex(r_get.body), wire.sha256_hex(expected_full), "Assembled MPU SHA-256")
    finally:
        if upload_id and not completed:
            _safe_cleanup(
                lambda: ctx.http_request(
                    "DELETE",
                    _s3_url(ctx, bkt, mpu_key, f"uploadId={urllib.parse.quote(upload_id, safe='')}"),
                )
            )
        for k in (src_key, mpu_key):
            _safe_cleanup(lambda key=k: ctx.http_request("DELETE", _s3_url(ctx, bkt, key)))


def _t1_f18_04(ctx: TestContext) -> None:
    run = _run_id()
    bkt = _s3_bucket(ctx)
    prefix = f"list-{run}/"
    keys = [f"{prefix}a.txt", f"{prefix}b.txt", f"{prefix}c.txt", f"{prefix}sub1/x.txt", f"{prefix}sub2/y.txt"]
    try:
        for k in keys:
            r_p = ctx.http_request("PUT", _s3_url(ctx, bkt, k), body=k.encode("utf-8"))
            ctx.assert_status(r_p, 200, f"Seed {k}")

        found_keys: list[str] = []
        found_prefixes: list[str] = []
        token: str | None = None
        truncated = True
        for _ in range(10):
            q = f"list-type=2&prefix={urllib.parse.quote(prefix, safe='')}&delimiter=%2F&max-keys=2"
            if token:
                q += f"&continuation-token={urllib.parse.quote(token, safe='')}"
            r_l = ctx.http_request("GET", _s3_url(ctx, bkt, "", q))
            ctx.assert_status(r_l, 200, "ListObjectsV2 page")
            root = _xml_parse(r_l.body, label="ListObjectsV2 XML")
            for c_el in _xml_find_elements(root, "Contents"):
                for k_el in _xml_find_elements(c_el, "Key"):
                    if k_el.text:
                        found_keys.append(k_el.text.strip())
            for cp_el in _xml_find_elements(root, "CommonPrefixes"):
                for p_el in _xml_find_elements(cp_el, "Prefix"):
                    if p_el.text:
                        found_prefixes.append(p_el.text.strip())
            is_trunc = (_xml_find_text(r_l.body, "IsTruncated") or "false").lower() == "true"
            if not is_trunc:
                truncated = False
                break
            token = _xml_find_text(r_l.body, "NextContinuationToken")
            ctx.assert_true(bool(token), "Truncated ListObjectsV2 missing NextContinuationToken")
        ctx.assert_false(truncated, "ListObjectsV2 pagination did not terminate within 10 pages")
        ctx.assert_eq(sorted(found_keys), [f"{prefix}a.txt", f"{prefix}b.txt", f"{prefix}c.txt"], "ListObjectsV2 keys")
        ctx.assert_eq(sorted(found_prefixes), [f"{prefix}sub1/", f"{prefix}sub2/"], "ListObjectsV2 CommonPrefixes")

        all_del_keys = keys + [f"{prefix}never-existed.txt"]
        del_xml = (
            "<Delete>" + "".join(f"<Object><Key>{k}</Key></Object>" for k in all_del_keys) + "</Delete>"
        ).encode("utf-8")
        r_del = ctx.http_request(
            "POST",
            _s3_url(ctx, bkt, "", "delete"),
            headers={"Content-Type": "application/xml", "Content-MD5": wire.md5_b64(del_xml)},
            body=del_xml,
        )
        ctx.assert_status(r_del, 200, "DeleteObjects batch")
        del_root = _xml_parse(r_del.body, label="DeleteObjects XML")
        deleted_els = _xml_find_elements(del_root, "Deleted")
        err_els = _xml_find_elements(del_root, "Error")
        ctx.assert_eq(len(deleted_els), 6, "DeleteObjects must report 6 Deleted entries (idempotent missing key)")
        ctx.assert_eq(len(err_els), 0, "DeleteObjects must report 0 Error entries")

        r_after = ctx.http_request(
            "GET", _s3_url(ctx, bkt, "", f"list-type=2&prefix={urllib.parse.quote(prefix, safe='')}")
        )
        ctx.assert_status(r_after, 200, "ListObjectsV2 after DeleteObjects")
        ctx.assert_eq(_xml_find_text(r_after.body, "KeyCount"), "0", "Prefix KeyCount after batch delete")
    finally:
        for k in keys:
            _safe_cleanup(lambda key=k: ctx.http_request("DELETE", _s3_url(ctx, bkt, key)))


def _t1_f18_05(ctx: TestContext) -> None:
    run = _run_id()
    bkt = _s3_lock_bucket(ctx)
    key = f"tag-lock-{run}.txt"
    try:
        r_put = ctx.http_request("PUT", _s3_url(ctx, bkt, key), body=b"tagged-and-locked")
        ctx.assert_status(r_put, 200, "PUT object for tagging & Object Lock")

        # 1. Untagged GetObjectTagging MUST return 200 OK with empty TagSet
        r_gt0 = ctx.http_request("GET", _s3_url(ctx, bkt, key, "tagging"))
        ctx.assert_status(r_gt0, 200, "Untagged GetObjectTagging must return 200 OK")
        root0 = _xml_parse(r_gt0.body, label="Empty Tagging XML")
        ctx.assert_eq(len(_xml_find_elements(root0, "Tag")), 0, "Empty TagSet must have 0 <Tag> elements")

        # 2. Put/Get/Head/Delete Tagging
        tag_xml = (
            b"<Tagging><TagSet>"
            b"<Tag><Key>env</Key><Value>prod</Value></Tag>"
            b"<Tag><Key>tier</Key><Value>gold</Value></Tag>"
            b"</TagSet></Tagging>"
        )
        r_pt = ctx.http_request(
            "PUT",
            _s3_url(ctx, bkt, key, "tagging"),
            headers={"Content-Type": "application/xml", "Content-MD5": wire.md5_b64(tag_xml)},
            body=tag_xml,
        )
        ctx.assert_status(r_pt, 200, "PutObjectTagging")

        r_gt1 = ctx.http_request("GET", _s3_url(ctx, bkt, key, "tagging"))
        ctx.assert_status(r_gt1, 200, "GetObjectTagging after Put")
        root1 = _xml_parse(r_gt1.body, label="Tagging XML")
        tags = {}
        for t_el in _xml_find_elements(root1, "Tag"):
            k_e = _xml_find_elements(t_el, "Key")
            v_e = _xml_find_elements(t_el, "Value")
            if k_e and v_e and k_e[0].text and v_e[0].text:
                tags[k_e[0].text.strip()] = v_e[0].text.strip()
        ctx.assert_eq(tags, {"env": "prod", "tier": "gold"}, "Object tags round-trip")

        r_hd = ctx.http_request("HEAD", _s3_url(ctx, bkt, key))
        ctx.assert_status(r_hd, 200, "HeadObject tagging-count")
        ctx.assert_header(r_hd, "x-amz-tagging-count", expected="2")

        r_dt = ctx.http_request("DELETE", _s3_url(ctx, bkt, key, "tagging"))
        ctx.assert_status(r_dt, 204, "DeleteObjectTagging")
        r_gt2 = ctx.http_request("GET", _s3_url(ctx, bkt, key, "tagging"))
        ctx.assert_status(r_gt2, 200, "GetObjectTagging after delete")
        ctx.assert_eq(len(_xml_find_elements(_xml_parse(r_gt2.body), "Tag")), 0, "TagSet empty after delete")

        # 3. Object Lock Retention (GOVERNANCE) & Legal Hold
        ret_xml = f"<Retention><Mode>GOVERNANCE</Mode><RetainUntilDate>{_iso_utc(600)}</RetainUntilDate></Retention>".encode("utf-8")
        r_pr = ctx.http_request(
            "PUT",
            _s3_url(ctx, bkt, key, "retention"),
            headers={"Content-Type": "application/xml", "Content-MD5": wire.md5_b64(ret_xml)},
            body=ret_xml,
        )
        ctx.assert_status(r_pr, 200, "PutObjectRetention GOVERNANCE")
        r_gr = ctx.http_request("GET", _s3_url(ctx, bkt, key, "retention"))
        ctx.assert_status(r_gr, 200, "GetObjectRetention")
        ctx.assert_eq(_xml_find_text(r_gr.body, "Mode"), "GOVERNANCE", "Retention Mode")
        ctx.assert_true(bool(_xml_find_text(r_gr.body, "RetainUntilDate")), "Retention RetainUntilDate")

        lh_on = b"<LegalHold><Status>ON</Status></LegalHold>"
        r_lh = ctx.http_request(
            "PUT",
            _s3_url(ctx, bkt, key, "legal-hold"),
            headers={"Content-Type": "application/xml", "Content-MD5": wire.md5_b64(lh_on)},
            body=lh_on,
        )
        ctx.assert_status(r_lh, 200, "PutObjectLegalHold ON")
        r_glh = ctx.http_request("GET", _s3_url(ctx, bkt, key, "legal-hold"))
        ctx.assert_status(r_glh, 200, "GetObjectLegalHold")
        ctx.assert_eq(_xml_find_text(r_glh.body, "Status"), "ON", "LegalHold status ON")
    finally:
        lh_off = b"<LegalHold><Status>OFF</Status></LegalHold>"
        _safe_cleanup(
            lambda: ctx.http_request(
                "PUT",
                _s3_url(ctx, bkt, key, "legal-hold"),
                headers={"Content-Type": "application/xml", "Content-MD5": wire.md5_b64(lh_off)},
                body=lh_off,
            )
        )
        _safe_cleanup(
            lambda: ctx.http_request(
                "DELETE",
                _s3_url(ctx, bkt, key),
                headers={"x-amz-bypass-governance-retention": "true"},
            )
        )


def _t2_f18_01(ctx: TestContext) -> None:
    run = _run_id()
    bkt = _s3_bucket(ctx)
    missing_bkt = f"missing-bucket-{run}"

    r_list = ctx.http_request("GET", _s3_url(ctx, missing_bkt, "", "list-type=2"))
    ctx.assert_header(r_list, "content-type", contains="xml")
    _assert_s3_xml_error(ctx, r_list, 404, ("NoSuchBucket",), "Missing bucket ListObjectsV2")
    ctx.assert_true(bool(_xml_find_text(r_list.body, "RequestId")), "Missing <RequestId> in S3 404 XML")
    ctx.assert_true(bool(_xml_find_text(r_list.body, "HostId")), "Missing <HostId> in S3 404 XML")

    r_del = ctx.http_request("DELETE", _s3_url(ctx, missing_bkt))
    code = _assert_s3_xml_error(ctx, r_del, (404, 403), ("NoSuchBucket", "AccessDenied"), "Missing bucket DeleteBucket")
    if r_del.status == 404:
        ctx.assert_eq(code, "NoSuchBucket", "404 DeleteBucket code")
    else:
        ctx.assert_eq(code, "AccessDenied", "403 cpguard DeleteBucket code")

    r_key = ctx.http_request("GET", _s3_url(ctx, bkt, f"missing-key-{run}.bin"))
    _assert_s3_xml_error(ctx, r_key, 404, ("NoSuchKey",), "Missing key GetObject")


def _t2_f18_02(ctx: TestContext) -> None:
    run = _run_id()
    bkt = _s3_bucket(ctx)
    k1 = f"tamper-ck-{run}.bin"
    k2 = f"tamper-sig-{run}.bin"

    # Case A: Tampered trailing checksum (UNSIGNED_TRAILER)
    bad_ck = wire.s3_crc32c_b64(b"other-data")
    framed_a = wire.encode_aws_chunked(
        b"good-data",
        chunk_size=4,
        mode=wire.AWS_CHUNKED_UNSIGNED_TRAILER,
        trailers={"x-amz-checksum-crc32c": bad_ck},
    )
    r_a = ctx.http_request(
        "PUT",
        _s3_url(ctx, bkt, k1),
        headers={
            "Content-Encoding": "aws-chunked",
            "x-amz-content-sha256": wire.AWS_CHUNKED_UNSIGNED_TRAILER,
            "x-amz-decoded-content-length": "9",
            "x-amz-sdk-checksum-algorithm": "CRC32C",
            "x-amz-trailer": "x-amz-checksum-crc32c",
        },
        body=framed_a,
    )
    _assert_s3_xml_error(
        ctx, r_a, 400, ("BadDigest", "XAmzContentSHA256Mismatch", "InvalidDigest"), "Tampered trailer checksum"
    )
    r_chk_a = ctx.http_request("GET", _s3_url(ctx, bkt, k1))
    _assert_s3_xml_error(ctx, r_chk_a, 404, ("NoSuchKey",), "Tampered checksum object must not be committed")

    # Case B: Tampered signed trailer signature (SIGNED_TRAILER)
    ak, sk, st = _sts_creds_for_s3(ctx, subject="s3-tamper@corp.com")
    url2 = _s3_url(ctx, bkt, k2)
    parsed = urllib.parse.urlparse(url2)
    p = b"signed-chunk-body"
    crc_ok = wire.s3_crc32c_b64(p)
    amz_date = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    signed_hdrs, seed_sig, k_sign, scope = wire.sigv4_sign_headers(
        method="PUT",
        path=parsed.path,
        query="",
        headers={
            "Host": parsed.netloc,
            "Content-Encoding": "aws-chunked",
            "x-amz-decoded-content-length": str(len(p)),
            "x-amz-sdk-checksum-algorithm": "CRC32C",
            "x-amz-trailer": "x-amz-checksum-crc32c",
        },
        payload_hash=wire.AWS_CHUNKED_SIGNED_TRAILER,
        access_key=ak,
        secret_key=sk,
        region="us-east-1",
        service="s3",
        amz_date=amz_date,
        session_token=st,
    )
    framed_b = wire.encode_aws_chunked(
        p,
        chunk_size=8,
        mode=wire.AWS_CHUNKED_SIGNED_TRAILER,
        seed_sig=seed_sig,
        k_sign=k_sign,
        amz_date=amz_date,
        scope=scope,
        trailers={"x-amz-checksum-crc32c": crc_ok},
    )
    marker = b"x-amz-trailer-signature:"
    idx = framed_b.find(marker)
    ctx.assert_true(idx >= 0, "Encoded signed trailer missing x-amz-trailer-signature")
    pos = idx + len(marker)
    flipped = b"0" if framed_b[pos : pos + 1] != b"0" else b"1"
    corrupted = framed_b[:pos] + flipped + framed_b[pos + 1 :]
    r_b = ctx.http_request("PUT", url2, headers=signed_hdrs, body=corrupted)
    _assert_s3_xml_error(
        ctx, r_b, (400, 403), ("SignatureDoesNotMatch", "XAmzContentSHA256Mismatch", "BadDigest"), "Tampered trailer sig"
    )
    r_chk_b = ctx.http_request("GET", url2)
    _assert_s3_xml_error(ctx, r_chk_b, 404, ("NoSuchKey",), "Tampered sig object must not be committed")


def _t2_f18_03(ctx: TestContext) -> None:
    run = _run_id()
    bkt = _s3_bucket(ctx)
    key = f"cond-{run}.txt"
    url = _s3_url(ctx, bkt, key)
    try:
        r_put = ctx.http_request("PUT", url, body=b"v1")
        ctx.assert_status(r_put, 200, "Seed conditional object")
        etag = ctx.assert_header(r_put, "etag")

        r_inm_put = ctx.http_request("PUT", url, headers={"If-None-Match": "*"}, body=b"v2")
        _assert_s3_xml_error(ctx, r_inm_put, 412, ("PreconditionFailed",), "PUT If-None-Match: *")

        r_im_put = ctx.http_request("PUT", url, headers={"If-Match": '"00000000000000000000000000000000"'}, body=b"v2")
        _assert_s3_xml_error(ctx, r_im_put, 412, ("PreconditionFailed",), "PUT stale If-Match")

        r_304 = ctx.http_request("GET", url, headers={"If-None-Match": etag})
        ctx.assert_status(r_304, 304, "GET matching If-None-Match -> 304")
        ctx.assert_eq(len(r_304.body), 0, "304 response body must be empty")

        r_im_get = ctx.http_request("GET", url, headers={"If-Match": '"00000000000000000000000000000000"'})
        _assert_s3_xml_error(ctx, r_im_get, 412, ("PreconditionFailed",), "GET mismatched If-Match")
    finally:
        _safe_cleanup(lambda: ctx.http_request("DELETE", url))


def _t2_f18_04(ctx: TestContext) -> None:
    run = _run_id()
    bkt = _s3_lock_bucket(ctx)
    key = f"lock-comp-{run}.bin"
    payload = b"immutable-compliance-record"
    r_put = ctx.http_request(
        "PUT",
        _s3_url(ctx, bkt, key),
        headers={
            "x-amz-object-lock-mode": "COMPLIANCE",
            "x-amz-object-lock-retain-until-date": _iso_utc(300),
            "Content-MD5": wire.md5_b64(payload),
        },
        body=payload,
    )
    ctx.assert_status(r_put, 200, "PUT COMPLIANCE-locked object")
    vid = r_put.header("x-amz-version-id")
    del_url = _s3_url(ctx, bkt, key, f"versionId={urllib.parse.quote(vid, safe='')}") if vid else _s3_url(ctx, bkt, key)

    r_del1 = ctx.http_request("DELETE", del_url)
    _assert_s3_xml_error(ctx, r_del1, 403, ("AccessDenied",), "DELETE COMPLIANCE object without bypass")

    r_del2 = ctx.http_request("DELETE", del_url, headers={"x-amz-bypass-governance-retention": "true"})
    _assert_s3_xml_error(ctx, r_del2, 403, ("AccessDenied",), "DELETE COMPLIANCE object with governance bypass")

    r_head = ctx.http_request("HEAD", _s3_url(ctx, bkt, key))
    ctx.assert_status(r_head, 200, "COMPLIANCE object must still exist")


def _t2_f18_05(ctx: TestContext) -> None:
    run = _run_id()
    bkt = _s3_bucket(ctx)

    # Part A: Throttling via mockgcp
    _mockgcp_fault(ctx, {"code": "RESOURCE_EXHAUSTED", "httpStatus": 429, "service": "storage"})
    try:
        r_th = ctx.http_request("GET", _s3_url(ctx, bkt, f"throttle-{run}.bin"))
        ctx.assert_status(r_th, (503, 429), "S3 throttling response")
        if r_th.status == 503:
            _assert_s3_xml_error(ctx, r_th, 503, ("SlowDown", "ServiceUnavailable"), "S3 503 SlowDown")
        retry_after = ctx.assert_header(r_th, "retry-after")
        _assert_positive_int(ctx, retry_after, "S3 Retry-After")
        _assert_no_internal_leak(ctx, r_th, "S3 throttle")
    finally:
        _mockgcp_clear(ctx)

    # Part B: Multipart InvalidPartOrder & EntityTooSmall
    bad_key = f"bad-mpu-{run}.bin"
    upload_id = ""
    try:
        r_init = ctx.http_request("POST", _s3_url(ctx, bkt, bad_key, "uploads"))
        ctx.assert_status(r_init, 200, "Initiate MPU for negative checks")
        upload_id = _xml_find_text(r_init.body, "UploadId", label="MPU init XML") or ""
        ctx.assert_true(bool(upload_id), "MPU init missing UploadId")

        r_p1 = ctx.http_request(
            "PUT",
            _s3_url(ctx, bkt, bad_key, f"partNumber=1&uploadId={urllib.parse.quote(upload_id, safe='')}"),
            body=b"A" * 1024,
        )
        ctx.assert_status(r_p1, 200, "Upload small part 1")
        e1 = ctx.assert_header(r_p1, "etag")

        r_p2 = ctx.http_request(
            "PUT",
            _s3_url(ctx, bkt, bad_key, f"partNumber=2&uploadId={urllib.parse.quote(upload_id, safe='')}"),
            body=b"B" * 1024,
        )
        ctx.assert_status(r_p2, 200, "Upload small part 2")
        e2 = ctx.assert_header(r_p2, "etag")

        rev_xml = (
            f"<CompleteMultipartUpload>"
            f"<Part><PartNumber>2</PartNumber><ETag>{e2}</ETag></Part>"
            f"<Part><PartNumber>1</PartNumber><ETag>{e1}</ETag></Part>"
            f"</CompleteMultipartUpload>"
        ).encode("utf-8")
        r_ord = ctx.http_request(
            "POST",
            _s3_url(ctx, bkt, bad_key, f"uploadId={urllib.parse.quote(upload_id, safe='')}"),
            headers={"Content-Type": "application/xml"},
            body=rev_xml,
        )
        _assert_s3_xml_error(ctx, r_ord, 400, ("InvalidPartOrder",), "Reversed MPU part order")

        small_xml = (
            f"<CompleteMultipartUpload>"
            f"<Part><PartNumber>1</PartNumber><ETag>{e1}</ETag></Part>"
            f"<Part><PartNumber>2</PartNumber><ETag>{e2}</ETag></Part>"
            f"</CompleteMultipartUpload>"
        ).encode("utf-8")
        r_small = ctx.http_request(
            "POST",
            _s3_url(ctx, bkt, bad_key, f"uploadId={urllib.parse.quote(upload_id, safe='')}"),
            headers={"Content-Type": "application/xml"},
            body=small_xml,
        )
        _assert_s3_xml_error(ctx, r_small, 400, ("EntityTooSmall",), "Non-final part < 5 MiB")
    finally:
        if upload_id:
            _safe_cleanup(
                lambda: ctx.http_request(
                    "DELETE",
                    _s3_url(ctx, bkt, bad_key, f"uploadId={urllib.parse.quote(upload_id, safe='')}"),
                )
            )


# ===========================================================================
# F19 — secrets-config-kms (10 Tests: 5 T1 + 5 T2)
# ===========================================================================

def _t1_f19_01(ctx: TestContext) -> None:
    run = _run_id()
    sid = f"e2e/sm/{run}/api-key"
    created = False
    try:
        r_cr = _aws_json11(
            ctx,
            "secretsmanager.CreateSecret",
            {"Name": sid, "SecretString": '{"v":0}', "ClientRequestToken": str(uuid.uuid4())},
            subservice_env="AWS_ENDPOINT_URL_SECRETS_MANAGER",
        )
        if r_cr.status == 200:
            ctx.verify_golden_headers(r_cr, "aws", "secretsmanager.CreateSecret.200")
            ctx.assert_json_keys(r_cr.json_dict(), ("ARN", "Name", "VersionId"), "CreateSecret")
            created = True
        elif r_cr.status in (400, 403) and "AccessDeniedException" in r_cr.text():
            sid = _sm_secret(ctx)
        else:
            ctx.fail(f"CreateSecret unexpected HTTP {r_cr.status}: {r_cr.text()[:300]!r}")

        v1_val = json.dumps({"stage": "v1", "run": run})
        v2_val = json.dumps({"stage": "v2", "run": run})

        r_p1 = _aws_json11(
            ctx,
            "secretsmanager.PutSecretValue",
            {"SecretId": sid, "SecretString": v1_val, "ClientRequestToken": str(uuid.uuid4())},
            subservice_env="AWS_ENDPOINT_URL_SECRETS_MANAGER",
        )
        ctx.assert_status(r_p1, 200, "PutSecretValue v1")
        d1 = r_p1.json_dict()
        ctx.assert_json_keys(d1, ("ARN", "Name", "VersionId"), "PutSecretValue v1")

        r_p2 = _aws_json11(
            ctx,
            "secretsmanager.PutSecretValue",
            {"SecretId": sid, "SecretString": v2_val, "ClientRequestToken": str(uuid.uuid4())},
            subservice_env="AWS_ENDPOINT_URL_SECRETS_MANAGER",
        )
        ctx.assert_status(r_p2, 200, "PutSecretValue v2")
        d2 = r_p2.json_dict()
        ctx.assert_json_keys(d2, ("ARN", "Name", "VersionId"), "PutSecretValue v2")
        ctx.assert_ne(d2["VersionId"], d1["VersionId"], "Distinct VersionId after rotation")

        r_cur = _aws_json11(
            ctx,
            "secretsmanager.GetSecretValue",
            {"SecretId": sid},
            subservice_env="AWS_ENDPOINT_URL_SECRETS_MANAGER",
        )
        ctx.verify_golden_headers(r_cur, "aws", "secretsmanager.GetSecretValue.200")
        cur = r_cur.json_dict()
        ctx.assert_json_keys(cur, ("ARN", "Name", "SecretString", "VersionId", "VersionStages"), "GetSecretValue AWSCURRENT")
        ctx.assert_eq(cur["SecretString"], v2_val, "AWSCURRENT value")
        stages = cur["VersionStages"]
        ctx.assert_true(isinstance(stages, list), f"VersionStages must be list, got {type(stages).__name__}")
        ctx.assert_in("AWSCURRENT", stages, "AWSCURRENT stage")

        r_prev = _aws_json11(
            ctx,
            "secretsmanager.GetSecretValue",
            {"SecretId": sid, "VersionStage": "AWSPREVIOUS"},
            subservice_env="AWS_ENDPOINT_URL_SECRETS_MANAGER",
        )
        ctx.assert_status(r_prev, 200, "GetSecretValue AWSPREVIOUS")
        ctx.assert_eq(r_prev.json_dict().get("SecretString"), v1_val, "AWSPREVIOUS value")

        r_desc = _aws_json11(
            ctx,
            "secretsmanager.DescribeSecret",
            {"SecretId": sid},
            subservice_env="AWS_ENDPOINT_URL_SECRETS_MANAGER",
        )
        ctx.assert_status(r_desc, 200, "DescribeSecret")
        desc = r_desc.json_dict()
        ctx.assert_json_keys(desc, ("ARN", "Name", "VersionIdsToStages"), "DescribeSecret")
        ctx.assert_eq(desc["Name"], sid, "DescribeSecret preserves hierarchical '/' name")

        if created:
            r_del = _aws_json11(
                ctx,
                "secretsmanager.DeleteSecret",
                {"SecretId": sid, "ForceDeleteWithoutRecovery": True},
                subservice_env="AWS_ENDPOINT_URL_SECRETS_MANAGER",
            )
            ctx.verify_golden_headers(r_del, "aws", "secretsmanager.DeleteSecret.200")
            created = False
    finally:
        if created:
            _safe_cleanup(
                lambda: _aws_json11(
                    ctx,
                    "secretsmanager.DeleteSecret",
                    {"SecretId": sid, "ForceDeleteWithoutRecovery": True},
                    subservice_env="AWS_ENDPOINT_URL_SECRETS_MANAGER",
                )
            )


def _t1_f19_02(ctx: TestContext) -> None:
    run = _run_id()
    base = f"/e2e/ssm/{run}"
    p_host = f"{base}/host"
    p_subs = f"{base}/subnets"
    p_pass = f"{base}/sub/db-pass"
    secret_val = f"s3cr3t-{run}"
    remaining = [p_host, p_subs, p_pass]
    try:
        r_p1 = _aws_json11(
            ctx,
            "AmazonSSM.PutParameter",
            {"Name": p_host, "Value": "db.internal", "Type": "String", "Overwrite": True},
            subservice_env="AWS_ENDPOINT_URL_SSM",
        )
        ctx.verify_golden_headers(r_p1, "aws", "ssm.PutParameter.200")
        ctx.assert_json_keys(r_p1.json_dict(), ("Version",), "PutParameter String")

        r_p2 = _aws_json11(
            ctx,
            "AmazonSSM.PutParameter",
            {"Name": p_subs, "Value": "subnet-1,subnet-2", "Type": "StringList", "Overwrite": True},
            subservice_env="AWS_ENDPOINT_URL_SSM",
        )
        ctx.assert_status(r_p2, 200, "PutParameter StringList")

        r_p3 = _aws_json11(
            ctx,
            "AmazonSSM.PutParameter",
            {"Name": p_pass, "Value": secret_val, "Type": "SecureString", "Overwrite": True},
            subservice_env="AWS_ENDPOINT_URL_SSM",
        )
        ctx.assert_status(r_p3, 200, "PutParameter SecureString")

        r_g1 = _aws_json11(
            ctx,
            "AmazonSSM.GetParameter",
            {"Name": p_pass, "WithDecryption": True},
            subservice_env="AWS_ENDPOINT_URL_SSM",
        )
        ctx.verify_golden_headers(r_g1, "aws", "ssm.GetParameter.200")
        param1 = r_g1.json_dict().get("Parameter")
        ctx.assert_json_keys(param1, ("Name", "Type", "Value"), "GetParameter decrypted")
        ctx.assert_eq(param1["Name"], p_pass, "Parameter.Name")
        ctx.assert_eq(param1["Type"], "SecureString", "Parameter.Type")
        ctx.assert_eq(param1["Value"], secret_val, "Parameter.Value decrypted")

        r_g2 = _aws_json11(
            ctx,
            "AmazonSSM.GetParameter",
            {"Name": p_pass, "WithDecryption": False},
            subservice_env="AWS_ENDPOINT_URL_SSM",
        )
        ctx.assert_status(r_g2, 200, "GetParameter WithDecryption=False")
        param2 = r_g2.json_dict().get("Parameter")
        ctx.assert_true(isinstance(param2, dict), "GetParameter WithDecryption=False Parameter must be dict")
        ctx.assert_ne(param2.get("Value"), secret_val, "SecureString with WithDecryption=False must not return plaintext")

        r_flat = _aws_json11(
            ctx,
            "AmazonSSM.GetParametersByPath",
            {"Path": base, "Recursive": False, "WithDecryption": True},
            subservice_env="AWS_ENDPOINT_URL_SSM",
        )
        ctx.assert_status(r_flat, 200, "GetParametersByPath Recursive=False")
        flat_params = r_flat.json_dict().get("Parameters")
        ctx.assert_true(isinstance(flat_params, list), "GetParametersByPath Parameters must be list")
        flat_names = {p.get("Name") for p in flat_params if isinstance(p, dict)}
        ctx.assert_in(p_host, flat_names, "Non-recursive path includes host")
        ctx.assert_in(p_subs, flat_names, "Non-recursive path includes subnets")
        ctx.assert_not_in(p_pass, flat_names, "Non-recursive path must exclude nested sub/db-pass")

        r_rec = _aws_json11(
            ctx,
            "AmazonSSM.GetParametersByPath",
            {"Path": base, "Recursive": True, "WithDecryption": True},
            subservice_env="AWS_ENDPOINT_URL_SSM",
        )
        ctx.assert_status(r_rec, 200, "GetParametersByPath Recursive=True")
        rec_params = r_rec.json_dict().get("Parameters")
        ctx.assert_true(isinstance(rec_params, list), "GetParametersByPath Recursive Parameters must be list")
        rec_map = {
            p.get("Name"): p.get("Value")
            for p in rec_params
            if isinstance(p, dict)
        }
        ctx.assert_eq(rec_map.get(p_host), "db.internal", "Recursive host")
        ctx.assert_eq(rec_map.get(p_subs), "subnet-1,subnet-2", "Recursive subnets")
        ctx.assert_eq(rec_map.get(p_pass), secret_val, "Recursive decrypted db-pass")

        rd = _aws_json11(
            ctx,
            "AmazonSSM.DeleteParameter",
            {"Name": p_host},
            subservice_env="AWS_ENDPOINT_URL_SSM",
        )
        ctx.verify_golden_headers(rd, "aws", "ssm.DeleteParameter.200")
        remaining.remove(p_host)
    finally:
        for pname in remaining:
            _safe_cleanup(
                lambda name=pname: _aws_json11(
                    ctx,
                    "AmazonSSM.DeleteParameter",
                    {"Name": name},
                    subservice_env="AWS_ENDPOINT_URL_SSM",
                )
            )


def _t1_f19_03(ctx: TestContext) -> None:
    run = _run_id()
    sym_key = _kms_sym_key(ctx)
    sign_key = _kms_sign_key(ctx)
    ctx_a = {"z_key": "last", "a_key": "first", "tenant": f"t-{run}"}
    ctx_b = {"tenant": f"t-{run}", "a_key": "first", "z_key": "last"}
    ctx.assert_eq(wire.kms_canonical_aad(ctx_a), wire.kms_canonical_aad(ctx_b), "RFC 8785 AAD canonical equality")

    plaintext = b"kms-secret-payload"
    r_enc = _aws_json11(
        ctx,
        "TrentService.Encrypt",
        {
            "KeyId": sym_key,
            "Plaintext": base64.b64encode(plaintext).decode("ascii"),
            "EncryptionContext": ctx_a,
        },
        subservice_env="AWS_ENDPOINT_URL_KMS",
    )
    ctx.verify_golden_headers(r_enc, "aws", "kms.Encrypt.200")
    enc_doc = r_enc.json_dict()
    ctx.assert_json_keys(enc_doc, ("CiphertextBlob", "KeyId", "EncryptionAlgorithm"), "KMS Encrypt")
    ct_b64 = enc_doc["CiphertextBlob"]
    _b64_decode(ctx, ct_b64, "KMS CiphertextBlob")

    r_dec = _aws_json11(
        ctx,
        "TrentService.Decrypt",
        {"KeyId": sym_key, "CiphertextBlob": ct_b64, "EncryptionContext": ctx_b},
        subservice_env="AWS_ENDPOINT_URL_KMS",
    )
    ctx.verify_golden_headers(r_dec, "aws", "kms.Decrypt.200")
    dec_doc = r_dec.json_dict()
    ctx.assert_json_keys(dec_doc, ("Plaintext", "KeyId", "EncryptionAlgorithm"), "KMS Decrypt")
    ctx.assert_eq(_b64_decode(ctx, dec_doc["Plaintext"], "KMS Plaintext"), plaintext, "KMS Decrypt plaintext")

    r_gdk = _aws_json11(
        ctx,
        "TrentService.GenerateDataKey",
        {"KeyId": sym_key, "KeySpec": "AES_256", "EncryptionContext": ctx_a},
        subservice_env="AWS_ENDPOINT_URL_KMS",
    )
    ctx.assert_status(r_gdk, 200, "KMS GenerateDataKey")
    gdk_doc = r_gdk.json_dict()
    ctx.assert_json_keys(gdk_doc, ("Plaintext", "CiphertextBlob", "KeyId"), "KMS GenerateDataKey")
    dek_plain = _b64_decode(ctx, gdk_doc["Plaintext"], "DEK Plaintext")
    ctx.assert_eq(len(dek_plain), 32, "AES_256 DEK length must be 32 bytes")

    r_gdk_dec = _aws_json11(
        ctx,
        "TrentService.Decrypt",
        {"KeyId": sym_key, "CiphertextBlob": gdk_doc["CiphertextBlob"], "EncryptionContext": ctx_b},
        subservice_env="AWS_ENDPOINT_URL_KMS",
    )
    ctx.assert_status(r_gdk_dec, 200, "KMS Decrypt generated DEK")
    ctx.assert_eq(_b64_decode(ctx, r_gdk_dec.json_dict().get("Plaintext"), "Decrypted DEK"), dek_plain, "DEK round-trip")

    msg = f"sign-me-{run}".encode("utf-8")
    r_sig = _aws_json11(
        ctx,
        "TrentService.Sign",
        {
            "KeyId": sign_key,
            "Message": base64.b64encode(msg).decode("ascii"),
            "MessageType": "RAW",
            "SigningAlgorithm": "ECDSA_SHA_256",
        },
        subservice_env="AWS_ENDPOINT_URL_KMS",
    )
    ctx.assert_status(r_sig, 200, "KMS Sign")
    sig_doc = r_sig.json_dict()
    ctx.assert_json_keys(sig_doc, ("Signature", "KeyId", "SigningAlgorithm"), "KMS Sign")

    r_ver = _aws_json11(
        ctx,
        "TrentService.Verify",
        {
            "KeyId": sign_key,
            "Message": base64.b64encode(msg).decode("ascii"),
            "MessageType": "RAW",
            "SigningAlgorithm": "ECDSA_SHA_256",
            "Signature": sig_doc["Signature"],
        },
        subservice_env="AWS_ENDPOINT_URL_KMS",
    )
    ctx.assert_status(r_ver, 200, "KMS Verify")
    ctx.assert_true(r_ver.json_dict().get("SignatureValid") is True, "KMS Verify SignatureValid must be True")


def _t1_f19_04(ctx: TestContext) -> None:
    run = _run_id()
    auth_hdrs = {
        "Authorization": f"Bearer {_valid_test_oidc_jwt('kv-user@corp.com')}",
        "Content-Type": "application/json",
    }
    sec_name = f"e2e-kv-{run}"
    r_put = ctx.http_request(
        "PUT",
        ctx.url("secrets-config-kms", f"/secrets/{sec_name}?api-version=7.5", subservice_env="AZURE_KEYVAULT_URL"),
        headers=auth_hdrs,
        body=json.dumps({"value": "kv-val-1", "contentType": "text/plain", "attributes": {"enabled": True}}),
    )
    ctx.assert_status(r_put, 200, "Key Vault PUT secret")
    ctx.assert_json_keys(r_put.json_dict(), ("id", "value", "attributes"), "Key Vault PUT secret")

    r_get = ctx.http_request(
        "GET",
        ctx.url("secrets-config-kms", f"/secrets/{sec_name}?api-version=7.5", subservice_env="AZURE_KEYVAULT_URL"),
        headers=auth_hdrs,
    )
    ctx.assert_status(r_get, 200, "Key Vault GET secret")
    gdoc = r_get.json_dict()
    ctx.assert_eq(gdoc.get("value"), "kv-val-1", "Key Vault secret value")
    ctx.assert_eq(gdoc.get("contentType"), "text/plain", "Key Vault secret contentType")

    key_name = _kv_key(ctx)
    r_key = ctx.http_request(
        "GET",
        ctx.url("secrets-config-kms", f"/keys/{key_name}?api-version=7.5", subservice_env="AZURE_KEYVAULT_URL"),
        headers=auth_hdrs,
    )
    ctx.assert_status(r_key, 200, "Key Vault GET key JWK")
    jwk = r_key.json_dict().get("key")
    ctx.assert_json_keys(jwk, ("kty", "kid", "key_ops"), "Key Vault JWK")
    ctx.assert_in(jwk["kty"], ("EC", "RSA"), "Key Vault JWK kty")

    digest_b64u = _b64url_encode(hashlib.sha256(f"kv-sign-{run}".encode("utf-8")).digest())
    alg = "ES256" if jwk["kty"] == "EC" else "RS256"
    r_sign = ctx.http_request(
        "POST",
        ctx.url("secrets-config-kms", f"/keys/{key_name}/sign?api-version=7.5", subservice_env="AZURE_KEYVAULT_URL"),
        headers=auth_hdrs,
        body=json.dumps({"alg": alg, "value": digest_b64u}),
    )
    ctx.assert_status(r_sign, 200, "Key Vault key sign")
    sig_b64u = r_sign.json_dict().get("value")
    _b64url_decode(ctx, sig_b64u, "Key Vault signature")

    r_ver = ctx.http_request(
        "POST",
        ctx.url("secrets-config-kms", f"/keys/{key_name}/verify?api-version=7.5", subservice_env="AZURE_KEYVAULT_URL"),
        headers=auth_hdrs,
        body=json.dumps({"alg": alg, "digest": digest_b64u, "value": sig_b64u}),
    )
    ctx.assert_status(r_ver, 200, "Key Vault key verify")
    ctx.assert_true(r_ver.json_dict().get("value") is True, "Key Vault verify value must be True")

    cert_name = _kv_cert(ctx)
    r_cert = ctx.http_request(
        "GET",
        ctx.url("secrets-config-kms", f"/certificates/{cert_name}?api-version=7.5", subservice_env="AZURE_KEYVAULT_URL"),
        headers=auth_hdrs,
    )
    ctx.assert_status(r_cert, 200, "Key Vault GET certificate")
    cdoc = r_cert.json_dict()
    ctx.assert_json_keys(cdoc, ("id", "cer", "attributes"), "Key Vault certificate")
    ctx.assert_true(bool(cdoc.get("cer")) and bool(cdoc.get("x5t")), "Key Vault certificate missing cer or x5t")


def _t1_f19_05(ctx: TestContext) -> None:
    run = _run_id()
    auth = {"Authorization": f"Bearer {_valid_test_oidc_jwt('appcfg-user@corp.com')}"}
    kv_ct = "application/vnd.microsoft.appconfig.kv+json"
    sent_path = f"/kv/e2e:sentinel:{run}?label=prod&api-version=1.0"
    ref_path = f"/kv/e2e:kvref:{run}?api-version=1.0"
    ff_path = f"/kv/.appconfig.featureflag%2Fbeta-{run}?api-version=1.0"
    lock_path = f"/locks/e2e:sentinel:{run}?label=prod&api-version=1.0"
    try:
        r_p = ctx.http_request(
            "PUT",
            ctx.url("secrets-config-kms", sent_path, subservice_env="AZURE_APPCONFIG_ENDPOINT"),
            headers={**auth, "Content-Type": kv_ct},
            body=json.dumps({"value": "v1", "content_type": "text/plain"}),
        )
        ctx.assert_status(r_p, 200, "App Config PUT sentinel KV")
        pdoc = r_p.json_dict()
        etag = pdoc.get("etag") or r_p.header("etag") or ""
        ctx.assert_true(isinstance(etag, str) and bool(etag), "App Config PUT missing etag")

        r_g = ctx.http_request(
            "GET",
            ctx.url("secrets-config-kms", sent_path, subservice_env="AZURE_APPCONFIG_ENDPOINT"),
            headers=auth,
        )
        ctx.assert_status(r_g, 200, "App Config GET sentinel KV")
        gdoc = r_g.json_dict()
        ctx.assert_eq(gdoc.get("value"), "v1", "App Config KV value")
        ctx.assert_true(gdoc.get("locked") is False, "App Config KV locked initially False")

        r_304 = ctx.http_request(
            "GET",
            ctx.url("secrets-config-kms", sent_path, subservice_env="AZURE_APPCONFIG_ENDPOINT"),
            headers={**auth, "If-None-Match": etag if etag.startswith('"') else f'"{etag}"'},
        )
        ctx.assert_status(r_304, 304, "App Config sentinel 304 Not Modified")
        ctx.assert_eq(len(r_304.body), 0, "App Config 304 body must be empty")

        kv_ref_ct = "application/vnd.microsoft.appconfig.keyvaultref+json;charset=utf-8"
        kv_uri = "https://e2e-vault.vault.azure.net/secrets/db-pass"
        r_ref_p = ctx.http_request(
            "PUT",
            ctx.url("secrets-config-kms", ref_path, subservice_env="AZURE_APPCONFIG_ENDPOINT"),
            headers={**auth, "Content-Type": kv_ct},
            body=json.dumps({"value": json.dumps({"uri": kv_uri}), "content_type": kv_ref_ct}),
        )
        ctx.assert_status(r_ref_p, 200, "App Config PUT KV reference")
        r_ref_g = ctx.http_request(
            "GET",
            ctx.url("secrets-config-kms", ref_path, subservice_env="AZURE_APPCONFIG_ENDPOINT"),
            headers=auth,
        )
        ctx.assert_status(r_ref_g, 200, "App Config GET KV reference")
        ref_doc = r_ref_g.json_dict()
        ctx.assert_eq(ref_doc.get("content_type"), kv_ref_ct, "KV reference content_type")
        try:
            ref_val = json.loads(ref_doc.get("value", ""))
        except (ValueError, TypeError) as exc:
            ctx.fail(f"KV reference value is not valid JSON: {exc}")
            return
        ctx.assert_true(isinstance(ref_val, dict), "KV reference value must be JSON object")
        ctx.assert_eq(ref_val.get("uri"), kv_uri, "KV reference URI")

        ff_ct = "application/vnd.microsoft.appconfig.ff+json;charset=utf-8"
        ff_doc = {
            "id": f"beta-{run}",
            "enabled": True,
            "conditions": {"client_filters": [{"name": "Microsoft.Percentage", "parameters": {"Value": 50}}]},
        }
        r_ff_p = ctx.http_request(
            "PUT",
            ctx.url("secrets-config-kms", ff_path, subservice_env="AZURE_APPCONFIG_ENDPOINT"),
            headers={**auth, "Content-Type": kv_ct},
            body=json.dumps({"value": json.dumps(ff_doc), "content_type": ff_ct}),
        )
        ctx.assert_status(r_ff_p, 200, "App Config PUT feature flag")
        r_ff_g = ctx.http_request(
            "GET",
            ctx.url("secrets-config-kms", ff_path, subservice_env="AZURE_APPCONFIG_ENDPOINT"),
            headers=auth,
        )
        ctx.assert_status(r_ff_g, 200, "App Config GET feature flag")
        ff_resp = r_ff_g.json_dict()
        ctx.assert_eq(ff_resp.get("content_type"), ff_ct, "Feature flag content_type")
        try:
            parsed_ff = json.loads(ff_resp.get("value", ""))
        except (ValueError, TypeError) as exc:
            ctx.fail(f"Feature flag value is not valid JSON: {exc}")
            return
        ctx.assert_true(isinstance(parsed_ff, dict), "Feature flag value must be JSON object")
        ctx.assert_true(parsed_ff.get("enabled") is True, "Feature flag enabled")

        r_lk = ctx.http_request(
            "PUT",
            ctx.url("secrets-config-kms", lock_path, subservice_env="AZURE_APPCONFIG_ENDPOINT"),
            headers=auth,
        )
        ctx.assert_status(r_lk, 200, "App Config lock KV")
        ctx.assert_true(r_lk.json_dict().get("locked") is True, "KV locked True")

        r_ul = ctx.http_request(
            "DELETE",
            ctx.url("secrets-config-kms", lock_path, subservice_env="AZURE_APPCONFIG_ENDPOINT"),
            headers=auth,
        )
        ctx.assert_status(r_ul, 200, "App Config unlock KV")
        ctx.assert_true(r_ul.json_dict().get("locked") is False, "KV locked False after unlock")
    finally:
        _safe_cleanup(
            lambda: ctx.http_request(
                "DELETE",
                ctx.url("secrets-config-kms", lock_path, subservice_env="AZURE_APPCONFIG_ENDPOINT"),
                headers=auth,
            )
        )
        for p in (sent_path, ref_path, ff_path):
            _safe_cleanup(
                lambda path=p: ctx.http_request(
                    "DELETE",
                    ctx.url("secrets-config-kms", path, subservice_env="AZURE_APPCONFIG_ENDPOINT"),
                    headers=auth,
                )
            )


def _t2_f19_01(ctx: TestContext) -> None:
    run = _run_id()
    r_sm = _aws_json11(
        ctx,
        "secretsmanager.GetSecretValue",
        {"SecretId": f"e2e/missing-secret-{run}"},
        subservice_env="AWS_ENDPOINT_URL_SECRETS_MANAGER",
    )
    _assert_aws_json11_error(ctx, r_sm, 400, "ResourceNotFoundException", "Secrets Manager missing secret")

    r_ssm = _aws_json11(
        ctx,
        "AmazonSSM.GetParameter",
        {"Name": f"/e2e/missing-param-{run}"},
        subservice_env="AWS_ENDPOINT_URL_SSM",
    )
    _assert_aws_json11_error(ctx, r_ssm, 400, "ParameterNotFound", "SSM missing parameter")
    ctx.assert_header(r_ssm, "cache-control", contains="no-store")

    dup_name = f"/e2e/dup-param-{run}"
    try:
        r_cr = _aws_json11(
            ctx,
            "AmazonSSM.PutParameter",
            {"Name": dup_name, "Value": "first", "Type": "String", "Overwrite": True},
            subservice_env="AWS_ENDPOINT_URL_SSM",
        )
        ctx.assert_status(r_cr, 200, "SSM seed dup param")
        r_dup = _aws_json11(
            ctx,
            "AmazonSSM.PutParameter",
            {"Name": dup_name, "Value": "second", "Type": "String", "Overwrite": False},
            subservice_env="AWS_ENDPOINT_URL_SSM",
        )
        _assert_aws_json11_error(ctx, r_dup, 400, "ParameterAlreadyExists", "SSM Overwrite=False duplicate")
    finally:
        _safe_cleanup(
            lambda: _aws_json11(
                ctx, "AmazonSSM.DeleteParameter", {"Name": dup_name}, subservice_env="AWS_ENDPOINT_URL_SSM"
            )
        )


def _t2_f19_02(ctx: TestContext) -> None:
    sym_key = _kms_sym_key(ctx)
    sign_key = _kms_sign_key(ctx)
    r_enc = _aws_json11(
        ctx,
        "TrentService.Encrypt",
        {
            "KeyId": sym_key,
            "Plaintext": base64.b64encode(b"aad-protected").decode("ascii"),
            "EncryptionContext": {"tenant": "acme", "env": "prod"},
        },
        subservice_env="AWS_ENDPOINT_URL_KMS",
    )
    ctx.assert_status(r_enc, 200, "KMS Encrypt for AAD tamper test")
    ct_b64 = r_enc.json_dict().get("CiphertextBlob")
    _b64_decode(ctx, ct_b64, "CiphertextBlob")

    r_bad_aad = _aws_json11(
        ctx,
        "TrentService.Decrypt",
        {"KeyId": sym_key, "CiphertextBlob": ct_b64, "EncryptionContext": {"tenant": "mallory", "env": "prod"}},
        subservice_env="AWS_ENDPOINT_URL_KMS",
    )
    _assert_aws_json11_error(ctx, r_bad_aad, 400, "InvalidCiphertextException", "KMS Decrypt wrong AAD")

    r_no_aad = _aws_json11(
        ctx,
        "TrentService.Decrypt",
        {"KeyId": sym_key, "CiphertextBlob": ct_b64},
        subservice_env="AWS_ENDPOINT_URL_KMS",
    )
    _assert_aws_json11_error(ctx, r_no_aad, 400, "InvalidCiphertextException", "KMS Decrypt omitted AAD")

    msg_b64 = base64.b64encode(b"verify-target").decode("ascii")
    r_sig = _aws_json11(
        ctx,
        "TrentService.Sign",
        {"KeyId": sign_key, "Message": msg_b64, "MessageType": "RAW", "SigningAlgorithm": "ECDSA_SHA_256"},
        subservice_env="AWS_ENDPOINT_URL_KMS",
    )
    ctx.assert_status(r_sig, 200, "KMS Sign for tamper verify test")
    sig_bytes = bytearray(_b64_decode(ctx, r_sig.json_dict().get("Signature"), "KMS Signature"))
    ctx.assert_true(len(sig_bytes) >= 1, "KMS Signature must be non-empty")
    sig_bytes[-1] ^= 0xFF
    r_bad_ver = _aws_json11(
        ctx,
        "TrentService.Verify",
        {
            "KeyId": sign_key,
            "Message": msg_b64,
            "MessageType": "RAW",
            "SigningAlgorithm": "ECDSA_SHA_256",
            "Signature": base64.b64encode(bytes(sig_bytes)).decode("ascii"),
        },
        subservice_env="AWS_ENDPOINT_URL_KMS",
    )
    _assert_aws_json11_error(ctx, r_bad_ver, 400, "KMSInvalidSignatureException", "KMS Verify tampered signature")


def _t2_f19_03(ctx: TestContext) -> None:
    url = ctx.url("secrets-config-kms", "/secrets/e2e-challenge-check?api-version=7.5", subservice_env="AZURE_KEYVAULT_URL")
    r_401 = ctx.http_request("GET", url)
    ctx.assert_status(r_401, 401, "Key Vault unauthenticated challenge")
    www = ctx.assert_header(r_401, "www-authenticate")
    ctx.assert_true(www.startswith("Bearer "), f"Expected Bearer challenge, got {www!r}")
    ctx.assert_in("authorization=", www.lower(), "WWW-Authenticate missing authorization=")
    ctx.assert_in("resource=", www.lower(), "WWW-Authenticate missing resource=")
    _assert_no_internal_leak(ctx, r_401, "Key Vault 401 challenge")

    r_forged = ctx.http_request("GET", url, headers={"Authorization": "Bearer forged.invalid.jwt"})
    ctx.assert_status(r_forged, 401, "Key Vault forged JWT must return 401")
    _assert_no_internal_leak(ctx, r_forged, "Key Vault forged JWT")


def _t2_f19_04(ctx: TestContext) -> None:
    run = _run_id()
    auth = {"Authorization": f"Bearer {_valid_test_oidc_jwt('appcfg-neg@corp.com')}"}
    kv_ct = "application/vnd.microsoft.appconfig.kv+json"
    kv_path = f"/kv/e2e:locked:{run}?api-version=1.0"
    lock_path = f"/locks/e2e:locked:{run}?api-version=1.0"
    try:
        r_p = ctx.http_request(
            "PUT",
            ctx.url("secrets-config-kms", kv_path, subservice_env="AZURE_APPCONFIG_ENDPOINT"),
            headers={**auth, "Content-Type": kv_ct},
            body=json.dumps({"value": "initial"}),
        )
        ctx.assert_status(r_p, 200, "App Config create KV for lock test")

        r_lk = ctx.http_request(
            "PUT",
            ctx.url("secrets-config-kms", lock_path, subservice_env="AZURE_APPCONFIG_ENDPOINT"),
            headers=auth,
        )
        ctx.assert_status(r_lk, 200, "App Config lock KV")
        ctx.assert_true(r_lk.json_dict().get("locked") is True, "KV must be locked")

        r_mut = ctx.http_request(
            "PUT",
            ctx.url("secrets-config-kms", kv_path, subservice_env="AZURE_APPCONFIG_ENDPOINT"),
            headers={**auth, "Content-Type": kv_ct},
            body=json.dumps({"value": "tampered"}),
        )
        ctx.assert_status(r_mut, 409, "PUT on locked KV must return 409 Conflict")

        r_del = ctx.http_request(
            "DELETE",
            ctx.url("secrets-config-kms", kv_path, subservice_env="AZURE_APPCONFIG_ENDPOINT"),
            headers=auth,
        )
        ctx.assert_status(r_del, 409, "DELETE on locked KV must return 409 Conflict")

        r_ul = ctx.http_request(
            "DELETE",
            ctx.url("secrets-config-kms", lock_path, subservice_env="AZURE_APPCONFIG_ENDPOINT"),
            headers=auth,
        )
        ctx.assert_status(r_ul, 200, "App Config unlock KV")

        r_stale = ctx.http_request(
            "PUT",
            ctx.url("secrets-config-kms", kv_path, subservice_env="AZURE_APPCONFIG_ENDPOINT"),
            headers={**auth, "Content-Type": kv_ct, "If-Match": '"stale-etag-000"'},
            body=json.dumps({"value": "stale-overwrite"}),
        )
        ctx.assert_status(r_stale, 412, "Stale If-Match must return 412")

        r_sync = ctx.http_request(
            "GET",
            ctx.url("secrets-config-kms", kv_path, subservice_env="AZURE_APPCONFIG_ENDPOINT"),
            headers={**auth, "Sync-Token": "invalid-token-id=invalid;sn=999999999"},
        )
        ctx.assert_status(r_sync, (400, 409, 412), "Invalid Sync-Token must be rejected (400/409/412)")
    finally:
        _safe_cleanup(
            lambda: ctx.http_request(
                "DELETE",
                ctx.url("secrets-config-kms", lock_path, subservice_env="AZURE_APPCONFIG_ENDPOINT"),
                headers=auth,
            )
        )
        _safe_cleanup(
            lambda: ctx.http_request(
                "DELETE",
                ctx.url("secrets-config-kms", kv_path, subservice_env="AZURE_APPCONFIG_ENDPOINT"),
                headers=auth,
            )
        )


def _t2_f19_05(ctx: TestContext) -> None:
    tok_a = _valid_test_oidc_jwt("tenant-a@corp.com")
    tok_b = _valid_test_oidc_jwt("tenant-b-denied@corp.com")

    # 1. Secrets Manager cache isolation
    sid = _sm_tenant_secret(ctx)
    r_a1 = _aws_json11(
        ctx,
        "secretsmanager.GetSecretValue",
        {"SecretId": sid},
        subservice_env="AWS_ENDPOINT_URL_SECRETS_MANAGER",
        extra_headers={"X-Bridge-Actor-Token": tok_a},
    )
    ctx.assert_status(r_a1, 200, "Principal A cold GetSecretValue")
    r_a2 = _aws_json11(
        ctx,
        "secretsmanager.GetSecretValue",
        {"SecretId": sid},
        subservice_env="AWS_ENDPOINT_URL_SECRETS_MANAGER",
        extra_headers={"X-Bridge-Actor-Token": tok_a},
    )
    ctx.assert_status(r_a2, 200, "Principal A warm GetSecretValue")
    secret_val = r_a2.json_dict().get("SecretString")
    ctx.assert_true(isinstance(secret_val, str) and bool(secret_val), "Principal A must receive non-empty SecretString")

    r_b = _aws_json11(
        ctx,
        "secretsmanager.GetSecretValue",
        {"SecretId": sid},
        subservice_env="AWS_ENDPOINT_URL_SECRETS_MANAGER",
        extra_headers={"X-Bridge-Actor-Token": tok_b},
    )
    ctx.assert_status(r_b, (400, 403), "Principal B unauthorized GetSecretValue must fail")
    ctx.assert_in("AccessDeniedException", r_b.text(), "Principal B must receive AccessDeniedException")
    ctx.assert_not_in(secret_val, r_b.text(), "Cached secret value must NEVER leak to Principal B")

    # 2. SSM Parameter Store cache isolation
    ssm_param = ctx.env.get("E2E_SSM_TENANT_PARAM", "/e2e/tenant-a-param")
    r_pa1 = _aws_json11(
        ctx,
        "AmazonSSM.GetParameter",
        {"Name": ssm_param, "WithDecryption": True},
        subservice_env="AWS_ENDPOINT_URL_SSM",
        extra_headers={"X-Bridge-Actor-Token": tok_a},
    )
    ctx.assert_status(r_pa1, 200, "Principal A cold GetParameter")
    r_pa2 = _aws_json11(
        ctx,
        "AmazonSSM.GetParameter",
        {"Name": ssm_param, "WithDecryption": True},
        subservice_env="AWS_ENDPOINT_URL_SSM",
        extra_headers={"X-Bridge-Actor-Token": tok_a},
    )
    ctx.assert_status(r_pa2, 200, "Principal A warm GetParameter")
    param_obj = r_pa2.json_dict().get("Parameter")
    param_val = param_obj.get("Value") if isinstance(param_obj, dict) else None
    ctx.assert_true(isinstance(param_val, str) and bool(param_val), "Principal A must receive non-empty Parameter.Value")

    r_pb = _aws_json11(
        ctx,
        "AmazonSSM.GetParameter",
        {"Name": ssm_param, "WithDecryption": True},
        subservice_env="AWS_ENDPOINT_URL_SSM",
        extra_headers={"X-Bridge-Actor-Token": tok_b},
    )
    ctx.assert_status(r_pb, (400, 403), "Principal B unauthorized GetParameter must fail")
    ctx.assert_in("AccessDeniedException", r_pb.text(), "Principal B must receive AccessDeniedException")
    ctx.assert_not_in(param_val, r_pb.text(), "Cached SSM value must NEVER leak to Principal B")


# ===========================================================================
# Suite Registration (30 Tests: F17–F19)
# ===========================================================================

def get_tests() -> list[TestCase]:
    return [
        # F17 — azure-blob-storage (5 T1 + 5 T2)
        TestCase("E2E-T1-F17-01", 1, "F17", "azure-blob-storage", "BlockBlob Put/Get/Range 206, golden parity & x-ms-version echo", "Verify azure-blob PUT/GET golden headers, CRC64, MD5, metadata, and dynamic x-ms-version.", _t1_f17_01),
        TestCase("E2E-T1-F17-02", 1, "F17", "azure-blob-storage", "BlockBlob StageBlock + CommitBlockList (>32 blocks 32-ary Compose DAG)", "Stage 35 blocks, commit block list, verify GetBlockList and exact concatenated SHA-256.", _t1_f17_02),
        TestCase("E2E-T1-F17-03", 1, "F17", "azure-blob-storage", "AppendBlob Create + AppendBlock + Get", "Create AppendBlob, append 3 chunks with appendpos/maxsize preconditions, verify committed count & body.", _t1_f17_03),
        TestCase("E2E-T1-F17-04", 1, "F17", "azure-blob-storage", "PageBlob Create + PutPage (512B sparse extents) + GetPageRanges", "Write/clear sparse 512B-aligned page extents, verify GetPageRanges and zero-filled gap readback.", _t1_f17_04),
        TestCase("E2E-T1-F17-05", 1, "F17", "azure-blob-storage", "Blob Leases + Access Tiers + Blob Tags + User-Delegation SAS (sr=c & sr=b)", "Verify lease acquire/renew/release, Cool/Hot tiers, Blob Tags XML, and container/blob User-Delegation SAS.", _t1_f17_05),
        TestCase("E2E-T2-F17-01", 2, "F17", "azure-blob-storage", "Unaligned PageBlob length/range rejected (400 InvalidPageRange)", "Verify non-512B PageBlob length and unaligned PutPage ranges return 400 InvalidPageRange XML.", _t2_f17_01),
        TestCase("E2E-T2-F17-02", 2, "F17", "azure-blob-storage", "Mismatched Content-MD5 (Md5Mismatch) & x-ms-content-crc64 (Crc64Mismatch)", "Verify checksum mismatches reject PUT with 400 XML errors and leave blob uncommitted.", _t2_f17_02),
        TestCase("E2E-T2-F17-03", 2, "F17", "azure-blob-storage", "Leased blob mutation rejected (412 LeaseIdMissing & LeaseIdMismatch)", "Verify overwrite without lease ID and DELETE with wrong lease ID return 412 without mutating blob.", _t2_f17_03),
        TestCase("E2E-T2-F17-04", 2, "F17", "azure-blob-storage", "AppendBlob precondition 412 & missing container/blob 404 XML errors", "Verify AppendPosition/MaxBlobSize 412 errors and ContainerNotFound/BlobNotFound 404 XML envelopes.", _t2_f17_04),
        TestCase("E2E-T2-F17-05", 2, "F17", "azure-blob-storage", "Expired & tampered User-Delegation SAS rejected (403 AuthenticationFailed)", "Verify expired and tampered User-Delegation SAS queries return 403 AuthenticationFailed XML.", _t2_f17_05),
        # F18 — aws-s3-advanced (5 T1 + 5 T2)
        TestCase("E2E-T1-F18-01", 1, "F18", "aws-s3-advanced", "PutObject/GetObject/HeadObject CRC32 golden parity + CRC32C & CRC64NVME", "Verify s3.PutObject/GetObject/DeleteObject golden headers and CRC32/CRC32C/CRC64NVME round-trips.", _t1_f18_01),
        TestCase("E2E-T1-F18-02", 1, "F18", "aws-s3-advanced", "aws-chunked SigV4 chunk-signature + trailer upload & Content-Encoding stripping", "Verify AWS_CHUNKED_SIGNED_TRAILER upload strips aws-chunked while preserving gzip Content-Encoding.", _t1_f18_02),
        TestCase("E2E-T1-F18-03", 1, "F18", "aws-s3-advanced", "Multipart Upload (Create + UploadPart + UploadPartCopy + Complete)", "Assemble 5 MiB part + 64 KiB ranged UploadPartCopy via MPU and verify exact SHA-256 readback.", _t1_f18_03),
        TestCase("E2E-T1-F18-04", 1, "F18", "aws-s3-advanced", "DeleteObjects batch XML + ListObjectsV2 pagination & CommonPrefixes", "Verify ListObjectsV2 delimiter/continuation pagination and idempotent DeleteObjects batch XML.", _t1_f18_04),
        TestCase("E2E-T1-F18-05", 1, "F18", "aws-s3-advanced", "Object Tagging (200 empty TagSet + CRUD) & Object Lock Retention/Legal Hold", "Verify untagged 200 empty TagSet, Tagging CRUD, GOVERNANCE retention, and Legal Hold ON/OFF.", _t1_f18_05),
        TestCase("E2E-T2-F18-01", 2, "F18", "aws-s3-advanced", "Missing Bucket (NoSuchBucket) & Missing Key (NoSuchKey) S3 XML envelopes", "Verify 404 S3 XML error envelopes with x-amz-request-id, x-amz-id-2, Code, RequestId, HostId.", _t2_f18_01),
        TestCase("E2E-T2-F18-02", 2, "F18", "aws-s3-advanced", "Tampered aws-chunked trailer checksum & trailer signature rejection", "Verify corrupted trailing CRC32C and trailer signature fail atomically without committing object.", _t2_f18_02),
        TestCase("E2E-T2-F18-03", 2, "F18", "aws-s3-advanced", "Conditional Preconditions (If-Match / If-None-Match -> 412 & 304)", "Verify PUT/GET If-Match and If-None-Match return 412 PreconditionFailed or 304 Not Modified.", _t2_f18_03),
        TestCase("E2E-T2-F18-04", 2, "F18", "aws-s3-advanced", "Object Lock COMPLIANCE Delete Rejection (403 AccessDenied, non-bypassable)", "Verify COMPLIANCE-locked object refuses DELETE with and without governance bypass header.", _t2_f18_04),
        TestCase("E2E-T2-F18-05", 2, "F18", "aws-s3-advanced", "503 SlowDown/429 throttling + Retry-After & MPU InvalidPartOrder/EntityTooSmall", "Verify mockgcp throttling maps to 503/429 with Retry-After and MPU rejects bad order & tiny parts.", _t2_f18_05),
        # F19 — secrets-config-kms (5 T1 + 5 T2)
        TestCase("E2E-T1-F19-01", 1, "F19", "secrets-config-kms", "AWS Secrets Manager (Create/Put/Get/Describe + golden parity)", "Verify Secrets Manager versioning (AWSCURRENT/AWSPREVIOUS), hierarchical names, and golden headers.", _t1_f19_01),
        TestCase("E2E-T1-F19-02", 1, "F19", "secrets-config-kms", "AWS SSM Parameter Store (Put/Get/GetParametersByPath + golden parity)", "Verify String/StringList/SecureString, WithDecryption toggle, recursive path query, and golden headers.", _t1_f19_02),
        TestCase("E2E-T1-F19-03", 1, "F19", "secrets-config-kms", "AWS KMS (Encrypt/Decrypt RFC 8785 AAD + GenerateDataKey + Sign/Verify)", "Verify KMS golden headers, key-order-independent EncryptionContext AAD, AES_256 DEK, and ECDSA Sign/Verify.", _t1_f19_03),
        TestCase("E2E-T1-F19-04", 1, "F19", "secrets-config-kms", "Azure Key Vault Secrets, Keys (sign/verify) & Certificates (api-version=7.5)", "Verify Key Vault secret PUT/GET, JWK key sign/verify round-trip, and certificate retrieval.", _t1_f19_04),
        TestCase("E2E-T1-F19-05", 1, "F19", "secrets-config-kms", "Azure App Configuration (KV, 304 sentinel, KV Ref, Feature Flag, Lock)", "Verify App Config KV CRUD, If-None-Match 304, Key Vault reference, feature flag, and lock/unlock.", _t1_f19_05),
        TestCase("E2E-T2-F19-01", 2, "F19", "secrets-config-kms", "Secrets Manager ResourceNotFound & SSM ParameterNotFound/AlreadyExists", "Verify JSON 1.1 400 error envelopes and Cache-Control: no-store on missing/duplicate secrets/params.", _t2_f19_01),
        TestCase("E2E-T2-F19-02", 2, "F19", "secrets-config-kms", "KMS tampered AAD (InvalidCiphertext) & tampered signature (KMSInvalidSignature)", "Verify modified/omitted EncryptionContext fails Decrypt and flipped signature fails Verify.", _t2_f19_02),
        TestCase("E2E-T2-F19-03", 2, "F19", "secrets-config-kms", "Azure Key Vault 401 WWW-Authenticate Bearer challenge & forged JWT rejection", "Verify unauthenticated Key Vault returns Bearer challenge with authorization/resource and rejects forged JWT.", _t2_f19_03),
        TestCase("E2E-T2-F19-04", 2, "F19", "secrets-config-kms", "Azure App Configuration locked KV (409), stale If-Match (412) & bad Sync-Token", "Verify locked KV rejects PUT/DELETE with 409, stale If-Match returns 412, bad Sync-Token rejected.", _t2_f19_04),
        TestCase("E2E-T2-F19-05", 2, "F19", "secrets-config-kms", "Multi-Principal Cache Isolation on :8091 (Secrets Manager & SSM)", "Verify cached secret/parameter fetched by Principal A is denied (400/403) and never leaked to Principal B.", _t2_f19_05),
    ]
