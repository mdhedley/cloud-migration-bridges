#!/usr/bin/env python3
"""Clean-room Azure Blob Storage Compose Tree, AppendBlob & Lease Gauntlet (F40).

Adapted from Azure/Azurite (MIT).
Exercises azure-blob-storage (AZBLOB_ENDPOINT, default http://127.0.0.1:8089/e2e):
  1. GCS 32-ary Compose tree sizes 1, 31, 32, 33, 64, 65, 150 blocks via PutBlock + PutBlockList
     with SHA-256 verification and zero leaked _bridge_staging/compose/ intermediates.
  2. Mixed <Latest>, <Uncommitted>, <Committed> block lists, duplicate/reordered blocks, and
     re-staging an uncommitted block ID without overwriting previously committed block data.
  3. AppendBlob conditional headers (appendpos=412, maxsize=412) & concurrent workers without lost updates.
  4. Full Lease state machine: acquire, renew, change, release, break (including idempotent 202 on broken),
     and 409/412 error assertions.
"""

from __future__ import annotations

import base64
from concurrent.futures import ThreadPoolExecutor
import datetime
import hashlib
import http.client
import json
import os
import sys
import time
import urllib.parse
import uuid
import xml.etree.ElementTree as ET
from typing import Any, Callable


def _azblob_endpoint() -> str:
    return os.environ.get("AZBLOB_ENDPOINT", "http://127.0.0.1:8089/e2e").rstrip("/")


def _storage_emulator_url() -> str | None:
    raw = os.environ.get("STORAGE_EMULATOR_HOST", "").strip()
    if not raw:
        return None
    if not raw.startswith("http://") and not raw.startswith("https://"):
        return f"http://{raw}".rstrip("/")
    return raw.rstrip("/")


def _rfc1123_now() -> str:
    return datetime.datetime.now(datetime.timezone.utc).strftime("%a, %d %b %Y %H:%M:%S GMT")


def _az_headers(extra: dict[str, str] | None = None) -> dict[str, str]:
    hdrs = {
        "x-ms-version": "2026-10-06",
        "x-ms-date": _rfc1123_now(),
        "x-ms-client-request-id": str(uuid.uuid4()),
    }
    if extra:
        hdrs.update(extra)
    return hdrs


def _request(
    endpoint: str,
    method: str,
    rel_path: str,
    *,
    query: str = "",
    headers: dict[str, str] | None = None,
    body: bytes | None = None,
    timeout: float = 30.0,
) -> tuple[int, dict[str, str], bytes]:
    parsed = urllib.parse.urlsplit(endpoint)
    base_path = parsed.path.rstrip("/")
    path = f"{base_path}/{rel_path.lstrip('/')}" if rel_path else (base_path or "/")
    if query:
        path = f"{path}?{query.lstrip('?')}"
    conn = http.client.HTTPConnection(parsed.hostname, parsed.port, timeout=timeout)
    try:
        conn.request(method, path, body=body, headers=headers or {})
        resp = conn.getresponse()
        data = resp.read()
        hdrs = {k.lower(): v for k, v in resp.getheaders()}
        return resp.status, hdrs, data
    finally:
        conn.close()


def _raw_http(
    base_url: str,
    method: str,
    path: str,
) -> tuple[int, dict[str, str], bytes]:
    parsed = urllib.parse.urlsplit(base_url)
    conn = http.client.HTTPConnection(parsed.hostname, parsed.port, timeout=15)
    try:
        conn.request(method, path)
        resp = conn.getresponse()
        data = resp.read()
        hdrs = {k.lower(): v for k, v in resp.getheaders()}
        return resp.status, hdrs, data
    finally:
        conn.close()


def _assert_az_error(
    status: int,
    hdrs: dict[str, str],
    body: bytes,
    expected_status: int | tuple[int, ...],
    expected_codes: tuple[str, ...],
    label: str,
) -> None:
    exp = (expected_status,) if isinstance(expected_status, int) else expected_status
    assert status in exp, f"{label}: expected status {exp}, got {status} body={body[:300]!r}"
    err_code = hdrs.get("x-ms-error-code", "")
    assert err_code in expected_codes, f"{label}: expected x-ms-error-code in {expected_codes}, got {err_code!r}"
    root = ET.fromstring(body)
    xml_code = ""
    for el in root.iter():
        if el.tag.split("}", 1)[-1] == "Code" and el.text:
            xml_code = el.text.strip()
            break
    assert xml_code == err_code, f"{label}: XML <Code> {xml_code!r} != x-ms-error-code {err_code!r}"


def _put_block(endpoint: str, container: str, blob: str, block_id: str, data: bytes) -> None:
    st, _, body = _request(
        endpoint,
        "PUT",
        f"{container}/{blob}",
        query=f"comp=block&blockid={urllib.parse.quote(block_id, safe='')}",
        headers=_az_headers({"Content-Type": "application/octet-stream"}),
        body=data,
    )
    assert st == 201, f"PutBlock({block_id}) failed: status={st} body={body[:200]!r}"


def _put_block_list(endpoint: str, container: str, blob: str, items: list[tuple[str, str]]) -> None:
    xml_items = "".join(f"<{kind}>{bid}</{kind}>" for kind, bid in items)
    payload = f'<?xml version="1.0" encoding="utf-8"?><BlockList>{xml_items}</BlockList>'.encode("utf-8")
    st, _, body = _request(
        endpoint,
        "PUT",
        f"{container}/{blob}",
        query="comp=blocklist",
        headers=_az_headers(
            {
                "Content-Type": "application/xml",
                "x-ms-blob-content-type": "application/octet-stream",
            }
        ),
        body=payload,
        timeout=60.0,
    )
    assert st == 201, f"PutBlockList({len(items)} blocks) failed: status={st} body={body[:300]!r}"


def _get_block_list(endpoint: str, container: str, blob: str, list_type: str = "all") -> tuple[list[tuple[str, int]], list[tuple[str, int]]]:
    st, _, body = _request(
        endpoint,
        "GET",
        f"{container}/{blob}",
        query=f"comp=blocklist&blocklisttype={list_type}",
        headers=_az_headers(),
    )
    assert st == 200, f"GetBlockList({list_type}) failed: status={st} body={body[:200]!r}"
    root = ET.fromstring(body)

    def _extract(section_name: str) -> list[tuple[str, int]]:
        out: list[tuple[str, int]] = []
        for sec in root.iter():
            if sec.tag.split("}", 1)[-1] == section_name:
                for blk in sec:
                    if blk.tag.split("}", 1)[-1] == "Block":
                        name = ""
                        size = -1
                        for child in blk:
                            cname = child.tag.split("}", 1)[-1]
                            if cname == "Name" and child.text:
                                name = child.text.strip()
                            elif cname == "Size" and child.text:
                                size = int(child.text.strip())
                        out.append((name, size))
        return out

    return _extract("CommittedBlocks"), _extract("UncommittedBlocks")


def _check_zero_compose_staging(container: str) -> None:
    gcs_url = _storage_emulator_url()
    if not gcs_url:
        return
    st, _, body = _raw_http(
        gcs_url,
        "GET",
        f"/storage/v1/b/{urllib.parse.quote(container, safe='')}/o?prefix={urllib.parse.quote('_bridge_staging/compose/', safe='')}",
    )
    assert st == 200, f"GCS compose staging check failed: status={st}"
    items = json.loads(body.decode("utf-8")).get("items") or []
    assert len(items) == 0, f"Leaked _bridge_staging/compose/ objects in fake-gcs-server: {items}"


# ---------------------------------------------------------------------------
# 1. GCS 32-Ary Compose Tree Boundaries
# ---------------------------------------------------------------------------

def test_compose_tree_boundaries(endpoint: str, container: str) -> None:
    for count in (1, 31, 32, 33, 64, 65, 150):
        blob = f"compose-{count}.bin"
        block_ids: list[str] = []
        chunks: list[bytes] = []
        try:
            for i in range(count):
                bid = base64.b64encode(f"b-{count:03d}-{i:04d}".encode("ascii")).decode("ascii")
                chunk = f"blk[{count}:{i:04d}]=".encode("ascii") + bytes([(i * 17 + count) % 251]) * 96
                block_ids.append(bid)
                chunks.append(chunk)
                _put_block(endpoint, container, blob, bid, chunk)

            _put_block_list(endpoint, container, blob, [("Latest", bid) for bid in block_ids])

            committed, _ = _get_block_list(endpoint, container, blob, "committed")
            assert [name for name, _ in committed] == block_ids, (
                f"Committed block list mismatch for count={count}"
            )

            st, _, got = _request(endpoint, "GET", f"{container}/{blob}", headers=_az_headers(), timeout=60.0)
            assert st == 200, f"GET composed blob ({count} blocks) failed: status={st}"
            expected = b"".join(chunks)
            assert len(got) == len(expected), f"Length mismatch for {count} blocks: {len(got)} != {len(expected)}"
            assert hashlib.sha256(got).hexdigest() == hashlib.sha256(expected).hexdigest(), (
                f"SHA-256 mismatch for {count}-block compose tree"
            )
            _check_zero_compose_staging(container)
        finally:
            _request(endpoint, "DELETE", f"{container}/{blob}", headers=_az_headers())


# ---------------------------------------------------------------------------
# 2. Mixed <Latest>/<Uncommitted>/<Committed> & Re-staging Isolation
# ---------------------------------------------------------------------------

def test_mixed_reordered_duplicated_and_restaged_blocks(endpoint: str, container: str) -> None:
    blob = "mixed-blocks.bin"
    b0_id = base64.b64encode(b"blk-0").decode("ascii")
    b1_id = base64.b64encode(b"blk-1").decode("ascii")
    b2_id = base64.b64encode(b"blk-2").decode("ascii")
    b3_id = base64.b64encode(b"blk-3").decode("ascii")

    b0_data = b"[B0-INITIAL]" * 4
    b1_old = b"[B1-COMMITTED-OLD]" * 4
    b2_data = b"[B2-INITIAL]" * 4
    b1_new = b"[B1-UNCOMMITTED-NEW]" * 5
    b3_new = b"[B3-UNCOMMITTED]" * 3

    try:
        # Phase 1: Stage & commit B0, B1_OLD, B2
        _put_block(endpoint, container, blob, b0_id, b0_data)
        _put_block(endpoint, container, blob, b1_id, b1_old)
        _put_block(endpoint, container, blob, b2_id, b2_data)
        _put_block_list(endpoint, container, blob, [("Latest", b0_id), ("Latest", b1_id), ("Latest", b2_id)])

        st, _, got1 = _request(endpoint, "GET", f"{container}/{blob}", headers=_az_headers())
        assert st == 200 and got1 == b0_data + b1_old + b2_data

        # Phase 2: Re-stage B1 with NEW data + stage B3 without overwriting committed B1_OLD
        _put_block(endpoint, container, blob, b1_id, b1_new)
        _put_block(endpoint, container, blob, b3_id, b3_new)

        comm, uncomm = _get_block_list(endpoint, container, blob, "all")
        assert comm == [(b0_id, len(b0_data)), (b1_id, len(b1_old)), (b2_id, len(b2_data))], (
            f"Unexpected CommittedBlocks after re-stage: {comm}"
        )
        assert sorted(uncomm) == sorted([(b1_id, len(b1_new)), (b3_id, len(b3_new))]), (
            f"Unexpected UncommittedBlocks after re-stage: {uncomm}"
        )

        # Blob must still serve previously committed data before PutBlockList
        st, _, got_before = _request(endpoint, "GET", f"{container}/{blob}", headers=_az_headers())
        assert st == 200 and got_before == b0_data + b1_old + b2_data

        # Phase 3: Mixed <Committed>, <Uncommitted>, <Latest>, reordered and duplicated
        _put_block_list(
            endpoint,
            container,
            blob,
            [
                ("Committed", b1_id),
                ("Uncommitted", b1_id),
                ("Latest", b2_id),
                ("Latest", b0_id),
                ("Latest", b3_id),
                ("Committed", b1_id),
            ],
        )
        expected = b1_old + b1_new + b2_data + b0_data + b3_new + b1_old
        st, _, got_final = _request(endpoint, "GET", f"{container}/{blob}", headers=_az_headers())
        assert st == 200, f"GET after mixed PutBlockList failed: status={st}"
        assert hashlib.sha256(got_final).hexdigest() == hashlib.sha256(expected).hexdigest(), (
            f"Mixed/reordered/duplicated/restaged block compose corrupted data: "
            f"got {got_final!r}, want {expected!r}"
        )
        _check_zero_compose_staging(container)
    finally:
        _request(endpoint, "DELETE", f"{container}/{blob}", headers=_az_headers())


# ---------------------------------------------------------------------------
# 3. AppendBlob Preconditions & Concurrent Workers
# ---------------------------------------------------------------------------

def test_append_blob_conditions_and_concurrency(endpoint: str, container: str) -> None:
    blob_cond = "append-cond.log"
    try:
        st, _, body = _request(
            endpoint,
            "PUT",
            f"{container}/{blob_cond}",
            headers=_az_headers({"x-ms-blob-type": "AppendBlob", "Content-Length": "0"}),
            body=b"",
        )
        assert st == 201, f"Create AppendBlob failed: status={st} body={body[:200]!r}"

        st, hdrs, body = _request(
            endpoint,
            "PUT",
            f"{container}/{blob_cond}",
            query="comp=appendblock",
            headers=_az_headers({"x-ms-blob-condition-appendpos": "0", "x-ms-blob-condition-maxsize": "32"}),
            body=b"hello-world!",
        )
        assert st == 201, f"AppendBlock #1 failed: status={st}"
        assert hdrs.get("x-ms-blob-append-offset") == "0"
        assert hdrs.get("x-ms-blob-committed-block-count") == "1"

        # 412 AppendPositionConditionNotMet
        st, hdrs, body = _request(
            endpoint,
            "PUT",
            f"{container}/{blob_cond}",
            query="comp=appendblock",
            headers=_az_headers({"x-ms-blob-condition-appendpos": "99"}),
            body=b"fail",
        )
        _assert_az_error(st, hdrs, body, 412, ("AppendPositionConditionNotMet",), "appendpos mismatch")

        # 412 MaxBlobSizeConditionNotMet (current=12, adding 25 > 32)
        st, hdrs, body = _request(
            endpoint,
            "PUT",
            f"{container}/{blob_cond}",
            query="comp=appendblock",
            headers=_az_headers({"x-ms-blob-condition-maxsize": "32"}),
            body=b"X" * 25,
        )
        _assert_az_error(st, hdrs, body, 412, ("MaxBlobSizeConditionNotMet",), "maxsize exceeded")
    finally:
        _request(endpoint, "DELETE", f"{container}/{blob_cond}", headers=_az_headers())

    # Concurrent AppendBlock workers without lost updates
    blob_conc = "append-concurrent.log"
    num_workers = 12
    chunk_size = 256
    try:
        st, _, body = _request(
            endpoint,
            "PUT",
            f"{container}/{blob_conc}",
            headers=_az_headers({"x-ms-blob-type": "AppendBlob", "Content-Length": "0"}),
            body=b"",
        )
        assert st == 201, f"Create concurrent AppendBlob failed: status={st}"

        def _worker(idx: int) -> tuple[int, bytes]:
            tag = f"worker-{idx:02d}-".encode("ascii")
            chunk = tag + (bytes([65 + idx]) * (chunk_size - len(tag)))
            wst, whdrs, wbody = _request(
                endpoint,
                "PUT",
                f"{container}/{blob_conc}",
                query="comp=appendblock",
                headers=_az_headers(),
                body=chunk,
            )
            assert wst == 201, f"Concurrent AppendBlock worker {idx} failed: status={wst} body={wbody[:200]!r}"
            off = int(whdrs["x-ms-blob-append-offset"])
            return off, chunk

        with ThreadPoolExecutor(max_workers=num_workers) as pool:
            results = list(pool.map(_worker, range(num_workers)))

        offsets = sorted(off for off, _ in results)
        expected_offsets = [i * chunk_size for i in range(num_workers)]
        assert offsets == expected_offsets, f"Duplicate or missing append offsets: {offsets}"

        st, hdrs, got = _request(endpoint, "GET", f"{container}/{blob_conc}", headers=_az_headers())
        assert st == 200, f"GET concurrent AppendBlob failed: status={st}"
        assert len(got) == num_workers * chunk_size, (
            f"Concurrent AppendBlob lost update: got {len(got)} bytes, want {num_workers * chunk_size}"
        )
        for off, chunk in results:
            assert got[off : off + chunk_size] == chunk, (
                f"Chunk at reported offset {off} corrupted/overwritten"
            )
    finally:
        _request(endpoint, "DELETE", f"{container}/{blob_conc}", headers=_az_headers())


# ---------------------------------------------------------------------------
# 4. Lease State Machine
# ---------------------------------------------------------------------------

def test_lease_state_machine(endpoint: str, container: str) -> None:
    blob = "lease-fsm.txt"
    try:
        st, _, body = _request(
            endpoint,
            "PUT",
            f"{container}/{blob}",
            headers=_az_headers({"x-ms-blob-type": "BlockBlob"}),
            body=b"lease-guarded-content",
        )
        assert st == 201, f"Create blob for lease FSM failed: status={st} body={body[:200]!r}"

        # 4a. Acquire (15s) -> 201
        st, hdrs, body = _request(
            endpoint,
            "PUT",
            f"{container}/{blob}",
            query="comp=lease",
            headers=_az_headers({"x-ms-lease-action": "acquire", "x-ms-lease-duration": "15"}),
        )
        assert st == 201, f"Lease acquire failed: status={st} body={body[:200]!r}"
        lease_id = hdrs["x-ms-lease-id"]

        st, hdrs, _ = _request(endpoint, "HEAD", f"{container}/{blob}", headers=_az_headers())
        assert st == 200
        assert hdrs.get("x-ms-lease-state") == "leased"
        assert hdrs.get("x-ms-lease-status") == "locked"

        # 4b. Conflicting acquire -> 409 LeaseAlreadyPresent
        st, hdrs, body = _request(
            endpoint,
            "PUT",
            f"{container}/{blob}",
            query="comp=lease",
            headers=_az_headers({"x-ms-lease-action": "acquire", "x-ms-lease-duration": "15"}),
        )
        _assert_az_error(st, hdrs, body, 409, ("LeaseAlreadyPresent",), "conflicting acquire")

        # 4c. Mutating ops missing / mismatched lease ID -> 412
        st, hdrs, body = _request(
            endpoint,
            "PUT",
            f"{container}/{blob}",
            headers=_az_headers({"x-ms-blob-type": "BlockBlob"}),
            body=b"overwrite",
        )
        _assert_az_error(st, hdrs, body, 412, ("LeaseIdMissing",), "PUT without lease ID")

        bad_id = "00000000-0000-0000-0000-000000000000"
        st, hdrs, body = _request(
            endpoint,
            "DELETE",
            f"{container}/{blob}",
            headers=_az_headers({"x-ms-lease-id": bad_id}),
        )
        _assert_az_error(st, hdrs, body, 412, ("LeaseIdMismatchWithBlobOperation",), "DELETE with wrong lease ID")

        # 4d. Renew (wrong ID -> 412, right ID -> 200)
        st, hdrs, body = _request(
            endpoint,
            "PUT",
            f"{container}/{blob}",
            query="comp=lease",
            headers=_az_headers({"x-ms-lease-action": "renew", "x-ms-lease-id": bad_id}),
        )
        _assert_az_error(st, hdrs, body, 412, ("LeaseIdMismatchWithLeaseOperation",), "renew wrong lease ID")

        st, hdrs, _ = _request(
            endpoint,
            "PUT",
            f"{container}/{blob}",
            query="comp=lease",
            headers=_az_headers({"x-ms-lease-action": "renew", "x-ms-lease-id": lease_id}),
        )
        assert st == 200 and hdrs.get("x-ms-lease-id") == lease_id

        # 4e. Change lease ID -> 200
        proposed_id = str(uuid.uuid4())
        st, hdrs, _ = _request(
            endpoint,
            "PUT",
            f"{container}/{blob}",
            query="comp=lease",
            headers=_az_headers(
                {
                    "x-ms-lease-action": "change",
                    "x-ms-lease-id": lease_id,
                    "x-ms-lease-proposed-id": proposed_id,
                }
            ),
        )
        assert st == 200 and hdrs.get("x-ms-lease-id") == proposed_id

        # Old lease ID is now rejected
        st, hdrs, body = _request(
            endpoint,
            "PUT",
            f"{container}/{blob}",
            query="comp=lease",
            headers=_az_headers({"x-ms-lease-action": "renew", "x-ms-lease-id": lease_id}),
        )
        _assert_az_error(st, hdrs, body, 412, ("LeaseIdMismatchWithLeaseOperation",), "renew old lease ID after change")

        # 4f. Release -> 200; renew after release -> 409
        st, _, _ = _request(
            endpoint,
            "PUT",
            f"{container}/{blob}",
            query="comp=lease",
            headers=_az_headers({"x-ms-lease-action": "release", "x-ms-lease-id": proposed_id}),
        )
        assert st == 200
        st, hdrs, _ = _request(endpoint, "HEAD", f"{container}/{blob}", headers=_az_headers())
        assert st == 200
        assert hdrs.get("x-ms-lease-state") == "available"
        assert hdrs.get("x-ms-lease-status") == "unlocked"

        st, hdrs, body = _request(
            endpoint,
            "PUT",
            f"{container}/{blob}",
            query="comp=lease",
            headers=_az_headers({"x-ms-lease-action": "renew", "x-ms-lease-id": proposed_id}),
        )
        _assert_az_error(st, hdrs, body, 409, ("LeaseNotPresentWithLeaseOperation",), "renew after release")

        # 4g. Break lifecycle (breaking -> broken -> idempotent 202 break -> re-acquire)
        st, hdrs, _ = _request(
            endpoint,
            "PUT",
            f"{container}/{blob}",
            query="comp=lease",
            headers=_az_headers({"x-ms-lease-action": "acquire", "x-ms-lease-duration": "30"}),
        )
        assert st == 201
        lease_id_2 = hdrs["x-ms-lease-id"]

        st, hdrs, body = _request(
            endpoint,
            "PUT",
            f"{container}/{blob}",
            query="comp=lease",
            headers=_az_headers({"x-ms-lease-action": "break", "x-ms-lease-break-period": "2"}),
        )
        assert st == 202, f"Break lease failed: status={st} body={body[:200]!r}"
        rem = int(hdrs.get("x-ms-lease-time", "-1"))
        assert 0 <= rem <= 2, f"Unexpected X-Ms-Lease-Time on break: {rem}"

        st, hdrs, _ = _request(endpoint, "HEAD", f"{container}/{blob}", headers=_az_headers())
        assert st == 200 and hdrs.get("x-ms-lease-state") == "breaking"

        # Acquire while breaking must fail with 409
        st, hdrs, body = _request(
            endpoint,
            "PUT",
            f"{container}/{blob}",
            query="comp=lease",
            headers=_az_headers({"x-ms-lease-action": "acquire", "x-ms-lease-duration": "15"}),
        )
        _assert_az_error(st, hdrs, body, 409, ("LeaseAlreadyPresent",), "acquire while breaking")

        # Wait until lease reaches broken state
        deadline = time.monotonic() + 5.0
        state = ""
        while time.monotonic() < deadline:
            st, hdrs, _ = _request(endpoint, "HEAD", f"{container}/{blob}", headers=_az_headers())
            assert st == 200
            state = hdrs.get("x-ms-lease-state", "")
            if state == "broken":
                break
            time.sleep(0.25)
        assert state == "broken", f"Lease did not transition to broken within 5s (last={state!r})"
        assert hdrs.get("x-ms-lease-status") == "unlocked"

        # Idempotent break on already-broken lease must return 202 with X-Ms-Lease-Time: 0
        st, hdrs, body = _request(
            endpoint,
            "PUT",
            f"{container}/{blob}",
            query="comp=lease",
            headers=_az_headers({"x-ms-lease-action": "break", "x-ms-lease-break-period": "0"}),
        )
        assert st == 202, f"Idempotent break on broken lease expected 202, got {st} body={body[:200]!r}"
        assert hdrs.get("x-ms-lease-time") == "0", f"Expected X-Ms-Lease-Time: 0, got {hdrs.get('x-ms-lease-time')!r}"

        # Re-acquire infinite lease (-1) after broken, then immediate break(0)
        st, hdrs, _ = _request(
            endpoint,
            "PUT",
            f"{container}/{blob}",
            query="comp=lease",
            headers=_az_headers({"x-ms-lease-action": "acquire", "x-ms-lease-duration": "-1"}),
        )
        assert st == 201 and hdrs.get("x-ms-lease-id")
        st, hdrs, _ = _request(
            endpoint,
            "PUT",
            f"{container}/{blob}",
            query="comp=lease",
            headers=_az_headers({"x-ms-lease-action": "break", "x-ms-lease-break-period": "0"}),
        )
        assert st == 202 and hdrs.get("x-ms-lease-time") == "0"
    finally:
        _request(endpoint, "DELETE", f"{container}/{blob}", headers=_az_headers())


def main() -> int:
    endpoint = _azblob_endpoint()
    container = f"gauntlet-az-{uuid.uuid4().hex[:10]}"
    print(f"Running AzBlob Compose & Lease Gauntlet against {endpoint} (container={container})...", flush=True)

    st, _, body = _request(
        endpoint,
        "PUT",
        container,
        query="restype=container",
        headers=_az_headers(),
        body=b"",
    )
    assert st in (201, 409), f"CreateContainer failed: status={st} body={body[:200]!r}"

    try:
        cases: list[tuple[str, Callable[[], None]]] = [
            ("azblob_compose_tree_boundaries", lambda: test_compose_tree_boundaries(endpoint, container)),
            (
                "azblob_mixed_reordered_duplicated_restaged",
                lambda: test_mixed_reordered_duplicated_and_restaged_blocks(endpoint, container),
            ),
            (
                "azblob_append_blob_conditions_and_concurrency",
                lambda: test_append_blob_conditions_and_concurrency(endpoint, container),
            ),
            ("azblob_lease_state_machine", lambda: test_lease_state_machine(endpoint, container)),
        ]
        for name, fn in cases:
            t0 = time.monotonic()
            fn()
            print(f"  [PASS] {name} ({time.monotonic() - t0:.2f}s)", flush=True)
    finally:
        _request(endpoint, "DELETE", container, query="restype=container", headers=_az_headers())

    print("AzBlob Compose & Lease Gauntlet PASSED.", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
