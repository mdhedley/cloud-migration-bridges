#!/usr/bin/env python3
"""Clean-room S3 Protocol Edge-Case Gauntlet (F40).

Adapted from permissively licensed upstream conformance suites:
  - ceph/s3-tests (MIT)
  - versity/versitygw (Apache-2.0)

Exercises aws-s3-advanced (S3_ENDPOINT, default http://127.0.0.1:8090) across:
  1. Edge keys (UTF-8 non-BMP, spaces, '+', '%20', '%2F', '?', '#', leading/consecutive '//', dots, deep paths, 1024B)
  2. ListObjectsV2 (MaxKeys=7, MaxKeys=0, Delimiter="/", StartAfter, EncodingType="url", pagination)
  3. Multipart Upload (out-of-order 3,1,2; duplicate overwrite; sparse 1,5,10 with >=5 MiB non-final parts;
     composite <md5>-<N> ETag; 400 InvalidPart; 400 InvalidPartOrder; AbortMultipartUpload staging cleanup)
  4. RFC 9110 conditional header precedence across GetObject, HeadObject, PutObject, and CopyObject
  5. Byte ranges (bytes=0-0, bytes=-256, bytes=128-, and 416 InvalidRange with Content-Range: bytes */<total>)
"""

from __future__ import annotations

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

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

FIVE_MIB = 5 * 1024 * 1024


def _s3_endpoint() -> str:
    return os.environ.get("S3_ENDPOINT", "http://127.0.0.1:8090").rstrip("/")


def _storage_emulator_url() -> str | None:
    raw = os.environ.get("STORAGE_EMULATOR_HOST", "").strip()
    if not raw:
        return None
    if not raw.startswith("http://") and not raw.startswith("https://"):
        return f"http://{raw}".rstrip("/")
    return raw.rstrip("/")


def _make_client(endpoint: str) -> Any:
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        region_name=os.environ.get("AWS_REGION", "us-east-1"),
        aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID", "test"),
        aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY", "test"),
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            retries={"max_attempts": 1},
        ),
    )


def _raw_http(
    endpoint: str,
    method: str,
    path: str,
    headers: dict[str, str] | None = None,
    body: bytes | None = None,
) -> tuple[int, dict[str, str], bytes]:
    parsed = urllib.parse.urlsplit(endpoint)
    conn = http.client.HTTPConnection(parsed.hostname, parsed.port, timeout=20)
    try:
        req_path = parsed.path.rstrip("/") + path
        conn.request(method, req_path, body=body, headers=headers or {})
        resp = conn.getresponse()
        data = resp.read()
        hdrs = {k.lower(): v for k, v in resp.getheaders()}
        return resp.status, hdrs, data
    finally:
        conn.close()


def _error_code(exc: ClientError) -> tuple[int, str]:
    status = int(exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0))
    code = str(exc.response.get("Error", {}).get("Code", ""))
    return status, code


def _assert_client_error(
    fn: Callable[[], Any],
    expected_statuses: tuple[int, ...],
    expected_codes: tuple[str, ...],
    label: str,
) -> ClientError:
    try:
        fn()
    except ClientError as exc:
        status, code = _error_code(exc)
        if status not in expected_statuses:
            raise AssertionError(
                f"{label}: expected HTTP status in {expected_statuses}, got {status} (code={code!r})"
            ) from exc
        if expected_codes and code not in expected_codes:
            raise AssertionError(
                f"{label}: expected S3 error code in {expected_codes}, got {code!r} (status={status})"
            ) from exc
        return exc
    raise AssertionError(f"{label}: expected ClientError {expected_statuses}/{expected_codes}, but call succeeded")


def _cleanup_bucket(s3: Any, bucket: str) -> None:
    try:
        mpus = s3.list_multipart_uploads(Bucket=bucket).get("Uploads", [])
        for u in mpus:
            try:
                s3.abort_multipart_upload(Bucket=bucket, Key=u["Key"], UploadId=u["UploadId"])
            except Exception:
                pass
    except Exception:
        pass
    try:
        token: str | None = None
        while True:
            kwargs: dict[str, Any] = {"Bucket": bucket, "MaxKeys": 1000}
            if token:
                kwargs["ContinuationToken"] = token
            resp = s3.list_objects_v2(**kwargs)
            for obj in resp.get("Contents", []):
                try:
                    s3.delete_object(Bucket=bucket, Key=obj["Key"])
                except Exception:
                    pass
            if not resp.get("IsTruncated"):
                break
            token = resp.get("NextContinuationToken")
    except Exception:
        pass
    try:
        s3.delete_bucket(Bucket=bucket)
    except Exception:
        pass


# ---------------------------------------------------------------------------
# 1. Edge Keys
# ---------------------------------------------------------------------------

def test_edge_keys(s3: Any, bucket: str) -> None:
    edge_keys = [
        "edge/simple.txt",
        "edge/dir with spaces/file name.txt",
        "edge/plus+sign/a+b=c.txt",
        "edge/pct%20encoded/file%2Fname.txt",
        "edge/query?mark/hash#tag.txt",
        "edge/a//b///c/double-slash.txt",
        "//leading-double-slash/file.txt",
        "edge/./dots/../trail./file.",
        "edge/📦/résumé.parquet",
        "edge/日本語/テスト-🚀.bin",
        "edge/l1/l2/l3/l4/l5/l6/l7/l8/deep-nested.dat",
        "edge/" + ("k" * (1024 - len("edge/"))),
    ]
    assert len(edge_keys[-1].encode("utf-8")) == 1024

    for idx, key in enumerate(edge_keys):
        payload = f"edge-payload-{idx}-{key}".encode("utf-8")
        put_resp = s3.put_object(Bucket=bucket, Key=key, Body=payload, ContentType="application/octet-stream")
        assert put_resp.get("ETag"), f"Missing ETag for edge key {key!r}"

        head_resp = s3.head_object(Bucket=bucket, Key=key)
        assert int(head_resp["ContentLength"]) == len(payload), f"HeadObject length mismatch for {key!r}"

        get_resp = s3.get_object(Bucket=bucket, Key=key)
        got = get_resp["Body"].read()
        assert got == payload, f"GetObject body mismatch for {key!r}"

    # Verify all edge keys appear in ListObjectsV2 under prefix "edge/" and "//"
    listed_keys: set[str] = set()
    token: str | None = None
    while True:
        kw: dict[str, Any] = {"Bucket": bucket, "MaxKeys": 100}
        if token:
            kw["ContinuationToken"] = token
        res = s3.list_objects_v2(**kw)
        for obj in res.get("Contents", []):
            listed_keys.add(obj["Key"])
        if not res.get("IsTruncated"):
            break
        token = res.get("NextContinuationToken")

    for key in edge_keys:
        assert key in listed_keys, f"Edge key {key!r} missing from ListObjectsV2"

    # Verify CopyObject with URL-encoded '%20' (%2520) and '%2F' (%252F) in source key
    pct_src_key = "special/pct%20val.txt"
    pct_dst_key = "special/copy-pct-dst.txt"
    pct_payload = b"copy-source-percent-20-check"
    s3.put_object(Bucket=bucket, Key=pct_src_key, Body=pct_payload)
    try:
        s3.copy_object(
            Bucket=bucket,
            Key=pct_dst_key,
            CopySource={"Bucket": bucket, "Key": pct_src_key},
        )
        copied_pct = s3.get_object(Bucket=bucket, Key=pct_dst_key)["Body"].read()
        assert copied_pct == pct_payload, f"CopyObject {pct_src_key!r} body mismatch: {copied_pct!r}"

        edge_pct_key = "edge/pct%20encoded/file%2Fname.txt"
        edge_pct_dst = "edge/copy-pct-dst.txt"
        s3.copy_object(
            Bucket=bucket,
            Key=edge_pct_dst,
            CopySource={"Bucket": bucket, "Key": edge_pct_key},
        )
        copied_edge = s3.get_object(Bucket=bucket, Key=edge_pct_dst)["Body"].read()
        assert copied_edge == f"edge-payload-3-{edge_pct_key}".encode("utf-8")
    finally:
        for k in (pct_src_key, pct_dst_key, "edge/copy-pct-dst.txt"):
            try:
                s3.delete_object(Bucket=bucket, Key=k)
            except Exception:
                pass

    for key in edge_keys:
        s3.delete_object(Bucket=bucket, Key=key)


# ---------------------------------------------------------------------------
# 2. ListObjectsV2 Pagination, Delimiter, StartAfter, MaxKeys=0, EncodingType
# ---------------------------------------------------------------------------

def test_list_objects_v2(s3: Any, endpoint: str, bucket: str) -> None:
    seeded_keys: list[str] = []
    # Seed 75 keys across nested prefixes + special characters
    for i in range(45):
        seeded_keys.append(f"listv2/flat/item-{i:03d}.txt")
    for p in range(5):
        for j in range(5):
            seeded_keys.append(f"listv2/sub-{p:02d}/child-{j:02d}.txt")
    seeded_keys.extend(
        [
            "listv2/special/a+b.txt",
            "listv2/special/space name.txt",
            "listv2/special/pct%20val.txt",
            "listv2/special/📦-item.txt",
            "listv2/zzz-tail.txt",
        ]
    )
    assert len(seeded_keys) == 75

    for k in seeded_keys:
        s3.put_object(Bucket=bucket, Key=k, Body=k.encode("utf-8"))

    try:
        # 2a. MaxKeys=7 full pagination & exact UTF-8 unsigned-byte lexicographical order
        collected: list[str] = []
        pages = 0
        token: str | None = None
        while True:
            kw: dict[str, Any] = {"Bucket": bucket, "Prefix": "listv2/", "MaxKeys": 7}
            if token:
                kw["ContinuationToken"] = token
            resp = s3.list_objects_v2(**kw)
            pages += 1
            batch = [o["Key"] for o in resp.get("Contents", [])]
            assert len(batch) <= 7, f"Page exceeded MaxKeys=7: {len(batch)}"
            assert int(resp.get("KeyCount", -1)) == len(batch), "KeyCount mismatch"
            collected.extend(batch)
            if not resp.get("IsTruncated"):
                assert not resp.get("NextContinuationToken"), "Unexpected NextContinuationToken on final page"
                break
            token = resp.get("NextContinuationToken")
            assert token, "Missing NextContinuationToken while IsTruncated=True"

        expected_sorted = sorted(seeded_keys, key=lambda s: s.encode("utf-8"))
        assert collected == expected_sorted, "ListObjectsV2 pagination order/completeness mismatch"
        assert pages >= 11, f"Expected >= 11 pages for 75 keys at MaxKeys=7, got {pages}"

        # 2b. MaxKeys=0 must return 0 keys and IsTruncated=False
        zero_resp = s3.list_objects_v2(Bucket=bucket, Prefix="listv2/", MaxKeys=0)
        assert zero_resp.get("Contents", []) == [], f"MaxKeys=0 returned Contents: {zero_resp.get('Contents')}"
        assert int(zero_resp.get("KeyCount", -1)) == 0, f"MaxKeys=0 KeyCount={zero_resp.get('KeyCount')}"
        assert int(zero_resp.get("MaxKeys", -1)) == 0, f"MaxKeys=0 MaxKeys={zero_resp.get('MaxKeys')}"
        assert zero_resp.get("IsTruncated") is False, "MaxKeys=0 must have IsTruncated=False"

        # 2c. Delimiter="/" deduplicated CommonPrefixes + top-level Contents
        delim_prefixes: list[str] = []
        delim_contents: list[str] = []
        token = None
        while True:
            kw = {"Bucket": bucket, "Prefix": "listv2/", "Delimiter": "/", "MaxKeys": 3}
            if token:
                kw["ContinuationToken"] = token
            resp = s3.list_objects_v2(**kw)
            delim_prefixes.extend(cp["Prefix"] for cp in resp.get("CommonPrefixes", []))
            delim_contents.extend(o["Key"] for o in resp.get("Contents", []))
            if not resp.get("IsTruncated"):
                break
            token = resp.get("NextContinuationToken")

        expected_prefixes = [
            "listv2/flat/",
            "listv2/special/",
            "listv2/sub-00/",
            "listv2/sub-01/",
            "listv2/sub-02/",
            "listv2/sub-03/",
            "listv2/sub-04/",
        ]
        assert delim_prefixes == expected_prefixes, f"CommonPrefixes mismatch: {delim_prefixes}"
        assert len(delim_prefixes) == len(set(delim_prefixes)), "Duplicate CommonPrefixes across pages"
        assert delim_contents == ["listv2/zzz-tail.txt"], f"Delimiter Contents mismatch: {delim_contents}"

        # 2d. StartAfter strictly excludes keys <= StartAfter
        start_after = "listv2/sub-03/child-04.txt"
        sa_keys: list[str] = []
        token = None
        while True:
            kw = {"Bucket": bucket, "Prefix": "listv2/", "StartAfter": start_after, "MaxKeys": 7}
            if token:
                kw["ContinuationToken"] = token
            resp = s3.list_objects_v2(**kw)
            sa_keys.extend(o["Key"] for o in resp.get("Contents", []))
            if not resp.get("IsTruncated"):
                break
            token = resp.get("NextContinuationToken")
        expected_sa = [k for k in expected_sorted if k.encode("utf-8") > start_after.encode("utf-8")]
        assert sa_keys == expected_sa, f"StartAfter mismatch: got {sa_keys}, want {expected_sa}"

        # 2d-bis. Delimiter="/" + StartAfter="listv2/flat/" must NOT leak "listv2/flat/" in CommonPrefixes
        sa_delim_resp = s3.list_objects_v2(
            Bucket=bucket,
            Prefix="listv2/",
            Delimiter="/",
            StartAfter="listv2/flat/",
        )
        sa_delim_prefixes = [cp["Prefix"] for cp in sa_delim_resp.get("CommonPrefixes", [])]
        assert "listv2/flat/" not in sa_delim_prefixes, (
            f"StartAfter='listv2/flat/' with Delimiter='/' leaked 'listv2/flat/': {sa_delim_prefixes}"
        )
        assert sa_delim_prefixes == expected_prefixes[1:], (
            f"StartAfter='listv2/flat/' CommonPrefixes mismatch: {sa_delim_prefixes}"
        )

        # 2e. EncodingType="url" (explicit EncodingType="url" returns URL-encoded keys in boto3)
        enc_resp = s3.list_objects_v2(
            Bucket=bucket,
            Prefix="listv2/special/",
            EncodingType="url",
            MaxKeys=10,
        )
        assert enc_resp.get("EncodingType") == "url", f"Expected EncodingType='url', got {enc_resp.get('EncodingType')}"
        enc_keys = [o["Key"] for o in enc_resp.get("Contents", [])]
        expected_special = sorted(
            [k for k in seeded_keys if k.startswith("listv2/special/")],
            key=lambda s: s.encode("utf-8"),
        )
        assert any("%20" in k for k in enc_keys), f"Expected URL-encoded space (%20) in boto3 keys: {enc_keys}"
        assert any("%2B" in k for k in enc_keys), f"Expected URL-encoded plus (%2B) in boto3 keys: {enc_keys}"
        assert [urllib.parse.unquote(k) for k in enc_keys] == expected_special, (
            f"EncodingType='url' decoded keys mismatch: {enc_keys}"
        )

        # Raw XML verification that keys on the wire are actually URL-encoded
        st, _, raw_xml = _raw_http(
            endpoint,
            "GET",
            f"/{bucket}?list-type=2&prefix=listv2%2Fspecial%2F&encoding-type=url",
        )
        assert st == 200, f"Raw ListObjectsV2 encoding-type=url returned {st}"
        root = ET.fromstring(raw_xml)
        ns = "{http://s3.amazonaws.com/doc/2006-03-01/}"
        et_el = root.find(f"{ns}EncodingType")
        if et_el is None:
            et_el = root.find("EncodingType")
        assert et_el is not None and (et_el.text or "").strip() == "url", "Raw XML missing <EncodingType>url</EncodingType>"
        wire_keys = [
            (el.text or "").strip()
            for el in root.iter()
            if el.tag.endswith("Key") and el.text
        ]
        assert any("%20" in wk for wk in wire_keys), f"Expected URL-encoded space (%20) in wire XML keys: {wire_keys}"
        assert any("%2B" in wk for wk in wire_keys), f"Expected URL-encoded plus (%2B) in wire XML keys: {wire_keys}"
        assert any("%2520" in wk for wk in wire_keys), f"Expected URL-encoded '%20' (%2520) in wire XML keys: {wire_keys}"
        assert [urllib.parse.unquote(wk) for wk in wire_keys] == expected_special
    finally:
        for k in seeded_keys:
            try:
                s3.delete_object(Bucket=bucket, Key=k)
            except Exception:
                pass


# ---------------------------------------------------------------------------
# 3. Multipart Upload Edge Cases
# ---------------------------------------------------------------------------

def _expected_composite_etag(part_payloads: list[bytes]) -> str:
    concat_md5 = b"".join(hashlib.md5(p).digest() for p in part_payloads)
    return f'"{hashlib.md5(concat_md5).hexdigest()}-{len(part_payloads)}"'


def test_multipart_edge_cases(s3: Any, bucket: str) -> None:
    p1 = b"A" * FIVE_MIB
    p2_stale = b"B" * FIVE_MIB
    p2_final = b"C" * FIVE_MIB
    p3 = b"D" * 4096

    # 3a. Out-of-order upload (3, 1, 2) + duplicate part 2 overwrite + composite <md5>-<N> ETag
    key_ooo = "mpu/out-of-order-overwrite.bin"
    uid = s3.create_multipart_upload(Bucket=bucket, Key=key_ooo)["UploadId"]
    try:
        r3 = s3.upload_part(Bucket=bucket, Key=key_ooo, UploadId=uid, PartNumber=3, Body=p3)
        r1 = s3.upload_part(Bucket=bucket, Key=key_ooo, UploadId=uid, PartNumber=1, Body=p1)
        _ = s3.upload_part(Bucket=bucket, Key=key_ooo, UploadId=uid, PartNumber=2, Body=p2_stale)
        r2 = s3.upload_part(Bucket=bucket, Key=key_ooo, UploadId=uid, PartNumber=2, Body=p2_final)

        # Negative: 400 InvalidPartOrder (non-ascending part numbers)
        _assert_client_error(
            lambda: s3.complete_multipart_upload(
                Bucket=bucket,
                Key=key_ooo,
                UploadId=uid,
                MultipartUpload={
                    "Parts": [
                        {"PartNumber": 2, "ETag": r2["ETag"]},
                        {"PartNumber": 1, "ETag": r1["ETag"]},
                    ]
                },
            ),
            (400,),
            ("InvalidPartOrder",),
            "CompleteMultipartUpload descending parts -> InvalidPartOrder",
        )

        # Negative: 400 InvalidPart (wrong ETag)
        _assert_client_error(
            lambda: s3.complete_multipart_upload(
                Bucket=bucket,
                Key=key_ooo,
                UploadId=uid,
                MultipartUpload={
                    "Parts": [
                        {"PartNumber": 1, "ETag": '"00000000000000000000000000000000"'},
                        {"PartNumber": 2, "ETag": r2["ETag"]},
                        {"PartNumber": 3, "ETag": r3["ETag"]},
                    ]
                },
            ),
            (400,),
            ("InvalidPart",),
            "CompleteMultipartUpload wrong part ETag -> InvalidPart",
        )

        # Negative: 400 InvalidPart (missing part number)
        _assert_client_error(
            lambda: s3.complete_multipart_upload(
                Bucket=bucket,
                Key=key_ooo,
                UploadId=uid,
                MultipartUpload={
                    "Parts": [
                        {"PartNumber": 1, "ETag": r1["ETag"]},
                        {"PartNumber": 99, "ETag": r2["ETag"]},
                    ]
                },
            ),
            (400,),
            ("InvalidPart",),
            "CompleteMultipartUpload missing part number -> InvalidPart",
        )

        # Complete in ascending order with overwritten part 2
        comp = s3.complete_multipart_upload(
            Bucket=bucket,
            Key=key_ooo,
            UploadId=uid,
            MultipartUpload={
                "Parts": [
                    {"PartNumber": 1, "ETag": r1["ETag"]},
                    {"PartNumber": 2, "ETag": r2["ETag"]},
                    {"PartNumber": 3, "ETag": r3["ETag"]},
                ]
            },
        )
        want_etag = _expected_composite_etag([p1, p2_final, p3])
        assert comp["ETag"] == want_etag, f"Composite ETag mismatch: got {comp['ETag']}, want {want_etag}"

        head = s3.head_object(Bucket=bucket, Key=key_ooo)
        assert head["ETag"] == want_etag, f"HeadObject composite ETag mismatch: {head['ETag']} != {want_etag}"
        got_bytes = s3.get_object(Bucket=bucket, Key=key_ooo)["Body"].read()
        assert hashlib.sha256(got_bytes).hexdigest() == hashlib.sha256(p1 + p2_final + p3).hexdigest()
    finally:
        try:
            s3.delete_object(Bucket=bucket, Key=key_ooo)
        except Exception:
            pass

    # 3b. Sparse part numbers (1, 5, 10)
    key_sparse = "mpu/sparse-parts.bin"
    s_p1 = b"1" * FIVE_MIB
    s_p5 = b"5" * FIVE_MIB
    s_p10 = b"X" * 1024
    uid2 = s3.create_multipart_upload(Bucket=bucket, Key=key_sparse)["UploadId"]
    try:
        sr10 = s3.upload_part(Bucket=bucket, Key=key_sparse, UploadId=uid2, PartNumber=10, Body=s_p10)
        sr1 = s3.upload_part(Bucket=bucket, Key=key_sparse, UploadId=uid2, PartNumber=1, Body=s_p1)
        sr5 = s3.upload_part(Bucket=bucket, Key=key_sparse, UploadId=uid2, PartNumber=5, Body=s_p5)
        comp2 = s3.complete_multipart_upload(
            Bucket=bucket,
            Key=key_sparse,
            UploadId=uid2,
            MultipartUpload={
                "Parts": [
                    {"PartNumber": 1, "ETag": sr1["ETag"]},
                    {"PartNumber": 5, "ETag": sr5["ETag"]},
                    {"PartNumber": 10, "ETag": sr10["ETag"]},
                ]
            },
        )
        want_etag2 = _expected_composite_etag([s_p1, s_p5, s_p10])
        assert comp2["ETag"] == want_etag2, f"Sparse multipart ETag mismatch: {comp2['ETag']} != {want_etag2}"
        got2 = s3.get_object(Bucket=bucket, Key=key_sparse)["Body"].read()
        assert hashlib.sha256(got2).hexdigest() == hashlib.sha256(s_p1 + s_p5 + s_p10).hexdigest()
    finally:
        try:
            s3.delete_object(Bucket=bucket, Key=key_sparse)
        except Exception:
            pass

    # 3c. AbortMultipartUpload staging cleanup
    key_abort = "mpu/aborted-cleanup.bin"
    uid3 = s3.create_multipart_upload(Bucket=bucket, Key=key_abort)["UploadId"]
    s3.upload_part(Bucket=bucket, Key=key_abort, UploadId=uid3, PartNumber=1, Body=b"Z" * 1024)
    s3.abort_multipart_upload(Bucket=bucket, Key=key_abort, UploadId=uid3)

    _assert_client_error(
        lambda: s3.list_parts(Bucket=bucket, Key=key_abort, UploadId=uid3),
        (404,),
        ("NoSuchUpload",),
        "ListParts after AbortMultipartUpload",
    )
    active_ids = {u["UploadId"] for u in s3.list_multipart_uploads(Bucket=bucket).get("Uploads", [])}
    assert uid3 not in active_ids, f"Aborted upload {uid3} still listed in ListMultipartUploads"

    gcs_url = _storage_emulator_url()
    if gcs_url:
        st, _, body = _raw_http(
            gcs_url,
            "GET",
            f"/storage/v1/b/{urllib.parse.quote(bucket, safe='')}/o?prefix={urllib.parse.quote(f'_bridge_staging/mpu/{uid3}/', safe='')}",
        )
        assert st == 200, f"GCS emulator staging check returned {st}"
        items = json.loads(body.decode("utf-8")).get("items") or []
        assert len(items) == 0, f"Leaked GCS staging objects after AbortMultipartUpload: {items}"


# ---------------------------------------------------------------------------
# 4. RFC 9110 Conditional Header Precedence
# ---------------------------------------------------------------------------

def test_rfc9110_conditionals(s3: Any, endpoint: str, bucket: str) -> None:
    key = "cond/target.txt"
    dst_key = "cond/copy-dst.txt"
    payload = b"conditional-rfc9110-body"
    bad_etag = '"00000000000000000000000000000000"'

    put_res = s3.put_object(Bucket=bucket, Key=key, Body=payload)
    etag = put_res["ETag"]
    head_res = s3.head_object(Bucket=bucket, Key=key)
    last_mod: datetime.datetime = head_res["LastModified"]
    past_dt = last_mod - datetime.timedelta(hours=1)
    future_dt = last_mod + datetime.timedelta(hours=1)
    past_http = past_dt.strftime("%a, %d %b %Y %H:%M:%S GMT")

    try:
        # --- GetObject & HeadObject ---
        for op_name, fn in (
            ("GetObject", lambda **kw: s3.get_object(Bucket=bucket, Key=key, **kw)),
            ("HeadObject", lambda **kw: s3.head_object(Bucket=bucket, Key=key, **kw)),
        ):
            # 1. If-Match mismatch -> 412 (takes precedence even if If-None-Match/If-Modified-Since set)
            _assert_client_error(
                lambda: fn(IfMatch=bad_etag),
                (412,),
                ("PreconditionFailed", "412"),
                f"{op_name} If-Match mismatch",
            )
            _assert_client_error(
                lambda: fn(IfMatch=bad_etag, IfNoneMatch=etag, IfModifiedSince=future_dt),
                (412,),
                ("PreconditionFailed", "412"),
                f"{op_name} If-Match mismatch precedes If-None-Match/If-Modified-Since",
            )

            # 2. If-Unmodified-Since in past (without If-Match) -> 412
            _assert_client_error(
                lambda: fn(IfUnmodifiedSince=past_dt),
                (412,),
                ("PreconditionFailed", "412"),
                f"{op_name} If-Unmodified-Since past",
            )

            # 3. RFC 9110 §13.1.4: If-Match present & matches -> If-Unmodified-Since is IGNORED -> 200
            res_im_ius = fn(IfMatch=etag, IfUnmodifiedSince=past_dt)
            assert res_im_ius["ETag"] == etag, f"{op_name} If-Match + past If-Unmodified-Since must succeed"

            # 4. If-None-Match matches -> 304 NotModified (precedes If-Modified-Since)
            _assert_client_error(
                lambda: fn(IfNoneMatch=etag),
                (304,),
                ("304", "NotModified"),
                f"{op_name} If-None-Match match",
            )
            _assert_client_error(
                lambda: fn(IfNoneMatch=f'{bad_etag}, {etag}'),
                (304,),
                ("304", "NotModified"),
                f"{op_name} multi-ETag If-None-Match match",
            )

            # 5. RFC 9110 §13.1.3: If-None-Match present & does NOT match -> If-Modified-Since IGNORED -> 200
            res_inm_ims = fn(IfNoneMatch=bad_etag, IfModifiedSince=future_dt)
            assert res_inm_ims["ETag"] == etag, f"{op_name} non-matching If-None-Match + future If-Modified-Since must succeed"

            # 6. If-Modified-Since in future (without If-None-Match) -> 304 NotModified
            _assert_client_error(
                lambda: fn(IfModifiedSince=future_dt),
                (304,),
                ("304", "NotModified"),
                f"{op_name} If-Modified-Since future",
            )

            # 7. Multi-ETag If-Match succeeds when one ETag matches
            res_multi_im = fn(IfMatch=f'{bad_etag}, {etag}')
            assert res_multi_im["ETag"] == etag

        # --- PutObject conditionals (raw HTTP so older botocore models don't reject If-Match/If-None-Match) ---
        st, _, body = _raw_http(endpoint, "PUT", f"/{bucket}/{key}", headers={"If-Match": bad_etag}, body=b"nope")
        assert st == 412 and b"PreconditionFailed" in body, f"PutObject If-Match mismatch: status={st} body={body!r}"

        st, _, body = _raw_http(endpoint, "PUT", f"/{bucket}/{key}", headers={"If-None-Match": "*"}, body=b"nope")
        assert st == 412 and b"PreconditionFailed" in body, f"PutObject If-None-Match: * existing: status={st}"

        st, _, body = _raw_http(endpoint, "PUT", f"/{bucket}/{key}", headers={"If-None-Match": etag}, body=b"nope")
        assert st == 412 and b"PreconditionFailed" in body, f"PutObject If-None-Match matching ETag: status={st}"

        st, _, body = _raw_http(
            endpoint, "PUT", f"/{bucket}/{key}", headers={"If-Unmodified-Since": past_http}, body=b"nope"
        )
        assert st == 412 and b"PreconditionFailed" in body, f"PutObject If-Unmodified-Since past: status={st}"

        # Positive PutObject If-Match + past If-Unmodified-Since (If-Unmodified-Since ignored per RFC 9110)
        st, hdrs, body = _raw_http(
            endpoint,
            "PUT",
            f"/{bucket}/{key}",
            headers={"If-Match": etag, "If-Unmodified-Since": past_http},
            body=payload,
        )
        assert st == 200, f"PutObject If-Match + past If-Unmodified-Since failed: status={st} body={body!r}"
        etag = hdrs["etag"]
        last_mod = s3.head_object(Bucket=bucket, Key=key)["LastModified"]
        past_dt = last_mod - datetime.timedelta(hours=1)
        future_dt = last_mod + datetime.timedelta(hours=1)

        # Positive PutObject If-None-Match: * on new key
        new_key = "cond/new-only.txt"
        st, _, body = _raw_http(
            endpoint, "PUT", f"/{bucket}/{new_key}", headers={"If-None-Match": "*"}, body=b"created-once"
        )
        assert st == 200, f"PutObject If-None-Match: * on new key failed: status={st} body={body!r}"
        s3.delete_object(Bucket=bucket, Key=new_key)

        # --- CopyObject (x-amz-copy-source-if-*) ---
        copy_src = {"Bucket": bucket, "Key": key}
        _assert_client_error(
            lambda: s3.copy_object(Bucket=bucket, Key=dst_key, CopySource=copy_src, CopySourceIfMatch=bad_etag),
            (412,),
            ("PreconditionFailed",),
            "CopyObject CopySourceIfMatch mismatch",
        )
        _assert_client_error(
            lambda: s3.copy_object(Bucket=bucket, Key=dst_key, CopySource=copy_src, CopySourceIfUnmodifiedSince=past_dt),
            (412,),
            ("PreconditionFailed",),
            "CopyObject CopySourceIfUnmodifiedSince past",
        )
        _assert_client_error(
            lambda: s3.copy_object(Bucket=bucket, Key=dst_key, CopySource=copy_src, CopySourceIfNoneMatch=etag),
            (412,),
            ("PreconditionFailed",),
            "CopyObject CopySourceIfNoneMatch match",
        )
        _assert_client_error(
            lambda: s3.copy_object(Bucket=bucket, Key=dst_key, CopySource=copy_src, CopySourceIfModifiedSince=future_dt),
            (412,),
            ("PreconditionFailed",),
            "CopyObject CopySourceIfModifiedSince future",
        )

        # Precedence positive checks for CopyObject
        c1 = s3.copy_object(
            Bucket=bucket,
            Key=dst_key,
            CopySource=copy_src,
            CopySourceIfMatch=etag,
            CopySourceIfUnmodifiedSince=past_dt,
        )
        assert c1.get("CopyObjectResult", {}).get("ETag") == etag
        c2 = s3.copy_object(
            Bucket=bucket,
            Key=dst_key,
            CopySource=copy_src,
            CopySourceIfNoneMatch=bad_etag,
            CopySourceIfModifiedSince=future_dt,
        )
        assert c2.get("CopyObjectResult", {}).get("ETag") == etag
    finally:
        for k in (key, dst_key, "cond/new-only.txt"):
            try:
                s3.delete_object(Bucket=bucket, Key=k)
            except Exception:
                pass


# ---------------------------------------------------------------------------
# 5. Byte Ranges
# ---------------------------------------------------------------------------

def _assert_no_checksum_headers(resp: dict[str, Any], label: str) -> None:
    hdrs = {k.lower(): v for k, v in resp.get("ResponseMetadata", {}).get("HTTPHeaders", {}).items()}
    leaked = {k: v for k, v in hdrs.items() if k.startswith("x-amz-checksum-")}
    assert not leaked, f"{label}: 206 Partial Content must omit x-amz-checksum-* headers, got {leaked!r}"


def test_byte_ranges(s3: Any, endpoint: str, bucket: str) -> None:
    key = "range/sample-1024.bin"
    payload = bytes((i * 31 + 7) % 256 for i in range(1024))
    total = len(payload)
    s3.put_object(Bucket=bucket, Key=key, Body=payload, ChecksumAlgorithm="CRC32")
    try:
        # Full 200 OK GET with ChecksumMode="ENABLED" MUST include full-object CRC32 checksum.
        r_full = s3.get_object(Bucket=bucket, Key=key, ChecksumMode="ENABLED")
        assert r_full["ResponseMetadata"]["HTTPStatusCode"] == 200
        assert r_full["Body"].read() == payload
        full_hdrs = {k.lower(): v for k, v in r_full.get("ResponseMetadata", {}).get("HTTPHeaders", {}).items()}
        assert full_hdrs.get("x-amz-checksum-crc32"), (
            f"Expected x-amz-checksum-crc32 on full 200 GET with ChecksumMode=ENABLED, got {full_hdrs!r}"
        )

        # 5a. bytes=0-0 (first byte) with ChecksumMode="ENABLED" -> 206 must omit x-amz-checksum-* headers
        r_first = s3.get_object(Bucket=bucket, Key=key, Range="bytes=0-0", ChecksumMode="ENABLED")
        assert r_first["ResponseMetadata"]["HTTPStatusCode"] == 206
        assert r_first["ContentRange"] == f"bytes 0-0/{total}"
        _assert_no_checksum_headers(r_first, "bytes=0-0 (ChecksumMode=ENABLED)")
        assert r_first["Body"].read() == payload[:1]

        # 5b. Suffix range bytes=-256
        r_suffix = s3.get_object(Bucket=bucket, Key=key, Range="bytes=-256")
        assert r_suffix["ResponseMetadata"]["HTTPStatusCode"] == 206
        assert r_suffix["ContentRange"] == f"bytes {total - 256}-{total - 1}/{total}"
        _assert_no_checksum_headers(r_suffix, "bytes=-256")
        assert r_suffix["Body"].read() == payload[-256:]

        # 5c. Open range bytes=128-
        r_open = s3.get_object(Bucket=bucket, Key=key, Range="bytes=128-")
        assert r_open["ResponseMetadata"]["HTTPStatusCode"] == 206
        assert r_open["ContentRange"] == f"bytes 128-{total - 1}/{total}"
        _assert_no_checksum_headers(r_open, "bytes=128-")
        assert r_open["Body"].read() == payload[128:]

        # 5d. Unsatisfiable range -> 416 InvalidRange + Content-Range: bytes */<total>
        exc = _assert_client_error(
            lambda: s3.get_object(Bucket=bucket, Key=key, Range="bytes=999999-1000000"),
            (416,),
            ("InvalidRange", "416"),
            "Out-of-bounds Range -> 416 InvalidRange",
        )
        hdrs = {k.lower(): v for k, v in exc.response.get("ResponseMetadata", {}).get("HTTPHeaders", {}).items()}
        assert hdrs.get("content-range") == f"bytes */{total}", (
            f"Expected Content-Range: bytes */{total} on 416 InvalidRange, got {hdrs.get('content-range')!r}"
        )

        # Also check raw HTTP 416 for malformed/reversed range
        st, raw_hdrs, _ = _raw_http(endpoint, "GET", f"/{bucket}/{key}", headers={"Range": "bytes=500-100"})
        assert st == 416, f"Expected 416 for reversed range, got {st}"
        assert raw_hdrs.get("content-range") == f"bytes */{total}", (
            f"Expected Content-Range: bytes */{total} on raw 416, got {raw_hdrs.get('content-range')!r}"
        )
    finally:
        try:
            s3.delete_object(Bucket=bucket, Key=key)
        except Exception:
            pass


def main() -> int:
    endpoint = _s3_endpoint()
    s3 = _make_client(endpoint)
    bucket = f"gauntlet-s3-{uuid.uuid4().hex[:10]}"

    print(f"Running S3 Protocol Gauntlet against {endpoint} (bucket={bucket})...", flush=True)
    s3.create_bucket(Bucket=bucket)
    try:
        cases: list[tuple[str, Callable[[], None]]] = [
            ("s3_edge_keys", lambda: test_edge_keys(s3, bucket)),
            ("s3_list_objects_v2", lambda: test_list_objects_v2(s3, endpoint, bucket)),
            ("s3_multipart_edge_cases", lambda: test_multipart_edge_cases(s3, bucket)),
            ("s3_rfc9110_conditionals", lambda: test_rfc9110_conditionals(s3, endpoint, bucket)),
            ("s3_byte_ranges", lambda: test_byte_ranges(s3, endpoint, bucket)),
        ]
        for name, fn in cases:
            t0 = time.monotonic()
            fn()
            print(f"  [PASS] {name} ({time.monotonic() - t0:.2f}s)", flush=True)
    finally:
        _cleanup_bucket(s3, bucket)

    print("S3 Protocol Gauntlet PASSED.", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
