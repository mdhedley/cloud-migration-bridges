"""S3 Advanced -> GCS quickstart snippet using Python 3.12 stdlib only."""

from __future__ import annotations

import base64
import os
import struct
import urllib.request
import uuid
import xml.etree.ElementTree as ET
import zlib


def http_call(
    method: str,
    url: str,
    *,
    data: bytes | None = None,
    headers: dict[str, str] | None = None,
) -> tuple[int, dict[str, str], bytes]:
    req = urllib.request.Request(url, data=data, headers=headers or {}, method=method)
    with urllib.request.urlopen(req, timeout=15) as resp:
        resp_headers = {k.lower(): v for k, v in resp.headers.items()}
        return resp.status, resp_headers, resp.read()


def main() -> None:
    endpoint = os.environ.get("AWS_ENDPOINT_URL_S3", "http://127.0.0.1:8090").rstrip("/")
    run_id = os.environ.get("QUICKSTART_RUN_ID", f"py-{uuid.uuid4().hex[:8]}")
    bucket = "test-bucket"
    key = f"quickstart/{run_id}/hello.txt"
    payload = f"hello-s3-to-gcs-{run_id}".encode()

    crc_val = zlib.crc32(payload) & 0xFFFFFFFF
    crc_b64 = base64.b64encode(struct.pack(">I", crc_val)).decode("ascii")

    obj_url = f"{endpoint}/{bucket}/{key}"
    st, put_hdrs, _ = http_call(
        "PUT",
        obj_url,
        data=payload,
        headers={
            "Content-Type": "text/plain",
            "x-amz-sdk-checksum-algorithm": "CRC32",
            "x-amz-checksum-crc32": crc_b64,
        },
    )
    if st not in (200, 201) or not put_hdrs.get("etag"):
        raise AssertionError(f"PutObject failed: status={st}, headers={put_hdrs}")

    st, head_hdrs, _ = http_call(
        "HEAD",
        obj_url,
        headers={"x-amz-checksum-mode": "ENABLED"},
    )
    if st != 200 or head_hdrs.get("x-amz-checksum-crc32") != crc_b64:
        raise AssertionError(f"HeadObject checksum mismatch: status={st}, headers={head_hdrs}, want={crc_b64}")

    st, get_hdrs, body = http_call(
        "GET",
        obj_url,
        headers={"x-amz-checksum-mode": "ENABLED"},
    )
    if st != 200 or body != payload or get_hdrs.get("x-amz-checksum-crc32") != crc_b64:
        raise AssertionError(f"GetObject mismatch: status={st}, body={body!r}")

    tagging_xml = (
        '<Tagging xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
        "<TagSet><Tag><Key>env</Key><Value>quickstart</Value></Tag></TagSet>"
        "</Tagging>"
    ).encode("utf-8")
    st, _, _ = http_call(
        "PUT",
        f"{obj_url}?tagging",
        data=tagging_xml,
        headers={"Content-Type": "application/xml"},
    )
    if st not in (200, 204):
        raise AssertionError(f"PutObjectTagging returned HTTP {st}")

    st, _, tag_body = http_call("GET", f"{obj_url}?tagging")
    if st != 200 or b"<Key>env</Key>" not in tag_body or b"<Value>quickstart</Value>" not in tag_body:
        raise AssertionError(f"GetObjectTagging mismatch: status={st}, body={tag_body!r}")

    st, _, list_body = http_call("GET", f"{endpoint}/{bucket}?list-type=2&prefix=quickstart/{run_id}/")
    if st != 200:
        raise AssertionError(f"ListObjectsV2 returned HTTP {st}")
    root = ET.fromstring(list_body.decode("utf-8"))
    keys = [
        el.text
        for el in root.findall(".//{http://s3.amazonaws.com/doc/2006-03-01/}Key")
        if el.text
    ]
    if key not in keys:
        raise AssertionError(f"ListObjectsV2 missing {key!r} in {keys!r}")

    st, _, _ = http_call("DELETE", obj_url)
    if st not in (200, 204):
        raise AssertionError(f"DeleteObject returned HTTP {st}")

    print(f"Python S3 Advanced quickstart OK (run_id={run_id}, key={key}, crc32={crc_b64})")


if __name__ == "__main__":
    main()
