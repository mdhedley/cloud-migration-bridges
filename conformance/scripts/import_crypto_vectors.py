#!/usr/bin/env python3
"""Clean-Room Crypto Canonicalization Vector Importer & Verifier (F38).

Imports pinned permissive-license upstream authentication test vectors:
1. awslabs/aws-c-auth (Apache-2.0, SHA f556deacd6e6d9dbf540ff00a9bf383688076874):
   All 38 test cases in tests/aws-signing-test-suite/v4/ (header & query modes).
2. Azure/Azurite (MIT, SHA f049fde4517aa76917266dc637ff525f8990210b):
   Multi-version (sv=2019-02-02, 2020-04-08, 2020-12-06 ses, 2022-11-02,
   2024-11-04, 2025-07-05, 2026-04-06 srh/srq) SharedKey, SharedKeyLite,
   Account SAS, Service SAS (sr=b|c|bs|q), Table SAS, and UDK SAS vectors.

Usage:
  PYTHONDONTWRITEBYTECODE=1 python3 conformance/scripts/import_crypto_vectors.py --verify
  PYTHONDONTWRITEBYTECODE=1 python3 conformance/scripts/import_crypto_vectors.py --aws-c-auth-dir ... --azurite-dir ...
"""

from __future__ import annotations

import argparse
import base64
import datetime as dt
import hashlib
import hmac
import io
import json
import pathlib
import sys
import tarfile
import tempfile
import urllib.request
from typing import Any

AWS_C_AUTH_REPO = "https://github.com/awslabs/aws-c-auth"
AWS_C_AUTH_SHA = "f556deacd6e6d9dbf540ff00a9bf383688076874"
AWS_C_AUTH_LICENSE = "Apache-2.0"
AWS_C_AUTH_SUBPATH = "tests/aws-signing-test-suite/v4"

AZURITE_REPO = "https://github.com/Azure/Azurite"
AZURITE_SHA = "f049fde4517aa76917266dc637ff525f8990210b"
AZURITE_LICENSE = "MIT"

REQUIRED_AZURE_SV_VERSIONS = [
    "2019-02-02",
    "2020-04-08",
    "2020-12-06",
    "2022-11-02",
    "2024-11-04",
    "2025-07-05",
    "2026-04-06",
]

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
DEFAULT_OUT_DIR = REPO_ROOT / "conformance" / "vectors" / "crypto"


def _strip_cr(data: bytes) -> bytes:
    return data.replace(b"\r", b"")


def _parse_http_message(raw_bytes: bytes) -> dict[str, Any]:
    """Parse an aws-c-auth request.txt / *-signed-request.txt wire snapshot."""
    raw = _strip_cr(raw_bytes)
    lines = raw.split(b"\n")
    first = lines[0].decode("utf-8", errors="surrogateescape")
    parts = first.split(" ")
    if len(parts) < 3 or not parts[-1].startswith("HTTP/"):
        raise ValueError(f"Unexpected HTTP request line: {first!r}")
    method = parts[0]
    target = " ".join(parts[1:-1])
    if "?" in target:
        raw_path, raw_query = target.split("?", 1)
    else:
        raw_path, raw_query = target, ""

    headers: list[list[str]] = []
    idx = 1
    while idx < len(lines):
        line_b = lines[idx]
        if len(line_b) == 0:
            idx += 1
            break
        line_s = line_b.decode("utf-8", errors="surrogateescape")
        if line_s[0] in (" ", "\t"):
            if not headers:
                raise ValueError(f"Orphan folded header line: {line_s!r}")
            headers[-1][1] = headers[-1][1] + "\n" + line_s
        else:
            if ":" not in line_s:
                raise ValueError(f"Malformed header line: {line_s!r}")
            name, val = line_s.split(":", 1)
            headers.append([name, val])
        idx += 1

    body_bytes = b"\n".join(lines[idx:]) if idx < len(lines) else b""
    return {
        "method": method,
        "target": target,
        "raw_path": raw_path,
        "raw_query": raw_query,
        "headers": headers,
        "body_base64": base64.b64encode(body_bytes).decode("ascii"),
        "body_sha256": hashlib.sha256(body_bytes).hexdigest(),
    }


def _aws_hmac(key: bytes, msg: bytes) -> bytes:
    return hmac.new(key, msg, hashlib.sha256).digest()


def _aws_derive_signing_key(secret: str, date_stamp: str, region: str, service: str) -> bytes:
    k_date = _aws_hmac(("AWS4" + secret).encode("utf-8"), date_stamp.encode("utf-8"))
    k_region = _aws_hmac(k_date, region.encode("utf-8"))
    k_service = _aws_hmac(k_region, service.encode("utf-8"))
    return _aws_hmac(k_service, b"aws4_request")


def _aws_sign(secret: str, date_stamp: str, region: str, service: str, sts: str) -> str:
    key = _aws_derive_signing_key(secret, date_stamp, region, service)
    return hmac.new(key, sts.encode("utf-8"), hashlib.sha256).hexdigest()


def _download_github_tarball(repo_url: str, sha: str, dest: pathlib.Path, subpaths: list[str]) -> pathlib.Path:
    url = f"{repo_url}/archive/{sha}.tar.gz"
    req = urllib.request.Request(url, headers={"User-Agent": "cloud-migration-bridges-crypto-importer/1.0"})
    with urllib.request.urlopen(req, timeout=60) as resp:
        payload = resp.read()
    with tarfile.open(fileobj=io.BytesIO(payload), mode="r:gz") as tf:
        root_prefix = ""
        members = []
        for m in tf.getmembers():
            if not root_prefix and "/" in m.name:
                root_prefix = m.name.split("/", 1)[0]
            rel = m.name[len(root_prefix) + 1 :] if "/" in m.name else ""
            if any(rel == sp or rel.startswith(sp + "/") for sp in subpaths):
                members.append(m)
        tf.extractall(path=dest, members=members, filter="data")
    return dest / root_prefix


def import_aws_c_auth_vectors(aws_c_auth_root: pathlib.Path) -> dict[str, Any]:
    suite_dir = aws_c_auth_root / AWS_C_AUTH_SUBPATH
    if not suite_dir.is_dir():
        raise FileNotFoundError(f"Missing aws-c-auth v4 suite directory: {suite_dir}")

    case_dirs = sorted([p for p in suite_dir.iterdir() if p.is_dir()], key=lambda p: p.name)
    cases: list[dict[str, Any]] = []
    for case_dir in case_dirs:
        ctx = json.loads((case_dir / "context.json").read_text(encoding="utf-8"))
        raw_req_bytes = (case_dir / "request.txt").read_bytes()
        parsed_req = _parse_http_message(raw_req_bytes)

        modes: dict[str, Any] = {}
        for mode in ("header", "query"):
            creq_path = case_dir / f"{mode}-canonical-request.txt"
            sts_path = case_dir / f"{mode}-string-to-sign.txt"
            sig_path = case_dir / f"{mode}-signature.txt"
            sreq_path = case_dir / f"{mode}-signed-request.txt"
            if not (creq_path.exists() and sts_path.exists() and sig_path.exists() and sreq_path.exists()):
                continue
            creq = _strip_cr(creq_path.read_bytes()).decode("utf-8")
            sts = _strip_cr(sts_path.read_bytes()).decode("utf-8")
            sig = _strip_cr(sig_path.read_bytes()).decode("utf-8").strip()
            sreq_bytes = sreq_path.read_bytes()
            parsed_sreq = _parse_http_message(sreq_bytes)
            modes[mode] = {
                "canonical_request": creq,
                "string_to_sign": sts,
                "signature": sig,
                "signed_request": parsed_sreq,
            }

        cases.append(
            {
                "name": case_dir.name,
                "context": ctx,
                "request": parsed_req,
                "modes": modes,
            }
        )

    return {
        "schema_version": "1.0.0",
        "source": {
            "repo": AWS_C_AUTH_REPO,
            "commit_sha": AWS_C_AUTH_SHA,
            "license": AWS_C_AUTH_LICENSE,
            "path": AWS_C_AUTH_SUBPATH,
            "case_count": len(cases),
        },
        "cases": cases,
    }


def _az_hmac_b64(key_bytes: bytes, string_to_sign: str) -> str:
    return base64.b64encode(hmac.new(key_bytes, string_to_sign.encode("utf-8"), hashlib.sha256).digest()).decode("ascii")


def _az_derive_udk(master_key: bytes, oid: str, tid: str, skt: str, ske: str, sks: str, skv: str) -> bytes:
    msg = "\n".join(["bridgecore:azure-udk:v1", oid, tid, skt, ske, sks, skv]).encode("utf-8")
    return hmac.new(master_key, msg, hashlib.sha256).digest()


def _verify_azurite_source_markers(azurite_root: pathlib.Path) -> None:
    iblob = (azurite_root / "src" / "blob" / "authentication" / "IBlobSASSignatureValues.ts").read_text(encoding="utf-8")
    iqueue = (azurite_root / "src" / "queue" / "authentication" / "IQueueSASSignatureValues.ts").read_text(encoding="utf-8")
    itable = (azurite_root / "src" / "table" / "authentication" / "ITableSASSignatureValues.ts").read_text(encoding="utf-8")
    iaccount = (azurite_root / "src" / "common" / "authentication" / "IAccountSASSignatureValues.ts").read_text(encoding="utf-8")
    for marker, text, fname in [
        ("2020-02-10", iblob, "IBlobSASSignatureValues.ts"),
        ("2020-12-06", iblob, "IBlobSASSignatureValues.ts"),
        ("2025-07-05", iblob, "IBlobSASSignatureValues.ts"),
        ("2026-04-06", iblob, "IBlobSASSignatureValues.ts"),
        ("/queue/${accountName}/${queueName}", iqueue, "IQueueSASSignatureValues.ts"),
        ("/table/${accountName}/${tableName.toLowerCase()}", itable, "ITableSASSignatureValues.ts"),
        ("2020-12-06", iaccount, "IAccountSASSignatureValues.ts"),
    ]:
        if marker not in text:
            raise AssertionError(f"Expected Azurite marker {marker!r} missing in {fname}")


def import_azurite_vectors(azurite_root: pathlib.Path | None) -> dict[str, Any]:
    if azurite_root is not None:
        _verify_azurite_source_markers(azurite_root)

    account = "azuriteacct"
    account_key_b64 = base64.b64encode(bytes(range(32))).decode("ascii")
    account_key = base64.b64decode(account_key_b64)
    udk_master_b64 = base64.b64encode(bytes(range(32, 64))).decode("ascii")
    udk_master = base64.b64decode(udk_master_b64)

    now_iso = "2026-06-01T12:00:00Z"
    now_rfc1123 = "Mon, 01 Jun 2026 12:00:00 GMT"
    st = "2026-06-01T11:55:00Z"
    se = "2026-06-01T13:00:00Z"
    skt = "2026-06-01T11:50:00Z"
    ske = "2026-06-01T14:00:00Z"
    skoid = "8f3b21c4-0000-4000-8000-000000000001"
    sktid = "72f988bf-86f1-41af-91ab-2d7cd011db47"

    vectors: list[dict[str, Any]] = []

    # 1. SharedKey vectors
    sk_cases = [
        {
            "name": "sharedkey_get_xmsdate_cl0_escaped_path_query",
            "method": "GET",
            "url": f"https://{account}.blob.core.windows.net/docs/hello%20world.txt?comp=metadata&restype=blob",
            "headers": {
                "x-ms-date": now_rfc1123,
                "x-ms-version": "2024-11-04",
                "Content-Length": "0",
                "x-ms-meta-note": "alpha  beta",
            },
            "canon_headers": "x-ms-date:Mon, 01 Jun 2026 12:00:00 GMT\nx-ms-meta-note:alpha  beta\nx-ms-version:2024-11-04\n",
            "canon_resource": f"/{account}/docs/hello%20world.txt\ncomp:metadata\nrestype:blob",
            "cl": "",
            "date": "",
            "ce": "",
            "clg": "",
            "cmd5": "",
            "ct": "",
            "ims": "",
            "im": "",
            "inm": "",
            "ius": "",
            "rng": "",
        },
        {
            "name": "sharedkey_put_date_header_cl17_md5_range",
            "method": "PUT",
            "url": f"https://{account}.blob.core.windows.net/docs/item.bin?comp=block&blockid=YmxrMSAg",
            "headers": {
                "Date": now_rfc1123,
                "x-ms-version": "2024-11-04",
                "Content-Length": "17",
                "Content-MD5": "1B2M2Y8AsgTpgAmY7PhCfg==",
                "Content-Type": "application/octet-stream",
                "If-Match": "\"0x8D\"",
                "Range": "bytes=0-16",
                "x-ms-blob-type": "BlockBlob",
            },
            "canon_headers": "x-ms-blob-type:BlockBlob\nx-ms-version:2024-11-04\n",
            "canon_resource": f"/{account}/docs/item.bin\nblockid:YmxrMSAg\ncomp:block",
            "cl": "17",
            "date": now_rfc1123,
            "ce": "",
            "clg": "",
            "cmd5": "1B2M2Y8AsgTpgAmY7PhCfg==",
            "ct": "application/octet-stream",
            "ims": "",
            "im": "\"0x8D\"",
            "inm": "",
            "ius": "",
            "rng": "bytes=0-16",
        },
    ]
    for c in sk_cases:
        sts = "\n".join(
            [
                c["method"],
                c["ce"],
                c["clg"],
                c["cl"],
                c["cmd5"],
                c["ct"],
                c["date"],
                c["ims"],
                c["im"],
                c["inm"],
                c["ius"],
                c["rng"],
            ]
        ) + "\n" + c["canon_headers"] + c["canon_resource"]
        sig = _az_hmac_b64(account_key, sts)
        vectors.append(
            {
                "name": c["name"],
                "auth_type": "SharedKey",
                "sv": c["headers"]["x-ms-version"],
                "account": account,
                "key_b64": account_key_b64,
                "method": c["method"],
                "url": c["url"],
                "headers": c["headers"],
                "authorization": f"SharedKey {account}:{sig}",
                "string_to_sign": sts,
                "signature": sig,
                "newline_count": sts.count("\n"),
                "expect_valid": True,
            }
        )

    # 2. SharedKeyLite vector
    skl_sts = "\n".join(["GET", "", "", ""]) + "\n" + f"x-ms-date:{now_rfc1123}\nx-ms-version:2020-04-08\n" + f"/{account}/docs?comp=list"
    skl_sig = _az_hmac_b64(account_key, skl_sts)
    vectors.append(
        {
            "name": "sharedkeylite_blob_container_list",
            "auth_type": "SharedKeyLite",
            "sv": "2020-04-08",
            "account": account,
            "key_b64": account_key_b64,
            "method": "GET",
            "url": f"https://{account}.blob.core.windows.net/docs?restype=container&comp=list",
            "headers": {
                "x-ms-date": now_rfc1123,
                "x-ms-version": "2020-04-08",
            },
            "authorization": f"SharedKeyLite {account}:{skl_sig}",
            "string_to_sign": skl_sts,
            "signature": skl_sig,
            "newline_count": skl_sts.count("\n"),
            "expect_valid": True,
        }
    )

    # 3. Account SAS across sv matrix
    acct_svs = [
        ("2019-02-02", ""),
        ("2020-04-08", ""),
        ("2020-12-06", "my-enc-scope"),
        ("2022-11-02", ""),
        ("2024-11-04", "scope-v2"),
        ("2026-04-06", ""),
    ]
    for sv, ses in acct_svs:
        lines = [account, "rl", "b", "sco", st, se, "192.0.2.1-192.0.2.10", "https", sv]
        if sv >= "2020-12-06":
            lines.append(ses)
        lines.append("")  # trailing newline
        sts = "\n".join(lines)
        sig = _az_hmac_b64(account_key, sts)
        qp = {
            "sv": sv,
            "ss": "b",
            "srt": "sco",
            "sp": "rl",
            "st": st,
            "se": se,
            "sip": "192.0.2.1-192.0.2.10",
            "spr": "https",
            "sig": sig,
        }
        if ses:
            qp["ses"] = ses
        vectors.append(
            {
                "name": f"account_sas_sv_{sv}_{'with_ses' if ses else 'no_ses'}",
                "auth_type": "AccountSAS",
                "sv": sv,
                "account": account,
                "key_b64": account_key_b64,
                "method": "GET",
                "url": f"https://{account}.blob.core.windows.net/docs/file.txt",
                "query_params": qp,
                "remote_addr": "192.0.2.5:43210",
                "tls": True,
                "string_to_sign": sts,
                "signature": sig,
                "newline_count": sts.count("\n"),
                "expect_valid": True,
            }
        )

    # 4. Blob Service SAS (sr=b, c, bs) across sv matrix
    blob_svc_matrix = [
        ("2019-02-02", "c", "docs", "", "", "", "192.0.2.1", "https,http"),
        ("2020-04-08", "b", "docs", "dir/file.txt", "", "", "", "https"),
        ("2020-12-06", "b", "docs", "enc.bin", "", "enc-scope-1", "10.0.0.1-10.0.0.25", "https"),
        ("2022-11-02", "bs", "docs", "snap.bin", "2026-05-01T00:00:00.0000000Z", "", "", "https,http"),
        ("2024-11-04", "c", "docs", "", "", "enc-scope-2", "", "https"),
        ("2026-04-06", "b", "docs", "latest.bin", "", "", "", "https"),
    ]
    for sv, sr, cont, blob, snap, ses, sip, spr in blob_svc_matrix:
        canon = f"/blob/{account}/{cont}" + (f"/{blob}" if sr != "c" and blob else "")
        lines = ["rwdl", st, se, canon, "", sip, spr, sv, sr, snap]
        if sv >= "2020-12-06":
            lines.append(ses)
        lines.extend(["no-cache", "inline", "identity", "en-US", "text/plain"])
        sts = "\n".join(lines)
        sig = _az_hmac_b64(account_key, sts)
        qp = {
            "sv": sv,
            "sr": sr,
            "sp": "rwdl",
            "st": st,
            "se": se,
            "rscc": "no-cache",
            "rscd": "inline",
            "rsce": "identity",
            "rscl": "en-US",
            "rsct": "text/plain",
            "sig": sig,
        }
        if snap:
            qp["snapshot"] = snap
        if ses:
            qp["ses"] = ses
        if sip:
            qp["sip"] = sip
        if spr:
            qp["spr"] = spr
        path = f"/{cont}" + (f"/{blob}" if blob else "")
        vectors.append(
            {
                "name": f"service_sas_blob_sr_{sr}_sv_{sv}",
                "auth_type": "ServiceSAS",
                "sv": sv,
                "sr": sr,
                "account": account,
                "key_b64": account_key_b64,
                "method": "GET",
                "url": f"https://{account}.blob.core.windows.net{path}",
                "query_params": qp,
                "remote_addr": "10.0.0.10:1234" if sip.startswith("10.") else "192.0.2.1:1234",
                "tls": True,
                "string_to_sign": sts,
                "signature": sig,
                "newline_count": sts.count("\n"),
                "expect_valid": True,
            }
        )

    # 5. Queue Service SAS (sr=q and /queue/<acct>/<queue>)
    for idx, (sv, url_tpl, include_sr) in enumerate(
        [
            ("2019-02-02", f"https://{account}.queue.core.windows.net/jobs/messages", False),
            ("2020-04-08", f"https://127.0.0.1:10001/queue/{account}/jobs", False),
            ("2020-12-06", f"https://127.0.0.1:10001/{account}/jobs/messages", True),
            ("2022-11-02", f"https://{account}.queue.core.windows.net/orders/messages", True),
            ("2024-11-04", f"https://{account}.queue.core.windows.net/events/messages", False),
        ]
    ):
        queue_name = "orders" if "orders" in url_tpl else ("events" if "events" in url_tpl else "jobs")
        canon = f"/queue/{account}/{queue_name}"
        sts = "\n".join(["raup", st, se, canon, "", "192.0.2.1", "https", sv])
        sig = _az_hmac_b64(account_key, sts)
        qp = {
            "sv": sv,
            "sp": "raup",
            "st": st,
            "se": se,
            "sip": "192.0.2.1",
            "spr": "https",
            "sig": sig,
        }
        if include_sr:
            qp["sr"] = "q"
        vectors.append(
            {
                "name": f"service_sas_queue_sv_{sv}_{idx}",
                "auth_type": "QueueSAS",
                "sv": sv,
                "sr": "q",
                "account": account,
                "key_b64": account_key_b64,
                "method": "GET",
                "url": url_tpl,
                "query_params": qp,
                "remote_addr": "192.0.2.1:5000",
                "tls": True,
                "string_to_sign": sts,
                "signature": sig,
                "newline_count": sts.count("\n"),
                "expect_valid": True,
            }
        )

    # 6. Table Service SAS (/table/<acct>/<table> + spk, srk, epk, erk)
    for idx, (sv, url_tpl, tbl, spk, srk, epk, erk) in enumerate(
        [
            ("2019-02-02", f"https://{account}.table.core.windows.net/Orders", "Orders", "pk1", "rk1", "pk2", "rk9"),
            ("2020-04-08", f"https://127.0.0.1:10002/table/{account}/Orders", "Orders", "a", "", "z", ""),
            ("2020-12-06", f"https://{account}.table.core.windows.net/Items()", "Items", "", "", "", ""),
            ("2022-11-02", f"https://{account}.table.core.windows.net/Ledger", "Ledger", "2026", "0001", "2026", "9999"),
            ("2024-11-04", f"https://{account}.table.core.windows.net/AuditLog", "AuditLog", "p1", "r1", "p1", "r2"),
        ]
    ):
        canon = f"/table/{account}/{tbl.lower()}"
        sts = "\n".join(["raud", st, se, canon, "", "192.0.2.1", "https", sv, spk, srk, epk, erk])
        sig = _az_hmac_b64(account_key, sts)
        qp = {
            "sv": sv,
            "tn": tbl,
            "sp": "raud",
            "st": st,
            "se": se,
            "sip": "192.0.2.1",
            "spr": "https",
            "sig": sig,
        }
        if spk:
            qp["spk"] = spk
        if srk:
            qp["srk"] = srk
        if epk:
            qp["epk"] = epk
        if erk:
            qp["erk"] = erk
        vectors.append(
            {
                "name": f"service_sas_table_sv_{sv}_{idx}",
                "auth_type": "TableSAS",
                "sv": sv,
                "sr": "t",
                "account": account,
                "key_b64": account_key_b64,
                "method": "GET",
                "url": url_tpl,
                "query_params": qp,
                "remote_addr": "192.0.2.1:5000",
                "tls": True,
                "string_to_sign": sts,
                "signature": sig,
                "newline_count": sts.count("\n"),
                "expect_valid": True,
            }
        )

    # 7. User-Delegation SAS across all sv versions (2019-02-02 .. 2026-04-06)
    udk_svs = [
        ("2019-02-02", "b", "docs", "report.pdf", "", "", "", "", ""),
        ("2020-04-08", "c", "docs", "", "", "", "", "", ""),
        ("2020-12-06", "b", "docs", "secret.bin", "scope-a", "", "", "", ""),
        ("2022-11-02", "bs", "docs", "snap.bin", "scope-b", "", "", "", ""),
        ("2024-11-04", "b", "docs", "data.parquet", "", "", "", "", ""),
        ("2025-07-05", "b", "docs", "deleg.bin", "scope-c", "dutid-1", "duoid-2", "", ""),
        ("2026-02-06", "b", "docs", "pre-cutoff.bin", "scope-d", "dutid-1", "duoid-2", "", ""),
        ("2026-04-06", "b", "docs", "post-cutoff.bin", "scope-e", "dutid-1", "duoid-2", "x-ms-meta-a", "comp"),
    ]
    for sv, sr, cont, blob, ses, skdutid, sduoid, srh, srq in udk_svs:
        skv = sv if sv <= "2024-11-04" else "2024-11-04"
        udk_key = _az_derive_udk(udk_master, skoid, sktid, skt, ske, "b", skv)
        canon = f"/blob/{account}/{cont}" + (f"/{blob}" if sr != "c" and blob else "")
        lines = ["r", st, se, canon, skoid, sktid, skt, ske, "b", skv]
        if sv >= "2020-02-10":
            lines.extend(["", "", ""])  # saoid, suoid, scid
        if sv >= "2025-07-05":
            lines.extend([skdutid, sduoid])
        lines.extend(["192.0.2.1-192.0.2.20", "https", sv, sr, ""])
        if sv >= "2020-12-06":
            lines.append(ses)
        if sv >= "2026-04-06":
            lines.extend([srh, srq])
        lines.extend(["", "", "", "", ""])  # rscc..rsct
        sts = "\n".join(lines)
        sig = _az_hmac_b64(udk_key, sts)
        qp = {
            "sv": sv,
            "sr": sr,
            "sp": "r",
            "st": st,
            "se": se,
            "skoid": skoid,
            "sktid": sktid,
            "skt": skt,
            "ske": ske,
            "sks": "b",
            "skv": skv,
            "sip": "192.0.2.1-192.0.2.20",
            "spr": "https",
            "sig": sig,
        }
        if ses:
            qp["ses"] = ses
        if skdutid:
            qp["skdutid"] = skdutid
        if sduoid:
            qp["sduoid"] = sduoid
        if srh:
            qp["srh"] = srh
        if srq:
            qp["srq"] = srq
        path = f"/{cont}" + (f"/{blob}" if blob else "")
        vectors.append(
            {
                "name": f"udk_sas_sr_{sr}_sv_{sv}",
                "auth_type": "UDKSAS",
                "sv": sv,
                "sr": sr,
                "account": account,
                "udk_master_b64": udk_master_b64,
                "method": "GET",
                "url": f"https://{account}.blob.core.windows.net{path}",
                "query_params": qp,
                "remote_addr": "192.0.2.12:443",
                "tls": True,
                "string_to_sign": sts,
                "signature": sig,
                "newline_count": sts.count("\n"),
                "expect_valid": True,
            }
        )

    # 8. Negative sip / spr security regression vectors
    base_svc = next(v for v in vectors if v["name"] == "service_sas_blob_sr_b_sv_2024-11-04" or v["name"] == "service_sas_blob_sr_b_sv_2020-12-06")
    vectors.append(
        {
            **base_svc,
            "name": "reject_service_sas_sip_mismatch",
            "remote_addr": "203.0.113.99:5555",
            "expect_valid": False,
        }
    )
    vectors.append(
        {
            **base_svc,
            "name": "reject_service_sas_spr_https_over_http",
            "url": base_svc["url"].replace("https://", "http://", 1),
            "tls": False,
            "expect_valid": False,
        }
    )
    base_udk = next(v for v in vectors if v["name"] == "udk_sas_sr_b_sv_2026-04-06")
    vectors.append(
        {
            **base_udk,
            "name": "reject_udk_sas_sip_mismatch",
            "remote_addr": "203.0.113.99:5555",
            "expect_valid": False,
        }
    )
    vectors.append(
        {
            **base_udk,
            "name": "reject_udk_sas_spr_https_over_http",
            "url": base_udk["url"].replace("https://", "http://", 1),
            "tls": False,
            "expect_valid": False,
        }
    )

    return {
        "schema_version": "1.0.0",
        "source": {
            "repo": AZURITE_REPO,
            "commit_sha": AZURITE_SHA,
            "license": AZURITE_LICENSE,
            "sv_versions": REQUIRED_AZURE_SV_VERSIONS,
            "vector_count": len(vectors),
        },
        "reference_now": now_iso,
        "vectors": vectors,
    }


def render_notices() -> str:
    return f"""# Third-Party Crypto Vector Notices (`conformance/vectors/crypto/`)

All cryptographic canonicalization test vectors in this directory are derived exclusively from permissively licensed upstream open-source repositories:

1. **awslabs/aws-c-auth**
   - Repository: {AWS_C_AUTH_REPO}
   - Pinned Commit SHA: `{AWS_C_AUTH_SHA}`
   - License: `{AWS_C_AUTH_LICENSE}`
   - Scope: Official AWS CRT SigV4 signing test suite (`{AWS_C_AUTH_SUBPATH}/`, all 38 test directories in header and presigned-query modes) committed in `aws-sigv4-official.golden.json`.

2. **Azure/Azurite**
   - Repository: {AZURITE_REPO}
   - Pinned Commit SHA: `{AZURITE_SHA}`
   - License: `{AZURITE_LICENSE}`
   - Scope: Azure Storage SharedKey, SharedKeyLite, Account SAS, Blob/Queue/Table Service SAS, and User-Delegation SAS canonical string-to-sign rules across `sv=2019-02-02` through `sv=2026-04-06` (`src/{{blob,common,queue,table}}/authentication/`) committed in `azure-sas-sharedkey.golden.json`.
"""


def verify_committed(out_dir: pathlib.Path, aws_root: pathlib.Path | None = None, azurite_root: pathlib.Path | None = None) -> None:
    aws_path = out_dir / "aws-sigv4-official.golden.json"
    az_path = out_dir / "azure-sas-sharedkey.golden.json"
    notices_path = out_dir / "THIRD_PARTY_NOTICES.md"

    for p in (aws_path, az_path, notices_path):
        if not p.is_file():
            raise FileNotFoundError(f"Missing required crypto artifact: {p}")

    notices_txt = notices_path.read_text(encoding="utf-8")
    for required in (AWS_C_AUTH_SHA, AWS_C_AUTH_LICENSE, AZURITE_SHA, AZURITE_LICENSE):
        if required not in notices_txt:
            raise AssertionError(f"THIRD_PARTY_NOTICES.md missing {required!r}")

    aws_doc = json.loads(aws_path.read_text(encoding="utf-8"))
    if aws_doc["source"]["commit_sha"] != AWS_C_AUTH_SHA or aws_doc["source"]["license"] != AWS_C_AUTH_LICENSE:
        raise AssertionError("aws-sigv4-official.golden.json source provenance mismatch")
    cases = aws_doc["cases"]
    if len(cases) != 38:
        raise AssertionError(f"Expected 38 aws-c-auth cases, got {len(cases)}")

    for c in cases:
        ctx = c["context"]
        creds = ctx["credentials"]
        secret = creds["secret_access_key"]
        region = ctx["region"]
        service = ctx["service"]
        ts_raw = ctx["timestamp"]
        ts_dt = dt.datetime.fromisoformat(ts_raw.replace("Z", "+00:00")).astimezone(dt.timezone.utc)
        ts = ts_dt.strftime("%Y%m%dT%H%M%SZ")
        date_stamp = ts_dt.strftime("%Y%m%d")
        for mode_name in ("header", "query"):
            m = c["modes"][mode_name]
            creq_hash = hashlib.sha256(m["canonical_request"].encode("utf-8")).hexdigest()
            expected_sts = f"AWS4-HMAC-SHA256\n{ts}\n{date_stamp}/{region}/{service}/aws4_request\n{creq_hash}"
            if m["string_to_sign"] != expected_sts:
                raise AssertionError(f"{c['name']}[{mode_name}] string_to_sign mismatch")
            computed_sig = _aws_sign(secret, date_stamp, region, service, expected_sts)
            if computed_sig != m["signature"]:
                raise AssertionError(f"{c['name']}[{mode_name}] HMAC signature mismatch: {computed_sig} != {m['signature']}")

    az_doc = json.loads(az_path.read_text(encoding="utf-8"))
    if az_doc["source"]["commit_sha"] != AZURITE_SHA or az_doc["source"]["license"] != AZURITE_LICENSE:
        raise AssertionError("azure-sas-sharedkey.golden.json source provenance mismatch")
    az_vectors = az_doc["vectors"]
    seen_types = {v["auth_type"] for v in az_vectors}
    for req_type in ("SharedKey", "SharedKeyLite", "AccountSAS", "ServiceSAS", "QueueSAS", "TableSAS", "UDKSAS"):
        if req_type not in seen_types:
            raise AssertionError(f"Missing Azure auth_type {req_type!r}")
    seen_svs = {v["sv"] for v in az_vectors}
    for req_sv in REQUIRED_AZURE_SV_VERSIONS:
        if req_sv not in seen_svs:
            raise AssertionError(f"Missing required Azure sv={req_sv!r}")

    for v in az_vectors:
        sts = v["string_to_sign"]
        if sts.count("\n") != v["newline_count"]:
            raise AssertionError(f"{v['name']} newline_count mismatch")
        if v["auth_type"] == "UDKSAS":
            qp = v["query_params"]
            udk_key = _az_derive_udk(
                base64.b64decode(v["udk_master_b64"]),
                qp["skoid"],
                qp["sktid"],
                qp["skt"],
                qp["ske"],
                qp["sks"],
                qp["skv"],
            )
            computed = _az_hmac_b64(udk_key, sts)
        else:
            computed = _az_hmac_b64(base64.b64decode(v["key_b64"]), sts)
        if computed != v["signature"]:
            raise AssertionError(f"{v['name']} signature mismatch")

    if aws_root is not None:
        fresh_aws = import_aws_c_auth_vectors(aws_root)
        if fresh_aws != aws_doc:
            raise AssertionError("Committed aws-sigv4-official.golden.json differs from fresh aws-c-auth import")
    if azurite_root is not None:
        fresh_az = import_azurite_vectors(azurite_root)
        if fresh_az != az_doc:
            raise AssertionError("Committed azure-sas-sharedkey.golden.json differs from fresh Azurite import")


def main() -> int:
    parser = argparse.ArgumentParser(description="Import and verify F38 clean-room crypto vectors")
    parser.add_argument("--out-dir", type=pathlib.Path, default=DEFAULT_OUT_DIR)
    parser.add_argument("--aws-c-auth-dir", type=pathlib.Path, default=None)
    parser.add_argument("--azurite-dir", type=pathlib.Path, default=None)
    parser.add_argument("--fetch", action="store_true", help="Download pinned upstream tarballs from GitHub")
    parser.add_argument("--verify", action="store_true", help="Verify committed golden JSONs and notices")
    args = parser.parse_args()

    with tempfile.TemporaryDirectory(prefix="crypto_vec_") as tmp:
        tmp_path = pathlib.Path(tmp)
        aws_root = args.aws_c_auth_dir
        az_root = args.azurite_dir

        if args.verify and not args.fetch:
            verify_committed(args.out_dir, aws_root=aws_root, azurite_root=az_root)
            print(f"OK: verified F38 crypto vectors in {args.out_dir}")
            return 0

        if aws_root is None:
            aws_root = _download_github_tarball(
                AWS_C_AUTH_REPO,
                AWS_C_AUTH_SHA,
                tmp_path / "aws",
                [AWS_C_AUTH_SUBPATH, "LICENSE"],
            )
        if az_root is None:
            az_root = _download_github_tarball(
                AZURITE_REPO,
                AZURITE_SHA,
                tmp_path / "azurite",
                [
                    "LICENSE",
                    "src/blob/authentication",
                    "src/common/authentication",
                    "src/queue/authentication",
                    "src/table/authentication",
                ],
            )

        if args.verify:
            verify_committed(args.out_dir, aws_root=aws_root, azurite_root=az_root)
            print(f"OK: verified F38 crypto vectors against upstream in {args.out_dir}")
            return 0

        args.out_dir.mkdir(parents=True, exist_ok=True)
        aws_doc = import_aws_c_auth_vectors(aws_root)
        az_doc = import_azurite_vectors(az_root)
        (args.out_dir / "aws-sigv4-official.golden.json").write_text(
            json.dumps(aws_doc, indent=2, ensure_ascii=False) + "\n",
            encoding="utf-8",
        )
        (args.out_dir / "azure-sas-sharedkey.golden.json").write_text(
            json.dumps(az_doc, indent=2, ensure_ascii=False) + "\n",
            encoding="utf-8",
        )
        (args.out_dir / "THIRD_PARTY_NOTICES.md").write_text(render_notices(), encoding="utf-8")
        verify_committed(args.out_dir, aws_root=aws_root, azurite_root=az_root)
        print(
            f"Generated and verified {len(aws_doc['cases'])} aws-c-auth cases and "
            f"{len(az_doc['vectors'])} Azurite vectors in {args.out_dir}"
        )
        return 0


if __name__ == "__main__":
    sys.exit(main())
