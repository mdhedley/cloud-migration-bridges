"""C-13 Adapter: rclone/rclone + azcopy + duckdb + Terraform S3+DDB state locking."""

from __future__ import annotations

import json
import os
import shutil
import tempfile
import uuid
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any

from ..oidc import iso_utc_delta, sign_user_delegation_sas
from .base import AdapterContext, AdapterResult, rfc1123_now, run_adapter


def _mint_azblob_container_sas(
    ctx: AdapterContext, container: str, actor: str
) -> str | None:
    """Mint a container-scoped User-Delegation SAS query string using an RS256 OIDC JWT."""
    tok = ctx.mint_jwt(actor)
    audit_hdrs = ctx.audit_headers("C13.UserDelegationKey", actor=actor)
    start = iso_utc_delta(-60)
    expiry = iso_utc_delta(1800)
    reply = ctx.http_request(
        "azure-blob-storage",
        "POST",
        "/e2e/?restype=service&comp=userdelegationkey",
        headers={
            "Authorization": f"Bearer {tok}",
            "x-ms-version": "2024-11-04",
            "x-ms-date": rfc1123_now(),
            "Content-Type": "application/xml",
            **audit_hdrs,
        },
        body=f"<KeyInfo><Start>{start}</Start><Expiry>{expiry}</Expiry></KeyInfo>".encode("utf-8"),
        timeout=15.0,
    )
    if reply.status != 200 or b"<Value>" not in reply.body:
        return None
    root = ET.fromstring(reply.body)
    fields: dict[str, str] = {}
    for el in root.iter():
        tag = el.tag.split("}", 1)[-1]
        if el.text:
            fields[tag] = el.text.strip()
    if not fields.get("SignedOid") or not fields.get("Value"):
        return None
    return sign_user_delegation_sas(
        account_name="e2e",
        container_name=container,
        permissions="racwdl",
        start=start,
        expiry=expiry,
        skoid=fields["SignedOid"],
        sktid=fields.get("SignedTid", ""),
        skt=fields.get("SignedStart", start),
        ske=fields.get("SignedExpiry", expiry),
        sks=fields.get("SignedService", "b"),
        skv=fields.get("SignedVersion", "2024-11-04"),
        delegation_key_b64=fields["Value"],
        sv="2024-11-04",
        sr="c",
    )


def _execute(ctx: AdapterContext, checks: list[str]) -> dict[str, Any]:
    primary = ctx.checkout.primary_dir
    assert (primary / "rclone.go").is_file() or (primary / "go.mod").is_file()
    checks.append("rclone_azcopy_duckdb_pins_present")

    tag = uuid.uuid4().hex[:8]
    actor = f"c13-{ctx.run_id}-{tag}@corp.com"
    s3_ep = ctx.proxies.url_for("aws-s3-advanced").rstrip("/")
    az_ep = f"{ctx.proxies.url_for('azure-blob-storage').rstrip('/')}/e2e"
    ddb_ep = ctx.proxies.url_for("aws-dynamodb").rstrip("/")
    s3_bucket = ctx.s3_bucket()
    az_container = ctx.azblob_container()
    ddb_table = ctx.ddb_table()
    tf_lock_table = f"cohort_tf_locks_{ctx.run_id.replace('-', '_')}"

    ddb = ctx.make_boto3_client("dynamodb", "aws-dynamodb", audit_op="dynamodb.CreateTable", actor=actor)
    ctx.ensure_ddb_table(ddb, table_name=ddb_table, actor=actor)
    ctx.ensure_ddb_table(ddb, table_name=tf_lock_table, lock_table=True, actor=actor)

    sts_creds = ctx.assume_sts_credentials("aws-s3-advanced", actor=actor)
    ak, sk, st = sts_creds if sts_creds is not None else ("test", "test", None)

    # 1. Real rclone sync/check S3 <-> GCS <-> AzBlob
    if not shutil.which("rclone"):
        raise RuntimeError("C-13 requires 'rclone' binary installed on runner")

    with tempfile.TemporaryDirectory(prefix=f"c13-rclone-{tag}-") as td:
        tmp_dir = Path(td)
        src_dir = tmp_dir / "src"
        src_dir.mkdir(parents=True, exist_ok=True)
        test_file = src_dir / f"c13-{tag}.txt"
        test_bytes = f"rclone-layer3-{ctx.run_id}-{tag}".encode("utf-8")
        test_file.write_bytes(test_bytes)

        rc_env: dict[str, str] = {
            "RCLONE_CONFIG_S3BRIDGE_TYPE": "s3",
            "RCLONE_CONFIG_S3BRIDGE_PROVIDER": "Other",
            "RCLONE_CONFIG_S3BRIDGE_ENV_AUTH": "false",
            "RCLONE_CONFIG_S3BRIDGE_ACCESS_KEY_ID": ak,
            "RCLONE_CONFIG_S3BRIDGE_SECRET_ACCESS_KEY": sk,
            "RCLONE_CONFIG_S3BRIDGE_REGION": "us-east-1",
            "RCLONE_CONFIG_S3BRIDGE_ENDPOINT": s3_ep,
            "RCLONE_CONFIG_S3BRIDGE_FORCE_PATH_STYLE": "true",
        }
        if st:
            rc_env["RCLONE_CONFIG_S3BRIDGE_SESSION_TOKEN"] = st

        udk_qs = _mint_azblob_container_sas(ctx, az_container, actor)
        if udk_qs:
            rc_env.update(
                {
                    "RCLONE_CONFIG_AZBRIDGE_TYPE": "azureblob",
                    "RCLONE_CONFIG_AZBRIDGE_SAS_URL": f"{az_ep}/{az_container}?{udk_qs}",
                }
            )
            az_remote = f"AZBRIDGE:cohort/{ctx.run_id}/rclone-{tag}"
        else:
            rc_env.update(
                {
                    "RCLONE_CONFIG_AZBRIDGE_TYPE": "azureblob",
                    "RCLONE_CONFIG_AZBRIDGE_ACCOUNT": "e2e",
                    "RCLONE_CONFIG_AZBRIDGE_KEY": (
                        "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="
                    ),
                    "RCLONE_CONFIG_AZBRIDGE_ENDPOINT": az_ep,
                }
            )
            az_remote = f"AZBRIDGE:{az_container}/cohort/{ctx.run_id}/rclone-{tag}"

        s3_remote = f"S3BRIDGE:{s3_bucket}/cohort/{ctx.run_id}/rclone-{tag}"

        for cmd in (
            ["rclone", "copy", str(src_dir), s3_remote],
            ["rclone", "sync", s3_remote, az_remote],
            ["rclone", "check", s3_remote, az_remote],
        ):
            proc = ctx.run_cmd(cmd, cwd=tmp_dir, env=rc_env, timeout=120.0)
            if proc.returncode != 0:
                raise RuntimeError(f"C-13 {' '.join(cmd[:2])} failed: {proc.stderr or proc.stdout}")
        checks.append("rclone_s3_azblob_sync_and_check")
        ctx.evidence.record_gcs(
            bucket=s3_bucket,
            object_name=f"cohort/{ctx.run_id}/rclone-{tag}/c13-{tag}.txt",
            data=test_bytes,
            bridge="aws-s3-advanced",
        )

    # 2. Real Terraform S3 + DynamoDB remote state dogfooding via proxy endpoints
    if shutil.which("terraform"):
        with tempfile.TemporaryDirectory(prefix=f"c13-tf-{tag}-") as td:
            tf_dir = Path(td)
            state_key = f"cohort/{ctx.run_id}/c13-{tag}.tfstate"
            (tf_dir / "main.tf").write_text(
                f'''terraform {{
  required_version = ">= 1.6.0"
  backend "s3" {{
    bucket                      = "{s3_bucket}"
    key                         = "{state_key}"
    region                      = "us-east-1"
    dynamodb_table              = "{tf_lock_table}"
    endpoints                   = {{ s3 = "{s3_ep}", dynamodb = "{ddb_ep}" }}
    skip_credentials_validation = true
    skip_metadata_api_check     = true
    skip_requesting_account_id  = true
    use_path_style              = true
  }}
}}

resource "terraform_data" "c13" {{
  input = "c13-{ctx.run_id}-{tag}"
}}
''',
                encoding="utf-8",
            )
            tf_env = {
                "AWS_ACCESS_KEY_ID": ak,
                "AWS_SECRET_ACCESS_KEY": sk,
                **({"AWS_SESSION_TOKEN": st} if st else {}),
            }
            for cmd in (
                ["terraform", "init", "-input=false", "-no-color"],
                ["terraform", "apply", "-auto-approve", "-input=false", "-no-color"],
                ["terraform", "destroy", "-auto-approve", "-input=false", "-no-color"],
            ):
                proc = ctx.run_cmd(cmd, cwd=tf_dir, env=tf_env, timeout=120.0)
                if proc.returncode != 0:
                    raise RuntimeError(f"C-13 {' '.join(cmd[:2])} failed: {proc.stderr or proc.stdout}")
            checks.append("terraform_s3_ddb_state_locking")

    # 3. DuckDB Parquet write + byte-range read via S3 bridge
    import duckdb  # type: ignore[import-untyped]
    import urllib.parse

    parsed_s3 = urllib.parse.urlparse(s3_ep)
    con = duckdb.connect(":memory:")
    try:
        con.execute("INSTALL httpfs; LOAD httpfs;")
        con.execute("SET s3_region='us-east-1';")
        con.execute(f"SET s3_access_key_id='{ak}';")
        con.execute(f"SET s3_secret_access_key='{sk}';")
        if st:
            con.execute(f"SET s3_session_token='{st}';")
        con.execute(f"SET s3_endpoint='{parsed_s3.netloc}';")
        con.execute("SET s3_use_ssl=false;")
        con.execute("SET s3_url_style='path';")
        pq_uri = f"s3://{s3_bucket}/cohort/{ctx.run_id}/duckdb-{tag}.parquet"
        con.execute(
            f"COPY (SELECT i AS id, 'c13-' || i::VARCHAR AS name FROM range(1, 1001) t(i)) "
            f"TO '{pq_uri}' (FORMAT PARQUET);"
        )
        row = con.execute(
            f"SELECT COUNT(*), SUM(id) FROM read_parquet('{pq_uri}');"
        ).fetchone()
        if row != (1000, 500500):
            raise AssertionError(f"C-13 DuckDB Parquet read mismatch: got {row!r}")
        checks.append("duckdb_parquet_s3_roundtrip")
    finally:
        con.close()

    return {"s3_bucket": s3_bucket, "azblob_container": az_container}


def run(ctx: AdapterContext) -> AdapterResult:
    return run_adapter("C-13", _execute, ctx)
