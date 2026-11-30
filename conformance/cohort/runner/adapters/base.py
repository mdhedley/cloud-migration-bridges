"""Shared adapter primitives, HTTP/SDK helpers, and Gate B/C evidence tracking.

All third-party SDK imports (`boto3`, etc.) are lazy so PR CI hermetic tests
can import every adapter with Python 3.12 stdlib only.
"""

from __future__ import annotations

import base64
import datetime
import hashlib
import http.client
import json
import os
import subprocess
import sys
import time
import urllib.parse
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Sequence

from ..catalog import ClonedCohortCheckout, CohortEntry, verify_subpaths_exist
from ..cli import RunContext, redact_secrets
from ..oidc import OIDC_AUDIENCE_DEFAULT, OIDC_ISSUER_DEFAULT, mint_rs256_jwt
from ..proxy import BridgeProxyPool

sys.dont_write_bytecode = True

STS_CAPABLE_BRIDGES: tuple[str, ...] = (
    "aws-dynamodb",
    "aws-s3-advanced",
    "aws-sqs-sns",
    "aws-kinesis",
    "aws-eventbridge",
    "secrets-config-kms",
    "workflows-stepfunctions",
    "genai-bedrock-aoai",
    "identity-cognito-entra",
    "serverless-runtime-shims",
)


@dataclass
class GateEvidence:
    """Tracks live resources written in Gate A for Stage 3 Gate B & Gate C assertions."""

    firestore_docs: list[dict[str, Any]] = field(default_factory=list)
    spanner_rows: list[dict[str, Any]] = field(default_factory=list)
    bigtable_rows: list[dict[str, Any]] = field(default_factory=list)
    gcs_objects: list[dict[str, Any]] = field(default_factory=list)
    pubsub_messages: list[dict[str, Any]] = field(default_factory=list)
    audit_markers: list[dict[str, Any]] = field(default_factory=list)
    bigtable_gate_b_results: list[dict[str, Any]] = field(default_factory=list)

    def record_firestore(
        self, *, database_id: str, collection: str, doc_id: str, expected_fields: dict[str, Any], bridge: str
    ) -> None:
        self.firestore_docs.append(
            {
                "database_id": database_id,
                "collection": collection,
                "doc_id": doc_id,
                "expected_fields": dict(expected_fields),
                "bridge": bridge,
            }
        )

    def record_spanner(
        self,
        *,
        instance_id: str,
        database_id: str,
        collection: str,
        doc_id: str,
        expected_fields: dict[str, Any],
        bridge: str,
    ) -> None:
        self.spanner_rows.append(
            {
                "instance_id": instance_id,
                "database_id": database_id,
                "collection": collection,
                "doc_id": doc_id,
                "expected_fields": dict(expected_fields),
                "bridge": bridge,
            }
        )

    def record_bigtable(
        self,
        *,
        instance_id: str,
        table_name: str,
        collection: str,
        doc_id: str,
        expected_fields: dict[str, Any],
        bridge: str,
    ) -> None:
        self.bigtable_rows.append(
            {
                "instance_id": instance_id,
                "table_name": table_name,
                "collection": collection,
                "doc_id": doc_id,
                "expected_fields": dict(expected_fields),
                "bridge": bridge,
            }
        )

    def record_gcs(
        self, *, bucket: str, object_name: str, data: bytes, bridge: str
    ) -> None:
        self.gcs_objects.append(
            {
                "bucket": bucket,
                "object_name": object_name,
                "expected_sha256": hashlib.sha256(data).hexdigest(),
                "expected_size": len(data),
                "bridge": bridge,
            }
        )

    def record_pubsub(
        self, *, topic: str, subscription: str, message_id: str, expected_body: str, bridge: str
    ) -> None:
        self.pubsub_messages.append(
            {
                "topic": topic,
                "subscription": subscription,
                "message_id": message_id,
                "expected_body": expected_body,
                "bridge": bridge,
            }
        )

    def record_audit_marker(
        self,
        *,
        cohort_id: str,
        request_reason: str,
        custom_actor: str,
        federated_subject: str = "",
    ) -> None:
        self.audit_markers.append(
            {
                "cohort_id": cohort_id,
                "request_reason": request_reason,
                "custom_actor": custom_actor,
                "federated_subject": federated_subject,
            }
        )


@dataclass
class AdapterResult:
    cohort_id: str
    status: str  # "PASS" | "FAIL"
    duration_seconds: float
    checks: list[str] = field(default_factory=list)
    error: str = ""
    details: dict[str, Any] = field(default_factory=dict)


@dataclass
class HttpReply:
    status: int
    headers: dict[str, str]
    body: bytes

    def text(self) -> str:
        return self.body.decode("utf-8", errors="replace")

    def json(self) -> Any:
        return json.loads(self.body.decode("utf-8"))


class AdapterContext:
    """Execution environment passed to every C-01..C-14 adapter."""

    def __init__(
        self,
        *,
        run_ctx: RunContext,
        entry: CohortEntry,
        checkout: ClonedCohortCheckout,
        proxies: BridgeProxyPool,
        state: dict[str, Any],
        evidence: GateEvidence,
        allow_local_c14: bool = False,
        run_cmd: Callable[..., subprocess.CompletedProcess[str]] | None = None,
    ) -> None:
        self.run_ctx = run_ctx
        self.entry = entry
        self.checkout = checkout
        self.proxies = proxies
        self.state = state
        self.evidence = evidence
        self.allow_local_c14 = allow_local_c14
        self._run_cmd = run_cmd or subprocess.run
        self._sts_creds: tuple[str, str, str] | None = None
        self._sts_creds_by_bridge: dict[str, tuple[str, str, str]] = {}
        self._sts_probed: bool = False
        self._provisioned_ddb_tables: set[str] = set()
        self._provisioned_cosmos_containers: set[tuple[str, str]] = set()

    @property
    def run_id(self) -> str:
        return self.run_ctx.run_id

    @property
    def tf_outputs(self) -> dict[str, Any]:
        return dict(self.state.get("terraform_outputs") or {})

    def output_str(self, *keys: str, default: str = "") -> str:
        outs = self.tf_outputs
        for k in keys:
            val = outs.get(k)
            if isinstance(val, str) and val.strip():
                return val.strip()
        return default

    def output_dict(self, *keys: str) -> dict[str, Any]:
        outs = self.tf_outputs
        for k in keys:
            val = outs.get(k)
            if isinstance(val, dict):
                return val
        return {}

    def output_list(self, *keys: str) -> list[str]:
        outs = self.tf_outputs
        for k in keys:
            val = outs.get(k)
            if isinstance(val, list):
                return [str(x) for x in val]
        return []

    def firestore_database_id(self) -> str:
        return self.output_str("firestore_database_id", default=f"cohort-{self.run_id}")

    def spanner_instance_id(self) -> str:
        raw = self.output_str("spanner_instance_name", "spanner_instance_id")
        return raw.split("/")[-1] if raw else f"cohort-sp-{self.run_id}"

    def spanner_database_id(self, kind: str = "ddb") -> str:
        if kind == "cosmos":
            return self.output_str("spanner_cosmos_database_id", "spanner_ddb_database", default="BridgeDocs")
        return self.output_str(
            "spanner_ddb_database",
            "spanner_ddb_database_id",
            "spanner_database_id",
            default="bridge_documents",
        )

    def bigtable_instance_id(self) -> str:
        raw = self.output_str("bigtable_instance_name", "bigtable_instance_id")
        return raw.split("/")[-1] if raw else f"bt-{self.run_id}"

    def s3_bucket(self) -> str:
        gcs = self.output_str("gcs_bucket_name")
        if gcs:
            return gcs
        buckets = self.output_dict("bucket_names")
        if buckets.get("s3"):
            return str(buckets["s3"])
        return self.output_str("s3_bucket", default=f"{self.run_ctx.project_id}-cohort-{self.run_id}")

    def azblob_container(self) -> str:
        gcs = self.output_str("gcs_bucket_name")
        if gcs:
            return gcs
        buckets = self.output_dict("bucket_names")
        if buckets.get("azblob"):
            return str(buckets["azblob"])
        return self.output_str("azblob_bucket", default=f"{self.run_ctx.project_id}-cohort-{self.run_id}")

    def ddb_table(self) -> str:
        return self.output_str("ddb_table_name", default=f"cohort_orders_{self.run_id.replace('-', '_')}")

    def cosmos_db(self) -> str:
        return self.output_str("cosmos_database", default="cohortdb")

    def cosmos_coll(self) -> str:
        return self.output_str("cosmos_collection", default="orders")

    def sqs_queue(self) -> str:
        return self.output_str("sqs_queue_name", default="e2e-orders")

    def sb_queue(self) -> str:
        return self.output_str("sb_queue_name", default="e2e-orders")

    def kinesis_stream(self) -> str:
        return self.output_str("kinesis_stream_name", default="e2e-stream")

    def eventhub_name(self) -> str:
        return self.output_str("eventhub_name", default="e2e-eh")

    def eg_topic(self) -> str:
        return self.output_str("eventgrid_topic_name", default="orders-topic")

    def secret_id(self) -> str:
        raw = self.output_str("secret_name", "secret_id")
        if raw:
            return raw.rstrip("/").split("/")[-1]
        return f"cohort-{self.run_id}-secret"

    def kms_key_id(self) -> str:
        return self.output_str(
            "cohort_test_kms_key_id",
            default=os.environ.get("GCP_COHORT_TEST_KMS_KEY_ID", "alias/cohort-test-key"),
        )

    def mint_jwt(
        self,
        subject: str,
        *,
        oid: str | None = None,
        tid: str = "cohort-tenant",
        extra_claims: dict[str, Any] | None = None,
    ) -> str:
        """Mint a signed RS256 OIDC JWT from run state (falls back to HS256 in mocked unit tests)."""
        oidc = self.state.get("oidc") or {}
        priv_pem = str(oidc.get("private_key_pem") or os.environ.get("COHORT_OIDC_PRIVATE_KEY_PEM", "")).strip()
        if priv_pem:
            kid = str(oidc.get("kid") or f"cohort-{self.run_id}-rs256")
            issuer = str(oidc.get("issuer") or OIDC_ISSUER_DEFAULT)
            audience = str(oidc.get("audience") or OIDC_AUDIENCE_DEFAULT)
            return mint_rs256_jwt(
                priv_pem,
                kid=kid,
                subject=subject,
                oid=oid,
                tid=tid,
                issuer=issuer,
                audience=audience,
                extra_claims=extra_claims,
            )
        env_tok = os.environ.get("COHORT_FEDERATED_JWT", "").strip()
        if env_tok:
            return env_tok
        return make_hs256_jwt(subject)

    def _resolve_sts_bridge(self, preferred: str | None = None) -> str | None:
        active = self.proxies.local_urls
        if preferred and preferred in active and preferred in STS_CAPABLE_BRIDGES:
            return preferred
        for candidate in STS_CAPABLE_BRIDGES:
            if candidate in active:
                return candidate
        return None

    def assume_sts_credentials(
        self,
        bridge: str = "aws-dynamodb",
        *,
        actor: str | None = None,
        force_refresh: bool = False,
    ) -> tuple[str, str, str] | None:
        """Exchange a signed RS256 OIDC JWT for STS ASIA... credentials via AssumeRoleWithWebIdentity."""
        target_bridge = self._resolve_sts_bridge(bridge)
        if target_bridge is None:
            return None
        if not force_refresh and target_bridge in self._sts_creds_by_bridge:
            return self._sts_creds_by_bridge[target_bridge]
        if not force_refresh and self._sts_creds is not None and bridge == target_bridge:
            return self._sts_creds

        subj = actor or f"cohort-{self.entry.cohort_id.lower()}-{self.run_id}@corp.com"
        jwt_tok = self.mint_jwt(subj)
        sts_form = (
            "Action=AssumeRoleWithWebIdentity&Version=2011-06-15"
            f"&RoleArn=arn:aws:iam::000000000000:role/cohort-{self.run_id}"
            f"&RoleSessionName=cohort-{self.run_id}"
            f"&WebIdentityToken={urllib.parse.quote(jwt_tok, safe='')}"
        )
        try:
            sts_reply = self.http_request(
                target_bridge,
                "POST",
                "/",
                headers={"Content-Type": "application/x-www-form-urlencoded"},
                body=sts_form,
                timeout=15.0,
            )
            if sts_reply.status == 200 and "<AccessKeyId>" in sts_reply.text():
                import xml.etree.ElementTree as ET

                root = ET.fromstring(sts_reply.body)
                vals: dict[str, str] = {}
                for el in root.iter():
                    tag = el.tag.split("}", 1)[-1]
                    if tag in ("AccessKeyId", "SecretAccessKey", "SessionToken") and el.text:
                        vals[tag] = el.text.strip()
                if vals.get("AccessKeyId") and vals.get("SecretAccessKey") and vals.get("SessionToken"):
                    creds = (
                        vals["AccessKeyId"],
                        vals["SecretAccessKey"],
                        vals["SessionToken"],
                    )
                    self._sts_creds = creds
                    self._sts_creds_by_bridge[target_bridge] = creds
                    return creds
        except Exception:
            pass
        return None

    def sdk_env(self, extra: dict[str, str] | None = None) -> dict[str, str]:
        env = dict(os.environ)
        env.update(self.proxies.sdk_env())

        cur_ak = env.get("AWS_ACCESS_KEY_ID", "").strip()
        cur_st = env.get("AWS_SESSION_TOKEN", "").strip()
        if not (cur_ak.startswith("ASIA") and cur_st):
            sts_creds = self.assume_sts_credentials()
            if sts_creds is not None:
                env["AWS_ACCESS_KEY_ID"] = sts_creds[0]
                env["AWS_SECRET_ACCESS_KEY"] = sts_creds[1]
                env["AWS_SESSION_TOKEN"] = sts_creds[2]
            else:
                env.setdefault("AWS_ACCESS_KEY_ID", "test")
                env.setdefault("AWS_SECRET_ACCESS_KEY", "test")

        oidc = self.state.get("oidc") or {}
        if oidc.get("private_key_pem"):
            live_jwt = self.mint_jwt(f"cohort-{self.entry.cohort_id.lower()}-{self.run_id}@corp.com")
            env["BRIDGE_LIVE_BEARER_TOKEN"] = live_jwt
            env["COHORT_FEDERATED_JWT"] = live_jwt
            if oidc.get("jwks_json"):
                env["OIDC_JWKS_JSON"] = str(oidc["jwks_json"])
            env["OIDC_ISSUER"] = str(oidc.get("issuer") or OIDC_ISSUER_DEFAULT)
            env["OIDC_AUDIENCE"] = str(oidc.get("audience") or OIDC_AUDIENCE_DEFAULT)

        env.setdefault("AWS_DEFAULT_REGION", "us-east-1")
        env.setdefault("AWS_REGION", "us-east-1")
        env.setdefault("AWS_EC2_METADATA_DISABLED", "true")
        env["E2E_DDB_TABLE"] = self.ddb_table()
        env["E2E_COSMOS_DB"] = self.cosmos_db()
        env["E2E_COSMOS_COLL"] = self.cosmos_coll()
        env["E2E_S3_BUCKET"] = self.s3_bucket()
        env["E2E_AZURE_BLOB_CONTAINER"] = self.azblob_container()
        env["E2E_SQS_QUEUE"] = self.sqs_queue()
        env["E2E_SB_QUEUE"] = self.sb_queue()
        env["E2E_KINESIS_STREAM"] = self.kinesis_stream()
        env["E2E_EVENTHUB_NAME"] = self.eventhub_name()
        env["E2E_EG_TOPIC"] = self.eg_topic()
        env["E2E_SECRET_MUTABLE_ID"] = self.secret_id()
        env["E2E_KMS_KEY_ID"] = self.kms_key_id()
        env["PYTHONDONTWRITEBYTECODE"] = "1"
        if extra:
            env.update(extra)
        return env

    def audit_headers(self, op_name: str, actor: str | None = None) -> dict[str, str]:
        act = actor or f"cohort-{self.entry.cohort_id.lower()}-{self.run_id}@ci.gcp-migration-bridges.dev"
        reason = f"actor={act};src={op_name};trace={self.run_id}"
        self.evidence.record_audit_marker(
            cohort_id=self.entry.cohort_id,
            request_reason=reason,
            custom_actor=act,
        )
        return {
            "X-Goog-Request-Reason": reason,
            "x-goog-custom-audit-actor": act,
        }

    def verify_upstream_checkout(self) -> None:
        verify_subpaths_exist(
            self.checkout.primary_dir,
            self.entry.subpaths,
            f"{self.entry.cohort_id} primary",
        )
        for comp in self.entry.companions:
            cdir = self.checkout.companion_dirs.get(comp.repository)
            if cdir is None or not cdir.is_dir():
                raise RuntimeError(
                    f"{self.entry.cohort_id}: missing cloned companion {comp.repository}"
                )
            verify_subpaths_exist(cdir, comp.subpaths, f"{self.entry.cohort_id} companion {comp.repository}")

    def http_request(
        self,
        bridge: str,
        method: str,
        path: str = "/",
        *,
        headers: dict[str, str] | None = None,
        body: bytes | str = b"",
        timeout: float = 30.0,
    ) -> HttpReply:
        base = self.proxies.url_for(bridge).rstrip("/")
        rel = path if path.startswith("/") else "/" + path
        url = f"{base}{rel}"
        parsed = urllib.parse.urlparse(url)
        host = parsed.hostname or "127.0.0.1"
        port = parsed.port or 80
        req_path = parsed.path or "/"
        if parsed.query:
            req_path = f"{req_path}?{parsed.query}"
        raw_body = body.encode("utf-8") if isinstance(body, str) else bytes(body)
        req_hdrs = dict(headers or {})
        if "content-length" not in {k.lower() for k in req_hdrs} and (
            raw_body or method.upper() in ("POST", "PUT", "PATCH")
        ):
            req_hdrs["Content-Length"] = str(len(raw_body))

        conn = http.client.HTTPConnection(host, port, timeout=timeout)
        try:
            conn.request(method.upper(), req_path, body=raw_body, headers=req_hdrs)
            resp = conn.getresponse()
            data = resp.read()
            hdrs = {k.lower(): v for k, v in resp.getheaders()}
            return HttpReply(status=resp.status, headers=hdrs, body=data)
        finally:
            conn.close()

    def make_boto3_client(
        self,
        service_name: str,
        bridge: str,
        *,
        audit_op: str | None = None,
        actor: str | None = None,
        aws_access_key_id: str | None = None,
        aws_secret_access_key: str | None = None,
        aws_session_token: str | None = None,
        use_path_style: bool = True,
    ) -> Any:
        import boto3  # type: ignore[import-untyped]
        from botocore.config import Config as BotoConfig  # type: ignore[import-untyped]

        ak = aws_access_key_id or ""
        sk = aws_secret_access_key or ""
        st = aws_session_token or None
        if not ak:
            env_ak = os.environ.get("AWS_ACCESS_KEY_ID", "").strip()
            env_sk = os.environ.get("AWS_SECRET_ACCESS_KEY", "").strip()
            env_st = os.environ.get("AWS_SESSION_TOKEN", "").strip()
            if env_ak.startswith("ASIA") and env_sk and env_st:
                ak, sk, st = env_ak, env_sk, env_st
            else:
                sts_creds = self.assume_sts_credentials(bridge, actor=actor)
                if sts_creds is not None:
                    ak, sk, st = sts_creds
                else:
                    ak = env_ak or "test"
                    sk = env_sk or "test"
                    st = env_st or None
        elif not sk:
            sk = "test"

        endpoint = self.proxies.url_for(bridge)
        cfg_kwargs: dict[str, Any] = {
            "retries": {"max_attempts": 3, "mode": "standard"},
            "connect_timeout": 10,
            "read_timeout": 30,
        }
        if service_name == "s3" and use_path_style:
            cfg_kwargs["s3"] = {"addressing_style": "path"}

        client = boto3.client(
            service_name,
            region_name="us-east-1",
            endpoint_url=endpoint,
            aws_access_key_id=ak,
            aws_secret_access_key=sk,
            aws_session_token=st,
            config=BotoConfig(**cfg_kwargs),
        )
        audit_hdrs = self.audit_headers(audit_op or f"{service_name}.call", actor=actor)

        def _inject_audit_headers(request: Any, **_: Any) -> None:
            for hk, hv in audit_hdrs.items():
                request.headers[hk] = hv

        client.meta.events.register(f"before-sign.{service_name}.*", _inject_audit_headers)
        return client

    def ensure_ddb_table(
        self,
        ddb_client: Any = None,
        table_name: str | None = None,
        *,
        lock_table: bool = False,
        actor: str | None = None,
        force: bool = False,
    ) -> str:
        """Idempotently provision a DynamoDB table before cohort writes/queries."""
        tbl = table_name or self.ddb_table()
        if not force and tbl in self._provisioned_ddb_tables:
            return tbl
        client = ddb_client or self.make_boto3_client(
            "dynamodb", "aws-dynamodb", audit_op="dynamodb.CreateTable", actor=actor
        )
        try:
            client.describe_table(TableName=tbl)
            self._provisioned_ddb_tables.add(tbl)
            return tbl
        except Exception as exc:
            if "ResourceNotFoundException" not in str(exc) and "not found" not in str(exc).lower():
                raise

        try:
            if lock_table:
                client.create_table(
                    TableName=tbl,
                    AttributeDefinitions=[{"AttributeName": "LockID", "AttributeType": "S"}],
                    KeySchema=[{"AttributeName": "LockID", "KeyType": "HASH"}],
                    BillingMode="PAY_PER_REQUEST",
                )
            else:
                client.create_table(
                    TableName=tbl,
                    AttributeDefinitions=[
                        {"AttributeName": "PK", "AttributeType": "S"},
                        {"AttributeName": "SK", "AttributeType": "S"},
                        {"AttributeName": "GSI1PK", "AttributeType": "S"},
                        {"AttributeName": "GSI1SK", "AttributeType": "S"},
                    ],
                    KeySchema=[
                        {"AttributeName": "PK", "KeyType": "HASH"},
                        {"AttributeName": "SK", "KeyType": "RANGE"},
                    ],
                    GlobalSecondaryIndexes=[
                        {
                            "IndexName": "GSI1",
                            "KeySchema": [
                                {"AttributeName": "GSI1PK", "KeyType": "HASH"},
                                {"AttributeName": "GSI1SK", "KeyType": "RANGE"},
                            ],
                            "Projection": {"ProjectionType": "ALL"},
                        }
                    ],
                    BillingMode="PAY_PER_REQUEST",
                )
        except Exception as exc:
            if "ResourceInUseException" not in str(exc) and "already exists" not in str(exc).lower():
                raise
        self._provisioned_ddb_tables.add(tbl)
        return tbl

    def ensure_cosmos_container(
        self,
        *,
        db: str | None = None,
        coll: str | None = None,
        actor: str | None = None,
        force: bool = False,
    ) -> tuple[str, str]:
        """Idempotently create Cosmos DB database and container before operations."""
        db_name = db or self.cosmos_db()
        coll_name = coll or self.cosmos_coll()
        key = (db_name, coll_name)
        if not force and key in self._provisioned_cosmos_containers:
            return key

        subj = actor or f"cohort-{self.entry.cohort_id.lower()}-{self.run_id}@corp.com"
        tok = self.mint_jwt(subj)
        audit_hdrs = self.audit_headers("Cosmos.EnsureContainer", actor=subj)
        hdrs = {
            "Authorization": f"Bearer {tok}",
            "Content-Type": "application/json",
            "x-ms-version": "2020-07-15",
            "x-ms-date": rfc1123_now(),
            **audit_hdrs,
        }
        r_db = self.http_request(
            "azure-cosmos-nosql",
            "POST",
            "/dbs",
            headers=hdrs,
            body=json.dumps({"id": db_name}),
        )
        self.assert_status(r_db, (200, 201, 409), f"Cosmos create_database_if_not_exists({db_name})")

        r_coll = self.http_request(
            "azure-cosmos-nosql",
            "POST",
            f"/dbs/{urllib.parse.quote(db_name, safe='')}/colls",
            headers=hdrs,
            body=json.dumps(
                {
                    "id": coll_name,
                    "partitionKey": {"paths": ["/pk"], "kind": "Hash", "version": 2},
                }
            ),
        )
        self.assert_status(
            r_coll,
            (200, 201, 409),
            f"Cosmos create_container_if_not_exists({db_name}/{coll_name})",
        )
        self._provisioned_cosmos_containers.add(key)
        return key

    def ensure_secret_seeded(
        self,
        sm_client: Any,
        secret_id: str | None = None,
        *,
        seed_value: str | None = None,
    ) -> str:
        """Read initial pre-seeded secret version if present, then exercise put_secret_value/get_secret_value."""
        sid = secret_id or self.secret_id()
        try:
            initial = sm_client.get_secret_value(SecretId=sid)
            if initial.get("SecretString"):
                # Pre-seeded version readable; still verify put_secret_value + get_secret_value
                pass
        except Exception as exc:
            low = str(exc).lower()
            if "resourcenotfoundexception" not in low and "not found" not in low:
                raise

        val = seed_value or json.dumps({"cohort": self.entry.cohort_id, "run_id": self.run_id})
        try:
            sm_client.put_secret_value(SecretId=sid, SecretString=val)
        except Exception as exc:
            low = str(exc).lower()
            if "resourcenotfoundexception" in low or "not found" in low:
                sm_client.create_secret(Name=sid, SecretString=val)
            else:
                raise

        res = sm_client.get_secret_value(SecretId=sid)
        got = str(res.get("SecretString") or "")
        if not got:
            raise AssertionError(f"Secrets Manager returned empty SecretString for {sid}")
        return got

    def run_cmd(
        self,
        cmd: Sequence[str],
        *,
        cwd: Path | None = None,
        env: dict[str, str] | None = None,
        timeout: float = 180.0,
    ) -> subprocess.CompletedProcess[str]:
        eff_env = self.sdk_env(env)
        proc = self._run_cmd(
            list(cmd),
            cwd=str(cwd or self.checkout.primary_dir),
            env=eff_env,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
        return proc

    def assert_status(self, reply: HttpReply, expected: int | tuple[int, ...], label: str) -> None:
        allowed = (expected,) if isinstance(expected, int) else expected
        if reply.status not in allowed:
            raise AssertionError(
                f"{label}: expected HTTP {allowed}, got {reply.status}: {reply.text()[:400]}"
            )


def ddb_composite_doc_id(pk: str, sk: str | None = None) -> str:
    """Mirror bridges/internal/ddb/bilingual.go + nosqlstore/elen.go DocIDForKey."""
    def _is_plain(s: str) -> bool:
        if not s or len(s) > 256 or s in (".", "..") or (s.startswith("__") and s.endswith("__")):
            return False
        allowed = set("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_-#@:.")
        return all(c in allowed for c in s)

    enc_pk = pk if _is_plain(pk) else ("~b64u~" + base64.urlsafe_b64encode(pk.encode()).decode().rstrip("="))
    if sk is None or sk == "":
        return enc_pk
    enc_sk = sk if _is_plain(sk) else ("~x~" + sk.encode().hex())
    return f"{enc_pk}#~#{enc_sk}"


def make_hs256_jwt(subject: str) -> str:
    """Build compact HS256 JWT matching conformance/e2e/wire.py make_test_jwt."""
    import hmac

    def _b64u(raw: bytes) -> str:
        return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")

    now = int(time.time())
    hdr = json.dumps({"alg": "HS256", "typ": "JWT", "kid": "e2e-test-key"}, separators=(",", ":")).encode()
    claims = json.dumps(
        {
            "iss": "https://issuer.e2e.local",
            "sub": subject,
            "email": subject,
            "aud": "gcp-migration-bridges",
            "iat": now - 10,
            "exp": now + 3600,
        },
        separators=(",", ":"),
    ).encode()
    signing_input = f"{_b64u(hdr)}.{_b64u(claims)}".encode("ascii")
    sig = hmac.new(b"e2e-test-hmac-secret", signing_input, hashlib.sha256).digest()
    return f"{signing_input.decode('ascii')}.{_b64u(sig)}"


def rfc1123_now() -> str:
    return datetime.datetime.now(datetime.timezone.utc).strftime("%a, %d %b %Y %H:%M:%S GMT")


def iso_utc_now() -> str:
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def run_adapter(
    cohort_id: str,
    fn: Callable[[AdapterContext, list[str]], dict[str, Any] | None],
    ctx: AdapterContext,
) -> AdapterResult:
    t0 = time.monotonic()
    checks: list[str] = []
    try:
        ctx.verify_upstream_checkout()
        checks.append("pinned_checkout_verified")
        details = fn(ctx, checks) or {}
        return AdapterResult(
            cohort_id=cohort_id,
            status="PASS",
            duration_seconds=round(time.monotonic() - t0, 3),
            checks=checks,
            details=details,
        )
    except Exception as exc:
        return AdapterResult(
            cohort_id=cohort_id,
            status="FAIL",
            duration_seconds=round(time.monotonic() - t0, 3),
            checks=checks,
            error=redact_secrets(f"{type(exc).__name__}: {exc}"),
        )
