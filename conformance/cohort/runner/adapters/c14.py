"""C-14 Adapter: Live Day-2 Cloud Run Graceful Drain, Bilingual Coexistence, and E2E Tier 3/4 Probes."""

from __future__ import annotations

import concurrent.futures
import json
import logging
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path
from typing import Any

from .base import AdapterContext, AdapterResult, ddb_composite_doc_id, run_adapter

_LOG = logging.getLogger(__name__)

LIVE_GCP_FALLBACK_TIER3_IDS: tuple[str, ...] = (
    "E2E-T3-14",
    "E2E-T3-15",
    "E2E-T3-20",
    "E2E-T3-21",
    "E2E-T3-22",
    "E2E-T3-25",
    "E2E-T3-26",
    "E2E-T3-32",
    "E2E-T3-33",
)
LIVE_GCP_FALLBACK_TIER4_IDS: tuple[str, ...] = (
    "E2E-T4-05",
    "E2E-T4-08",
    "E2E-T4-10",
)


_ATOM_SB_QUEUE_BODY = (
    '<?xml version="1.0" encoding="utf-8"?>'
    '<entry xmlns="http://www.w3.org/2005/Atom">'
    '<content type="application/xml">'
    '<QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect">'
    "<LockDuration>PT30S</LockDuration>"
    "<MaxDeliveryCount>10</MaxDeliveryCount>"
    "</QueueDescription>"
    "</content>"
    "</entry>"
)


def _format_e2e_failure(
    label: str,
    json_report_path: Path,
    proc: subprocess.CompletedProcess[str],
) -> str:
    if json_report_path.is_file():
        try:
            doc = json.loads(json_report_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError, ValueError):
            doc = None
        if isinstance(doc, dict):
            raw_summary = doc.get("summary")
            summary: dict[str, Any] = raw_summary if isinstance(raw_summary, dict) else {}
            raw_results = doc.get("results")
            results: list[Any] = raw_results if isinstance(raw_results, list) else []
            failures = [
                r for r in results if isinstance(r, dict) and r.get("status") != "PASS"
            ]
            if failures:
                fail_ids = ", ".join(str(r.get("id") or "?") for r in failures)
                summary_str = (
                    f"total={summary.get('total', len(results))} "
                    f"passed={summary.get('passed', 0)} "
                    f"failed={summary.get('failed', 0)} "
                    f"errored={summary.get('errored', 0)}"
                )
                lines: list[str] = []
                for r in failures:
                    tid = str(r.get("id") or "?")
                    status = str(r.get("status") or "FAIL")
                    msg = " ".join(str(r.get("message") or "").split())
                    if len(msg) > 200:
                        msg = msg[:197] + "..."
                    lines.append(
                        f"  - [{status}] {tid}: {msg}" if msg else f"  - [{status}] {tid}"
                    )
                return (
                    f"{label} failed ({len(failures)} failing: {fail_ids}; {summary_str}):\n"
                    + "\n".join(lines)
                )

    out = (proc.stdout or "").strip()
    err = (proc.stderr or "").strip()
    parts = [f"{label} failed (rc={proc.returncode}):"]
    if out:
        parts.append(out)
    if err:
        parts.append(err)
    return "\n".join(parts)


def _run_e2e_live_probes(ctx: AdapterContext, checks: list[str]) -> dict[str, Any]:
    """Invoke conformance/e2e/run_e2e.py against live proxy endpoints using --live-gcp-only."""
    run_e2e_path = ctx.run_ctx.repo_root / "conformance" / "e2e" / "run_e2e.py"
    if not run_e2e_path.is_file():
        raise RuntimeError(f"Missing {run_e2e_path}")

    sdk_env = ctx.sdk_env()
    live_bearer = (sdk_env.get("BRIDGE_LIVE_BEARER_TOKEN") or "").strip()
    if not live_bearer:
        live_bearer = ctx.mint_jwt(f"cohort-c14-{ctx.run_id}@corp.com")
    sdk_env["BRIDGE_LIVE_BEARER_TOKEN"] = live_bearer
    sdk_env.setdefault("COHORT_FEDERATED_JWT", live_bearer)

    isolated_sb_queue: str | None = None
    if "azure-servicebus-queues" in ctx.proxies.local_urls:
        isolated_sb_queue = f"cohort-{ctx.run_id}-sb-c14"
        put_reply = ctx.http_request(
            "azure-servicebus-queues",
            "PUT",
            f"/{isolated_sb_queue}?api-version=2021-05",
            headers={
                "Authorization": f"Bearer {live_bearer}",
                "Content-Type": "application/atom+xml;type=entry;charset=utf-8",
            },
            body=_ATOM_SB_QUEUE_BODY,
        )
        if put_reply.status not in (200, 201):
            raise RuntimeError(
                f"C-14 failed to provision isolated Service Bus queue {isolated_sb_queue!r}: "
                f"status={put_reply.status} body={put_reply.text()[:500]}"
            )
        sdk_env["E2E_SB_QUEUE"] = isolated_sb_queue

    ep_file: Path | None = None
    try:
        help_proc = ctx.run_cmd(
            [sys.executable, str(run_e2e_path), "--help"],
            cwd=ctx.run_ctx.repo_root,
            env=sdk_env,
            timeout=30.0,
        )
        help_text = help_proc.stdout or ""
        supports_live_json = "--live-endpoints-json" in help_text
        supports_live_gcp_only = "--live-gcp-only" in help_text

        endpoints_payload = {
            **ctx.proxies.local_urls,
            "env": dict(sdk_env),
        }

        with tempfile.NamedTemporaryFile(
            mode="w", suffix=".live-endpoints.json", encoding="utf-8", delete=False
        ) as tmp:
            json.dump(endpoints_payload, tmp, indent=2)
            ep_file = Path(tmp.name)

        with tempfile.TemporaryDirectory() as report_dir:
            report_root = Path(report_dir)
            if supports_live_json and supports_live_gcp_only:
                for tier in ("3", "4"):
                    json_report_path = report_root / f"e2e-tier{tier}.json"
                    cmd = [
                        sys.executable,
                        str(run_e2e_path),
                        "--tier",
                        tier,
                        "--live-endpoints-json",
                        str(ep_file),
                        "--live-gcp-only",
                        "--timeout",
                        "30",
                        "--json-report",
                        str(json_report_path),
                    ]
                    proc = ctx.run_cmd(cmd, cwd=ctx.run_ctx.repo_root, env=sdk_env, timeout=300.0)
                    if proc.returncode != 0:
                        raise RuntimeError(
                            _format_e2e_failure(f"Live E2E Tier {tier}", json_report_path, proc)
                        )
                checks.append("run_e2e_tier3_tier4_live_gcp_only")
                return {"mode": "live-gcp-only", "tiers": ["3", "4"]}

            # Fallback when --live-gcp-only is not yet present: explicitly exclude mockgcp/emulator/CLI/WS/loopback tests
            live_ids = [*LIVE_GCP_FALLBACK_TIER3_IDS, *LIVE_GCP_FALLBACK_TIER4_IDS]
            json_report_path = report_root / "e2e-fallback.json"
            cmd = [
                sys.executable,
                str(run_e2e_path),
                "--timeout",
                "30",
                "--json-report",
                str(json_report_path),
            ]
            if supports_live_json:
                cmd.extend(["--live-endpoints-json", str(ep_file)])
            for tid in live_ids:
                cmd.extend(["--id", tid])
            proc = ctx.run_cmd(cmd, cwd=ctx.run_ctx.repo_root, env=sdk_env, timeout=300.0)
            if proc.returncode != 0:
                raise RuntimeError(
                    _format_e2e_failure("Live E2E non-mockgcp probes", json_report_path, proc)
                )
            checks.append(f"run_e2e_live_non_mockgcp:{len(live_ids)}")
            return {"mode": "env-ids", "ids": live_ids}
    finally:
        if ep_file is not None:
            ep_file.unlink(missing_ok=True)
        if isolated_sb_queue is not None:
            try:
                ctx.http_request(
                    "azure-servicebus-queues",
                    "DELETE",
                    f"/{isolated_sb_queue}?api-version=2021-05",
                    headers={"Authorization": f"Bearer {live_bearer}"},
                )
            except (OSError, RuntimeError, ValueError) as exc:
                _LOG.warning("C-14 cleanup delete Service Bus queue %s failed: %s", isolated_sb_queue, exc)


def _rolling_drain_check(ctx: AdapterContext, tag: str) -> dict[str, Any]:
    """Trigger Cloud Run revision rollout while sending live SQS messages with zero drops."""
    svc_name = f"aws-sqs-sns-{ctx.run_id}"[:49].strip("-")
    tf_names = ctx.tf_outputs.get("service_names")
    if isinstance(tf_names, dict) and tf_names.get("aws-sqs-sns"):
        svc_name = str(tf_names["aws-sqs-sns"])

    sqs = ctx.make_boto3_client(
        "sqs",
        "aws-sqs-sns",
        audit_op="sqs.SendMessage.Drain",
        actor=f"c14-{ctx.run_id}-{tag}@corp.com",
    )
    q_url = sqs.get_queue_url(QueueName=ctx.sqs_queue())["QueueUrl"]

    sent_ids: list[str] = []
    send_errors: list[str] = []
    stop_flag = False

    def _sender() -> None:
        from botocore.exceptions import BotoCoreError, ClientError

        idx = 0
        while not stop_flag and idx < 15:
            try:
                res = sqs.send_message(
                    QueueUrl=q_url,
                    MessageBody=json.dumps({"drain_probe": idx, "tag": tag}),
                )
                sent_ids.append(res["MessageId"])
            except (BotoCoreError, ClientError, OSError, KeyError, RuntimeError, ValueError) as exc:
                send_errors.append(str(exc))
            idx += 1
            time.sleep(0.5)

    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
        fut = pool.submit(_sender)
        upd_proc = ctx.run_cmd(
            [
                "gcloud",
                "run",
                "services",
                "update",
                svc_name,
                f"--project={ctx.run_ctx.project_id}",
                f"--region={ctx.run_ctx.region}",
                f"--update-env-vars=DRAIN_PROBE_TAG={tag}",
                "--quiet",
            ],
            cwd=ctx.run_ctx.repo_root,
            timeout=180.0,
        )
        stop_flag = True
        fut.result(timeout=30.0)

    if upd_proc.returncode != 0:
        raise RuntimeError(
            f"C-14 Cloud Run rolling update failed for {svc_name}: {upd_proc.stderr or upd_proc.stdout}"
        )
    if send_errors:
        raise AssertionError(
            f"C-14 rolling drain dropped/failed {len(send_errors)} request(s): {send_errors[:3]}"
        )
    ready_reply = ctx.http_request("aws-sqs-sns", "GET", "/healthz/ready")
    ctx.assert_status(ready_reply, 200, "C-14 post-drain /healthz/ready")
    return {"service": svc_name, "messages_sent_during_rollout": len(sent_ids)}


def _execute(ctx: AdapterContext, checks: list[str]) -> dict[str, Any]:
    tag = uuid.uuid4().hex[:8]
    actor = f"c14-{ctx.run_id}-{tag}@corp.com"
    ctx.audit_headers("C14.RollingDrainAndE2E", actor=actor)

    ddb = ctx.make_boto3_client(
        "dynamodb", "aws-dynamodb", audit_op="dynamodb.PutItem.Bilingual", actor=actor
    )
    table = ctx.ensure_ddb_table(ddb, actor=actor)
    if "azure-cosmos-nosql" in ctx.proxies.local_urls:
        ctx.ensure_cosmos_container(actor=actor)

    drain_res = _rolling_drain_check(ctx, tag)
    checks.append("cloud_run_rolling_drain_zero_drops")

    table = ctx.ensure_ddb_table(ddb, actor=actor, force=True)
    if "azure-cosmos-nosql" in ctx.proxies.local_urls:
        ctx.ensure_cosmos_container(actor=actor, force=True)
    e2e_res = _run_e2e_live_probes(ctx, checks)

    # Bilingual Stage 1 write -> Stage 3 native SDK readback check recorded in GateEvidence
    pk_val = f"c14-bi-{ctx.run_id}-{tag}"
    ddb.put_item(
        TableName=table,
        Item={"PK": {"S": pk_val}, "SK": {"S": "stage1"}, "bilingual": {"BOOL": True}},
    )
    ctx.evidence.record_firestore(
        database_id=ctx.firestore_database_id(),
        collection=table,
        doc_id=ddb_composite_doc_id(pk_val, "stage1"),
        expected_fields={"PK": pk_val, "SK": "stage1", "bilingual": True},
        bridge="aws-dynamodb",
    )
    checks.append("bilingual_coexistence_probe_recorded")
    return {"rolling_drain": drain_res, "e2e": e2e_res}


def run(ctx: AdapterContext) -> AdapterResult:
    return run_adapter("C-14", _execute, ctx)
