"""Gate C: Cloud Audit Logs (`data_access` + `bridge.audit.v1`) & Zero Memory Fallback.

Polls `gcloud logging read` over the RUN_ID window (with backoff up to 90s for
Cloud Logging ingestion lag):
1. Verifies `cloudaudit.googleapis.com/data_access` entries exist.
2. Verifies `bridge.audit.v1` JSON logs from Cloud Run bridges contain
   `X-Goog-Request-Reason` / `reason` / `sourcePrincipal` / `principalSubject`.
3. Anti-Cheat Check: Fails unconditionally if ANY live Cloud Run bridge logs
   indicate `"memory"` driver fallback!
"""

from __future__ import annotations

import datetime
import json
import re
import subprocess
import sys
import time
from typing import Any, Callable

from ..adapters.base import GateEvidence
from ..cli import RunContext, redact_secrets

sys.dont_write_bytecode = True

MEMORY_FALLBACK_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r'"(?:driver|backend|storeDriver|store_driver)"\s*:\s*"memory"', re.IGNORECASE),
    re.compile(r"\bNewMemory(?:Driver|Backend|Store)\b"),
    re.compile(r"falling back to memory", re.IGNORECASE),
    re.compile(r"in-memory fallback", re.IGNORECASE),
    re.compile(r"using memory store driver", re.IGNORECASE),
)

AUDITED_GCP_SERVICES: tuple[str, ...] = (
    "spanner.googleapis.com",
    "storage.googleapis.com",
    "secretmanager.googleapis.com",
    "cloudkms.googleapis.com",
    "sts.googleapis.com",
)


def detect_memory_fallback(log_entries: list[dict[str, Any]]) -> list[str]:
    """Scan Cloud Run bridge log entries for forbidden in-memory driver fallback."""
    violations: list[str] = []
    for entry in log_entries:
        serialized = json.dumps(entry, sort_keys=True)
        for pat in MEMORY_FALLBACK_PATTERNS:
            if pat.search(serialized):
                svc = (
                    (entry.get("resource") or {}).get("labels", {}).get("service_name")
                    or "unknown-service"
                )
                violations.append(f"{svc}: matched memory-fallback pattern {pat.pattern!r}")
                break
    return violations


def evaluate_audit_logs(
    *,
    data_access_entries: list[dict[str, Any]],
    bridge_audit_entries: list[dict[str, Any]],
    bridge_runtime_logs: list[dict[str, Any]],
    require_federated_subject: bool = False,
    expected_actors: list[str] | None = None,
) -> dict[str, Any]:
    """Pure-Python Gate C evaluator for Cloud Audit logs, bridge.audit.v1, and anti-cheat check."""
    errors: list[str] = []

    memory_violations = detect_memory_fallback(bridge_runtime_logs)
    if memory_violations:
        errors.append(
            f"ANTI-CHEAT FAILURE: Live Cloud Run bridge logged memory driver fallback: {memory_violations}"
        )

    # 1. Verify cloudaudit.googleapis.com/data_access entries exist
    seen_services: set[str] = set()
    for entry in data_access_entries:
        proto = entry.get("protoPayload") or {}
        svc = str(proto.get("serviceName") or "").strip()
        if svc:
            seen_services.add(svc)
    if not data_access_entries:
        errors.append("No cloudaudit.googleapis.com/data_access entries found in RUN_ID window")

    # 2. Verify bridge.audit.v1 entries
    valid_audit_records = 0
    found_reason = False
    found_actor = False
    found_federated_subject = False
    serialized_audits: list[str] = []

    for entry in bridge_audit_entries:
        jp = entry.get("jsonPayload")
        if not isinstance(jp, dict):
            continue
        if jp.get("schemaVersion") != "bridge.audit.v1":
            continue
        valid_audit_records += 1
        blob = json.dumps(jp)
        serialized_audits.append(blob)
        if jp.get("reason") or "actor=" in blob:
            found_reason = True
        sp = jp.get("sourcePrincipal") or {}
        if sp or "actor=" in blob:
            found_actor = True
        gcp_id = jp.get("gcpIdentity") or {}
        delegations = gcp_id.get("delegationInfo") or []
        if (
            sp.get("federatedSubject")
            or any(isinstance(d, dict) and d.get("principalSubject") for d in delegations)
            or "principalSubject" in blob
        ):
            found_federated_subject = True

    if valid_audit_records == 0:
        errors.append("No bridge.audit.v1 JSON audit records found in Cloud Logging")
    if not found_reason:
        errors.append("bridge.audit.v1 logs missing X-Goog-Request-Reason / reason attribution")
    if not found_actor:
        errors.append("bridge.audit.v1 logs missing actor / sourcePrincipal attribution")
    if require_federated_subject and not found_federated_subject:
        errors.append("bridge.audit.v1 logs missing federated principalSubject attribution")

    all_audit_blob = "\n".join(serialized_audits)
    matched_actors = [a for a in (expected_actors or []) if a in all_audit_blob]

    return {
        "gate": "C",
        "passed": not errors,
        "data_access_count": len(data_access_entries),
        "audited_services_seen": sorted(seen_services),
        "bridge_audit_count": valid_audit_records,
        "found_reason": found_reason,
        "found_actor": found_actor,
        "found_federated_subject": found_federated_subject,
        "matched_actors": matched_actors,
        "memory_fallback_violations": memory_violations,
        "errors": errors,
    }


def _gcloud_logging_read(
    *,
    project_id: str,
    filter_expr: str,
    limit: int = 200,
    run_cmd: Callable[..., subprocess.CompletedProcess[str]] | None = None,
) -> list[dict[str, Any]]:
    exec_fn = run_cmd or subprocess.run
    proc = exec_fn(
        [
            "gcloud",
            "logging",
            "read",
            filter_expr,
            f"--project={project_id}",
            f"--limit={limit}",
            "--format=json",
        ],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(
            redact_secrets(f"gcloud logging read failed: {proc.stderr or proc.stdout}")
        )
    raw = (proc.stdout or "").strip()
    if not raw:
        return []
    parsed = json.loads(raw)
    return [e for e in parsed if isinstance(e, dict)] if isinstance(parsed, list) else []


def run_gate_c(
    *,
    run_ctx: RunContext,
    state: dict[str, Any],
    evidence: GateEvidence,
    max_wait_seconds: float = 90.0,
    poll_interval: float = 10.0,
    run_cmd: Callable[..., subprocess.CompletedProcess[str]] | None = None,
) -> dict[str, Any]:
    """Poll Cloud Logging up to 90s for data_access + bridge.audit.v1 + memory-fallback scan."""
    start_epoch = int(state.get("started_at_epoch") or (int(time.time()) - 300)) - 60
    start_iso = datetime.datetime.fromtimestamp(start_epoch, tz=datetime.timezone.utc).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )
    svc_suffix = f"-{run_ctx.run_id}"

    data_access_filter = (
        f'logName:"cloudaudit.googleapis.com%2Fdata_access" AND timestamp>="{start_iso}"'
    )
    bridge_audit_filter = (
        f'resource.type="cloud_run_revision" AND '
        f'resource.labels.service_name:"{svc_suffix}" AND '
        f'jsonPayload.schemaVersion="bridge.audit.v1" AND '
        f'timestamp>="{start_iso}"'
    )
    runtime_logs_filter = (
        f'resource.type="cloud_run_revision" AND '
        f'resource.labels.service_name:"{svc_suffix}" AND '
        f'timestamp>="{start_iso}"'
    )

    require_fed = any(bool(m.get("federated_subject")) for m in evidence.audit_markers)
    expected_actors = [str(m["custom_actor"]) for m in evidence.audit_markers if m.get("custom_actor")]

    print(
        f"[gate-c] Starting Cloud Audit verification "
        f"(start={start_iso}, max_wait={max_wait_seconds:.0f}s, require_federated={require_fed})",
        flush=True,
    )
    deadline = time.monotonic() + max_wait_seconds
    last_eval: dict[str, Any] = {}
    last_poll_error = ""
    attempt = 0
    while True:
        attempt += 1
        try:
            data_access_entries = _gcloud_logging_read(
                project_id=run_ctx.project_id, filter_expr=data_access_filter, run_cmd=run_cmd
            )
            bridge_audit_entries = _gcloud_logging_read(
                project_id=run_ctx.project_id, filter_expr=bridge_audit_filter, run_cmd=run_cmd
            )
            runtime_logs = _gcloud_logging_read(
                project_id=run_ctx.project_id, filter_expr=runtime_logs_filter, limit=500, run_cmd=run_cmd
            )
        except (RuntimeError, subprocess.TimeoutExpired, json.JSONDecodeError, OSError) as exc:
            last_poll_error = redact_secrets(f"{type(exc).__name__}: {exc}")
            print(f"[gate-c] Poll #{attempt} error: {last_poll_error[:300]}", flush=True)
            if time.monotonic() >= deadline:
                if last_eval:
                    last_eval.setdefault("errors", []).append(last_poll_error)
                    last_eval["passed"] = False
                    last_eval["status"] = "FAIL"
                    print(f"[gate-c] Result: FAIL errors={len(last_eval['errors'])}", flush=True)
                    return last_eval
                res: dict[str, Any] = {
                    "gate": "C",
                    "status": "FAIL",
                    "passed": False,
                    "data_access_count": 0,
                    "audited_services_seen": [],
                    "bridge_audit_count": 0,
                    "found_reason": False,
                    "found_actor": False,
                    "found_federated_subject": False,
                    "matched_actors": [],
                    "memory_fallback_violations": [],
                    "errors": [last_poll_error],
                }
                print(f"[gate-c] Result: FAIL errors={len(res['errors'])}", flush=True)
                return res
            time.sleep(min(poll_interval, max(0.05, deadline - time.monotonic())))
            continue

        last_eval = evaluate_audit_logs(
            data_access_entries=data_access_entries,
            bridge_audit_entries=bridge_audit_entries,
            bridge_runtime_logs=runtime_logs,
            require_federated_subject=require_fed,
            expected_actors=expected_actors,
        )
        print(
            f"[gate-c] Poll #{attempt}: data_access={len(data_access_entries)} "
            f"bridge_audit={last_eval['bridge_audit_count']} "
            f"runtime_logs={len(runtime_logs)} passed={last_eval['passed']}",
            flush=True,
        )
        # Immediately abort if memory fallback is detected (do not retry an anti-cheat violation!)
        if last_eval["memory_fallback_violations"] or last_eval["passed"] or time.monotonic() >= deadline:
            last_eval["status"] = "PASS" if last_eval["passed"] else "FAIL"
            print(
                f"[gate-c] Result: {'PASS' if last_eval['passed'] else 'FAIL'} "
                f"errors={len(last_eval['errors'])}",
                flush=True,
            )
            return last_eval
        time.sleep(min(poll_interval, max(0.05, deadline - time.monotonic())))
