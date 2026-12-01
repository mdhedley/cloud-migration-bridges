"""3-Gate Layer 3 Cohort Verifier (`verify.py`).

Orchestrates:
- Gate A: Stage 1 Zero-Code Cohort Apps (C-01..C-14, including C-12 480s Bigtable try/finally)
- Gate B: Stage 3 Native GCP Readback (Firestore, Spanner, GCS, Pub/Sub, Bigtable)
- Gate C: Cloud Audit Logs + bridge.audit.v1 + Zero-Memory-Fallback Check

Emits Markdown + JSON reports to ${RUNNER_TEMP:-/tmp}/cohort-reports/.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path
from typing import Any, Sequence

from .catalog import load_catalog
from .cli import (
    REPO_ROOT_DEFAULT,
    RunContext,
    RunnerValidationError,
    build_run_context,
    redact_secrets,
    resolve_reports_dir,
    resolve_run_id,
    resolve_state_file,
)
from .gates.gate_a import run_gate_a
from .gates.gate_b import run_gate_b
from .gates.gate_c import run_gate_c
from .proxy import BridgeProxyPool

sys.dont_write_bytecode = True


def render_markdown_report(report: dict[str, Any]) -> str:
    gate_a = report.get("gate_a") or {}
    gate_b = report.get("gate_b") or {}
    gate_c = report.get("gate_c") or {}

    lines = [
        f"# Layer 3 Live-GCP Cohort Report (`{report.get('run_id')}`)",
        "",
        f"- **Project**: `{report.get('project_id')}` (`{report.get('region')}`)",
        f"- **Image Tag**: `{report.get('image_tag')}`",
        f"- **Overall Status**: `{'PASS' if report.get('passed') else 'FAIL'}`",
        "",
        "## Gate Summary",
        f"- **Gate A (Stage 1 Cohort Apps)**: `{'PASS' if gate_a.get('passed') else 'FAIL'}` ({gate_a.get('passed_count', 0)}/{gate_a.get('total', 0)})",
        f"- **Gate B (Stage 3 Native Readback)**: `{'PASS' if gate_b.get('passed') else 'FAIL'}` (verified={gate_b.get('total_verified', 0)})",
        f"- **Gate C (Cloud Audit & Zero Memory Fallback)**: `{'PASS' if gate_c.get('passed') else 'FAIL'}` (data_access={gate_c.get('data_access_count', 0)}, bridge_audit={gate_c.get('bridge_audit_count', 0)})",
        "",
        "## Gate A Results",
        "| Cohort | Status | Duration (s) | Checks | Error |",
        "|---|---|---|---|---|",
    ]
    for r in gate_a.get("results") or []:
        checks_str = ", ".join(r.get("checks") or [])
        err_str = str(r.get("error") or "").replace("\n", " ")[:160]
        lines.append(
            f"| `{r.get('cohort_id')}` | `{r.get('status')}` | {r.get('duration_seconds', 0)} | {checks_str} | {err_str} |"
        )
    if gate_b.get("errors"):
        lines.extend(["", "## Gate B Errors", *[f"- {e}" for e in gate_b["errors"]]])
    if gate_c.get("errors"):
        lines.extend(["", "## Gate C Errors", *[f"- {e}" for e in gate_c["errors"]]])
    return "\n".join(lines) + "\n"


def write_reports(
    report: dict[str, Any], *, reports_dir: Path | None = None
) -> tuple[Path, Path]:
    out_dir = resolve_reports_dir(reports_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    run_id = report["run_id"]
    json_path = out_dir / f"cohort-report-{run_id}.json"
    md_path = out_dir / f"cohort-report-{run_id}.md"

    sanitized_json = redact_secrets(json.dumps(report, indent=2))
    sanitized_md = redact_secrets(render_markdown_report(report))
    json_path.write_text(sanitized_json, encoding="utf-8")
    md_path.write_text(sanitized_md, encoding="utf-8")
    return md_path, json_path


def verify_cohort(
    *,
    run_ctx: RunContext,
    state_file: Path | None = None,
    reports_dir: Path | None = None,
    allow_local_c14: bool = False,
) -> dict[str, Any]:
    target_state = resolve_state_file(run_ctx.run_id, state_file)
    if not target_state.is_file():
        raise FileNotFoundError(
            f"Live cohort state file not found at {target_state}; run cohort-up first"
        )
    state = json.loads(target_state.read_text(encoding="utf-8"))
    service_urls = dict(state.get("service_urls") or {})
    if not service_urls:
        raise RuntimeError(f"State file {target_state} contains empty service_urls")

    catalog = load_catalog(run_ctx.catalog_path, cohort_filter=run_ctx.cohort_ids_raw)

    with BridgeProxyPool(service_urls) as proxies:
        gate_a_res, evidence = run_gate_a(
            run_ctx=run_ctx,
            catalog=catalog,
            state=state,
            proxies=proxies,
            allow_local_c14=allow_local_c14,
        )

    gate_b_res = run_gate_b(run_ctx=run_ctx, state=state, evidence=evidence)
    gate_c_res = run_gate_c(run_ctx=run_ctx, state=state, evidence=evidence)

    overall_passed = bool(
        gate_a_res.get("passed") and gate_b_res.get("passed") and gate_c_res.get("passed")
    )
    report = {
        "schemaVersion": "1.0",
        "run_id": run_ctx.run_id,
        "project_id": run_ctx.project_id,
        "region": run_ctx.region,
        "image_tag": state.get("image_tag", ""),
        "verified_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "passed": overall_passed,
        "gate_a": gate_a_res,
        "gate_b": gate_b_res,
        "gate_c": gate_c_res,
    }
    md_path, json_path = write_reports(report, reports_dir=reports_dir)
    report["report_files"] = {"markdown": str(md_path), "json": str(json_path)}
    return report


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="cohort-verify",
        description="Run Gate A, Gate B, and Gate C against live Layer 3 cohort stack.",
    )
    parser.add_argument("--project-id", default=None)
    parser.add_argument("--region", default=None)
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--cohorts", default=None)
    parser.add_argument("--state-file", type=Path, default=None)
    parser.add_argument("--reports-dir", type=Path, default=None)
    parser.add_argument(
        "--allow-local-c14",
        action="store_true",
        default=os.environ.get("ALLOW_LOCAL_C14", "").lower() in ("1", "true", "yes"),
    )
    args = parser.parse_args(list(argv) if argv is not None else None)

    try:
        rid = resolve_run_id(args.run_id)
        ctx = build_run_context(
            project_id=args.project_id,
            region=args.region,
            run_id=rid,
            cohort_ids=args.cohorts,
        )
        report = verify_cohort(
            run_ctx=ctx,
            state_file=args.state_file,
            reports_dir=args.reports_dir,
            allow_local_c14=args.allow_local_c14,
        )
    except (RunnerValidationError, FileNotFoundError, RuntimeError, ValueError) as exc:
        sys.stderr.write(f"ERROR: {redact_secrets(str(exc))}\n")
        return 1

    print(render_markdown_report(report))
    return 0 if report.get("passed") else 1


if __name__ == "__main__":
    raise SystemExit(main())
