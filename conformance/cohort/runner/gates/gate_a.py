"""Gate A: Stage 1 Zero-Code Cohort Apps (C-01..C-14) + Live E2E Execution."""

from __future__ import annotations

import shutil
import sys
from pathlib import Path
from typing import Any, Callable

from ..adapters import ADAPTERS, AdapterContext, AdapterResult, GateEvidence
from ..catalog import CohortCatalog, CohortEntry, clone_cohort_entry
from ..cli import RunContext, parse_cohort_filter, runner_temp_dir
from ..proxy import BridgeProxyPool

sys.dont_write_bytecode = True


def _free_gib(path: Path) -> float:
    probe = path if path.exists() else Path("/")
    try:
        return shutil.disk_usage(probe).free / (1024**3)
    except OSError:
        return -1.0


def run_gate_a(
    *,
    run_ctx: RunContext,
    catalog: CohortCatalog,
    state: dict[str, Any],
    proxies: BridgeProxyPool,
    allow_local_c14: bool = False,
    checkout_root: Path | None = None,
    clone_fn: Callable[..., Any] | None = None,
) -> tuple[dict[str, Any], GateEvidence]:
    """Clone pinned commits for selected cohorts and run C-01..C-14 adapters against live proxies."""
    selected_ids = parse_cohort_filter(run_ctx.cohort_ids_raw)
    selected_entries: list[CohortEntry] = catalog.select(selected_ids)

    work_dir = checkout_root or (runner_temp_dir() / f"cohort-checkouts-{run_ctx.run_id}")
    work_dir.mkdir(parents=True, exist_ok=True)
    cloner = clone_fn or clone_cohort_entry

    evidence = GateEvidence()
    results: list[AdapterResult] = []
    try:
        for entry in selected_entries:
            cohort_dir = work_dir / entry.cohort_id
            print(
                f"[gate-a] Starting {entry.cohort_id} "
                f"(free: /={_free_gib(Path('/')):.2f} GiB, runner_temp={_free_gib(work_dir):.2f} GiB)"
            )
            try:
                checkout = cloner(
                    entry,
                    work_dir,
                    repo_root=run_ctx.repo_root,
                    allow_local_c14=allow_local_c14,
                )
                adapter_fn = ADAPTERS.get(entry.cohort_id)
                if adapter_fn is None:
                    results.append(
                        AdapterResult(
                            cohort_id=entry.cohort_id,
                            status="FAIL",
                            duration_seconds=0.0,
                            error=f"No adapter registered for {entry.cohort_id}",
                        )
                    )
                    continue

                actx = AdapterContext(
                    run_ctx=run_ctx,
                    entry=entry,
                    checkout=checkout,
                    proxies=proxies,
                    state=state,
                    evidence=evidence,
                    allow_local_c14=allow_local_c14,
                )
                results.append(adapter_fn(actx))
            finally:
                shutil.rmtree(cohort_dir, ignore_errors=True)
                print(
                    f"[gate-a] Cleaned {entry.cohort_id} "
                    f"(free: /={_free_gib(Path('/')):.2f} GiB, runner_temp={_free_gib(work_dir):.2f} GiB)"
                )
    finally:
        if checkout_root is None:
            shutil.rmtree(work_dir, ignore_errors=True)

    passed = sum(1 for r in results if r.status == "PASS")
    failed = sum(1 for r in results if r.status != "PASS")
    summary = {
        "gate": "A",
        "passed": failed == 0 and passed > 0,
        "total": len(results),
        "passed_count": passed,
        "failed_count": failed,
        "results": [
            {
                "cohort_id": r.cohort_id,
                "status": r.status,
                "duration_seconds": r.duration_seconds,
                "checks": r.checks,
                "error": r.error,
                "details": r.details,
            }
            for r in results
        ],
    }
    return summary, evidence
