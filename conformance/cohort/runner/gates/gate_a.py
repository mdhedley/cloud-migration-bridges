"""Gate A: Stage 1 Zero-Code Cohort Apps (C-01..C-14) + Live E2E Execution."""

from __future__ import annotations

import shutil
import subprocess
import sys
import time
from pathlib import Path
from typing import Any, Callable, Sequence

from ..adapters import ADAPTERS, AdapterContext, AdapterResult, GateEvidence
from ..catalog import CatalogValidationError, CohortCatalog, CohortEntry, clone_cohort_entry
from ..cli import RunContext, RunnerValidationError, parse_cohort_filter, redact_secrets, runner_temp_dir
from ..proxy import BridgeProxyPool

sys.dont_write_bytecode = True


def _free_gib(path: Path) -> float:
    probe = path if path.exists() else Path("/")
    try:
        return shutil.disk_usage(probe).free / (1024**3)
    except OSError:
        return -1.0


def summarize_gate_a(
    results: Sequence[AdapterResult],
    *,
    aborted_error: str = "",
) -> dict[str, Any]:
    passed = sum(1 for r in results if r.status == "PASS")
    failed = sum(1 for r in results if r.status != "PASS")
    is_passed = failed == 0 and passed > 0 and not aborted_error
    summary: dict[str, Any] = {
        "gate": "A",
        "status": "ABORTED" if aborted_error else ("PASS" if is_passed else "FAIL"),
        "passed": is_passed,
        "total": len(results),
        "passed_count": passed,
        "failed_count": failed,
        "results": [
            {
                "cohort_id": r.cohort_id,
                "status": r.status,
                "duration_seconds": r.duration_seconds,
                "checks": r.checks,
                "error": redact_secrets(r.error),
                "details": r.details,
            }
            for r in results
        ],
    }
    if aborted_error:
        summary["error"] = redact_secrets(aborted_error)
    return summary


def run_gate_a(
    *,
    run_ctx: RunContext,
    catalog: CohortCatalog,
    state: dict[str, Any],
    proxies: BridgeProxyPool,
    allow_local_c14: bool = False,
    checkout_root: Path | None = None,
    clone_fn: Callable[..., Any] | None = None,
    evidence: GateEvidence | None = None,
    results_out: list[AdapterResult] | None = None,
    on_cohort_complete: Callable[[AdapterResult, list[AdapterResult], GateEvidence], None] | None = None,
) -> tuple[dict[str, Any], GateEvidence]:
    """Clone pinned commits for selected cohorts and run C-01..C-14 adapters against live proxies."""
    selected_ids = parse_cohort_filter(run_ctx.cohort_ids_raw)
    selected_entries: list[CohortEntry] = catalog.select(selected_ids)

    work_dir = checkout_root or (runner_temp_dir() / f"cohort-checkouts-{run_ctx.run_id}")
    work_dir.mkdir(parents=True, exist_ok=True)
    cloner = clone_fn or clone_cohort_entry

    gate_evidence = evidence if evidence is not None else GateEvidence()
    results: list[AdapterResult] = []

    def _record_and_log(res: AdapterResult) -> None:
        results.append(res)
        if results_out is not None:
            results_out.append(res)
        if res.status == "PASS":
            print(
                f"[gate-a] Result {res.cohort_id}: PASS "
                f"duration={res.duration_seconds:.2f}s checks={len(res.checks)}",
                flush=True,
            )
        else:
            err_preview = redact_secrets(res.error or "")[:300]
            print(
                f"[gate-a] Result {res.cohort_id}: FAIL "
                f"duration={res.duration_seconds:.2f}s error={err_preview}",
                flush=True,
            )
        if on_cohort_complete is not None:
            on_cohort_complete(res, results, gate_evidence)

    try:
        for entry in selected_entries:
            cohort_dir = work_dir / entry.cohort_id
            print(
                f"[gate-a] Starting {entry.cohort_id} "
                f"(free: /={_free_gib(Path('/')):.2f} GiB, runner_temp={_free_gib(work_dir):.2f} GiB)",
                flush=True,
            )
            t0 = time.monotonic()
            try:
                try:
                    checkout = cloner(
                        entry,
                        work_dir,
                        repo_root=run_ctx.repo_root,
                        allow_local_c14=allow_local_c14,
                    )
                except (
                    CatalogValidationError,
                    RunnerValidationError,
                    OSError,
                    subprocess.SubprocessError,
                ) as exc:
                    _record_and_log(
                        AdapterResult(
                            cohort_id=entry.cohort_id,
                            status="FAIL",
                            duration_seconds=round(time.monotonic() - t0, 3),
                            checks=[],
                            error=redact_secrets(f"{type(exc).__name__}: {exc}"),
                        )
                    )
                    continue

                adapter_fn = ADAPTERS.get(entry.cohort_id)
                if adapter_fn is None:
                    _record_and_log(
                        AdapterResult(
                            cohort_id=entry.cohort_id,
                            status="FAIL",
                            duration_seconds=round(time.monotonic() - t0, 3),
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
                    evidence=gate_evidence,
                    allow_local_c14=allow_local_c14,
                )
                try:
                    res = adapter_fn(actx)
                except Exception as exc:
                    abort_res = AdapterResult(
                        cohort_id=entry.cohort_id,
                        status="FAIL",
                        duration_seconds=round(time.monotonic() - t0, 3),
                        checks=[],
                        error=redact_secrets(f"{type(exc).__name__}: {exc}"),
                    )
                    results.append(abort_res)
                    if results_out is not None:
                        results_out.append(abort_res)
                    print(
                        f"[gate-a] Result {entry.cohort_id}: FAIL (unhandled) "
                        f"duration={abort_res.duration_seconds:.2f}s error={abort_res.error[:300]}",
                        flush=True,
                    )
                    if on_cohort_complete is not None:
                        on_cohort_complete(abort_res, results, gate_evidence)
                    raise
                _record_and_log(res)
            finally:
                shutil.rmtree(cohort_dir, ignore_errors=True)
                print(
                    f"[gate-a] Cleaned {entry.cohort_id} "
                    f"(free: /={_free_gib(Path('/')):.2f} GiB, runner_temp={_free_gib(work_dir):.2f} GiB)",
                    flush=True,
                )
    finally:
        if checkout_root is None:
            shutil.rmtree(work_dir, ignore_errors=True)

    return summarize_gate_a(results), gate_evidence
