"""Cohort catalog parser, license firewall, SHA pin validator, and git cloner.

Supports:
- Both string and structured-object `companionRepositories` schemas.
- `licenseFile` verification (e.g. C-12 `dotnet/EntityFramework.Docs` `LICENSE-CODE` MIT).
- `GITHUB_TOKEN` auth header injection for private repos (C-14) with zero token leaks.
- `--allow-local-c14` for pre-merge checks against local repo checkout.
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import re
import shutil
import subprocess
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Sequence

from .cli import (
    CATALOG_PATH_DEFAULT,
    REPO_ROOT_DEFAULT,
    SHA40_PATTERN,
    RunnerValidationError,
    parse_cohort_filter,
    redact_secrets,
    runner_temp_dir,
)

sys.dont_write_bytecode = True

DISALLOWED_LICENSES: frozenset[str] = frozenset(
    {"AGPL-3.0", "AGPL-3.0-only", "SSPL-1.0", "BSL-1.1", "CC-BY-4.0", "PROPRIETARY", "GPL-3.0"}
)


class CatalogValidationError(RunnerValidationError):
    """Raised when cohort-catalog.json fails pin, license, or policy checks."""


@dataclass(frozen=True)
class CompanionRepo:
    repository: str
    pinned_commit: str
    spdx_license: str
    license_file: str | None = None
    subpaths: tuple[str, ...] = ()


@dataclass(frozen=True)
class CohortEntry:
    cohort_id: str
    name: str
    repository: str
    pinned_commit: str
    subpaths: tuple[str, ...]
    spdx_license: str
    languages: tuple[str, ...]
    bridges_covered: tuple[str, ...]
    verifies: tuple[str, ...]
    license_file: str | None = None
    companions: tuple[CompanionRepo, ...] = ()


@dataclass(frozen=True)
class FinOpsPolicy:
    max_spanner_pus: int
    max_bigtable_nodes: int
    resource_ttl_seconds: int
    reaper_cron_minutes: int
    hard_monthly_budget_usd: float
    require_pinned_commit_sha: bool


@dataclass(frozen=True)
class CohortCatalog:
    catalog_version: str
    allowed_licenses: frozenset[str]
    finops_policy: FinOpsPolicy
    cohorts: tuple[CohortEntry, ...]

    def select(self, cohort_ids: Sequence[str] | None) -> list[CohortEntry]:
        if cohort_ids is None:
            return list(self.cohorts)
        by_id = {c.cohort_id: c for c in self.cohorts}
        selected: list[CohortEntry] = []
        for cid in cohort_ids:
            if cid not in by_id:
                raise CatalogValidationError(
                    f"Unknown cohort ID {cid!r}; available: {sorted(by_id.keys())}"
                )
            selected.append(by_id[cid])
        return selected

    def active_bridges(self, cohort_ids: Sequence[str] | None) -> list[str]:
        seen: set[str] = set()
        ordered: list[str] = []
        for c in self.select(cohort_ids):
            for b in c.bridges_covered:
                if b not in seen:
                    seen.add(b)
                    ordered.append(b)
        return ordered


@dataclass
class ClonedCohortCheckout:
    cohort_id: str
    primary_dir: Path
    companion_dirs: dict[str, Path] = field(default_factory=dict)


def _validate_sha(sha: str, label: str, required: bool) -> str:
    cleaned = str(sha or "").strip()
    if not cleaned:
        if required:
            raise CatalogValidationError(f"Missing required pinnedCommit SHA for {label}")
        return ""
    if not SHA40_PATTERN.fullmatch(cleaned):
        raise CatalogValidationError(
            f"Invalid pinnedCommit SHA for {label}: {cleaned!r} (expected 40 lowercase hex chars)"
        )
    return cleaned


def _validate_license(
    spdx_license: str,
    allowed_licenses: frozenset[str],
    label: str,
    license_file: str | None = None,
) -> str:
    lic = str(spdx_license or "").strip()
    if not lic:
        raise CatalogValidationError(f"Missing spdxLicense for {label}")
    if lic in DISALLOWED_LICENSES or lic not in allowed_licenses:
        raise CatalogValidationError(
            f"Disallowed spdxLicense {lic!r} for {label}; allowed={sorted(allowed_licenses)}"
        )
    if license_file is not None and not str(license_file).strip():
        raise CatalogValidationError(f"Empty licenseFile specified for {label}")
    return lic


def load_catalog(
    catalog_path: Path = CATALOG_PATH_DEFAULT,
    *,
    cohort_filter: str | None = None,
    enforce_pins: bool | None = None,
) -> CohortCatalog:
    if not catalog_path.is_file():
        raise CatalogValidationError(f"Cohort catalog file not found: {catalog_path}")
    try:
        doc = json.loads(catalog_path.read_text(encoding="utf-8"))
    except Exception as exc:
        raise CatalogValidationError(f"Invalid JSON in {catalog_path}: {exc}") from exc

    allowed = frozenset(str(x).strip() for x in (doc.get("allowedLicenses") or []) if str(x).strip())
    if not allowed:
        raise CatalogValidationError("allowedLicenses must be non-empty")

    fp_raw = doc.get("finopsPolicy") or {}
    require_pin = (
        bool(fp_raw.get("requirePinnedCommitSha", True))
        if enforce_pins is None
        else bool(enforce_pins)
    )
    finops = FinOpsPolicy(
        max_spanner_pus=int(fp_raw.get("maxSpannerProcessingUnits", 100)),
        max_bigtable_nodes=int(fp_raw.get("maxBigtableNodesEphemeral", 1)),
        resource_ttl_seconds=int(fp_raw.get("resourceTtlSeconds", 2700)),
        reaper_cron_minutes=int(fp_raw.get("reaperCronMinutes", 30)),
        hard_monthly_budget_usd=float(fp_raw.get("hardMonthlyBudgetKillSwitchUsd", 25.0)),
        require_pinned_commit_sha=require_pin,
    )
    if finops.max_spanner_pus > 100:
        raise CatalogValidationError(f"maxSpannerProcessingUnits={finops.max_spanner_pus} > 100")
    if finops.max_bigtable_nodes > 1:
        raise CatalogValidationError(f"maxBigtableNodesEphemeral={finops.max_bigtable_nodes} > 1")
    if finops.resource_ttl_seconds > 3600:
        raise CatalogValidationError(f"resourceTtlSeconds={finops.resource_ttl_seconds} > 3600")
    if finops.hard_monthly_budget_usd > 25.0:
        raise CatalogValidationError(
            f"hardMonthlyBudgetKillSwitchUsd={finops.hard_monthly_budget_usd} > 25.0"
        )

    apps = doc.get("cohortApplications")
    if not isinstance(apps, list) or not apps:
        raise CatalogValidationError("cohortApplications must be a non-empty list")

    selected_ids = parse_cohort_filter(cohort_filter) if cohort_filter is not None else None
    selected_set = set(selected_ids) if selected_ids is not None else None

    entries: list[CohortEntry] = []
    seen_ids: set[str] = set()
    for raw in apps:
        if not isinstance(raw, dict):
            raise CatalogValidationError(f"Invalid cohort entry: {raw!r}")
        cid = str(raw.get("cohortId", "")).strip()
        if not cid:
            raise CatalogValidationError("Cohort entry missing cohortId")
        if cid in seen_ids:
            raise CatalogValidationError(f"Duplicate cohortId: {cid}")
        seen_ids.add(cid)

        should_validate = selected_set is None or cid in selected_set
        repo_url = str(raw.get("repository", "")).strip()
        if not repo_url.startswith("https://"):
            raise CatalogValidationError(f"{cid}: repository must use https://, got {repo_url!r}")

        primary_lic_file = raw.get("licenseFile")
        if should_validate:
            primary_sha = _validate_sha(
                raw.get("pinnedCommit", ""), f"{cid} ({repo_url})", require_pin
            )
            primary_lic = _validate_license(
                raw.get("spdxLicense", ""),
                allowed,
                f"{cid} ({repo_url})",
                license_file=primary_lic_file,
            )
        else:
            primary_sha = str(raw.get("pinnedCommit", "")).strip()
            primary_lic = str(raw.get("spdxLicense", "")).strip()

        subpaths = tuple(str(s).strip() for s in (raw.get("subpaths") or []) if str(s).strip())
        if not subpaths:
            raise CatalogValidationError(f"{cid}: subpaths must be non-empty")

        companion_pins_map = raw.get("pinnedCompanionCommits") or {}
        companions: list[CompanionRepo] = []
        for comp in raw.get("companionRepositories") or []:
            if isinstance(comp, str):
                c_url = comp.strip()
                c_pin_raw = companion_pins_map.get(c_url, "")
                c_lic_raw = primary_lic
                c_lic_file = None
                c_subpaths: tuple[str, ...] = ()
            elif isinstance(comp, dict):
                c_url = str(comp.get("repository", "")).strip()
                c_pin_raw = comp.get("pinnedCommit", "") or companion_pins_map.get(c_url, "")
                c_lic_raw = comp.get("spdxLicense", primary_lic)
                c_lic_file = comp.get("licenseFile")
                c_subpaths = tuple(
                    str(s).strip() for s in (comp.get("subpaths") or []) if str(s).strip()
                )
            else:
                raise CatalogValidationError(f"{cid}: invalid companion entry {comp!r}")

            if not c_url.startswith("https://"):
                raise CatalogValidationError(f"{cid}: companion URL must use https://, got {c_url!r}")

            if should_validate:
                c_sha = _validate_sha(c_pin_raw, f"{cid} companion {c_url}", require_pin)
                c_lic = _validate_license(
                    c_lic_raw,
                    allowed,
                    f"{cid} companion {c_url}",
                    license_file=c_lic_file,
                )
            else:
                c_sha = str(c_pin_raw).strip()
                c_lic = str(c_lic_raw).strip()

            companions.append(
                CompanionRepo(
                    repository=c_url,
                    pinned_commit=c_sha,
                    spdx_license=c_lic,
                    license_file=str(c_lic_file).strip() if c_lic_file else None,
                    subpaths=c_subpaths,
                )
            )

        entries.append(
            CohortEntry(
                cohort_id=cid,
                name=str(raw.get("name", "")).strip(),
                repository=repo_url,
                pinned_commit=primary_sha,
                subpaths=subpaths,
                spdx_license=primary_lic,
                languages=tuple(str(x).strip() for x in (raw.get("languages") or [])),
                bridges_covered=tuple(str(x).strip() for x in (raw.get("bridgesCovered") or [])),
                verifies=tuple(str(x).strip() for x in (raw.get("verifies") or [])),
                license_file=str(primary_lic_file).strip() if primary_lic_file else None,
                companions=tuple(companions),
            )
        )

    catalog = CohortCatalog(
        catalog_version=str(doc.get("catalogVersion", "")).strip(),
        allowed_licenses=allowed,
        finops_policy=finops,
        cohorts=tuple(entries),
    )
    if selected_ids is not None:
        catalog.select(selected_ids)
    return catalog


def verify_subpaths_exist(repo_dir: Path, subpaths: Sequence[str], label: str) -> None:
    for sp in subpaths:
        rel = sp.strip()
        target = repo_dir if rel in ("", ".") else (repo_dir / rel)
        if not target.exists():
            raise CatalogValidationError(
                f"{label}: declared subpath {sp!r} does not exist at {target}"
            )


def verify_license_file_on_disk(repo_dir: Path, spdx_license: str, license_file: str | None, label: str) -> None:
    if not license_file:
        return
    lf_path = repo_dir / license_file
    if not lf_path.is_file():
        raise CatalogValidationError(
            f"{label}: declared licenseFile {license_file!r} missing at {lf_path}"
        )
    text = lf_path.read_text(encoding="utf-8", errors="replace")
    if spdx_license == "MIT" and "MIT License" not in text and "Permission is hereby granted, free of charge" not in text:
        raise CatalogValidationError(
            f"{label}: licenseFile {license_file!r} does not contain MIT license text"
        )
    if spdx_license == "Apache-2.0" and "Apache License" not in text:
        raise CatalogValidationError(
            f"{label}: licenseFile {license_file!r} does not contain Apache-2.0 license text"
        )


def _github_auth_git_args(repo_url: str, github_token: str | None) -> list[str]:
    if not github_token or not repo_url.startswith("https://github.com/"):
        return []
    basic = base64.b64encode(f"x-access-token:{github_token}".encode("utf-8")).decode("ascii")
    return ["-c", f"http.https://github.com/.extraheader=AUTHORIZATION: basic {basic}"]


def clone_pinned_repository(
    repo_url: str,
    pinned_commit: str,
    dest_dir: Path,
    *,
    github_token: str | None = None,
    subpaths: Sequence[str] = (),
    spdx_license: str = "",
    license_file: str | None = None,
    label: str = "",
    run_cmd: Callable[..., subprocess.CompletedProcess[str]] | None = None,
) -> Path:
    """Clone exact immutable pinned_commit into dest_dir using shallow fetch + HEAD verify."""
    _validate_sha(pinned_commit, label or repo_url, required=True)
    exec_fn = run_cmd or subprocess.run
    if dest_dir.exists():
        shutil.rmtree(dest_dir)
    dest_dir.mkdir(parents=True, exist_ok=True)

    token = (github_token if github_token is not None else os.environ.get("GITHUB_TOKEN", "")).strip()
    auth_args = _github_auth_git_args(repo_url, token)
    git_env = {**os.environ, "GIT_TERMINAL_PROMPT": "0"}
    remote_url = repo_url if repo_url.endswith(".git") else f"{repo_url}.git"

    def _run_git(args: list[str], *, timeout: int = 300) -> subprocess.CompletedProcess[str]:
        proc = exec_fn(
            ["git", *args],
            cwd=str(dest_dir),
            env=git_env,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
        if proc.returncode != 0:
            sanitized_args: list[str] = []
            skip_next = False
            for idx, arg in enumerate(args):
                if skip_next:
                    skip_next = False
                    continue
                if arg == "-c" and idx + 1 < len(args) and "extraheader" in args[idx + 1]:
                    skip_next = True
                    continue
                if "extraheader" in arg:
                    continue
                sanitized_args.append(arg)
            err_msg = redact_secrets(
                f"git {' '.join(sanitized_args)} failed "
                f"for {repo_url}@{pinned_commit}: {proc.stderr or proc.stdout}",
                extra_secrets=[token],
            )
            raise CatalogValidationError(err_msg)
        return proc

    _run_git(["init", "-q"])
    _run_git(["remote", "add", "origin", remote_url])
    try:
        _run_git(
            [*auth_args, "fetch", "--filter=blob:none", "--depth", "1", "origin", pinned_commit],
            timeout=300,
        )
        _run_git([*auth_args, "checkout", "-q", "FETCH_HEAD"], timeout=300)
    except CatalogValidationError:
        shutil.rmtree(dest_dir / ".git", ignore_errors=True)
        _run_git(["init", "-q"])
        _run_git(["remote", "add", "origin", remote_url])
        _run_git(
            [*auth_args, "fetch", "--no-filter", "--depth", "1", "origin", pinned_commit],
            timeout=300,
        )
        _run_git([*auth_args, "checkout", "-q", "FETCH_HEAD"], timeout=300)

    head_proc = _run_git(["rev-parse", "HEAD"])
    actual_head = head_proc.stdout.strip().lower()
    if actual_head != pinned_commit:
        raise CatalogValidationError(
            f"{label or repo_url}: expected HEAD {pinned_commit}, got {actual_head!r}"
        )

    verify_subpaths_exist(dest_dir, subpaths, label or repo_url)
    verify_license_file_on_disk(dest_dir, spdx_license, license_file, label or repo_url)
    shutil.rmtree(dest_dir / ".git", ignore_errors=True)
    return dest_dir


def clone_cohort_entry(
    entry: CohortEntry,
    workspace_dir: Path,
    *,
    repo_root: Path = REPO_ROOT_DEFAULT,
    allow_local_c14: bool = False,
    github_token: str | None = None,
    run_cmd: Callable[..., subprocess.CompletedProcess[str]] | None = None,
) -> ClonedCohortCheckout:
    """Clone primary + all companion repositories for entry into workspace_dir."""
    cohort_dir = workspace_dir / entry.cohort_id
    cohort_dir.mkdir(parents=True, exist_ok=True)
    primary_dest = cohort_dir / "primary"

    if entry.cohort_id == "C-14" and allow_local_c14:
        verify_subpaths_exist(repo_root, entry.subpaths, f"{entry.cohort_id} (local)")
        verify_license_file_on_disk(
            repo_root, entry.spdx_license, entry.license_file, f"{entry.cohort_id} (local)"
        )
        primary_path = repo_root
    else:
        primary_path = clone_pinned_repository(
            entry.repository,
            entry.pinned_commit,
            primary_dest,
            github_token=github_token,
            subpaths=entry.subpaths,
            spdx_license=entry.spdx_license,
            license_file=entry.license_file,
            label=f"{entry.cohort_id} primary",
            run_cmd=run_cmd,
        )

    comp_dirs: dict[str, Path] = {}
    for idx, comp in enumerate(entry.companions):
        slug = re.sub(r"[^a-z0-9_-]+", "-", comp.repository.rstrip("/").split("/")[-1].lower())
        comp_dest = cohort_dir / f"companion-{idx}-{slug}"
        comp_path = clone_pinned_repository(
            comp.repository,
            comp.pinned_commit,
            comp_dest,
            github_token=github_token,
            subpaths=comp.subpaths,
            spdx_license=comp.spdx_license,
            license_file=comp.license_file,
            label=f"{entry.cohort_id} companion {comp.repository}",
            run_cmd=run_cmd,
        )
        comp_dirs[comp.repository] = comp_path

    return ClonedCohortCheckout(
        cohort_id=entry.cohort_id,
        primary_dir=primary_path,
        companion_dirs=comp_dirs,
    )


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="cohort-catalog",
        description="Validate and optionally clone Layer 3 cohort repositories.",
    )
    parser.add_argument("--catalog", type=Path, default=CATALOG_PATH_DEFAULT)
    parser.add_argument("--cohorts", default=os.environ.get("COHORT_IDS", "all"))
    parser.add_argument("--validate-only", action="store_true")
    parser.add_argument("--clone-dir", type=Path, default=None)
    parser.add_argument(
        "--allow-local-c14",
        action="store_true",
        default=os.environ.get("ALLOW_LOCAL_C14", "").lower() in ("1", "true", "yes"),
    )
    args = parser.parse_args(list(argv) if argv is not None else None)

    try:
        selected_ids = parse_cohort_filter(args.cohorts)
        cat = load_catalog(args.catalog, cohort_filter=args.cohorts)
        selected = cat.select(selected_ids)
        bridges = cat.active_bridges(selected_ids)
    except (RunnerValidationError, ValueError) as exc:
        sys.stderr.write(f"ERROR: {redact_secrets(str(exc))}\n")
        return 1

    print(
        f"Catalog {cat.catalog_version} valid: {len(selected)} cohort(s), "
        f"{len(bridges)} active bridge(s), requirePinnedCommitSha={cat.finops_policy.require_pinned_commit_sha}"
    )

    if args.validate_only:
        return 0

    clone_root = args.clone_dir or (runner_temp_dir() / "cohort-checkouts")
    try:
        for entry in selected:
            res = clone_cohort_entry(
                entry,
                clone_root,
                allow_local_c14=args.allow_local_c14,
            )
            print(f"[CLONED] {entry.cohort_id}: {res.primary_dir} (+{len(res.companion_dirs)} companions)")
    except (RunnerValidationError, ValueError) as exc:
        sys.stderr.write(f"ERROR: {redact_secrets(str(exc))}\n")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
