"""Shared configuration, validation, and CLI entrypoint for Layer 3 cohort runner.

Pure Python 3.12 stdlib only so PR CI hermetic tests run with zero installs.
"""

from __future__ import annotations

import argparse
import os
import re
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable, Sequence

sys.dont_write_bytecode = True

REPO_ROOT_DEFAULT = Path(__file__).resolve().parents[3]
CATALOG_PATH_DEFAULT = REPO_ROOT_DEFAULT / "conformance" / "cohort" / "cohort-catalog.json"
TERRAFORM_DIR_DEFAULT = REPO_ROOT_DEFAULT / "conformance" / "cohort" / "terraform"

RUN_ID_PATTERN = re.compile(r"^[a-z0-9](?:[a-z0-9-]{2,30}[a-z0-9])$")
GCP_PROJECT_PATTERN = re.compile(r"^[a-z][a-z0-9-]{4,29}$")
GCP_REGION_PATTERN = re.compile(r"^[a-z]+-[a-z0-9-]+[0-9]$")
SHA40_PATTERN = re.compile(r"^[0-9a-f]{40}$")

MAX_TTL_SECONDS = 3600
DEFAULT_TTL_SECONDS = 2700

CANONICAL_BRIDGES: tuple[str, ...] = (
    "serverless-runtime-shims",
    "aws-dynamodb",
    "azure-cosmos-nosql",
    "aws-sqs-sns",
    "azure-servicebus-queues",
    "aws-eventbridge",
    "azure-eventgrid",
    "aws-kinesis",
    "azure-eventhubs",
    "azure-blob-storage",
    "aws-s3-advanced",
    "secrets-config-kms",
    "genai-bedrock-aoai",
    "workflows-stepfunctions",
    "identity-cognito-entra",
)

NOSQL_MULTI_BACKEND_BRIDGES: frozenset[str] = frozenset(
    {"aws-dynamodb", "azure-cosmos-nosql"}
)


class RunnerValidationError(ValueError):
    """Raised when runner CLI arguments or environment parameters are invalid."""


def runner_temp_dir() -> Path:
    raw = os.environ.get("RUNNER_TEMP", "").strip()
    if raw:
        return Path(raw)
    return Path("/tmp")


def resolve_state_file(run_id: str, state_file: str | Path | None = None) -> Path:
    if state_file is not None and str(state_file).strip():
        return Path(state_file)
    return runner_temp_dir() / f"cohort-state-{run_id}.json"


def resolve_reports_dir(reports_dir: str | Path | None = None) -> Path:
    if reports_dir is not None and str(reports_dir).strip():
        return Path(reports_dir)
    return runner_temp_dir() / "cohort-reports"


def validate_run_id(raw: str) -> str:
    """Strictly validate RUN_ID matches ^[a-z0-9-]{4,32}$ without leading/trailing '-'."""
    cleaned = str(raw or "").strip()
    if not cleaned:
        raise RunnerValidationError("RUN_ID must not be empty")
    if len(cleaned) < 4 or len(cleaned) > 32:
        raise RunnerValidationError(
            f"RUN_ID must be 4..32 characters, got length {len(cleaned)} ({cleaned!r})"
        )
    if not RUN_ID_PATTERN.fullmatch(cleaned):
        raise RunnerValidationError(
            f"RUN_ID must match ^[a-z0-9-]{{4,32}}$ (no leading/trailing '-'), got {cleaned!r}"
        )
    return cleaned


def resolve_run_id(raw: str | None = None, *, now: int | None = None) -> str:
    candidate = (raw or os.environ.get("RUN_ID", "")).strip()
    if not candidate:
        gh_run = os.environ.get("GITHUB_RUN_ID", "").strip()
        gh_attempt = os.environ.get("GITHUB_RUN_ATTEMPT", "").strip()
        if gh_run and gh_run.isdigit():
            suffix = f"-{gh_attempt}" if gh_attempt.isdigit() else ""
            candidate = f"gh-{gh_run}{suffix}"[:32].rstrip("-")
        else:
            ts = int(now if now is not None else time.time())
            candidate = f"local-{ts}"
    return validate_run_id(candidate)


def validate_ttl_seconds(raw: str | int | None, default: int = DEFAULT_TTL_SECONDS) -> int:
    if raw is None or str(raw).strip() == "":
        return default
    if isinstance(raw, bool):
        raise RunnerValidationError(f"TTL_SECONDS must be an integer, got {raw!r}")
    text = str(raw).strip()
    if not text.isascii() or not text.isdigit():
        raise RunnerValidationError(f"TTL_SECONDS must be a positive integer, got {raw!r}")
    ttl = int(text)
    if ttl <= 0 or ttl > MAX_TTL_SECONDS:
        raise RunnerValidationError(
            f"TTL_SECONDS must be in [1, {MAX_TTL_SECONDS}], got {ttl}"
        )
    return ttl


def validate_expires_epoch(
    raw: str | int | None,
    *,
    ttl_seconds: int = DEFAULT_TTL_SECONDS,
    now: int | None = None,
) -> int:
    """Validate numeric Unix epoch > now (explicitly rejects ISO-8601 strings)."""
    cur_now = int(now if now is not None else time.time())
    if raw is None or str(raw).strip() == "":
        ttl = validate_ttl_seconds(ttl_seconds)
        return cur_now + ttl
    if isinstance(raw, bool):
        raise RunnerValidationError(f"EXPIRES_EPOCH must be a numeric Unix epoch, got {raw!r}")
    text = str(raw).strip()
    if not text.isascii() or not text.isdigit():
        raise RunnerValidationError(
            f"EXPIRES_EPOCH must be a numeric integer Unix timestamp (not ISO-8601), got {raw!r}"
        )
    epoch = int(text)
    if epoch <= cur_now:
        raise RunnerValidationError(
            f"EXPIRES_EPOCH ({epoch}) must be strictly greater than current epoch ({cur_now})"
        )
    if epoch - cur_now > MAX_TTL_SECONDS * 2:
        raise RunnerValidationError(
            f"EXPIRES_EPOCH ({epoch}) exceeds maximum allowed horizon ({MAX_TTL_SECONDS * 2}s from now)"
        )
    return epoch


def validate_gcp_project_id(raw: str | None) -> str:
    val = (raw if raw is not None else os.environ.get("GCP_PROJECT_ID", "")).strip()
    if not val:
        raise RunnerValidationError("GCP_PROJECT_ID is required")
    if not GCP_PROJECT_PATTERN.fullmatch(val):
        raise RunnerValidationError(f"Invalid GCP_PROJECT_ID format: {val!r}")
    return val


def validate_gcp_region(raw: str | None) -> str:
    val = (raw if raw is not None else os.environ.get("GCP_REGION", "")).strip() or "us-central1"
    if not GCP_REGION_PATTERN.fullmatch(val):
        raise RunnerValidationError(f"Invalid GCP_REGION format: {val!r}")
    return val


def parse_cohort_filter(raw: str | None) -> list[str] | None:
    """Return None for 'all', or normalized list of cohort IDs ['C-01', ...]."""
    val = (raw if raw is not None else os.environ.get("COHORT_IDS", "")).strip()
    if not val:
        val = os.environ.get("COHORT", "all").strip()
    if not val or val.lower() == "all":
        return None
    parts = [p.strip().upper() for p in val.split(",") if p.strip()]
    if not parts:
        raise RunnerValidationError(f"Empty COHORT_IDS filter: {raw!r}")
    seen: set[str] = set()
    ordered: list[str] = []
    for p in parts:
        if not re.fullmatch(r"C-[0-9]{2}", p):
            raise RunnerValidationError(
                f"Invalid cohort ID {p!r} in COHORT_IDS={raw!r}; expected C-01..C-14 or 'all'"
            )
        if p not in seen:
            seen.add(p)
            ordered.append(p)
    return ordered


def redact_secrets(text: str, extra_secrets: Iterable[str] = ()) -> str:
    """Redact env secrets, PEM keys, auth URLs, Bearer/Basic auth, and token prefixes."""
    if not text:
        return text
    out = text
    candidates: list[str] = [s for s in extra_secrets if s and len(s) >= 6]
    for env_key in (
        "GITHUB_TOKEN",
        "GH_TOKEN",
        "GOOGLE_OAUTH_ACCESS_TOKEN",
        "AWS_SECRET_ACCESS_KEY",
        "AWS_SESSION_TOKEN",
        "BRIDGE_LIVE_BEARER_TOKEN",
        "COHORT_FEDERATED_JWT",
    ):
        val = os.environ.get(env_key, "").strip()
        if val and len(val) >= 6:
            candidates.append(val)
    for sec in candidates:
        out = out.replace(sec, "***REDACTED***")
    out = re.sub(
        r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z0-9 ]*PRIVATE KEY-----",
        "***REDACTED_PRIVATE_KEY***",
        out,
    )
    out = re.sub(
        r"(https?://)([^/@\s]+):([^/@\s]+)@",
        r"\1***:***@",
        out,
    )
    out = re.sub(
        r"(Bearer\s+)[A-Za-z0-9\-._~+/]+=*",
        r"\1***REDACTED***",
        out,
        flags=re.IGNORECASE,
    )
    out = re.sub(
        r"(AUTHORIZATION:\s*basic\s+)[A-Za-z0-9+/=]+",
        r"\1***REDACTED***",
        out,
        flags=re.IGNORECASE,
    )
    out = re.sub(r"AIza[0-9A-Za-z\-_]{20,}", "***REDACTED***", out)
    out = re.sub(r"ya29\.[0-9A-Za-z\-_.]+", "***REDACTED***", out)
    out = re.sub(
        r"(?:gh[pousr]_[0-9A-Za-z_]{20,}|github_pat_[0-9A-Za-z_]{20,})",
        "***REDACTED***",
        out,
    )
    out = re.sub(r"AKIA[0-9A-Z]{16}", "***REDACTED***", out)
    return out


@dataclass(frozen=True)
class RunContext:
    project_id: str
    region: str
    run_id: str
    expires_epoch: int
    ttl_seconds: int
    cohort_ids_raw: str
    repo_root: Path = REPO_ROOT_DEFAULT
    catalog_path: Path = CATALOG_PATH_DEFAULT
    terraform_dir: Path = TERRAFORM_DIR_DEFAULT


def build_run_context(
    *,
    project_id: str | None = None,
    region: str | None = None,
    run_id: str | None = None,
    expires_epoch: str | int | None = None,
    ttl_seconds: str | int | None = None,
    cohort_ids: str | None = None,
    repo_root: Path = REPO_ROOT_DEFAULT,
    now: int | None = None,
) -> RunContext:
    proj = validate_gcp_project_id(project_id)
    reg = validate_gcp_region(region)
    rid = resolve_run_id(run_id, now=now)
    ttl = validate_ttl_seconds(
        ttl_seconds if ttl_seconds is not None else os.environ.get("TTL_SECONDS")
    )
    exp = validate_expires_epoch(
        expires_epoch if expires_epoch is not None else os.environ.get("EXPIRES_EPOCH"),
        ttl_seconds=ttl,
        now=now,
    )
    raw_cohorts = (
        cohort_ids
        if cohort_ids is not None
        else (os.environ.get("COHORT_IDS") or os.environ.get("COHORT") or "all")
    ).strip() or "all"
    parse_cohort_filter(raw_cohorts)
    return RunContext(
        project_id=proj,
        region=reg,
        run_id=rid,
        expires_epoch=exp,
        ttl_seconds=ttl,
        cohort_ids_raw=raw_cohorts,
        repo_root=repo_root.resolve(),
        catalog_path=repo_root.resolve() / "conformance" / "cohort" / "cohort-catalog.json",
        terraform_dir=repo_root.resolve() / "conformance" / "cohort" / "terraform",
    )


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="cohort-runner",
        description="Layer 3 Live-GCP Application Cohort Orchestrator",
    )
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("validate-catalog", help="Validate cohort-catalog.json pins and licenses")
    sub.add_parser("up", help="Build, deploy, and wait for readiness")
    sub.add_parser("verify", help="Execute Gate A, Gate B, and Gate C")
    sub.add_parser("destroy", help="Destroy Terraform stack and verify zero orphans")

    args, remainder = parser.parse_known_args(list(argv) if argv is not None else None)
    if args.command == "validate-catalog":
        from . import catalog

        return catalog.main(["--validate-only", *remainder])
    if args.command == "up":
        from . import up

        return up.main(remainder)
    if args.command == "verify":
        from . import verify

        return verify.main(remainder)
    if args.command == "destroy":
        from . import destroy

        return destroy.main(remainder)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
