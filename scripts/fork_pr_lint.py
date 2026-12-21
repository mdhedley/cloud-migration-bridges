#!/usr/bin/env python3
"""Diff-scoped golangci-lint and tflint runner emitting GitHub Actions annotations.

Used for external fork pull requests in .github/workflows/reviewdog.yml where
GITHUB_TOKEN is read-only and reviewdog's `local` reporter fails without `-diff`.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
import json
import os
from pathlib import Path
import re
import subprocess
import sys

_HUNK_HEADER_RE = re.compile(r"^@@ -\d+(?:,\d+)? \+(\d+)(?:,(\d+))? @@")

GOLANGCI_MODULES: tuple[tuple[str, str, list[str], dict[str, str]], ...] = (
    ("bridges", "../.golangci.yml", [], {}),
    ("bridges/pkg/bridgecore", "../../../.golangci.yml", [], {}),
    ("bridges/pkg/querycore", "../../../.golangci.yml", [], {"GOWORK": "off"}),
    (
        "sdks/go",
        "../../.golangci.yml",
        [
            "./awsdynamodb/...",
            "./awssqssns/...",
            "./azblob/...",
            "./azcosmos/...",
            "./azservicebus/...",
            "./core/...",
            "./s3adv/...",
            "./secretskms/...",
        ],
        {},
    ),
    ("tools/bridge-compass", "../../.golangci.yml", [], {}),
)

_FORCE_ALL_GOLANGCI_FILES = frozenset(
    {
        ".golangci.yml",
        ".github/workflows/reviewdog.yml",
        "scripts/fork_pr_lint.py",
    }
)


@dataclass(frozen=True)
class Finding:
    tool: str
    rule: str
    file_path: str
    line: int
    message: str


def _norm_path(raw: str) -> str:
    norm = raw.strip().replace("\\", "/")
    while norm.startswith("./"):
        norm = norm[2:]
    return norm.lstrip("/")


def parse_added_lines(diff_text: str) -> dict[str, set[int]]:
    """Parse a unified -U0 diff and return repo-relative path -> added line numbers."""
    added: dict[str, set[int]] = {}
    current_file: str | None = None
    for raw_line in diff_text.splitlines():
        if raw_line.startswith("+++ "):
            target = raw_line[4:].strip()
            if target == "/dev/null":
                current_file = None
            elif target.startswith("b/"):
                current_file = _norm_path(target[2:])
            else:
                current_file = _norm_path(target)
            continue
        if current_file is None or not raw_line.startswith("@@ "):
            continue
        m = _HUNK_HEADER_RE.match(raw_line)
        if not m:
            continue
        start = int(m.group(1))
        count = int(m.group(2)) if m.group(2) is not None else 1
        if count == 0:
            continue
        added.setdefault(current_file, set()).update(range(start, start + count))
    return added


def get_added_lines(base_sha: str, repo_root: Path) -> dict[str, set[int]]:
    proc = subprocess.run(
        ["git", "diff", "-U0", "--no-color", base_sha, "HEAD"],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=True,
    )
    return parse_added_lines(proc.stdout)


def parse_golangci_json(raw_json: str, workdir: str) -> list[Finding]:
    """Parse golangci-lint v2 JSON stdout into normalized Findings."""
    if not raw_json.strip():
        return []
    data = json.loads(raw_json)
    issues = data.get("Issues") or []
    findings: list[Finding] = []
    for item in issues:
        pos = item.get("Pos") or {}
        filename = str(pos.get("Filename") or "")
        if not filename:
            continue
        rel_path = _norm_path(Path(workdir, filename).as_posix())
        line = int(pos.get("Line") or 0)
        rule = str(item.get("FromLinter") or "golangci-lint")
        text = str(item.get("Text") or "")
        findings.append(
            Finding(
                tool="golangci-lint",
                rule=rule,
                file_path=rel_path,
                line=line,
                message=text,
            )
        )
    return findings


def parse_tflint_json(raw_json: str) -> list[Finding]:
    """Parse tflint --format=json stdout into normalized Findings."""
    if not raw_json.strip():
        return []
    data = json.loads(raw_json)
    issues = data.get("issues") or []
    findings: list[Finding] = []
    for item in issues:
        rng = item.get("range") or {}
        filename = str(rng.get("filename") or "")
        if not filename:
            continue
        start = rng.get("start") or {}
        line = int(start.get("line") or 0)
        rule_obj = item.get("rule") or {}
        rule = str(rule_obj.get("name") or "tflint")
        message = str(item.get("message") or "")
        findings.append(
            Finding(
                tool="tflint",
                rule=rule,
                file_path=_norm_path(filename),
                line=line,
                message=message,
            )
        )
    return findings


def filter_findings_to_added_lines(
    findings: list[Finding], added_lines: dict[str, set[int]]
) -> list[Finding]:
    return [f for f in findings if f.line in added_lines.get(f.file_path, set())]


def _escape_message(value: str) -> str:
    return value.replace("%", "%25").replace("\r", "%0D").replace("\n", "%0A")


def _escape_property(value: str) -> str:
    return (
        _escape_message(value)
        .replace(":", "%3A")
        .replace(",", "%2C")
    )


def format_gha_annotation(finding: Finding, level: str = "warning") -> str:
    file_esc = _escape_property(finding.file_path)
    title_esc = _escape_property(f"{finding.tool} ({finding.rule})")
    msg_esc = _escape_message(finding.message)
    return f"::{level} file={file_esc},line={finding.line},title={title_esc}::{msg_esc}"


def run_golangci(
    base_sha: str, repo_root: Path, fail_on_findings: bool = False
) -> int:
    added_lines = get_added_lines(base_sha, repo_root)
    force_all = any(p in added_lines for p in _FORCE_ALL_GOLANGCI_FILES)
    level = "error" if fail_on_findings else "warning"
    emitted = 0

    for workdir, config_rel, targets, extra_env in GOLANGCI_MODULES:
        prefix = f"{workdir}/"
        if not force_all and not any(p.startswith(prefix) for p in added_lines):
            continue
        cmd = [
            "golangci-lint",
            "run",
            f"--config={config_rel}",
            "--timeout=5m",
            "--output.json.path=stdout",
            "--show-stats=false",
            "--issues-exit-code=0",
            *targets,
        ]
        env = os.environ.copy()
        env.update(extra_env)
        proc = subprocess.run(
            cmd,
            cwd=repo_root / workdir,
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        if proc.returncode != 0:
            if proc.stderr:
                sys.stderr.write(proc.stderr)
            return proc.returncode
        findings = filter_findings_to_added_lines(
            parse_golangci_json(proc.stdout, workdir), added_lines
        )
        for finding in findings:
            print(format_gha_annotation(finding, level=level))
            emitted += 1

    print(f"golangci-lint fork PR check complete: {emitted} finding(s) on added lines.")
    return 1 if fail_on_findings and emitted > 0 else 0


def run_tflint(
    base_sha: str, repo_root: Path, fail_on_findings: bool = False
) -> int:
    added_lines = get_added_lines(base_sha, repo_root)
    level = "error" if fail_on_findings else "warning"
    proc = subprocess.run(
        ["tflint", "--recursive", "--config=/dev/null", "--format=json"],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode not in (0, 2):
        if proc.stderr:
            sys.stderr.write(proc.stderr)
        return proc.returncode
    findings = filter_findings_to_added_lines(
        parse_tflint_json(proc.stdout), added_lines
    )
    for finding in findings:
        print(format_gha_annotation(finding, level=level))
    print(f"tflint fork PR check complete: {len(findings)} finding(s) on added lines.")
    return 1 if fail_on_findings and findings else 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)

    for name in ("golangci", "tflint"):
        sub = subparsers.add_parser(name)
        sub.add_argument("--base-sha", required=True, help="Base commit SHA for diff scoping")
        sub.add_argument(
            "--fail-on-findings",
            action="store_true",
            help="Exit non-zero if any findings fall on added lines",
        )

    args = parser.parse_args(argv)
    repo_root = Path.cwd()
    if args.command == "golangci":
        return run_golangci(args.base_sha, repo_root, fail_on_findings=args.fail_on_findings)
    return run_tflint(args.base_sha, repo_root, fail_on_findings=args.fail_on_findings)


if __name__ == "__main__":
    raise SystemExit(main())
