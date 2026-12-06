#!/usr/bin/env python3
"""Two-mode Tier-A parity checker (tier-a-parity.v2) for cloud-migration-bridges."""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
from pathlib import Path
from typing import Any

ALL_6_TARGETS: tuple[str, ...] = ("stage1", "go", "python", "typescript", "java", "dotnet")
VALID_EXEMPT_CLASSES: frozenset[str] = frozenset({
    "single-lang-bugfix",
    "stage1-wire-only",
    "docs-or-refactor-no-behavior-change",
})
EXEMPT_TRAILER_RE = re.compile(
    r"^\s*Tier-A-Sync-Exempt:\s*([^|\n]+?)\s*\|\s*([^|\n]+?)\s*\|\s*(.+?)\s*$",
    re.MULTILINE,
)
HTML_COMMENT_RE = re.compile(r"<!--.*?(?:-->|$)", re.DOTALL)
_FENCE_OPEN_RE = re.compile(r"^[ ]{0,3}(`{3,}|~{3,})(.*)$")


def _strip_html_comments(text: str) -> str:
    """Strip HTML comments outside Markdown fenced code blocks and inline code spans."""
    if not text or "<!--" not in text:
        return text

    out: list[str] = []
    in_html_comment = False
    fence_char: str | None = None
    fence_len = 0

    for line in text.splitlines(keepends=True):
        if not in_html_comment:
            if fence_char is not None:
                out.append(line)
                stripped_leading = line.lstrip(" ")
                if len(line) - len(stripped_leading) <= 3:
                    body = stripped_leading.rstrip("\r\n")
                    if len(body) >= fence_len and body.startswith(fence_char * fence_len):
                        rest = body.lstrip(fence_char)
                        if not rest.strip(" \t"):
                            fence_char = None
                            fence_len = 0
                continue

            m = _FENCE_OPEN_RE.match(line.rstrip("\r\n"))
            if m:
                marker, info = m.group(1), m.group(2)
                if marker[0] != "`" or "`" not in info:
                    fence_char = marker[0]
                    fence_len = len(marker)
                    out.append(line)
                    continue

        pos = 0
        n = len(line)
        while pos < n:
            if in_html_comment:
                end_idx = line.find("-->", pos)
                if end_idx == -1:
                    pos = n
                else:
                    in_html_comment = False
                    pos = end_idx + 3
                continue

            if line[pos] == "`":
                run_end = pos + 1
                while run_end < n and line[run_end] == "`":
                    run_end += 1
                run_len = run_end - pos
                ticks = "`" * run_len
                search = run_end
                close_idx = -1
                while True:
                    cand = line.find(ticks, search)
                    if cand == -1:
                        break
                    after = cand + run_len
                    if after < n and line[after] == "`":
                        while after < n and line[after] == "`":
                            after += 1
                        search = after
                        continue
                    close_idx = cand
                    break
                if close_idx != -1:
                    out.append(line[pos : close_idx + run_len])
                    pos = close_idx + run_len
                else:
                    out.append(line[pos:run_end])
                    pos = run_end
                continue

            if line.startswith("<!--", pos):
                in_html_comment = True
                pos += 4
                continue

            next_tick = line.find("`", pos)
            next_comment = line.find("<!--", pos)
            stops = [idx for idx in (next_tick, next_comment) if idx != -1]
            nxt = min(stops) if stops else n
            if nxt == pos:
                nxt = pos + 1
            out.append(line[pos:nxt])
            pos = nxt

    return "".join(out)


def _norm(path: str) -> str:
    p = path.strip().replace("\\", "/")
    while p.startswith("./"):
        p = p[2:]
    return p


def glob_to_regex(pattern: str) -> re.Pattern[str]:
    """Convert a repo-relative glob pattern (supporting **) to a compiled regex."""
    pat = _norm(pattern)
    i = 0
    n = len(pat)
    out: list[str] = ["^"]
    while i < n:
        if pat[i : i + 3] == "**/":
            out.append("(?:.*/)?")
            i += 3
        elif pat[i : i + 2] == "**":
            out.append(".*")
            i += 2
        elif pat[i] == "*":
            out.append("[^/]*")
            i += 1
        elif pat[i] == "?":
            out.append("[^/]")
            i += 1
        else:
            out.append(re.escape(pat[i]))
            i += 1
    out.append("$")
    return re.compile("".join(out))


def match_any(path: str, globs: list[str]) -> bool:
    np = _norm(path)
    for g in globs:
        if glob_to_regex(g).match(np):
            return True
    return False


def parse_exemptions(pr_body: str) -> tuple[dict[str, dict[str, str]], list[str]]:
    """Parse Tier-A-Sync-Exempt trailers; return (valid_by_slug, invalid_messages)."""
    valid: dict[str, dict[str, str]] = {}
    errors: list[str] = []
    cleaned_body = _strip_html_comments(pr_body or "")
    for match in EXEMPT_TRAILER_RE.finditer(cleaned_body):
        slug = match.group(1).strip()
        ex_class = match.group(2).strip()
        reason = match.group(3).strip()
        if ex_class not in VALID_EXEMPT_CLASSES:
            errors.append(
                f"Invalid Tier-A-Sync-Exempt class {ex_class!r} for {slug!r}; "
                f"expected one of {sorted(VALID_EXEMPT_CLASSES)}."
            )
            continue
        if len(reason) < 15:
            errors.append(
                f"Tier-A-Sync-Exempt reason for {slug!r} must be >= 15 characters (got {len(reason)})."
            )
            continue
        valid[slug] = {"slug": slug, "class": ex_class, "reason": reason}
    return valid, errors


def _git_diff_files(repo_root: Path, base_ref: str, head_ref: str) -> list[str]:
    proc = subprocess.run(
        ["git", "diff", "--name-only", f"{base_ref}...{head_ref}"],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        proc = subprocess.run(
            ["git", "diff", "--name-only", base_ref, head_ref],
            cwd=repo_root,
            capture_output=True,
            text=True,
            check=False,
        )
    if proc.returncode != 0:
        return []
    return [_norm(line) for line in proc.stdout.splitlines() if line.strip()]


def _stage1_test_globs(slug: str, bcfg: dict[str, Any]) -> list[str]:
    globs: list[str] = [f"bridges/cmd/{slug}/*_test.go"]
    for sp in bcfg.get("stage1Paths", []):
        parent = str(Path(_norm(sp)).parent)
        globs.append(f"{parent}/*_test.go")
    for qp in bcfg.get("queryCorePaths", []):
        parent = str(Path(_norm(qp)).parent)
        globs.append(f"{parent}/*_test.go")
    return globs


def evaluate_parity(
    registry: dict[str, Any],
    changed_files: list[str],
    pr_body: str = "",
    pr_labels: list[str] | None = None,
) -> dict[str, Any]:
    raw_files = [_norm(f) for f in changed_files if _norm(f)]
    raw_set = set(raw_files)
    labels = set(pr_labels or [])
    exempt_approved = "tier-a-exempt-approved" in labels

    global_exempt = list(registry.get("globalExemptGlobs", []))
    non_global_files = [f for f in raw_files if not match_any(f, global_exempt)]

    exemptions, exemption_errors = parse_exemptions(pr_body)

    wasm_artifact = _norm(registry.get("wasmArtifact", "sdks/wasm/bridge-kernel.wasm"))
    wasm_hash = _norm(registry.get("wasmHash", "sdks/wasm/bridge-kernel.sha256"))
    abi_contract = list(registry.get("abiContract", []))
    abi_host_targets = list(registry.get("abiHostTargets", []))

    # 1. Global Wasm ABI Contract Guard
    abi_touched_files = [f for f in non_global_files if match_any(f, abi_contract)]
    abi_result: dict[str, Any] = {
        "triggered": bool(abi_touched_files),
        "status": "N/A",
        "touchedFiles": abi_touched_files,
        "missingArtifacts": [],
        "missingHostTargets": [],
    }
    if abi_touched_files:
        missing_artifacts = [a for a in (wasm_artifact, wasm_hash) if a not in raw_set]
        missing_hosts = [
            target for target in abi_host_targets if not any(match_any(f, [target]) for f in non_global_files)
        ]
        if not missing_artifacts and not missing_hosts:
            abi_result["status"] = "PASS"
        else:
            abi_ex = exemptions.get("abi") or next(
                (ex for ex in exemptions.values() if ex["class"] == "docs-or-refactor-no-behavior-change"),
                None,
            )
            if abi_ex and abi_ex["class"] == "docs-or-refactor-no-behavior-change" and exempt_approved:
                abi_result["status"] = "EXEMPT (audited)"
            else:
                abi_result["status"] = "FAIL"
                abi_result["missingArtifacts"] = missing_artifacts
                abi_result["missingHostTargets"] = missing_hosts

    # 1b. Wasm Kernel Core Guard (coretypes + cmd/wasmkernel)
    wasm_kernel_core = list(registry.get("wasmKernelCore", []))
    wasm_core_touched = [f for f in non_global_files if match_any(f, wasm_kernel_core)]
    wasm_backed_vectors = sorted({
        _norm(g)
        for bcfg in registry.get("bridges", {}).values()
        if bcfg.get("mode") == "wasm_kernel_backed"
        for g in bcfg.get("goldenVectors", [])
    })
    wasm_core_touched_vectors = [g for g in wasm_backed_vectors if g in raw_set]
    wasm_core_result: dict[str, Any] = {
        "triggered": bool(wasm_core_touched),
        "status": "N/A",
        "touchedFiles": wasm_core_touched,
        "touchedVectors": wasm_core_touched_vectors,
        "missingArtifacts": [],
        "missingVectors": [],
    }
    if wasm_core_touched:
        missing_artifacts = [a for a in (wasm_artifact, wasm_hash) if a not in raw_set]
        missing_vectors = [] if wasm_core_touched_vectors else wasm_backed_vectors
        if not missing_artifacts and wasm_core_touched_vectors:
            wasm_core_result["status"] = "PASS"
        else:
            core_ex = exemptions.get("wasmkernel") or exemptions.get("querycore") or next(
                (ex for ex in exemptions.values() if ex["class"] == "docs-or-refactor-no-behavior-change"),
                None,
            )
            if core_ex and core_ex["class"] == "docs-or-refactor-no-behavior-change" and exempt_approved:
                wasm_core_result["status"] = "EXEMPT (audited)"
            else:
                wasm_core_result["status"] = "FAIL"
                wasm_core_result["missingArtifacts"] = missing_artifacts
                wasm_core_result["missingVectors"] = missing_vectors

    # 2. Per-Bridge Evaluation
    bridge_results: dict[str, dict[str, Any]] = {}
    bridges_cfg = registry.get("bridges", {})
    overall_ok = abi_result["status"] != "FAIL" and wasm_core_result["status"] != "FAIL"

    for slug, bcfg in bridges_cfg.items():
        mode = bcfg.get("mode", "")
        b_exempt_globs = list(bcfg.get("exemptGlobs", []))
        bridge_files = [f for f in non_global_files if not match_any(f, b_exempt_globs)]
        golden_vectors = [_norm(g) for g in bcfg.get("goldenVectors", [])]
        touched_vectors = [g for g in golden_vectors if g in raw_set]
        test_commands = dict(bcfg.get("testCommands", {}))
        ex = exemptions.get(slug)

        if mode == "wasm_kernel_backed":
            qc_paths = list(bcfg.get("queryCorePaths", []))
            s1_paths = list(bcfg.get("stage1Paths", []))
            targets_map = bcfg.get("targets", {})

            qc_touched = [f for f in bridge_files if match_any(f, qc_paths)]
            s1_touched = [f for f in bridge_files if match_any(f, s1_paths)]
            host_touched = sorted(
                t for t, globs in targets_map.items() if t != "stage1" and any(match_any(f, globs) for f in bridge_files)
            )

            if not qc_touched and not s1_touched and not host_touched:
                status = "PASS (golden vector updated)" if touched_vectors else "N/A"
                bridge_results[slug] = {
                    "mode": mode,
                    "status": status,
                    "passed": True,
                    "touchedTargets": [],
                    "touchedVectors": touched_vectors,
                    "missingArtifacts": [],
                    "missingTargets": [],
                    "missingVectors": [],
                    "diagnostics": [],
                    "testCommands": test_commands,
                }
                continue

            if qc_touched:
                missing_artifacts = [a for a in (wasm_artifact, wasm_hash) if a not in raw_set]
                missing_vectors = [] if touched_vectors else golden_vectors
                if not missing_artifacts and touched_vectors:
                    bridge_results[slug] = {
                        "mode": mode,
                        "status": "PASS (wasm freshness + golden vector)",
                        "passed": True,
                        "touchedTargets": ["querycore"] + (["stage1"] if s1_touched else []) + host_touched,
                        "touchedVectors": touched_vectors,
                        "missingArtifacts": [],
                        "missingTargets": [],
                        "missingVectors": [],
                        "diagnostics": [],
                        "testCommands": test_commands,
                    }
                elif ex and ex["class"] == "docs-or-refactor-no-behavior-change" and exempt_approved and not missing_artifacts:
                    bridge_results[slug] = {
                        "mode": mode,
                        "status": "EXEMPT (audited)",
                        "passed": True,
                        "touchedTargets": ["querycore"],
                        "touchedVectors": touched_vectors,
                        "missingArtifacts": [],
                        "missingTargets": [],
                        "missingVectors": [],
                        "diagnostics": [f"Audited exemption: {ex['class']} ({ex['reason']})"],
                        "testCommands": test_commands,
                    }
                else:
                    overall_ok = False
                    diag = []
                    if missing_artifacts:
                        diag.append(
                            f"Edited querycore ({', '.join(qc_touched)}) without rebuilding Wasm kernel artifacts: "
                            f"{', '.join(missing_artifacts)}. Run: scripts/build_wasm_kernel.sh"
                        )
                    if missing_vectors:
                        diag.append(
                            f"Edited querycore without updating >= 1 golden vector from: {', '.join(golden_vectors)}"
                        )
                    bridge_results[slug] = {
                        "mode": mode,
                        "status": "FAIL",
                        "passed": False,
                        "touchedTargets": ["querycore"],
                        "touchedVectors": touched_vectors,
                        "missingArtifacts": missing_artifacts,
                        "missingTargets": [],
                        "missingVectors": missing_vectors,
                        "diagnostics": diag,
                        "testCommands": test_commands,
                    }
                continue

            if s1_touched:
                s1_test_globs = _stage1_test_globs(slug, bcfg)
                s1_tests_touched = [f for f in raw_files if match_any(f, s1_test_globs)]
                if s1_tests_touched or touched_vectors:
                    bridge_results[slug] = {
                        "mode": mode,
                        "status": "PASS (stage1 test/golden vector)",
                        "passed": True,
                        "touchedTargets": ["stage1"] + host_touched,
                        "touchedVectors": touched_vectors,
                        "missingArtifacts": [],
                        "missingTargets": [],
                        "missingVectors": [],
                        "diagnostics": [],
                        "testCommands": test_commands,
                    }
                elif ex and ex["class"] in ("stage1-wire-only", "docs-or-refactor-no-behavior-change") and exempt_approved:
                    bridge_results[slug] = {
                        "mode": mode,
                        "status": "EXEMPT (audited)",
                        "passed": True,
                        "touchedTargets": ["stage1"],
                        "touchedVectors": touched_vectors,
                        "missingArtifacts": [],
                        "missingTargets": [],
                        "missingVectors": [],
                        "diagnostics": [f"Audited exemption: {ex['class']} ({ex['reason']})"],
                        "testCommands": test_commands,
                    }
                else:
                    overall_ok = False
                    bridge_results[slug] = {
                        "mode": mode,
                        "status": "FAIL",
                        "passed": False,
                        "touchedTargets": ["stage1"],
                        "touchedVectors": touched_vectors,
                        "missingArtifacts": [],
                        "missingTargets": [],
                        "missingVectors": golden_vectors,
                        "diagnostics": [
                            f"Stage-1-only edit ({', '.join(s1_touched)}) requires >= 1 Stage 1 test update or golden vector update "
                            f"(or Tier-A-Sync-Exempt: {slug} | stage1-wire-only | <reason >=15 chars> + label tier-a-exempt-approved)."
                        ],
                        "testCommands": test_commands,
                    }
                continue

            # Only host SDK I/O adapters touched (querycore & abiContract untouched)
            bridge_results[slug] = {
                "mode": mode,
                "status": "PASS (host I/O adapter; protected by shared golden vectors)",
                "passed": True,
                "touchedTargets": host_touched,
                "touchedVectors": touched_vectors,
                "missingArtifacts": [],
                "missingTargets": [],
                "missingVectors": [],
                "diagnostics": [],
                "testCommands": test_commands,
            }

        elif mode == "native_6way_sync":
            targets_map = bcfg.get("targets", {})
            touched_targets = [
                t for t in ALL_6_TARGETS if any(match_any(f, targets_map.get(t, [])) for f in bridge_files)
            ]
            if not touched_targets:
                status = "PASS (golden vector updated)" if touched_vectors else "N/A"
                bridge_results[slug] = {
                    "mode": mode,
                    "status": status,
                    "passed": True,
                    "touchedTargets": [],
                    "touchedVectors": touched_vectors,
                    "missingArtifacts": [],
                    "missingTargets": [],
                    "missingVectors": [],
                    "diagnostics": [],
                    "testCommands": test_commands,
                }
                continue

            missing_targets = [t for t in ALL_6_TARGETS if t not in touched_targets]
            missing_vectors = [] if touched_vectors else golden_vectors

            if not missing_targets and touched_vectors:
                bridge_results[slug] = {
                    "mode": mode,
                    "status": "PASS (Strict 6/6 + Golden Vector)",
                    "passed": True,
                    "touchedTargets": touched_targets,
                    "touchedVectors": touched_vectors,
                    "missingArtifacts": [],
                    "missingTargets": [],
                    "missingVectors": [],
                    "diagnostics": [],
                    "testCommands": test_commands,
                }
                continue

            ex_ok = False
            if ex:
                if ex["class"] == "single-lang-bugfix" and 1 <= len(touched_targets) <= 2 and len(touched_vectors) >= 1:
                    ex_ok = True
                elif ex["class"] == "stage1-wire-only" and set(touched_targets) == {"stage1"} and exempt_approved:
                    ex_ok = True
                elif ex["class"] == "docs-or-refactor-no-behavior-change" and exempt_approved:
                    ex_ok = True

            if ex_ok and ex is not None:
                bridge_results[slug] = {
                    "mode": mode,
                    "status": "EXEMPT (audited)",
                    "passed": True,
                    "touchedTargets": touched_targets,
                    "touchedVectors": touched_vectors,
                    "missingArtifacts": [],
                    "missingTargets": [],
                    "missingVectors": [],
                    "diagnostics": [f"Audited exemption: {ex['class']} ({ex['reason']})"],
                    "testCommands": test_commands,
                }
            else:
                overall_ok = False
                diag = []
                if missing_targets:
                    diag.append(
                        f"Mode native_6way_sync touched {touched_targets}; missing implementations: {missing_targets}"
                    )
                if missing_vectors:
                    diag.append(f"Missing shared golden vector update: {', '.join(golden_vectors)}")
                if ex and not ex_ok:
                    diag.append(
                        f"Exemption {ex['class']!r} for {slug} did not satisfy requirements "
                        f"(check target count, golden vector, or 'tier-a-exempt-approved' label)."
                    )
                bridge_results[slug] = {
                    "mode": mode,
                    "status": "FAIL",
                    "passed": False,
                    "touchedTargets": touched_targets,
                    "touchedVectors": touched_vectors,
                    "missingArtifacts": [],
                    "missingTargets": missing_targets,
                    "missingVectors": missing_vectors,
                    "diagnostics": diag,
                    "testCommands": test_commands,
                }

    active_statuses = [r["status"] for r in bridge_results.values() if r["status"] != "N/A"]
    if not overall_ok:
        failed_parts = []
        if abi_result["status"] == "FAIL":
            failed_parts.append("abiContract")
        if wasm_core_result["status"] == "FAIL":
            failed_parts.append("wasmKernelCore")
        failed_parts.extend(s for s, r in bridge_results.items() if not r["passed"])
        summary_status = f"FAIL (missing: {', '.join(failed_parts)})"
    elif (
        abi_result["status"] == "EXEMPT (audited)"
        or wasm_core_result["status"] == "EXEMPT (audited)"
        or any(s.startswith("EXEMPT") for s in active_statuses)
    ):
        summary_status = "EXEMPT (audited)"
    elif wasm_core_result["status"] == "PASS" or any("wasm freshness" in s for s in active_statuses):
        summary_status = "PASS (wasm freshness + golden vector)"
    elif any("Strict 6/6" in s for s in active_statuses):
        summary_status = "PASS (6/6 + golden vector)"
    elif active_statuses:
        summary_status = active_statuses[0]
    else:
        summary_status = "N/A"

    return {
        "schemaVersion": registry.get("schemaVersion", "tier-a-parity.v2"),
        "passed": overall_ok,
        "summaryStatus": summary_status,
        "changedFilesCount": len(raw_files),
        "abiGuard": abi_result,
        "wasmCoreGuard": wasm_core_result,
        "bridges": bridge_results,
        "exemptionErrors": exemption_errors,
    }


def format_text(result: dict[str, Any]) -> str:
    lines: list[str] = [
        f"Tier-A Parity ({result['schemaVersion']}): {result['summaryStatus']}",
        f"Changed files inspected: {result['changedFilesCount']}",
    ]
    if result["exemptionErrors"]:
        lines.append("Exemption trailer warnings:")
        for err in result["exemptionErrors"]:
            lines.append(f"  - {err}")

    abi = result["abiGuard"]
    if abi["triggered"]:
        lines.append(f"ABI Contract Guard: {abi['status']}")
        if abi["status"] == "FAIL":
            if abi["missingArtifacts"]:
                lines.append(f"  Missing Wasm artifacts: {', '.join(abi['missingArtifacts'])}")
                lines.append("  Rebuild command: scripts/build_wasm_kernel.sh")
            if abi["missingHostTargets"]:
                lines.append(f"  Missing abiHostTargets: {', '.join(abi['missingHostTargets'])}")

    wcore = result.get("wasmCoreGuard", {})
    if wcore.get("triggered"):
        lines.append(f"Wasm Kernel Core Guard: {wcore['status']}")
        if wcore["status"] == "FAIL":
            if wcore["missingArtifacts"]:
                lines.append(f"  Missing Wasm artifacts: {', '.join(wcore['missingArtifacts'])}")
                lines.append("  Rebuild command: scripts/build_wasm_kernel.sh")
            if wcore["missingVectors"]:
                lines.append(f"  Missing golden vectors (need >= 1): {', '.join(wcore['missingVectors'])}")

    for slug, b in result["bridges"].items():
        if b["status"] == "N/A":
            continue
        lines.append(f"- {slug} [{b['mode']}]: {b['status']}")
        if not b["passed"]:
            for d in b["diagnostics"]:
                lines.append(f"    * {d}")
            if b["missingTargets"]:
                lines.append(f"    * Missing targets: {', '.join(b['missingTargets'])}")
            if b["missingVectors"]:
                lines.append(f"    * Missing golden vectors: {', '.join(b['missingVectors'])}")
            if b["mode"] == "wasm_kernel_backed":
                lines.append("    * Wasm rebuild: scripts/build_wasm_kernel.sh")
            lines.append("    * Test commands:")
            for target_name, cmd in b["testCommands"].items():
                lines.append(f"        {target_name}: {cmd}")
            lines.append(
                f"    * Audited exemption syntax: Tier-A-Sync-Exempt: {slug} | "
                "single-lang-bugfix|stage1-wire-only|docs-or-refactor-no-behavior-change | <reason >= 15 chars>"
            )
    return "\n".join(lines)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Two-mode Tier-A parity checker (tier-a-parity.v2).")
    parser.add_argument("--registry", default="manifests/tier-a-parity.json", help="Path to tier-a-parity.json.")
    parser.add_argument("--base", default="origin/staging", help="Git base ref.")
    parser.add_argument("--head", default="HEAD", help="Git head ref.")
    parser.add_argument("--files", nargs="*", default=None, help="Explicit list of changed files.")
    parser.add_argument("--pr-body-file", default=None, help="File containing PR body text.")
    parser.add_argument("--pr-labels-json", default=None, help="JSON array of PR label names.")
    parser.add_argument("--format", choices=("text", "json"), default="text", help="Output format.")
    parser.add_argument("--repo-root", default=None, help="Repository root override.")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    repo_root = Path(args.repo_root).resolve() if args.repo_root else Path(__file__).resolve().parent.parent
    reg_path = Path(args.registry)
    if not reg_path.is_absolute():
        reg_path = repo_root / reg_path
    if not reg_path.is_file():
        print(f"ERROR: Missing registry file: {reg_path}", file=sys.stderr)
        return 2

    registry = json.loads(reg_path.read_text(encoding="utf-8"))
    if args.files is not None:
        changed_files = list(args.files)
    else:
        changed_files = _git_diff_files(repo_root, args.base, args.head)

    if args.pr_body_file:
        pr_body = Path(args.pr_body_file).read_text(encoding="utf-8")
    else:
        pr_body = os.environ.get("PR_BODY", "")

    labels_raw = args.pr_labels_json if args.pr_labels_json is not None else os.environ.get("PR_LABELS_JSON", "[]")
    try:
        parsed_labels = json.loads(labels_raw or "[]")
        if not isinstance(parsed_labels, list):
            parsed_labels = []
    except json.JSONDecodeError:
        parsed_labels = []
    pr_labels = [str(lbl) for lbl in parsed_labels]

    result = evaluate_parity(
        registry=registry,
        changed_files=changed_files,
        pr_body=pr_body,
        pr_labels=pr_labels,
    )

    if args.format == "json":
        print(json.dumps(result, indent=2))
    else:
        out = format_text(result)
        stream = sys.stdout if result["passed"] else sys.stderr
        print(out, file=stream)
        if not result["passed"]:
            # Also print on stdout when running interactively/in CI logs so summaries are always visible.
            print(out)

    return 0 if result["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
