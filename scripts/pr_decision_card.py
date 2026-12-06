#!/usr/bin/env python3
"""Deterministic PR Decision Card generator for cloud-migration-bridges."""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
from pathlib import Path
from typing import Any

# Allow importing sibling scripts whether invoked as `python3 scripts/pr_decision_card.py` or imported as `scripts.pr_decision_card`.
_SCRIPTS_DIR = Path(__file__).resolve().parent
if str(_SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(_SCRIPTS_DIR))

import check_tier_a_parity  # noqa: E402
import context_slice  # noqa: E402

MAX_MARKDOWN_BYTES = 65536

HIGH_RISK_PREFIXES: tuple[str, ...] = (
    "bridges/pkg/bridgecore/auth/",
    "bridges/pkg/bridgecore/cpguard/",
    "bridges/pkg/bridgecore/errmap/",
    "bridges/internal/nosqlstore/",
    "manifests/schema.json",
    ".github/workflows/release.yml",
    "bridges/Dockerfile.bridge",
    "infra/",
)

MEDIUM_RISK_PREFIXES: tuple[str, ...] = (
    "bridges/internal/",
    "bridges/pkg/querycore/",
    "sdks/",
    "terraform/modules/",
    "tools/bridge-compass/",
    "manifests/",
)

LOCKFILE_OR_NOTICE_NAMES: tuple[str, ...] = (
    "THIRD_PARTY_NOTICES.md",
    "uv.lock",
    "pnpm-lock.yaml",
    "pom.xml",
    "go.mod",
    "package.json",
    "pyproject.toml",
)

FORBIDDEN_LICENSE_RE = re.compile(r"\b(AGPL-3\.0|AGPLv3|SSPL|BSL-1\.1|BSL)\b", re.IGNORECASE)
DEPRECATED_HYGIENE_TOKENS: tuple[str, ...] = (
    "AWS_ENDPOINT_URL_EVENTS",
    "AWS_ENDPOINT_URL_DYNAMODBSTREAMS",
    "@gcp-bridges/",
)
FIXTURE_LEAK_TOKENS: tuple[str, ...] = (
    "E2E_",
    '"e2e"',
    "'e2e'",
    "cohort_orders_",
)

MOCK_FRAMEWORK_RE = re.compile(
    r"\b(unittest\.mock|MagicMock|vi\.mock|jest\.mock|Mockito|Moq)\b"
)
EMULATOR_OR_FAKE_RE = re.compile(
    r"\b(FIRESTORE_EMULATOR_HOST|PUBSUB_EMULATOR_HOST|STORAGE_EMULATOR_HOST|NewMemory|InMemory|mockgcp)\b"
)

SKIP_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r"\bt\.Skip(?:f|Now)?\s*\("),
    re.compile(r"pytest\.mark\.skip(?:if)?\b"),
    re.compile(r"@unittest\.skip(?:If|Unless)?\b"),
    re.compile(r"\b(?:it|describe|test)\.skip\s*\("),
    re.compile(r"@Disabled\b"),
    re.compile(r"\[(?:Fact|Theory)\s*\(\s*Skip\s*="),
)

ASSERTION_RE = re.compile(
    r"(?:\bassert\b|\brequire\.|\bexpect\s*\(|\bAssert\.|\bt\.(?:Fatal|Fatalf|Error|Errorf|Fail|FailNow)\b|\bself\.assert|\bassert(?:Equals|True|False|NotNull|Null|Throws)\b)"
)

TEST_FILE_RE = re.compile(
    r"(?:^|/)(?:[^/]+_test\.go|test_[^/]+\.py|[^/]+_test\.py|[^/]+\.(?:test|spec)\.(?:ts|tsx|js)|[^/]+Tests?\.java|[^/]+Tests?\.cs|[^/]+\.tftest\.hcl)$"
)

COMMENT_LINE_RE = re.compile(r"^\s*(?://|#|/\*|\*/|--|\*(?:\s|$))")
_C_STYLE_EXTS: tuple[str, ...] = (".go", ".ts", ".tsx", ".js", ".jsx", ".java", ".cs", ".hcl")
_HASH_COMMENT_EXTS: tuple[str, ...] = (".py", ".hcl", ".sh", ".yml", ".yaml")
_NUMSTAT_BRACE_RENAME_RE = re.compile(r"\{[^{}]* => ([^{}]*)\}")

GENERATED_EXCLUDED_RE = re.compile(
    r"(?:^|/)(?:generated_envelope\.[^/]+|GeneratedStage2Envelope\.[^/]+|uv\.lock|pnpm-lock\.yaml|go\.sum|go\.work\.sum|[^/]+\.golden\.json)$|^(?:docs/portal|sdks/wasm|tools/bridge-compass/internal/manifests/embedded)/"
)


def _is_comment_line(line: str) -> bool:
    return bool(COMMENT_LINE_RE.match(line))


def _strip_comments_from_diff_lines(lines: list[str], path: str = "") -> list[str]:
    """Strip /* ... */ block comments and trailing // / # / -- comments outside quotes."""
    lower_path = path.lower()
    allow_c_style = not lower_path or lower_path.endswith(_C_STYLE_EXTS)
    allow_hash = not lower_path or lower_path.endswith(_HASH_COMMENT_EXTS)
    allow_sql_dash = lower_path.endswith(".sql")
    is_python = lower_path.endswith(".py")

    stripped_lines: list[str] = []
    in_block_comment = False

    for line in lines:
        if not in_block_comment:
            lstripped = line.lstrip()
            if not is_python and lstripped.startswith("--"):
                stripped_lines.append("")
                continue
            if allow_c_style and (lstripped.startswith(("*/", "* ", "*\t")) or lstripped == "*"):
                stripped_lines.append("")
                continue

        out: list[str] = []
        quote_char: str | None = None
        i = 0
        n = len(line)
        while i < n:
            ch = line[i]
            if in_block_comment:
                if ch == "*" and i + 1 < n and line[i + 1] == "/":
                    in_block_comment = False
                    if out and not out[-1].isspace():
                        out.append(" ")
                    i += 2
                else:
                    i += 1
                continue

            if quote_char is not None:
                out.append(ch)
                if quote_char in ('"', "'") and ch == "\\" and i + 1 < n:
                    out.append(line[i + 1])
                    i += 2
                    continue
                if ch == quote_char:
                    quote_char = None
                i += 1
                continue

            if ch in ('"', "'", "`"):
                quote_char = ch
                out.append(ch)
                i += 1
                continue

            if allow_c_style and ch == "/" and i + 1 < n:
                nxt = line[i + 1]
                if nxt == "/":
                    break
                if nxt == "*":
                    in_block_comment = True
                    i += 2
                    continue

            if allow_hash and ch == "#":
                break

            if allow_sql_dash and ch == "-" and i + 1 < n and line[i + 1] == "-":
                break

            out.append(ch)
            i += 1

        stripped_lines.append("".join(out))

    return stripped_lines


def _normalize_numstat_path(raw_path: str) -> str:
    path = raw_path.strip()
    if " => " in path:
        if "{" in path and "}" in path:
            path = _NUMSTAT_BRACE_RENAME_RE.sub(r"\1", path)
            path = re.sub(r"/+", "/", path).lstrip("/")
        else:
            path = path.split(" => ", 1)[1]
    return _norm(path)


def _norm(path: str) -> str:
    p = path.strip().replace("\\", "/")
    while p.startswith("./"):
        p = p[2:]
    return p


def _run_git(repo_root: Path, args: list[str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", *args],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )


def _git_name_status(repo_root: Path, base_ref: str, head_ref: str) -> list[tuple[str, str, str | None]]:
    proc = _run_git(repo_root, ["diff", "--name-status", f"{base_ref}...{head_ref}"])
    if proc.returncode != 0:
        proc = _run_git(repo_root, ["diff", "--name-status", base_ref, head_ref])
    if proc.returncode != 0:
        return []
    out: list[tuple[str, str, str | None]] = []
    for line in proc.stdout.splitlines():
        if not line.strip():
            continue
        parts = line.split("\t")
        status = parts[0].strip()
        path = _norm(parts[-1])
        old_path = _norm(parts[1]) if len(parts) >= 3 and status[:1] in ("R", "C") else None
        out.append((status, path, old_path))
    return out


def _git_numstat(repo_root: Path, base_ref: str, head_ref: str) -> dict[str, tuple[int, int]]:
    proc = _run_git(repo_root, ["diff", "--numstat", f"{base_ref}...{head_ref}"])
    if proc.returncode != 0:
        proc = _run_git(repo_root, ["diff", "--numstat", base_ref, head_ref])
    if proc.returncode != 0:
        return {}
    stats: dict[str, tuple[int, int]] = {}
    for line in proc.stdout.splitlines():
        parts = line.split("\t")
        if len(parts) < 3:
            continue
        add_s, del_s, path = parts[0], parts[1], _normalize_numstat_path(parts[-1])
        added = int(add_s) if add_s.isdigit() else 0
        deleted = int(del_s) if del_s.isdigit() else 0
        stats[path] = (added, deleted)
    return stats


def _git_unified_diff(repo_root: Path, base_ref: str, head_ref: str) -> str:
    proc = _run_git(repo_root, ["diff", "-U0", f"{base_ref}...{head_ref}"])
    if proc.returncode != 0:
        proc = _run_git(repo_root, ["diff", "-U0", base_ref, head_ref])
    return proc.stdout if proc.returncode == 0 else ""


def _parse_diff_per_file(diff_text: str) -> dict[str, list[tuple[str, str]]]:
    """Return {path: [('+'|'-', line_content), ...]} per file from unified diff."""
    per_file: dict[str, list[tuple[str, str]]] = {}
    current_file: str | None = None
    in_hunk = False
    for line in diff_text.splitlines():
        if line.startswith("diff --git "):
            current_file = None
            in_hunk = False
            continue
        if not in_hunk:
            if line.startswith("+++ "):
                target = line[4:].strip()
                if target == "/dev/null":
                    if current_file is not None:
                        per_file.setdefault(current_file, [])
                else:
                    if target.startswith("b/"):
                        target = target[2:]
                    current_file = _norm(target)
                    per_file.setdefault(current_file, [])
                continue
            if line.startswith("--- "):
                if current_file is None:
                    src = line[4:].strip()
                    if src != "/dev/null":
                        if src.startswith("a/"):
                            src = src[2:]
                        current_file = _norm(src)
                continue
        if line.startswith("@@"):
            in_hunk = True
            continue
        if in_hunk and current_file is not None:
            if line.startswith("+"):
                per_file.setdefault(current_file, []).append(("+", line[1:]))
            elif line.startswith("-"):
                per_file.setdefault(current_file, []).append(("-", line[1:]))
    return per_file


def _git_merge_base(repo_root: Path, base_ref: str, head_ref: str) -> str | None:
    proc = _run_git(repo_root, ["merge-base", base_ref, head_ref])
    if proc.returncode != 0:
        return None
    sha = proc.stdout.strip()
    return sha or None


def _git_show_json_any(repo_root: Path, ref: str, rel_path: str) -> tuple[bool, Any]:
    proc = _run_git(repo_root, ["show", f"{ref}:{rel_path}"])
    if proc.returncode != 0:
        return False, None
    try:
        return True, json.loads(proc.stdout)
    except json.JSONDecodeError:
        return False, None


def _json_strict_equal(a: Any, b: Any) -> bool:
    if isinstance(a, bool) != isinstance(b, bool) or type(a) is not type(b):
        return False
    if isinstance(a, dict):
        if a.keys() != b.keys():
            return False
        return all(_json_strict_equal(a[k], b[k]) for k in a)
    if isinstance(a, list):
        if len(a) != len(b):
            return False
        return all(_json_strict_equal(x, y) for x, y in zip(a, b))
    return a == b


def _is_json_append_only(base_val: Any, head_val: Any, path_ctx: str = "$") -> str | None:
    if isinstance(base_val, bool) != isinstance(head_val, bool) or type(base_val) is not type(head_val):
        return f"{path_ctx}: type changed ({type(base_val).__name__} -> {type(head_val).__name__})"
    if isinstance(base_val, dict):
        for k, bv in base_val.items():
            if k not in head_val:
                return f"{path_ctx}.{k}: key removed"
            err = _is_json_append_only(bv, head_val[k], f"{path_ctx}.{k}")
            if err:
                return err
        return None
    if isinstance(base_val, list):
        if len(head_val) < len(base_val):
            return f"{path_ctx}: list shrunk ({len(base_val)} -> {len(head_val)})"
        for idx, (bv, hv) in enumerate(zip(base_val, head_val[: len(base_val)])):
            if not _json_strict_equal(bv, hv):
                return f"{path_ctx}[{idx}]: existing element mutated"
        return None
    if base_val != head_val:
        return f"{path_ctx}: value changed ({base_val!r} -> {head_val!r})"
    return None


def _git_show_json(repo_root: Path, ref: str, rel_path: str) -> dict[str, Any] | None:
    proc = _run_git(repo_root, ["show", f"{ref}:{rel_path}"])
    if proc.returncode != 0:
        return None
    try:
        return json.loads(proc.stdout)
    except json.JSONDecodeError:
        return None


def _compute_manifest_diff(
    repo_root: Path,
    base_ref: str,
    head_ref: str,
    changed_paths: list[str],
) -> dict[str, Any]:
    manifest_files = [p for p in changed_paths if p.startswith("manifests/") and p.endswith(".manifest.json")]
    added_ops: list[str] = []
    removed_ops: list[str] = []
    transitions: list[str] = []
    breaking = False

    for mp in manifest_files:
        base_doc = _git_show_json(repo_root, base_ref, mp) or {}
        head_doc = _git_show_json(repo_root, head_ref, mp)
        if head_doc is None and (repo_root / mp).is_file():
            try:
                head_doc = json.loads((repo_root / mp).read_text(encoding="utf-8"))
            except json.JSONDecodeError:
                head_doc = {}
        head_doc = head_doc or {}

        base_ops = {
            f"{op.get('subService', '')}.{op.get('operation', '')}": op.get("status", "")
            for op in base_doc.get("operations", [])
        }
        head_ops = {
            f"{op.get('subService', '')}.{op.get('operation', '')}": op.get("status", "")
            for op in head_doc.get("operations", [])
        }

        for svc, ops_map in base_doc.get("upstreamClassifications", {}).items():
            for op_name, meta in ops_map.items():
                base_ops.setdefault(f"{svc}.{op_name}", meta.get("status", ""))
        for svc, ops_map in head_doc.get("upstreamClassifications", {}).items():
            for op_name, meta in ops_map.items():
                head_ops.setdefault(f"{svc}.{op_name}", meta.get("status", ""))

        for k, st in sorted(head_ops.items()):
            if k not in base_ops:
                added_ops.append(f"{mp}:{k} ({st})")
            elif base_ops[k] != st:
                transitions.append(f"{mp}:{k}: {base_ops[k]} -> {st}")
                if base_ops[k] == "supported" and st in ("unsupported", "dev_only"):
                    breaking = True

        for k, st in sorted(base_ops.items()):
            if k not in head_ops:
                removed_ops.append(f"{mp}:{k} ({st})")
                if st == "supported":
                    breaking = True

    return {
        "manifestsChanged": manifest_files,
        "added": added_ops,
        "removed": removed_ops,
        "transitions": transitions,
        "breakingRegression": breaking,
    }


def _check_golden_vector_mutations(
    name_status: list[tuple[str, str, str | None]],
    per_file_diff: dict[str, list[tuple[str, str]]],
    repo_root: Path | None = None,
    base_ref: str = "origin/staging",
    head_ref: str = "HEAD",
) -> list[str]:
    mutated: list[str] = []
    flagged: set[str] = set()
    status_map: dict[str, str] = {}

    for st, path, old_path in name_status:
        status_map[path] = st
        if st.startswith("D") and path.startswith("conformance/vectors/"):
            mutated.append(f"{path} (deleted)")
            flagged.add(path)
        elif st.startswith("R") and old_path and old_path.startswith("conformance/vectors/"):
            mutated.append(f"{old_path} -> {path} (renamed)")
            flagged.add(path)

    effective_base = (_git_merge_base(repo_root, base_ref, head_ref) or base_ref) if repo_root else base_ref

    for path, entries in per_file_diff.items():
        if path in flagged or not path.startswith("conformance/vectors/"):
            continue
        if status_map.get(path, "").startswith("A"):
            continue

        if repo_root is not None and path.endswith(".json"):
            base_ok, base_doc = _git_show_json_any(repo_root, effective_base, path)
            head_ok, head_doc = _git_show_json_any(repo_root, head_ref, path)
            if base_ok and not head_ok:
                mutated.append(f"{path}: invalid or unreadable JSON in {head_ref}")
                continue
            if base_ok and head_ok:
                err = _is_json_append_only(base_doc, head_doc)
                if err:
                    mutated.append(f"{path}: {err}")
                continue

        added_lines = [line.strip() for sign, line in entries if sign == "+"]
        removed_lines = [line.strip() for sign, line in entries if sign == "-"]
        if not removed_lines:
            continue

        added_set = set(added_lines)
        for rem in removed_lines:
            if not rem or rem in ("{", "}", "[", "]", "},", "],"):
                continue
            # Pure append adds a trailing comma to the previously final line/brace.
            if (rem + ",") in added_set:
                continue
            mutated.append(f"{path}: removed/modified `{rem[:80]}`")
            break
    return mutated


def _check_assertions_and_skips(
    name_status: list[tuple[str, str, str | None]],
    per_file_diff: dict[str, list[tuple[str, str]]],
) -> list[str]:
    issues: list[str] = []
    for st, path, old_path in name_status:
        if st.startswith("R") and old_path and TEST_FILE_RE.search(old_path) and not TEST_FILE_RE.search(path):
            issues.append(f"{old_path} -> {path}: test file renamed to non-test path")

    total_added_asserts = 0
    total_removed_asserts = 0
    per_file_net_removals: list[str] = []

    for path, entries in per_file_diff.items():
        if not TEST_FILE_RE.search(path):
            continue
        raw_added = [line for sign, line in entries if sign == "+"]
        raw_removed = [line for sign, line in entries if sign == "-"]
        added_lines = [ln for ln in _strip_comments_from_diff_lines(raw_added, path) if ln.strip()]
        removed_lines = [ln for ln in _strip_comments_from_diff_lines(raw_removed, path) if ln.strip()]

        for line in added_lines:
            for pat in SKIP_PATTERNS:
                if pat.search(line):
                    issues.append(f"{path}: added test skip `{line.strip()[:80]}`")
                    break

        added_asserts = sum(1 for ln in added_lines if ASSERTION_RE.search(ln))
        removed_asserts = sum(1 for ln in removed_lines if ASSERTION_RE.search(ln))
        total_added_asserts += added_asserts
        total_removed_asserts += removed_asserts
        if removed_asserts > added_asserts:
            per_file_net_removals.append(f"{path} (-{removed_asserts}/+{added_asserts})")

    if total_removed_asserts > total_added_asserts:
        files_note = f" across [{', '.join(per_file_net_removals)}]" if per_file_net_removals else ""
        issues.append(
            f"net assertion deletion{files_note} (removed={total_removed_asserts}, added={total_added_asserts})"
        )
    return issues


def _next_nonempty_stripped(lines: list[str], start_idx: int) -> str | None:
    for j in range(start_idx + 1, len(lines)):
        s = lines[j].strip()
        if s:
            return s
    return None


def _check_anti_swallow_and_escape_hatches(
    per_file_diff: dict[str, list[tuple[str, str]]],
) -> list[str]:
    findings: list[str] = []
    code_exts = (".go", ".py", ".ts", ".tsx", ".java", ".cs")
    for path, entries in per_file_diff.items():
        if not path.endswith(code_exts):
            continue
        # Do not flag scanner test fixtures or the scanner itself for mentioning forbidden patterns.
        if path in ("scripts/pr_decision_card.py",) or path.startswith("scripts/tests/"):
            continue
        raw_added = [line for sign, line in entries if sign == "+"]
        if not raw_added:
            continue
        code_added = _strip_comments_from_diff_lines(raw_added, path)

        if path.endswith(".py"):
            for line in raw_added:
                stripped = line.strip()
                if re.search(r"#\s*type:\s*ignore\b", stripped):
                    findings.append(f"{path}: `# type: ignore` escape hatch")
            for idx, line in enumerate(code_added):
                stripped = line.strip()
                if re.search(r"\bexcept(?:\s+Exception(?:\s+as\s+\w+)?)?\s*:\s*pass\b", stripped):
                    findings.append(f"{path}: silent except/pass `{stripped[:70]}`")
                elif re.search(r"\bexcept(?:\s+Exception(?:\s+as\s+\w+)?)?\s*:\s*$", stripped):
                    if _next_nonempty_stripped(code_added, idx) == "pass":
                        findings.append(f"{path}: silent except/pass block")
        elif path.endswith((".ts", ".tsx")):
            for line in raw_added:
                stripped = line.strip()
                if re.search(r"@ts-ignore\b", stripped):
                    findings.append(f"{path}: TypeScript escape hatch `{stripped[:70]}`")
            for idx, line in enumerate(code_added):
                stripped = line.strip()
                if re.search(r":\s*any\b|\bas\s+any\b", stripped):
                    findings.append(f"{path}: TypeScript escape hatch `{stripped[:70]}`")
                if re.search(r"\bcatch\s*(?:\([^)]*\))?\s*\{\s*\}", stripped):
                    findings.append(f"{path}: empty catch block")
                elif re.search(r"\bcatch\s*(?:\([^)]*\))?\s*\{\s*$", stripped):
                    if _next_nonempty_stripped(code_added, idx) == "}":
                        findings.append(f"{path}: empty catch block")
        elif path.endswith((".java", ".cs")):
            for idx, line in enumerate(code_added):
                stripped = line.strip()
                if re.search(r"\bcatch\s*\([^)]*\)\s*\{\s*\}", stripped):
                    findings.append(f"{path}: empty catch block")
                elif re.search(r"\bcatch\s*\([^)]*\)\s*\{\s*$", stripped):
                    if _next_nonempty_stripped(code_added, idx) == "}":
                        findings.append(f"{path}: empty catch block")
        elif path.endswith(".go"):
            for line in raw_added:
                stripped = line.strip()
                # Flag bare //nolint or //nolint:<rule> without rationale comment.
                m = re.search(r"//\s*nolint(?::[a-zA-Z0-9_,-]+)?(.*)$", stripped)
                if m:
                    tail = m.group(1).strip()
                    rationale = tail.lstrip("/").strip()
                    if len(rationale) < 8:
                        findings.append(f"{path}: unjustified //nolint `{stripped[:70]}`")
    return findings


def _check_license_hygiene_and_fixture_leaks(
    per_file_diff: dict[str, list[tuple[str, str]]],
) -> tuple[list[str], list[str], list[str]]:
    license_hits: list[str] = []
    hygiene_hits: list[str] = []
    fixture_leaks: list[str] = []

    for path, entries in per_file_diff.items():
        added = [line for sign, line in entries if sign == "+"]
        if not added:
            continue

        is_notice_or_lock = path.endswith(LOCKFILE_OR_NOTICE_NAMES) or path.endswith(".csproj") or os.path.basename(path).startswith("LICENSE")
        if is_notice_or_lock:
            for line in added:
                m = FORBIDDEN_LICENSE_RE.search(line)
                if m:
                    license_hits.append(f"{path}: forbidden license `{m.group(1)}`")

        skip_hygiene = path in ("GEMINI.md", "scripts/pr_decision_card.py", ".coderabbit.yaml") or path.startswith(("scripts/tests/", "docs/architecture/"))
        if not skip_hygiene:
            for line in added:
                for tok in DEPRECATED_HYGIENE_TOKENS:
                    if tok in line:
                        hygiene_hits.append(f"{path}: deprecated token `{tok}`")

        # PRODUCTION_TEST_FIXTURE_LEAK: ADDED diff lines (+) ONLY on non-test Go files under bridges/.
        if path.startswith("bridges/") and path.endswith(".go") and not path.endswith("_test.go"):
            for line in _strip_comments_from_diff_lines(added, path):
                if not line.strip():
                    continue
                for tok in FIXTURE_LEAK_TOKENS:
                    if tok in line:
                        fixture_leaks.append(f"{path}: added test fixture literal `{tok}`")
                        break

    return license_hits, hygiene_hits, fixture_leaks


def _check_test_coupling_and_mock_only(
    name_status: list[tuple[str, str, str | None]],
    changed_paths: list[str],
    per_file_diff: dict[str, list[tuple[str, str]]],
) -> tuple[list[str], bool]:
    # 1. Go test coupling per bridges/internal/<pkg>
    modified_prod_pkgs: set[str] = set()
    modified_test_pkgs: set[str] = set()
    for path in changed_paths:
        if path.startswith("bridges/internal/") and path.endswith(".go"):
            pkg_dir = str(Path(path).parent)
            if path.endswith("_test.go"):
                modified_test_pkgs.add(pkg_dir)
            else:
                modified_prod_pkgs.add(pkg_dir)
    uncoupled = sorted(modified_prod_pkgs - modified_test_pkgs)

    # 2. MOCK_ONLY_TEST_WARNING
    added_test_files = [
        path
        for st, path, _ in name_status
        if st.startswith("A") and TEST_FILE_RE.search(path)
    ]
    mock_only_warning = False
    if added_test_files:
        touches_real_fidelity = any(
            p.startswith(("conformance/vectors/", "conformance/mockgcp/"))
            for p in changed_paths
        )
        if not touches_real_fidelity:
            all_added_tests_mock_only = True
            for tf in added_test_files:
                added_text = "\n".join(ln for sign, ln in per_file_diff.get(tf, []) if sign == "+")
                has_mock = bool(MOCK_FRAMEWORK_RE.search(added_text))
                has_real = bool(EMULATOR_OR_FAKE_RE.search(added_text))
                if not has_mock or has_real:
                    all_added_tests_mock_only = False
                    break
            mock_only_warning = all_added_tests_mock_only

    return uncoupled, mock_only_warning


def _concern_group(path: str) -> str:
    if path.startswith(("manifests/", "docs/specs/", "conformance/vectors/")):
        return "1. Spec/Manifest & Golden Vectors"
    if path.startswith("bridges/"):
        return "2. Stage 1 Go"
    if path.startswith("sdks/"):
        return "3. Stage 2 SDKs"
    if path.startswith(("terraform/", ".github/", "infra/", "scripts/", "Makefile")) or path in (
        "renovate.json",
        ".coderabbit.yaml",
        ".golangci.yml",
    ):
        return "4. Terraform/CI"
    return "5. Docs & Other"


def _compute_area_labels(changed_paths: list[str]) -> list[str]:
    labels: list[str] = []
    if any(p.startswith("bridges/pkg/bridgecore/") for p in changed_paths):
        labels.append("area/bridgecore")
    if any(
        p.startswith((
            "bridges/pkg/bridgecore/auth/",
            "bridges/pkg/bridgecore/cpguard/",
            "bridges/pkg/bridgecore/errmap/",
            "infra/",
        ))
        or p in ("bridges/Dockerfile.bridge", ".github/workflows/release.yml")
        for p in changed_paths
    ):
        labels.append("area/auth-security")
    if any(p.startswith(("bridges/internal/nosqlstore/", "bridges/pkg/querycore/")) for p in changed_paths):
        labels.append("area/nosql-pushdown")
    if any(p.startswith("sdks/") for p in changed_paths):
        labels.append("area/sdks")
    if any(p.startswith(("terraform/", "infra/")) for p in changed_paths):
        labels.append("area/terraform")
    if any(p.startswith("conformance/") for p in changed_paths):
        labels.append("area/conformance")
    if any(p.startswith("docs/") or p.endswith(".md") for p in changed_paths):
        labels.append("area/docs")
    return labels


def _implementation_loc_breakdown(
    changed_paths: list[str],
    numstat: dict[str, tuple[int, int]],
) -> dict[str, int]:
    buckets: dict[str, int] = {
        "stage1": 0,
        "go": 0,
        "python": 0,
        "typescript": 0,
        "java": 0,
        "dotnet": 0,
    }
    for p in changed_paths:
        if GENERATED_EXCLUDED_RE.search(p):
            continue
        loc = sum(numstat.get(p, (0, 0)))
        if p.startswith(("bridges/internal/", "bridges/pkg/querycore/")):
            buckets["stage1"] += loc
        elif p.startswith("sdks/go/"):
            buckets["go"] += loc
        elif p.startswith("sdks/python/"):
            buckets["python"] += loc
        elif p.startswith("sdks/typescript/"):
            buckets["typescript"] += loc
        elif p.startswith("sdks/java/"):
            buckets["java"] += loc
        elif p.startswith("sdks/dotnet/"):
            buckets["dotnet"] += loc
    return {k: v for k, v in buckets.items() if v > 0}


def generate_decision_card(
    repo_root: Path,
    base_ref: str = "origin/staging",
    head_ref: str = "HEAD",
    pr_body: str = "",
    pr_labels: list[str] | None = None,
    target_branch: str | None = None,
) -> tuple[dict[str, Any], str]:
    name_status = _git_name_status(repo_root, base_ref, head_ref)
    changed_paths = [p for _, p, _ in name_status]
    numstat = _git_numstat(repo_root, base_ref, head_ref)
    diff_text = _git_unified_diff(repo_root, base_ref, head_ref)
    per_file_diff = _parse_diff_per_file(diff_text)

    # 1. Context Slice
    slice_data = context_slice.build_context_slice(repo_root=repo_root, files=changed_paths)

    # 2. Security-Critical Paths
    security_paths = [p for p in changed_paths if p.startswith(HIGH_RISK_PREFIXES)]

    # 3. Manifest Operation Diff
    manifest_diff = _compute_manifest_diff(repo_root, base_ref, head_ref, changed_paths)

    # 4. Go Test Coupling & Mock-Only Check
    uncoupled_go_pkgs, mock_only_warning = _check_test_coupling_and_mock_only(
        name_status, changed_paths, per_file_diff
    )

    # 5. License, Hygiene & PRODUCTION_TEST_FIXTURE_LEAK
    license_hits, hygiene_hits, fixture_leaks = _check_license_hygiene_and_fixture_leaks(per_file_diff)

    # 6. Tier-A Parity Status
    tier_a_reg = context_slice.load_tier_a_registry(repo_root)
    if tier_a_reg:
        parity_res = check_tier_a_parity.evaluate_parity(
            registry=tier_a_reg,
            changed_files=changed_paths,
            pr_body=pr_body,
            pr_labels=pr_labels,
        )
    else:
        parity_res = {"summaryStatus": "N/A", "passed": True, "bridges": {}}

    # 7. Append-Only Golden Vector & Assertion-Deletion Guard
    golden_mutations = _check_golden_vector_mutations(
        name_status, per_file_diff, repo_root=repo_root, base_ref=base_ref, head_ref=head_ref
    )
    assertion_issues = _check_assertions_and_skips(name_status, per_file_diff)

    # 8. Anti-Swallow & Type-Escape-Hatch Diff Scanner
    escape_hatch_hits = _check_anti_swallow_and_escape_hatches(per_file_diff)

    # 9. Reviewable-LOC Budget & Concern Grouping
    reviewable_files = [p for p in changed_paths if not GENERATED_EXCLUDED_RE.search(p)]
    reviewable_loc = sum(sum(numstat.get(p, (0, 0))) for p in reviewable_files)
    non_generated_count = len(reviewable_files)

    if reviewable_loc <= 100:
        size_label = "size/S"
    elif reviewable_loc <= 250:
        size_label = "size/M"
    elif reviewable_loc <= 400:
        size_label = "size/L"
    else:
        size_label = "size/XL"

    comprehension_overload = reviewable_loc > 400 or non_generated_count > 10
    impl_breakdown = _implementation_loc_breakdown(changed_paths, numstat)

    concern_groups: dict[str, list[str]] = {}
    for p in changed_paths:
        concern_groups.setdefault(_concern_group(p), []).append(p)

    # Findings list
    findings: list[str] = []
    if manifest_diff["breakingRegression"]:
        findings.append("BREAKING_MANIFEST_REGRESSION")
    if uncoupled_go_pkgs:
        findings.append("MISSING_GO_TEST_COUPLING")
    if mock_only_warning:
        findings.append("MOCK_ONLY_TEST_WARNING")
    if license_hits:
        findings.append("FORBIDDEN_LICENSE")
    if hygiene_hits:
        findings.append("DEPRECATED_HYGIENE_TOKEN")
    if fixture_leaks:
        findings.append("PRODUCTION_TEST_FIXTURE_LEAK")
    if golden_mutations:
        findings.append("GOLDEN_VECTOR_MUTATED")
    if assertion_issues:
        findings.append("ASSERTION_REMOVED")
    if escape_hatch_hits:
        findings.append("ERROR_MASKING_OR_ESCAPE_HATCH")
    if comprehension_overload:
        findings.append("COMPREHENSION_OVERLOAD")

    # Risk classification
    do_not_merge_verify_spec = bool(fixture_leaks or golden_mutations or assertion_issues)
    high_risk = bool(
        security_paths
        or manifest_diff["breakingRegression"]
        or license_hits
        or do_not_merge_verify_spec
    )
    medium_risk = (not high_risk) and any(p.startswith(MEDIUM_RISK_PREFIXES) for p in changed_paths)

    if high_risk:
        risk_tier = "risk/high"
    elif medium_risk:
        risk_tier = "risk/medium"
    else:
        risk_tier = "risk/low"

    effective_target = target_branch or base_ref.removeprefix("origin/")
    canary_callout = ""
    if risk_tier == "risk/high" and effective_target == "staging":
        canary_callout = (
            "High-risk change — apply label `live-gcp-canary` + approve `gcp-live-train` "
            "to run a targeted ~6-min live-GCP probe before merging to `staging`."
        )

    labels: list[str] = []
    for slug in slice_data.get("matchedSlugs", []):
        labels.append(f"bridge/{slug}")
    labels.extend(_compute_area_labels(changed_paths))
    labels.append(size_label)
    labels.append(risk_tier)
    if do_not_merge_verify_spec:
        labels.append("do-not-merge/verify-spec")
    labels = sorted(set(labels))

    card_json: dict[str, Any] = {
        "schemaVersion": "decision-card.v1",
        "baseRef": base_ref,
        "headRef": head_ref,
        "riskTier": risk_tier,
        "sizeLabel": size_label,
        "reviewableLoc": reviewable_loc,
        "nonGeneratedFiles": non_generated_count,
        "totalChangedFiles": len(changed_paths),
        "labels": labels,
        "findings": findings,
        "canaryCallout": canary_callout,
        "contextSlice": slice_data,
        "securityPaths": security_paths,
        "manifestDiff": manifest_diff,
        "uncoupledGoPackages": uncoupled_go_pkgs,
        "mockOnlyTestWarning": mock_only_warning,
        "licenseHits": license_hits,
        "hygieneHits": hygiene_hits,
        "fixtureLeaks": fixture_leaks,
        "tierAParity": parity_res,
        "goldenVectorMutations": golden_mutations,
        "assertionIssues": assertion_issues,
        "escapeHatchHits": escape_hatch_hits,
        "comprehensionOverload": comprehension_overload,
        "implementationLocBreakdown": impl_breakdown,
        "concernGroups": concern_groups,
    }

    md = _render_markdown(card_json)
    return card_json, md


def _render_markdown(card: dict[str, Any]) -> str:
    manifest_summary = (
        f"BREAKING (`{len(card['manifestDiff']['transitions'])}` regressions)"
        if card["manifestDiff"]["breakingRegression"]
        else f"+{len(card['manifestDiff']['added'])} / -{len(card['manifestDiff']['removed'])} / ~{len(card['manifestDiff']['transitions'])}"
        if card["manifestDiff"]["manifestsChanged"]
        else "None"
    )
    coupling_summary = (
        f"WARN (`{', '.join(card['uncoupledGoPackages'])}`)"
        if card["uncoupledGoPackages"]
        else "OK"
    )
    if card["mockOnlyTestWarning"]:
        coupling_summary += " | `MOCK_ONLY_TEST_WARNING`"

    gv_count = len(card["goldenVectorMutations"]) + len(card["assertionIssues"])
    gv_summary = f"FAIL ({gv_count} issues)" if gv_count else "OK"
    escape_summary = f"WARN ({len(card['escapeHatchHits'])})" if card["escapeHatchHits"] else "OK"

    lic_parts = []
    if card["licenseHits"]:
        lic_parts.append(f"FORBIDDEN_LICENSE ({len(card['licenseHits'])})")
    if card["hygieneHits"]:
        lic_parts.append(f"HYGIENE ({len(card['hygieneHits'])})")
    if card["fixtureLeaks"]:
        lic_parts.append(f"PRODUCTION_TEST_FIXTURE_LEAK ({len(card['fixtureLeaks'])})")
    lic_summary = ", ".join(lic_parts) if lic_parts else "OK"

    loc_note = f"`{card['sizeLabel']}` ({card['reviewableLoc']} reviewable LOC / {card['nonGeneratedFiles']} files)"
    if card["comprehensionOverload"]:
        loc_note += " — `COMPREHENSION_OVERLOAD`"

    lines: list[str] = [
        "<!-- agy-decision-card -->",
        "## PR Decision Card",
        "",
        "| Check | Status |",
        "| :--- | :--- |",
        f"| **Risk Tier** | `{card['riskTier']}` |",
        f"| **Size & Reviewable LOC** | {loc_note} |",
        f"| **Subsystem Scope** | `{card['contextSlice']['scope']}` ({', '.join(f'`{s}`' for s in card['contextSlice']['matchedSlugs']) or 'none'}) |",
        f"| **Security-Critical Paths** | {', '.join(f'`{p}`' for p in card['securityPaths']) or 'None'} |",
        f"| **Manifest Operation Diff** | {manifest_summary} |",
        f"| **Test Coupling & Mock-Only** | {coupling_summary} |",
        f"| **Golden Vector / Assertion Guard** | {gv_summary} |",
        f"| **Anti-Swallow / Escape-Hatch** | {escape_summary} |",
        f"| **Tier-A Parity** | `{card['tierAParity']['summaryStatus']}` |",
        f"| **License & Hygiene** | {lic_summary} |",
        "",
    ]

    if card["canaryCallout"]:
        lines.extend([f"> **Warning:** {card['canaryCallout']}", ""])

    if card["findings"]:
        lines.append(f"**Triggered Flags:** {', '.join(f'`{f}`' for f in card['findings'])}")
        lines.append("")

    if card["implementationLocBreakdown"]:
        parts = ", ".join(f"{k}={v}" for k, v in card["implementationLocBreakdown"].items())
        lines.append(f"**Implementation LOC Breakdown:** {parts}")
        lines.append("")

    # Detailed diagnostics (compact)
    detail_items = (
        card["fixtureLeaks"]
        + card["licenseHits"]
        + card["hygieneHits"]
        + card["goldenVectorMutations"]
        + card["assertionIssues"]
        + card["escapeHatchHits"]
    )
    if detail_items:
        lines.append("### Flagged Findings")
        for item in detail_items[:25]:
            lines.append(f"- {item}")
        lines.append("")

    lines.append("### Concern-Grouped Blast Radius")
    for group_name in (
        "1. Spec/Manifest & Golden Vectors",
        "2. Stage 1 Go",
        "3. Stage 2 SDKs",
        "4. Terraform/CI",
        "5. Docs & Other",
    ):
        paths = card["concernGroups"].get(group_name, [])
        if not paths:
            continue
        lines.append(f"- **{group_name}** ({len(paths)}):")
        for p in paths[:20]:
            lines.append(f"  - `{p}`")
        if len(paths) > 20:
            lines.append(f"  - _(... and {len(paths) - 20} more)_")

    lines.extend(["", "<!-- agy-ai-summary-slot -->"])

    md = "\n".join(lines) + "\n"
    encoded = md.encode("utf-8")
    if len(encoded) > MAX_MARKDOWN_BYTES:
        slot = "\n<!-- agy-ai-summary-slot -->\n"
        suffix = f"\n\n_(Truncated to fit {MAX_MARKDOWN_BYTES} byte GitHub comment limit.)_{slot}".encode("utf-8")
        trimmed = encoded[: MAX_MARKDOWN_BYTES - len(suffix)].decode("utf-8", errors="ignore")
        md = trimmed + suffix.decode("utf-8")
    return md


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Generate deterministic PR Decision Card JSON and Markdown.")
    parser.add_argument("--base-ref", default="origin/staging", help="Git base ref (default: origin/staging).")
    parser.add_argument("--head-ref", default="HEAD", help="Git head ref (default: HEAD).")
    parser.add_argument("--out-json", required=True, help="Output path for decision card JSON.")
    parser.add_argument("--out-md", required=True, help="Output path for decision card Markdown.")
    parser.add_argument("--repo-root", default=None, help="Repository root override.")
    parser.add_argument("--pr-body-file", default=None, help="Optional PR body file path.")
    parser.add_argument("--pr-labels-json", default=None, help="Optional JSON array of PR label names.")
    parser.add_argument("--target-branch", default=None, help="PR target branch name override.")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    repo_root = Path(args.repo_root).resolve() if args.repo_root else Path(__file__).resolve().parent.parent

    if args.pr_body_file:
        pr_body = Path(args.pr_body_file).read_text(encoding="utf-8")
    else:
        pr_body = os.environ.get("PR_BODY", "")

    labels_raw = args.pr_labels_json if args.pr_labels_json is not None else os.environ.get("PR_LABELS_JSON", "[]")
    try:
        parsed_labels = json.loads(labels_raw or "[]")
        pr_labels = [str(x) for x in parsed_labels] if isinstance(parsed_labels, list) else []
    except json.JSONDecodeError:
        pr_labels = []

    card_json, md = generate_decision_card(
        repo_root=repo_root,
        base_ref=args.base_ref,
        head_ref=args.head_ref,
        pr_body=pr_body,
        pr_labels=pr_labels,
        target_branch=args.target_branch,
    )

    out_json = Path(args.out_json)
    out_json.parent.mkdir(parents=True, exist_ok=True)
    out_json.write_text(json.dumps(card_json, indent=2) + "\n", encoding="utf-8")

    out_md = Path(args.out_md)
    out_md.parent.mkdir(parents=True, exist_ok=True)
    out_md.write_text(md, encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
