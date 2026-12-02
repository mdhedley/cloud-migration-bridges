#!/usr/bin/env python3
"""Deterministic manifest-driven context slicer for cloud-migration-bridges."""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path
from typing import Any

SLUG_TO_GO_PKG: dict[str, tuple[str, str]] = {
    "aws-dynamodb":             ("bridges/cmd/aws-dynamodb",             "bridges/internal/ddb"),
    "azure-cosmos-nosql":       ("bridges/cmd/azure-cosmos-nosql",       "bridges/internal/cosmos"),
    "aws-sqs-sns":              ("bridges/cmd/aws-sqs-sns",              "bridges/internal/sqssns"),
    "azure-servicebus-queues":  ("bridges/cmd/azure-servicebus-queues",  "bridges/internal/servicebus"),
    "aws-eventbridge":          ("bridges/cmd/aws-eventbridge",          "bridges/internal/eventbridge"),
    "azure-eventgrid":          ("bridges/cmd/azure-eventgrid",          "bridges/internal/eventgrid"),
    "aws-kinesis":              ("bridges/cmd/aws-kinesis",              "bridges/internal/kinesis"),
    "azure-eventhubs":          ("bridges/cmd/azure-eventhubs",          "bridges/internal/eventhubs"),
    "azure-blob-storage":       ("bridges/cmd/azure-blob-storage",       "bridges/internal/azblob"),
    "aws-s3-advanced":          ("bridges/cmd/aws-s3-advanced",          "bridges/internal/s3adv"),
    "secrets-config-kms":       ("bridges/cmd/secrets-config-kms",       "bridges/internal/secretskms"),
    "serverless-runtime-shims": ("bridges/cmd/serverless-runtime-shims", "bridges/internal/serverlessshims"),
    "genai-bedrock-aoai":       ("bridges/cmd/genai-bedrock-aoai",       "bridges/internal/genai"),
    "workflows-stepfunctions":  ("bridges/cmd/workflows-stepfunctions",  "bridges/internal/workflows"),
    "identity-cognito-entra":   ("bridges/cmd/identity-cognito-entra",   "bridges/internal/identity"),
}

QUERYCORE_TO_SLUG: dict[str, str] = {
    "ddbcore": "aws-dynamodb",
    "cosmoscore": "azure-cosmos-nosql",
    "snscore": "aws-sqs-sns",
    "sbcore": "azure-servicebus-queues",
}

SDK_DIR_TO_SLUG: dict[str, str] = {
    "sdks/go/awsdynamodb": "aws-dynamodb",
    "sdks/go/azcosmos": "azure-cosmos-nosql",
    "sdks/go/awssqssns": "aws-sqs-sns",
    "sdks/go/azservicebus": "azure-servicebus-queues",
    "sdks/go/azblob": "azure-blob-storage",
    "sdks/go/s3adv": "aws-s3-advanced",
    "sdks/go/secretskms": "secrets-config-kms",
    "sdks/python/packages/aws-dynamodb": "aws-dynamodb",
    "sdks/python/packages/azure-cosmos-nosql": "azure-cosmos-nosql",
    "sdks/python/packages/aws-sqs-sns": "aws-sqs-sns",
    "sdks/python/packages/azure-servicebus-queues": "azure-servicebus-queues",
    "sdks/python/packages/azure-blob-storage": "azure-blob-storage",
    "sdks/python/packages/aws-s3-advanced": "aws-s3-advanced",
    "sdks/python/packages/secrets-config-kms": "secrets-config-kms",
    "sdks/typescript/packages/aws-dynamodb": "aws-dynamodb",
    "sdks/typescript/packages/azure-cosmos-nosql": "azure-cosmos-nosql",
    "sdks/typescript/packages/aws-sqs-sns": "aws-sqs-sns",
    "sdks/typescript/packages/azure-servicebus-queues": "azure-servicebus-queues",
    "sdks/typescript/packages/azure-blob-storage": "azure-blob-storage",
    "sdks/typescript/packages/aws-s3-advanced": "aws-s3-advanced",
    "sdks/typescript/packages/secrets-config-kms": "secrets-config-kms",
    "sdks/java/aws-dynamodb": "aws-dynamodb",
    "sdks/java/azure-cosmos-nosql": "azure-cosmos-nosql",
    "sdks/java/aws-sqs-sns": "aws-sqs-sns",
    "sdks/java/azure-servicebus-queues": "azure-servicebus-queues",
    "sdks/java/azure-blob-storage": "azure-blob-storage",
    "sdks/java/aws-s3-advanced": "aws-s3-advanced",
    "sdks/java/secrets-config-kms": "secrets-config-kms",
    "sdks/dotnet/src/CloudMigrationBridges.Aws.DynamoDb": "aws-dynamodb",
    "sdks/dotnet/tests/CloudMigrationBridges.Aws.DynamoDb.Tests": "aws-dynamodb",
    "sdks/dotnet/src/CloudMigrationBridges.Azure.Cosmos": "azure-cosmos-nosql",
    "sdks/dotnet/tests/CloudMigrationBridges.Azure.Cosmos.Tests": "azure-cosmos-nosql",
    "sdks/dotnet/src/CloudMigrationBridges.Aws.SqsSns": "aws-sqs-sns",
    "sdks/dotnet/tests/CloudMigrationBridges.Aws.SqsSns.Tests": "aws-sqs-sns",
    "sdks/dotnet/src/CloudMigrationBridges.Azure.ServiceBus": "azure-servicebus-queues",
    "sdks/dotnet/tests/CloudMigrationBridges.Azure.ServiceBus.Tests": "azure-servicebus-queues",
    "sdks/dotnet/src/CloudMigrationBridges.Azure.BlobStorage": "azure-blob-storage",
    "sdks/dotnet/tests/CloudMigrationBridges.Azure.BlobStorage.Tests": "azure-blob-storage",
    "sdks/dotnet/src/CloudMigrationBridges.Aws.S3Advanced": "aws-s3-advanced",
    "sdks/dotnet/tests/CloudMigrationBridges.Aws.S3Advanced.Tests": "aws-s3-advanced",
    "sdks/dotnet/src/CloudMigrationBridges.SecretsConfigKms": "secrets-config-kms",
    "sdks/dotnet/tests/CloudMigrationBridges.SecretsConfigKms.Tests": "secrets-config-kms",
}

NATIVE_6WAY_ROOTS: dict[str, list[str]] = {
    "azure-blob-storage": [
        "bridges/internal/azblob",
        "sdks/go/azblob",
        "sdks/python/packages/azure-blob-storage",
        "sdks/typescript/packages/azure-blob-storage",
        "sdks/java/azure-blob-storage",
        "sdks/dotnet/src/CloudMigrationBridges.Azure.BlobStorage",
    ],
    "aws-s3-advanced": [
        "bridges/internal/s3adv",
        "sdks/go/s3adv",
        "sdks/python/packages/aws-s3-advanced",
        "sdks/typescript/packages/aws-s3-advanced",
        "sdks/java/aws-s3-advanced",
        "sdks/dotnet/src/CloudMigrationBridges.Aws.S3Advanced",
    ],
    "secrets-config-kms": [
        "bridges/internal/secretskms",
        "sdks/go/secretskms",
        "sdks/python/packages/secrets-config-kms",
        "sdks/typescript/packages/secrets-config-kms",
        "sdks/java/secrets-config-kms",
        "sdks/dotnet/src/CloudMigrationBridges.SecretsConfigKms",
    ],
}

CORE_HOST_ROOTS: list[str] = [
    "sdks/python/packages/core",
    "sdks/typescript/packages/core",
    "sdks/java/core",
    "sdks/dotnet/src/CloudMigrationBridges.Core",
]

GCSSTORE_ENTRYPOINTS: list[str] = [
    "bridges/internal/gcsstore/types.go",
    "bridges/internal/gcsstore/memory.go",
    "bridges/internal/gcsstore/http_emulator.go",
]


def _norm(path: str) -> str:
    p = path.strip().replace("\\", "/")
    while p.startswith("./"):
        p = p[2:]
    return p


def _dedup(items: list[str]) -> list[str]:
    seen: set[str] = set()
    out: list[str] = []
    for item in items:
        if item and item not in seen:
            seen.add(item)
            out.append(item)
    return out


def load_manifest_index(repo_root: Path) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
    """Return (slug -> manifest_record, manifest_rel_path -> manifest_record)."""
    by_slug: dict[str, dict[str, Any]] = {}
    by_path: dict[str, dict[str, Any]] = {}
    manifests_dir = repo_root / "manifests"
    if not manifests_dir.is_dir():
        return by_slug, by_path

    for mf in sorted(manifests_dir.glob("*.manifest.json")):
        rel = mf.relative_to(repo_root).as_posix()
        data = json.loads(mf.read_text(encoding="utf-8"))
        rec = {"path": rel, "data": data}
        by_path[rel] = rec
        bridge_id = data.get("bridgeId", "")
        if bridge_id:
            by_slug[bridge_id] = rec
        for tf_mod in data.get("terraformModules", []):
            slug = tf_mod.removeprefix("//terraform/modules/")
            if slug:
                by_slug[slug] = rec
    return by_slug, by_path


def load_tier_a_registry(repo_root: Path) -> dict[str, Any]:
    reg_path = repo_root / "manifests" / "tier-a-parity.json"
    if not reg_path.is_file():
        return {}
    return json.loads(reg_path.read_text(encoding="utf-8"))


def _git_diff_files(repo_root: Path, base_ref: str) -> list[str]:
    proc = subprocess.run(
        ["git", "diff", "--name-only", f"{base_ref}...HEAD"],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        proc = subprocess.run(
            ["git", "diff", "--name-only", base_ref],
            cwd=repo_root,
            capture_output=True,
            text=True,
            check=False,
        )
    if proc.returncode != 0:
        return []
    return [_norm(line) for line in proc.stdout.splitlines() if line.strip()]


def _infer_slugs_from_files(
    files: list[str],
    by_slug: dict[str, dict[str, Any]],
    by_path: dict[str, dict[str, Any]],
    tier_a: dict[str, Any],
) -> tuple[list[str], bool]:
    """Return (matched_slugs, abi_touched)."""
    matched: list[str] = []
    abi_touched = False

    pkg_to_slug = {go_pkg: slug for slug, (_, go_pkg) in SLUG_TO_GO_PKG.items()}
    cmd_to_slug = {cmd_dir: slug for slug, (cmd_dir, _) in SLUG_TO_GO_PKG.items()}
    spec_to_slugs: dict[str, list[str]] = {}
    for slug, rec in by_slug.items():
        if slug not in SLUG_TO_GO_PKG:
            continue
        for sp in rec["data"].get("specPaths", []):
            spec_to_slugs.setdefault(sp, []).append(slug)

    gv_to_slugs: dict[str, list[str]] = {}
    for slug, bcfg in tier_a.get("bridges", {}).items():
        for gv in bcfg.get("goldenVectors", []):
            gv_to_slugs.setdefault(gv, []).append(slug)

    for raw_f in files:
        f = _norm(raw_f)
        if not f:
            continue

        if f.startswith("bridges/pkg/querycore/abi/") or f.startswith("bridges/pkg/querycore/batchcodec/"):
            abi_touched = True
            for slug, bcfg in tier_a.get("bridges", {}).items():
                if bcfg.get("mode") == "wasm_kernel_backed":
                    matched.append(slug)
            continue

        if f.startswith(("bridges/pkg/querycore/coretypes/", "bridges/pkg/querycore/cmd/wasmkernel/")):
            for slug, bcfg in tier_a.get("bridges", {}).items():
                if bcfg.get("mode") == "wasm_kernel_backed":
                    matched.append(slug)
            continue

        if f.startswith("bridges/pkg/querycore/"):
            parts = f.split("/")
            if len(parts) >= 4 and parts[3] in QUERYCORE_TO_SLUG:
                matched.append(QUERYCORE_TO_SLUG[parts[3]])
                continue

        matched_prefix = False
        for cmd_dir, slug in cmd_to_slug.items():
            if f == cmd_dir or f.startswith(cmd_dir + "/"):
                matched.append(slug)
                matched_prefix = True
                break
        if matched_prefix:
            continue

        for go_pkg, slug in pkg_to_slug.items():
            if f == go_pkg or f.startswith(go_pkg + "/"):
                matched.append(slug)
                matched_prefix = True
                break
        if matched_prefix:
            continue

        if f.startswith("terraform/modules/"):
            parts = f.split("/")
            if len(parts) >= 3 and parts[2] in SLUG_TO_GO_PKG:
                matched.append(parts[2])
                continue

        if f in by_path:
            rec = by_path[f]
            bid = rec["data"].get("bridgeId", "")
            if bid in SLUG_TO_GO_PKG:
                matched.append(bid)
            else:
                for tm in rec["data"].get("terraformModules", []):
                    s = tm.removeprefix("//terraform/modules/")
                    if s in SLUG_TO_GO_PKG:
                        matched.append(s)
            continue

        if f in spec_to_slugs:
            candidates = spec_to_slugs[f]
            exact = [s for s in candidates if s in Path(f).stem]
            matched.extend(exact if exact else candidates)
            continue

        for sdk_root, slug in SDK_DIR_TO_SLUG.items():
            if f == sdk_root or f.startswith(sdk_root + "/"):
                matched.append(slug)
                matched_prefix = True
                break
        if matched_prefix:
            continue

        if f in gv_to_slugs:
            matched.extend(gv_to_slugs[f])
            continue

    return _dedup(matched), abi_touched


def _determine_scope(
    matched_slugs: list[str],
    files: list[str],
    bridgecore_touched: bool,
) -> str:
    if bridgecore_touched:
        return "shared-bridgecore"
    if len(matched_slugs) > 1:
        return "multi-bridge"
    if len(matched_slugs) == 1:
        return "single-bridge"
    if files:
        doc_prefixes = ("docs/", "ROADMAP.md", "README.md", "CONTRIBUTING.md", "GOVERNANCE.md", "SECURITY.md", "LICENSE", "THIRD_PARTY_NOTICES.md", "GEMINI.md", "AGENTS.md", "CLAUDE.md")
        if all(f.startswith(doc_prefixes) or f.endswith(".md") for f in files):
            return "docs-only"
        return "infra-ci"
    return "docs-only"


def build_context_slice(
    repo_root: Path,
    bridges: list[str] | None = None,
    files: list[str] | None = None,
    git_diff_base: str | None = None,
    max_files: int = 18,
) -> dict[str, Any]:
    by_slug, by_path = load_manifest_index(repo_root)
    tier_a = load_tier_a_registry(repo_root)

    for slug in bridges or []:
        if slug not in SLUG_TO_GO_PKG:
            raise ValueError(f"Unknown bridge slug: {slug!r}. Known slugs: {', '.join(sorted(SLUG_TO_GO_PKG))}")

    input_files: list[str] = [_norm(f) for f in (files or []) if _norm(f)]
    if git_diff_base:
        input_files = _dedup(input_files + _git_diff_files(repo_root, git_diff_base))

    inferred_slugs, abi_touched = _infer_slugs_from_files(input_files, by_slug, by_path, tier_a)
    matched_slugs = _dedup(list(bridges or []) + inferred_slugs)

    bridgecore_touched = any(f.startswith("bridges/pkg/bridgecore/") for f in input_files)
    nosql_touched = any(
        f.startswith(("bridges/internal/ddb/", "bridges/internal/cosmos/", "bridges/pkg/querycore/ddbcore/", "bridges/pkg/querycore/cosmoscore/"))
        for f in input_files
    ) or any(s in ("aws-dynamodb", "azure-cosmos-nosql") for s in matched_slugs)
    gcs_touched = any(
        f.startswith(("bridges/internal/azblob/", "bridges/internal/s3adv/"))
        for f in input_files
    ) or any(s in ("azure-blob-storage", "aws-s3-advanced") for s in matched_slugs)

    manifests_out: list[str] = []
    specs_out: list[str] = []
    tf_out: list[str] = []
    code_paths: list[str] = []
    context_candidates: list[str] = []
    tier_a_targets: dict[str, Any] = {}

    if (repo_root / "GEMINI.md").is_file():
        context_candidates.append("GEMINI.md")

    if bridgecore_touched:
        code_paths.append("bridges/pkg/bridgecore/pipeline.go")
        context_candidates.append("bridges/pkg/bridgecore/pipeline.go")

    effective_max_files = max_files
    tier_a_bridges = tier_a.get("bridges", {})

    for slug in matched_slugs:
        rec = by_slug.get(slug)
        if rec:
            manifests_out.append(rec["path"])
            context_candidates.append(rec["path"])

            all_specs = list(rec["data"].get("specPaths", []))
            slug_specs = [sp for sp in all_specs if slug in Path(sp).stem]
            chosen_specs = slug_specs if slug_specs else all_specs
            specs_out.extend(chosen_specs)
            context_candidates.extend(chosen_specs)

            all_tf = [m.removeprefix("//") for m in rec["data"].get("terraformModules", [])]
            target_tf = f"terraform/modules/{slug}"
            if target_tf in all_tf:
                tf_out.append(target_tf)
            else:
                tf_out.extend(all_tf)

        cmd_dir, go_pkg = SLUG_TO_GO_PKG[slug]
        code_paths.append(go_pkg)
        context_candidates.append(go_pkg)
        if (repo_root / cmd_dir).exists():
            code_paths.append(cmd_dir)

        if slug in tier_a_bridges:
            bcfg = tier_a_bridges[slug]
            mode = bcfg.get("mode", "")
            gvs = list(bcfg.get("goldenVectors", []))
            tcmds = dict(bcfg.get("testCommands", {}))
            if (repo_root / "AGENTS.md").is_file():
                context_candidates.append("AGENTS.md")

            if mode == "wasm_kernel_backed":
                for qp in bcfg.get("queryCorePaths", []):
                    qdir = qp.split("/**")[0] if "/**" in qp else (str(Path(qp).parent) if "*" in qp else qp)
                    code_paths.append(qdir)
                    context_candidates.append(qdir)
                context_candidates.append("sdks/wasm/bridge-kernel.wasm")
                context_candidates.append("scripts/build_wasm_kernel.sh")
                if any(f.startswith("bridges/pkg/querycore/coretypes/") for f in input_files):
                    code_paths.append("bridges/pkg/querycore/coretypes")
                    context_candidates.append("bridges/pkg/querycore/coretypes")
                if any(f.startswith("bridges/pkg/querycore/cmd/wasmkernel/") for f in input_files):
                    code_paths.append("bridges/pkg/querycore/cmd/wasmkernel")
                    context_candidates.append("bridges/pkg/querycore/cmd/wasmkernel")
                if abi_touched:
                    for core_root in CORE_HOST_ROOTS:
                        code_paths.append(core_root)
                        context_candidates.append(core_root)
                for gv in gvs:
                    if (repo_root / gv).exists():
                        context_candidates.append(gv)
                tier_a_targets[slug] = {
                    "mode": mode,
                    "targets": ["stage1", "go", "python", "typescript", "java", "dotnet"],
                    "goldenVectors": gvs,
                    "testCommands": tcmds,
                }
            elif mode == "native_6way_sync":
                roots = NATIVE_6WAY_ROOTS.get(slug, [])
                for r in roots:
                    code_paths.append(r)
                    context_candidates.append(r)
                for gv in gvs:
                    if (repo_root / gv).exists():
                        context_candidates.append(gv)
                # Ensure 6-way sync targets are not prematurely truncated by default budget.
                effective_max_files = max(effective_max_files, len(_dedup(context_candidates)) + 4)
                tier_a_targets[slug] = {
                    "mode": mode,
                    "targets": ["stage1", "go", "python", "typescript", "java", "dotnet"],
                    "goldenVectors": gvs,
                    "testCommands": tcmds,
                }

    if nosql_touched:
        code_paths.append("bridges/internal/nosqlstore/store.go")
        context_candidates.append("bridges/internal/nosqlstore/store.go")

    if gcs_touched:
        for ep in GCSSTORE_ENTRYPOINTS:
            if (repo_root / ep).exists():
                code_paths.append(ep)
                context_candidates.append(ep)

    for f in input_files:
        if (repo_root / f).exists():
            context_candidates.append(f)

    deduped_context = _dedup(context_candidates)
    truncated = len(deduped_context) > effective_max_files
    final_context = deduped_context[:effective_max_files] if effective_max_files > 0 else deduped_context

    scope = _determine_scope(matched_slugs, input_files, bridgecore_touched)

    return {
        "schemaVersion": "context.slice.v1",
        "scope": scope,
        "matchedSlugs": matched_slugs,
        "manifests": _dedup(manifests_out),
        "specs": _dedup(specs_out),
        "terraformModules": _dedup(tf_out),
        "codePaths": _dedup(code_paths),
        "tierAParityTargets": tier_a_targets,
        "e2eTargets": [f"--bridge {s}" for s in matched_slugs],
        "contextFiles": final_context,
        "truncated": truncated,
    }


def _format_markdown(data: dict[str, Any]) -> str:
    lines = [
        f"## Context Slice (`{data['schemaVersion']}`)",
        f"- **Scope:** `{data['scope']}`",
        f"- **Matched Slugs:** {', '.join(f'`{s}`' for s in data['matchedSlugs']) or '_(none)_'}",
        f"- **Manifests:** {', '.join(f'`{m}`' for m in data['manifests']) or '_(none)_'}",
        f"- **Specs:** {', '.join(f'`{s}`' for s in data['specs']) or '_(none)_'}",
        f"- **Terraform Modules:** {', '.join(f'`{t}`' for t in data['terraformModules']) or '_(none)_'}",
        f"- **Truncated:** `{str(data['truncated']).lower()}`",
        "",
        "### Context Files",
    ]
    for cf in data["contextFiles"]:
        lines.append(f"- `{cf}`")
    if data["tierAParityTargets"]:
        lines.append("")
        lines.append("### Tier-A Parity Targets")
        for slug, info in data["tierAParityTargets"].items():
            lines.append(f"- **`{slug}`** (`{info['mode']}`): vectors={', '.join(f'`{g}`' for g in info['goldenVectors'])}")
    return "\n".join(lines)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Deterministic context slicer for cloud-migration-bridges.")
    parser.add_argument("--bridge", action="append", default=[], help="Canonical bridge slug (repeatable).")
    parser.add_argument("--files", nargs="*", default=[], help="Changed file paths to slice.")
    parser.add_argument("--git-diff-base", default=None, help="Optional git base ref to diff against HEAD.")
    parser.add_argument("--max-files", type=int, default=18, help="Maximum context files to return (default: 18).")
    parser.add_argument("--format", choices=("json", "paths", "markdown"), default="json", help="Output format.")
    parser.add_argument("--repo-root", default=None, help="Repository root override (default: parent of scripts/).")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.max_files < 1:
        print("ERROR: --max-files must be >= 1", file=sys.stderr)
        return 2
    repo_root = Path(args.repo_root).resolve() if args.repo_root else Path(__file__).resolve().parent.parent
    try:
        result = build_context_slice(
            repo_root=repo_root,
            bridges=args.bridge,
            files=args.files,
            git_diff_base=args.git_diff_base,
            max_files=args.max_files,
        )
    except ValueError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2

    if args.format == "json":
        print(json.dumps(result, indent=2))
    elif args.format == "paths":
        for p in result["contextFiles"]:
            print(p)
    else:
        print(_format_markdown(result))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
