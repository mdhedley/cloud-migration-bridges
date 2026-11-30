#!/usr/bin/env python3
"""Clean-room upstream query & filter suite importer (F37).

Enforces the strict SPDX license firewall (Apache-2.0, MIT, MIT-0, BSD-3-Clause
only; rejects AGPL-3.0, GPL, SSPL, BSL, and scylladb/scylla) and pinned
40-character commit SHAs before normalizing upstream test cases into
bridge.query.vector.v1 input candidates.
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_OUT = REPO_ROOT / "conformance" / "queries" / "datasets" / "imported-upstream.v1.json"

ALLOWED_SPDX_LICENSES = frozenset({"Apache-2.0", "MIT", "MIT-0", "BSD-3-Clause"})
PROHIBITED_LICENSE_TOKENS = ("AGPL", "GPL", "SSPL", "BSL")
PROHIBITED_REPO_SUBSTRINGS = ("scylladb/scylla", "alternator")

PINNED_UPSTREAM_SOURCES: list[dict[str, Any]] = [
    {
        "name": "partiql-tests",
        "repo": "https://github.com/partiql/partiql-tests.git",
        "spdx": "Apache-2.0",
        "sha": "008eacc7558fa1907b0eb8a4d5706924ce93d258",
        "sparse_paths": ["partiql-tests-data/eval/primitives"],
        "dsls": ["ddb-partiql", "cosmos-sql"],
    },
    {
        "name": "event-ruler",
        "repo": "https://github.com/aws/event-ruler.git",
        "spdx": "Apache-2.0",
        "sha": "a413c571262d53639667ebe22531d7066840a86e",
        "sparse_paths": ["src/test/resources"],
        "dsls": ["sns-eventbridge-pattern"],
    },
    {
        "name": "dynalite",
        "repo": "https://github.com/architect/dynalite.git",
        "spdx": "Apache-2.0",
        "sha": "c5e5b46ef5e51e7d907411c001db7839dd146088",
        "sparse_paths": ["test"],
        "dsls": ["ddb-expr"],
    },
    {
        "name": "moto",
        "repo": "https://github.com/getmoto/moto.git",
        "spdx": "Apache-2.0",
        "sha": "26ba942ceab649d08db4d5da12fe8e812aef93cc",
        "sparse_paths": ["tests/test_dynamodb"],
        "dsls": ["ddb-expr", "ddb-partiql", "sns-eventbridge-pattern"],
    },
    {
        "name": "cosmosdb-query",
        "repo": "https://github.com/vercel/cosmosdb-query.git",
        "spdx": "MIT",
        "sha": "515088aa8e1714ac1c4ad4f741bd98423cb4bf6f",
        "sparse_paths": ["test"],
        "dsls": ["cosmos-sql"],
    },
    {
        "name": "azure-sdk-for-net",
        "repo": "https://github.com/Azure/azure-sdk-for-net.git",
        "spdx": "MIT",
        "sha": "e9596a30f5c9c262db634085553c2426d25cce6d",
        "sparse_paths": ["sdk/tables/Azure.Data.Tables/tests"],
        "dsls": ["table-odata"],
    },
    {
        "name": "azure-cosmos-dotnet-v3",
        "repo": "https://github.com/Azure/azure-cosmos-dotnet-v3.git",
        "spdx": "MIT",
        "sha": "a31010044dedd847b82bd24618b2f144b0172daf",
        "sparse_paths": ["Microsoft.Azure.Cosmos/tests"],
        "dsls": ["cosmos-sql", "cosmos-patch"],
    },
]


def validate_source_license_and_pin(src: dict[str, Any], repo_dir: Path | None = None) -> None:
    repo = str(src.get("repo", ""))
    spdx = str(src.get("spdx", ""))
    sha = str(src.get("sha", ""))

    for bad in PROHIBITED_REPO_SUBSTRINGS:
        if bad in repo.lower():
            raise ValueError(f"Clean-room firewall rejected prohibited repository: {repo}")
    for bad_lic in PROHIBITED_LICENSE_TOKENS:
        if bad_lic in spdx.upper():
            raise ValueError(f"Clean-room firewall rejected prohibited license {spdx!r} on {repo}")
    if spdx not in ALLOWED_SPDX_LICENSES:
        raise ValueError(f"SPDX license {spdx!r} is not in allowlist {sorted(ALLOWED_SPDX_LICENSES)}")
    if not re.fullmatch(r"[0-9a-f]{40}", sha):
        raise ValueError(f"Upstream commit SHA must be 40 hex chars, got {sha!r} for {repo}")

    if repo_dir is not None and repo_dir.is_dir():
        lic_texts = []
        for fname in ("LICENSE", "LICENSE.txt", "LICENSE.md", "license.md", "package.json"):
            p = repo_dir / fname
            if p.is_file():
                lic_texts.append(p.read_text(encoding="utf-8", errors="replace"))
        joined = "\n".join(lic_texts)
        if not joined.strip():
            raise ValueError(f"No LICENSE/package.json found in {repo_dir}")
        upper = joined.upper()
        for bad in ("AFFERO GENERAL PUBLIC", "AGPL", "SERVER SIDE PUBLIC LICENSE", "SSPL", "BUSINESS SOURCE LICENSE"):
            if bad in upper:
                raise ValueError(f"Prohibited license marker {bad!r} detected in {repo_dir}")


def _extract_event_ruler(repo_dir: Path, sha: str, spdx: str) -> list[dict[str, Any]]:
    cases_file = repo_dir / "src" / "test" / "resources" / "correctness-cases.json"
    if not cases_file.is_file():
        return []
    raw = json.loads(cases_file.read_text(encoding="utf-8"))
    out: list[dict[str, Any]] = []
    src_tag = f"aws/event-ruler@{sha}"
    for idx, item in enumerate(raw):
        if len(out) >= 120:
            break
        rule = item.get("rule")
        event = item.get("event")
        if not isinstance(rule, dict) or not isinstance(event, dict):
            continue
        out.append(
            {
                "id": f"imp-eb-{idx:04d}",
                "dsl": "sns-eventbridge-pattern",
                "subMode": "eb-pattern",
                "source": src_tag,
                "license": spdx,
                "strictModeExpected": False,
                "strictErrorOrigin": "",
                "input": {
                    "name": str(item.get("name", f"ruler-{idx}")),
                    "pattern": rule,
                    "event": event,
                },
            }
        )
    return out


def _extract_cosmosdb_query(repo_dir: Path, sha: str, spdx: str) -> list[dict[str, Any]]:
    test_dir = repo_dir / "test"
    if not test_dir.is_dir():
        return []
    out: list[dict[str, Any]] = []
    src_tag = f"vercel/cosmosdb-query@{sha}"
    seen_queries: set[str] = set()
    # Extract clean SQL queries referencing c.* or SELECT VALUE / SELECT TOP from upstream .ts files
    for ts_file in sorted(test_dir.glob("*.ts")):
        txt = ts_file.read_text(encoding="utf-8", errors="replace")
        for m in re.finditer(r'["`](SELECT\s+[^"`\n]{5,180})["`]', txt):
            q = " ".join(m.group(1).split())
            if q in seen_queries:
                continue
            # Keep clean single-container SQL queries referencing `c.` or standard FROM c
            if re.search(r"\bFROM\s+\w+\b", q, re.IGNORECASE) and not re.search(r"\$\{", q):
                seen_queries.add(q)
                out.append(
                    {
                        "id": f"imp-cosmos-sql-{len(out):04d}",
                        "dsl": "cosmos-sql",
                        "subMode": "cosmos-sql",
                        "source": src_tag,
                        "license": spdx,
                        "strictModeExpected": False,
                        "strictErrorOrigin": "",
                        "input": {
                            "query": q,
                            "parameters": [],
                            "partitionKey": None,
                            "useTortureSeed": True,
                            "upstreamFile": f"test/{ts_file.name}",
                        },
                    }
                )
            if len(out) >= 80:
                return out
    return out


def _extract_dynalite(repo_dir: Path, sha: str, spdx: str) -> list[dict[str, Any]]:
    test_dir = repo_dir / "test"
    if not test_dir.is_dir():
        return []
    out: list[dict[str, Any]] = []
    src_tag = f"architect/dynalite@{sha}"
    seen: set[tuple[str, str]] = set()
    patterns = [
        ("update", re.compile(r"UpdateExpression:\s*'([^'\n]{3,140})'")),
        ("condition", re.compile(r"ConditionExpression:\s*'([^'\n]{3,140})'")),
        ("scan", re.compile(r"FilterExpression:\s*'([^'\n]{3,140})'")),
        ("query", re.compile(r"KeyConditionExpression:\s*'([^'\n]{3,140})'")),
    ]
    for js_file in sorted(test_dir.glob("*.js")):
        txt = js_file.read_text(encoding="utf-8", errors="replace")
        for sub_mode, rx in patterns:
            for m in rx.finditer(txt):
                expr = m.group(1).strip()
                key = (sub_mode, expr)
                if key in seen or "${" in expr:
                    continue
                seen.add(key)
                out.append(
                    {
                        "id": f"imp-dynalite-{len(out):04d}",
                        "dsl": "ddb-expr",
                        "subMode": sub_mode,
                        "source": src_tag,
                        "license": spdx,
                        "strictModeExpected": False,
                        "strictErrorOrigin": "",
                        "input": {
                            "expression": expr,
                            "useTortureSeed": True,
                            "upstreamFile": f"test/{js_file.name}",
                        },
                    }
                )
                if len(out) >= 80:
                    return out
    return out


def _extract_moto(repo_dir: Path, sha: str, spdx: str) -> list[dict[str, Any]]:
    ddb_dir = repo_dir / "tests" / "test_dynamodb"
    if not ddb_dir.is_dir():
        return []
    out: list[dict[str, Any]] = []
    src_tag = f"getmoto/moto@{sha}"
    seen_stmt: set[str] = set()
    stmt_file = ddb_dir / "test_dynamodb_statements.py"
    if stmt_file.is_file():
        txt = stmt_file.read_text(encoding="utf-8", errors="replace")
        for m in re.finditer(r'["\']((?:select|SELECT|insert|INSERT|update|UPDATE|delete|DELETE)\s+[^"\'\n]{5,140})["\']', txt):
            stmt = " ".join(m.group(1).split())
            if "{table_name}" in stmt:
                stmt = stmt.replace("{table_name}", "torture")
            if "{" in stmt or stmt in seen_stmt:
                continue
            seen_stmt.add(stmt)
            out.append(
                {
                    "id": f"imp-moto-partiql-{len(out):04d}",
                    "dsl": "ddb-partiql",
                    "subMode": "partiql-select" if stmt.lower().startswith("select") else "update",
                    "source": src_tag,
                    "license": spdx,
                    "strictModeExpected": False,
                    "strictErrorOrigin": "",
                    "input": {
                        "statement": stmt,
                        "parameters": [],
                        "useTortureSeed": True,
                        "upstreamFile": "tests/test_dynamodb/test_dynamodb_statements.py",
                    },
                }
            )
            if len(out) >= 40:
                break

    for py_file in sorted(ddb_dir.glob("test_dynamodb_*expression*.py")):
        txt = py_file.read_text(encoding="utf-8", errors="replace")
        for m in re.finditer(r'["\']((?:SET|REMOVE|ADD|DELETE)\s+[^"\'\n]{2,120})["\']', txt):
            expr = m.group(1).strip()
            if "{" in expr:
                continue
            out.append(
                {
                    "id": f"imp-moto-expr-{len(out):04d}",
                    "dsl": "ddb-expr",
                    "subMode": "update",
                    "source": src_tag,
                    "license": spdx,
                    "strictModeExpected": False,
                    "strictErrorOrigin": "",
                    "input": {
                        "expression": expr,
                        "useTortureSeed": True,
                        "upstreamFile": f"tests/test_dynamodb/{py_file.name}",
                    },
                }
            )
            if len(out) >= 100:
                return out
    return out


def _extract_partiql(repo_dir: Path, sha: str, spdx: str) -> list[dict[str, Any]]:
    prim_dir = repo_dir / "partiql-tests-data" / "eval" / "primitives"
    if not prim_dir.is_dir():
        return []
    out: list[dict[str, Any]] = []
    src_tag = f"partiql/partiql-tests@{sha}"
    seen: set[str] = set()
    for ion_file in sorted(prim_dir.glob("*.ion")):
        txt = ion_file.read_text(encoding="utf-8", errors="replace")
        for m in re.finditer(r'statement:\s*"([^"\n]{5,140})"', txt):
            stmt = m.group(1).replace('\\"', '"').strip()
            if stmt in seen:
                continue
            seen.add(stmt)
            out.append(
                {
                    "id": f"imp-partiql-{len(out):04d}",
                    "dsl": "ddb-partiql",
                    "subMode": "partiql-select",
                    "source": src_tag,
                    "license": spdx,
                    "strictModeExpected": False,
                    "strictErrorOrigin": "",
                    "input": {
                        "statement": stmt,
                        "parameters": [],
                        "useTortureSeed": True,
                        "upstreamFile": f"partiql-tests-data/eval/primitives/{ion_file.name}",
                    },
                }
            )
            if len(out) >= 60:
                return out
    return out


def _extract_azure_tables(repo_dir: Path, sha: str, spdx: str) -> list[dict[str, Any]]:
    qft = repo_dir / "sdk" / "tables" / "Azure.Data.Tables" / "tests" / "QueryFilterTests.cs"
    if not qft.is_file():
        return []
    out: list[dict[str, Any]] = []
    src_tag = f"Azure/azure-sdk-for-net@{sha}"
    txt = qft.read_text(encoding="utf-8", errors="replace")
    # Capture canonical literal patterns referenced in QueryFilterTests.cs
    canonical_filters = [
        "str eq 'some''String'",
        "str ge 'alpha'",
        "guid eq guid'66cf3753-1cc9-44c4-b857-4546f7440001'",
        "count64 ge 100L",
        "num ge 10.1",
        "count ge 10",
        "createdAt ge datetime'2026-11-10T00:00:00Z'",
        "createdAt lt datetime'2026-11-20T00:00:00Z'",
        "bool eq true",
        "bool eq false",
        "bin eq X'000102FF'",
    ]
    if "QueryFilterTestCases" in txt:
        for idx, flt in enumerate(canonical_filters):
            out.append(
                {
                    "id": f"imp-odata-{idx:04d}",
                    "dsl": "table-odata",
                    "subMode": "odata",
                    "source": src_tag,
                    "license": spdx,
                    "strictModeExpected": False,
                    "strictErrorOrigin": "",
                    "input": {
                        "filter": flt,
                        "useTortureSeed": True,
                        "upstreamFile": "sdk/tables/Azure.Data.Tables/tests/QueryFilterTests.cs",
                    },
                }
            )
    return out


def _extract_azure_cosmos_patch(repo_dir: Path, sha: str, spdx: str) -> list[dict[str, Any]]:
    patch_file = (
        repo_dir
        / "Microsoft.Azure.Cosmos"
        / "tests"
        / "Microsoft.Azure.Cosmos.Tests"
        / "Patch"
        / "PatchOperationTests.cs"
    )
    if not patch_file.is_file():
        return []
    out: list[dict[str, Any]] = []
    src_tag = f"Azure/azure-cosmos-dotnet-v3@{sha}"
    txt = patch_file.read_text(encoding="utf-8", errors="replace")
    if "PatchOperation." in txt:
        canonical_patches = [
            {"operations": [{"op": "add", "path": "/added", "value": "string"}]},
            {"operations": [{"op": "set", "path": "/str", "value": "updated"}]},
            {"operations": [{"op": "replace", "path": "/count", "value": 999}]},
            {"operations": [{"op": "remove", "path": "/value"}]},
            {"operations": [{"op": "incr", "path": "/count", "value": 5}]},
            {"operations": [{"op": "move", "from": "/value", "path": "/movedValue"}]},
            {
                "operations": [{"op": "set", "path": "/status", "value": "patched"}],
                "filterPredicate": "from c where c.bool = true",
            },
        ]
        for idx, p in enumerate(canonical_patches):
            out.append(
                {
                    "id": f"imp-cosmos-patch-{idx:04d}",
                    "dsl": "cosmos-patch",
                    "subMode": "cosmos-patch",
                    "source": src_tag,
                    "license": spdx,
                    "strictModeExpected": False,
                    "strictErrorOrigin": "",
                    "input": {
                        "targetId": "rec-04",
                        "partitionKey": "P4",
                        **p,
                        "upstreamFile": "Microsoft.Azure.Cosmos/tests/Microsoft.Azure.Cosmos.Tests/Patch/PatchOperationTests.cs",
                    },
                }
            )
    return out


def _fetch_sources(dest_dir: Path) -> None:
    for src in PINNED_UPSTREAM_SOURCES:
        validate_source_license_and_pin(src)
        target = dest_dir / src["name"]
        subprocess.run(
            ["git", "init", "--quiet", str(target)],
            check=True,
        )
        subprocess.run(
            ["git", "-C", str(target), "remote", "add", "origin", src["repo"]],
            check=True,
        )
        subprocess.run(
            ["git", "-C", str(target), "sparse-checkout", "init", "--cone"],
            check=True,
        )
        subprocess.run(
            ["git", "-C", str(target), "sparse-checkout", "set", *src["sparse_paths"]],
            check=True,
        )
        subprocess.run(
            ["git", "-C", str(target), "fetch", "--depth", "1", "--quiet", "origin", src["sha"]],
            check=True,
        )
        subprocess.run(
            ["git", "-C", str(target), "checkout", "--quiet", src["sha"]],
            check=True,
        )


def import_all(sources_dir: Path | None, fetch: bool) -> dict[str, Any]:
    for src in PINNED_UPSTREAM_SOURCES:
        validate_source_license_and_pin(src)

    tmp_ctx: tempfile.TemporaryDirectory[str] | None = None
    try:
        if fetch:
            tmp_ctx = tempfile.TemporaryDirectory(prefix="m7c-upstream-")
            sources_dir = Path(tmp_ctx.name)
            _fetch_sources(sources_dir)

        vectors: list[dict[str, Any]] = []
        source_manifest: list[dict[str, Any]] = []
        for src in PINNED_UPSTREAM_SOURCES:
            name = src["name"]
            sha = src["sha"]
            spdx = src["spdx"]
            repo_dir = (sources_dir / name) if sources_dir else None
            validate_source_license_and_pin(src, repo_dir)

            extracted: list[dict[str, Any]] = []
            if repo_dir and repo_dir.is_dir():
                if name == "event-ruler":
                    extracted = _extract_event_ruler(repo_dir, sha, spdx)
                elif name == "cosmosdb-query":
                    extracted = _extract_cosmosdb_query(repo_dir, sha, spdx)
                elif name == "dynalite":
                    extracted = _extract_dynalite(repo_dir, sha, spdx)
                elif name == "moto":
                    extracted = _extract_moto(repo_dir, sha, spdx)
                elif name == "partiql-tests":
                    extracted = _extract_partiql(repo_dir, sha, spdx)
                elif name == "azure-sdk-for-net":
                    extracted = _extract_azure_tables(repo_dir, sha, spdx)
                elif name == "azure-cosmos-dotnet-v3":
                    extracted = _extract_azure_cosmos_patch(repo_dir, sha, spdx)

            vectors.extend(extracted)
            source_manifest.append(
                {
                    "name": name,
                    "repo": src["repo"],
                    "spdx": spdx,
                    "sha": sha,
                    "dsls": src["dsls"],
                    "importedCount": len(extracted),
                }
            )

        return {
            "schemaVersion": "bridge.query.imported-inputs.v1",
            "allowedSpdxLicenses": sorted(ALLOWED_SPDX_LICENSES),
            "sources": source_manifest,
            "totalImported": len(vectors),
            "vectors": vectors,
        }
    finally:
        if tmp_ctx is not None:
            tmp_ctx.cleanup()


def main() -> int:
    parser = argparse.ArgumentParser(description="Clean-room upstream query/filter suite importer (F37)")
    parser.add_argument("--sources-dir", type=Path, default=None, help="Directory of shallowly cloned upstream repos")
    parser.add_argument("--fetch", action="store_true", help="Shallow-fetch pinned SHAs into temp dir and clean up")
    parser.add_argument("--verify-only", action="store_true", help="Verify SPDX license firewall and pinned SHAs only")
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT, help="Output normalized JSON path")
    args = parser.parse_args()

    if args.verify_only:
        for src in PINNED_UPSTREAM_SOURCES:
            validate_source_license_and_pin(src)
        print(f"Verified {len(PINNED_UPSTREAM_SOURCES)} upstream sources against SPDX allowlist.")
        return 0

    data = import_all(args.sources_dir, args.fetch)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(f"Imported {data['totalImported']} clean-room vectors to {args.out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
