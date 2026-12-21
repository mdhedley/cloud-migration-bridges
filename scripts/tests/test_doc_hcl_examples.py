"""Regression tests validating aws-dynamodb Terraform HCL snippets in docs and portal data."""

from __future__ import annotations

import ast
import re
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
FENCED_HCL_RE = re.compile(r"```hcl\s*\n(.*?)```", re.DOTALL)
MODULE_SRC_RE = re.compile(r'source\s*=\s*"[^"]*//terraform/modules/([a-z0-9-]+)[^"]*"')
VAR_REF_RE = re.compile(r"\bvar\.([a-zA-Z_][a-zA-Z0-9_]*)")
GOOGLE_REF_RE = re.compile(r"\b(google_[a-z0-9_]+)\.([a-zA-Z_][a-zA-Z0-9_]*)\.([a-zA-Z_][a-zA-Z0-9_]*)")


def _extract_module_snippets() -> list[tuple[str, str, str]]:
    snippets: list[tuple[str, str, str]] = []

    agent_doc = (REPO_ROOT / "docs" / "AGENT_ADOPTION.md").read_text(encoding="utf-8")
    for idx, m in enumerate(FENCED_HCL_RE.finditer(agent_doc)):
        block = m.group(1)
        src_m = MODULE_SRC_RE.search(block)
        if src_m:
            snippets.append((f"docs/AGENT_ADOPTION.md#hcl-{idx}", src_m.group(1), block))

    portal_py = (REPO_ROOT / "scripts" / "portal_docs_data.py").read_text(encoding="utf-8")
    tree = ast.parse(portal_py)
    for node in ast.walk(tree):
        if isinstance(node, ast.Constant) and isinstance(node.value, str) and "module \"" in node.value:
            src_m = MODULE_SRC_RE.search(node.value)
            if src_m:
                snippets.append((f"scripts/portal_docs_data.py:L{node.lineno}", src_m.group(1), node.value))

    return snippets


def _build_stub_tf(block: str, slug: str, tmp_path: Path) -> str:
    # Copy the module and _shared into the temp dir so "../_shared" stays inside one package.
    mods_dir = tmp_path / "modules"
    mods_dir.mkdir(exist_ok=True)
    for mod in ("_shared", slug):
        dst = mods_dir / mod
        if not dst.exists():
            shutil.copytree(
                REPO_ROOT / "terraform" / "modules" / mod,
                dst,
                ignore=shutil.ignore_patterns(".terraform", "tests", "*.tfstate*"),
            )
    rewritten = re.sub(
        r'source\s*=\s*"[^"]*//terraform/modules/' + re.escape(slug) + r'[^"]*"',
        f'source = "./modules/{slug}"',
        block,
    )
    parts: list[str] = [
        'provider "google" {\n  project = "test-proj-01"\n  region  = "us-central1"\n}',
        rewritten,
    ]
    vars_used = sorted(set(VAR_REF_RE.findall(rewritten)))
    for v in vars_used:
        parts.append(f'variable "{v}" {{\n  type    = string\n  default = "stub-value"\n}}')
    google_refs: dict[tuple[str, str], set[str]] = {}
    for rtype, rname, attr in GOOGLE_REF_RE.findall(rewritten):
        google_refs.setdefault((rtype, rname), set()).add(attr)
    for (rtype, rname), attrs in sorted(google_refs.items()):
        # Stub minimal resource placeholders so terraform validate checks module inputs.
        slug_id = rname.replace("_", "-")
        if rtype == "google_service_account":
            parts.append(f'resource "google_service_account" "{rname}" {{\n  account_id = "{slug_id}"\n}}')
        elif rtype == "google_compute_network":
            parts.append(f'resource "google_compute_network" "{rname}" {{\n  name = "{slug_id}"\n}}')
        else:
            del attrs
    return "\n\n".join(parts) + "\n"


class TestDocHclExamples(unittest.TestCase):
    def test_dynamodb_examples_use_list_object_tables_schema(self) -> None:
        all_snippets = _extract_module_snippets()
        ddb_snippets = [(loc, slug, blk) for loc, slug, blk in all_snippets if slug == "aws-dynamodb"]
        self.assertGreaterEqual(len(ddb_snippets), 3, f"Expected >= 3 aws-dynamodb HCL examples, found {len(ddb_snippets)}")

        for loc, _slug, blk in ddb_snippets:
            self.assertNotIn("tables = {", blk, f"{loc} still uses broken map syntax for tables")
            self.assertNotIn("partition_key", blk, f"{loc} still uses broken partition_key field")
            self.assertNotIn("sort_key", blk, f"{loc} still uses broken sort_key field")
            self.assertNotIn("gsis =", blk, f"{loc} still uses broken gsis field")

        if shutil.which("terraform") is None:
            self.skipTest("terraform binary is not installed in this environment")

        # Validate each extracted aws-dynamodb snippet against the local module schema.
        for loc, slug, blk in ddb_snippets:
            with self.subTest(location=loc):
                with tempfile.TemporaryDirectory() as tmp:
                    tmp_path = Path(tmp)
                    (tmp_path / "main.tf").write_text(_build_stub_tf(blk, slug, tmp_path), encoding="utf-8")
                    init_res = subprocess.run(
                        ["terraform", f"-chdir={tmp_path}", "init", "-backend=false", "-input=false"],
                        capture_output=True,
                        text=True,
                        check=False,
                    )
                    self.assertEqual(init_res.returncode, 0, f"terraform init failed for {loc}:\n{init_res.stderr}")
                    val_res = subprocess.run(
                        ["terraform", f"-chdir={tmp_path}", "validate"],
                        capture_output=True,
                        text=True,
                        check=False,
                    )
                    self.assertEqual(val_res.returncode, 0, f"terraform validate failed for {loc}:\n{val_res.stdout}\n{val_res.stderr}")


if __name__ == "__main__":
    unittest.main()
