#!/usr/bin/env python3
"""Hermetic Python 3.12 stdlib-only tests for F45e (plan-train-matrix.sh & workflow)."""

from __future__ import annotations

import os
import pathlib
import re
import shutil
import stat
import subprocess
import sys
import tempfile
import unittest

REPO_ROOT = pathlib.Path(__file__).resolve().parents[3]
PLAN_SCRIPT = REPO_ROOT / "conformance" / "scripts" / "plan-train-matrix.sh"
CATALOG_SRC = REPO_ROOT / "conformance" / "cohort" / "cohort-catalog.json"
LAYER3_WF = REPO_ROOT / ".github" / "workflows" / "weekly-layer3-train.yml"
GOLDEN_WF = REPO_ROOT / ".github" / "workflows" / "weekly-golden-vectors.yml"

COHORT_RUNNER_DIR = REPO_ROOT
if str(COHORT_RUNNER_DIR) not in sys.path:
    sys.path.insert(0, str(COHORT_RUNNER_DIR))

from conformance.cohort.runner.cli import parse_cohort_filter  # noqa: E402


def _git(repo: pathlib.Path, *args: str) -> str:
    res = subprocess.run(
        ["git", "-C", str(repo), *args],
        check=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    return res.stdout.strip()


def _commit_file(repo: pathlib.Path, rel_path: str, content: str, msg: str) -> str:
    fpath = repo / rel_path
    fpath.parent.mkdir(parents=True, exist_ok=True)
    fpath.write_text(content, encoding="utf-8")
    _git(repo, "add", rel_path)
    _git(repo, "commit", "-m", msg)
    return _git(repo, "rev-parse", "HEAD")


def _parse_kv_output(raw: str) -> dict[str, str]:
    out: dict[str, str] = {}
    for line in raw.splitlines():
        if "=" in line:
            k, _, v = line.partition("=")
            out[k.strip()] = v.strip()
    return out


class TestPlanTrainMatrix(unittest.TestCase):
    def _init_temp_repo(self, tmp_path: pathlib.Path, with_context_slice: bool = False) -> pathlib.Path:
        repo = tmp_path / "repo"
        repo.mkdir()
        _git(repo, "init", "-b", "main")
        _git(repo, "config", "user.name", "Test User")
        _git(repo, "config", "user.email", "test@example.com")

        # Copy plan script and cohort catalog into temp repo
        dest_script = repo / "conformance" / "scripts" / "plan-train-matrix.sh"
        dest_script.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(PLAN_SCRIPT, dest_script)
        dest_cat = repo / "conformance" / "cohort" / "cohort-catalog.json"
        dest_cat.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(CATALOG_SRC, dest_cat)

        if with_context_slice:
            cs = repo / "scripts" / "context_slice.py"
            cs.parent.mkdir(parents=True, exist_ok=True)
            cs.write_text(
                "import json, sys\n"
                "files = sys.argv[sys.argv.index('--files')+1:sys.argv.index('--format')]\n"
                "if all(f.startswith('docs/') or f.endswith('.md') for f in files):\n"
                "    print(json.dumps({'scope': 'docs-only', 'matchedSlugs': []}))\n"
                "elif any('ddb' in f for f in files):\n"
                "    print(json.dumps({'scope': 'single-bridge', 'matchedSlugs': ['aws-dynamodb']}))\n"
                "else:\n"
                "    print(json.dumps({'scope': 'infra-ci', 'matchedSlugs': []}))\n",
                encoding="utf-8",
            )

        _git(repo, "add", ".")
        _git(repo, "commit", "-m", "initial commit")
        _git(repo, "branch", "staging", "main")
        return repo

    def _run_plan(self, repo: pathlib.Path, env_extra: dict[str, str], args: list[str] | None = None) -> dict[str, str]:
        env = {k: v for k, v in os.environ.items() if k not in (
            "MODE", "TRAIN_MODE", "BASE_REF", "BASE_SHA", "TARGET_REF", "TARGET_SHA",
            "INPUT_COHORT_FILTER", "COHORT_FILTER", "FORCE_RUN", "GITHUB_EVENT_NAME",
            "GITHUB_OUTPUT", "CATALOG_PATH", "CONTEXT_SLICE_SCRIPT",
        )}
        env.update(env_extra)
        res = subprocess.run(
            ["bash", "conformance/scripts/plan-train-matrix.sh", *(args or [])],
            cwd=str(repo),
            env=env,
            check=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        return _parse_kv_output(res.stdout)

    def test_script_syntax_and_executable(self) -> None:
        st_mode = PLAN_SCRIPT.stat().st_mode
        self.assertTrue(bool(st_mode & stat.S_IXUSR), "plan-train-matrix.sh must be executable")
        res = subprocess.run(["bash", "-n", str(PLAN_SCRIPT)], capture_output=True, text=True)
        self.assertEqual(res.returncode, 0, res.stderr)

    def test_promote_identical_sha_skips_at_zero_cost(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = self._init_temp_repo(pathlib.Path(tmp))
            main_sha = _git(repo, "rev-parse", "main")
            out = self._run_plan(
                repo,
                {"MODE": "promote", "BASE_REF": "main", "TARGET_REF": "staging"},
            )
            self.assertEqual(out["should_run"], "false")
            self.assertEqual(out["docs_only_fast_forward"], "false")
            self.assertEqual(out["cohort_ids"], "none")
            self.assertEqual(out["target_sha"], main_sha)

    def test_promote_docs_only_fast_forward(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = self._init_temp_repo(pathlib.Path(tmp))
            _git(repo, "checkout", "staging")
            stg_sha = _commit_file(repo, "docs/guide.md", "# guide\n", "docs update")
            out = self._run_plan(
                repo,
                {"MODE": "promote", "BASE_REF": "main", "TARGET_REF": "staging"},
            )
            self.assertEqual(out["should_run"], "false")
            self.assertEqual(out["docs_only_fast_forward"], "true")
            self.assertEqual(out["cohort_ids"], "none")
            self.assertEqual(out["target_sha"], stg_sha)

            # FORCE_RUN=true overrides docs-only fast-forward
            forced = self._run_plan(
                repo,
                {
                    "MODE": "promote",
                    "BASE_REF": "main",
                    "TARGET_REF": "staging",
                    "FORCE_RUN": "true",
                    "INPUT_COHORT_FILTER": "C-01,C-08",
                },
            )
            self.assertEqual(forced["should_run"], "true")
            self.assertEqual(forced["docs_only_fast_forward"], "false")
            self.assertEqual(forced["cohort_ids"], "C-01,C-08")

    def test_promote_code_and_manifest_deltas_run_train(self) -> None:
        for rel in (
            "bridges/internal/ddb/handler.go",
            "sdks/python/packages/aws-dynamodb/client.py",
            "terraform/modules/aws-dynamodb/main.tf",
            "conformance/e2e/run.py",
            "manifests/aws-dynamodb.manifest.json",
        ):
            with tempfile.TemporaryDirectory() as tmp:
                repo = self._init_temp_repo(pathlib.Path(tmp))
                _git(repo, "checkout", "staging")
                _commit_file(repo, rel, "change\n", f"touch {rel}")
                out = self._run_plan(
                    repo,
                    {"MODE": "promote", "BASE_REF": "main", "TARGET_REF": "staging"},
                )
                self.assertEqual(out["should_run"], "true", rel)
                self.assertEqual(out["docs_only_fast_forward"], "false", rel)
                self.assertEqual(out["cohort_ids"], "all", rel)

    def test_canary_scoped_slugs_shared_triggers_and_github_output(self) -> None:
        for use_mock_slice in (False, True):
            with tempfile.TemporaryDirectory() as tmp:
                tmp_path = pathlib.Path(tmp)
                repo = self._init_temp_repo(tmp_path, with_context_slice=use_mock_slice)
                _git(repo, "checkout", "-b", "pr/ddb", "staging")
                _commit_file(repo, "bridges/internal/ddb/query.go", "package ddb\n", "ddb change")
                gh_out = tmp_path / "github_output.txt"
                self._run_plan(
                    repo,
                    {
                        "GITHUB_EVENT_NAME": "pull_request_target",
                        "BASE_REF": "staging",
                        "TARGET_REF": "HEAD",
                        "GITHUB_OUTPUT": str(gh_out),
                    },
                )
                out = _parse_kv_output(gh_out.read_text(encoding="utf-8"))
                self.assertEqual(out["mode"], "canary")
                self.assertEqual(out["should_run"], "true")
                self.assertEqual(out["docs_only_fast_forward"], "false")
                self.assertEqual(out["cohort_ids"], "C-01,C-02,C-03,C-04,C-05,C-12,C-13,C-14")
                self.assertEqual(
                    parse_cohort_filter(out["cohort_ids"]),
                    ["C-01", "C-02", "C-03", "C-04", "C-05", "C-12", "C-13", "C-14"],
                )

                # GenAI bridge -> C-11 only (fallback mode)
                if not use_mock_slice:
                    _git(repo, "checkout", "-b", "pr/genai", "staging")
                    _commit_file(repo, "bridges/internal/genai/stream.go", "package genai\n", "genai change")
                    out_genai = self._run_plan(
                        repo,
                        {"MODE": "canary", "BASE_REF": "staging", "TARGET_REF": "HEAD"},
                    )
                    self.assertEqual(out_genai["cohort_ids"], "C-11")

                # Shared/global trigger -> all
                for shared_path in (
                    "bridges/pkg/bridgecore/pipeline.go",
                    "bridges/internal/nosqlstore/store.go",
                    "terraform/modules/_shared/iam.tf",
                    "manifests/aws-dynamodb.manifest.json",
                    "sdks/wasm/bridge-kernel.wasm",
                ):
                    _git(repo, "checkout", "-b", f"pr/{abs(hash(shared_path))}", "staging")
                    _commit_file(repo, shared_path, "shared\n", f"touch {shared_path}")
                    out_shared = self._run_plan(
                        repo,
                        {"MODE": "canary", "BASE_REF": "staging", "TARGET_REF": "HEAD"},
                    )
                    self.assertEqual(out_shared["should_run"], "true", shared_path)
                    self.assertEqual(out_shared["cohort_ids"], "all", shared_path)

                # Docs-only canary -> skip
                _git(repo, "checkout", "-b", "pr/docs", "staging")
                _commit_file(repo, "README.md", "docs\n", "docs pr")
                out_docs = self._run_plan(
                    repo,
                    {"MODE": "canary", "BASE_REF": "staging", "TARGET_REF": "HEAD"},
                )
                self.assertEqual(out_docs["should_run"], "false")
                self.assertEqual(out_docs["cohort_ids"], "none")

    def test_canary_non_ascii_runtime_path_and_three_dot_diff(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = self._init_temp_repo(pathlib.Path(tmp))
            _git(repo, "checkout", "-b", "pr/non-ascii", "staging")
            _commit_file(repo, "bridges/internal/ddb/café.go", "package ddb\n", "non-ascii runtime")
            # Advance staging independently with a docs-only file (three-dot diff must ignore it!)
            _git(repo, "checkout", "staging")
            _commit_file(repo, "manifests/unrelated.manifest.json", "{}\n", "staging moved forward")
            _git(repo, "checkout", "pr/non-ascii")
            out = self._run_plan(
                repo,
                {"MODE": "canary", "BASE_REF": "staging", "TARGET_REF": "HEAD"},
            )
            self.assertEqual(out["should_run"], "true")
            self.assertEqual(out["cohort_ids"], "C-01,C-02,C-03,C-04,C-05,C-12,C-13,C-14")

    def test_invalid_mode_exits_nonzero(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = self._init_temp_repo(pathlib.Path(tmp))
            res = subprocess.run(
                ["bash", "conformance/scripts/plan-train-matrix.sh", "--mode", "bogus"],
                cwd=str(repo),
                capture_output=True,
                text=True,
            )
            self.assertEqual(res.returncode, 2)

    def test_workflow_contracts_pure_stdlib(self) -> None:
        l3 = LAYER3_WF.read_text(encoding="utf-8")
        for token in (
            "C-01..C-14",
            "force_run",
            "statuses: write",
            "pull-requests: write",
            "docs_only_fast_forward",
            "docs-only-promote",
            "layer3-live-certified",
            "layer3-canary-verified",
            "environment: gcp-live-train",
            "agy:investigate",
            "train-regression",
            "origin/main..",
            "if: always() && steps.wif_auth.outcome == 'success'",
            "Wave 4 (F46d)",
            "RELEASE_PR_TOKEN",
            "target_ref",
        ):
            self.assertIn(token, l3, f"Missing token {token!r} in weekly-layer3-train.yml")
        self.assertNotIn("pull_request_target", l3)

        gv = GOLDEN_WF.read_text(encoding="utf-8")
        for token in (
            "--aws-smithy-dir",
            "--cosmos-sdk-dir",
            "--amqp-sdk-dir",
            "--openai-spec-file",
            "--cosmos-dotnet-dir",
            "--partiql-dir",
            "--event-ruler-dir",
            "--aws-go-sdk-dir",
            "--azure-dotnet-sdk-dir",
            "--payload-out",
            "upstream-api-drift",
            "sdk-wire-drift",
            "golden-vector-drift",
            "agy:queued",
            "do-not-merge/verify-spec",
            "--base staging",
            "live-golden-probe",
            "--no-cone",
            "chore/seed-upstream-spec-lock",
        ):
            self.assertIn(token, gv, f"Missing token {token!r} in weekly-golden-vectors.yml")
        self.assertIsNone(re.search(r"--base\s+main\b", gv), "weekly-golden-vectors.yml must not target --base main")


if __name__ == "__main__":
    unittest.main()
