#!/usr/bin/env python3
"""Unit tests for scripts/fork_pr_lint.py."""

from __future__ import annotations

import io
import json
from pathlib import Path
import subprocess
import sys
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import fork_pr_lint  # noqa: E402


class TestForkPrLint(unittest.TestCase):
    def test_parse_added_lines_handles_additions_deletions_and_multiple_files(self) -> None:
        diff = "\n".join(
            [
                "diff --git a/bridges/foo.go b/bridges/foo.go",
                "--- a/bridges/foo.go",
                "+++ b/bridges/foo.go",
                "@@ -10,0 +11 @@ func main() {",
                "+x := 1",
                "@@ -20,2 +21,3 @@",
                "-a",
                "-b",
                "+c",
                "+d",
                "+e",
                "@@ -30,1 +32,0 @@",
                "-removed",
                "diff --git a/terraform/modules/a/main.tf b/terraform/modules/a/main.tf",
                "--- a/terraform/modules/a/main.tf",
                "+++ b/terraform/modules/a/main.tf",
                "@@ -5,0 +6,2 @@",
                "+foo = 1",
                "+bar = 2",
                "diff --git a/deleted.go b/deleted.go",
                "--- a/deleted.go",
                "+++ /dev/null",
                "@@ -1,2 +0,0 @@",
                "-gone",
            ]
        )
        added = fork_pr_lint.parse_added_lines(diff)
        self.assertEqual(added["bridges/foo.go"], {11, 21, 22, 23})
        self.assertEqual(added["terraform/modules/a/main.tf"], {6, 7})
        self.assertNotIn("deleted.go", added)

    def test_parse_golangci_json_normalizes_workdir_path(self) -> None:
        payload = json.dumps(
            {
                "Issues": [
                    {
                        "FromLinter": "errcheck",
                        "Text": "Error return value of `fmt.Fprintf` is not checked",
                        "Pos": {"Filename": "internal/foo/bar.go", "Line": 42},
                    }
                ]
            }
        )
        findings = fork_pr_lint.parse_golangci_json(payload, "bridges")
        self.assertEqual(len(findings), 1)
        f = findings[0]
        self.assertEqual(f.tool, "golangci-lint")
        self.assertEqual(f.rule, "errcheck")
        self.assertEqual(f.file_path, "bridges/internal/foo/bar.go")
        self.assertEqual(f.line, 42)
        self.assertIn("fmt.Fprintf", f.message)

    def test_parse_tflint_json_strips_leading_dot_slash(self) -> None:
        payload = json.dumps(
            {
                "issues": [
                    {
                        "rule": {"name": "terraform_unused_declarations"},
                        "message": 'variable "unused" is declared but not used',
                        "range": {
                            "filename": "./terraform/modules/x/main.tf",
                            "start": {"line": 12},
                        },
                    }
                ]
            }
        )
        findings = fork_pr_lint.parse_tflint_json(payload)
        self.assertEqual(len(findings), 1)
        f = findings[0]
        self.assertEqual(f.tool, "tflint")
        self.assertEqual(f.rule, "terraform_unused_declarations")
        self.assertEqual(f.file_path, "terraform/modules/x/main.tf")
        self.assertEqual(f.line, 12)

    def test_filter_findings_to_added_lines(self) -> None:
        findings = [
            fork_pr_lint.Finding("golangci-lint", "errcheck", "bridges/a.go", 10, "hit"),
            fork_pr_lint.Finding("golangci-lint", "errcheck", "bridges/a.go", 11, "miss line"),
            fork_pr_lint.Finding("golangci-lint", "errcheck", "bridges/b.go", 10, "miss file"),
        ]
        filtered = fork_pr_lint.filter_findings_to_added_lines(
            findings, {"bridges/a.go": {10}}
        )
        self.assertEqual([f.message for f in filtered], ["hit"])

    def test_format_gha_annotation_escapes_special_chars(self) -> None:
        finding = fork_pr_lint.Finding(
            tool="tflint",
            rule="rule:a,b",
            file_path="dir/file:1,2.tf",
            line=7,
            message="50% bad\nline2",
        )
        formatted = fork_pr_lint.format_gha_annotation(finding, level="warning")
        self.assertEqual(
            formatted,
            "::warning file=dir/file%3A1%2C2.tf,line=7,title=tflint (rule%3Aa%2Cb)::50%25 bad%0Aline2",
        )

    def test_run_tflint_emits_only_added_line_and_handles_exit_codes(self) -> None:
        tflint_out = json.dumps(
            {
                "issues": [
                    {
                        "rule": {"name": "r1"},
                        "message": "on added line",
                        "range": {"filename": "terraform/modules/a/main.tf", "start": {"line": 10}},
                    },
                    {
                        "rule": {"name": "r2"},
                        "message": "pre-existing",
                        "range": {"filename": "terraform/modules/a/main.tf", "start": {"line": 99}},
                    },
                ]
            }
        )
        proc_issues = subprocess.CompletedProcess([], 2, tflint_out, "")
        buf = io.StringIO()
        with (
            mock.patch.object(
                fork_pr_lint,
                "get_added_lines",
                return_value={"terraform/modules/a/main.tf": {10}},
            ),
            mock.patch.object(fork_pr_lint.subprocess, "run", return_value=proc_issues),
            mock.patch("sys.stdout", buf),
        ):
            rc = fork_pr_lint.run_tflint("deadbeef", Path("/repo"))
        self.assertEqual(rc, 0)
        out = buf.getvalue()
        self.assertIn("on added line", out)
        self.assertNotIn("pre-existing", out)

        proc_err = subprocess.CompletedProcess([], 1, "", "boom")
        err_buf = io.StringIO()
        with (
            mock.patch.object(fork_pr_lint, "get_added_lines", return_value={}),
            mock.patch.object(fork_pr_lint.subprocess, "run", return_value=proc_err),
            mock.patch("sys.stderr", err_buf),
        ):
            rc_err = fork_pr_lint.run_tflint("deadbeef", Path("/repo"))
        self.assertEqual(rc_err, 1)
        self.assertIn("boom", err_buf.getvalue())

    def test_run_golangci_skips_untouched_modules_and_filters_findings(self) -> None:
        golangci_out = json.dumps(
            {
                "Issues": [
                    {
                        "FromLinter": "errcheck",
                        "Text": "new issue",
                        "Pos": {"Filename": "internal/svc/a.go", "Line": 15},
                    },
                    {
                        "FromLinter": "errcheck",
                        "Text": "old issue",
                        "Pos": {"Filename": "internal/svc/a.go", "Line": 99},
                    },
                ]
            }
        )
        called_cwds: list[Path] = []

        def fake_run(_cmd: list[str], *, cwd: Path, **_kwargs: object) -> subprocess.CompletedProcess[str]:
            called_cwds.append(cwd)
            return subprocess.CompletedProcess([], 0, golangci_out, "")

        buf = io.StringIO()
        with (
            mock.patch.object(
                fork_pr_lint,
                "get_added_lines",
                return_value={"bridges/internal/svc/a.go": {15}},
            ),
            mock.patch.object(fork_pr_lint.subprocess, "run", side_effect=fake_run),
            mock.patch("sys.stdout", buf),
        ):
            rc = fork_pr_lint.run_golangci("deadbeef", Path("/repo"))

        self.assertEqual(rc, 0)
        self.assertEqual(called_cwds, [Path("/repo/bridges")])
        out = buf.getvalue()
        self.assertIn("new issue", out)
        self.assertNotIn("old issue", out)


if __name__ == "__main__":
    unittest.main()
