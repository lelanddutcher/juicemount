#!/usr/bin/env python3
"""Unit tests for scripts/ci-test-budget.py."""
from __future__ import annotations

import importlib.util
import io
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

SCRIPT = Path(__file__).resolve().parent / "ci-test-budget.py"


def load_budget():
    spec = importlib.util.spec_from_file_location("ci_test_budget", SCRIPT)
    mod = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


tb = load_budget()


def git(cwd: Path, *args: str) -> str:
    return subprocess.run(["git", *args], cwd=cwd, capture_output=True, text=True, check=True).stdout.strip()


def init_repo(root: Path) -> None:
    git(root, "init", "-q")
    git(root, "config", "user.name", "Test User")
    git(root, "config", "user.email", "test@example.com")


def make_lines(n: int, prefix: str = "line") -> str:
    return "".join(f"{prefix}_{i}\n" for i in range(n))


class CITestBudgetTest(unittest.TestCase):
    def test_is_test_file_patterns_and_third_party_exclusion(self):
        for path in (
            "nfs/handler_test.go", "app/JuiceMount/Tests/SyncTests.swift",
            "app/JuiceMount/Tests/MenuTest.swift", "server/scripts/update-server.test.sh",
            "scripts/test_ci_test_budget.py", "scripts/foo_test.py",
        ):
            with self.subTest(expected=True, path=path):
                self.assertTrue(tb.is_test_file(path))
        for path in (
            "nfs/handler.go", "app/JuiceMount/Sources/App.swift",
            "scripts/ci-test-budget.py", "server/scripts/update-server.sh",
            "third_party/juicefs/pkg/vfs/vfs_test.go", "third_party/juicefs/test_foo.py", "README.md",
        ):
            with self.subTest(expected=False, path=path):
                self.assertFalse(tb.is_test_file(path))

    def test_at_and_below_budget_passes(self):
        passed, msg = tb.evaluate_budget([tb.FileStat("nfs/foo_test.go", 400, 0)], max_net_lines=400)
        self.assertTrue(passed)
        self.assertIn("+400 net test lines", msg)

    def test_over_budget_fails_with_offenders_and_guidance(self):
        stats = [tb.FileStat("nfs/big_test.go", 350, 0), tb.FileStat("scripts/test_extra.py", 100, 10)]
        passed, msg = tb.evaluate_budget(stats, max_net_lines=400)
        self.assertFalse(passed)
        for token in ("+440 net test lines", "nfs/big_test.go", "scripts/test_extra.py", "Test-Budget-Override:"):
            self.assertIn(token, msg)

    def test_deletions_offset_additions(self):
        stats = [tb.FileStat("nfs/new_test.go", 520, 0), tb.FileStat("nfs/old_test.go", 0, 150)]
        passed, msg = tb.evaluate_budget(stats, max_net_lines=400)
        self.assertTrue(passed)
        self.assertIn("+370 net test lines", msg)

    def test_override_validation_pr_body_commit_and_stubs(self):
        stats = [tb.FileStat("nfs/big_test.go", 450, 0)]
        passed, msg = tb.evaluate_budget(
            stats, pr_body="Summary\n\ntest-budget-override: Regression matrix for crash recovery\n"
        )
        self.assertTrue(passed)
        self.assertIn("PR body", msg)

        passed, msg = tb.evaluate_budget(
            stats, commit_messages="Add suite\n\nTest-Budget-Override: End-to-end safety fixtures\n"
        )
        self.assertTrue(passed)
        self.assertIn("commit message", msg)

        for bad in (
            "Test-Budget-Override:", "Test-Budget-Override:    \t  ",
            "Test-Budget-Override: n/a", "Test-Budget-Override: a b c d",
            "Test-Budget-Override:\nreason on next line should not count",
        ):
            with self.subTest(bad=bad):
                ok, _ = tb.evaluate_budget(stats, pr_body=bad, commit_messages=bad)
                self.assertFalse(ok)

    def test_non_pr_events_skip_cleanly(self):
        for ev in ("push", "schedule", "workflow_dispatch", ""):
            with self.subTest(event=ev):
                buf = io.StringIO()
                with mock.patch("sys.stdout", buf):
                    rc = tb.main(["--event-name", ev])
                self.assertEqual(rc, 0)
                self.assertIn("skipping", buf.getvalue())

    def test_git_integration_budget_override_and_third_party_ignored(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            init_repo(root)
            (root / "nfs").mkdir()
            (root / "third_party/juicefs").mkdir(parents=True)
            (root / "nfs/existing_test.go").write_text(make_lines(200, "old"), encoding="utf-8")
            git(root, "add", ".")
            git(root, "commit", "-q", "-m", "Base")
            base = git(root, "rev-parse", "HEAD")

            # +500 third_party (ignored) + 450 added - 100 deleted = +350 net (PASS).
            (root / "third_party/juicefs/vendor_test.go").write_text(make_lines(500, "tp"), encoding="utf-8")
            (root / "nfs/new_test.go").write_text(make_lines(450, "new"), encoding="utf-8")
            (root / "nfs/existing_test.go").write_text(make_lines(100, "old"), encoding="utf-8")
            git(root, "add", ".")
            git(root, "commit", "-q", "-m", "Balanced test changes")
            head_ok = git(root, "rev-parse", "HEAD")

            def run_check(head: str, pr_body: str = "") -> tuple[int, str]:
                err_buf = io.StringIO()
                with mock.patch.dict(os.environ, {"PR_BODY": pr_body}, clear=False):
                    with mock.patch("sys.stderr", err_buf):
                        rc = tb.main([
                            "--root", str(root), "--event-name", "pull_request",
                            "--base-sha", base, "--head-sha", head,
                        ])
                return rc, err_buf.getvalue()

            self.assertEqual(run_check(head_ok)[0], 0)

            # +100 more -> +450 net -> FAIL without override, PASS with PR_BODY override.
            (root / "nfs/new_test.go").write_text(make_lines(550, "new"), encoding="utf-8")
            git(root, "add", "nfs/new_test.go")
            git(root, "commit", "-q", "-m", "Exceed budget")
            head_over = git(root, "rev-parse", "HEAD")

            rc, err = run_check(head_over)
            self.assertEqual(rc, 1)
            self.assertIn("nfs/new_test.go", err)
            self.assertEqual(run_check(head_over, "Test-Budget-Override: Comprehensive fault matrix")[0], 0)

            # Pass via commit trailer in range base..head.
            (root / "nfs/other_test.go").write_text("package nfs\n", encoding="utf-8")
            git(root, "add", "nfs/other_test.go")
            git(root, "commit", "-q", "-m", "Add fixture\n\nTest-Budget-Override: Required integration coverage")
            self.assertEqual(run_check(git(root, "rev-parse", "HEAD"))[0], 0)


if __name__ == "__main__":
    unittest.main()
