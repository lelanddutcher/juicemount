#!/usr/bin/env python3
"""Unit tests for scripts/ci-path-filter.py."""
from __future__ import annotations

import importlib.util
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


SCRIPT = Path(__file__).resolve().parent / "ci-path-filter.py"


def load_filter():
    spec = importlib.util.spec_from_file_location("ci_path_filter", SCRIPT)
    mod = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


pf = load_filter()


def git(cwd: Path, *args: str) -> str:
    return subprocess.run(
        ["git", *args],
        cwd=cwd,
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()


def init_repo(root: Path) -> None:
    git(root, "init", "-q")
    git(root, "config", "user.name", "Test User")
    git(root, "config", "user.email", "test@example.com")


class CIPathFilterTest(unittest.TestCase):
    def test_pure_docs_pr_skips_all_heavy_jobs(self):
        for files in (
            ["README.md"],
            ["README.md", "CHANGELOG.md", "docs/dev-setup.md"],
            ["assets/readme/demo.webp", "LICENSE", ".github/PULL_REQUEST_TEMPLATE.md"],
            ["skills/juicemount-setup/SKILL.md", ".githooks/README.md"],
            ["docs/caf\u00e9.md", "docs/my guide.md"],
        ):
            with self.subTest(files=files):
                self.assertEqual(
                    pf.classify_paths(files, "pull_request"),
                    {
                        "run_code": False,
                        "run_go_vet": False,
                        "run_nfs_and_race": False,
                        "run_setup_e2e": False,
                    },
                )

    def test_server_and_code_area_markdown_never_skip_code_tests(self):
        # internal/manager/farm_enrollment_test.go directly asserts on server/juicefarm/REDEPLOY_BINARY_ONLY.md.
        self.assertEqual(
            pf.classify_paths(["server/juicefarm/REDEPLOY_BINARY_ONLY.md"], "pull_request"),
            {
                "run_code": True,
                "run_go_vet": False,
                "run_nfs_and_race": True,
                "run_setup_e2e": True,
            },
        )
        self.assertEqual(
            pf.classify_paths(["server/COMPOSE-ROLLOUT.md"], "pull_request"),
            {
                "run_code": True,
                "run_go_vet": False,
                "run_nfs_and_race": True,
                "run_setup_e2e": True,
            },
        )
        for path in (
            "third_party/juicefs/README.juicemount.md",
            "contract/spec/control-plane.md",
            "internal/continuity/README.md",
            "test/TESTING.md",
        ):
            with self.subTest(path=path):
                self.assertEqual(
                    pf.classify_paths([path], "pull_request"),
                    {
                        "run_code": True,
                        "run_go_vet": True,
                        "run_nfs_and_race": True,
                        "run_setup_e2e": False,
                    },
                )

    def test_go_change_runs_go_and_nfs_but_skips_setup_e2e(self):
        self.assertEqual(
            pf.classify_paths(["nfs/handler.go", "README.md"], "pull_request"),
            {
                "run_code": True,
                "run_go_vet": True,
                "run_nfs_and_race": True,
                "run_setup_e2e": False,
            },
        )

    def test_swift_ui_only_pr_runs_linux_and_mac_app_but_skips_nfs_and_race(self):
        self.assertEqual(
            pf.classify_paths(
                ["app/JuiceMount/Sources/JuiceMount/UI/MenuPopoverView.swift", "CHANGELOG.md"],
                "pull_request",
            ),
            {
                "run_code": True,
                "run_go_vet": False,
                "run_nfs_and_race": False,
                "run_setup_e2e": False,
            },
        )

    def test_server_change_runs_setup_e2e(self):
        self.assertEqual(
            pf.classify_paths(["server/scripts/juicemount-setup.sh"], "pull_request"),
            {
                "run_code": True,
                "run_go_vet": False,
                "run_nfs_and_race": True,
                "run_setup_e2e": True,
            },
        )

    def test_ci_workflow_change_runs_everything(self):
        self.assertEqual(
            pf.classify_paths([".github/workflows/ci.yml"], "pull_request"),
            {
                "run_code": True,
                "run_go_vet": True,
                "run_nfs_and_race": True,
                "run_setup_e2e": True,
            },
        )

    def test_push_and_dispatch_always_run_everything(self):
        for event in ("push", "workflow_dispatch", ""):
            with self.subTest(event=event):
                self.assertEqual(
                    pf.classify_paths(["README.md"], event),
                    {
                        "run_code": True,
                        "run_go_vet": True,
                        "run_nfs_and_race": True,
                        "run_setup_e2e": True,
                    },
                )

    def test_missing_or_empty_diff_fails_open(self):
        for files in (None, [], [""]):
            self.assertEqual(
                pf.classify_paths(files, "pull_request"),
                {
                    "run_code": True,
                    "run_go_vet": True,
                    "run_nfs_and_race": True,
                    "run_setup_e2e": True,
                },
            )

    def test_rename_out_of_code_into_docs_or_swift_cannot_bypass(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            init_repo(root)
            (root / "nfs").mkdir()
            (root / "docs").mkdir()
            (root / "app/JuiceMount").mkdir(parents=True)
            (root / "nfs/handler.go").write_text("package nfs\nfunc Handle() {}\n")
            (root / "nfs/other.go").write_text("package nfs\nfunc Other() {}\n")
            git(root, "add", ".")
            git(root, "commit", "-q", "-m", "Base")
            base = git(root, "rev-parse", "HEAD")

            # Moving a Go source file into docs/ must still report nfs/handler.go and run full code CI.
            git(root, "checkout", "-q", "-b", "rename-to-docs")
            git(root, "mv", "nfs/handler.go", "docs/moved.md")
            git(root, "commit", "-q", "-m", "Move Go file to docs")
            head_docs = git(root, "rev-parse", "HEAD")

            changed = pf.changed_files_for_pr(root, base, head_docs)
            self.assertEqual(sorted(changed or []), ["docs/moved.md", "nfs/handler.go"])
            self.assertEqual(
                pf.classify_paths(changed, "pull_request"),
                {
                    "run_code": True,
                    "run_go_vet": True,
                    "run_nfs_and_race": True,
                    "run_setup_e2e": False,
                },
            )

            # Moving a Go file into app/JuiceMount/ must still run go vet and nfs/race suites.
            git(root, "checkout", "-q", base)
            git(root, "checkout", "-q", "-b", "rename-to-swift")
            git(root, "mv", "nfs/other.go", "app/JuiceMount/handler.swift")
            git(root, "commit", "-q", "-m", "Move Go file to Swift dir")
            head_swift = git(root, "rev-parse", "HEAD")
            changed_swift = pf.changed_files_for_pr(root, base, head_swift)
            self.assertEqual(sorted(changed_swift or []), ["app/JuiceMount/handler.swift", "nfs/other.go"])
            self.assertEqual(
                pf.classify_paths(changed_swift, "pull_request"),
                {
                    "run_code": True,
                    "run_go_vet": True,
                    "run_nfs_and_race": True,
                    "run_setup_e2e": False,
                },
            )

    def test_unicode_and_spaced_doc_filenames_stay_docs_only(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            init_repo(root)
            (root / "docs").mkdir()
            (root / "docs/base.md").write_text("base\n")
            git(root, "add", ".")
            git(root, "commit", "-q", "-m", "Base")
            base = git(root, "rev-parse", "HEAD")

            (root / "docs/caf\u00e9.md").write_text("unicode\n")
            (root / "docs/my guide.md").write_text("spaces\n")
            git(root, "add", ".")
            git(root, "commit", "-q", "-m", "Add unicode and spaced docs")
            head = git(root, "rev-parse", "HEAD")

            changed = pf.changed_files_for_pr(root, base, head)
            self.assertEqual(sorted(changed or []), ["docs/caf\u00e9.md", "docs/my guide.md"])
            self.assertEqual(
                pf.classify_paths(changed, "pull_request"),
                {
                    "run_code": False,
                    "run_go_vet": False,
                    "run_nfs_and_race": False,
                    "run_setup_e2e": False,
                },
            )

    def test_three_dot_diff_ignores_unrelated_main_commits(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            init_repo(root)

            (root / "README.md").write_text("v1\n")
            (root / "nfs").mkdir()
            (root / "nfs/server.go").write_text("package nfs\n")
            git(root, "add", ".")
            git(root, "commit", "-q", "-m", "Initial")

            # Create PR branch touching only README.md.
            git(root, "checkout", "-q", "-b", "docs-pr")
            (root / "README.md").write_text("v2\n")
            git(root, "add", "README.md")
            git(root, "commit", "-q", "-m", "Update README")
            pr_head = git(root, "rev-parse", "HEAD")

            # Advance base branch with a Go change after PR branched.
            git(root, "checkout", "-q", "-")
            (root / "nfs/server.go").write_text("package nfs\n// main change\n")
            git(root, "add", "nfs/server.go")
            git(root, "commit", "-q", "-m", "Main Go change")
            main_head = git(root, "rev-parse", "HEAD")

            changed = pf.changed_files_for_pr(root, main_head, pr_head)
            self.assertEqual(changed, ["README.md"])
            self.assertEqual(
                pf.classify_paths(changed, "pull_request"),
                {
                    "run_code": False,
                    "run_go_vet": False,
                    "run_nfs_and_race": False,
                    "run_setup_e2e": False,
                },
            )

            # Verify --github-output writes valid key=value pairs.
            out_file = root / "gh_output.txt"
            rc = pf.main([
                "--root", str(root),
                "--event-name", "pull_request",
                "--base-sha", main_head,
                "--head-sha", pr_head,
                "--github-output", str(out_file),
            ])
            self.assertEqual(rc, 0)
            self.assertEqual(
                out_file.read_text().splitlines(),
                [
                    "run_code=false",
                    "run_go_vet=false",
                    "run_nfs_and_race=false",
                    "run_setup_e2e=false",
                ],
            )


if __name__ == "__main__":
    unittest.main()
