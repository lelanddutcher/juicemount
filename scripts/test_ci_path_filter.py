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


def gates(**overrides: bool) -> dict[str, bool]:
    res = {k: False for k in pf.GATE_KEYS}
    res.update(overrides)
    return res


ALL_TRUE = {k: True for k in pf.GATE_KEYS}
ALL_FALSE = {k: False for k in pf.GATE_KEYS}
ALL_CODE_NO_SETUP = gates(
    run_go_vet=True,
    run_linux=True,
    run_mac_app=True,
    run_nfs_and_race=True,
    run_mac_nfs=True,
    run_linux_tagged=True,
    run_setup_e2e=False,
)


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
                self.assertEqual(pf.classify_paths(files, "pull_request"), ALL_FALSE)

    def test_swift_and_logos_only_runs_only_mac_app(self):
        for files in (
            ["app/JuiceMount/Sources/JuiceMount/UI/MenuPopoverView.swift", "CHANGELOG.md"],
            ["logos/icon.svg"],
            ["app/JuiceMount/Tests/SearchNavigationProbe.swift", "logos/mark.png"],
        ):
            with self.subTest(files=files):
                self.assertEqual(
                    pf.classify_paths(files, "pull_request"),
                    gates(run_mac_app=True),
                )

    def test_server_non_go_and_respproxy_entrypoint(self):
        for path in (
            "server/scripts/juicemount-setup.sh",
            "server/docker-compose.yml",
            "server/juicefarm/REDEPLOY_BINARY_ONLY.md",
            "server/COMPOSE-ROLLOUT.md",
        ):
            with self.subTest(path=path):
                self.assertEqual(
                    pf.classify_paths([path], "pull_request"),
                    gates(run_linux=True, run_setup_e2e=True),
                )

        # server/respproxy/entrypoint.sh is used by linux-tagged enrollment/proxy tests too.
        self.assertEqual(
            pf.classify_paths(["server/respproxy/entrypoint.sh"], "pull_request"),
            gates(run_linux=True, run_linux_tagged=True, run_setup_e2e=True),
        )
        # Go test under server/respproxy/ also enables go vet and nfs_and_race.
        self.assertEqual(
            pf.classify_paths(["server/respproxy/entrypoint_test.go"], "pull_request"),
            gates(
                run_go_vet=True,
                run_linux=True,
                run_nfs_and_race=True,
                run_linux_tagged=True,
                run_setup_e2e=True,
            ),
        )

    def test_manager_static_vs_server_go_packages(self):
        # Pure Manager web UI static assets run only linux (plus hygiene node --check).
        self.assertEqual(
            pf.classify_paths(
                ["internal/manager/static/app.js", "internal/manager/static/style.css"],
                "pull_request",
            ),
            gates(run_linux=True),
        )

        # Server-only Go packages/binaries skip mac-app and mac-nfs (not imported by nfs/bridge).
        for path in (
            "internal/manager/api.go",
            "internal/farmqueue/queue.go",
            "cmd/juicemount-manager/main.go",
            "cmd/jmfarm/main.go",
        ):
            with self.subTest(path=path):
                self.assertEqual(
                    pf.classify_paths([path], "pull_request"),
                    gates(
                        run_go_vet=True,
                        run_linux=True,
                        run_nfs_and_race=True,
                        run_linux_tagged=True,
                    ),
                )

        # cmd/jm-respproxy skips mac jobs but runs setup-e2e and linux suites.
        self.assertEqual(
            pf.classify_paths(["cmd/jm-respproxy/main.go"], "pull_request"),
            gates(
                run_go_vet=True,
                run_linux=True,
                run_nfs_and_race=True,
                run_linux_tagged=True,
                run_setup_e2e=True,
            ),
        )

    def test_respproxy_package_stays_fail_open_for_mac_due_to_nfs_import(self):
        # nfs/link.go imports internal/respproxy, and bridge imports nfs -> must run mac-app & mac-nfs!
        self.assertEqual(
            pf.classify_paths(["internal/respproxy/guard.go"], "pull_request"),
            gates(
                run_go_vet=True,
                run_linux=True,
                run_mac_app=True,
                run_nfs_and_race=True,
                run_mac_nfs=True,
                run_linux_tagged=True,
                run_setup_e2e=True,
            ),
        )

    def test_client_nfs_and_shared_packages_run_all_code_jobs(self):
        for path in (
            "nfs/handler.go",
            "metadata/store.go",
            "cache/cache.go",
            "bridge/cbridge.go",
            "health/health.go",
            "internal/nfs/server.go",
            "internal/enginehost/host.go",
            "internal/cache/pin/pin.go",
            "internal/liveness/liveness.go",
            "internal/metrics/metrics.go",
            "internal/jmlog/log.go",
            "internal/unmountd/server.go",
            "cmd/jm5/main.go",
            "third_party/juicefs/README.juicemount.md",
            "go.mod",
            "go.sum",
            "build-lib.sh",
            "contract/spec/control-plane.md",
            "unknown-top-level-file.txt",
        ):
            with self.subTest(path=path):
                self.assertEqual(pf.classify_paths([path], "pull_request"), ALL_CODE_NO_SETUP)

    def test_scripts_routing(self):
        for path in ("scripts/go-test-shard.sh", "scripts/shard_tests.py", "scripts/nfs-test-weights.json"):
            with self.subTest(path=path):
                self.assertEqual(
                    pf.classify_paths([path], "pull_request"),
                    gates(run_linux=True, run_nfs_and_race=True, run_mac_nfs=True),
                )

        self.assertEqual(
            pf.classify_paths(["scripts/build-app.sh"], "pull_request"),
            gates(run_linux=True, run_mac_app=True),
        )
        self.assertEqual(
            pf.classify_paths(["scripts/test-navigation-latency.sh"], "pull_request"),
            gates(run_linux=True, run_linux_tagged=True),
        )
        self.assertEqual(
            pf.classify_paths(["scripts/tagged-tests.py"], "pull_request"),
            gates(run_linux=True, run_mac_app=True, run_linux_tagged=True),
        )
        self.assertEqual(
            pf.classify_paths(["scripts/ci-test-budget.py"], "pull_request"),
            gates(run_linux=True),
        )
        for path in ("scripts/uninstall.sh", "scripts/test_uninstall.py"):
            with self.subTest(path=path):
                self.assertEqual(
                    pf.classify_paths([path], "pull_request"),
                    gates(run_linux=True, run_mac_app=True, run_uninstall_tests=True),
                )

    def test_workflow_and_filter_changes_run_everything(self):
        for path in (".github/workflows/ci.yml", "scripts/ci-path-filter.py"):
            with self.subTest(path=path):
                self.assertEqual(pf.classify_paths([path], "pull_request"), ALL_TRUE)

    def test_mixed_path_pr_takes_union_of_required_jobs(self):
        # Swift UI + server script -> mac-app + linux + setup-e2e (still skips nfs/race/mac-nfs/tagged/vet).
        self.assertEqual(
            pf.classify_paths(
                [
                    "app/JuiceMount/Sources/JuiceMount/UI/MenuPopoverView.swift",
                    "server/scripts/juicemount-setup.sh",
                    "README.md",
                ],
                "pull_request",
            ),
            gates(run_linux=True, run_mac_app=True, run_setup_e2e=True),
        )

        # Manager Go + shard weights -> union includes mac-nfs (from shard weights) + go_vet + tagged.
        self.assertEqual(
            pf.classify_paths(
                ["internal/manager/api.go", "scripts/nfs-test-weights.json"],
                "pull_request",
            ),
            gates(
                run_go_vet=True,
                run_linux=True,
                run_nfs_and_race=True,
                run_mac_nfs=True,
                run_linux_tagged=True,
            ),
        )

    def test_non_pr_events_always_run_everything(self):
        for event in ("push", "schedule", "workflow_dispatch", ""):
            with self.subTest(event=event):
                self.assertEqual(pf.classify_paths(["README.md"], event), ALL_TRUE)

    def test_missing_or_empty_diff_fails_open(self):
        for files in (None, [], [""]):
            with self.subTest(files=files):
                self.assertEqual(pf.classify_paths(files, "pull_request"), ALL_TRUE)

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

            git(root, "checkout", "-q", "-b", "rename-to-docs")
            git(root, "mv", "nfs/handler.go", "docs/moved.md")
            git(root, "commit", "-q", "-m", "Move Go file to docs")
            head_docs = git(root, "rev-parse", "HEAD")

            changed = pf.changed_files_for_pr(root, base, head_docs)
            self.assertEqual(sorted(changed or []), ["docs/moved.md", "nfs/handler.go"])
            self.assertEqual(pf.classify_paths(changed, "pull_request"), ALL_CODE_NO_SETUP)

            git(root, "checkout", "-q", base)
            git(root, "checkout", "-q", "-b", "rename-to-swift")
            git(root, "mv", "nfs/other.go", "app/JuiceMount/handler.swift")
            git(root, "commit", "-q", "-m", "Move Go file to Swift dir")
            head_swift = git(root, "rev-parse", "HEAD")
            changed_swift = pf.changed_files_for_pr(root, base, head_swift)
            self.assertEqual(sorted(changed_swift or []), ["app/JuiceMount/handler.swift", "nfs/other.go"])
            self.assertEqual(pf.classify_paths(changed_swift, "pull_request"), ALL_CODE_NO_SETUP)

    def test_unicode_and_spaced_doc_filenames_and_three_dot_diff(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            init_repo(root)
            (root / "docs").mkdir()
            (root / "nfs").mkdir()
            (root / "docs/base.md").write_text("base\n")
            (root / "nfs/server.go").write_text("package nfs\n")
            git(root, "add", ".")
            git(root, "commit", "-q", "-m", "Initial")

            git(root, "checkout", "-q", "-b", "docs-pr")
            (root / "docs/caf\u00e9.md").write_text("unicode\n")
            (root / "docs/my guide.md").write_text("spaces\n")
            git(root, "add", ".")
            git(root, "commit", "-q", "-m", "Add unicode and spaced docs")
            pr_head = git(root, "rev-parse", "HEAD")

            git(root, "checkout", "-q", "-")
            (root / "nfs/server.go").write_text("package nfs\n// main change\n")
            git(root, "add", "nfs/server.go")
            git(root, "commit", "-q", "-m", "Main Go change")
            main_head = git(root, "rev-parse", "HEAD")

            changed = pf.changed_files_for_pr(root, main_head, pr_head)
            self.assertEqual(sorted(changed or []), ["docs/caf\u00e9.md", "docs/my guide.md"])
            self.assertEqual(pf.classify_paths(changed, "pull_request"), ALL_FALSE)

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
                [f"{k}=false" for k in pf.GATE_KEYS],
            )


if __name__ == "__main__":
    unittest.main()
