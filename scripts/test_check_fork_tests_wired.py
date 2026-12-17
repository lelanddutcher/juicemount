#!/usr/bin/env python3
"""Unit tests for scripts/check-fork-tests-wired.py."""
from __future__ import annotations

import importlib.util
import json
from pathlib import Path
import sys
import tempfile
import unittest


SCRIPT = Path(__file__).resolve().parent / "check-fork-tests-wired.py"
ROOT = SCRIPT.parents[1]


def load_checker():
    spec = importlib.util.spec_from_file_location("check_fork_tests_wired", SCRIPT)
    mod = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


checker = load_checker()


def write_fixture(
    root: Path,
    local_files: dict[str, str],
    ci_yaml: str,
    patches: dict[str, str] | None = None,
    extra_files: dict[str, str] | None = None,
) -> tuple[Path, Path]:
    sdk = root / "third_party/juicefs"
    sdk.mkdir(parents=True)
    for group in (local_files, patches or {}, extra_files or {}):
        for rel, content in group.items():
            path = sdk / rel
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(content)
    manifest = {
        "local_files": {rel: "0" * 64 for rel in local_files},
        "patches": {rel: "0" * 64 for rel in (patches or {})},
    }
    (sdk / "SOURCE.json").write_text(json.dumps(manifest))
    ci = root / "ci.yml"
    ci.write_text(ci_yaml)
    return sdk, ci


class CheckForkTestsWiredTest(unittest.TestCase):
    def test_repo_ci_wires_all_fork_tests(self):
        tests, uncovered, race_covered = checker.verify_wired(
            ROOT / "third_party/juicefs",
            ROOT / ".github/workflows/ci.yml",
        )
        self.assertGreater(len(tests), 170)
        self.assertEqual(uncovered, [])
        self.assertEqual(race_covered, len(tests))
        names = {t.name for t in tests}
        self.assertIn("TestInodeSliceAllocationSerializesInitialAndFlush", names)
        self.assertTrue(any(t.os == "darwin" for t in tests))
        self.assertTrue(any(t.os == "linux" for t in tests))

    def test_catches_unwired_linux_test(self):
        with tempfile.TemporaryDirectory() as tmp:
            sdk, ci = write_fixture(
                Path(tmp),
                {
                    "pkg/vfs/jm_control_lane_test.go": (
                        "package vfs\nimport \"testing\"\n"
                        "func TestJMControlLaneNamespace(t *testing.T) {}\n"
                    ),
                    "pkg/vfs/jm_pin_test.go": (
                        "package vfs\nimport \"testing\"\n"
                        "func TestJMPinCheck(t *testing.T) {}\n"
                    ),
                },
                """
jobs:
  linux:
    runs-on: ubuntu-latest
    steps:
      - working-directory: third_party/juicefs
        run: go test -count=1 -race -run 'TestJMPin' ./pkg/vfs
""",
            )
            tests, uncovered, _ = checker.verify_wired(sdk, ci)
            self.assertEqual(len(tests), 2)
            self.assertEqual([t.name for t in uncovered], ["TestJMControlLaneNamespace"])

    def test_discovers_tests_added_in_patches(self):
        with tempfile.TemporaryDirectory() as tmp:
            sdk, ci = write_fixture(
                Path(tmp),
                {},
                """
jobs:
  linux:
    runs-on: ubuntu-latest
    steps:
      - working-directory: third_party/juicefs
        run: go test -count=1 -race -run 'TestJMPin' ./pkg/vfs
""",
                patches={
                    "patches/0003-test.patch": (
                        "--- a/pkg/vfs/helpers_test.go\n"
                        "+++ b/pkg/vfs/helpers_test.go\n"
                        "@@ -1,2 +1,5 @@\n"
                        " package vfs\n"
                        "+func TestPatchedForkBehavior(t *testing.T) {}\n"
                    ),
                },
                extra_files={
                    "pkg/vfs/helpers_test.go": (
                        "package vfs\nimport \"testing\"\n"
                        "func TestPatchedForkBehavior(t *testing.T) {}\n"
                    ),
                },
            )
            _, uncovered, _ = checker.verify_wired(sdk, ci)
            self.assertEqual([t.name for t in uncovered], ["TestPatchedForkBehavior"])

            ci.write_text(
                """
jobs:
  linux:
    runs-on: ubuntu-latest
    steps:
      - working-directory: third_party/juicefs
        run: go test -count=1 -race -run 'TestJMPin|TestPatchedForkBehavior' ./pkg/vfs
"""
            )
            _, uncovered, race_covered = checker.verify_wired(sdk, ci)
            self.assertEqual(uncovered, [])
            self.assertEqual(race_covered, 1)

    def test_darwin_tests_require_macos_job(self):
        with tempfile.TemporaryDirectory() as tmp:
            sdk, ci = write_fixture(
                Path(tmp),
                {
                    "pkg/fuse/rename_flags_darwin_test.go": (
                        "package fuse\nimport \"testing\"\n"
                        "func TestDarwinRename(t *testing.T) {}\n"
                    ),
                    "pkg/fuse/special_test.go": (
                        "//go:build darwin && cgo\npackage fuse\nimport \"testing\"\n"
                        "func TestDarwinTagOnly(t *testing.T) {}\n"
                    ),
                },
                """
jobs:
  linux:
    runs-on: ubuntu-latest
    steps:
      - run: (cd third_party/juicefs && go test -count=1 -race ./pkg/fuse)
""",
            )
            _, uncovered, _ = checker.verify_wired(sdk, ci)
            self.assertEqual(
                sorted(t.name for t in uncovered),
                ["TestDarwinRename", "TestDarwinTagOnly"],
            )

            ci.write_text(
                """
jobs:
  mac-app:
    runs-on: macos-26
    steps:
      - working-directory: third_party/juicefs
        run: go test -count=1 -race ./pkg/fuse
"""
            )
            _, uncovered, race_covered = checker.verify_wired(sdk, ci)
            self.assertEqual(uncovered, [])
            self.assertEqual(race_covered, 2)

    def test_compound_build_tags_subshell_leak_pipe_and_cd_dotdot(self):
        with tempfile.TemporaryDirectory() as tmp:
            sdk, ci = write_fixture(
                Path(tmp),
                {
                    "pkg/meta/compound_test.go": (
                        "//go:build linux && !noetcd\npackage meta\nimport \"testing\"\n"
                        "func TestCompoundTagEtcd(t *testing.T) {}\n"
                    ),
                    "pkg/vfs/leaked_test.go": (
                        "package vfs\nimport \"testing\"\n"
                        "func TestAfterSubshell(t *testing.T) {}\n"
                    ),
                    "pkg/sync/piped_test.go": (
                        "package sync\nimport \"testing\"\n"
                        "func TestPipedRun(t *testing.T) {}\n"
                    ),
                    "pkg/slicegraph/dotdot_test.go": (
                        "package slicegraph\nimport \"testing\"\n"
                        "func TestAfterDotDot(t *testing.T) {}\n"
                    ),
                },
                """
jobs:
  linux:
    runs-on: ubuntu-latest
    steps:
      - run: |
          (cd third_party/juicefs && go test -count=1 -race -tags noetcd ./pkg/meta); go test -count=1 -race ./pkg/vfs
          cd third_party/juicefs && go test -count=1 -race ./pkg/sync | tee out.log
          cd .. && go test -count=1 -race ./pkg/slicegraph
""",
            )
            _, uncovered, race_covered = checker.verify_wired(sdk, ci)
            # Only TestPipedRun is genuinely covered:
            # - TestCompoundTagEtcd is excluded by -tags noetcd under `linux && !noetcd`
            # - TestAfterSubshell runs outside third_party/juicefs after `);`
            # - TestAfterDotDot runs in third_party/ after `cd ..`
            self.assertEqual(
                sorted(t.name for t in uncovered),
                ["TestAfterDotDot", "TestAfterSubshell", "TestCompoundTagEtcd"],
            )
            self.assertEqual(race_covered, 1)

            ci.write_text(
                """
jobs:
  linux:
    runs-on: ubuntu-latest
    steps:
      - run: |
          (cd third_party/juicefs && go test -count=1 -race ./pkg/meta | tee meta.log); cd third_party/juicefs && go test -count=1 -race ./pkg/vfs ./pkg/sync
          cd ../juicefs && go test -count=1 -race ./pkg/slicegraph
"""
            )
            _, uncovered, race_covered = checker.verify_wired(sdk, ci)
            self.assertEqual(uncovered, [])
            self.assertEqual(race_covered, 4)

    def test_wildcards_and_skip(self):
        with tempfile.TemporaryDirectory() as tmp:
            sdk, ci = write_fixture(
                Path(tmp),
                {
                    "pkg/jmengine/wire/wire_test.go": (
                        "package wire\nimport \"testing\"\n"
                        "func TestRoundTrips(t *testing.T) {}\n"
                    ),
                },
                """
jobs:
  linux:
    runs-on: ubuntu-latest
    steps:
      - working-directory: third_party/juicefs
        run: go test -count=1 -race -skip TestRoundTrips ./pkg/jmengine/...
""",
            )
            _, uncovered, _ = checker.verify_wired(sdk, ci)
            self.assertEqual([t.name for t in uncovered], ["TestRoundTrips"])


if __name__ == "__main__":
    unittest.main()
