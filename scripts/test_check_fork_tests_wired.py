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


def write_fixture(root: Path, local_files: dict[str, str], ci_yaml: str) -> tuple[Path, Path]:
    sdk = root / "third_party/juicefs"
    sdk.mkdir(parents=True)
    for rel, content in local_files.items():
        path = sdk / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)
    manifest = {"local_files": {rel: "0" * 64 for rel in local_files}}
    (sdk / "SOURCE.json").write_text(json.dumps(manifest))
    ci = root / "ci.yml"
    ci.write_text(ci_yaml)
    return sdk, ci


class CheckForkTestsWiredTest(unittest.TestCase):
    def test_repo_ci_wires_all_local_fork_tests(self):
        tests, uncovered, race_covered = checker.verify_wired(
            ROOT / "third_party/juicefs",
            ROOT / ".github/workflows/ci.yml",
        )
        self.assertGreater(len(tests), 150)
        self.assertEqual(uncovered, [])
        self.assertEqual(race_covered, len(tests))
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

    def test_darwin_test_requires_macos_job(self):
        with tempfile.TemporaryDirectory() as tmp:
            sdk, ci = write_fixture(
                Path(tmp),
                {
                    "pkg/fuse/rename_flags_darwin_test.go": (
                        "package fuse\nimport \"testing\"\n"
                        "func TestDarwinRename(t *testing.T) {}\n"
                    ),
                },
                """
jobs:
  linux:
    runs-on: ubuntu-latest
    steps:
      - working-directory: third_party/juicefs
        run: go test -count=1 -race ./pkg/fuse
""",
            )
            _, uncovered, _ = checker.verify_wired(sdk, ci)
            self.assertEqual([t.name for t in uncovered], ["TestDarwinRename"])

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
            self.assertEqual(race_covered, 1)

    def test_darwin_build_tag_without_filename_suffix(self):
        with tempfile.TemporaryDirectory() as tmp:
            sdk, ci = write_fixture(
                Path(tmp),
                {
                    "pkg/fuse/special_test.go": (
                        "//go:build darwin\npackage fuse\nimport \"testing\"\n"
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
            self.assertEqual([t.name for t in uncovered], ["TestDarwinTagOnly"])

    def test_respects_negated_build_tags_wildcards_cd_and_skip(self):
        with tempfile.TemporaryDirectory() as tmp:
            sdk, ci = write_fixture(
                Path(tmp),
                {
                    "pkg/meta/tkv_etcd_test.go": (
                        "//go:build !noetcd\npackage meta\nimport \"testing\"\n"
                        "func TestEtcdTLSConfig(t *testing.T) {}\n"
                    ),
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
      - run: |
          cd third_party/juicefs && go test -count=1 -tags noetcd ./pkg/meta
          go test -count=1 -race -skip TestRoundTrips ./pkg/jmengine/...
""",
            )
            _, uncovered, _ = checker.verify_wired(sdk, ci)
            self.assertEqual(
                sorted(t.name for t in uncovered),
                ["TestEtcdTLSConfig", "TestRoundTrips"],
            )

            ci.write_text(
                """
jobs:
  linux:
    runs-on: ubuntu-latest
    steps:
      - run: |
          cd third_party/juicefs && go test -count=1 -race -run TestEtcdTLS ./pkg/meta
          go test -count=1 -race ./pkg/jmengine/...
"""
            )
            _, uncovered, race_covered = checker.verify_wired(sdk, ci)
            self.assertEqual(uncovered, [])
            self.assertEqual(race_covered, 2)


if __name__ == "__main__":
    unittest.main()
