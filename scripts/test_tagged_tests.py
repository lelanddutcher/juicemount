#!/usr/bin/env python3
"""Tests of scripts/tagged-tests.py."""
from __future__ import annotations

import importlib.util
from pathlib import Path
import sys
import tempfile
import unittest

SCRIPT = Path(__file__).resolve().with_name("tagged-tests.py")
spec = importlib.util.spec_from_file_location("tagged_tests", SCRIPT)
tagged = importlib.util.module_from_spec(spec)
sys.modules["tagged_tests"] = tagged
spec.loader.exec_module(tagged)

GO = "//go:build {}\n\npackage p\n\nimport \"testing\"\n\nfunc TestOne(t *testing.T) {{}}\n\nfunc TestTwo(t *testing.T) {{}}\n"


def ci(*commands: str, runs_on: str = "ubuntu-latest") -> str:
    run = "\n".join("          " + c for c in commands)
    return f"jobs:\n  j:\n    runs-on: {runs_on}\n    steps:\n      - run: |\n{run}\n"


class TaggedTests(unittest.TestCase):
    def problems(self, files: dict[str, str], by_hand=None) -> list[str]:
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            for name, text in files.items():
                (root / name).parent.mkdir(parents=True, exist_ok=True)
                (root / name).write_text(text)
            return tagged.check(root, by_hand or {})

    def go(self, constraint: str, *commands: str, name="p/a_test.go", runs_on="ubuntu-latest", **more) -> int:
        files = {name: GO.format(constraint), ".github/workflows/ci.yml": ci(*commands, runs_on=runs_on)}
        return len(self.problems(files | more.pop("files", {}), **more))

    def test_a_tag_that_no_job_sets(self):
        self.assertEqual(self.go("slow", "go test ./..."), 2)
        self.assertEqual(self.go("slow", "go test -tags slow ./..."), 0)
        self.assertEqual(self.go("slow", "go test -tags=other,slow ./p"), 0)

    def test_the_package_and_the_names_count(self):
        self.assertEqual(self.go("slow", "go test -tags slow ./q"), 2)
        self.assertEqual(self.go("slow", "go test -tags slow -run '^TestOne' ./p"), 1)
        self.assertEqual(self.go("slow", "go test -tags slow -skip '^TestOne' ./p"), 1)

    def test_all_tags_of_the_constraint(self):
        self.assertEqual(self.go("slow && redis", "go test -tags slow ./p"), 2)
        self.assertEqual(self.go("slow || redis", "go test -tags slow ./p"), 0)
        self.assertEqual(self.go("slow && !redis", "go test -tags slow,redis ./p"), 2)

    def test_the_system_counts(self):
        self.assertEqual(self.go("darwin && slow", "go test -tags slow ./p"), 2)
        self.assertEqual(self.go("darwin && slow", "go test -tags slow ./p", runs_on="macos-26"), 0)
        self.assertEqual(self.go("slow", "go test -tags slow ./p", name="p/a_darwin_test.go"), 2)

    def test_files_without_a_tag_of_ours(self):
        for constraint in ("darwin", "linux && cgo", "!slow", "!race"):
            self.assertEqual(self.go(constraint, "go vet ./..."), 0, constraint)

    def test_the_run_command(self):
        mine = "python3 scripts/tagged-tests.py run --tags slow"
        self.assertEqual(self.go("slow", mine + " ./p ./q"), 0)
        self.assertEqual(self.go("slow", mine + " --skip One ./p"), 1)
        self.assertEqual(self.go("slow", mine + " --only-here ./p", runs_on="macos-26"), 2)
        self.assertEqual(self.go("slow && darwin", mine + " --only-here ./p", runs_on="macos-26"), 0)

    def test_a_script_that_a_job_starts(self):
        script = {"scripts/x.sh": "go test -c -tags slow ./p -o t\n./t -test.run TestOne\n"}
        self.assertEqual(self.go("slow", "bash scripts/x.sh", files=script), 1)
        self.assertEqual(self.go("slow", "true", files=script), 2)

    def test_a_comment_is_no_run(self):
        self.assertEqual(self.go("slow", "# go test -tags slow ./p", "true"), 2)

    def test_by_hand(self):
        self.assertEqual(self.go("slow", "true", by_hand={"p/a_test.go": "needs a person"}), 0)
        self.assertEqual(self.go("slow", "go test -tags slow ./p", by_hand={"p/gone_test.go": "old"}), 1)

    def test_swift_files(self):
        probe = {"app/JuiceMount/Tests/OneProbe.swift": "", ".github/workflows/ci.yml": ci("bash scripts/x.sh")}
        self.assertEqual(len(self.problems(probe)), 1)
        self.assertEqual(self.problems(probe | {"scripts/x.sh": "swiftc OneProbe.swift"}), [])
        self.assertEqual(len(self.problems(probe | {"scripts/x.sh": "swiftc AlsoOneProbe.swift"})), 1)


if __name__ == "__main__":
    unittest.main()
