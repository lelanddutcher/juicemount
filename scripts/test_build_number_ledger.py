#!/usr/bin/env python3
"""Offline tests for the release/builds.tsv gate in build-app.sh --distribution."""

import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parent.parent
LEDGER = ROOT / "release/builds.tsv"
HEADER = "build\tversion\tchannel\tcommit\tnotes\n"
COMMIT = "a" * 40


class BuildNumberLedger(unittest.TestCase):
    def setUp(self):
        scratch = Path(os.environ["P96_PRIVATE_TMPDIR"]).resolve(strict=True)
        temp = tempfile.TemporaryDirectory(prefix="build-ledger-", dir=scratch)
        self.addCleanup(temp.cleanup)
        self.project = Path(temp.name) / "project"
        (self.project / "scripts").mkdir(parents=True)
        (self.project / "release").mkdir()
        shutil.copyfile(ROOT / "scripts/build-app.sh", self.project / "scripts/build-app.sh")
        (self.project / "scripts/verify-juicefs-sdk.py").write_text("")
        self.sentinel = Path(temp.name) / "network-ran"
        stubs = Path(temp.name) / "stubs"
        stubs.mkdir()
        for name in ("go", "curl", "swift", "codesign"):
            stub = stubs / name
            stub.write_text("#!/bin/sh\nprintf invoked > '%s'\nexit 99\n" % self.sentinel)
            stub.chmod(0o700)
        appcast = Path(temp.name) / "appcast.xml"
        appcast.write_text('<rss xmlns:sparkle="http://www.andymatuschak.org/xml-namespaces/sparkle">'
                           "<channel><item><sparkle:version>38</sparkle:version></item></channel></rss>")
        self.env = os.environ.copy()
        self.env.update({"PATH": str(stubs) + os.pathsep + self.env.get("PATH", ""),
                         "JM_VERSION": "0.5.2", "JM_COMMIT": COMMIT,
                         "JM_PREVIOUS_APPCAST": str(appcast)})
        self.env.pop("JM_BUILD_DIR", None)
        shutil.copyfile(LEDGER, self.project / "release/builds.tsv")

    def run_build(self, number):
        env = dict(self.env, JM_BUILD_NUMBER=str(number))
        result = subprocess.run(["/bin/bash", str(self.project / "scripts/build-app.sh"), "--distribution"],
                                cwd=self.project, env=env, text=True, stdout=subprocess.PIPE,
                                stderr=subprocess.STDOUT, timeout=10, check=False)
        self.assertFalse(self.sentinel.exists(), result.stdout)
        return result

    def write_ledger(self, text):
        (self.project / "release/builds.tsv").write_text(text)

    def test_committed_ledger_reserves_private_test_builds(self):
        rows = [line.split("\t") for line in LEDGER.read_text().splitlines()[1:]]
        self.assertGreaterEqual(max(int(r[0]) for r in rows), 40)
        for number in (39, 40):
            with self.subTest(build=number):
                result = self.run_build(number)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("release/builds.tsv", result.stdout)
                self.assertIn("never reused", result.stdout)

    def test_next_number_passes_the_ledger_check(self):
        result = self.run_build(41)
        self.assertNotIn("release/builds.tsv", result.stdout)
        self.assertNotIn("never reused", result.stdout)

    def test_missing_or_unreadable_ledger_fails_closed(self):
        (self.project / "release/builds.tsv").unlink()
        self.assertIn("missing or invalid", self.run_build(41).stdout)
        (self.project / "release/builds.tsv").mkdir()
        self.assertIn("missing or invalid", self.run_build(41).stdout)

    def test_empty_malformed_and_duplicate_ledgers_fail_closed(self):
        row = "%d\t0.5.2\tdistribution\t" + COMMIT + "\tnote\n"
        cases = {
            "empty file": "",
            "header only": HEADER,
            "wrong header": "build\tversion\n" + row % 41,
            "non-integer build": HEADER + (row % 41).replace("41", "4x1", 1),
            "zero build": HEADER + row % 0,
            "negative build": HEADER + (row % 41).replace("41", "-41", 1),
            "short row": HEADER + "41\t0.5.2\n",
            "duplicate build": HEADER + row % 41 + row % 41,
        }
        for label, text in cases.items():
            with self.subTest(case=label):
                self.write_ledger(text)
                result = self.run_build(99)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("missing or invalid", result.stdout)


if __name__ == "__main__":
    unittest.main(verbosity=2)
