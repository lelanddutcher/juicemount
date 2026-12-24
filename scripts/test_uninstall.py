#!/usr/bin/env python3
"""uninstall.sh ends the background service, but not under a mounted volume.

Runs with an own HOME and stand-ins for every command that reaches the system.
"""
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

SCRIPT = Path(__file__).resolve().parent / "uninstall.sh"
SERVICE = "com.juicemount.serving"


class Uninstall(unittest.TestCase):
    def run_script(self, *args, row=""):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        home, bin_, log = Path(temp.name) / "home", Path(temp.name) / "bin", Path(temp.name) / "log"
        self.agents = home / "Library/LaunchAgents"
        self.agents.mkdir(parents=True)
        bin_.mkdir()
        for name in ("com.juicemount.agent", "org.example.other"):
            (self.agents / f"{name}.plist").write_text("x")
        for name, body in {"launchctl": f'echo "$@" >> "{log}"', "mount": f'echo "{row}"', "pgrep": "exit 1",
                           "pkill": "exit 1", "sudo": "exit 1", "defaults": "exit 1"}.items():
            stub = bin_ / name
            stub.write_text(f"#!/bin/sh\n{body}\n")
            stub.chmod(0o755)
        result = subprocess.run(["bash", str(SCRIPT), *args], stdin=subprocess.DEVNULL, capture_output=True, text=True,
                                env={"HOME": str(home), "PATH": f"{bin_}:{os.environ['PATH']}"}, timeout=60)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.calls = log.read_text() if log.exists() else ""
        self.left = sorted(p.name for p in self.agents.iterdir())

    def test_service_ends(self):
        self.run_script("--yes")
        self.assertEqual(self.left, ["org.example.other.plist"])
        self.assertIn(f"bootout gui/{os.getuid()}/{SERVICE}\n", self.calls)

    def test_service_under_a_mounted_volume_is_not_ended(self):
        for source, ours in (("127.0.0.1:/", True), ("127.0.0.1:/jm-" + "0a" * 16 + "/v", True),
                             ("localhost:/jm-" + "0a" * 16, True), ("nas:/media", False)):
            with self.subTest(source=source):
                self.run_script("--yes", row=f"{source} on /Volumes/my v (nfs, nodev)")
                self.assertEqual(self.left, ["org.example.other.plist"])
                self.assertEqual(SERVICE in self.calls, not ours)

    def test_dry_run_changes_nothing(self):
        self.run_script("--dry-run")
        self.assertEqual(len(self.left), 2)
        self.assertEqual(self.calls, "")


if __name__ == "__main__":
    unittest.main()
