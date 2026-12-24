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
    def folder(self, name, *files, mode=0o500):
        """A folder in this run's /Volumes; each file as (name, text)."""
        path = self.volumes / name
        path.mkdir()
        for file, text in files:
            (path / file).write_text(text)
        path.chmod(mode)
        return path

    def run_script(self, *args, row="", sudo="exit 1", fill=lambda: None):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        home, bin_, log = Path(temp.name) / "home", Path(temp.name) / "bin", Path(temp.name) / "log"
        self.volumes = Path(temp.name) / "Volumes"
        self.volumes.mkdir()
        self.addCleanup(lambda volumes=self.volumes: [p.chmod(0o700) for p in volumes.iterdir() if p.is_dir() and not p.is_symlink()])
        fill()
        script = Path(temp.name) / "uninstall.sh"
        text = SCRIPT.read_text()
        self.assertEqual(text.count('VOLUMES_DIR="/Volumes"'), 1)
        script.write_text(text.replace('VOLUMES_DIR="/Volumes"', f'VOLUMES_DIR="{self.volumes}"'))
        row = row.replace("/Volumes", str(self.volumes))
        self.agents = home / "Library/LaunchAgents"
        self.agents.mkdir(parents=True)
        bin_.mkdir()
        for name in ("com.juicemount.agent", "org.example.other"):
            (self.agents / f"{name}.plist").write_text("x")
        for name, body in {"launchctl": f'echo "$@" >> "{log}"', "mount": f'echo "{row}"', "pgrep": "exit 1",
                           "pkill": "exit 1", "sudo": sudo, "defaults": "exit 1"}.items():
            stub = bin_ / name
            stub.write_text(f"#!/bin/sh\n{body}\n")
            stub.chmod(0o755)
        result = subprocess.run(["bash", str(script), *args], stdin=subprocess.DEVNULL, capture_output=True, text=True,
                                env={"HOME": str(home), "PATH": f"{bin_}:{os.environ['PATH']}"}, timeout=60)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.calls = log.read_text() if log.exists() else ""
        self.left = sorted(p.name for p in self.agents.iterdir())
        self.said = result.stdout + result.stderr
        self.kept = {p.name: sorted(f.name for f in p.iterdir()) for p in self.volumes.iterdir() if p.is_dir()}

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

    MARKER = (".juicemount-mount-point", "")
    SUDO = 'shift; exec "$@"'  # sudo -n COMMAND

    def test_only_our_empty_mount_folder_goes(self):
        def fill():
            self.folder("my v", self.MARKER)
            self.folder("files", self.MARKER, ("cut.mov", "frames"))
            self.folder("hidden", self.MARKER, (".DS_Store", "x"))
            self.folder("empty", mode=0o700)
            self.folder("other", (".juicemount-mount-point", "text"))
            (self.volumes / "Macintosh HD").symlink_to(self.volumes / "my v")
        self.run_script("--yes", sudo=self.SUDO, fill=fill)
        self.assertEqual(self.kept, {"files": [self.MARKER[0], "cut.mov"], "hidden": [".DS_Store", self.MARKER[0]],
                                     "empty": [], "other": [self.MARKER[0]]})

    def test_mount_folder_under_a_volume_stays(self):
        fill = lambda: self.folder("my v", self.MARKER)
        for source in ("nas:/media", "127.0.0.1:/jm-" + "0a" * 16 + "/v"):
            with self.subTest(source=source):
                self.run_script("--yes", sudo=self.SUDO, fill=fill, row=f"{source} on /Volumes/my v (nfs, nodev)")
                self.assertEqual(self.kept, {"my v": [self.MARKER[0]]})
        # Another volume keeps the service, and the service keeps its folder.
        self.run_script("--yes", sudo=self.SUDO, fill=fill, row="127.0.0.1:/ on /Volumes/b (nfs, nodev)")
        self.assertEqual(self.kept, {"my v": [self.MARKER[0]]})

    def test_without_a_password_the_command_is_named(self):
        self.run_script("--yes", fill=lambda: self.folder("v", self.MARKER))
        self.assertEqual(self.kept, {"v": [self.MARKER[0]]})  # as it was: the next run finds it
        self.assertIn(f'sudo /bin/rmdir "{self.volumes}/v"', self.said)

    def test_dry_run_changes_nothing(self):
        self.run_script("--dry-run", sudo=self.SUDO, fill=lambda: self.folder("v", self.MARKER))
        self.assertEqual(self.kept, {"v": [self.MARKER[0]]})
        self.assertIn("mount folder", self.said)
        self.assertEqual(len(self.left), 2)
        self.assertEqual(self.calls, "")


if __name__ == "__main__":
    unittest.main()
