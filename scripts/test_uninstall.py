#!/usr/bin/env python3
"""uninstall.sh controls: mount detection, refusal while active, --dry-run.

Run: python3 -m unittest scripts/test_uninstall.py
Processes, mounts, launchd, sudo and the Keychain are modeled by fakes on
PATH; removals under a temporary HOME are real. sudo never runs anything.
A real Mac run is still needed to qualify launchctl and security.
"""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

SCRIPT = Path(__file__).resolve().with_name("uninstall.sh")
GEN = "ab" * 16  # a fake 32-hex export generation
FAKE = r'''#!/usr/bin/env python3
import json, os, pathlib, sys
name = pathlib.Path(sys.argv[0]).name
args = sys.argv[1:]
state = pathlib.Path(os.environ["UNINSTALL_TEST_STATE"])
mode = os.environ.get("UNINSTALL_TEST_MODE", "").split(",")
with (state / "calls").open("a") as f: f.write(json.dumps([name] + args) + "\n")
def lines(n): p = state / n; return p.read_text().splitlines() if p.exists() else []
def keep(n, drop): (state / n).write_text("".join(l + "\n" for l in lines(n) if not drop(l)))
if name == "ps":
    if "ps-fails" in mode: sys.exit(1)
    print("  1 /sbin/launchd"); print("\n".join(lines("procs"))); sys.exit(0)
if name == "mount":
    print("/dev/disk3s1 on / (apfs, local)"); print("\n".join(lines("mounts"))); sys.exit(0)
if name == "pkill":
    if "app-stuck" not in mode: keep("procs", lambda l: l.endswith("/JuiceMount"))
    sys.exit(0)
if name == "launchctl":
    if args[:1] == ["bootout"] and args[1].endswith("/com.juicemount.serving"):
        if "serving-stuck" not in mode: keep("procs", lambda l: "juicemount-service" in l or l.endswith("/juicefs"))
        if "mount-stuck" not in mode: keep("mounts", lambda l: True)
    sys.exit(0)
if name == "sudo":
    if args[1:4] == ["launchctl", "bootout", "system/com.juicemount.unmountd"]:
        keep("procs", lambda l: "juicemount-unmountd" in l)
    sys.exit(0)
if name == "security":
    items = lines("keychain")
    if args[0] == "delete-generic-password" and args[2] in items:
        items.remove(args[2]); (state / "keychain").write_text("".join(i + "\n" for i in items)); sys.exit(0)
    sys.exit(0 if args[0] == "find-generic-password" and args[2] in items else 44)
sys.exit(1)  # defaults read: no domain; sleep is never needed
'''
MUTATING = {"pkill", "launchctl", "sudo"}


class UninstallTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        self.state, self.home, self.bin = root / "state", root / "home", root / "bin"
        for d in (self.state, self.home, self.bin):
            d.mkdir()
        for name in ("ps", "mount", "pkill", "launchctl", "sudo", "security", "defaults", "sleep"):
            (self.bin / name).write_text(FAKE)
            (self.bin / name).chmod(0o755)
        self.dirs = [self.home / ".juicemount", self.home / "Library/Application Support/JuiceMount",
                     self.home / "Library/Logs/JuiceMount", self.home / ".juicefs/cache"]
        for d in self.dirs:
            d.mkdir(parents=True)
            (d / "f").write_text("x")
        self.put("procs", " 202 /Applications/JuiceMount.app/Contents/MacOS/JuiceMount",
                 " 203 /Applications/JuiceMount.app/Contents/MacOS/juicemount-service",
                 " 204 /Applications/JuiceMount.app/Contents/MacOS/juicefs",
                 "  90 /Applications/JuiceMount.app/Contents/MacOS/juicemount-unmountd")
        self.put("mounts", f"127.0.0.1:/jm-{GEN}/Shows on Tour on /Volumes/Shows on Tour (nfs, nodev, nosuid, mounted by u)")
        self.put("keychain", "com.juicemount.redis-metadata", "com.juicemount.agent-token")

    def put(self, name, *lines):
        (self.state / name).write_text("".join(l + "\n" for l in lines))

    def run_script(self, *args, mode=""):
        env = {"PATH": f"{self.bin}:/usr/bin:/bin", "HOME": str(self.home),
               "UNINSTALL_TEST_STATE": str(self.state), "UNINSTALL_TEST_MODE": mode}
        r = subprocess.run(["/bin/bash", str(SCRIPT), *args], env=env, stdin=subprocess.DEVNULL,
                           capture_output=True, text=True, timeout=30)
        p = self.state / "calls"
        calls = [json.loads(l) for l in p.read_text().splitlines()] if p.exists() else []
        (self.state / "calls").unlink(missing_ok=True)
        return r, r.stdout + r.stderr, calls

    def assert_nothing_deleted(self, calls):
        self.assertTrue(all((d / "f").exists() for d in self.dirs))
        self.assertFalse([c for c in calls if c[0] == "sudo" or c[:2] == ["security", "delete-generic-password"]])

    def test_mount_detection(self):
        self.put("mounts",
                 f"127.0.0.1:/jm-{GEN}/Shows on Tour on /Volumes/Shows on Tour (nfs, nodev, mounted by u)",
                 f"127.0.0.1:/jm-{GEN} on /Volumes/bare (nfs, nodev)",
                 "127.0.0.1:/ on /Volumes/legacy (nfs, nodev)",
                 f"JuiceFS:vol on {self.home}/.juicemount/engine (macfuse, nodev)",
                 "192.0.2.5:/mnt/tank on /Volumes/tank (nfs, nodev)",
                 "127.0.0.1:/other on /Volumes/other (nfs)",
                 f"127.0.0.1:/jm-{GEN[:-1]} on /Volumes/short (nfs)")
        r, out, _ = self.run_script("--dry-run")
        self.assertEqual(r.returncode, 0, out)
        for mp in ("/Volumes/Shows on Tour", "/Volumes/bare", "/Volumes/legacy", f"{self.home}/.juicemount/engine"):
            self.assertIn(f"mounted: {mp}\n", out)
        for mp in ("tank", "other", "short"):
            self.assertNotIn(f"/Volumes/{mp}\n", out)

    def test_dry_run_shows_plan_and_changes_nothing(self):
        r, out, calls = self.run_script("--dry-run")
        self.assertEqual(r.returncode, 0, out)
        self.assertFalse([c for c in calls if c[0] in MUTATING], calls)
        self.assert_nothing_deleted(calls)
        for item in ("bootout gui/", "/com.juicemount.serving", "system/com.juicemount.unmountd",
                     "/Library/Application Support/JuiceMount (needs sudo)", "/Library/Logs/JuiceMount (needs sudo)",
                     "com.juicemount.redis-metadata", "kept unless you confirm", "deletes nothing", "nothing was changed"):
            self.assertIn(item, out)
        self.assertNotIn("brew", out)

    def test_refuses_while_mount_or_service_stays(self):
        for mode, words in (("mount-stuck", "still mounted: /Volumes/Shows on Tour"),
                            ("serving-stuck", "still running: /Applications/JuiceMount.app/Contents/MacOS/juicemount-service")):
            with self.subTest(mode=mode):
                self.setUp()
                r, out, calls = self.run_script("--yes", "--delete-keychain", "--delete-pending-uploads", mode=mode)
                self.assertEqual(r.returncode, 1, out)
                self.assertIn(words, out)
                self.assertIn("Nothing was deleted", out)
                self.assert_nothing_deleted(calls)
                self.assertIn(["launchctl", "bootout", f"gui/{os.getuid()}/com.juicemount.serving"], calls)

    def test_uncertain_process_query_changes_nothing(self):
        r, out, calls = self.run_script("--yes", mode="ps-fails")
        self.assertEqual(r.returncode, 1, out)
        self.assertIn("cannot query processes", out)
        self.assertFalse([c for c in calls if c[0] in MUTATING], calls)
        self.assert_nothing_deleted(calls)

    def test_full_run_stops_in_order_and_keeps_keychain_and_spool(self):
        spool = self.home / "Library/Application Support/JuiceMount/spool"
        spool.mkdir()
        (spool / "unsent.mov").write_text("only here")
        r, out, calls = self.run_script("--yes")
        self.assertEqual(r.returncode, 0, out)
        order = [c[:3] for c in calls if c[0] in MUTATING]
        self.assertEqual(order[:3], [["pkill", "-TERM", "-x"], ["launchctl", "bootout", f"gui/{os.getuid()}/com.juicemount.serving"],
                                     ["sudo", "-n", "launchctl"]])
        # The system folders are absent on this host: no needless password ask.
        self.assertFalse([c for c in calls if c[:3] == ["sudo", "-n", "rm"]], calls)
        self.assertTrue((spool / "unsent.mov").exists())
        self.assertFalse((self.home / ".juicemount").exists() or (self.home / ".juicefs/cache").exists())
        self.assertEqual((self.state / "keychain").read_text().count("com.juicemount"), 2)
        self.assertIn("these were kept", out)

        r, out, calls = self.run_script("--yes", "--delete-keychain")
        self.assertEqual(r.returncode, 0, out)
        self.assertEqual((self.state / "keychain").read_text(), "")


if __name__ == "__main__":
    unittest.main()
