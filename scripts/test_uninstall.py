#!/usr/bin/env python3
"""uninstall.sh: mount detection, refusal while active, --dry-run. Fakes on
PATH model processes, mounts, launchd, sudo (never runs anything) and the
Keychain; removals under a temporary HOME are real. Needs a real Mac too.
"""
import json, os, subprocess, tempfile, unittest
from pathlib import Path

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
    if "mount-fails" in mode: sys.exit(1)
    if "mount-empty" in mode: sys.exit(0)
    print("/dev/disk3s1 on / (apfs, local)"); print("\n".join(lines("mounts"))); sys.exit(0)
if name == "pkill":
    if "app-stuck" not in mode: keep("procs", lambda l: l.endswith("/JuiceMount"))
    sys.exit(0)
if name == "launchctl":
    if args[:1] == ["bootout"] and args[1].endswith("/com.juicemount.serving"):
        if "serving-stuck" not in mode: keep("procs", lambda l: "juicemount-service" in l or l.endswith("/juicefs"))
        if "mount-stuck" not in mode: keep("mounts", lambda l: True)
        if "spool-grows" in mode: (pathlib.Path(os.environ["HOME"]) / "Library/Application Support/JuiceMount/spool/late.mov").write_text("x")
    sys.exit(0)  # print: the helper is loaded
if name == "sudo":
    if "helper-stuck" in mode: sys.exit(1)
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
        self.put("procs", *(f" {n} /Applications/JuiceMount.app/Contents/MacOS/{c}" for n, c in
                            ((202, "JuiceMount"), (203, "juicemount-service"), (204, "juicefs"), (90, "juicemount-unmountd"))))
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
        p.unlink(missing_ok=True)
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
                 f"127.0.0.1:/jm-{GEN[:-1]} on /Volumes/short (nfs)",
                 "JuiceFS:My Vol on /Volumes/My Vol (macfuse, nodev)",
                 f"/dev/macfuse0 on {self.home}/.juicemount/fuse-internal.generations/7/mount (macfuse)")
        out = self.run_script("--dry-run")[1]
        for mp in ("/Volumes/Shows on Tour", "/Volumes/bare", "/Volumes/legacy", f"{self.home}/.juicemount/engine",
                   "/Volumes/My Vol", f"{self.home}/.juicemount (or inside it)"):
            self.assertIn(f"mounted: {mp}\n", out)
        self.assertFalse([m for m in ("tank", "other", "short") if f"/Volumes/{m}\n" in out], out)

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

    def test_uncertain_queries_change_nothing(self):
        for mode, words in (("ps-fails", "cannot query processes"), ("mount-fails", "cannot query mounts"),
                            ("mount-empty", "cannot query mounts")):
            r, out, calls = self.run_script("--yes", mode=mode)
            self.assertEqual(r.returncode, 1, out)
            self.assertIn(words, out)
            self.assertFalse([c for c in calls if c[0] in MUTATING], calls)
            self.assert_nothing_deleted(calls)

    def test_late_or_unreadable_spool_and_stuck_helper_are_kept(self):
        for mode, words in (("spool-grows", "(un-uploaded spool files)"), ("", "could not be read"),
                            ("helper-stuck", "could not stop the eject helper")):
            with self.subTest(mode=mode):
                self.setUp()
                spool = self.home / "Library/Application Support/JuiceMount/spool"
                spool.mkdir()
                if not mode:
                    (spool / "locked").mkdir(mode=0)
                r, out, calls = self.run_script("--yes", mode=mode)
                os.chmod(spool / "locked", 0o755) if not mode else None
                self.assertEqual(r.returncode, 0, out)
                self.assertIn(words, out)
                self.assertTrue(mode == "helper-stuck" or spool.exists())
                self.assertTrue(mode != "spool-grows" or (spool / "late.mov").exists())
                self.assertFalse([c for c in calls if c[:3] == ["sudo", "-n", "rm"]], calls)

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
