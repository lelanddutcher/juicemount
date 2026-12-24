#!/usr/bin/env python3
"""History lab: the version history on the real compose stack. README.md says what each part does.

  test/history-lab/lab.py [--only saves,last,programs,names,direct,many,kill,enforce] [--upload] [--keep]
"""
import argparse
import importlib.util
import json
import pathlib
import random
import re
import secrets
import shutil
import sys
import tempfile
import threading
import time
import traceback
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import quote

HERE = pathlib.Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("trashlab", HERE.parent / "trash-lab/lab.py")
trash = importlib.util.module_from_spec(spec)
spec.loader.exec_module(trash)
row, sh, until, need = trash.row, trash.sh, trash.until, trash.need
PARTS = ("saves", "last", "programs", "names", "direct", "many", "kill", "enforce")


class Lab(trash.Lab):
    app = False  # JuiceMount's server runs
    upload = False  # the part `programs` saves through it

    def write(self):
        super().write()
        # The lab decides when a pass runs. The probe goes where the containers see it.
        f = self.work / "lab.yml"
        f.write_text(f.read_text().replace('["127.0.0.1::8080"]}', '["127.0.0.1::8080"], environment: {JM_HISTORY_EVERY: 24h}}'))
        shutil.copy(HERE / "probe.py", self.work / "bin/history.py")

    def ask(self, service, fn, *args):
        """Call probe.py. The bg mount has no python: it gets no calls."""
        p = sh("docker", "exec", self.cid(service), "python3", "/labbin/history.py", fn, *map(json.dumps, args))
        return json.loads(p.stdout)

    def get(self, path):
        code, r = self.api("GET", path)
        need(code == 200, "%s: %s %s" % (path, code, r))
        return r

    def on(self, *names, **rules):
        h = self.get("/api/history")
        s = {**h["settings"], **rules, "folders": [f["ino"] for f in h["folders"] if f["name"] in names]}
        code, r = self.api("PUT", "/api/history", s)
        need(code == 200, "settings: %s %s" % (code, r))

    def run_pass(self):
        """One pass, followed to its end."""
        code, r = self.api("POST", "/api/history/run", timeout=600)
        while code == 202 or code == 200 and r.get("running"):
            time.sleep(0.5)
            code, r = self.api("GET", "/api/history")
        need(code == 200, "pass: %s %s" % (code, r))
        return r

    def folder(self, path):
        """The number of a folder, found the way the page finds it."""
        ino = None
        for name in path.strip("/").split("/"):
            l = self.get("/api/history/list" + ("?folder=" + ino if ino else ""))
            ino = next(f["ino"] for f in l["folders"] if f["name"] == name)
        return ino

    def versions(self, ino, name):
        return self.get("/api/history/versions?folder=%s&name=%s" % (ino, quote(name)))["versions"]

    def objects(self):
        """Objects and bytes in the object store."""
        out = sh("docker", "exec", self.cid("minio"), "sh", "-c", 'mc alias set l http://127.0.0.1:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null && mc du --recursive --json l/zpool/zpool/chunks | tail -1').stdout
        d = json.loads(out)
        return d["objects"], d["size"]

    def redis(self, *args):
        return self.ex("redis", 'REDISCLI_AUTH="$(cat /run/jm-redis/admin.pass)" redis-cli --no-auth-warning --user jm-admin -n 1 ' + " ".join(args)).stdout.decode()

    def redis_cpu(self):
        info = self.redis("INFO cpu")
        return sum(float(x) for x in re.findall(r"used_cpu_(?:sys|user)_main_thread:([\d.]+)", info))


def settled(lab):
    """Uploads that JuiceFS still makes in the background are over."""
    last = [None]

    def same():
        now = lab.objects()
        ok, last[0] = now == last[0], now
        return ok
    need(until(same, 60, 2), "the object store does not come to rest")
    return last[0]


def app(lab, engine="fuse"):
    """JuiceMount's server on /vol of the app's container, as the trash lab's part `see` starts it. direct: without the mount /jfs."""
    lab.ex("app", "umount -l /vol; pkill -x jm5; while pgrep -x jm5; do sleep 0.1; done; rm -rf /app/log /app/spool /app/metadata.db*", check=False)
    # The helper of `direct` gets no key from the environment. On a Mac the app hands its own over; jm5 has none.
    juicefs = r'''printf '#!/bin/sh\nexport MINIO_ACCESS_KEY="%s" MINIO_SECRET_KEY="%s"\nexec /usr/local/bin/juicefs "$@"\n' "$MINIO_ACCESS_KEY" "$MINIO_SECRET_KEY" > /app/juicefs; chmod 755 /app/juicefs'''
    name, secret = lab.macs[2]["name"], lab.macs[2]["secret"]
    lab.ex("app", "mkdir -p /app/.juicefs/cache /vol; cp /labbin/jm5 /app/; " + (juicefs if engine == "direct" else "cp /usr/local/bin/juicefs /app/") + "; ln -sfn /app/.juicefs/cache /var/jfsCache")
    sh("docker", "exec", "-d", "-e", "HOME=/app", "-e", "JM_NET_FORCE_CLASS=fast", "-e", "JM_ENGINE=" + engine, "-e", "JM_SPOOL_ENABLE=1", "-e", "JM_SPOOL_DIR=/app/spool", "-e", "META_PASSWORD",
       lab.cid("app"), "sh", "-c", "exec /app/jm5 --redis redis://%s@respproxy:6379/1 --no-mount --listen 127.0.0.1:11049 --metrics-addr 127.0.0.1:11050 "
       "--db /app/metadata.db %s --manager-minio-url http://minio:9000 > /app/log 2>&1" % (name, "" if engine == "direct" else "--no-fuse --fuse-path /jfs"), env={"META_PASSWORD": secret})
    grep = r"grep -aoE '/jm-[0-9a-f]+(/[^\" ]+)?' /app/log | tail -1"
    export = need(until(lambda: lab.ex("app", grep, check=False).stdout.decode().strip(), 60), "the app's server did not start")
    opts = "vers=3,addr=127.0.0.1,proto=tcp,port=11049,mountport=11049,mountproto=tcp,nolock,hard,timeo=400,acregmin=1,acregmax=3,acdirmin=1,acdirmax=2"
    need(until(lambda: lab.ex("app", "mount -i -t nfs -o %s 127.0.0.1:%s /vol" % (opts, export), check=False).returncode == 0, 30), "the NFS mount failed")


FILES, SAVES = 10, 10
FILM = "/data/film"


def copies(lab, want, what, folder=FILM):
    """Restore every version, compare the copies with what was saved, and remove them again."""
    ino = lab.folder(folder)
    vs = {name: lab.versions(ino, name) for name in want}
    listed = sum(map(len, vs.values()))
    with ThreadPoolExecutor(4) as pool:
        answers = list(pool.map(lambda v: lab.api("POST", "/api/history/restore", {"id": v[1]["id"]}), [(n, v) for n in vs for v in reversed(vs[n])]))
    bad = [a for a in answers if a[0] != 200]
    paths = [a[1]["restored_at"] for a in answers if a[0] == 200]
    got = lab.ask("mac2", "shas", paths)
    right = sum(got[p] == h for p, h in zip(paths, [h for n in vs for h in want[n]])) if not bad else 0
    n = sum(map(len, want.values()))
    row(what, "%d listed, %d equal" % (n, n), listed == n and right == n and len(set(paths)) == n, "%d listed, %d with the same SHA-256 %s" % (listed, right, bad[:1] or ""))
    for i in range(0, len(paths), 25):
        sh("docker", "exec", lab.cid("mac2"), "rm", *paths[i:i + 25])


def saves(lab):
    if not lab.app:
        app(lab)
        lab.app = True
    lab.on("data")
    done = lab.ask("app", "saves", "/vol" + FILM, "/jfs" + FILM, FILES, SAVES)
    sent = done["saved"]
    if done["refused"]:
        print("      JuiceMount answered %d renames with an error, and they were repeated: %s" % (len(done["refused"]), done["refused"][:3]))
    inplace = lab.ask("app", "inplace", "/vol" + FILM, "/jfs" + FILM, "Inplace.prproj", 3)
    lab.want = {n: h[:SAVES] for n, h in sent.items()}
    # JuiceMount gives the name a new file, so these saves leave versions too.
    lab.want["Inplace.prproj"] = inplace[:-1]
    before, objects = lab.ask("mac1", "state", "/jfs/data"), settled(lab)
    r = lab.run_pass()
    n = FILES * SAVES + len(inplace) - 1
    row("%d saves by rename and %d in place through JuiceMount's upload" % (FILES * SAVES, len(inplace)), "%d versions kept" % n, r["usage"]["versions"] == n and r["status"] == "on" and not r["report"].get("failed"), r["usage"])
    lost, wrong, new = trash.differ(before, lab.ask("mac1", "state", "/jfs/data"))
    row("the live files after the pass", "0 changed", not (lost or wrong or new), "%d of %d" % (len(lost + wrong + new), len(before)))
    copies(lab, lab.want, "restore each of them")
    now = settled(lab)
    row("the object store after the moves and the restores", "0 objects, 0 bytes more", now == objects, "%s, before %s" % (now, objects))
    lost, wrong, new = trash.differ(before, lab.ask("mac1", "state", "/jfs/data"))
    row("the live files after the restores", "0 changed", not (lost or wrong or new), "%d of %d" % (len(lost + wrong + new), len(before)))
    f = next(f for f in lab.get("/api/history/list?folder=" + lab.folder(FILM))["files"] if f["name"] == "Inplace.prproj")
    row("a file that a program empties and writes again", "%d versions" % (len(inplace) - 1), f["live"] and f["versions"] == len(inplace) - 1, f)
    out = lab.ex("mac1", "setpriv --reuid 501 --regid 20 --clear-groups sh -c 'ls /jfs/.juicemount/history || rm -rf /jfs/.juicemount/history/*'", check=False)
    row("a user of a Mac looks into the history folder", "refused", b"Permission denied" in out.stderr, out.stderr.decode().strip()[-90:])


def last(lab):
    """What could take a version away: the end of the trash, gc, compact, and a restore of the metadata."""
    code, r = lab.done(lab.api("POST", "/api/trash/prepare", {"all": True}))
    need(code == 200, "prepare: %s" % r)
    code, r = lab.done(lab.api("POST", "/api/trash/empty", {"token": r["token"]}))
    total = lab.api("GET", "/api/trash/list?limit=1")[1]["total"]
    row("the trash is emptied", "0 entries", code == 200 and total == 0, r)
    env = {"META_PASSWORD": lab.env["JM_PROXY_ADMIN_PASSWORD"], "MINIO_ACCESS_KEY": "jm-gc", "MINIO_SECRET_KEY": lab.env["JM_OBJ_GC_SECRET_KEY"], "JFS_GC_SKIPPEDTIME": "0"}

    def juicefs(*args, user="bg"):
        e = dict(env, META_PASSWORD=lab.env["JM_PROXY_%s_PASSWORD" % user.upper()])
        return sh("docker", "exec", *[x for k, v in e.items() for x in ("-e", k + "=" + v)], lab.cid("juicemount-manager"), "juicefs", *[a.replace("META", "redis://%s@respproxy:6379/1" % user) for a in args])
    had = lab.objects()
    juicefs("gc", "META", "--delete", "--compact")
    copies(lab, lab.want, "after `gc --delete --compact` (%d objects, before %d)" % (lab.objects()[0], had[0]))
    lab.ex("juicefs", "juicefs compact /jfs/.juicemount/history /jfs/data")
    copies(lab, lab.want, "after `compact`")
    p = juicefs("fsck", "META")
    row("`fsck`", "no broken file", p.returncode == 0 and b"ERROR" not in p.stderr, p.stderr.decode().strip().splitlines()[-1][-100:])
    # server/RESTORE.md: dump, an empty Redis, load.
    juicefs("dump", "META", "/var/lib/manager/dump.json.gz")
    lab.compose("stop", "-t", "5", "juicefs", "respproxy", *trash.MACS)
    lab.redis("FLUSHALL")
    password = lab.ex("redis", "cat /run/jm-redis/admin.pass").stdout
    sh("docker", "run", "--rm", "-i", "--network", "container:" + lab.cid("redis"), "--entrypoint", "sh", "-v", str(lab.work / "data/manager-state") + ":/dump:ro",
       "-e", "MINIO_ACCESS_KEY=" + env["MINIO_ACCESS_KEY"], "-e", "MINIO_SECRET_KEY=" + env["MINIO_SECRET_KEY"], trash.os.environ["JM_LAB_MANAGER_IMAGE"], "-c",
       'META_PASSWORD="$(cat)" exec juicefs load redis://jm-admin@127.0.0.1:6379/1 /dump/dump.json.gz', input=password)
    lab.compose("up", "-d", "--no-deps", "respproxy", "juicefs")
    need(until(lambda: lab.mounted("juicefs"), 90), "the volume did not mount after the restore")
    lab.compose("up", "-d", "--no-deps", "mac1", "mac2")
    for m in ("mac1", "mac2"):
        need(until(lambda: lab.mounted(m), 60), m + " did not mount after the restore")
    copies(lab, lab.want, "after a restore of the metadata into an empty Redis")
    lab.ask("mac1", "replace", "/jfs/data/later", 5, 1)
    r = lab.run_pass()
    # The pass takes some of the removed copies too: their names were used again.
    new = [f["versions"] for f in lab.get("/api/history/list?folder=" + lab.folder("/data/later/d00"))["files"]]
    row("5 more saves and the next pass", "1 version of each", new == [1] * 5 and r["report"]["moved"] >= 5 and not r["report"].get("failed") and r["status"] == "on" and not r["warnings"], "%s %s %s" % (new, r["report"], r["warnings"]))


def programs(lab, n=20):
    """Real programs move the old file away first. The steps are those measured on a Mac."""
    lab.on("data")
    top = "/data/programs"
    if lab.upload:
        if not lab.app:
            app(lab)
            lab.app = True
        done = lab.ask("app", "programs", "/vol" + top, "/jfs" + top, n)
    else:
        done = lab.ask("mac1", "programs", "/jfs" + top, "/jfs" + top, n)
    before = lab.ask("mac1", "state", "/jfs" + top)
    r = lab.run_pass()
    ino = lab.folder(top)
    for p, who, k in (("note.txt", "TextEdit", n), ("shot.psd", "Preview", n), ("proj.blend", "Blender", n - 1)):
        copies(lab, {p: done[p][:k]}, "%d saves like %s, all in the list of %s" % (n, who, p), top)
    # The copies that were removed are deleted files too.
    files = {f["name"]: f for f in lab.get("/api/history/list?folder=" + ino)["files"] if " (version " not in f["name"]}
    row("the list of that folder", "one row for each file", sorted(files) == ["note.txt", "older app.psd", "proj.blend", "shot.psd"] and files["proj.blend"].get("beside") == ["proj.blend1"], files)
    hidden = r["report"]["skipped"].get("hidden")
    row("files that an older JuiceMount let macOS hide", "%d counted" % n, hidden == n and files["older app.psd"]["versions"] == 0, "%s, %s" % (hidden, files["older app.psd"]))
    ask = {"folder": ino, "key": files["shot.psd"]["key"], "count": n}
    code, r = lab.api("POST", "/api/history/remove", ask)
    r = lab.run_pass()
    row("remove the versions of one file, then a pass", "0 left, 0 moved", code == 200 and not lab.versions(ino, "shot.psd") and r["report"]["moved"] == 0, "%s %s" % (code, r["report"]))
    lost, wrong, new = trash.differ(before, lab.ask("mac1", "state", "/jfs" + top))
    row("the live files", "0 changed", not (lost or wrong or new), "%d of %d" % (len(lost + wrong + new), len(before)))
    lab.ex("mac1", "mv '/jfs%s/note.txt' '/jfs%s/other name.txt'" % (top, top))
    lab.run_pass()
    f = lab.get("/api/history/versions?folder=%s&key=%s" % (ino, files["note.txt"]["key"]))
    row("a file gets another name", "its versions leave in 90 days", not f["live"] and f.get("leaves_at", 0) - f.get("gone_at", 0) == 90 * 86400000 and len(f["versions"]) == n, {k: v for k, v in f.items() if k != "versions"})
    # The administrator moves the history folder, and empties the trash. This
    # mount may still know the folder of an earlier look.
    away = lambda: until(lambda: lab.ex("juicefs", "mv /jfs/.juicemount/history /jfs/data/moved", check=False).returncode == 0, 20, 1)
    waiting = lab.run_pass()["report"]["waiting"]
    need(away(), "the history folder did not move")
    lab.ask("mac1", "replace", "/jfs/data/late", 3, 1)
    token = lab.api("POST", "/api/trash/prepare", {"all": True})[1]["token"]
    code, r = lab.api("POST", "/api/trash/empty", {"token": token})
    row("empty the trash while the history cannot work", "refused, %d versions" % (waiting + 3), code == 409 and r["versions"] == waiting + 3 and r["can_go_on"], "%s %s" % (code, r))
    code, r = lab.api("POST", "/api/history/back")
    row("put the folder back", "on, and the 3 are kept", code == 200 and r["status"] == "on" and r["report"]["moved"] == 3, "%s %s" % (code, r))
    need(away(), "the history folder did not move")
    lab.ask("mac1", "replace", "/jfs/data/later still", 3, 1)
    token = lab.api("POST", "/api/trash/prepare", {"all": True})[1]["token"]
    first = lab.api("POST", "/api/trash/empty", {"token": token})
    code, r = lab.done(lab.api("POST", "/api/trash/empty", {"token": token, "anyway": True}))
    total = lab.api("GET", "/api/trash/list?limit=1")[1]["total"]
    row("empty it anyway", "0 entries", first[0] == 409 and code == 200 and total == 0, "%s %s" % (code, r))
    lab.api("POST", "/api/history/back")


def names(lab, engine="fuse", n=20):
    """The app writes the name of a file down when a program hides it."""
    lab.on("data")
    app(lab, engine)
    lab.app = engine == "fuse"
    top = "/data/names-" + engine
    got = lab.ask("app", "rules", "/vol%s/rules" % top, "/jfs%s/rules" % top)
    bad = {k: v for k, v in got.items() if v[0] != v[1]}
    row("%s: names that were written down" % engine, "%d right" % len(got), len(got) == 13 and not bad, bad or "13 right")
    with ThreadPoolExecutor(2) as pool:
        f = pool.submit(lab.ask, "app", "anytime", "/vol%s/any" % top, "/jfs%s/any" % top, 8, 10, 9)  # an upload starts about 5 s after the last write
        done = lab.ask("app", "programs", "/vol" + top, "/jfs" + top, n, ["shot.psd"])
        any_ = f.result()
    r = lab.run_pass()
    copies(lab, {"shot.psd": done["shot.psd"][:n]}, "%s: %d saves like Preview, the app writes the name down" % (engine, n), top)
    ino = lab.folder(top + "/any")
    files = {f["name"]: f["versions"] for f in lab.get("/api/history/list?folder=" + ino)["files"]}
    wrong = kept = 0
    for name, right in any_.items():
        paths = []
        for v in lab.versions(ino, name):
            code, x = lab.api("POST", "/api/history/restore", {"id": v["id"]})
            need(code == 200, "restore: %s %s" % (code, x))
            paths.append(x["restored_at"])
        shas = lab.ask("mac2", "shas", paths)
        kept += len(paths)
        wrong += sum(h not in right[:-1] for h in shas.values()) + len(paths) - len(set(shas.values()))
    row("%s: 72 files hidden before, during and after their upload" % engine, "0 wrong", not wrong and kept > 0 and set(files) == set(any_),
        "%d versions, %d wrong, %d without a name" % (kept, wrong, r["report"]["skipped"].get("hidden", 0)))


def direct(lab):
    """The same with an app that has no mount of the volume (JM_ENGINE=direct)."""
    names(lab, "direct")


def timed(lab):
    cpu, t = lab.redis_cpu(), time.time()
    r = lab.run_pass()
    took = time.time() - t
    return r, took, (lab.redis_cpu() - cpu) / took


def many(lab, n=10000):
    lab.on("data", "shared")
    lab.run_pass()  # else the Manager's own first one, a minute after its start, takes some of them
    before = lab.get("/api/history")["usage"]["versions"]
    lab.probe("mac1", "many", "/jfs/data/bulk", 9 * n, False)
    lab.probe("mac1", "many", "/jfs/data/bulk", 9 * n, True)
    lab.ask("mac1", "replace", "/jfs/shared/many", n, 1, 50)
    total = lab.api("GET", "/api/trash/list?limit=1")[1]["total"]
    r, took, busy = timed(lab)
    row("a pass that moves %d of %d entries" % (n, total), "under 60 s", took < 60 and r["report"]["moved"] == n and not r["report"].get("failed") and total >= 10 * n, "%.1f s, %s" % (took, {k: v for k, v in r["report"].items() if k != "root"}))
    row("Redis during that pass", "busy at most 50 %", busy <= 0.5, "%.0f %%" % (100 * busy))
    r2, took, busy = timed(lab)
    row("the next pass, with nothing to do", "0 moved", r2["report"]["moved"] == 0 and r2["usage"]["versions"] == before + n, "%.1f s, Redis busy %.0f %%, %s" % (took, 100 * busy, r2["usage"]))
    lab.ex("mac1", "rm -rf /jfs/shared/many")
    r, took, busy = timed(lab)
    row("a pass after `rm -rf` of %d project files" % n, "they wait in the trash", r["report"]["moved"] == 0 and r["report"]["waiting"] == n and took < 60, "%.1f s, Redis busy %.0f %%, %d waiting" % (took, 100 * busy, r["report"]["waiting"]))


def kill(lab, kills=20):
    lab.on("data", "shared")
    lab.run_pass()
    manager = lab.cid("juicemount-manager")
    top, want = "/jfs/shared/kill", []
    live, cut = {}, 0
    rnd = random.Random(23)
    # How long a pass takes here: the kills must come before its end.
    want += lab.ask("mac1", "replace", top + "/first", 40, 5, 4)
    t = time.time()
    lab.run_pass()
    took = time.time() - t
    for i in range(kills + 1):
        want += lab.ask("mac1", "replace", "%s/r%02d" % (top, i), 40, 5, 4)
        live = lab.ask("mac1", "state", top) if i == 0 else live
        with ThreadPoolExecutor(1) as pool:
            f = pool.submit(lab.api, "POST", "/api/history/run", None, 60)
            time.sleep(rnd.uniform(0.02, 0.7 * took))
            if i < kills:
                sh("docker", "kill", manager)
            else:  # Redis goes away in the last one
                lab.compose("kill", "redis")
                time.sleep(3)
                lab.compose("start", "redis")
            cut += f.result()[0] == 0
        if i < kills:
            sh("docker", "start", manager)
            lab.ready()
            lab.redis("DEL juicefarm:history:mover")  # as if the minute of the dead one's lock was over
    need(until(lambda: lab.api("GET", "/api/trash/list?limit=1")[0] == 200, 60), "Redis did not come back")
    time.sleep(2)
    done = until(lambda: next((r for r in [lab.run_pass()] if r["report"] and not r["report"].get("failed") and r["report"]["moved"] + r["report"]["waiting"] == 0 and r["next_at"] and not r["warnings"] and "Another" not in str(r)), None), 180, 3)
    have = lab.ask("mac1", "everywhere", top)
    lost, twice = [h for h in want if not have.get(h)], [h for h in want if have.get(h, 0) > 1]
    row("kill the Manager %d times, stop Redis once" % kills, "0 lost, 0 twice", cut >= kills * 0.7 and not (lost or twice), "%d answers cut off (a pass takes %.1f s); %d versions, %d lost, %d twice" % (cut, took, len(want), len(lost), len(twice)))
    kept = sum(len(lab.versions(lab.folder("/shared/kill/r%02d/d%02d" % (i, i % 4)), "f%05d.prproj" % (i % 4))) for i in range(kills + 1))
    row("the versions of one file of each round", "%d" % (5 * (kills + 1)), done and kept == 5 * (kills + 1), kept)
    now = lab.ask("mac1", "state", top)
    same = sum(now.get(p) == v for p, v in live.items())
    row("the live files of the first round", "0 changed", same == len(live) > 0, "%d of %d the same" % (same, len(live)))


def enforce(lab):
    lab.on("data")
    lab.ask("mac1", "replace", "/jfs/data/lease", 1, 1)
    lab.run_pass()
    v = lab.versions(lab.folder("/data/lease/d00"), "f00000.prproj")[0]
    code, r = lab.api("POST", "/api/leases/mode", {"mode": "enforce", "confirm": "enforce"})
    need(code == 200, "enforce: %s %s" % (code, r))
    time.sleep(6)  # the proxy reads its mode every 5 s
    lab.ex("mac1", "echo x > /jfs/data/lease/d00/mine")
    code, r = lab.api("POST", "/api/history/restore", {"id": v["id"]})
    row("restore into a project that a Mac is editing", "refused with its name", code == 409 and lab.macs[0]["name"] in str(r), "%s %s" % (code, r))
    for l in [l for l in lab.api("GET", "/api/leases")[1]["leases"] if l.get("holder")]:
        p = "ino:%s" % l["proj"]
        lab.api("POST", "/api/leases/break", {"project": p, "confirm": p})
    code, r = lab.api("POST", "/api/history/restore", {"id": v["id"]})
    row("and after it is free (leases enforced)", "a copy", code == 200, "%s %s" % (code, r))
    lab.ask("mac2", "replace", "/jfs/data/lease2", 20, 2)
    r = lab.run_pass()
    row("a pass while leases are enforced", "40 kept", r["report"]["moved"] == 40 and not r["report"].get("failed"), r["report"])


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--only", default=",".join(PARTS), help="parts to run: " + ",".join(PARTS))
    ap.add_argument("--subnet", default="10.241.79.0/24")
    ap.add_argument("--work", default=None, help="folder for the lab's data (a temporary one is made in it)")
    ap.add_argument("--upload", action="store_true", help="`programs` saves through JuiceMount's own server, not on a client mount")
    ap.add_argument("--keep", action="store_true", help="leave the stack running")
    args = ap.parse_args()
    parts = args.only.split(",")
    if "last" in parts and "saves" not in parts:
        ap.error("last needs saves before it")
    lab = Lab(pathlib.Path(tempfile.mkdtemp(prefix="jm-history-lab-", dir=args.work)), "jmhistory" + secrets.token_hex(3), args.subnet)
    lab.work.chmod(0o755)
    lab.upload = args.upload
    try:
        lab.up(["see"])  # builds the app's server too
        print("%4ds the stack is up" % (time.time() - trash.T0), flush=True)
        for p in PARTS:
            if p in parts:
                try:
                    globals()[p](lab)
                except (Exception, SystemExit) as e:
                    traceback.print_exc()
                    lab.logs()
                    row("part " + p, "runs to its end", False, str(e)[-200:])
    except BaseException:
        lab.logs()
        raise
    finally:
        if args.keep:
            print("kept: %s in %s" % (lab.name, lab.work))
        else:
            lab.down()
    print("%d of %d checks are right" % (sum(trash.rows), len(trash.rows)))
    sys.exit(0 if trash.rows and all(trash.rows) else 1)


if __name__ == "__main__":
    main()
