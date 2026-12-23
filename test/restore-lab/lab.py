#!/usr/bin/env python3
"""Restore lab: lose the metadata, load a dump, and check that every file is right.

Runs the stack of server/docker-compose.yml with two enrolled client mounts
("Macs") in private containers. Five parts: the restore of server/RESTORE.md
with old caches left in place (twice), the same with the proxy left running and
Redis emptied by FLUSHDB, garbage collection beside a stalled
upload, a Manager that starts with an empty state folder, and the Redis
commands of that page. Prints one line
per check; exit status 1 if any check is wrong. See README.md.

  JM_LAB_MANAGER_IMAGE=... JM_LAB_RESPPROXY_IMAGE=... test/restore-lab/lab.py
"""
import argparse
import datetime
import json
import os
import pathlib
import re
import secrets
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor

HERE = pathlib.Path(__file__).resolve().parent
REPO = HERE.parents[1]
STACK = ["redis", "respproxy", "minio", "minio-keys", "juicefs-init", "juicefs", "juicemount-manager"]
MIB = 1 << 20
rows = []
T0 = time.time()


def sh(*args, input=None, check=True, env=None):
    p = subprocess.run(args, input=input, capture_output=True, env={**os.environ, **(env or {})})
    if check and p.returncode:
        raise SystemExit("lab: %s failed (%d):\n%s" % (" ".join(args[:6]), p.returncode, p.stderr.decode()[-3000:]))
    return p


def row(what, want, got, detail=""):
    ok = want == got
    rows.append(ok)
    print("%4ds %-5s| %-88s| want %-16s| got %s%s" % (time.time() - T0, "ok" if ok else "WRONG", what, want, got, "  " + detail if detail else ""), flush=True)


def until(fn, timeout, every=0.2):
    """fn's first true value, or its last value after timeout seconds."""
    end = time.time() + timeout
    while True:
        v = fn()
        if v or time.time() > end:
            return v
        time.sleep(every)


def need(v, what):
    if not v:
        raise SystemExit("lab: " + what)
    return v


class Lab:
    def __init__(self, work, name, subnet):
        self.work, self.name, self.subnet = work, name, subnet
        self.admin = secrets.token_hex(24)
        self.macs = [{"id": str(uuid.uuid4()), "secret": secrets.token_hex(32), "name": ""} for _ in range(2)]

    # ---- the stack ----
    def compose(self, *args, **kw):
        return sh("docker", "compose", "-p", self.name, "--project-directory", str(self.work), "--env-file", str(self.work / "env"),
                  "-f", str(self.work / "docker-compose.yml"), "-f", str(self.work / "lab.yml"), "--profile", "*", *args, **kw)

    def cid(self, service):
        return "%s-%s-1" % (self.name, service)

    def ex(self, service, script, check=True, input=None):
        flags = ["-i"] if input is not None else []
        return sh("docker", "exec", *flags, self.cid(service), "sh", "-c", script, check=check, input=input)

    def out(self, service, script):
        return self.ex(service, script).stdout.decode()

    def root(self, script):
        """Run a shell command as root on the lab's data folder (/w)."""
        sh("docker", "run", "--rm", "-v", str(self.work) + ":/w", "--entrypoint", "sh", self.redis_image, "-ec", script)

    def write(self):
        w = self.work
        text = (REPO / "server/docker-compose.yml").read_text()
        self.redis_image = re.search(r"redis:7\S+@sha256:\S+", text).group(0)
        text = text.replace("/mnt/zSSD/juicemount/", str(w / "data") + "/").replace("/mnt/storage0/zpool", str(w / "import"))
        (w / "docker-compose.yml").write_text(text)
        for f in ("redis.conf", "redis.acl"):
            shutil.copy(REPO / "server" / f, w / f)
        shutil.copytree(REPO / "server/minio", w / "minio")
        for d in ("data", "import", "dump"):
            (w / d).mkdir()
        self.env = {k: secrets.token_hex(20) for k in (
            "JM_REDIS_PROXY_PASSWORD JM_PROXY_FARM_PASSWORD JM_PROXY_MANAGER_PASSWORD JM_PROXY_BG_PASSWORD "
            "JM_PROXY_WEBDAV_PASSWORD JM_PROXY_ADMIN_PASSWORD MINIO_ROOT_PASSWORD JM_OBJ_CLIENT_SECRET_KEY "
            "JM_OBJ_GC_SECRET_KEY").split()}
        self.env.update({k: "sha256:" + "0" * 64 for k in ("JM_RESPPROXY_DIGEST", "JM_MANAGER_DIGEST", "JM_FARM_DIGEST", "JM_FARM_RENDER_DIGEST")})
        self.env.update(JM_ADMIN_KEY=self.admin, JM_FARM_STORAGE_CAPACITY_BYTES="1000000000000")
        self.write_env()
        manager = os.environ.get("JM_LAB_MANAGER_IMAGE", self.name + "-manager")
        # A client mount, as a Mac runs it: its own login, the no-delete
        # object key and its own cache disk that outlives the mount.
        mac = lambda n: """
  mac%d:
    image: %s
    pull_policy: never
    init: true
    restart: on-failure  # the proxy may still be loading a new Mac
    cap_add: [SYS_ADMIN]
    devices: [/dev/fuse]
    security_opt: ["apparmor:unconfined"]
    environment: {META_PASSWORD: "${MAC%d_SECRET:-}", MINIO_ACCESS_KEY: jm-client, MINIO_SECRET_KEY: "${JM_OBJ_CLIENT_SECRET_KEY}"}
    volumes: [%s]
    entrypoint: [juicefs, mount, --no-usage-report, --no-bgjob, --cache-dir, /cache, "redis://${MAC%d_NAME:-}@respproxy:6379/1", /jfs]""" % (
            n, manager, n, json.dumps(str(w / "data" / ("mac%d-cache" % n)) + ":/cache"), n)
        (w / "lab.yml").write_text("""
networks: {default: {ipam: {config: [{subnet: %s}]}}}
services:
  redis: {healthcheck: {interval: 1s}}
  respproxy: {image: %s, pull_policy: never, ports: !reset [], healthcheck: {interval: 1s}}
  minio: {ports: !override ["127.0.0.1::9000"], healthcheck: {interval: 1s, start_period: 1s}}
  juicefs: {ports: !reset [], volumes: [%s]}
  juicemount-manager: {image: %s, pull_policy: never, ports: !override ["127.0.0.1::8080"]}
%s%s
""" % (self.subnet, os.environ.get("JM_LAB_RESPPROXY_IMAGE", self.name + "-respproxy"), ", ".join(json.dumps(str(w / a) + b) for a, b in (("dump", ":/dump"), ("data/bucket", ":/bucket:ro"))), manager, mac(1), mac(2)))

    def write_env(self):
        env = dict(self.env)
        for i, m in enumerate(self.macs, 1):
            env.update({"MAC%d_NAME" % i: m["name"], "MAC%d_SECRET" % i: m["secret"]})
        (self.work / "env").write_text("".join("%s=%s\n" % kv for kv in env.items()))

    def port(self, service, inside):
        return "http://" + need(until(lambda: sh("docker", "port", self.cid(service), inside, check=False).stdout.decode().split("\n")[0], 60), service + " has no port")

    def up(self):
        commit = sh("git", "-C", str(REPO), "rev-parse", "HEAD").stdout.decode().strip()
        builds = []
        for var, what in (("JM_LAB_MANAGER_IMAGE", "juicemount-manager"), ("JM_LAB_RESPPROXY_IMAGE", "respproxy")):
            if not os.environ.get(var):
                builds.append(["-t", "%s-%s" % (self.name, what.replace("juicemount-", "")), "-f", str(REPO / "server" / what / "Dockerfile"),
                               "--build-arg", "JM_VERSION=0.0.0", "--build-arg", "JM_COMMIT=" + commit, str(REPO)])
        with ThreadPoolExecutor(2) as pool:
            list(pool.map(lambda b: sh("docker", "build", "-q", *b), builds))
        self.write()
        self.compose("up", "-d", *STACK)
        self.ready()
        for m in self.macs:
            need(self.api("POST", "/api/principals/enroll", {"instance_id": m["id"], "host": "lab", "secret": m["secret"]})[0] == 202, "enroll failed")
        for p in self.api("GET", "/api/principals")[1]["principals"]:
            code, r = self.api("POST", "/api/principals/approve", {"name": p["name"]})
            need(code == 200, "approve failed: %s" % r)
            next(m for m in self.macs if m["id"].replace("-", "").startswith(p["name"][4:]))["name"] = p["name"]
        self.write_env()
        self.mounts()

    def ready(self):
        self.base, self.s3 = self.port("juicemount-manager", "8080/tcp"), self.port("minio", "9000/tcp")
        need(until(lambda: self.api("GET", "/api/principals")[0] == 200, 90), "the Manager did not start")
        need(until(lambda: self.mounted("juicefs") and self.ex("juicefs", "test -d /jfs/data", check=False).returncode == 0, 90), "the volume did not mount")

    def mounted(self, service):
        return self.ex(service, "mountpoint -q /jfs", check=False).returncode == 0

    def mounts(self, *which):
        """(Re)start the client mounts: a new session, an empty page cache, the old cache disk."""
        which = which or ("mac1", "mac2")
        self.compose("up", "-d", "--force-recreate", "--no-deps", "--timeout", "2", *which)
        for m in which:
            need(until(lambda: self.mounted(m), 60), m + " did not mount: " + sh("docker", "logs", self.cid(m), check=False).stderr.decode()[-800:])

    def down(self):
        sh("docker", "unpause", self.cid("mac1"), check=False)
        self.compose("down", "-v", "--timeout", "1", check=False)
        self.root("rm -rf /w/*")
        for i in ("manager", "respproxy"):
            sh("docker", "image", "rm", "-f", "%s-%s" % (self.name, i), check=False)
        shutil.rmtree(self.work, ignore_errors=True)

    def api(self, method, path, body=None):
        req = urllib.request.Request(self.base + path, method=method, data=None if body is None else json.dumps(body).encode(),
                                     headers={"X-JuiceMount-Admin-Key": self.admin})
        try:
            with urllib.request.urlopen(req, timeout=60) as r:
                code, data = r.status, r.read()
        except urllib.error.HTTPError as e:
            code, data = e.code, e.read()
        except OSError:
            return 0, None
        try:
            return code, json.loads(data)
        except ValueError:
            return code, data.decode(errors="replace")

    # ---- files ----
    def make(self, folder, sizes):
        """Mac 1 writes random files; {path: {sha, ino, blocks}}."""
        self.ex("mac1", "mkdir -p /jfs/data/%s; cd /jfs/data/%s; for f in %s; do head -c ${f#*:} /dev/urandom > ${f%%:*}; done; sync" % (
            folder, folder, " ".join("%s:%d" % nv for nv in sizes.items())))
        paths = ["data/%s/%s" % (folder, n) for n in sizes]
        shas = self.read("mac1", paths)
        inos = dict(reversed(line.split(" ", 1)) for line in self.out("mac1", "cd /jfs; stat -c '%%i %%n' %s" % " ".join(paths)).splitlines())
        # Each block of a file is named <slice number>_<index>_<size>.
        info = self.out("mac1", "cd /jfs; echo %s | xargs -n1 -P8 sh -c 'i=$(juicefs info $0); printf \"== %%s\\n%%s\\n\" $0 \"$i\"'" % " ".join(paths))
        slices = {part.split("\n")[0]: set(re.findall(r"chunks/\d+/\d+/(\d+)_", part)) for part in info.split("== ")[1:]}
        return {p: {"sha": shas[p], "ino": inos[p], "slices": need(slices[p], "no slices for " + p)} for p in paths}

    def read(self, service, paths):
        p = self.ex(service, "cd /jfs; sha256sum %s" % " ".join(paths), check=False)
        return {line[66:]: line[:64] for line in p.stdout.decode().splitlines()}

    def cached(self, service, files):
        """How many of the files (1 MiB each, one block) are not in the service's cache folder on disk."""
        folder = {"juicefs": "/jfs-cache", "mac2": "/cache"}[service]
        have = {n.split("_")[0] for n in self.out(service, "find %s -path '*/raw/*' -name '*_*_*' -type f -exec basename {} ';'" % folder).split()}
        return sum(not f["slices"] <= have for f in files.values())

    def need_cached(self, files, when):
        """Without the old blocks in both caches the read rows could not show a wrong number."""
        for s in ("juicefs", "mac2"):
            need(until(lambda: self.cached(s, files) == 0, 20), "%s: %d of %d lost files are not in the cache of %s, so the read rows prove nothing (is the disk more than 90 %% full?)" % (
                when, self.cached(s, files), len(files), s))

    def right(self, service, files):
        got = self.read(service, list(files))
        return "%d of %d right" % (sum(got.get(p) == f["sha"] for p, f in files.items()), len(files))

    # ---- server/RESTORE.md, "Restore the metadata", steps 1 to 5 ----
    def dump(self):
        self.ex("juicefs", 'META_PASSWORD="$JM_PROXY_BG_PASSWORD" juicefs dump "$JM_META_BG" /dump/dump.json.gz')

    def restore(self, wrong_order=False):
        self.compose("stop", "--timeout", "2", "mac1", "mac2", "juicemount-manager", "juicefs", *([] if wrong_order else ["respproxy"]))
        if wrong_order:
            self.out("redis", 'REDISCLI_AUTH="$(cat /run/jm-redis/admin.pass)" redis-cli --user jm-admin -n 1 FLUSHDB')
        else:
            self.compose("stop", "redis")
            self.root("L=/w/data/redis/lost-$(date +%s); mkdir $L; find /w/data/redis -mindepth 1 -maxdepth 1 ! -name 'lost-*' -exec mv -t $L {} +")
            self.compose("up", "-d", "--wait", "redis")
        password = self.ex("redis", "cat /run/jm-redis/admin.pass").stdout
        sh("docker", "run", "--rm", "-i", "--network", "container:" + self.cid("redis"), "--entrypoint", "sh", "-v", str(self.work / "dump") + ":/dump:ro",
           os.environ.get("JM_LAB_MANAGER_IMAGE", self.name + "-manager"), "-c",
           'META_PASSWORD="$(cat)" exec juicefs load redis://jm-admin@127.0.0.1:6379/1 /dump/dump.json.gz', input=password)
        # The caches stay: the numbers alone must keep old bytes out of new files.
        self.compose("up", "-d", *STACK)
        self.ready()
        self.mounts()

    # ---- the object store ----
    def object(self, method, key, data=None, age=None):
        """One signed request as the store's root; age sets the object's date in the past."""
        cfg = 'user = "%s:%s"\n' % ("juicemount", self.env["MINIO_ROOT_PASSWORD"])
        args = ["curl", "-sS", "-f", "-K", "-", "--aws-sigv4", "aws:amz:us-east-1:s3", "-X", method, self.s3 + "/zpool/zpool/" + key]
        if age is not None:
            when = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(seconds=age)
            args += ["-H", "X-Minio-Source-Replication-Request: true", "-H", "X-Minio-Source-Mtime: " + when.strftime("%Y-%m-%dT%H:%M:%S.000000000Z")]
        if data is not None:
            f = self.work / "object"
            f.write_bytes(data)
            args += ["--data-binary", "@" + str(f), "-H", "Content-Type: application/octet-stream"]
        return sh(*args, input=cfg.encode()).stdout

    def objects(self):
        """Every block in the bucket, by its name."""
        return {line.rsplit("/", 1)[1]: line[2:] for line in
                self.out("juicefs", "cd /bucket/zpool/zpool && find ./chunks -name '*_*_*' -type d 2>/dev/null; true").splitlines()}

    def gc(self, query):
        code, r = self.api("POST", "/api/maintenance/gc" + query)
        need(code == 202, "gc was refused: %s" % r)
        return until(lambda: (lambda s: s if s["state"] in ("done", "error") else None)(self.api("GET", "/api/maintenance/gc")[1]), 60)

    def table_macs(self):
        """The Macs that the proxy lets in."""
        return sum(p["kind"] == "mac" for p in json.loads(self.out("respproxy", "cat /etc/jm-respproxy/principals.json"))["principals"])


def restore_part(lab, rounds=(1, 2), wrong_order=False):
    base = lab.make("old", {**{"a%d.bin" % i: MIB for i in range(6)}, "big.bin": 9 * MIB, "small.txt": 100})
    lab.dump()
    lost = {}
    want = dict(base)
    for n in rounds:
        title = "FLUSHDB and load under a running proxy" if wrong_order else "restore %d" % n
        # Work after the dump: a new client session takes a new batch of
        # numbers. The server and both Macs hold the blocks in their caches.
        lab.mounts("mac1")
        lost.update(lab.make("lost%d" % n, {"l%02d.bin" % i: MIB for i in range(30)}))
        for s in ("juicefs", "mac2"):
            need(lab.right(s, {p: f for p, f in lost.items() if "lost%d/" % n in p}).startswith("30 of 30"), "the lost files were not read back")
        lab.need_cached(lost, "before the restore")
        lab.restore(wrong_order)
        lab.need_cached(lost, "after the restore")
        first = lab.make("new%d" % n, {"first.bin": MIB})
        lab.mounts("mac1")
        new = {**first, **lab.make("new%d" % n, {"n%02d.bin" % i: MIB for i in range(40)})}
        row(title + ": slice numbers used twice", "0",
            str(len(set().union(*(f["slices"] for f in lost.values())) & set().union(*(f["slices"] for f in new.values())))))
        row(title + ": inode numbers used twice", "0", str(len({f["ino"] for f in lost.values()} & {f["ino"] for f in new.values()})))
        want = {**base, **new}
        for s, who in (("juicefs", "server mount"), ("mac2", "second Mac")):
            row("%s: files read by the %s, old cache kept" % (title, who), "%d of %d right" % (len(want), len(want)), lab.right(s, want))
        # Everything after the dump is lost again in the second round.
        lost.update(new)
    print("      next slice number in Redis: %s" % lab.out("redis", 'REDISCLI_AUTH="$(cat /run/jm-redis/admin.pass)" redis-cli --user jm-admin -n 1 GET nextchunk').strip())


def gc_part(lab):
    before = set(lab.objects())
    # A laptop writes 9 MiB: two full blocks go up at once, the rest and the
    # commit wait. Then it sleeps.
    lab.ex("mac1", "head -c 9437184 /dev/urandom > /root/src")
    sh("docker", "exec", "-d", lab.cid("mac1"), "sh", "-c",
       "(cat /root/src; while [ ! -e /root/go ]; do sleep 0.1; done) | cat > /jfs/data/stalled.bin; touch /root/finished")
    new = lambda: {k: v for k, v in lab.objects().items() if k not in before}
    need(until(lambda: len(new()) >= 2, 20, every=0.05), "the upload did not start")
    sh("docker", "pause", lab.cid("mac1"))
    stalled = new()
    row("the upload is stalled: blocks in the bucket, no commit", "2 blocks", "%d blocks" % len(stalled))
    # Two hours pass for those blocks. A block without an owner is 8 days old.
    for path in stalled.values():
        lab.object("PUT", path, lab.object("GET", path), age=2 * 3600)
    orphan = "chunks/9999/9999999/9999999999_0_4"
    lab.object("PUT", orphan, b"junk", age=8 * 86400)

    r = lab.gc("")
    have = lab.objects()
    row("GC without a choice (dry run): old block without an owner", "kept", "kept" if "9999999999_0_4" in have else "deleted", (r or {}).get("error", ""))
    r = lab.gc("?dry_run=false")
    have = lab.objects()
    row("GC: old block without an owner", "deleted", "kept" if "9999999999_0_4" in have else "deleted", (r or {}).get("error", ""))
    row("GC: blocks of the stalled upload, 2 hours old", "2 kept", "%d kept" % len(set(stalled) & set(have)))
    # The same by hand, in the two containers that have a juicefs.
    for s, script in (("juicefs", 'META_PASSWORD="$JM_PROXY_BG_PASSWORD" MINIO_ACCESS_KEY="$JM_OBJ_GC_ACCESS_KEY" MINIO_SECRET_KEY="$JM_OBJ_GC_SECRET_KEY" juicefs gc --delete "$JM_META_BG"'),
                      ("juicemount-manager", 'META_PASSWORD="$JM_META_BG_PASSWORD" MINIO_ACCESS_KEY="$JM_OBJ_GC_ACCESS_KEY" MINIO_SECRET_KEY="$JM_OBJ_GC_SECRET_KEY" juicefs gc --delete redis://bg@respproxy:6379/1')):
        lab.object("PUT", orphan, b"junk", age=8 * 86400)
        lab.ex(s, script)
        have = lab.objects()
        row("gc --delete by hand in %s: old, 2 hours old" % s, "deleted, 2 kept", "%s, %d kept" % ("kept" if "9999999999_0_4" in have else "deleted", len(set(stalled) & set(have))))
    # The laptop wakes up and finishes the file.
    sh("docker", "unpause", lab.cid("mac1"))
    lab.ex("mac1", "touch /root/go")
    need(until(lambda: lab.ex("mac1", "test -e /root/finished", check=False).returncode == 0, 60), "the stalled upload did not finish")
    sha = lab.out("mac1", "sha256sum /root/src")[:64]
    lab.root("rm -rf /w/data/cache/* /w/data/mac2-cache/*")
    lab.mounts("mac2")
    got = lab.read("mac2", ["data/stalled.bin"]).get("data/stalled.bin")
    row("the file of the stalled upload, read by another Mac", "right", "right" if got == sha else "read error" if not got else "wrong bytes")


def state_part(lab):
    row("Macs in the proxy's list before", "2", str(lab.table_macs()))
    lab.compose("stop", "juicemount-manager")
    lab.root("mv /w/data/manager-state /w/data/manager-state.away; mkdir /w/data/manager-state")
    lab.compose("start", "juicemount-manager")
    name = lab.cid("juicemount-manager")

    def settled():
        if int(sh("docker", "inspect", "-f", "{{.RestartCount}}", name).stdout) > 0:
            return "stops"
        lab.base = "http://" + (sh("docker", "port", name, "8080/tcp", check=False).stdout.decode().split("\n")[0] or "127.0.0.1:1")
        return "runs" if lab.api("GET", "/api/principals")[0] == 200 else None

    row("Manager with an empty state folder", "stops", str(until(settled, 60)))
    row("Macs in the proxy's list", "2", str(lab.table_macs()))
    row("files written to the empty folder", "0", str(len(os.listdir(lab.work / "data/manager-state")) if os.access(lab.work / "data/manager-state", os.R_OK) else "?"))
    log = sh("docker", "logs", "--tail", "1", name)
    text = (log.stdout + log.stderr).decode()
    row("the log names the two folders on the NAS", "yes", "yes" if "<data>/manager-state" in text and "<data>/respproxy/principals.json" in text else "no")
    print("      last log line: " + (log.stdout + log.stderr).decode().strip())
    lab.compose("restart", "--timeout", "5", "respproxy")
    lab.compose("up", "-d", "--wait", "--no-deps", "respproxy")
    lab.compose("stop", "--timeout", "5", "mac2")
    lab.compose("up", "-d", "--no-deps", "mac2")
    row("a Mac connects again", "yes", "yes" if until(lambda: lab.mounted("mac2"), 15) else "no")
    lab.compose("stop", "juicemount-manager")
    lab.root("rm -rf /w/data/manager-state; mv /w/data/manager-state.away /w/data/manager-state")
    lab.compose("start", "juicemount-manager")
    lab.ready()
    row("folder put back: Macs in the Manager", "2", str(sum(p["status"] == "approved" for p in lab.api("GET", "/api/principals")[1]["principals"])))
    row("folder put back: Macs in the proxy's list", "2", str(lab.table_macs()))


def rollback_part(lab):
    """The commands that server/RESTORE.md gives for Redis, on the real login rules."""
    login = 'export REDISCLI_AUTH="$(cat /run/jm-redis/admin.pass)"\n'
    counters = lambda: [int(n) for n in lab.out("redis", login + "redis-cli --user jm-admin -n 1 MGET nextchunk nextinode nextsession").split()]
    lab.make("some", {"a.bin": MIB})
    before = counters()
    # "<data>/redis put back from a snapshot or a copy"
    lab.compose("stop", "--timeout", "2", "respproxy")
    lab.out("redis", login + "redis-cli --user jm-admin -n 1 DEL jmproxy:v1:last_run_id")
    lab.compose("up", "-d", "--wait", "--no-deps", "respproxy")
    moved = until(lambda: min(a - b for a, b in zip(counters(), before)) > 10**12, 20)
    row("Redis folder rolled back, marker deleted: counters moved", "yes", "yes" if moved else "no", str(counters()))
    log = lab.compose("logs", "respproxy").stdout.decode()
    row("RESTORE.md's log line is there", "yes", "yes" if any("crash fence" in line and "bumped 3 existing counter(s)" in line for line in log.splitlines()) else "no")
    # Step 6, for a proxy that does not do it.
    before = counters()
    lab.out("redis", login + "for k in nextchunk nextinode nextsession; do\n  redis-cli --user jm-admin -n 1 INCRBY $k 1000000000000; done")
    row("counters moved by hand", "yes", "yes" if min(a - b for a, b in zip(counters(), before)) >= 10**12 else "no")
    lab.mounts()
    files = lab.make("after", {"b.bin": MIB})
    row("a file written after that, read by the second Mac", "1 of 1 right", lab.right("mac2", files))


def wrong_order_part(lab):
    restore_part(lab, rounds=(1,), wrong_order=True)


PARTS = {"restore": restore_part, "wrong-order": wrong_order_part, "gc": gc_part, "state": state_part, "rollback": rollback_part}


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--keep", action="store_true", help="leave the containers and the work folder")
    ap.add_argument("--subnet", default=os.environ.get("JM_LAB_SUBNET", "10.213.9.0/24"))
    ap.add_argument("--parts", default="restore,gc,state,rollback,wrong-order", help="comma list of " + ", ".join(PARTS))
    a = ap.parse_args()
    name = os.environ.get("JM_LAB_PROJECT", "jm-restore-lab-%d" % os.getpid())
    lab = Lab(pathlib.Path(tempfile.mkdtemp(prefix="jm-restore-lab.")).resolve(), name, a.subnet)
    try:
        lab.up()
        for p in a.parts.split(","):
            PARTS[p](lab)
    finally:
        if a.keep:
            print("lab: kept project %s, work folder %s" % (name, lab.work))
        else:
            lab.down()
    print("%d checks, %d wrong" % (len(rows), rows.count(False)))
    sys.exit(0 if rows and all(rows) else 1)


if __name__ == "__main__":
    main()
