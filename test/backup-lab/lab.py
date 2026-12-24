#!/usr/bin/env python3
"""Backup lab: back up a JuiceMount volume to every destination kind and get it back.

Runs the stack of server/docker-compose.yml (Redis, proxy, object store, mount,
Manager) beside real destination servers, all in private containers, and drives
the Manager only through its HTTP API. Prints one line per check; exit status 1
if any check is wrong. See README.md.

  JM_LAB_MANAGER_IMAGE=... JM_LAB_RESPPROXY_IMAGE=... test/backup-lab/lab.py
"""
import argparse
import base64
import hashlib
import json
import os
import pathlib
import re
import secrets
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor

HERE = pathlib.Path(__file__).resolve().parent
REPO = HERE.parents[1]
KINDS = ["s3", "b2", "sftp", "webdav", "file", "jfs"]
WITH_LOGIN = ["s3", "b2", "sftp", "webdav"]
SRC = "/jfs/data/proj"
SERVICES = ["redis", "respproxy", "minio", "minio-keys", "juicefs-init", "juicefs", "juicemount-manager",
            "offsite-s3", "offsite-b2", "offsite-sftp", "offsite-webdav", "offsite-redis"]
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
    print("%4ds %-5s| %-56s| want %-27s| got %s%s" % (time.time() - T0, "ok" if ok else "WRONG", what, want, got, "  " + detail if detail else ""), flush=True)
    return ok


def until(fn, timeout, every=0.2):
    """fn's first true value, or its last value after timeout seconds."""
    end = time.time() + timeout
    while True:
        v = fn()
        if v or time.time() > end:
            return v
        time.sleep(every)


class Lab:
    def __init__(self, work, name, subnet):
        self.work, self.name, self.subnet = work, name, subnet
        self.answers, self.argv = [], set()
        self.stop = threading.Event()
        rnd = secrets.token_hex
        # Logins with characters that a URL or a shell would change.
        self.login = {
            "s3": ("labs3user", "S3+/" + rnd(16)),
            "b2": ("labb2user", "B2+/" + rnd(16)),
            "sftp": ("labsftp", "p@ss:/%41+&#? " + rnd(12)),
            "webdav": ("dav user@lab", "d:v@/%41+&#? " + rnd(12)),
        }
        self.redis2 = rnd(20)
        self.admin = rnd(24)

    # ---- the stack ----
    def compose(self, *args, **kw):
        return sh("docker", "compose", "-p", self.name, "--project-directory", str(self.work), "--env-file", str(self.work / "env"),
                  "-f", str(self.work / "docker-compose.yml"), "-f", str(self.work / "lab.yml"), "--profile", "*", *args, **kw)

    def cid(self, service):
        return "%s-%s-1" % (self.name, service)

    def write(self):
        w = self.work
        text = (REPO / "server/docker-compose.yml").read_text()
        text = text.replace("/mnt/zSSD/juicemount/", str(w / "data") + "/").replace("/mnt/storage0/zpool", str(w / "import"))
        (w / "docker-compose.yml").write_text(text)
        for f in ("redis.conf", "redis.acl"):
            shutil.copy(REPO / "server" / f, w / f)
        shutil.copytree(REPO / "server/minio", w / "minio")
        for d in ("data", "import", "certs", "s3certs"):
            (w / d).mkdir()
        hexkey = lambda: secrets.token_hex(20)
        env = {k: hexkey() for k in (
            "JM_REDIS_PROXY_PASSWORD JM_PROXY_FARM_PASSWORD JM_PROXY_MANAGER_PASSWORD JM_PROXY_BG_PASSWORD "
            "JM_PROXY_WEBDAV_PASSWORD JM_PROXY_ADMIN_PASSWORD MINIO_ROOT_PASSWORD JM_OBJ_CLIENT_SECRET_KEY "
            "JM_OBJ_GC_SECRET_KEY").split()}
        env.update({k: "sha256:" + "0" * 64 for k in ("JM_RESPPROXY_DIGEST", "JM_MANAGER_DIGEST", "JM_FARM_DIGEST", "JM_FARM_RENDER_DIGEST")})
        env.update(JM_ADMIN_KEY=self.admin, JM_FARM_STORAGE_CAPACITY_BYTES="1000000000000")
        self.env = env
        (w / "env").write_text("".join("%s=%s\n" % kv for kv in env.items()))
        sh("ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-C", "lab", "-f", str(w / "sshkey"))
        q = json.dumps
        silo = re.search(r"pgsty/silo:\S+", text).group(0)
        redis = re.search(r"redis:7\S+@sha256:\S+", text).group(0)
        esc = lambda s: q(s.replace("$", "$$"))
        s3 = lambda kind, tls: """
  offsite-%s:
    image: %s
    command: server /data%s
    environment: {MINIO_ROOT_USER: labroot, MINIO_ROOT_PASSWORD: %s}
    networks: {default: {aliases: [%s]}}
    %s""" % (kind, silo, " --certs-dir /certs" if tls else "", q(env["MINIO_ROOT_PASSWORD"]),
             "s3.lab.test" if tls else "s3.us-west-002.b2.lab.test", "volumes: [%s]" % q(str(w / "s3certs") + ":/certs:ro") if tls else "")
        server = lambda kind, extra: """
  offsite-%s:
    image: %s-servers
    command: %s
    environment: {LAB_USER: %s, LAB_PASSWORD: %s%s}
    volumes: [%s]
    tmpfs: ["%s:size=4m,mode=1777"]
    networks: {default: {aliases: [%s]}}""" % (kind, self.name, kind, q(self.login[kind][0]), esc(self.login[kind][1]), extra,
                                               q(str(w / "certs") + ":/certs:ro"), "/dav/files/full" if kind == "webdav" else "/full", "dav.lab.test" if kind == "webdav" else "sftp.lab.test")
        (w / "lab.yml").write_text("""
networks: {default: {ipam: {config: [{subnet: %s}]}}}
services:
  redis: {healthcheck: {interval: 1s}}
  respproxy: {image: %s, pull_policy: never, ports: !reset [], healthcheck: {interval: 1s}}
  minio: {ports: !reset [], healthcheck: {interval: 1s, start_period: 1s}}
  juicefs: {ports: !reset []}
  juicemount-manager:
    image: %s
    pull_policy: never
    ports: !override ["127.0.0.1::8080"]
    environment: {SSL_CERT_FILE: /lab-certs/ca.crt}
    volumes: [%s]
%s%s%s%s
  offsite-redis: {image: %s, command: "redis-server --save '' --requirepass %s"}
""" % (self.subnet, os.environ.get("JM_LAB_RESPPROXY_IMAGE", self.name + "-respproxy"),
       os.environ.get("JM_LAB_MANAGER_IMAGE", self.name + "-manager"),
       q(str(w / "certs") + ":/lab-certs:ro"), s3("s3", True), s3("b2", False),
       server("sftp", ", LAB_PUBKEY: " + q((w / "sshkey.pub").read_text().strip())), server("webdav", ""), redis, self.redis2))

    def up(self):
        commit = sh("git", "-C", str(REPO), "rev-parse", "HEAD").stdout.decode().strip()
        builds = [["-t", self.name + "-servers", "-f", str(HERE / "servers.Dockerfile"), str(HERE)]]
        for var, what in (("JM_LAB_MANAGER_IMAGE", "juicemount-manager"), ("JM_LAB_RESPPROXY_IMAGE", "respproxy")):
            if not os.environ.get(var):
                builds.append(["-t", "%s-%s" % (self.name, what.replace("juicemount-", "")), "-f", str(REPO / "server" / what / "Dockerfile"),
                               "--build-arg", "JM_VERSION=0.0.0", "--build-arg", "JM_COMMIT=" + commit, str(REPO)])
        with ThreadPoolExecutor(3) as ex:
            list(ex.map(lambda b: sh("docker", "build", "-q", *b), builds))
        self.write()
        sh("docker", "run", "--rm", "-v", str(self.work / "certs") + ":/certs", self.name + "-servers", "certs")
        for f in ("public.crt", "private.key"):
            shutil.copy(self.work / "certs" / f, self.work / "s3certs" / f)
        self.compose("up", "-d", *SERVICES)
        port = lambda: sh("docker", "port", self.cid("juicemount-manager"), "8080/tcp", check=False).stdout.decode().split("\n")[0]
        self.base = "http://" + until(port, 60)
        if not until(lambda: self.api("GET", "/api/sources")[0] == 200, 90):
            raise SystemExit("lab: the Manager did not start")
        healthy = lambda: sh("docker", "exec", self.cid("juicefs"), "sh", "-c", "mountpoint -q /jfs && test -d /jfs/data", check=False).returncode == 0
        if not until(healthy, 90):
            raise SystemExit("lab: the volume did not mount")
        with ThreadPoolExecutor(3) as ex:
            list(ex.map(lambda f: f(), [lambda: self.bucket("s3"), lambda: self.bucket("b2")]))
        # A second JuiceFS volume with the same name as the first one: the
        # default name of every install. Its object key is in its own settings.
        self.jfs2 = "redis://:%s@offsite-redis:6379/1" % self.redis2
        self.manager_exec("juicefs", "format", "--storage", "minio", "--bucket", "http://offsite-b2:9000/second",
                          "redis://offsite-redis:6379/1", "zpool", env={"META_PASSWORD": self.redis2, "ACCESS_KEY": "labroot", "SECRET_KEY": self.env["MINIO_ROOT_PASSWORD"]})

    def bucket(self, kind):
        user, pw = self.login[kind]
        url = "https://127.0.0.1:9000" if kind == "s3" else "http://127.0.0.1:9000"
        script = """set -e; export MC_CONFIG_DIR=/tmp/mc; m="mc --insecure"
for i in $(seq 1 100); do $m alias set l %s labroot "$MINIO_ROOT_PASSWORD" >/dev/null 2>&1 && break; sleep 0.3; done
$m mb -p l/backup l/second >/dev/null; $m admin user add l "$U" "$P" >/dev/null; $m admin policy attach l readwrite --user "$U" >/dev/null""" % url
        sh("docker", "exec", "-e", "U", "-e", "P", self.cid("offsite-" + kind), "bash", "-c", script, env={"U": user, "P": pw})

    def manager_exec(self, *args, env=None, check=True):
        env = env or {}
        flags = [x for k in env for x in ("-e", k)]
        return sh("docker", "exec", *flags, self.cid("juicemount-manager"), *args, env=env, check=check)

    def down(self):
        self.stop.set()
        self.compose("down", "-v", "--timeout", "1", check=False)
        sh("docker", "run", "--rm", "-v", str(self.work) + ":/w", "--entrypoint", "sh", self.name + "-servers", "-c", "rm -rf /w/*", check=False)
        for i in ("servers", "manager", "respproxy"):
            sh("docker", "image", "rm", "-f", "%s-%s" % (self.name, i), check=False)
        shutil.rmtree(self.work, ignore_errors=True)

    # ---- the Manager API ----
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
        self.answers.append(data)
        try:
            return code, json.loads(data)
        except ValueError:
            return code, data.decode(errors="replace")

    def config(self, kind, wrong=False):
        user, pw = self.login.get(kind, ("", ""))
        pw = pw[:-6] + "zzzzzz" if wrong else pw
        return {
            "s3": {"endpoint": "https://s3.lab.test:9000", "bucket": "backup", "access_key": user, "secret_key": pw},
            "b2": {"endpoint": "http://s3.us-west-002.b2.lab.test:9000", "bucket": "backup", "access_key": user, "secret_key": pw},
            "sftp": {"host": "sftp.lab.test", "port": "2222", "user": user, "password": pw, "path": "/home/labsftp/vault"},
            "sftp-key": {"host": "sftp.lab.test", "port": "2222", "user": "labsftp", "private_key": (self.work / "sshkey").read_text()},
            "webdav": {"endpoint": "https://dav.lab.test:8443/files", "user": user, "password": pw},
            "file": {"path": "/backups/lab"},
            "jfs": {"meta_url": self.jfs2, "volume": "zpool"},
        }[kind]

    def destination(self, name, kind, cfg):
        code, r = self.api("POST", "/api/destinations", {"name": name, "kind": kind, "config": cfg})
        if code >= 300:
            return "refused: %s" % str(r).strip()
        return self.test(name)

    def test(self, name):
        code, r = self.api("POST", "/api/destinations/%s/test" % name)
        if code == 200 and r.get("host_key_confirmation_required"):
            self.api("POST", "/api/destinations/%s/host-key" % name, {"host_key": r["host_key"], "fingerprint": r["host_key_fingerprint"]})
            code, r = self.api("POST", "/api/destinations/%s/test" % name)
        return "ok" if code == 200 and r.get("ok") else "failed: %s" % str(r).strip()[:160]

    def schedule(self, name, dest, source=SRC, path="nightly", **options):
        code, r = self.api("POST", "/api/schedules", {
            "name": name, "source": {"path": source, "direction": "out"}, "destination": {"name": dest, "path": path},
            "options": {"preserve_structure": True, "threads": 4, **options}, "cron": "0 2 * * *"})
        return "ok" if code < 300 else "refused: %s" % str(r).strip()[:160]

    def item(self, name):
        _, r = self.api("GET", "/api/schedules")
        return next((s for s in (r or {}).get("schedules", []) if s["name"] == name), {})

    def run(self, name):
        code, r = self.api("POST", "/api/schedules/%s/run" % name)
        return r["job_id"] if code == 202 else None

    def job_end(self, job, timeout=60):
        def ended():
            _, j = self.api("GET", "/api/jobs/" + job)
            return j if isinstance(j, dict) and j.get("state") in ("done", "error", "canceled") else None
        return until(ended, timeout) or {}

    def history(self, name, job):
        """The history row of job, once it says more than "running" (at most 5 s)."""
        def ended():
            h = next((h for h in self.item(name).get("history", []) if h["job_id"] == job), None)
            return h if h and h["state"] != "running" else None
        return until(ended, 5) or {"state": "running"}

    def backup(self, name, timeout=60):
        """Run a schedule once. Its end state in the history the UI shows."""
        job = self.run(name)
        if not job:
            return "not started", {}
        end = self.job_end(job, timeout)
        return self.history(name, job)["state"], end

    # ---- files ----
    def write_volume(self, folder, files):
        """Put {path: (bytes, mtime or None)} into the volume through the mount."""
        d = pathlib.Path(tempfile.mkdtemp(dir=self.work))
        for name, (data, mtime) in files.items():
            p = d / name
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_bytes(data)
            if mtime:
                os.utime(p, (mtime, mtime))
        tar = sh("tar", "-C", str(d), "-c", ".").stdout
        dst = "/jfs" + folder[len("/jfs"):]
        sh("docker", "exec", "-i", self.cid("juicefs"), "sh", "-ec", 'mkdir -p "$1" && tar -x --no-same-owner -C "$1" && sync', "sh", dst, input=tar)
        shutil.rmtree(d)

    def dump(self):
        """The mount writes its first metadata dump after 30 minutes or more; write one now, the same way."""
        name = time.strftime("dump-%Y-%m-%d-%H%M%S.json.gz", time.gmtime())
        sh("docker", "exec", self.cid("juicefs"), "sh", "-ec", """mkdir -p /root/d; export MINIO_ACCESS_KEY="$JM_OBJ_GC_ACCESS_KEY" MINIO_SECRET_KEY="$JM_OBJ_GC_SECRET_KEY"
META_PASSWORD="$JM_PROXY_BG_PASSWORD" juicefs dump "$JM_META_BG" /root/d/%s
juicefs sync /root/d/ minio://minio:9000/zpool/zpool/meta/""" % name)
        return name

    def dumps_at(self, kind, path):
        """server/RESTORE.md: the metadata dumps that a backup left at the destination."""
        return sorted(self.restore(kind, path + "/.juicemount-metadata", flags=()))

    def restore(self, kind, path="nightly", dest=None, flags=("--exclude", ".juicemount-metadata/")):
        """server/RESTORE.md, "Get files back from a backup": juicefs sync into an empty folder."""
        user, pw = self.login.get(kind, ("", ""))
        out = "/backups/restored/%s-%s" % (dest or kind, secrets.token_hex(3))
        q = urllib.parse.quote_plus
        uri, more, env = {
            "s3": ("s3://backup.s3.lab.test:9000/", [], {"AWS_ACCESS_KEY_ID": user, "AWS_SECRET_ACCESS_KEY": pw}),
            "b2": ("s3://backup.s3.us-west-002.b2.lab.test:9000/", ["--no-https"], {"AWS_ACCESS_KEY_ID": user, "AWS_SECRET_ACCESS_KEY": pw}),
            "sftp": ("sftp://%s@sftp.lab.test:2222:/home/labsftp/vault/" % q(user), [], {"JM_SYNC_PASSWORD": pw}),
            "webdav": ("webdav://dav.lab.test:8443/files/", [], {"JM_SYNC_USER": user, "JM_SYNC_PASSWORD": pw}),
            "file": ("file:///backups/lab/", [], {}),
            "jfs": ("jfs://second/", [], {"second": self.jfs2}),
        }[kind]
        p = self.manager_exec("juicefs", "sync", *flags, *more, uri + (path + "/" if path else ""), "file://" + out + "/", env=env, check=False)
        host = self.work / "data" / out.lstrip("/")
        self.restored = out
        got = {}
        if p.returncode == 0 and host.exists():
            sh("docker", "exec", self.cid("juicemount-manager"), "chmod", "-R", "a+rX", out)
            got = {str(f.relative_to(host)): hashlib.sha256(f.read_bytes()).hexdigest() for f in host.rglob("*") if f.is_file()}
        return got

    # ---- secrets ----
    def sample_argv(self):
        """Every process command line that mentions juicefs, as any local user sees it."""
        while not self.stop.is_set():
            for p in os.listdir("/proc"):
                if p.isdigit():
                    try:
                        line = open("/proc/%s/cmdline" % p, "rb").read()
                    except OSError:
                        continue
                    if b"juicefs" in line:
                        self.argv.add(line.replace(b"\0", b" "))
            self.stop.wait(0.01)

    def leaks(self):
        """Where a destination login can be read outside its own encrypted record."""
        needles = set()
        for user, pw in list(self.login.values()) + [("", self.redis2)]:
            for v in (pw, pw[:-6] + "zzzzzz"):
                needles |= {v, urllib.parse.quote(v, safe=""), urllib.parse.quote_plus(v), base64.b64encode((user + ":" + v).encode()).decode(),
                            json.dumps(v)[1:-1]}
        needles |= set((self.work / "sshkey").read_text().split("\n")[1:3])
        needles = [n.encode() for n in needles if n]
        hits = []
        look = lambda where, data: hits.extend([where] if any(n in data for n in needles) else [])
        # The lab's own restore commands carry no login in argv either.
        for line in self.argv:
            look("argv", line)
        for a in self.answers:
            look("API answer", a)
        for s in ("juicemount-manager", "juicefs", "respproxy", "minio"):
            p = sh("docker", "logs", self.cid(s))
            look("log of " + s, p.stdout + p.stderr)
        for d in ("var/lib/manager", "tmp", "root", "var/tmp", "var/lib/jm-respproxy", "var/log"):
            p = sh("docker", "cp", "%s:/%s" % (self.cid("juicemount-manager"), d), "-", check=False)
            look("file under /" + d, p.stdout)
        return sorted(set(hits))


def no_login(lab, kind, text):
    """The text of a failed run names neither the user nor the password."""
    user, pw = lab.login[kind]
    return not any(v in text for v in (user, urllib.parse.quote(user), urllib.parse.quote_plus(user), pw, pw[:-6]))


def corpus():
    now = time.time()
    f = {"clips/clip%02d.mov" % i: (os.urandom(20000 + i * 977), now - 86400 * i - 60) for i in range(20)}
    f.update({
        "empty.txt": (b"", now - 60),
        "deep/a/b/c/d/note.txt": (b"deep", now - 60),
        "names/with space & plus+.txt": (b"1", now - 60),
        "names/hash #1.txt": (b"2", now - 60),
        "names/50% off?.txt": (b"3", now - 60),
        "names/Schn\u00e4ppchen \u00e9t\u00e9 \u6620\u753b.txt": (b"4", now - 60),
        "names/%41.txt": (b"5", now - 60),
        "big/9mib.bin": (os.urandom(9 << 20), now - 60),
        "big/17mib.bin": (os.urandom(17 << 20), now - 60),
    })
    return f


def compare(want, got):
    """want {name: bytes}, got {name: sha}: "all N equal", or what is wrong."""
    same = sum(got.get(n) == hashlib.sha256(d).hexdigest() for n, d in want.items())
    return "%d of %d equal" % (same, len(want))


def warnings(lab, prefix):
    _, r = lab.api("GET", "/api/overview")
    return [w for w in (r or {}).get("safety", {}).get("warnings", []) if w["code"].startswith("backup_") and prefix in w["message"]]


def cause(lab, kind, what, schedule, job, want):
    """The history names the cause of a failed run, without the login."""
    text = lab.history(schedule, job.get("id")).get("error", "")
    row("%s: %s, cause in the history" % (kind, what), "named, no login",
        ("named" if want in text else "not named") + (", no login" if no_login(lab, kind, text) else ", WITH A LOGIN"), text[:230])


def checks(lab):
    files = corpus()
    lab.write_volume(SRC, files)
    # Two links that cannot be followed: the history says how many.
    sh("docker", "exec", lab.cid("juicefs"), "sh", "-ec", 'cd "$1/clips"; ln -s nothing-here lost; ln -s /etc/hostname outside', "sh", SRC)
    odd = "/jfs/data/Job #7 50% cut"
    lab.write_volume(odd, {"a.txt": (b"odd source", None)})
    threading.Thread(target=lab.sample_argv, daemon=True).start()

    # The destination test must pass with the right login and fail with a wrong one.
    for k in KINDS:
        row("%s: Test Connection" % k, "ok", lab.destination(k, k, lab.config(k)))
        lab.schedule("to-" + k, k)
    for k in WITH_LOGIN:
        row("%s: Test Connection, wrong password" % k, "failed", lab.destination("bad-" + k, k, lab.config(k, wrong=True)).split(":")[0])
        lab.schedule("bad-" + k, "bad-" + k, path="bad")
    if lab.destination("sftp-key", "sftp", lab.config("sftp-key")) == "ok":
        lab.schedule("to-sftp-key", "sftp-key")

    # First backup, before any metadata dump exists.
    first = {k: lab.backup("to-" + k) for k in KINDS}
    # A second JuiceFS volume keeps links as links: none is left out there.
    row("links left out, in the history", " ".join("%s:%d" % (k, 0 if k == "jfs" else 2) for k in KINDS), " ".join(
        "%s:%d" % (k, lab.history("to-" + k, first[k][1].get("id")).get("skipped_links", 0)) for k in KINDS))
    for k in KINDS:
        row("%s: first backup" % k, "done", first[k][0], (first[k][1].get("error") or "%.1f s" % ((first[k][1].get("finished_at", 0) - first[k][1].get("started_at", 0)) / 1000)).strip().split("\n")[-1][-150:])
    state, end = lab.backup("to-sftp-key")
    row("sftp with a private key: backup", "done", state, "%.1f s" % ((end.get("finished_at", 0) - end.get("started_at", 0)) / 1000))

    dump = lab.dump()
    # Change: same size, longer, new, and a file replaced by an older one of
    # another size (a camera file keeps its date when it is copied in).
    time.sleep(1.1)  # juicefs compares whole seconds
    change = {
        "clips/clip03.mov": (os.urandom(len(files["clips/clip03.mov"][0])), None),
        "clips/clip04.mov": (files["clips/clip04.mov"][0] + b"more", None),
        "clips/new.mov": (os.urandom(5 << 20), None),
        "clips/clip05.mov": (os.urandom(1234), time.time() - 5 * 365 * 86400),
    }
    lab.write_volume(SRC, change)
    files.update(change)
    want = {n: d for n, (d, _) in files.items()}
    second = {k: lab.backup("to-" + k) for k in KINDS}
    with ThreadPoolExecutor(3) as ex:
        got = dict(zip(KINDS, ex.map(lab.restore, KINDS)))
    for k in KINDS:
        row("%s: backup after a change" % k, "done", second[k][0])
        row("%s: restored into an empty folder" % k, "%d of %d equal" % (len(want), len(want)), compare(want, got[k]))

    # Step 2 of the page: from the folder on the NAS into the volume, as the Migrations tab does it.
    sftp = lab.restore("sftp")
    code, r = lab.api("POST", "/api/migrate", {"source": lab.restored, "destination": "/jfs/data/restored", "direction": "in", "options": {"preserve_structure": True, "threads": 4}})
    state = lab.job_end(r["id"]).get("state") if code < 300 else "refused: %s" % r
    seen = sh("docker", "exec", lab.cid("juicefs"), "sh", "-c", "cd /jfs/data/restored && find . -type f -exec sha256sum {} +", check=False).stdout.decode().splitlines()
    in_volume = {line[66:].removeprefix("./"): line[:64] for line in seen}
    row("restored files copied into the volume, seen by the mount", "done, %d of %d equal" % (len(want), len(want)), "%s, %s" % (state, compare(want, in_volume)), "%d files fetched" % len(sftp))

    # The dump lists the whole volume: it goes with a backup of /jfs only.
    for k in KINDS:
        lab.schedule("whole-" + k, k, source="/jfs", path="whole")
    whole = {k: lab.backup("whole-" + k) for k in KINDS}
    with ThreadPoolExecutor(3) as ex:
        with_dump = dict(zip(KINDS, ex.map(lambda k: lab.dumps_at(k, "whole"), KINDS)))
        without = dict(zip(KINDS, ex.map(lambda k: lab.dumps_at(k, "nightly"), KINDS)))
        got = dict(zip(KINDS, ex.map(lambda k: lab.restore(k, "whole"), KINDS)))
    for k in KINDS:
        row("%s: dump with a backup of a folder" % k, "none", " ".join(without[k]) or "none")
        row("%s: dump with a backup of the whole volume" % k, "done, the newest dump", "%s, %s" % (whole[k][0], "the newest dump" if with_dump[k] == [dump] else with_dump[k]))
        row("%s: whole volume restored, no dump in it" % k, "%d of %d equal, 0 dumps" % (len(want), len(want)), "%s, %d dumps" % (
            compare({SRC[len("/jfs/"):] + "/" + n: d for n, d in want.items()}, got[k]), sum("dump-" in n for n in got[k])))

    lab.schedule("odd", "file", source=odd, path="odd")
    lab.backup("odd")
    row("source folder named 'Job #7 50% cut'", "1 of 1 equal", compare({"a.txt": b"odd source"}, lab.restore("file", "odd")))
    _, vol = lab.api("GET", "/api/jobs")
    stray = sh("docker", "exec", lab.cid("juicefs"), "ls", "/jfs").stdout.decode().split()
    row("the source volume has no stray copy", "data shared", " ".join(sorted(stray)))

    # Wrong password: the history and the Overview say so within one run.
    for k in WITH_LOGIN:
        state, end = lab.backup("bad-" + k)
        row("%s: backup, wrong password" % k, "error", state)
        row("%s: Overview warns" % k, "warn", (warnings(lab, "bad-" + k) or [{"level": "no warning"}])[0]["level"])
        cause(lab, k, "wrong password", "bad-" + k, end, "login or access refused")
        lab.api("DELETE", "/api/schedules/bad-" + k)

    # A destination with a 4 MiB disk.
    lab.schedule("full-webdav", "webdav", path="full/x")
    if lab.destination("sftp-full", "sftp", {**lab.config("sftp"), "path": "/full"}) == "ok":
        lab.schedule("full-sftp", "sftp-full")
    for k, want in (("webdav", "disk full or quota reached"), ("sftp", "often its disk is full")):  # OpenSSH only says "Failure"
        state, end = lab.backup("full-" + k)
        row("%s: backup to a full disk" % k, "error", state)
        cause(lab, k, "full disk", "full-" + k, end, want)

    # Stop a running backup, and lose the Manager in the middle of another.
    lab.schedule("slow", "s3", path="slow", bw_limit=8)
    running = lambda job: until(lambda: lab.api("GET", "/api/jobs/" + job)[1].get("state") == "running", 20)
    job = lab.run("slow")
    running(job)
    lab.api("DELETE", "/api/jobs/" + job)
    row("stopped by the user: history", "canceled", lab.history("slow", job)["state"])
    job = lab.run("slow")
    running(job)
    sh("docker", "kill", lab.cid("juicemount-manager"))
    sh("docker", "start", lab.cid("juicemount-manager"))
    lab.base = "http://" + until(lambda: sh("docker", "port", lab.cid("juicemount-manager"), "8080/tcp", check=False).stdout.decode().split("\n")[0], 30)
    until(lambda: lab.api("GET", "/api/sources")[0] == 200, 60)
    row("Manager killed during a backup: history", "error", lab.history("slow", job)["state"])
    row("Manager killed during a backup: Overview warns", "warn", (warnings(lab, "slow") or [{"level": "no warning"}])[0]["level"])
    # The servers are gone.
    lab.compose("stop", "--timeout", "0", *["offsite-" + k for k in WITH_LOGIN])
    for k in WITH_LOGIN:
        state, end = lab.backup("to-" + k, 120)
        row("%s: backup, server is gone" % k, "error", state, "%.1f s" % ((end.get("finished_at", 0) - end.get("started_at", 0)) / 1000))
        cause(lab, k, "server is gone", "to-" + k, end, "no connection")
    lab.api("GET", "/api/destinations")
    leaks = lab.leaks()
    row("places where a destination login can be read", "0", str(len(leaks)), ", ".join(leaks))
    row("command lines sampled", "yes", "yes" if any(b" sync " in a for a in lab.argv) else "no", str(len(lab.argv)))
    # The search must be able to find one: plant a password where one could leak.
    lab.manager_exec("sh", "-c", 'echo "$0" > /root/planted; sleep 1', lab.login["sftp"][1], "juicefs")
    row("control: a planted password is found", "argv, file under /root", ", ".join(lab.leaks()))


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--keep", action="store_true", help="leave the containers and the work folder")
    ap.add_argument("--subnet", default=os.environ.get("JM_LAB_SUBNET", "10.213.7.0/24"))
    a = ap.parse_args()
    name = os.environ.get("JM_LAB_PROJECT", "jm-backup-lab-%d" % os.getpid())
    lab = Lab(pathlib.Path(tempfile.mkdtemp(prefix="jm-backup-lab.")).resolve(), name, a.subnet)
    try:
        lab.up()
        checks(lab)
    finally:
        if a.keep:
            print("lab: kept project %s, work folder %s" % (name, lab.work))
        else:
            lab.down()
    print("%d checks, %d wrong" % (len(rows), rows.count(False)))
    sys.exit(0 if rows and all(rows) else 1)


if __name__ == "__main__":
    main()
