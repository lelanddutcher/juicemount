#!/usr/bin/env python3
"""Trash lab: list, restore and empty the trash of the standard install, which has no mount in the Manager.

Runs the stack of server/docker-compose.yml, two enrolled client mounts
("Macs"), the JuiceMount server of a Mac in front of a third one, and the farm.
Prints one line per check; exit status 1 if any check is wrong. README.md says
what each part does.

  test/trash-lab/lab.py [--only kinds,both,kill,see,farm,many,enforce] [--keep]
"""
import argparse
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
import traceback
import urllib.error
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor

HERE = pathlib.Path(__file__).resolve().parent
REPO = HERE.parents[1]
STACK = ["redis", "respproxy", "minio", "minio-keys", "juicefs-init", "juicefs", "juicemount-manager"]
MACS = ("mac1", "mac2", "app")
PARTS = ("kinds", "both", "kill", "see", "farm", "many", "enforce")
rows, T0, out_lock = [], time.time(), threading.Lock()


def sh(*args, input=None, check=True, env=None, cwd=None):
    p = subprocess.run(args, input=input, capture_output=True, env={**os.environ, **(env or {})}, cwd=cwd)
    if check and p.returncode:
        raise SystemExit("lab: %s failed (%d):\n%s" % (" ".join(map(str, args))[:200], p.returncode, (p.stdout + p.stderr).decode(errors="replace")[-3000:]))
    return p


def row(what, target, ok, got=""):
    with out_lock:
        rows.append(bool(ok))
        print("%4ds %-5s| %-66s| %-20s| %s" % (time.time() - T0, "ok" if ok else "WRONG", what, target, got), flush=True)
    return ok


def until(fn, timeout, every=0.2):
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
        self.macs = [{"id": str(uuid.uuid4()), "secret": secrets.token_hex(32), "name": ""} for _ in MACS]

    # ---- the stack ----
    def compose(self, *args, **kw):
        return sh("docker", "compose", "-p", self.name, "--project-directory", str(self.work), "--env-file", str(self.work / "env"),
                  "-f", str(self.work / "docker-compose.yml"), "-f", str(self.work / "lab.yml"), "--profile", "*", *args, **kw)

    def cid(self, service):
        return "%s-%s-1" % (self.name, service)

    def ex(self, service, script, check=True):
        return sh("docker", "exec", self.cid(service), "sh", "-c", script, check=check)

    def probe(self, service, fn, *args, env=()):
        return json.loads(sh("docker", "exec", *env, self.cid(service), "python3", "/lab/probe.py", fn, *map(json.dumps, args)).stdout)

    def build(self, parts):
        commit = sh("git", "-C", str(REPO), "rev-parse", "HEAD").stdout.decode().strip()
        b = self.work / "bin"
        b.mkdir()
        shutil.copy(REPO / "server/juicefarm/entrypoint.sh", b)

        def image(what):
            var = {"juicemount-manager": "JM_LAB_MANAGER_IMAGE", "respproxy": "JM_LAB_RESPPROXY_IMAGE"}[what]
            if not os.environ.get(var):
                sh("docker", "build", "-q", "-t", "%s-%s" % (self.name, what), "-f", str(REPO / "server" / what / "Dockerfile"),
                   "--build-arg", "JM_VERSION=0.0.0", "--build-arg", "JM_COMMIT=" + commit, str(REPO))
                os.environ[var] = "%s-%s" % (self.name, what)

        def program(name, tags, ldflags, cgo):
            if os.environ.get("JM_LAB_BIN"):
                shutil.copy(pathlib.Path(os.environ["JM_LAB_BIN"]) / name, b)
            else:
                sh("go", "build", "-p", "4", "-tags", tags, "-ldflags", ldflags, "-o", str(b / name), "./cmd/" + name, cwd=REPO, env={"CGO_ENABLED": cgo})

        def programs():
            if "see" in parts:
                program("jm5", "nosqlite,nomysql,nopg,notikv,nobadger,noetcd", "-s -w", "0")
            if "farm" in parts:
                program("jmfarm", "sqlite_omit_load_extension", "-s -w -linkmode external -extldflags '-static'", "1")
                if os.environ.get("JM_LAB_BIN"):
                    shutil.copy(pathlib.Path(os.environ["JM_LAB_BIN"]) / "derivtest", b)
                else:
                    sh("go", "test", "-c", "-o", str(b / "derivtest"), "./internal/derivatives", cwd=REPO, env={"CGO_ENABLED": "0"})
                if not os.environ.get("JM_LAB_FARM_IMAGE"):
                    sh("docker", "build", "-q", "-t", self.name + "-farm", "-f", str(HERE / "farm.Dockerfile"), str(b))
        with ThreadPoolExecutor(2) as pool:
            list(pool.map(lambda f: f(), (lambda: [image("respproxy"), image("juicemount-manager")], programs)))

    def write(self):
        w = self.work
        text = (REPO / "server/docker-compose.yml").read_text()
        self.redis_image = re.search(r"redis:7\S+@sha256:\S+", text).group(0)
        text = text.replace("/mnt/zSSD/juicemount/", str(w / "data") + "/").replace("/mnt/storage0/zpool", str(w / "import"))
        (w / "docker-compose.yml").write_text(text)
        for f in ("redis.conf", "redis.acl"):
            shutil.copy(REPO / "server" / f, w / f)
        shutil.copytree(REPO / "server/minio", w / "minio")
        (w / "data").mkdir()
        (w / "import").mkdir()
        self.env = {k: secrets.token_hex(20) for k in (
            "JM_REDIS_PROXY_PASSWORD JM_PROXY_FARM_PASSWORD JM_PROXY_MANAGER_PASSWORD JM_PROXY_BG_PASSWORD "
            "JM_PROXY_WEBDAV_PASSWORD JM_PROXY_ADMIN_PASSWORD MINIO_ROOT_PASSWORD JM_OBJ_CLIENT_SECRET_KEY "
            "JM_OBJ_GC_SECRET_KEY").split()}
        self.env.update({k: "sha256:" + "0" * 64 for k in ("JM_RESPPROXY_DIGEST", "JM_MANAGER_DIGEST", "JM_FARM_DIGEST", "JM_FARM_RENDER_DIGEST")})
        self.env.update(JM_ADMIN_KEY=self.admin, JM_FARM_STORAGE_CAPACITY_BYTES="1000000000000")
        self.write_env()
        manager = os.environ["JM_LAB_MANAGER_IMAGE"]
        # A client mount, as a Mac runs it: its own login and the no-delete key.
        client = lambda name, n: """
  %s:
    image: %s
    pull_policy: never
    init: true
    hostname: %s
    restart: on-failure  # the proxy may still be loading a new Mac
    cap_add: [SYS_ADMIN]
    devices: [/dev/fuse]
    security_opt: ["apparmor:unconfined"]
    environment: {META_PASSWORD: "${MAC%d_SECRET:-}", MINIO_ACCESS_KEY: jm-client, MINIO_SECRET_KEY: "${JM_OBJ_CLIENT_SECRET_KEY}"}
    volumes: ["%s:/lab:ro", "%s:/labbin:ro"]
    entrypoint: [juicefs, mount, --no-usage-report, --no-bgjob, --enable-xattr, --cache-dir, /cache, "redis://${MAC%d_NAME:-}@respproxy:6379/1", /jfs]""" % (
            name, manager, name, n, HERE, w / "bin", n)
        (w / "lab.yml").write_text("""
networks: {default: {ipam: {config: [{subnet: %s}]}}}
services:
  redis: {healthcheck: {interval: 1s}}
  # tw_reuse: 32 workers that delete 100,000 files in a minute use up the proxy's
  # local ports, and it then refuses writes. That is no part of what is tested.
  respproxy: {image: %s, pull_policy: never, ports: !reset [], healthcheck: {interval: 1s}, sysctls: {net.ipv4.tcp_tw_reuse: 1}}
  minio: {ports: !reset [], healthcheck: {interval: 1s, start_period: 1s}}
  juicefs: {ports: !reset [], volumes: ["%s:/lab:ro"]}
  juicemount-manager: {image: %s, pull_policy: never, ports: !override ["127.0.0.1::8080"]}
%s
""" % (self.subnet, os.environ["JM_LAB_RESPPROXY_IMAGE"], HERE, manager, "".join(client(m, i + 1) for i, m in enumerate(MACS))))

    def write_env(self):
        env = dict(self.env)
        for i, m in enumerate(self.macs, 1):
            env.update({"MAC%d_NAME" % i: m["name"], "MAC%d_SECRET" % i: m["secret"]})
        (self.work / "env").write_text("".join("%s=%s\n" % kv for kv in env.items()))

    def ready(self):
        self.base = "http://" + need(until(lambda: sh("docker", "port", self.cid("juicemount-manager"), "8080/tcp", check=False).stdout.decode().split("\n")[0], 60), "the Manager has no port")
        need(until(lambda: self.api("GET", "/api/principals")[0] == 200, 90, 0.1), "the Manager did not start")

    def mounted(self, service):
        return self.ex(service, "mountpoint -q /jfs", check=False).returncode == 0

    def up(self, parts):
        self.build(parts)
        self.write()
        self.compose("up", "-d", *STACK)
        self.ready()
        need(until(lambda: self.mounted("juicefs") and self.ex("juicefs", "test -d /jfs/data", check=False).returncode == 0, 90), "the volume did not mount")
        for m, name in zip(self.macs, MACS):
            need(self.api("POST", "/api/principals/enroll", {"instance_id": m["id"], "host": name, "secret": m["secret"]})[0] == 202, "enroll failed")
        for p in self.api("GET", "/api/principals")[1]["principals"]:
            code, r = self.api("POST", "/api/principals/approve", {"name": p["name"]})
            need(code == 200, "approve failed: %s" % r)
            next(m for m in self.macs if m["id"].replace("-", "").startswith(p["name"][4:]))["name"] = p["name"]
        self.write_env()
        self.compose("up", "-d", "--no-deps", *MACS)
        for m in MACS:
            need(until(lambda: self.mounted(m), 60), m + " did not mount: " + sh("docker", "logs", self.cid(m), check=False).stderr.decode()[-800:])

    def down(self):
        sh("docker", "rm", "-f", self.name + "-farm-run", check=False)
        self.compose("down", "-v", "--timeout", "1", check=False)
        if getattr(self, "redis_image", None):
            sh("docker", "run", "--rm", "-v", str(self.work) + ":/w", "--entrypoint", "sh", self.redis_image, "-ec", "rm -rf /w/*", check=False)
        for i in ("juicemount-manager", "respproxy", "farm"):
            sh("docker", "image", "rm", "-f", "%s-%s" % (self.name, i), check=False)
        shutil.rmtree(self.work, ignore_errors=True)

    def logs(self):
        for service in ("respproxy", "juicemount-manager"):
            p = sh("docker", "logs", "--tail", "30", self.cid(service), check=False)
            print("== the end of the log of %s\n%s" % (service, (p.stdout + p.stderr).decode(errors="replace")), flush=True)

    # ---- the Manager's API ----
    def api(self, method, path, body=None, timeout=120):
        headers = {"X-JuiceMount-Admin-Key": self.admin, "X-Confirm-Empty": "yes"}
        req = urllib.request.Request(self.base + path, method=method, data=None if body is None else json.dumps(body).encode(), headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                code, data = r.status, r.read()
        except urllib.error.HTTPError as e:
            code, data = e.code, e.read()
        except OSError:
            return 0, None
        try:
            return code, json.loads(data)
        except ValueError:
            return code, data.decode(errors="replace").strip()

    def done(self, answer):
        """Follow a long operation to its end."""
        code, r = answer
        if code != 202:
            return code, r
        op = until(lambda: next((o for o in [self.api("GET", "/api/trash/op")[1]] if o and not o["running"] and ("result" in o or "error" in o)), None), 900, 0.5)
        return (200, op["result"]) if op and not op.get("error") else (500, op)

    def entries(self, query=""):
        out, cursor = [], ""
        while True:
            code, r = self.api("GET", "/api/trash/list?limit=1000" + query + ("&cursor=" + cursor if cursor else ""))
            need(code == 200, "list: %s %s" % (code, r))
            out += r["entries"]
            cursor = r.get("next_cursor", "")
            if not cursor:
                return out

    def restore(self, *es):
        return self.done(self.api("POST", "/api/trash/restore", {"items": [{"id": e["id"], "stamp": e["stamp"]} for e in es]} if len(es) != 1 else {"id": es[0]["id"], "stamp": es[0]["stamp"]}))

    def empty(self):
        code, p = self.api("POST", "/api/trash/prepare", {"all": True})
        need(code == 200, "prepare: %s" % p)
        return p, self.done(self.api("POST", "/api/trash/empty", {"token": p["token"]}))


def find(lab, name, path):
    """The entry of a deleted path, None when there is none."""
    return next((e for e in lab.entries("&q=" + name) if e["original_path"] == path), None)


def differ(want, got):
    lost = [p for p in want if p not in got]
    wrong = [p for p in want if p in got and got[p] != want[p]]
    return lost, wrong, [p for p in got if p not in want]


def kinds(lab):
    n = lab.probe("mac1", "make", "/jfs/data/kinds")
    want = lab.probe("mac1", "state", "/jfs/data/kinds")
    lab.ex("mac1", "cd /jfs/data/kinds && find single -mindepth 1 -delete && rm -rf tree")
    es = lab.entries("&q=")
    es = [e for e in es if e["original_path"].startswith("/data/kinds/")]
    code, r = lab.restore(*es)
    results = r.get("results", []) if isinstance(r, dict) else []
    bad = [x["error"] for x in results if x.get("error")]
    lost, wrong, new = differ(want, lab.probe("mac2", "state", "/jfs/data/kinds"))
    row("restore %d things of every kind (%d rows, 1 folder tree)" % (n, len(es)), "0 lost, 0 different", code == 200 and n >= 200 and not (lost or wrong or new or bad),
        "%d lost, %d different, %d extra, %d refused %s" % (len(lost), len(wrong), len(new), len(bad), (bad + lost + wrong + new)[:2] or ""))
    # A name that is in use.
    lab.ex("mac1", "cd /jfs/data/kinds/single && rm f001.mov f002.mov && echo now > f001.mov")
    now = lab.probe("mac1", "state", "/jfs/data/kinds/single/f001.mov")
    e = next(e for e in lab.entries("&q=f001.mov"))
    code, r = lab.restore(e)
    # The other client may keep what it saw of the old file for a second.
    same = until(lambda: lab.probe("mac2", "state", "/jfs/data/kinds/single/f001.mov") == now, 5)
    back = lab.probe("mac2", "state", "/jfs" + r["restored_at"][4:]) if code == 200 else {}
    row("restore over a name that is in use", "new name, 0 replaced", code == 200 and r.get("renamed") and same and list(back.values())[0]["sha256"] == want["/jfs/data/kinds/single/f001.mov"]["sha256"], r)


def both(lab):
    """Two people press Restore at once."""
    lab.ex("mac1", "mkdir -p /jfs/data/both; cd /jfs/data/both; for i in $(seq 20); do echo $i > b$i; done; rm b*")
    es = lab.entries("&q=b")
    es = [e for e in es if e["original_path"].startswith("/data/both/")]
    won, said = 0, []
    with ThreadPoolExecutor(2) as pool:
        for e in es:
            a = list(pool.map(lambda _: lab.restore(e), range(2)))
            won += sorted(c for c, _ in a) == [200, 409]
            said += [t for c, t in a if c != 200]
    there = int(lab.ex("mac2", "ls /jfs/data/both | wc -l").stdout)
    row("two people restore the same file, 20 times", "one wins, 20 there", won == len(es) == there == 20, "%d with one winner, %d there; the other reads: %s" % (won, there, said[0] if said else ""))
    # The Manager refuses the second request before it starts anything. Two
    # helpers without that, as two Managers would run them, meet in the metadata.
    lab.ex("mac1", "mkdir -p /jfs/data/meet; cd /jfs/data/meet; for i in $(seq 40); do echo $i > m$i; done; rm m*")
    es = [e for e in lab.entries("&q=m") if e["original_path"].startswith("/data/meet/")]
    won, odd = 0, []
    for e in es:
        ask = {"meta_url": "redis://bg@respproxy:6379/1", "op": "restore", "items": [{"id": e["id"], "stamp": int(e["stamp"])}]}
        a = [r["restored"][0] for r in lab.probe("mac1", "together", ask, 2, env=("-e", "META_PASSWORD=" + lab.env["JM_PROXY_BG_PASSWORD"]))]
        lost = [r["error"] for r in a if r.get("error")]
        good = [r["path"] for r in a if not r.get("error")] == [e["original_path"]] and [(x["code"], x.get("where")) for x in lost] == [("gone", e["original_path"])]
        won += good
        odd += [] if good else [a]
    there = int(lab.ex("mac2", "cat /jfs/data/meet/* | sort -u | wc -l").stdout)
    row("two helpers restore the same file, 40 times", "one wins, 40 there", won == len(es) == there == 40, "%d with one winner, %d there %s" % (won, there, odd[:1] or ""))


def kill(lab):
    """Kill the Manager in the middle of a folder restore, and of a removal."""
    lab.probe("mac1", "small", "/jfs/data/kill/k", 700)
    want = lab.probe("mac1", "state", "/jfs/data/kill/k")
    inos = {str(v["ino"]) for v in want.values()}
    stopped, twice, visible, counts = 0, 0, 0, []
    lab.probe("mac1", "small", "/jfs/data/stay", 50)
    stay = lab.probe("mac1", "state", "/jfs/data/stay")
    for delay in (0.15, 0.3, 0.45, 0.6, 0.8):
        lab.ex("mac1", "rm -rf /jfs/data/kill/k")
        e = find(lab, "k", "/data/kill/k")
        with ThreadPoolExecutor(1) as pool:
            f = pool.submit(lab.restore, e)
            time.sleep(delay)
            sh("docker", "kill", lab.cid("juicemount-manager"))
            stopped += f.result()[0] != 200
        n = lab.probe("juicefs", "places", "/jfs/data/kill")
        twice += sum(n.get(i, 0) != 1 for i in inos)
        part = lab.probe("mac2", "count", "/jfs/data/kill/k")
        visible += 0 < part < len(want) - 1
        sh("docker", "start", lab.cid("juicemount-manager"))
        lab.ready()
        if part == 0:
            e = find(lab, "k", "/data/kill/k")
            if not e:
                twice += len(want)
                break
            # What the restore had put back already must be in the count of a deletion.
            p = lab.api("POST", "/api/trash/prepare", {"items": [{"id": e["id"], "stamp": e["stamp"]}]})[1]
            counts.append((p["count"], p.get("inside", 0)))
            lab.restore(e)
        lost, wrong, new = differ(want, lab.probe("mac2", "state", "/jfs/data/kill/k"))
        twice += len(lost + wrong + new)
    row("kill the Manager in 5 folder restores (1,402 things)", "0 lost, 0 twice", stopped >= 3 and twice == 0, "%d stopped in the middle, %d things without one place" % (stopped, twice))
    row("the count of a deletion after such a restore", "%d each time" % len(want), counts and all(c == len(want) for c, _ in counts) and any(i for _, i in counts),
        "%s; inside the folder already: %s" % ([c for c, _ in counts], [i for _, i in counts]))
    row("what the others see of a restore that was killed", "all or nothing", visible == 0, "%d half folders" % visible)
    lab.ex("mac1", "rm -rf /jfs/data/kill/k")
    p = lab.api("POST", "/api/trash/prepare", {"all": True})[1]
    with ThreadPoolExecutor(1) as pool:
        f = pool.submit(lab.api, "POST", "/api/trash/empty", {"token": p["token"]})
        time.sleep(0.4)
        sh("docker", "kill", lab.cid("juicemount-manager"))
        f.result()
    sh("docker", "start", lab.cid("juicemount-manager"))
    lab.ready()
    left = lab.api("GET", "/api/trash/list?limit=1")[1]["total"]
    q, (code, r) = lab.empty()
    row("kill the Manager in an empty, then empty again", "the rest goes", 0 < left < p["count"] and code == 200 and r["count"] == q["count"] == left, "%d confirmed, %d left after the kill, then %s" % (p["count"], left, r))
    now = lab.probe("mac2", "state", "/jfs/data/stay")
    row("the files that nobody deleted, after both", "all the same", now == stay, "%d of %d" % (sum(now.get(p) == v for p, v in stay.items()), len(stay)))


def see(lab):
    """How fast the others see a restored file, against a teammate's new file."""
    name, secret = lab.macs[2]["name"], lab.macs[2]["secret"]
    lab.ex("app", "mkdir -p /app/.juicefs/cache /vol; cp /labbin/jm5 /usr/local/bin/juicefs /app/; ln -sfn /app/.juicefs/cache /var/jfsCache")
    sh("docker", "exec", "-d", "-e", "HOME=/app", "-e", "JM_NET_FORCE_CLASS=fast", "-e", "JM_SPOOL_ENABLE=1", "-e", "JM_SPOOL_DIR=/app/spool",
       lab.cid("app"), "sh", "-c", "exec /app/jm5 --redis redis://%s:%s@respproxy:6379/1 --no-mount --listen 127.0.0.1:11049 --metrics-addr 127.0.0.1:11050 "
       "--db /app/metadata.db --no-fuse --fuse-path /jfs --manager-minio-url http://minio:9000 > /app/log 2>&1" % (name, secret))
    grep = r"grep -aoE '/jm-[0-9a-f]+(/[^\" ]+)?' /app/log | tail -1"
    export = need(until(lambda: lab.ex("app", grep, check=False).stdout.decode().strip(), 60), "the app's server did not start: " + lab.ex("app", "tail -5 /app/log", check=False).stdout.decode())
    opts = "vers=3,addr=127.0.0.1,proto=tcp,port=11049,mountport=11049,mountproto=tcp,nolock,hard,timeo=400,acregmin=1,acregmax=3,acdirmin=1,acdirmax=2"
    need(until(lambda: lab.ex("app", "mount -i -t nfs -o %s 127.0.0.1:%s /vol" % (opts, export), check=False).returncode == 0, 30), "the NFS mount failed: " + lab.ex("app", "mount -i -t nfs -o %s 127.0.0.1:%s /vol" % (opts, export), check=False).stderr.decode())
    lab.ex("mac1", "mkdir -p /jfs/data/see/dir; echo x > /jfs/data/see/dir/first")
    need(lab.probe("app", "wait", "/vol/data/see/dir/first", 30) >= 0, "the app does not see the volume")
    times = {"new": [], "file": [], "new tree": [], "folder": []}
    read = []  # is the restored file the deleted one, at once and later

    def timed(path, act):
        with ThreadPoolExecutor(2) as pool:
            f = pool.submit(lab.probe, "app", "wait", path, 40)
            time.sleep(1)
            act()
            took = f.result()
        return -1 if took < 0 else round(max(0.0, took - 1), 2)
    for i in range(5):
        d = "/data/see/dir"
        times["new"].append(timed("/vol%s/new%d" % (d, i), lambda: lab.ex("mac1", "echo x > /jfs%s/new%d" % (d, i))))
        lab.ex("mac1", "mkdir -p /jfs/data/see/out%d/in; echo y > /jfs/data/see/out%d/in/f" % (i, i))
        times["new tree"].append(timed("/vol%s/tree%d/in/f" % (d, i), lambda: lab.ex("mac1", "mv /jfs/data/see/out%d /jfs%s/tree%d" % (i, d, i))))
        lab.ex("mac1", "head -c 700%d1 /dev/urandom > /jfs%s/old%d; mkdir -p /jfs%s/fold%d/in; echo y > /jfs%s/fold%d/in/f; sleep 2" % ((i,) + (d, i) * 3))
        old = lab.probe("mac1", "sha", "/jfs%s/old%d" % (d, i))
        lab.ex("mac1", "rm -r /jfs%s/old%d /jfs%s/fold%d" % ((d, i) * 2))
        until(lambda: not lab.ex("app", "ls /vol%s | grep -E 'old%d|fold%d'" % (d, i, i), check=False).stdout, 30)
        for kind, n, last in (("file", "old%d" % i, ""), ("folder", "fold%d" % i, "/in/f")):
            e = find(lab, n, d + "/" + n)
            times[kind].append(timed("/vol%s/%s%s" % (d, n, last), lambda: lab.restore(e)))
            if kind == "file":
                read.append(lab.probe("app", "sha", "/vol%s/%s" % (d, n)) == old)
        read.append(lab.probe("app", "sha", "/vol%s/old%d" % (d, i)) == old)
    row("and reads the bytes of the deleted file", "10 of 10", len(read) == 10 and all(read), "%d of %d, at once and later" % (sum(read), len(read)))
    inside = lab.ex("app", "timeout 20 cat /vol/data/see/dir/fold*/in/f | wc -l", check=False).stdout.decode().strip()
    # The NFS client looks at a folder again after full seconds. A restored folder
    # takes one such step more than a new one, so its limit is between two steps.
    for kind, like, limit, what in (("file", "new", 1, "a connected JuiceMount sees a restored file"), ("folder", "new tree", 1.5, "and the contents of a restored folder")):
        ok = min(times[kind]) >= 0 and max(times[kind]) <= max(times[like]) + limit and (kind == "file" or inside == "5")
        row(what, "within %s s of new" % limit, ok, "%s s; the same from a teammate: %s s%s" % (times[kind], times[like], "" if kind == "file" else "; read: %s of 5" % inside))


def farm(lab, jobs=1000):
    """Farm jobs in two rounds: new clips, then other pictures and sound in the same clips, so each file is replaced."""
    env = {"JM_META": "redis://farm@respproxy:6379/1", "JM_META_PASSWORD": lab.env["JM_PROXY_FARM_PASSWORD"], "MINIO_ACCESS_KEY": "jm-client",
           "MINIO_SECRET_KEY": lab.env["JM_OBJ_CLIENT_SECRET_KEY"], "JM_FARM_TARGET": "/jfs/data/farm", "JM_FARM_MODE": "derivatives", "JM_FARM_ONCE": "1",
           "JM_FARM_MIN_SIZE_MB": "0", "JM_FARM_WORKERS": "6", "JM_FARM_FFMPEG_THREADS": "1", "JM_FARM_NICE": "0", "JM_FARM_IONICE": ""}
    run = lab.name + "-farm-run"
    image = os.environ.get("JM_LAB_FARM_IMAGE", lab.name + "-farm")
    log, made = "", []
    for clip in ("/base.mp4", "/other.mp4"):
        (lab.work / "clip.mp4").write_bytes(sh("docker", "run", "--rm", "--entrypoint", "cat", image, clip).stdout)
        sh("docker", "cp", str(lab.work / "clip.mp4"), lab.cid("mac2") + ":" + clip)
        lab.probe("mac2", "farmsources", "/jfs/data/farm", jobs // 2, clip)
        p = sh("docker", "run", "--rm", "--name", run, "--network", lab.name + "_default", "--cap-add", "SYS_ADMIN", "--device", "/dev/fuse", "--security-opt", "apparmor:unconfined",
               *[x for k, v in env.items() for x in ("-e", k + "=" + v)],
               "-v", str(lab.work / "bin/jmfarm") + ":/usr/local/bin/jmfarm:ro", image, check=False)
        log += (p.stdout + p.stderr).decode(errors="replace")
        made.append(lab.probe("juicefs", "farmfiles", "/jfs/.juicemount/derivatives"))
    good = lab.ex("juicefs", "cd /jfs/.juicemount/derivatives; ls */poster.jpg */strip.jpg */waveform.json */manifest.json | wc -l; ls -A */ | grep -cE '^\\.(tmp|stage)-' || true").stdout.decode().split()
    ok = good == [str(4 * (jobs // 2)), "0"]
    lab.ex("mac2", "rm /jfs/data/farm/c0000.mp4")
    names = lab.ex("juicefs", "ls /jfs/.trash/*/").stdout.decode().splitlines()
    ours = [x for x in names if x and not x.startswith("/") and not x.endswith("-c0000.mp4")]
    n = len(ours)
    (lab.work / "farm.log").write_text(log)
    row("%d farm jobs" % jobs, "0 entries in the trash", ok and n == 0, "%d entries%s; files made / left over: %s%s" % (n, " " + str(ours[:5]) if n else "", good, "" if ok else " " + log[-600:]))
    first, second = made
    new = sum(bool(v) and first.get(p) not in (None, "", v) for p, v in second.items())
    row("the bytes of the farm's files after the second round", "all whole and new", new == len(first) == len(second) == 4 * (jobs // 2),
        "%d of %d are whole and not the ones of the first round" % (new, len(second)))
    row("a user's deleted file after them", "in the trash", any(x.endswith("-c0000.mp4") for x in names))

    # A stop while Redis does not answer. Docker kills after 10 s; a juicefs
    # that was killed then can stay for good, also when docker says "exited".
    del env["JM_FARM_ONCE"]
    env.update(JM_FARM_QUEUE="1", JM_FARM_STORAGE_CAPACITY_BYTES="1000000000000")
    sh("docker", "run", "-d", "--name", run, "--network", lab.name + "_default", "--cap-add", "SYS_ADMIN", "--device", "/dev/fuse", "--security-opt", "apparmor:unconfined",
       *[x for k, v in env.items() for x in ("-e", k + "=" + v)], "-v", str(lab.work / "bin/jmfarm") + ":/usr/local/bin/jmfarm:ro", image)
    need(until(lambda: b"queue mode" in sh("docker", "logs", run).stdout, 60), "the farm did not start")
    time.sleep(2)
    sh("docker", "pause", lab.cid("respproxy"))
    time.sleep(6)  # its watchdog has asked at least once
    t = time.time()
    p = sh("docker", "stop", run, check=False)
    took = time.time() - t
    code = sh("docker", "inspect", "-f", "{{.State.Status}} {{.State.ExitCode}}", run).stdout.decode().strip()
    sh("docker", "unpause", lab.cid("respproxy"))
    row("the farm stops by itself while Redis is away", "exited 0, under 10 s", code == "exited 0" and took < 10, "%s, %.1f s %s" % (code, took, p.stderr.decode().strip()[-200:]))
    sh("docker", "rm", "-f", run, check=False)

    # The code that replaces and removes, on a JuiceFS mount of its own.
    p = sh("docker", "run", "--rm", "--name", run, "--cap-add", "SYS_ADMIN", "--device", "/dev/fuse", "--security-opt", "apparmor:unconfined", "--entrypoint", "sh",
           "-v", str(lab.work / "bin/derivtest") + ":/derivtest:ro", image, "-ec",
           "juicefs format --storage file --bucket /objects/ --trash-days 1 sqlite3:///meta.db derivtest && juicefs mount -d --no-usage-report sqlite3:///meta.db /jfs && "
           "JM_TEST_DERIV_JFS=/jfs /derivtest -test.v -test.timeout 120s -test.run 'JuiceFS|Quiet|Planted'", check=False)
    out = (p.stdout + p.stderr).decode(errors="replace")
    passed, bad = re.findall(r"^--- PASS: (\S+)", out, re.M), re.findall(r"^--- (?:FAIL|SKIP): (\S+)", out, re.M)
    row("the farm's replace and remove on a JuiceFS mount", "9 tests pass", p.returncode == 0 and len(passed) == 9 and not bad, "%d pass, not: %s %s" % (len(passed), bad, "" if passed else out[-600:]))


def memory(lab, stop, peak):
    script = "for p in /proc/[0-9]*; do a=$(tr '\\0' ' ' < $p/cmdline 2>/dev/null) || continue; case \"$a\" in *juicemount-manager*) echo \"$(sed -n 's/^VmRSS:[^0-9]*\\([0-9]*\\).*/\\1/p' $p/status) $a\";; esac; done"
    while not stop.is_set():
        total = 0
        for line in lab.ex("juicemount-manager", script, check=False).stdout.decode().splitlines():
            kb, _, cmd = line.partition(" ")
            if kb.isdigit() and not cmd.startswith("/bin/sh"):
                who = "helper" if "trash-helper" in cmd else "manager"
                peak[who] = max(peak[who], int(kb) // 1024)
                total += int(kb) // 1024
        peak["both"] = max(peak["both"], total)
        time.sleep(0.3)


def many(lab, n=100000):
    lab.probe("mac1", "many", "/jfs/data/many", n, False)
    lab.probe("mac1", "many", "/jfs/data/many", n, True)
    peak, stop = {"manager": 0, "helper": 0, "both": 0}, threading.Event()
    t = threading.Thread(target=memory, args=(lab, stop, peak))
    t.start()
    took = []
    for _ in range(5):
        t0 = time.time()
        code, r = lab.api("GET", "/api/trash/list?limit=100")
        took.append(round(time.time() - t0, 2))
    row("first page of %d entries" % r["total"], "under 2 s", code == 200 and len(r["entries"]) == 100 and max(took) < 2 and r["total"] >= n, "%s s" % took)
    code, two = lab.api("GET", "/api/trash/list?limit=100&cursor=" + r["next_cursor"])
    ids = {e["id"] for e in r["entries"]}
    row("second page", "100 other entries", code == 200 and len(ids | {e["id"] for e in two["entries"]}) == 200)
    folder = r["entries"][0]["folder"]
    t0 = time.time()
    code, r = lab.done(lab.api("POST", "/api/trash/restore", {"folder": folder}))
    row("restore the %d files of one folder" % (n // 100), "all", code == 200 and r["items"] == n // 100, "%.1f s, %s" % (time.time() - t0, r))
    lat, stop2 = [], threading.Event()

    def ping():
        while not stop2.is_set():
            t1 = time.time()
            lab.ex("mac2", "stat /jfs/data > /dev/null; ls /jfs/data/both > /dev/null", check=False)
            lat.append(time.time() - t1)
            time.sleep(0.2)
    p = threading.Thread(target=ping)
    p.start()
    t0 = time.time()
    q, (code, r) = lab.empty()
    took = time.time() - t0
    stop2.set(), p.join()
    left = lab.api("GET", "/api/trash/list?limit=1")[1]["total"]
    row("empty %d entries" % q["count"], "all, 0 failed", code == 200 and r["count"] == q["count"] >= n * 0.98 and not r.get("failed") and left == 0, "%.0f s, slowest ls of a client meanwhile %.2f s" % (took, max(lat)))
    stop.set(), t.join()
    row("memory during all of it", "Manager under 300 MB", 0 < peak["manager"] < 300, "Manager %(manager)d MB, helper %(helper)d MB, together %(both)d MB" % peak)


def enforce(lab):
    """The same with the project leases enforced, and a project that a Mac holds."""
    code, r = lab.api("POST", "/api/leases/mode", {"mode": "enforce", "confirm": "enforce"})
    need(code == 200, "enforce: %s %s" % (code, r))
    time.sleep(6)  # the proxy reads its mode every 5 s
    lab.ex("mac1", "mkdir -p /jfs/data/lease/d; echo 1 > /jfs/data/lease/f; echo 2 > /jfs/data/lease/d/g; sync; rm -r /jfs/data/lease/f /jfs/data/lease/d")
    es = [e for e in lab.entries() if e["original_path"].startswith("/data/lease/")]
    code, r = lab.restore(next(e for e in es if e["kind"] == "file"))
    row("restore into a project that a Mac is editing", "refused with its name", code == 409 and lab.macs[0]["name"] in str(r), "%s %s" % (code, r))
    held = [l for l in lab.api("GET", "/api/leases")[1]["leases"] if l.get("holder")]
    for l in held:
        p = "ino:%s" % l["proj"]
        lab.api("POST", "/api/leases/break", {"project": p, "confirm": p})
    codes = [lab.restore(e) for e in es]
    ok = lab.ex("mac2", "cat /jfs/data/lease/f /jfs/data/lease/d/g", check=False).stdout.decode()
    row("and after it is free (leases enforced)", "restored", ok == "1\n2\n", [c if c == 200 else (c, r) for c, r in codes])
    lab.ex("mac1", "rm /jfs/data/lease/f")
    q, (code, r) = lab.empty()
    row("empty with leases enforced", "all", code == 200 and r["count"] == q["count"] > 0, r)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--only", default=",".join(PARTS), help="parts to run, in this order: " + ",".join(PARTS))
    ap.add_argument("--subnet", default="10.241.78.0/24")
    ap.add_argument("--work", default=None, help="folder for the lab's data (a temporary one is made in it)")
    ap.add_argument("--keep", action="store_true", help="leave the stack running")
    args = ap.parse_args()
    parts = args.only.split(",")
    lab = Lab(pathlib.Path(tempfile.mkdtemp(prefix="jm-trash-lab-", dir=args.work)), "jmtrash" + secrets.token_hex(3), args.subnet)
    lab.work.chmod(0o755)
    try:
        lab.up(parts)
        print("%4ds the stack is up" % (time.time() - T0), flush=True)
        # The farm goes first, and alone: every entry in the trash is then its own.
        for p in ("farm", "kinds", "both", "see", "kill", "many", "enforce"):
            if p in parts:
                try:
                    globals()[p](lab)
                except Exception:  # an answer that no check expects is a wrong one
                    traceback.print_exc()
                    lab.logs()
                    row("part " + p, "runs to its end", False)
    except BaseException:
        lab.logs()
        raise
    finally:
        if args.keep:
            print("kept: %s in %s" % (lab.name, lab.work))
        else:
            lab.down()
    print("%d of %d checks are right" % (sum(rows), len(rows)))
    sys.exit(0 if rows and all(rows) else 1)


if __name__ == "__main__":
    main()
