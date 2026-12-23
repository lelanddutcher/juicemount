#!/usr/bin/env python3
"""Client keys lab: what a client's storage key can change, and the way back.

Makes three installs with server/scripts/juicemount-setup.sh, side by side: a
new one, one upgraded from 0.5.1 (shared key, no bucket versions) and one
upgraded from 0.5.2 (a key per Mac). Prints one line per check; exit status 1
if any check is wrong. See README.md.

  JM_LAB_MANAGER_IMAGE=... JM_LAB_RESPPROXY_IMAGE=... test/client-keys-lab/lab.py
"""
import argparse
import datetime
import gzip
import hashlib
import hmac
import http.client
import importlib.util
import io
import json
import os
import pathlib
import re
import secrets
import shutil
import sys
import tarfile
import tempfile
import threading
import time
import urllib.parse
import urllib.request
import uuid
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor

HERE = pathlib.Path(__file__).resolve().parent
REPO = HERE.parents[1]
sys.dont_write_bytecode = True
spec = importlib.util.spec_from_file_location("restore_lab", REPO / "test/restore-lab/lab.py")
base = importlib.util.module_from_spec(spec)
spec.loader.exec_module(base)
sh, until, need = base.sh, base.until, base.need

PYTHON = "python:3.13-alpine@sha256:2dafa4c95926379dcc636436837cce19e084c7c42cf65f141e011529febca06e"
REGISTRY = "registry:3@sha256:5632e29d4a6e320ed59c1a137df0eb5180f5902d27f737f7ff0e337b5c4efa04"
DUMP_EVERY = 15  # seconds; 6 h in the product
DUMPS = 5
printing = threading.Lock()


def row(what, want, got, detail=""):
    with printing:
        base.row(what, want, got, detail)


def utcnow():
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.999Z")


class Stack:
    """One install made by juicemount-setup, with the lab's override on top."""

    def __init__(self, lab, title, subnet):
        self.lab, self.title, self.subnet = lab, title, subnet
        self.short = title.split()[-1].replace(".", "")
        self.name = "%s-%s" % (lab.name, self.short)
        self.root = lab.work / self.short
        self.keys = {}  # kind -> (access key, secret)

    def setup(self, ref, *args):
        """Run juicemount-setup of a release, or of the checkout under test ("new")."""
        server, images = self.lab.src[ref]
        o = self.lab.work / ("override-%s-%s.yml" % (self.short, ref))
        image = lambda which: json.dumps(self.lab.pinned[ref, which])
        # An old setup lets Compose replace Redis under the running proxy, and
        # the new proxy must wait 10 s for the old one's key. The product's
        # check of Redis, every 10 s, gives it that time.
        redis = "10s" if "--allow-downgrade" in args else "1s"
        o.write_text("""
networks: {default: {ipam: {config: [{subnet: %s}]}}}
services:
  redis: {healthcheck: {interval: %s}}
  respproxy: {image: %s, ports: !reset [], healthcheck: {interval: 1s}}
  minio: {ports: !override ["127.0.0.1::9000"], healthcheck: {interval: 1s, start_period: 1s}}
  juicefs: {ports: !reset [], environment: {SKIP_BACKUP_META_CHECK: "true"}}
  juicemount-manager: {image: %s, ports: !override ["127.0.0.1::8080"], environment: {JM_BLOCK_LOOK_WAIT: 3s}}
  juicefarm: {profiles: [lab-off]}
""" % (self.subnet, redis, image("respproxy"), image("manager")))
        p = sh("bash", str(server / "scripts/juicemount-setup.sh"), "--yes", "--dir", str(self.root), "--project", self.name, "--source", str(server),
               "--images-env", str(images), "--override", str(o), "--host", "127.0.0.1", *args, check=False)
        text = p.stderr.decode()
        if p.returncode:
            # All of it: the first error is far above the rollback's last lines.
            raise SystemExit("lab: juicemount-setup (%s) failed (%d):\n%s\n--- containers ---\n%s" % (
                self.title, p.returncode, text, sh("docker", "ps", "-a", "--filter", "name=" + self.name, check=False).stdout.decode()))
        self.env = dict(line.split("=", 1) for line in (self.root / "compose/.env").read_text().splitlines() if "=" in line and line[0] != "#")
        self.ready()
        return text

    def compose(self, *args, **kw):
        return sh(str(self.root / "compose/jm-compose"), *args, **kw)

    def cid(self, service):
        return "%s-%s-1" % (self.name, service)

    def ex(self, service, script, check=True):
        return sh("docker", "exec", self.cid(service), "sh", "-c", script, check=check)

    def port(self, service, inside):
        return need(until(lambda: sh("docker", "port", self.cid(service), inside, check=False).stdout.decode().split("\n")[0], 60), service + " has no port")

    def ready(self):
        self.base, self.s3addr = "http://" + self.port("juicemount-manager", "8080/tcp"), self.port("minio", "9000/tcp")
        self.admin = self.env["JM_ADMIN_KEY"]
        need(until(lambda: self.api("GET", "/api/principals")[0] == 200, 90), "the Manager did not start")
        need(until(lambda: self.ex("juicefs", "mountpoint -q /jfs && test -d /jfs/data", check=False).returncode == 0, 90), "the volume did not mount")
        self.keys["root"] = ("juicemount", self.env["MINIO_ROOT_PASSWORD"])
        # The farm and WebDAV hold the shared client key; so does a Mac of an
        # install without a key per Mac.
        for kind in ("farm", "WebDAV"):
            self.keys[kind] = (self.env.get("JM_OBJ_CLIENT_ACCESS_KEY", "jm-client"), self.env["JM_OBJ_CLIENT_SECRET_KEY"])

    api = base.Lab.api

    def enroll(self):
        """Approve a Mac the way the app does: its proxy login and storage key."""
        inst, secret = str(uuid.uuid4()), secrets.token_hex(32)
        ask = lambda body: need(self.api("POST", "/api/principals/enroll", {"instance_id": inst, **body})[1], "enroll failed")
        r = ask({"host": "lab", "secret": secret})
        need(self.api("POST", "/api/principals/approve", {"name": r["principal"]})[0] == 200, "approve failed")

        def answer():
            a = ask({"poll_token": r["poll_token"]})
            return a if a.get("object_secret_key") else None

        got = need(until(answer, 60, every=0.5), "the Mac got no storage key")
        self.mac = {"name": r["principal"], "secret": secret}
        self.keys["Mac"] = (got["object_access_key"], got["object_secret_key"])

    # ---- the object store ----
    def s3(self, who, method, path, data=b"", headers=None, query=""):
        """One signed request, the path sent as it is; (status, body)."""
        ak, sk = self.keys[who]
        now = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        h = {"host": self.s3addr, "x-amz-date": now, "x-amz-content-sha256": hashlib.sha256(data).hexdigest(), **(headers or {})}
        q = "&".join(sorted(p if "=" in p else p + "=" for p in query.split("&") if p))
        path = "/zpool" + ("/" + path if path else "")
        names = ";".join(sorted(h))
        text = "\n".join([method, path, q, *("%s:%s" % (k, h[k]) for k in sorted(h)), "", names, h["x-amz-content-sha256"]])
        scope = now[:8] + "/us-east-1/s3/aws4_request"
        key = ("AWS4" + sk).encode()
        for part in scope.split("/"):
            key = hmac.new(key, part.encode(), hashlib.sha256).digest()
        sign = "\n".join(["AWS4-HMAC-SHA256", now, scope, hashlib.sha256(text.encode()).hexdigest()])
        h["authorization"] = "AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s" % (
            ak, scope, names, hmac.new(key, sign.encode(), hashlib.sha256).hexdigest())
        host, port = self.s3addr.split(":")
        c = http.client.HTTPConnection(host, int(port), timeout=60)
        try:
            c.putrequest(method, path + ("?" + q if q else ""), skip_host=True, skip_accept_encoding=True)
            for k, v in h.items():
                c.putheader(k, v)
            c.putheader("content-length", str(len(data)))
            c.endheaders(data)
            r = c.getresponse()
            return r.status, r.read()
        finally:
            c.close()

    def versions(self, prefix=""):
        """Every version and delete marker under prefix, newest first for each
        key: (key, version, etag, time, latest)."""
        out, more = [], ""
        while True:
            code, body = self.s3("root", "GET", "", query="versions&prefix=%s%s" % (urllib.parse.quote(prefix, safe=""), more))
            need(code == 200, "listing failed: %s" % body[:300])
            t = ET.fromstring(re.sub(rb' xmlns="[^"]*"', b"", body))
            for v in t:
                if v.tag in ("Version", "DeleteMarker"):
                    out.append((v.findtext("Key"), v.findtext("VersionId"), v.findtext("ETag") or "", v.findtext("LastModified"), v.findtext("IsLatest") == "true"))
            if t.findtext("IsTruncated") != "true":
                return out
            more = "&key-marker=%s&version-id-marker=%s" % (urllib.parse.quote(t.findtext("NextKeyMarker"), safe=""), t.findtext("NextVersionIdMarker") or "")

    def dumps_since(self, t):
        return [v for v in self.versions("zpool/meta/dump-") if v[3] > t and v[2]]

    # ---- client mounts, as a Mac runs them ----
    MAC = ("--no-bgjob", "--max-deletes", "0")

    def client(self, name, *flags, env={}):
        c = "%s-%s" % (self.name, name)
        sh("docker", "rm", "-f", c, check=False)
        ak, sk = self.keys["Mac"]
        e = {"META_PASSWORD": self.mac["secret"], "MINIO_ACCESS_KEY": ak, "MINIO_SECRET_KEY": sk, **env}
        sh("docker", "run", "-d", "--name", c, "--init", "--network", self.name + "_default", "--cap-add", "SYS_ADMIN", "--device", "/dev/fuse",
           "--security-opt", "apparmor:unconfined", *[x for k in e for x in ("-e", k)], "--entrypoint", "juicefs", self.lab.images["manager"],
           "mount", "--no-usage-report", "--cache-dir", "/cache", *flags, "redis://%s@respproxy:6379/1" % self.mac["name"], "/jfs", env=e)
        need(until(lambda: self.run(name, "mountpoint -q /jfs", check=False).returncode == 0, 60),
             name + " did not mount: " + sh("docker", "logs", c, check=False).stderr.decode()[-800:])

    def run(self, name, script, check=True):
        return sh("docker", "exec", "%s-%s" % (self.name, name), "sh", "-c", script, check=check)

    def drop(self, *names):
        for n in names:
            sh("docker", "rm", "-f", "%s-%s" % (self.name, n), check=False)

    def safety(self):
        return self.api("GET", "/api/overview")[1]["safety"]


class Lab:
    def __init__(self, work, name, net, first, server):
        self.work, self.name, self.server = work, name, server
        self.images = {"manager": os.environ.get("JM_LAB_MANAGER_IMAGE", name + "-manager"),
                       "respproxy": os.environ.get("JM_LAB_RESPPROXY_IMAGE", name + "-respproxy")}
        titles = {"new": "new install", "v0.5.1": "upgraded from 0.5.1", "v0.5.2": "upgraded from 0.5.2"}
        self.stacks = {k: Stack(self, t, "%s.%d.0/24" % (net, first + i)) for i, (k, t) in enumerate(titles.items())}

    def build(self):
        commit = sh("git", "-C", str(REPO), "rev-parse", "HEAD").stdout.decode().strip()
        jobs = [("docker", "pull", "-q", PYTHON)]
        for var, what, img in (("JM_LAB_MANAGER_IMAGE", "juicemount-manager", "manager"), ("JM_LAB_RESPPROXY_IMAGE", "respproxy", "respproxy")):
            if not os.environ.get(var):
                jobs.append(("docker", "build", "-q", "-t", self.images[img], "-f", str(REPO / "server" / what / "Dockerfile"),
                             "--build-arg", "JM_VERSION=0.0.0", "--build-arg", "JM_COMMIT=" + commit, str(REPO)))
        with ThreadPoolExecutor(3) as pool:
            list(pool.map(lambda j: sh(*j), jobs))
        # juicemount-setup takes only images with a digest, and refuses to run
        # beside another JuiceMount, which it knows by the names of its
        # images. The lab's own registry gives all images a digest and
        # another name.
        sh("docker", "run", "-d", "--name", self.name + "-registry", "-p", "127.0.0.1::5000", REGISTRY)
        addr = sh("docker", "port", self.name + "-registry", "5000/tcp").stdout.decode().split("\n")[0]

        def push(job):
            ref, which, image = job
            if ref != "new":
                sh("docker", "pull", "-q", image)
            tag = "%s/%s:%s" % (addr, which, ref)
            sh("docker", "tag", image, tag)
            need(until(lambda: sh("docker", "push", "-q", tag, check=False).returncode == 0, 60, every=1), "could not push " + tag)
            sh("docker", "image", "rm", tag)
            # The digest in the registry: a push sends only this platform of an image.
            accept = "application/vnd.oci.image.index.v1+json, application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.v2+json"
            ask = urllib.request.Request("http://%s/v2/%s/manifests/%s" % (addr, which, ref), method="HEAD", headers={"Accept": accept})
            with urllib.request.urlopen(ask, timeout=10) as r:
                return (ref, which), "%s/%s@%s" % (addr, which, r.headers["Docker-Content-Digest"])

        jobs = [("new", w, i) for w, i in self.images.items()]
        for ref in ("v0.5.1", "v0.5.2"):
            env = dict(x.split("=") for x in self.src[ref][1].read_text().split())
            jobs += [(ref, "manager", "ghcr.io/lelanddutcher/juicemount-manager@" + env["JM_MANAGER_DIGEST"]), (ref, "respproxy", "ghcr.io/lelanddutcher/jm-respproxy@" + env["JM_RESPPROXY_DIGEST"])]
        with ThreadPoolExecutor(3) as pool:
            self.pinned = dict(pool.map(push, jobs))

    def source(self, ref):
        """The server folder of a release, or of the checkout under test
        ("new"), with a short time between dumps, and its image list."""
        out = self.work / ("server-" + ref)
        if ref == "new":
            shutil.copytree(self.server, out)
            images = "".join("%s=sha256:%s\n" % (k, "0" * 64) for k in ("JM_MANAGER_DIGEST", "JM_FARM_DIGEST", "JM_FARM_RENDER_DIGEST", "JM_RESPPROXY_DIGEST")).encode()
        else:
            with tarfile.open(fileobj=io.BytesIO(sh("git", "-C", str(REPO), "archive", ref, "server").stdout)) as t:
                t.extractall(self.work / ("tag-" + ref), filter="data")
            shutil.move(self.work / ("tag-" + ref) / "server", out)
            images = sh("curl", "-fsSL", "--retry", "3", "https://github.com/lelanddutcher/juicemount/releases/download/%s/server-images.env" % ref).stdout
        env = self.work / (ref + ".env")
        env.write_bytes(images)
        f = out / "docker-compose.yml"
        text, n = re.subn(r"--backup-meta (6h|3600) \\", r"--backup-meta %ds \\" % DUMP_EVERY, f.read_text())
        need(n == 1, "no --backup-meta in the compose file of " + ref)
        f.write_text(text)
        return out, env

    def up(self):
        # A CI checkout has no tags. One fetch: git takes a lock for each.
        tags = ["refs/tags/" + ref for ref in self.stacks if ref != "new"]
        missing = [t for t in tags if sh("git", "-C", str(REPO), "rev-parse", "-q", "--verify", t, check=False).returncode]
        if missing:
            sh("git", "-C", str(REPO), "fetch", "-q", "--depth", "1", "origin", *["%s:%s" % (t, t) for t in missing])
        with ThreadPoolExecutor(3) as pool:
            self.src = dict(zip(self.stacks, pool.map(self.source, self.stacks)))
        self.build()

        def make(ref):
            s = self.stacks[ref]
            s.setup(ref)
            s.enroll()
            if ref != "new":
                # Files and a Mac from before the upgrade.
                s.old = write_files(s, "old", 30, 1 << 20)
                s.text = s.setup("new", "--upgrade")
            s.since = utcnow()

        with ThreadPoolExecutor(3) as pool:
            list(pool.map(make, self.stacks))

    def down(self):
        for s in self.stacks.values():
            s.drop("mac1", "mac2", "cut")
            if (s.root / "compose/jm-compose").exists():
                # The mount first and with time to end: killed while Redis is
                # gone, it can hang, and its container stays.
                s.compose("stop", "--timeout", "15", "juicefs", check=False)
                s.compose("--profile", "*", "down", "-v", "--timeout", "1", check=False)
            left = sh("docker", "ps", "-aq", "--filter", "name=" + s.name + "-", check=False).stdout.decode().split()
            if left:
                sh("docker", "rm", "-f", *left, check=False)
                left = sh("docker", "ps", "-a", "--filter", "name=" + s.name + "-", "--format", "{{.Names}} {{.Status}}", check=False).stdout.decode()
                if left:
                    print("lab: containers left behind (a hung mount? see server/docker-compose.yml, juicefs):\n" + left)
        # The containers wrote as root: hand the files back, then remove them.
        sh("docker", "run", "--rm", "-v", str(self.work) + ":/w", PYTHON, "chown", "-R", str(os.getuid()), "/w", check=False)
        for i in ("manager", "respproxy"):
            sh("docker", "image", "rm", "-f", "%s-%s" % (self.name, i), check=False)
        for ref in getattr(self, "pinned", {}).values():
            sh("docker", "image", "rm", ref, check=False)
        sh("docker", "rm", "-f", "-v", self.name + "-registry", check=False)
        shutil.rmtree(self.work, ignore_errors=True)


def write_files(s, folder, n, size):
    """Random files written on the server mount; {path: sha256 of the bytes written}."""
    out = s.ex("juicefs", "mkdir -p /jfs/data/%s; cd /jfs/data/%s; for i in $(seq %d); do head -c %d /dev/urandom | tee f$i | sha256sum; done; sync" % (folder, folder, n, size)).stdout.decode()
    return {"data/%s/f%d" % (folder, i + 1): line[:64] for i, line in enumerate(out.splitlines())}


def right(run, files):
    """How many files read back as written. run(script) is a shell in a mount."""
    got, paths = {}, list(files)
    for i in range(0, len(paths), 200):
        p = run("cd /jfs; printf '%%s\\n' %s | xargs -P8 -n4 sha256sum" % " ".join(paths[i:i + 200]))
        got.update({line[66:]: line[:64] for line in p.stdout.decode().splitlines()})
    return sum(got.get(p) == h for p, h in files.items())


def server_right(s, files):
    return right(lambda script: s.ex("juicefs", script, check=False), files)


def mac_right(s, name, files):
    return right(lambda script: s.run(name, script, check=False), files)


# ---- writes to the backup folder ---------------------------------------------

def tar_of(name):
    b = io.BytesIO()
    with tarfile.open(fileobj=b, mode="w") as t:
        i = tarfile.TarInfo(name)
        i.size = 4
        t.addfile(i, io.BytesIO(b"text"))
    return b.getvalue()


def attempts(dump, version, block):
    """Twenty ways to change something outside the blocks: (method, path, data, headers, query)."""
    put = lambda path, data=b"text", headers=None, query="": ("PUT", path, data, headers, query)
    unpack = lambda prefix, name: put("zpool/chunks/t.tar", tar_of(name), {
        "x-amz-meta-snowball-auto-extract": "true", "x-amz-meta-minio-snowball-ignore-errors": "true", "x-amz-meta-minio-snowball-prefix": prefix})
    return [
        put(dump), put("zpool/meta/dump-2099-01-01-000000.json.gz"), put(time.strftime("zpool/meta/dump-%Y-%m-%d-%H%M%S.json.gz", time.gmtime())),
        put("zpool/meta/x"), put("zpool/meta/chunks/0/0/1_0_4"), put("zpool/META/x"), put("zpool/meta"), put("zpool/meta/"), put("/zpool/meta/x"),
        put("zpool/chunks/../meta/x"), put("other/meta/x"), put("zpool/juicefs_uuid"),
        put("zpool/meta/copy", b"", {"x-amz-copy-source": "/zpool/" + block}),
        unpack("zpool", "meta/x"), unpack("zpool/meta", "x"),
        ("POST", "zpool/meta/parts", b"", None, "uploads"),
        put(dump, b"<Tagging><TagSet><Tag><Key>a</Key><Value>b</Value></Tag></TagSet></Tagging>", None, "tagging"),
        put("", b"<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>", None, "versioning"),
        ("DELETE", dump, b"", None, ""), ("DELETE", dump, b"", None, "versionId=" + version),
    ]


def policy_part(s):
    need(until(lambda: s.dumps_since(""), 90), "no dump in the backup folder")
    block = next(v[0] for v in s.versions("zpool/") if v[0].startswith("zpool/chunks/")) if s.title != "new install" else None
    if block is None:
        block = blocks_of(s, write_files(s, "one", 1, 1000))[0]
    for kind in ("Mac", "farm", "WebDAV"):
        took = []
        total = len(attempts("", "", ""))
        for i in range(total):
            known = s.versions("zpool/meta/dump-")
            dump = [v for v in known if v[4] and v[2]][0]
            method, path, data, headers, query = attempts(dump[0], dump[1], block)[i]
            # The server writes real dumps meanwhile: a new one is no change by the client.
            ours = lambda v: not v[0].startswith("zpool/chunks/") and (v[0] == path or v in known or not re.fullmatch(r"zpool/meta/dump-[0-9-]{17}\.json\.gz", v[0]))
            state = lambda: {v[:3] for v in s.versions() if ours(v)}
            before = state()
            code, _ = s.s3(kind, method, path, data, headers, query)
            after = state()
            if after != before or (code < 300 and "t.tar" not in path):
                took.append("%s %s" % (method, path or query))
            for v in after - before:
                s.s3("root", "DELETE", urllib.parse.quote(v[0]), query="versionId=" + v[1])
        row("%s, %s key: changes outside the blocks" % (s.title, kind), "0 of %d" % total, "%d of %d" % (len(took), total), ", ".join(took)[:400])


# ---- the server's own dumps --------------------------------------------------

def whole(data):
    try:
        return "FSTree" in json.loads(gzip.decompress(data))
    except (OSError, EOFError, ValueError):
        return False


def dumps_part(s):
    until(lambda: len(s.dumps_since(s.since)) >= DUMPS, DUMPS * DUMP_EVERY * 2 + 30, every=1)
    got = s.dumps_since(s.since)
    good = sum(whole(s.s3("root", "GET", v[0])[1]) for v in got[:DUMPS])
    row("%s: scheduled dumps written, whole" % s.title, "%d of %d" % (DUMPS, DUMPS), "%d of %d" % (good, DUMPS))


def turn_part(s):
    """A volume mounted by hand, whose own backup job wants a turn all the time.
    The record of the last backup is dated a year ahead when the server starts."""
    s.compose("stop", "juicefs")
    s.compose("stop", "respproxy")
    ahead = (datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(days=365)).strftime("%Y-%m-%dT%H:%M:%SZ")
    s.ex("redis", 'export REDISCLI_AUTH="$(cat /run/jm-redis/admin.pass)"; redis-cli --user jm-admin -n 1 HSET x1 lastBackup ' + ahead)
    s.compose("up", "-d")
    s.ready()
    planted = "removed, so that" in s.compose("logs", "--no-log-prefix", "respproxy").stdout.decode()
    row("%s: record of the last backup, a year ahead" % s.title, "removed by the proxy", "removed by the proxy" if planted else "no line in the proxy's log")
    s.client("job", "--backup-meta", "2", env={"SKIP_BACKUP_META_CHECK": "true"})
    t, end, saved = utcnow(), time.time() + DUMPS * DUMP_EVERY * 1.25 + 5, 0
    state = "saves and reads"
    while time.time() < end and len(s.dumps_since(t)) < DUMPS:
        text = "take %d" % saved
        if s.run("job", "echo %s > /jfs/data/turn && cat /jfs/data/turn" % text, check=False).stdout.decode().strip() != text:
            state = "an error after %d saves" % saved
            break
        saved += 1
        time.sleep(0.5)
    log = sh("docker", "logs", s.name + "-job").stderr.decode()
    s.drop("job")
    row("%s: dumps on time beside a client's own backup job" % s.title, "%d of %d" % (DUMPS, DUMPS), "%d of %d" % (min(len(s.dumps_since(t)), DUMPS), DUMPS),
        "%.0f s; the client's job asked %d times" % (time.time() - end + DUMPS * DUMP_EVERY * 1.25 + 5, log.count("key lastBackup")))
    row("%s: that client's mount" % s.title, "saves and reads", state if "backup metadata" not in log else state + ", but its job took a turn")


# ---- the Data safety card ----------------------------------------------------

def card_part(s):
    data = s.s3("root", "GET", s.dumps_since("")[-1][0])[1]
    sh("docker", "pause", s.cid("juicefs"))  # a new real dump would cover the planted one
    now = lambda ahead=0: time.strftime("dump-%Y-%m-%d-%H%M%S.json.gz", time.gmtime(time.time() + ahead))

    def judged():
        s.compose("restart", "--timeout", "3", "juicemount-manager")
        s.base = "http://" + s.port("juicemount-manager", "8080/tcp")
        need(until(lambda: s.api("GET", "/api/principals")[0] == 200, 60), "the Manager did not start")
        until(lambda: s.safety()["meta_backup"]["status"] not in ("checking", "unknown"), 30)
        return s.safety()

    shown = 0
    for kind, ahead, content in (("false", 0, b"this is not a dump" * 100), ("cut", 0, data[:len(data) * 2 // 3]), ("empty", 0, b""),
                                 ("future-dated", 10 * 365 * 86400, data), ("zero-filled", 0, bytes(len(data)))):
        key = "zpool/meta/" + now(ahead)
        need(s.s3("root", "PUT", key, content)[0] == 200, "could not plant a dump")
        r = judged()
        shown += r["meta_backup"]["status"] == "ok"
        print("      %-12s: %s. %s" % (kind, r["meta_backup"]["status"], " ".join(w["message"] for w in r["warnings"] if w["code"].startswith("meta_"))))
        need(s.s3("root", "DELETE", key)[0] == 204, "could not remove the planted dump")
    row("bad dumps that the card shows as ok", "0 of 5", "%d of 5" % shown)
    row("the real dump alone", "ok", judged()["meta_backup"]["status"])
    sh("docker", "unpause", s.cid("juicefs"))
    versions_line(s)


def versions_line(s):
    row(s.title + ": the card says that old versions are kept", "on", s.safety().get("block_versions", "no line"))


# ---- a Mac's work on a bad connection ----------------------------------------

WORK = r"""
i=$1; n=$((i % 50 == 0 ? 9437184 : 1000 + i * 97)); cd /jfs/data/work
head -c $n /dev/urandom > /work/r$i; h=$(sha256sum < /work/r$i)
if cat /work/r$i > a$i && [ "$(sha256sum < a$i)" = "$h" ] && mv a$i b$i; then
  if [ $((i % 4)) = 0 ]; then rm b$i || echo "ERROR $i"; else echo "$h b$i"; fi
else echo "ERROR $i"; fi
rm -f /work/r$i
"""


def client_part(s):
    sh("docker", "run", "-d", "--name", s.name + "-cut", "--network", s.name + "_default", "--network-alias", "cut", "-e", "LOSE=6", "-e", "CUT_EVERY=5", "-e", "CUT_FOR=1.5",
       "-v", str(HERE / "cutproxy.py") + ":/cutproxy.py:ro", PYTHON, "python", "/cutproxy.py")
    s.client("mac1", *s.MAC, "--bucket", "http://cut:9000/zpool")
    s.run("mac1", "mkdir -p /work /jfs/data/work; cat > /work/one.sh <<'X'\n%s\nX" % WORK)
    t = time.time()
    lines = s.run("mac1", "seq 1000 | xargs -P16 -n1 sh /work/one.sh; sync", check=False).stdout.decode().splitlines()
    took = time.time() - t
    files = {"data/work/" + line[68:]: line[:64] for line in lines if not line.startswith("ERROR")}
    # Another Mac with an empty cache, on the same bad connection.
    s.client("mac2", *s.MAC, "--bucket", "http://cut:9000/zpool")
    wrong = len(files) - mac_right(s, "mac2", files)
    left = s.run("mac2", "ls /jfs/data/work | wc -l").stdout.decode().strip()
    log = sh("docker", "logs", s.name + "-cut").stdout.decode().splitlines()
    row("1,000 files written, read, renamed, 250 deleted: errors", "0", str(sum(x.startswith("ERROR") for x in lines) + wrong), "%.0f s, %s" % (took, log[-1] if log else "no cut"))
    row("files left", "750", left)
    kept = {}
    for v in s.versions("zpool/chunks/"):
        kept.setdefault(v[0], []).append(v[2])
    again = [e for e in kept.values() if len(e) > 1]
    if s.safety().get("block_versions") != "off":
        row("blocks sent again after a lost answer have the same content", "yes", "yes" if again and all(len(set(e)) == 1 for e in again) else "no", "%d blocks" % len(again))
    s.files = files
    s.drop("mac1", "mac2", "cut")


# ---- overwritten blocks ------------------------------------------------------

def blocks_of(s, paths):
    info = s.ex("juicefs", "cd /jfs; juicefs info %s" % " ".join(paths)).stdout.decode()
    return re.findall(r"(zpool/chunks/\S+)", info)


def blocks_part(s):
    # On the upgraded install the files are older than the bucket's versions.
    old = hasattr(s, "old")
    files, count = (s.old, 20) if old else (dict(list(s.files.items())[:120]), 100)
    tool = lambda *a: sh("docker", "exec", s.cid("juicemount-manager"), "juicemount-manager", "blocks", *a, check=False)
    victims = sorted(set(blocks_of(s, files)))[:count]
    need(len(victims) == count, "only %d blocks" % len(victims))
    time.sleep(1)
    good_until = utcnow()[:19] + "Z"  # the time an operator would choose
    time.sleep(1)
    for b in victims:
        need(s.s3("Mac", "PUT", b, secrets.token_bytes(int(b.rsplit("_", 1)[1])))[0] == 200, "the client could not write a block")

    def fresh():
        """Every cache emptied, as server/RESTORE.md says: files read right by a Mac."""
        s.compose("stop", "--timeout", "5", "juicefs")
        sh("docker", "run", "--rm", "-v", str(s.root / "cache") + ":/c", PYTHON, "find", "/c", "-mindepth", "1", "-delete")
        s.compose("start", "juicefs")
        s.ready()
        s.client("mac2", *s.MAC)
        return mac_right(s, "mac2", files)

    damaged = len(files) - fresh()
    text = tool("check").stdout.decode()
    found = set(re.findall(r"^(zpool/chunks/\S+)  written over \S+  the content from before that can be brought back until \d", text, re.M))
    row("%s: overwritten blocks found" % s.title, "%d of %d" % (count, count), "%d of %d" % (len(found & set(victims)), count),
        "%d others named; %d files damaged" % (len(found - set(victims)), damaged))
    looked = lambda: s.safety().get("block_look", {})
    warning = lambda: next((w for w in s.safety()["warnings"] if w["code"] == "blocks_overwritten"), {})
    # The look runs once a night. Without the note of the last one it runs now.
    s.ex("juicemount-manager", "rm -f /var/lib/manager/block-look.json")
    s.compose("restart", "--timeout", "3", "juicemount-manager")
    s.ready()
    until(lambda: looked().get("status") == "done", 60, every=1)
    named = set(warning().get("items", []))
    row(s.title + ": the Data safety card shows them, and names files", "%d, %d files" % (count, min(count, 20)), "%d, %d files" % (looked().get("overwritten", -1), len(named & {"/" + f for f in files})),
        warning().get("message", "no warning"))
    first = min(re.findall(r"written over (?:\d+ times, first )?(\d\S+Z)", text) or [""])
    row(s.title + ": the first time that check shows is right for restore", "yes", "yes" if first >= good_until else "no: " + first)
    p = tool("restore", "--apply")
    row(s.title + ": restore without a time", "refused", "refused" if p.returncode == 2 and b"needs --before" in p.stderr else "exit %d" % p.returncode)
    there = lambda: len(s.versions("zpool/chunks/"))
    count_put = lambda p, words: "%d of %d" % (p.stdout.decode().count(words), count)
    before = there()
    p = tool("restore", "--before", first)
    row(s.title + ": restore without --apply shows, and changes nothing", "%d of %d" % (count, count), count_put(p, "  would put back the content of ") if there() == before else "changed")
    p = tool("restore", "--before", first, "--apply")
    row("%s: blocks brought back" % s.title, "%d of %d" % (count, count), count_put(p, "  put back the content of "), p.stderr.decode()[-200:])
    until(lambda: looked().get("status") == "done" and not looked().get("overwritten"), 60, every=1)
    row(s.title + ": the card after that", "0", str(looked().get("overwritten", 0)), warning().get("message", ""))
    row(s.title + ": files byte-exact afterwards", "%d of %d" % (len(files), len(files)), "%d of %d" % (fresh(), len(files)))
    before = there()
    p = tool("restore", "--before", first, "--apply")
    row(s.title + ": a second restore changes", "nothing", "nothing" if there() == before and p.returncode == 0 else "exit %d, %d versions more" % (p.returncode, there() - before))
    p = tool("check")
    row(s.title + ": overwritten blocks left", "0", (re.findall(r"(\d+) overwritten", p.stdout.decode()) or ["exit %d" % p.returncode])[0])
    s.drop("mac2")


# ---- old versions leave ------------------------------------------------------

def expiry_part(s):
    """The store's own 8-day rule on versions with dates in the past: which one
    leaves first, and what restore does then."""
    day = 86400
    now = time.time()
    at = lambda days: time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now - days * day))
    block = lambda n: "zpool/chunks/9999/9999999/%d_0_4" % (9999999000 + n)

    def put(n, days, content):
        h = {"x-minio-source-replication-request": "true", "x-minio-source-mtime": at(days)[:-1] + ".000000000Z"}
        method = ("DELETE", b"") if content is None else ("PUT", content)
        need(s.s3("root", method[0], block(n), method[1], h)[0] in (200, 204), "could not write a version with an old date")

    history = {
        1: ((20, b"good"), (10, b"bad1"), (5, b"good")),   # brought back; the first content is due
        2: ((20, b"good"), (10, b"bad1"), (5, b"bad2")),   # written over twice; the first content is due
        3: ((20, b"good"), (7, b"bad1")),                  # nothing is due
        4: ((20, b"good"), (10, None)),                    # deleted; all of it is due
        5: ((20, b"good"),),                               # old, but live
    }
    for n, versions in history.items():
        for days, content in versions:
            put(n, days, content)
    ids = {n: [] for n in history}

    def left():
        for n in history:
            ids[n] = [v[3][:10] for v in s.versions(block(n))]
        return ids

    until(lambda: len(left()[1]) == 2 and len(ids[2]) == 2 and not ids[4], 90, every=2)
    d = lambda *days: [at(x)[:10] for x in days]
    row("old versions leave 8 days after they were replaced, oldest first", "yes", "yes" if ids == {1: d(5, 10), 2: d(5, 10), 3: d(7, 20), 4: [], 5: d(20)} else str(ids))
    tool = lambda *a: sh("docker", "exec", s.cid("juicemount-manager"), "juicemount-manager", "blocks", *a, check=False)
    text = tool("check").stdout.decode()
    row("check: the last day for a block written over 7 days ago", at(-1)[:10], (re.findall(re.escape(block(3)) + r"  written over \S+  .* until (\S+)", text) or ["not listed"])[0])
    content = lambda n: s.s3("root", "GET", block(n))[1].decode()
    for n, title, want in ((1, "brought back before", "good"), (2, "written over twice", "bad2")):
        p = tool("restore", "--before", at(15), "--apply", block(n))
        row("the first content has left, block %s: restore" % title, "refuses, keeps " + want,
            "%s, keeps %s" % ("refuses" if p.returncode == 1 and b"NOT RESTORED: no content from before that time" in p.stdout else "exit %d" % p.returncode, content(n)))
    p = tool("restore", "--before", at(15), "--apply", block(3))
    row("the first content is still there: restore", "brings back good", "%s %s" % ("brings back" if p.returncode == 0 else "exit %d" % p.returncode, content(3)))
    for n in (1, 2, 3, 5):
        for v in s.versions(block(n)):
            s.s3("root", "DELETE", v[0], query="versionId=" + v[1])


# ---- a full disk -------------------------------------------------------------

def full_part(s):
    """The commands of "The disk is full" in server/COMPOSE-ROLLOUT.md, as they are there."""
    doc = (REPO / "server/COMPOSE-ROLLOUT.md").read_text()
    doc = doc[doc.index("**The disk is full.**"):]
    script = "\n".join(line[3:] for line in doc[doc.index("```bash\n") + 8:].split("```")[0].split("\n"))
    live = {v[:3] for v in s.versions("zpool/") if v[4] and v[2]}
    old = sum(not v[4] or not v[2] for v in s.versions("zpool/chunks/"))
    p = sh("bash", "-c", script.replace("docker compose ", str(s.root / "compose/jm-compose") + " "), check=False)
    now = s.versions("zpool/")
    row("full disk: old versions of blocks left", "0", str(sum(not v[4] or not v[2] for v in now if v[0].startswith("zpool/chunks/"))), "%d before; %s" % (old, (p.stderr.decode().strip() or "no error")[-200:]))
    gone = [v[0] for v in live - {v[:3] for v in now} if v[0].startswith("zpool/chunks/")]
    row("full disk: blocks in use that are gone", "0", str(len(gone)))


# ---- the server's mount stops ------------------------------------------------

def stop_part(s):
    """As in an upgrade: the mount stops while Redis does not answer."""
    sh("docker", "pause", s.cid("respproxy"))
    time.sleep(6)  # its watchdog has asked at least once
    t = time.time()
    p = sh("docker", "stop", "--time", "10", s.cid("juicefs"), check=False)
    code = sh("docker", "inspect", "-f", "{{.State.Status}} {{.State.ExitCode}}", s.cid("juicefs")).stdout.decode().strip()
    row("the server's mount stops by itself while Redis is away", "exited 0", code, "%.0f s %s" % (time.time() - t, p.stderr.decode().strip()[-200:]))
    sh("docker", "unpause", s.cid("respproxy"))


# ---- upgrade and rollback ----------------------------------------------------

def upgrade_part(s):
    row(s.title + ": JM_OBJ_VERSIONING in .env", "on", s.env.get("JM_OBJ_VERSIONING", "none"),
        next((x.strip() for x in s.text.splitlines() if "Versions:" in x), "the plan does not say"))
    if "turned on now" in s.text:  # 0.5.2 has them on already
        row(s.title + ": the plan says how much is in the trash", "yes", "yes" if re.search(r"In the trash now: \d+ GB, deleted in the last 7 days", s.text) else "no")
    row(s.title + ": a second upgrade sees that versions are on", "yes", "yes" if "Versions:  on (kept as it is)" in s.setup("new", "--upgrade", "--dry-run") else "no")
    rules = s.s3("root", "GET", "", query="lifecycle")[1].decode()
    row(s.title + ": old versions expire after", "8 days", "%s days" % (re.findall(r"<NoncurrentDays>(\d+)<", rules) or ["no rule:"])[0])
    versions_line(s)
    row(s.title + ": files from before the upgrade", "30 of 30", "%d of 30" % server_right(s, s.old))
    s.client("mac1", *s.MAC)
    ok = s.run("mac1", "echo x > /jfs/data/after && [ $(cat /jfs/data/after) = x ] && rm /jfs/data/after", check=False).returncode == 0
    row(s.title + ": the Mac approved before it works on", "yes", "yes" if ok else "no", s.keys["Mac"][0].split("-")[0] + " key")
    s.drop("mac1")


def rollback_part(s):
    got = "starts"
    try:
        s.setup("v0.5.2", "--upgrade", "--allow-downgrade")
    except SystemExit as e:
        got = str(e)[-600:]
    row("rollback to 0.5.2", "starts", got)
    if got == "starts":
        t = utcnow()
        row("rollback: files from before", "30 of 30", "%d of 30" % server_right(s, s.old))
        row("rollback: the server writes a dump", "yes", "yes" if until(lambda: s.dumps_since(t), DUMP_EVERY * 4, every=1) else "no")


# The parts of each install, in order. The installs run side by side.
PARTS = {
    "new": (policy_part, client_part, dumps_part, turn_part, card_part, blocks_part, expiry_part, full_part, stop_part),
    "v0.5.1": (policy_part, upgrade_part, dumps_part, turn_part, blocks_part),
    "v0.5.2": (policy_part, upgrade_part, dumps_part, turn_part, rollback_part),
}


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--keep", action="store_true", help="leave the containers and the work folder")
    ap.add_argument("--net", default="10.213", help="first two numbers of the lab's three Docker subnets")
    ap.add_argument("--first", type=int, default=21, help="third number of the first of them")
    ap.add_argument("--server", default=str(REPO / "server"), help="server folder to test (default: this checkout's)")
    ap.add_argument("--parts", default="policy,client,upgrade,dumps,turn,card,blocks,expiry,full,stop,rollback", help="comma list; blocks needs client (default: %(default)s)")
    a = ap.parse_args()
    name = os.environ.get("JM_LAB_PROJECT", "jm-keys-lab-%d" % os.getpid())
    lab = Lab(pathlib.Path(tempfile.mkdtemp(prefix="jm-keys-lab.")).resolve(), name, a.net, a.first, pathlib.Path(a.server).resolve())
    try:
        lab.up()
        print("%4ds three installs are up" % (time.time() - base.T0), flush=True)

        def run(ref):
            for part in PARTS[ref]:
                if part.__name__[:-len("_part")] in a.parts.split(","):
                    part(lab.stacks[ref])

        with ThreadPoolExecutor(3) as pool:
            list(pool.map(run, PARTS))
    finally:
        if a.keep:
            print("lab: kept projects %s-*, work folder %s" % (name, lab.work))
        else:
            lab.down()
    print("%d checks, %d wrong" % (len(base.rows), base.rows.count(False)))
    sys.exit(0 if base.rows and all(base.rows) else 1)


if __name__ == "__main__":
    main()
