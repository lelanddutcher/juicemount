"""Runs in the client container of run.sh: saves files in the ways of real programs, and counts what the server got wrong."""
import argparse
import collections
import errno
import faulthandler
import hashlib
import json
import os
import random
import socket
import struct
import sys
import threading
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor

ap = argparse.ArgumentParser()
ap.add_argument("--saves", type=int, default=10)
ap.add_argument("--ways", default="textedit:36,quick:4,preview:4,blender:4,late:8")
ap.add_argument("--mounts", default="noac,product")
ap.add_argument("--wait", type=float, default=60, help="seconds that a save has to reach the server")
ap.add_argument("--limit", type=float, default=600, help="seconds after which the lab says where it hangs, and ends")
ap.add_argument("--strict", action="store_true", help="a deleted name that the second client keeps fails the lab too")
ap.add_argument("--export", required=True, help="the path that the server exports")
args = ap.parse_args()

# The program's mount is /vol/<mount>. /volb is a second client's server. /mnt/t is the volume itself, with no cache.
OTHER, TRUTH = "/volb", "/mnt/t"
T0 = time.time()
lock = threading.Lock()
count = collections.Counter()
events = []


def note(kind, **what):
    with lock:
        count[kind] += 1
        events.append({"t": round(time.time() - T0, 2), "kind": kind, **what})


def name(e):
    return errno.errorcode.get(e.errno, str(e.errno))


def digest(b):
    return hashlib.sha256(b).hexdigest()


def sha(p):
    for again in (True, False):
        try:
            with open(p, "rb") as f:
                return digest(f.read())
        except OSError as e:
            # At the end of an upload a file gets its number on the volume. Linux
            # calls a file stale when its number changes, once; macOS takes it.
            if e.errno != errno.ESTALE or not again:
                return name(e)
            count["stale once"] += 1


def watchdog():
    """Say how far it is; a lab that hangs says where, and ends."""
    while time.time() - T0 < args.limit:
        time.sleep(30)
        print("%4.0f s: %d saves, %d reads, %d things wrong" % (time.time() - T0, count["saves"], count["reads"], len(events)), file=sys.stderr, flush=True)
    print("no end after %d s. Each thread, and what the kernel does for it:" % args.limit, file=sys.stderr)
    faulthandler.dump_traceback()
    for t in os.listdir("/proc/self/task"):
        with open("/proc/self/task/%s/wchan" % t) as f:
            print(t, f.read(), file=sys.stderr)
    sys.stderr.flush()
    os._exit(3)


threading.Thread(target=watchdog, daemon=True).start()


class Wire(threading.local):
    """Asks the server itself, in NFS calls. A second mount would answer from its own cache."""

    def __init__(self):
        self.sock, self.xid = socket.create_connection(("127.0.0.1", 21049)), 1
        self.root = self.opaque(self.call(100005, 1, self.string(args.export.encode())), 4)[0]

    @staticmethod
    def string(b):
        return struct.pack(">I", len(b)) + b + bytes(-len(b) % 4)

    @staticmethod
    def opaque(b, at):
        n = struct.unpack_from(">I", b, at)[0]
        return b[at + 4:at + 4 + n], at + 4 + n + -n % 4

    def exactly(self, n):
        b = b""
        while len(b) < n:
            more = self.sock.recv(n - len(b))
            if not more:
                raise ConnectionError("the server closed the connection")
            b += more
        return b

    def call(self, prog, proc, body):
        self.xid += 1
        unix = struct.pack(">I", 0) + self.string(b"lab") + struct.pack(">III", 0, 0, 0)
        msg = struct.pack(">IIIIII", self.xid, 0, 2, prog, 3, proc) + struct.pack(">I", 1) + self.string(unix) + bytes(8) + body
        self.sock.sendall(struct.pack(">I", 1 << 31 | len(msg)) + msg)
        out, last = b"", 0
        while not last:
            head = struct.unpack(">I", self.exactly(4))[0]
            last, out = head >> 31, out + self.exactly(head & 0x7fffffff)
        return out[24:]  # xid, reply, accepted, an empty verifier, success

    def nfs(self, proc, body):
        """-> the answer after its status. "Try later" is no answer: the kernel asks again too."""
        end = time.time() + 60
        while True:
            out = self.call(100003, proc, body)
            status = struct.unpack_from(">I", out)[0]
            if status == 0:
                return out[4:]
            if status != 10008 or time.time() > end:
                raise OSError({2: errno.ENOENT, 5: errno.EIO, 20: errno.ENOTDIR, 70: errno.ESTALE, 10008: errno.EBUSY}.get(status, status), "NFS %d" % status)
            time.sleep(0.1)

    def find(self, path):
        fh = self.root
        for n in path.split("/"):
            fh = self.opaque(self.nfs(3, self.string(fh) + self.string(n.encode())), 0)[0]
        return fh

    def has(self, path):
        try:
            return bool(self.find(path))
        except OSError as e:
            if e.errno == errno.ENOENT:
                return False
            raise

    def list(self, path):
        fh, out, cookie, verf, eof = self.find(path), [], 0, bytes(8), 0
        while not eof:
            b = self.nfs(16, self.string(fh) + struct.pack(">Q", cookie) + verf + struct.pack(">I", 32768))
            at = 88 if b[3] else 4
            verf, at = b[at:at + 8], at + 8
            while struct.unpack_from(">I", b, at)[0]:
                n, at = self.opaque(b, at + 12)
                cookie, at = struct.unpack_from(">Q", b, at)[0], at + 8
                out.append(n.decode())
            eof = struct.unpack_from(">I", b, at + 4)[0]
        return [n for n in out if n not in (".", "..")]

    def sha(self, path):
        try:
            fh, data, eof = self.find(path), b"", 0
            while not eof:
                b = self.nfs(6, self.string(fh) + struct.pack(">QI", len(data), 65536))
                at = 88 if b[3] else 4
                eof = struct.unpack_from(">I", b, at + 4)[0]
                data += self.opaque(b, at + 8)[0]
            return digest(data)
        except OSError as e:
            return name(e)


wire = Wire()


class Program:
    """One file that is saved again and again."""

    def __init__(self, mount, way, i):
        self.mount, self.way = mount, way
        # A few files share a folder: a held name must not hide its neighbours.
        self.dir = "%s-%s-%d" % (mount, way, i // 6)
        self.top = "/vol/%s/lab/%s" % (mount, self.dir)
        self.p = {"preview": "shot%d.psd", "blender": "proj%d.blend"}.get(way, "note%d.txt") % i
        self.other = {}  # another name that must be there -> its content
        self.last = ""
        self.rnd = random.Random("%s%s%d" % (mount, way, i))

    def at(self, root, p):
        return "%s/lab/%s/%s" % (root, self.dir, p)

    def inside(self, p):
        return "lab/%s/%s" % (self.dir, p)

    def step(self, call, fn, done):
        """One call of the program. An error is counted; then it is repeated until it is done, so that the run goes on."""
        began = time.time()
        first = None
        while True:
            try:
                r = fn()
                break
            except OSError as e:
                if first is None:
                    first = name(e)
                elif done():
                    r = None
                    break
                if time.time() - began > 60:
                    note("gave up", call=call, error=first, file=self.p, save=self.k, mount=self.mount, way=self.way)
                    raise
                time.sleep(0.2)
        if first:
            note("error: %s %s" % (call.split()[0], first), call=call, file=self.p, save=self.k, mount=self.mount, way=self.way, seconds=round(time.time() - began, 2))
        return r

    def write(self, p, body):
        def go():
            with open(self.top + "/" + p, "wb") as f:
                f.write(body)
                f.flush()
                os.fsync(f.fileno())
        self.step("write %s" % p, go, lambda: False)

    def rename(self, a, b):
        x, y = self.top + "/" + a, self.top + "/" + b
        want = self.moving
        self.step("rename %s %s" % (a, b), lambda: os.rename(x, y), lambda: not wire.has(self.inside(a)) and wire.sha(self.inside(b)) == want)

    def gone(self, call, fn, p):
        self.step("%s %s" % (call, p), lambda: fn(self.top + "/" + p), lambda: not wire.has(self.inside(p)))
        self.old.add(p)

    def move(self, a, b, content):
        self.moving = content
        self.rename(a, b)

    # --- the programs, step by step as measured on a Mac ---
    def textedit(self, k, body):
        p = self.p
        d, old = "%s.sb-%08x-aB1c%02d" % (p, k, k), "%s.sb-%08x-xY9z%02d" % (p, k, k)
        self.step("mkdir %s" % d, lambda: os.mkdir(self.top + "/" + d), lambda: wire.has(self.inside(d)))
        self.write(d + "/" + p, body)
        if k:
            self.move(p, old, self.last)
        self.move(d + "/" + p, p, digest(body))
        if k:
            self.gone("unlink", os.remove, old)
        self.gone("rmdir", os.rmdir, d)

    quick = textedit

    def preview(self, k, body):
        p = self.p
        self.write(p + ".new", body)
        hidden = ".nfs.%08X" % (0x20030000 + k + 1000 * int(self.p[4:-4]))
        if k:
            self.move(p, hidden, self.last)
        self.move(p + ".new", p, digest(body))
        if k:
            def later():
                time.sleep(self.rnd.uniform(7, 16))
                self.k = k
                self.gone("unlink", os.remove, hidden)
            t = threading.Thread(target=later)
            t.start()
            self.later.append(t)

    def blender(self, k, body):
        p = self.p
        self.write(p + "@", body)
        if k:
            self.move(p, p + "1", self.last)
            self.other = {p + "1": self.last}
        self.move(p + "@", p, digest(body))

    def late(self, k, body):
        """TextEdit's way on a slow computer: the upload of the new file starts while the program still moves it."""
        p, d = self.p, "%s.sb-%08x-aB1c%02d" % (self.p, k, k)
        self.step("mkdir %s" % d, lambda: os.mkdir(self.top + "/" + d), lambda: wire.has(self.inside(d)))
        self.write(d + "/" + p, body)
        time.sleep(self.rnd.uniform(4.5, 6.5))  # an upload starts about 5 seconds after the last write
        self.move(d + "/" + p, p, digest(body))
        self.gone("rmdir", os.rmdir, d)

    def look(self, want):
        """What the server shows now against what the program made. -> the kinds of wrong answers"""
        out = {}
        for where, stat, ls in (("program", lambda: os.lstat(self.top + "/" + self.p), lambda: os.listdir(self.top)),
                                ("server", lambda: wire.find(self.inside(self.p)), lambda: wire.list("lab/" + self.dir))):
            try:
                stat()
            except OSError as e:
                out["%s: name denied" % where] = name(e)
            old = set(self.old)  # before the look: a thread of Preview's deletes meanwhile
            try:
                have = ls()
                if self.p not in have:
                    out["%s: name not in the list" % where] = "not listed"
                for g in old.intersection(have):
                    out["%s: gone name in the list" % where] = g
            except OSError as e:
                out["%s: folder denied" % where] = name(e)
        for where, got in (("program", sha(self.top + "/" + self.p)), ("server", wire.sha(self.inside(self.p)))):
            if got != want and "%s: name denied" % where not in out:
                out["%s: wrong bytes" % where if len(got) == 64 else "%s: no read, %s" % (where, got)] = got[:12]
        for g in list(self.old)[-3:]:
            if wire.has(self.inside(g)):
                out["server: gone name found"] = g
        return out

    def watch(self, want, arrived, end):
        """Look all the time until the save is on the volume and every answer is right."""
        wrong, pause = {}, 0.05
        while True:
            now, t = self.look(want), time.time()
            for kind, what in now.items():
                wrong.setdefault(kind, (t, what))
            for kind in [k for k in wrong if k not in now]:
                since, what = wrong.pop(kind)
                note(kind, what=what, seconds=round(t - since, 2), file=self.p, save=self.k, mount=self.mount, way=self.way)
            there = arrived()
            if there and not now or t > end:
                for kind, (since, what) in wrong.items():
                    if "gone name" in kind:
                        self.old.discard(what)  # counted; the end finds it again
                    note(kind, what=what, seconds=round(t - since, 2), still=True, volume=sha(self.at(TRUTH, self.p)) == want, file=self.p, save=self.k, mount=self.mount, way=self.way)
                return there
            # Often at first, and while something is wrong; the machine is shared.
            pause = 0.05 if now else min(pause * 1.5, 0.5)
            time.sleep(pause)

    def run(self):
        self.old, self.later = set(), []
        try:
            for k in range(args.saves):
                self.k = k
                body = os.urandom(3000 + k) * 9
                getattr(self, self.way)(k, body)
                self.last = digest(body)
                count["saves"] += 1
                if self.way == "quick":  # a person who saves again before the upload
                    end = time.time() + self.rnd.uniform(0, 3)
                    self.watch(self.last, lambda: time.time() > end, end + 60)
                elif not self.watch(self.last, lambda: sha(self.at(TRUTH, self.p)) == self.last, time.time() + args.wait):
                    if sha(self.at(TRUTH, self.p)) != self.last:
                        note("did not reach the server", file=self.p, save=k, mount=self.mount, way=self.way)
        except OSError:
            pass  # counted as "gave up"
        except Exception as e:
            note("the lab itself", what=repr(e), file=self.p)
        for t in self.later:
            t.join()


stop = threading.Event()


def reader(dirs):
    """The second client reads everything all the time."""
    while not stop.is_set():
        for d in dirs:
            try:
                for n in os.listdir("%s/lab/%s" % (OTHER, d)):
                    got = sha("%s/lab/%s/%s" % (OTHER, d, n))
                    count["reads"] += 1
                    if len(got) < 64 and got not in ("ENOENT", "ESTALE", "EISDIR"):
                        note("second client: read " + got, file=n)
            except OSError as e:
                note("second client: folder " + name(e), file=d)
            time.sleep(0.1)


def walk(root, d):
    out = {}
    if not root:
        try:
            return {n: wire.sha("lab/%s/%s" % (d, n)) for n in wire.list("lab/" + d)}
        except OSError as e:
            return {"(the folder)": name(e)}
    try:
        for n in os.listdir("%s/lab/%s" % (root, d)):
            out[n] = sha("%s/lab/%s/%s" % (root, d, n))
    except OSError as e:
        out["(the folder)"] = name(e)
    return out


jobs = [Program(m, w.split(":")[0], i) for m in args.mounts.split(",") for w in args.ways.split(",") for i in range(int(w.split(":")[1]))]
dirs = sorted({j.dir for j in jobs})
for m, d in {(j.mount, j.dir) for j in jobs}:
    os.makedirs("/vol/%s/lab/%s" % (m, d), exist_ok=True)
end = time.time() + 30
while time.time() < end and not all(os.path.isdir("%s/lab/%s" % (r, d)) for r in (OTHER, TRUTH) for d in dirs):
    time.sleep(0.2)
threads = [threading.Thread(target=j.run) for j in jobs]
readers = [threading.Thread(target=reader, args=(dirs[i::3],), daemon=True) for i in range(3)]
[t.start() for t in readers + threads]
[t.join() for t in threads]
took = time.time() - T0
stop.set()

# The end: every file on the volume and through both servers.
want = {}
for j in jobs:
    if j.last:
        want.setdefault(j.dir, {}).update({j.p: j.last, **j.other})
# Each folder on its own, until it is right or its time is over: the first look
# at a slow second client takes longer than an upload.
VIEWS = (("volume", TRUTH), ("server", ""), ("second client", OTHER))


def settle(d, who, root):
    end = time.time() + 45
    while True:
        out, got = [], walk(root, d)
        for n in sorted(set(got) | set(want.get(d, {}))):
            w, g = want.get(d, {}).get(n), got.get(n)
            if w != g:
                kind = "conflict copy" if "conflict" in n else "name too many" if w is None else "missing" if g is None else "wrong content"
                out.append(("end, %s: %s" % (who, kind), {"dir": d, "file": n, "got": (g or "")[:12]}))
        if not out or time.time() > end:
            return out
        time.sleep(1)


with ThreadPoolExecutor(6) as pool:
    left = [x for out in pool.map(lambda a: settle(*a), [(d, *v) for v in VIEWS for d in dirs]) for x in out]
for kind, what in left:
    note(kind, **what)
settled = time.time() - T0 - took
try:
    ask = urllib.request.Request("http://127.0.0.1:21050/spool")
    token = "/var/jm/a/.config/JuiceMount/service/control-21050.token"
    if os.path.exists(token):  # a build from before the token has none
        ask.add_header(*open(token).read().strip().split(": "))
    spool = json.load(urllib.request.urlopen(ask, timeout=5))
except Exception as e:
    spool = str(e)
json.dump({"began": T0, "counts": dict(count), "events": events, "spool": spool}, open("/var/jm/report.json", "w"), indent=1)
known = {} if args.strict else {k: v for k, v in sorted(count.items()) if k == "end, second client: name too many"}
wrong = {k: v for k, v in sorted(count.items()) if k not in ("saves", "reads", "stale once", *known)}
longest = collections.defaultdict(float)
for e in events:
    longest[e["kind"]] = max(longest[e["kind"]], e.get("seconds", 0))
print("%d of %d saves in %.0f s, the end was right after %.0f s; the second client read %d files; %d stale once; load %.0f" % (
    count["saves"], len(jobs) * args.saves, took, settled, count["reads"], count["stale once"], os.getloadavg()[0]))
for k, v in wrong.items():
    print("  %4d  %-45s longest %.1f s" % (v, k, longest[k]))
for k, v in known.items():
    print("  %4d  known: %s" % (v, k))
ok = not wrong and count["saves"] == len(jobs) * args.saves
print("PASS" if ok else "FAIL")
sys.exit(0 if ok else 1)
