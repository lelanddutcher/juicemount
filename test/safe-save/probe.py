"""Runs in the client container of run.sh: saves files in the ways of real programs, and counts what the server got wrong."""
import argparse
import collections
import errno
import faulthandler
import hashlib
import json
import os
import random
import re
import socket
import struct
import sys
import threading
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor


def last_look(look, limit, clock=time.time, pause=time.sleep):
    """Looks until nothing is wrong, or until a look that BEGAN after limit seconds is wrong. -> (what is wrong, former)

    look() returns what is wrong. One look at a folder of the second client can
    wait a minute for one file (a READ that is answered "try again"). What it read
    before that wait is old then: a file that it read just before the file's last
    save arrived is not a wrong file. The former rule took a look that ENDED after
    the limit for the last one. former is such a look, when it was not the last:
    (began, ended, what was wrong), else None.
    """
    end, former = clock() + limit, None
    while True:
        began, out = clock(), look()
        if out and former is None and began <= end < clock():
            former = (began, clock(), out)
        if not out or began > end:
            return out, former
        pause(1)


def self_test():
    """The rule of the last look, with a clock of its own. Prints nothing when it is right."""
    def run(answers, limit=45):
        now, left, looks = [0.0], list(answers), []

        def look():
            took, out = left.pop(0) if len(left) > 1 else left[0]
            looks.append(now[0])
            now[0] += took
            return out
        out, former = last_look(look, limit, clock=lambda: now[0], pause=lambda s: now.__setitem__(0, now[0] + s))
        return out, former, len(looks)
    wrong = ["note3.txt"]
    cases = {
        "a look that read a file before its last save and then waited a minute is not the last look":
            (run([(60, wrong), (0.1, [])]), ([], (0.0, 60.0, wrong), 2)),
        "a file that stays wrong fails, at a look that began after the time":
            (run([(1, wrong)]), (wrong, None, 24)),
        "a folder that is right is looked at once":
            (run([(0.1, [])]), ([], None, 1)),
        "a long look that is right ends it":
            (run([(1, wrong), (60, [])]), ([], None, 2)),
        "a file that is wrong before a long look and after it fails":
            (run([(60, wrong), (0.1, wrong)]), (wrong, (0.0, 60.0, wrong), 2)),
    }
    bad = ["%s: got %r, want %r" % (k, got, want) for k, (got, want) in cases.items() if got != want]
    print("\n".join(bad), end="\n" if bad else "")
    return 1 if bad else 0


if sys.argv[1:] == ["--self-test"]:
    sys.exit(self_test())

ap = argparse.ArgumentParser()
ap.add_argument("--saves", type=int, default=10)
ap.add_argument("--ways", default="textedit:36,quick:4,preview:4,blender:4,late:8")
ap.add_argument("--mounts", default="noac,product")
ap.add_argument("--wait", type=float, default=60, help="seconds that a save has to reach the server")
ap.add_argument("--limit", type=float, default=600, help="seconds after which the lab says where it hangs, and ends")
ap.add_argument("--strict", action="store_true", help="a deleted name that the second client keeps fails the lab too")
ap.add_argument("--export", required=True, help="the path that the server exports")
ap.add_argument("--export-b", default="", help="the path that the second client's server exports")
ap.add_argument("--second", type=float, default=0, help="seconds that the second client has to show each save; 0: only the last one is checked")
ap.add_argument("--watchers", type=int, default=2, help="readers that ask the second client's server itself, in NFS calls, the whole time")
ap.add_argument("--end", type=float, default=45, help="seconds that each side has to show the last save of each file")
ap.add_argument("--chase", type=float, default=0, help="seconds that a reader on the second client reads a file again and again, from the moment the new one takes its name")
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
    got = take(p)
    return got if isinstance(got, str) else digest(got)


def take(p):
    """-> the bytes of a file, or the name of the error"""
    for again in (True, False):
        try:
            with open(p, "rb") as f:
                return f.read()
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

    def __init__(self, port=21049, export=None):
        self.sock, self.xid = socket.create_connection(("127.0.0.1", port)), 1
        self.root = self.opaque(self.call(100005, 1, self.string((export or args.export).encode())), 4)[0]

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

    def once(self, proc, body):
        """One NFS call, not repeated. -> its status and the answer after it"""
        out = self.call(100003, proc, body)
        return struct.unpack_from(">I", out)[0], out[4:]

    def peek(self, path):
        """One look at a file, as a kernel that has nothing cached: the name, then its first 64 KiB. "error": no answer now."""
        fh = self.root
        for n in path.split("/"):
            status, out = self.once(3, self.string(fh) + self.string(n.encode()))
            if status:
                return {"error": status}
            fh = self.opaque(out, 0)[0]
        status, out = self.once(6, self.string(fh) + struct.pack(">QI", 0, 65536))
        if status:
            return {"error": status}
        got, at = {}, 4
        if out[3]:  # the attributes that came with the bytes
            got = {"size": struct.unpack_from(">Q", out, 24)[0], "number": struct.unpack_from(">Q", out, 56)[0],
                   "date": "%d.%09d" % struct.unpack_from(">II", out, 72)}
            at = 88
        data = self.opaque(out, at + 8)[0]
        return {**got, "end": struct.unpack_from(">I", out, at + 4)[0], "data": data, **told(data)}

    def read(self, path):
        fh, data, eof = self.find(path), b"", 0
        while not eof:
            b = self.nfs(6, self.string(fh) + struct.pack(">QI", len(data), 65536))
            at = 88 if b[3] else 4
            eof = struct.unpack_from(">I", b, at + 4)[0]
            data += self.opaque(b, at + 8)[0]
        return data

    def sha(self, path):
        try:
            return digest(self.read(path))
        except OSError as e:
            return name(e)

    def shows(self, path):
        """What the server says about a file: its attributes, then its bytes."""
        try:
            a = self.nfs(1, self.string(self.find(path)))  # GETATTR
            size, number = struct.unpack_from(">Q", a, 20)[0], struct.unpack_from(">Q", a, 52)[0]
            date = "%d.%09d" % struct.unpack_from(">II", a, 68)
            return {"size": size, "date": date, "number": number, **told(self.read(path))}
        except OSError as e:
            return {"error": name(e)}


wire = Wire()
wire_b = Wire(22049, args.export_b) if args.export_b else None


def told(data):
    """Each save says its own number in its first line."""
    m = re.match(rb"(\S+) save (\d+)\n", data[:80])
    return {"read": len(data), "save": int(m.group(2)) if m else None, "sha": digest(data)[:12]}


def shows(p):
    """What a mount says about a file: its attributes, then its bytes."""
    try:
        st = os.stat(p)
        with open(p, "rb") as f:
            data = f.read()
        return {"size": st.st_size, "date": "%d.%09d" % divmod(st.st_mtime_ns, 10**9), "number": st.st_ino, **told(data)}
    except OSError as e:
        return {"error": name(e)}


class Program:
    """One file that is saved again and again."""

    def __init__(self, mount, way, i):
        self.mount, self.way = mount, way
        # A few files share a folder: a held name must not hide its neighbours.
        self.dir = "%s-%s-%d" % (mount, way, i // 6)
        self.top = "/vol/%s/lab/%s" % (mount, self.dir)
        self.p = {"preview": "shot%d.psd", "blender": "proj%d.blend"}.get(way, "note%d.txt") % i
        self.other = {}  # another name that must be there -> its content
        self.bodies = []  # each save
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
        if args.chase:
            threading.Thread(target=self.chase, args=(time.time() + args.chase,), daemon=True).start()
        self.move(d + "/" + p, p, digest(body))
        self.gone("rmdir", os.rmdir, d)

    def chase(self, end):
        """A reader on the second client that has the file open while the new one takes its name."""
        p = self.at(OTHER, self.p)
        while time.time() < end:
            sha(p)
            count["reads"] += 1
            time.sleep(0.02)

    def everywhere(self, wait=True):
        """What each side says about the file: for a wrong answer of the second client. Its own two answers can take a minute."""
        p = self.inside(self.p)
        out = {"first server": wire.shows(p), "volume": shows(self.at(TRUTH, self.p))}
        if wait:
            out.update({"its mount": shows(self.at(OTHER, self.p)), "its server": wire_b.shows(p) if wire_b else None})
        return out

    def second(self, want):
        """The save is on the volume. The second client has --second seconds to show it."""
        p, began = self.at(OTHER, self.p), time.time()
        while sha(p) != want:
            if time.time() - began > args.second:
                note("second client: an older save", file=self.p, save=self.k, mount=self.mount, way=self.way,
                     seconds=round(time.time() - began, 1), **self.everywhere())
                return
            time.sleep(0.25)
        behind.append(time.time() - began)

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
                # Each save says its number, so that a wrong answer tells which save it is.
                head = b"%s save %d\n" % (self.p.encode(), k)
                body = (head + os.urandom(3000 + k - len(head))) * 9
                self.bodies.append(body)
                getattr(self, self.way)(k, body)
                self.last = digest(body)
                count["saves"] += 1
                if self.way == "quick":  # a person who saves again before the upload
                    end = time.time() + self.rnd.uniform(0, 3)
                    self.watch(self.last, lambda: time.time() > end, end + 60)
                elif not self.watch(self.last, lambda: sha(self.at(TRUTH, self.p)) == self.last, time.time() + args.wait):
                    if sha(self.at(TRUTH, self.p)) != self.last:
                        note("did not reach the server", file=self.p, save=k, mount=self.mount, way=self.way)
                elif args.second:
                    self.second(self.last)
        except OSError:
            pass  # counted as "gave up"
        except Exception as e:
            note("the lab itself", what=repr(e), file=self.p)
        for t in self.later:
            t.join()


stop = threading.Event()
behind = []  # seconds until the second client showed a save
said = set()


def judge(who, j, got, newest):
    """What one look at a file of the second client says. A save's bytes are whole, and no older save comes after a newer one."""
    data, k = got.pop("data"), got["save"]
    bodies = list(j.bodies)
    kind = None
    if k is None or k >= len(bodies) or data != bodies[k]:
        kind = "%s: bytes of no save" % who
        for i, b in enumerate(bodies):  # say what they are like
            n = min(len(data), len(b))
            if n and data[:n] == b[:n]:
                got["like"] = "save %d, %d of its %d bytes, then %d more" % (i, n, len(b), len(data) - n)
    elif got.get("size", len(data)) != len(data):
        kind = "%s: the size does not fit the bytes" % who
    elif k < newest.get(j, 0):
        kind = "%s: an older save after a newer one" % who
        got["newer"] = newest[j]
    newest[j] = max(newest.get(j, 0), k if k is not None and k < len(bodies) and data == bodies[k] else 0)
    if kind and (kind, j, k) not in said:
        said.add((kind, j, k))
        note(kind, file=j.p, mount=j.mount, way=j.way, save=j.k, got=got, **j.everywhere(wait=False))


def watcher(jobs):
    """Asks the second client's server about each file, again and again. Nothing is cached in between."""
    w, newest = Wire(22049, args.export_b), {}
    while not stop.is_set():
        for j in jobs:
            try:
                got = w.peek(j.inside(j.p))
            except (OSError, struct.error) as e:
                note("the lab itself", what="watcher: %r" % e)
                return
            count["looks"] += 1
            if "error" not in got:
                judge("second server", j, got, newest)
        time.sleep(0.05)


def reader(dirs):
    """The second client reads everything all the time."""
    newest = {}
    while not stop.is_set():
        for d in dirs:
            try:
                for n in os.listdir("%s/lab/%s" % (OTHER, d)):
                    got = take("%s/lab/%s/%s" % (OTHER, d, n))
                    count["reads"] += 1
                    if isinstance(got, str):
                        if got not in ("ENOENT", "ESTALE", "EISDIR"):
                            note("second client: read " + got, file=n)
                    elif (d, n) in by_file:
                        judge("second client", by_file[d, n], {"data": got, **told(got)}, newest)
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
by_file = {(j.dir, j.p): j for j in jobs}
threads = [threading.Thread(target=j.run) for j in jobs]
readers = [threading.Thread(target=reader, args=(dirs[i::3],), daemon=True) for i in range(3)]
if wire_b:
    readers += [threading.Thread(target=watcher, args=(jobs[i::args.watchers],), daemon=True) for i in range(args.watchers)]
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


late = []  # what the second client showed in place of a last save, and how long


def instead(d, n, g, w, seen):
    """The second client shows other bytes than the last save of a file: what they are, once for each file."""
    j = by_file.get((d, n))
    if not j or n in seen or g is None:
        return
    sums = [digest(b) for b in j.bodies]
    rec = {"dir": d, "file": n, "way": j.way, "saves": len(sums), "at": round(time.time() - T0 - took, 1),
           "showed": "save %d" % sums.index(g) if g in sums else "bytes of no save" if len(g) == 64 else g}
    try:
        st = os.stat(j.at(OTHER, j.p))
        rec["its mount"] = {"size": st.st_size, "date": "%d.%09d" % divmod(st.st_mtime_ns, 10**9), "number": st.st_ino}
    except OSError as e:
        rec["its mount"] = {"error": name(e)}
    if w:
        try:
            rec["its server"] = {k: v for k, v in w.peek(j.inside(j.p)).items() if k != "data"}
        except (OSError, struct.error) as e:
            rec["its server"] = {"error": repr(e)}
    seen[n] = rec
    if rec["showed"] == "bytes of no save":
        note("end, second client: bytes of no save", **rec)


early = []  # looks that the former rule took for the end (last_look)


def settle(d, who, root):
    """Looks at one folder until it is right, or until its time (--end) is over: last_look."""
    seen = {}
    w = Wire(22049, args.export_b) if root == OTHER and args.export_b else None

    def look():
        out, got = [], walk(root, d)
        for n in sorted(set(got) | set(want.get(d, {}))):
            w_, g = want.get(d, {}).get(n), got.get(n)
            if w_ != g:
                kind = "conflict copy" if "conflict" in n else "name too many" if w_ is None else "missing" if g is None else "wrong content"
                out.append(("end, %s: %s" % (who, kind), {"dir": d, "file": n, "got": (g or "")[:12]}))
                if root == OTHER and kind == "wrong content":
                    instead(d, n, g, w, seen)
            elif n in seen and "seconds" not in seen[n]:
                seen[n]["seconds"] = round(time.time() - T0 - took, 1)
        return out

    out, former = last_look(look, args.end)
    for _, what in out:
        what.update({k: v for k, v in seen.get(what["file"], {}).items() if k not in what})
    with lock:
        late.extend(seen.values())
        if former:
            early.append({"who": who, "dir": d, "began": round(former[0] - T0 - took, 1), "ended": round(former[1] - T0 - took, 1),
                          "wrong": [what["file"] for _, what in former[2]], "after": [what["file"] for _, what in out]})
    return out


with ThreadPoolExecutor(6) as pool:
    left = [x for out in pool.map(lambda a: settle(*a), [(d, *v) for v in VIEWS for d in dirs]) for x in out]
for kind, what in left:
    j = by_file.get((what["dir"], what["file"]))
    if j and kind == "end, second client: wrong content":
        what.update(j.everywhere())
    note(kind, **what)
settled = time.time() - T0 - took
try:
    spool = json.load(urllib.request.urlopen("http://127.0.0.1:21050/spool", timeout=5))
except Exception as e:
    spool = str(e)
behind.sort()
json.dump({"began": T0, "counts": dict(count), "events": events, "spool": spool,
           "second client, seconds behind": [round(b, 2) for b in behind], "second client, late at the end": late,
           "looks that the former rule took for the end": early}, open("/var/jm/report.json", "w"), indent=1)
known = {} if args.strict else {k: v for k, v in sorted(count.items()) if k == "end, second client: name too many"}
wrong = {k: v for k, v in sorted(count.items()) if k not in ("saves", "reads", "looks", "stale once", *known)}
longest = collections.defaultdict(float)
for e in events:
    longest[e["kind"]] = max(longest[e["kind"]], e.get("seconds", 0))
print("%d of %d saves in %.0f s, the end was right after %.0f s; the second client read %d files, its server was asked %d times; %d stale once; load %.0f" % (
    count["saves"], len(jobs) * args.saves, took, settled, count["reads"], count["looks"], count["stale once"], os.getloadavg()[0]))
for k, v in wrong.items():
    print("  %4d  %-45s longest %.1f s" % (v, k, longest[k]))
for k, v in known.items():
    print("  %4d  known: %s" % (v, k))
if late:
    print("  after the last save the second client showed other bytes of %d files: %s; the last one was right after %s s" % (
        len(late), ", ".join("%d times %s" % (v, k) for k, v in sorted(collections.Counter(
            "an older save" if x["showed"].startswith("save ") else x["showed"] for x in late).items())),
        max((x.get("seconds", 0) for x in late), default=0) if all("seconds" in x for x in late) else "more than %d" % args.end))
for e in early:
    print("  a look at %s of the %s began %.1f s after the last save and ended after %.1f s: %s was wrong in it, %s after it" % (
        e["dir"], e["who"], e["began"], e["ended"], ", ".join(e["wrong"]), ", ".join(e["after"]) or "nothing"))
if behind:
    print("  the second client showed a save after %.1f s (half of them), %.1f s (the slowest of %d)" % (behind[len(behind) // 2], behind[-1], len(behind)))
ok = not wrong and count["saves"] == len(jobs) * args.saves
print("PASS" if ok else "FAIL")
sys.exit(0 if ok else 1)
