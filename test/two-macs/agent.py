#!/usr/bin/env python3
"""agent.py: the part of the two-Mac test that runs on each Mac.

    agent.py NAME ROOT HOST:PORT TOKENFILE

It connects to the driver (drive.py) and does what the driver says, with plain
file calls and only below ROOT, a folder on the mounted volume. It has no
command that starts a program, but one: "bincp" runs /bin/cp of a file that the
agent made itself. Python 3.9 or later, no other module.

The word in TOKENFILE proves the agent to the driver. Nothing proves the driver
to the agent, and the line is not encrypted: use it in your own network only, and
on a Mac with other work on it start it in a sandbox (README.md).

Every file that it saves describes itself: each 4 KiB block starts with the
save's id, the id of the version that the save was made from, the size and the
number of the block. A reader can tell which save it sees, and a mix of two.
"""
import hashlib
import json
import os
import queue
import re
import shutil
import socket
import stat
import subprocess
import sys
import tempfile
import threading
import time

BLOCK = 4096
ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9.-]{0,79}")  # an id becomes a part of file names
MAGIC = b"TWOMACS1"
now = time.monotonic


def block(sid, parent, size, n):
    head = b"%s %s %s %d %d\n" % (MAGIC, sid.encode(), (parent or "-").encode(), size, n)
    fill = hashlib.sha256(b"%s:%d" % (sid.encode(), n)).hexdigest().encode() + b"\n"
    return (head + fill * (BLOCK // len(fill) + 1))[:BLOCK]


def content(sid, parent, size):
    blocks = (size + BLOCK - 1) // BLOCK
    return b"".join(block(sid, parent, size, n) for n in range(blocks))[:size]


def verify(data):
    """What a reader sees: {id, parent, size} and, if it is not one whole save, why."""
    if not data:
        return {"id": None, "size": 0, "bad": "empty"}
    ids, parent, bad = [], None, None
    for n in range((len(data) + BLOCK - 1) // BLOCK):
        got = data[n * BLOCK:(n + 1) * BLOCK]
        if len(got) < 200 and ids and got == block(ids[-1], parent, len(data), n)[:len(got)]:
            continue  # a last piece that is too short for its first line
        head = got[:200].split(b"\n", 1)[0].split(b" ")
        if head[0] != MAGIC or len(head) != 5:
            bad = bad or ("zeros" if not got.strip(b"\0") else "foreign bytes") + " in block %d" % n
            continue
        sid, par = head[1].decode(), head[2].decode()
        if sid not in ids:
            ids.append(sid)
            if len(ids) == 1:
                parent = None if par == "-" else par
        if head[3] != b"%d" % len(data):
            bad = bad or "%d bytes of a save of %s" % (len(data), head[3].decode())
        elif int(head[4]) != n or got != block(sid, None if par == "-" else par, len(data), n)[:len(got)]:
            bad = bad or "wrong bytes in block %d" % n
    if len(ids) > 1:
        bad = "a mix of saves"
    out = {"id": ids[0] if ids else None, "parent": parent, "size": len(data)}
    if bad:
        out.update(bad=bad, ids=ids[:6])
    return out


class Agent:
    def __init__(self, name, root):
        self.name, self.root = name, os.path.realpath(root)
        self.handles, self.workers = {}, {}
        self.temp = tempfile.mkdtemp(prefix="two-macs-")

    def path(self, rel):
        full = os.path.normpath(os.path.join(self.root, rel))
        if full != self.root and not full.startswith(self.root + os.sep):
            raise ValueError("outside the test folder: %r" % rel)
        return full

    # --- operations: each gets the command and returns a dict -------------

    def op_info(self, c):
        a, b = os.stat(self.root), os.stat("/")
        return {"root": self.root, "own_volume": a.st_dev != b.st_dev, "system": " ".join(os.uname()[:3]), "python": sys.version.split()[0]}

    def op_sleep(self, c):
        time.sleep(c["s"])

    def op_mkdir(self, c):
        os.makedirs(self.path(c["path"]), mode=0o777, exist_ok=bool(c.get("ok")))

    def op_save(self, c):
        path, sid, size, how = self.path(c["path"]), c["id"], c.get("size", 65536), c["how"]
        data = content(sid, c.get("parent"), size)
        folder, base = os.path.split(path)
        tmp = os.path.join(folder, ".%s.%s.tmp" % (base, sid))

        def write(to, flags):
            fd = os.open(to, flags, 0o666)
            try:
                view = memoryview(data)
                while view:
                    view = view[os.write(fd, view[:c.get("chunk", 1 << 20)]):]
                if how == "inplace":  # else the end of a longer old version stays behind the save
                    os.ftruncate(fd, len(data))
                if c.get("fsync", how != "cp"):
                    os.fsync(fd)
            finally:
                os.close(fd)

        if how == "new":
            write(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL)
        elif how == "cp":  # what cp and many exporters do: empty the file, then write it
            write(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC)
        elif how == "bincp":
            local = os.path.join(self.temp, sid)
            with open(local, "wb") as f:
                f.write(data)
            try:
                r = subprocess.run(["/bin/cp", local, path], capture_output=True, text=True)
            finally:
                os.unlink(local)
            if r.returncode:
                raise OSError(0, "cp: " + r.stderr.strip()[-200:])
        elif how == "rename":  # an editor's safe save
            write(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL)
            os.rename(tmp, path)
        elif how == "swap":  # a safe save that first moves the old version away
            write(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL)
            old = os.path.join(folder, ".%s.%s.old" % (base, sid))
            os.rename(path, old)
            os.rename(tmp, path)
            os.unlink(old)
        elif how == "inplace":
            write(path, os.O_WRONLY)
        else:
            raise ValueError("unknown way to save: " + how)
        return {"id": sid, "parent": c.get("parent")}

    def op_edit(self, c):
        """Read the file, then save a new version of what was read."""
        seen = None
        for _ in range(c.get("tries", 5)):
            try:
                with open(self.path(c["path"]), "rb") as f:
                    seen = verify(f.read())
            except FileNotFoundError:
                if not c.get("create"):
                    raise
                seen = {"id": None}
            if not seen.get("bad"):
                break
            time.sleep(0.3)
        if seen.get("bad"):
            return {"skipped": "read: " + seen["bad"], "ids": seen.get("ids")}
        time.sleep(c.get("think", 0))
        began = now()
        try:
            self.op_save(dict(c, parent=seen["id"]))
        except OSError as e:
            return {"id": c["id"], "parent": seen["id"], "began": began, "err": self.word(e)}
        return {"id": c["id"], "parent": seen["id"], "began": began}

    def op_read(self, c):
        with open(self.path(c["path"]), "rb") as f:
            return verify(f.read())

    def op_watch(self, c):
        """Look every c["every"] s until the path shows c["want"]: a save's id, or "gone"."""
        path, want, end, looks, odd = self.path(c["path"]), c["want"], now() + c["timeout"], 0, {}
        first, longest = None, 0.0  # what the first look saw, and how long the longest look took
        while True:
            looks += 1
            began = now()
            try:
                with open(path, "rb") as f:
                    v = verify(f.read())
                saw = v.get("bad") or v["id"]
            except FileNotFoundError:
                saw = "gone"
            except OSError as e:
                saw = self.word(e)
            t = now()
            first, longest = saw if looks == 1 else first, max(longest, t - began)
            if saw == want:
                return {"seen": t, "looks": looks, "odd": odd, "first": first, "longest": longest}
            if saw not in (c.get("was"), "gone"):
                odd[saw] = odd.get(saw, 0) + 1
            if t > end:
                return {"err": "not seen", "last": saw, "looks": looks, "odd": odd, "first": first, "longest": longest}
            time.sleep(c.get("every", 0.05))

    def op_open(self, c):
        self.handles[c["h"]] = os.open(self.path(c["path"]), {"r": os.O_RDONLY, "rw": os.O_RDWR}[c.get("mode", "r")])

    def op_hread(self, c):
        data = os.pread(self.handles[c["h"]], c["blocks"] * BLOCK, c["at"] * BLOCK)
        ids = []
        for n in range(0, len(data), BLOCK):
            head = data[n:n + 200].split(b"\n", 1)[0].split(b" ")
            sid = head[1].decode() if head[0] == MAGIC and len(head) == 5 else "foreign bytes"
            if sid not in ids:
                ids.append(sid)
        return {"ids": ids, "bytes": len(data)}

    def op_hwrite(self, c):  # writes the whole file through the handle
        fd = self.handles[c["h"]]
        os.pwrite(fd, content(c["id"], c.get("parent"), c["size"]), 0)
        os.fsync(fd)
        return {"id": c["id"], "parent": c.get("parent")}

    def op_hclose(self, c):
        os.close(self.handles.pop(c["h"]))

    def op_rename(self, c):
        os.rename(self.path(c["path"]), self.path(c["to"]))

    def op_unlink(self, c):
        os.unlink(self.path(c["path"]))

    def op_rmseen(self, c):
        """Read the file, then delete it: says which save the person saw."""
        try:
            with open(self.path(c["path"]), "rb") as f:
                seen = verify(f.read())
        except FileNotFoundError:
            return {"saw": "gone"}
        time.sleep(c.get("think", 0))
        last = None
        if c.get("again"):  # what the Mac shows just before the delete
            try:
                with open(self.path(c["path"]), "rb") as f:
                    v = verify(f.read())
                last = v.get("bad") or v["id"]
            except FileNotFoundError:
                last = "gone"
        began = now()
        try:
            os.unlink(self.path(c["path"]))
        except OSError as e:
            return {"saw": seen.get("bad") or seen["id"], "last": last, "began": began, "err": self.word(e)}
        return {"saw": seen.get("bad") or seen["id"], "last": last, "began": began}

    def op_rmtree(self, c):
        shutil.rmtree(self.path(c["path"]))

    def op_chmod(self, c):
        os.chmod(self.path(c["path"]), c["mode"])

    def op_date(self, c):
        os.utime(self.path(c["path"]), (c["to"], c["to"]))

    def op_tag(self, c):
        """An extended attribute, as Finder writes a tag. On a network volume macOS
        keeps it in the file "._NAME", so a simulated Mac writes that file."""
        path = self.path(c["path"])
        if sys.platform == "darwin":
            import ctypes
            libc, value = ctypes.CDLL(None, use_errno=True), c["id"].encode()
            if libc.setxattr(os.fsencode(path), b"com.example.two-macs", value, ctypes.c_size_t(len(value)), 0, 0):
                raise OSError(ctypes.get_errno(), os.strerror(ctypes.get_errno()))
        else:
            fd = os.open(os.path.join(os.path.dirname(path), "._" + os.path.basename(path)), os.O_WRONLY | os.O_CREAT, 0o644)
            try:
                os.write(fd, content(c["id"], None, 4096))
            finally:
                os.close(fd)

    def op_stat(self, c):
        """What is at each of the paths: None, or its mode, owner, date and save."""
        out = {}
        for rel in c["paths"]:
            path = self.path(rel)
            try:
                st = os.lstat(path)
                out[rel] = {"mode": stat.S_IMODE(st.st_mode), "user": st.st_uid, "date": st.st_mtime_ns / 1e9, "id": None}
                if stat.S_ISREG(st.st_mode):
                    with open(path, "rb") as f:
                        v = verify(f.read())
                    out[rel]["id"] = v.get("bad") or v["id"]
            except FileNotFoundError:
                out[rel] = None
        return {"at": out}

    def op_fill(self, c):
        """Copy many new files into a folder; says of each whether it was saved, and when."""
        saved, refused = [], []
        for n in range(c.get("first", 0), c.get("first", 0) + c["files"]):
            sid = "%s.%d" % (c["id"], n)
            try:
                self.op_save({"path": "%s/%s%04d" % (c["path"], c.get("prefix", "f"), n), "id": sid, "size": c.get("size", 16384), "how": c.get("how", "cp"), "fsync": False})
                saved.append([sid, now()])
            except OSError as e:
                refused.append([sid, now(), self.word(e)])
            time.sleep(c.get("gap", 0))
        return {"saved": saved, "refused": refused}

    def op_tree(self, c):
        """Every file that a person sees, with the save that it holds."""
        out, errors, hidden, base = {}, {}, [], self.path(c["path"])

        def look(folder):
            try:
                entries = sorted(os.scandir(folder), key=lambda e: e.name)
            except OSError as e:
                errors[os.path.relpath(folder, base)] = self.word(e)
                return
            for e in entries:
                rel = os.path.relpath(e.path, base)
                try:
                    mode = os.lstat(e.path).st_mode
                    if stat.S_ISDIR(mode):
                        out[rel + "/"] = None
                        look(e.path)
                    elif e.name.startswith("."):
                        if not e.name.startswith("._"):
                            hidden.append(rel)
                    elif c.get("names_only"):
                        out[rel] = os.lstat(e.path).st_size
                    else:
                        with open(e.path, "rb") as f:
                            v = verify(f.read())
                        out[rel] = [v["id"], v["size"], v.get("bad"), v.get("parent")]
                except OSError as err:
                    errors[rel] = self.word(err)

        look(base)
        return {"files": out, "errors": errors, "hidden": hidden[:20]}

    # --- the connection ----------------------------------------------------

    @staticmethod
    def word(e):
        return "%s: %s" % (type(e).__name__ if not e.errno else os.strerror(e.errno), e.strerror or e) if isinstance(e, OSError) else repr(e)

    def do(self, ops):
        results = []
        for c in ops:
            t0 = now()
            try:
                for k in ("id", "parent"):
                    if c.get(k) is not None and not ID.fullmatch(c[k]):
                        raise ValueError("not an id: %r" % c[k])
                r = getattr(self, "op_" + c["op"])(c) or {}
            except Exception as e:  # an application would see it; the driver decides
                r = {"err": self.word(e), "errno": getattr(e, "errno", None)}
                if "id" in c:
                    r["id"], r["parent"] = c["id"], c.get("parent")
            r["t0"], r["t1"] = t0, now()
            results.append(r)
            if "err" in r and c.get("must"):
                break
        return results

    def worker(self, jobs, answer):
        while True:
            job = jobs.get()
            if "at" in job:
                time.sleep(max(0, job["at"] - now()))
            answer({"job": job["job"], "results": self.do(job["ops"])})

    def serve(self, host, port, token):
        s = socket.create_connection((host, port), timeout=20)
        s.settimeout(None)
        s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        lock = threading.Lock()

        def answer(message):
            line = json.dumps(message).encode() + b"\n"
            with lock:
                s.sendall(line)

        answer({"hello": self.name, "token": token})
        for line in s.makefile("rb"):
            job = json.loads(line)
            if job.get("clock"):
                answer({"job": job["job"], "now": now()})
                continue
            if job.get("bye"):
                break
            name = job.get("worker", "main")
            if name not in self.workers:
                self.workers[name] = queue.Queue()
                threading.Thread(target=self.worker, args=(self.workers[name], answer), daemon=True).start()
            self.workers[name].put(job)
        shutil.rmtree(self.temp, ignore_errors=True)


if __name__ == "__main__":
    if len(sys.argv) != 5:
        sys.exit(__doc__)
    where = sys.argv[3].rsplit(":", 1)
    with open(sys.argv[4]) as f:
        secret = f.read().strip()
    # The server's folders are open to everybody. The case "users" tests a folder
    # of another Mac's user, with the usual rights.
    os.umask(0 if sys.argv[1] == "server" else 0o022)
    Agent(sys.argv[1], sys.argv[2]).serve(where[0], int(where[1]), secret)
    os._exit(0)  # a worker may hang in a call on a dead volume
