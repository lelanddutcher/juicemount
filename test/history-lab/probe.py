"""Runs inside a client container of the history lab (lab.py)."""
import errno
import hashlib
import json
import os
import random
import shutil
import sys
import time
from concurrent.futures import ThreadPoolExecutor


def sha(p):
    try:
        with open(p, "rb") as f:
            return hashlib.sha256(f.read()).hexdigest()
    except OSError:
        return ""


def shas(paths):
    with ThreadPoolExecutor(16) as pool:
        return dict(zip(paths, pool.map(sha, paths)))


def saves(vol, back, files, n):
    """Save each file n+1 times through JuiceMount's server, each save waited for on the server. -> SHA-256 of the first n."""
    os.makedirs(vol, exist_ok=True)
    refused = []

    def one(i):
        out, p = [], "Cut%02d.prproj" % i
        for k in range(n + 1):
            body = os.urandom(20000 + 977 * k + i) * 7
            with open("%s/saving-%d-%d.tmp" % (vol, i, k), "wb") as f:
                f.write(body)
                f.flush()
                os.fsync(f.fileno())
            want, end = hashlib.sha256(body).hexdigest(), time.time() + 60
            while True:
                try:
                    os.rename("%s/saving-%d-%d.tmp" % (vol, i, k), vol + "/" + p)
                except FileNotFoundError:
                    if not refused:
                        raise  # else the one that was answered with an error was done
                except OSError as e:  # a busy computer: the program tries again
                    refused.append("%s: %s" % (p, e.strerror))
                    if time.time() < end:
                        time.sleep(1)
                        continue
                    raise
                break
            while sha(back + "/" + p) != want:
                if time.time() > end:
                    raise SystemExit("save %d of %s did not arrive" % (k, p))
                time.sleep(0.1)
            out.append(want)
        return p, out
    with ThreadPoolExecutor(files) as pool:
        return {"saved": dict(pool.map(one, range(files))), "refused": refused}


def inplace(vol, back, name, n):
    out = []
    for k in range(n):
        body = b"%d" % k * 9000
        out.append(hashlib.sha256(body).hexdigest())
        with open(vol + "/" + name, "wb") as f:
            f.write(body)
        end = time.time() + 60
        while sha(back + "/" + name) != out[-1] and time.time() < end:
            time.sleep(0.1)
    return out


ATTR = "user.juicemount.former-name"


def former(p):
    """The name that JuiceMount wrote down with the rename to the hidden name p, "" for none. p is on the volume's own mount."""
    end = time.time() + 20
    while not os.path.lexists(p):
        if time.time() > end:
            raise SystemExit(p + " is not on the volume")
        time.sleep(0.05)
    try:
        return os.getxattr(p, ATTR).decode()
    except OSError as e:
        if e.errno != errno.ENODATA:
            raise
        return ""


def programs(vol, back, n, only=None):
    """Save n+1 times in the way of each program, as measured on a Mac (docs/HISTORY.md). -> name -> SHA-256 of each content"""
    os.makedirs(vol, exist_ok=True)

    def on_server(p, want):
        end = time.time() + 60
        while sha(back + "/" + p) != want:
            if time.time() > end:
                raise SystemExit("a save of %s did not arrive" % p)
            time.sleep(0.05)

    def write(p, body):
        with open(vol + "/" + p, "wb") as f:
            f.write(body)
            f.flush()
            os.fsync(f.fileno())

    def move(a, b):
        end = time.time() + 60
        while True:
            try:
                return os.rename(vol + "/" + a, vol + "/" + b)
            except OSError as e:  # a busy computer: an answer that came late
                if not os.path.lexists(vol + "/" + a) and os.path.lexists(vol + "/" + b):
                    return None
                if time.time() > end:
                    raise SystemExit("%s to %s: %s" % (a, b, e))
                time.sleep(0.5)

    def drop(fn, p):
        try:
            fn(vol + "/" + p)
        except FileNotFoundError:
            pass  # done, and the answer came late

    def textedit(p, k, body):
        d, old = "%s.sb-%08x-aB1c%02d" % (p, k, k), "%s.sb-%08x-xY9z%02d" % (p, k, k)
        os.makedirs(vol + "/" + d, exist_ok=True)
        write(d + "/" + p, body)
        if k:
            move(p, old)
        move(d + "/" + p, p)
        if k:
            drop(os.remove, old)
        drop(os.rmdir, d)

    def preview(p, k, body, says=True):
        write(p + ".new", body)
        was, hidden = p, ".nfs.%08X" % (0x20030000 + k + 1000 * len(p))
        if k == 1:
            was = p + ".sb-0a1b2c3d-xY9zQ1"
            move(p, was)
            on_server(was, out[p][-1])
        if k:
            move(was, hidden)
            if not says and former(back + "/" + hidden):  # an older one does not write it down
                os.removexattr(back + "/" + hidden, ATTR)
        move(p + ".new", p)
        if k:
            time.sleep(0.5)  # some seconds on a Mac
            drop(os.remove, hidden)

    def blender(p, k, body):
        write(p + "@", body)
        if k:
            move(p, p + "1")
        move(p + "@", p)

    out = {}

    def one(job):
        p, save = job
        out[p] = []
        for k in range(n + 1):
            body = os.urandom(3000 + k) * 9
            save(p, k, body)
            want = hashlib.sha256(body).hexdigest()
            on_server(p, want)
            out[p].append(want)
    jobs = [("note.txt", textedit), ("shot.psd", preview), ("proj.blend", blender), ("older app.psd", lambda p, k, b: preview(p, k, b, False))]
    jobs = [j for j in jobs if not only or j[0] in only]
    with ThreadPoolExecutor(len(jobs)) as pool:
        list(pool.map(one, jobs))
    return out


def put(vol, name, body, back=None):
    """Write a file, and with back wait until the server has it."""
    with open(vol + "/" + name, "wb") as f:
        f.write(body)
        f.flush()
        os.fsync(f.fileno())
    end = time.time() + 60
    while back and sha(back + "/" + name) != hashlib.sha256(body).hexdigest():
        if time.time() > end:
            raise SystemExit(name + " did not arrive")
        time.sleep(0.05)


def rules(vol, back):
    """Hide files of each kind through JuiceMount's server. -> what -> [the name that was written down, the right one]"""
    os.makedirs(vol + "/sub", exist_ok=True)
    os.makedirs(vol + "/folder.psd", exist_ok=True)
    names = {"plain": "a.psd", "e and accent": "cafe\u0301.psd", "e with accent": "caf\u00e9 2.psd", "long": "n" * 200 + ".psd", "again": "b.psd",
             "two names": "d.psd", "sidecar": "._f.psd", "hidden before": ".h.psd", "into another folder": "i.psd"}
    with ThreadPoolExecutor(5) as pool:
        list(pool.map(lambda n: put(vol, n, os.urandom(5000), back), names.values()))
    top, out, i = os.stat(back).st_ino, {}, 0
    os.link(back + "/d.psd", back + "/d too.psd")
    names["folder"] = "folder.psd"
    for what, name in names.items():
        i += 1
        hidden = ("sub/" if what == "into another folder" else "") + ".nfs.%08X" % (0x20051000 + i)
        os.rename(vol + "/" + name, vol + "/" + hidden)
        right = "" if what in ("two names", "sidecar", "hidden before", "into another folder", "folder") else "%d/%s" % (top, name)
        out[what] = [former(back + "/" + hidden), right]
        if what == "again":
            os.rename(vol + "/" + hidden, vol + "/c.psd")
            out["it has a normal name again"] = [former(back + "/c.psd"), ""]
            os.rename(vol + "/c.psd", vol + "/" + hidden)
            out["and is hidden once more"] = [former(back + "/" + hidden), "%d/c.psd" % top]
        if what == "plain":  # what a program sees, and what a copy takes along
            try:
                seen = os.listxattr(vol + "/" + hidden)
            except OSError as e:
                seen = [] if e.errno == errno.EOPNOTSUPP else [str(e)]
            shutil.copy2(vol + "/" + hidden, "/app/copy")
            out["seen by programs"] = [" ".join(seen + os.listxattr("/app/copy")), ""]
    return out


def anytime(vol, back, files, n, pause):
    """Save like Preview without a look at the server: the file is waiting, uploading or done when it is hidden. -> name -> SHA-256 of all"""
    os.makedirs(vol, exist_ok=True)

    def one(i):
        name, out, rnd = "R%02d.psd" % i, [], random.Random(i)
        for k in range(n):
            body = b"%s %d " % (name.encode(), k) + os.urandom(4000)
            put(vol, name + ".new", body)
            hidden = "%s/.nfs.%04X%04X" % (vol, i + 1, k)
            if k:
                os.rename(vol + "/" + name, hidden)
            os.rename(vol + "/" + name + ".new", vol + "/" + name)
            out.append(hashlib.sha256(body).hexdigest())
            time.sleep(rnd.uniform(0, pause))
            if k:
                os.remove(hidden)
        end = time.time() + 60
        while sha(back + "/" + name) != out[-1]:
            if time.time() > end:
                raise SystemExit("the last save of %s did not arrive" % name)
            time.sleep(0.1)
        return name, out
    with ThreadPoolExecutor(files) as pool:
        return dict(pool.map(one, range(files)))


def replace(top, names, n, dirs=1):
    """Give each of the names n+1 contents by rename, directly on the volume. -> SHA-256 -> how often it was replaced"""
    def one(i):
        d, out = "%s/d%02d" % (top, i % dirs), []
        p = "%s/f%05d.prproj" % (d, i)
        for k in range(n + 1):
            body = b"%s %d %d" % (top.encode(), i, k)
            t = "%s/.t%d" % (d, i)
            with open(t, "wb") as f:
                f.write(body)
            os.rename(t, p)
            out.append(hashlib.sha256(body).hexdigest())
        return out
    for i in range(dirs):
        os.makedirs("%s/d%02d" % (top, i), exist_ok=True)
    with ThreadPoolExecutor(32) as pool:
        return [h for out in pool.map(one, range(names)) for h in out[:n]]


def state(top):
    out = {}
    for r, d, f in os.walk(top):
        for n in f:
            p = os.path.join(r, n)
            st = os.lstat(p)
            out[p] = [st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns, st.st_mode, st.st_uid, sha(p)]
    return out


def everywhere(top):
    """SHA-256 -> how many files have it, in the folder, in the history and in the trash."""
    paths = [os.path.join(r, n) for t in (top, "/jfs/.juicemount/history", "/jfs/.trash") for r, d, f in os.walk(t) for n in f if not n.startswith("._")]
    count = {}
    for h in shas(paths).values():
        count[h] = count.get(h, 0) + 1
    return count


if __name__ == "__main__":
    fn, *args = sys.argv[1:]
    print(json.dumps(globals()[fn](*[json.loads(a) for a in args])))
