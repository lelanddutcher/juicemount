"""Runs inside a client container of the history lab (lab.py)."""
import hashlib
import json
import os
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


def tell(p):
    """What a Mac's JuiceMount does before macOS hides a file: it writes the name down (internal/historypath)."""
    d, n = os.path.split(p)
    os.setxattr(p, "user.juicemount.former-name", b"%d/%s" % (os.stat(d).st_ino, n.encode()))


def programs(vol, back, n):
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
            if says:
                tell(back + "/" + was)
            move(was, hidden)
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
    with ThreadPoolExecutor(len(jobs)) as pool:
        list(pool.map(one, jobs))
    return out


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
