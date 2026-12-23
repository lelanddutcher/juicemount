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
    for k in range(n):
        body = b"%d" % k * 9000
        with open(vol + "/" + name, "wb") as f:
            f.write(body)
        end = time.time() + 60
        while sha(back + "/" + name) != hashlib.sha256(body).hexdigest() and time.time() < end:
            time.sleep(0.1)
    return n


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
