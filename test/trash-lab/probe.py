"""Runs inside a client container of the trash lab (lab.py): makes files and describes them."""
import hashlib
import json
import os
import random
import stat
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor


def make(top):
    """200 things of every kind a volume holds, in a tree and on their own."""
    rnd = random.Random(7)
    odd = ["clip [1]*?.mov", "a|b.mov", "-dash.mov", " space .mov", "naïve 日本語 🎬.mov", "no extension", ".hidden", "1-2-3.mov", "x" * 200 + ".mov", "back\\slash.mov"]
    sizes = [0, 1, 4095, 65536, 70001, 1 << 20, 5 << 20]
    os.makedirs(top + "/single")
    for d in ("a", "a/b", "a/b/c", "empty", "d e"):
        os.makedirs(top + "/tree/" + d)
    paths = [top + "/single/" + n for n in odd] + [top + "/tree/a/" + n for n in odd]
    paths += ["%s/single/f%03d.mov" % (top, i) for i in range(76)]
    paths += ["%s/tree/%s/f%03d.mov" % (top, rnd.choice(["a", "a/b", "a/b/c", "d e"]), i) for i in range(76)]
    for i, p in enumerate(paths):
        with open(p, "wb") as f:
            f.write(rnd.randbytes(sizes[i % len(sizes)]))
        os.chmod(p, rnd.choice([0o644, 0o600, 0o755, 0o444]))
        os.chown(p, rnd.choice([0, 501, 1000]), 20)
        if i % 3 == 0:
            os.setxattr(p, "user.com.apple.FinderInfo", rnd.randbytes(32))
            os.setxattr(p, "user.tags", "Red\n6".encode())
        if i % 9 == 0:  # macOS keeps attributes in such a file on a network volume
            with open(os.path.join(os.path.dirname(p), "._" + os.path.basename(p))[:-1] if len(p) > 230 else os.path.join(os.path.dirname(p), "._" + os.path.basename(p)), "wb") as f:
                f.write(rnd.randbytes(4096))
        os.utime(p, ns=(rnd.randrange(1 << 60), 1_500_000_000_123_456_789 + rnd.randrange(1 << 50)))
    for side in ("single", "tree/a"):
        os.symlink("../elsewhere/clip.mov", "%s/%s/link" % (top, side))
        os.link("%s/%s/f000.mov" % (top, "single"), "%s/%s/hard link" % (top, side))
        for i in range(3):
            os.symlink("f%03d.mov" % i, "%s/%s/link%d" % (top, side, i))
    return count(top)


def count(top):
    return sum(len(d) + len(f) for _, d, f in os.walk(top))


def describe(p):
    st = os.lstat(p)
    out = {"ino": st.st_ino, "mode": oct(st.st_mode), "uid": st.st_uid, "gid": st.st_gid, "size": st.st_size, "nlink": st.st_nlink}
    if stat.S_ISLNK(st.st_mode):
        out["to"] = os.readlink(p)
        return p, out
    out["x"] = {n: os.getxattr(p, n).hex() for n in sorted(os.listxattr(p))}
    if stat.S_ISREG(st.st_mode):
        out["mtime"] = st.st_mtime_ns
        h = hashlib.sha256()
        with open(p, "rb") as f:
            while chunk := f.read(1 << 20):
                h.update(chunk)
        out["sha256"] = h.hexdigest()
    else:
        del out["size"]
    return p, out


def state(top):
    """Everything of a tree that a restore must bring back. Folder times: rm moves them name by name."""
    paths = [top] + [os.path.join(r, n) for r, d, f in os.walk(top) for n in d + f]
    with ThreadPoolExecutor(8) as pool:
        return dict(pool.map(describe, paths))


def places(top):
    """inode -> how many names it has, in the folder and in the trash."""
    n = {}
    for t in (top, "/jfs/.trash"):
        for r, d, f in os.walk(t):
            for name in d + f:
                if r != "/jfs/.trash":
                    i = os.lstat(os.path.join(r, name)).st_ino
                    n[i] = n.get(i, 0) + 1
    return n


def sha(p):
    """SHA-256 of a file, "" when it cannot be read."""
    try:
        with open(p, "rb") as f:
            return hashlib.sha256(f.read()).hexdigest()
    except OSError:
        return ""


def farmfiles(top):
    """path -> SHA-256 of each file the farm made; "" when it is no whole JPEG or JSON file."""
    def one(p):
        with open(p, "rb") as f:
            b = f.read()
        try:
            whole = json.loads(b) is not None if p.endswith(".json") else b[:2] == b"\xff\xd8" and b[-2:] == b"\xff\xd9"
        except ValueError:
            whole = False
        return p, hashlib.sha256(b).hexdigest() if whole else ""
    paths = [os.path.join(r, n) for r, _, f in os.walk(top) for n in f if n in ("poster.jpg", "strip.jpg", "waveform.json", "manifest.json")]
    with ThreadPoolExecutor(8) as pool:
        return dict(pool.map(one, paths))


def together(request, n):
    """Start n trash helpers, give all of them the same request at once, return their replies."""
    ps = [subprocess.Popen(["juicemount-manager", "trash-helper"], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) for _ in range(n)]
    time.sleep(0.1)  # the programs have started and wait for their request
    for p in ps:
        p.stdin.write(json.dumps(request) + "\n")
        p.stdin.flush()
    out = []
    for p in ps:
        out.append(next(e["reply"] for e in map(json.loads, p.stdout) if "reply" in e))
        p.stdin.close()
        p.wait()
    return out


def farmsources(top, n, base):
    """n small clips with different bytes; on a second call, changed ones."""
    os.makedirs(top, exist_ok=True)
    data = open(base, "rb").read()

    def one(i):
        with open("%s/c%04d.mp4" % (top, i), "wb") as f:
            f.write(data + os.urandom(16))
    with ThreadPoolExecutor(16) as pool:
        list(pool.map(one, range(n)))
    return n


def many(top, n, rm):
    """n empty files in 100 folders, made or deleted by 32 workers."""
    def one(d):
        p = "%s/d%02d" % (top, d)
        if rm:
            for e in os.listdir(p):
                os.unlink(p + "/" + e)
        else:
            os.makedirs(p)
            for i in range(n // 100):
                os.close(os.open("%s/f%05d.mov" % (p, i), os.O_CREAT | os.O_WRONLY))
    with ThreadPoolExecutor(32) as pool:
        list(pool.map(one, range(100)))
    return n


def small(top, n):
    """n small files in a folder and n in a folder in it."""
    os.makedirs(top + "/s")

    def one(i):
        for p in ("%s/f%d" % (top, i), "%s/s/g%d" % (top, i)):
            with open(p, "w") as f:
                f.write(str(i))
    with ThreadPoolExecutor(32) as pool:
        list(pool.map(one, range(n)))
    return n


def wait(p, seconds, gone=False):
    """Seconds until p is there with its full list of names; -1 if it never is."""
    t0 = time.time()
    while time.time() - t0 < seconds:
        try:
            if os.path.basename(p) in os.listdir(os.path.dirname(p)) and os.path.lexists(p):
                return round(time.time() - t0, 2)
        except FileNotFoundError:
            pass  # its folder is not there yet
        time.sleep(0.05)
    return -1


if __name__ == "__main__":
    fn, *args = sys.argv[1:]
    print(json.dumps(globals()[fn](*[json.loads(a) for a in args])))
