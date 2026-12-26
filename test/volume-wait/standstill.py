#!/usr/bin/env python3
"""standstill.py FOLDER [ROUNDS]: does macOS ever let a program stand still while it writes?

FOLDER is on a volume that is mounted already. Each round writes one file in one of the
ways below, and the time of each write and of the fsync is kept. When one of them hangs for
JM_STAND_AFTER seconds (default 4) the kernel's stacks are taken once, so one can read
where macOS waits. JM_STAND_KEEP=FOLDER keeps them; JM_STAND_WAYS=a,b takes only these ways.

It prints a line for each round, and ends with 1 when a call took longer than
JM_STAND_LIMIT seconds (default 2). Needs a Mac; the stacks need sudo without a password.
"""
import os
import subprocess
import sys
import threading
import time

FOLDER = sys.argv[1]
ROUNDS = int(sys.argv[2]) if len(sys.argv) > 2 else 5
AFTER = float(os.environ.get("JM_STAND_AFTER", "4"))
LIMIT = float(os.environ.get("JM_STAND_LIMIT", "2"))
KEEP = os.environ.get("JM_STAND_KEEP")
MB = 1 << 20
# name: (parts, bytes of a part, bytes of one write, pause between parts, over an old file, somebody lists the folder)
WAYS = {
    "plain-700": (1, 700 * MB, MB, 0, False, False),
    "plain-700-listed": (1, 700 * MB, MB, 0, False, True),
    "small-writes-300": (1, 300 * MB, 64 << 10, 0, False, True),
    "odd-writes-300": (1, 300 * MB, 700001, 0, False, True),
    "pauses-50": (5, 10 * MB, MB, 6.5, False, True),
    "pauses-50-odd": (5, 10 * MB, 100003, 6.5, False, True),
    "parts-210": (3, 70 * MB, MB, 6.5, False, True),
    "over-200": (1, 200 * MB, MB, 0, True, True),
}
now = {"call": None, "since": 0.0}
stacks = 0


def watch():
    """Takes the stacks of the kernel when a call hangs, once for each call and four times in all."""
    global stacks
    seen = 0.0
    while True:
        time.sleep(0.1)
        call, since = now["call"], now["since"]
        if not call or since == seen or time.time() - since < AFTER:
            continue
        seen = since
        print(f"  {call} hangs since {AFTER:.0f} s, {time.strftime('%H:%M:%SZ', time.gmtime())}", flush=True)
        if KEEP and stacks < 4:
            stacks += 1
            name = os.path.join(KEEP, f"stand-{stacks}-{call.replace(' ', '-')}")
            subprocess.run(["sudo", "-n", "/usr/sbin/spindump", "-notarget", "2", "100", "-o", name + ".spindump.txt"],
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=120)
            with open(name + ".counts.txt", "w") as out:
                for ask in (["nfsstat", "-c"], ["netstat", "-m"], ["vm_stat"], ["sysctl", "vfs.generic.nfs", "kern.ipc.nmbclusters"]):
                    subprocess.run(ask, stdout=out, stderr=out, timeout=60)


def lister(stop):
    while not stop.wait(0.5):
        subprocess.run(["/bin/ls", "-l", FOLDER], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def timed(name, work):
    now["since"] = time.time()
    now["call"] = name
    work()
    now["call"] = None
    return time.time() - now["since"]


def one(way):
    parts, size, step, pause, over, listed = WAYS[way]
    path = os.path.join(FOLDER, "stand.bin")
    if over:
        with open(path, "wb") as f:
            for _ in range(parts * size // MB):
                f.write(b"\1" * MB)
    stop = threading.Event()
    if listed:
        threading.Thread(target=lister, args=(stop,), daemon=True).start()
    block, longest, begin = os.urandom(step), (0.0, 0), time.time()
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | (0 if over else os.O_TRUNC), 0o644)
    done = 0
    for part in range(parts):
        end = (part + 1) * size
        while done < end:
            took = timed(f"{way} write at {done // MB} MB", lambda: os.write(fd, block[: end - done]))
            longest = max(longest, (took, done // MB))
            done += min(step, end - done)
        if part + 1 < parts:
            time.sleep(pause)
    sync = timed(f"{way} fsync", lambda: os.fsync(fd))
    os.close(fd)
    stop.set()
    print(f"{way:18} {time.time() - begin:7.1f} s, longest write {longest[0]:6.2f} s at {longest[1]} MB, fsync {sync:6.2f} s", flush=True)
    os.remove(path)
    return max(longest[0], sync)


threading.Thread(target=watch, daemon=True).start()
ways = os.environ.get("JM_STAND_WAYS", ",".join(WAYS)).split(",")
over_limit = 0
for number in range(ROUNDS):
    for way in ways:
        over_limit += one(way) > LIMIT
print(f"calls longer than {LIMIT:.0f} s in {over_limit} of {ROUNDS * len(ways)} files", flush=True)
sys.exit(1 if over_limit else 0)
