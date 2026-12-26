#!/usr/bin/env python3
"""beside.py FOLDER MB [MOST]: how long does `ls` wait while a program writes a large file there?

With MOST it fails when an `ls` took longer than so many seconds.

The server is volume-wait, whose -date says what the Mac hears about the file's date. Prints
the times, the dates that the program and others see at the end, and how much of the file
the Mac asks for again when somebody reads it afterwards."""
import os
import subprocess
import sys
import threading
import time

folder, size = sys.argv[1], int(sys.argv[2])
path = os.path.join(folder, "held.bin")
begin, block, end = time.time(), os.urandom(1 << 20), threading.Event()
took = {"ls -l": [], "stat": [], "write": []}


def timed(what, act):
    t = time.time()
    act()
    took[what].append((time.time() - t, t - begin))


def ask(what, command):
    while not end.wait(0.5):
        timed(what, lambda: subprocess.run(command, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))


ways = [threading.Thread(target=ask, args=("ls -l", ["/bin/ls", "-l", folder])),
        threading.Thread(target=ask, args=("stat", ["/usr/bin/stat", path]))]
fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_TRUNC, 0o644)
for w in ways:
    w.start()
for _ in range(size):
    timed("write", lambda: os.write(fd, block))
t = time.time()
os.fsync(fd)
synced, dates = time.time(), [os.fstat(fd).st_mtime_ns]
os.close(fd)
dates.append(os.stat(path).st_mtime_ns)
end.set()
for w in ways:
    w.join()
time.sleep(4)
dates.append(os.stat(path).st_mtime_ns)
print(f"  wrote {size} MB in {synced - begin:.1f} s, fsync {synced - t:.1f} s; the date at the end, after the close and 4 s later: "
      f"{'the same' if len(set(dates)) == 1 else dates}, {synced - dates[-1] / 1e9:.1f} s before the end")
for what, all_ in took.items():
    s = sorted(x for x, _ in all_)
    worst = max(all_)
    print(f"  {what:6} {len(s):4} times, middle {s[len(s) // 2]:6.2f} s, longest {worst[0]:6.2f} s (at {worst[1]:.0f} s), over 1 s: {sum(x > 1 for x in s)}")
slow = len(sys.argv) > 3 and max(took["ls -l"])[0] > float(sys.argv[3])
wrong = 0
with open(path, "rb", buffering=0) as f:
    for _ in range(size):
        wrong += f.read(1 << 20) != block
print(f"  read again: {wrong} of {size} MB wrong", flush=True)
os.remove(path)
sys.exit(1 if slow or wrong else 0)
