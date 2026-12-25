#!/usr/bin/env python3
"""run.py HOW [SECONDS]: does the rest of a Mac answer while one file of the volume waits?

It starts the server of main.go and mounts it with the app's options. It copies 500 MB,
writes a large file whose WRITEs wait (HOW: wait, later, turns; none is the control), and
then asks the usual questions beside it: about the root, about other files, and of macOS
itself (a network connection, diskutil, hdiutil, lsof, sync). It prints a line for each.
With JM_WAIT_STACKS=DIR it keeps the kernel's stacks of the moment in which a question
gets no answer. JM_WAIT_WSIZE=BYTES mounts with another size of one WRITE than the app
does: with 1048576 a copy fills the network buffers of a Mac with little memory
(internal/serve/write_size.go).

Exit status 1: a question took longer than JM_WAIT_LIMIT seconds (default 2; for the
commands of macOS COMMAND_LIMIT), or the copy was slower than 50 MB/s. A WRITE of another
file is only shown: macOS sends 128 WRITEs of a mount at once, and the file that waits has
them all. In the app only a file that is changed on the server itself can wait.
Needs a Mac and sudo without a password. Unmounts by force at its end.
"""
import os
import re
import subprocess
import sys
import tempfile
import time

HOW = sys.argv[1]
WSIZE = os.environ.get("JM_WAIT_WSIZE")  # other than the app's, in bytes
NAME = HOW + (f"-{int(WSIZE) >> 10}K" if WSIZE else "")
PORT = os.environ.get("JM_WAIT_PORT", "12349")
SERVER = os.environ["JM_WAIT_SERVER"]
STACKS = os.environ.get("JM_WAIT_STACKS")
LIMIT = float(os.environ.get("JM_WAIT_LIMIT", "2"))
COMMAND_LIMIT = LIMIT + 6  # a runner needs some seconds for a disk image
PATIENCE = float(sys.argv[2]) if len(sys.argv) > 2 else 15
# 16 MB over a connection of this machine with itself. macOS keeps the bytes of each WRITE
# without an answer in the kernel's network buffers, which all programs share.
NETWORK = """python3 -c '
import socket,threading
s=socket.create_server(("127.0.0.1",0)); c=socket.create_connection(s.getsockname()); d,_=s.accept()
t=threading.Thread(target=lambda:(c.sendall(bytes(16<<20)),c.close())); t.start()
while d.recv(1<<20): pass
'"""

work = tempfile.mkdtemp(prefix="volume-wait-")
mount = os.path.join(work, "volume")
image = os.path.join(work, "image.dmg")
os.mkdir(mount)
late, stacks_taken, stacked = [], 0, set()


def ask(what, command, limit, known=False, again=False):
    """Runs command, waits for it at most PATIENCE seconds. It is left behind when it
    does not end: a process that waits in the kernel cannot be killed. again: when it
    is late it is asked once more, and only the second time counts. hdiutil needs 11 s
    now and then on a runner, also before the volume is mounted (36 of 246 times); what
    waits for the volume is late again."""
    global stacks_taken
    begin = time.time()
    child = subprocess.Popen(["/bin/bash", "-c", command], stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
    while child.poll() is None and time.time() - begin < PATIENCE:
        time.sleep(0.02)
        if STACKS and stacks_taken < 3 and what not in stacked and time.time() - begin > 5:
            stacks_taken += 1
            stacked.add(what)
            keep_stacks(what)
    took = time.time() - begin
    ended = child.poll() is not None
    words = child.stderr.read().decode(errors="replace").strip()[:120] if ended else "no answer"
    print(f"{NAME:11} {what:34} {took:7.2f} s  {'' if ended and child.returncode == 0 else words}", flush=True)
    if took > limit and again:
        ask(what, command, limit, known)
    elif took > limit and not (known and HOW != "none"):
        late.append(what)


def keep_stacks(what):
    name = os.path.join(STACKS, f"{NAME}-{what.replace(' ', '-')}.spindump.txt")
    subprocess.run(["sudo", "-n", "/usr/sbin/spindump", "-notarget", "2", "100", "-o", name],
                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=90)


def buffers(when):
    out = subprocess.run("netstat -m | grep -iE 'mbufs in use|clusters in use|allocated to network|denied|delayed'; sysctl -n kern.ipc.nmbclusters",
                         shell=True, capture_output=True, text=True, timeout=20).stdout
    print(f"{NAME:11} network buffers, {when}: " + "; ".join(out.split("\n")), flush=True)


subprocess.run(["hdiutil", "create", "-size", "4m", "-fs", "HFS+", "-volname", "waittest", image], check=True, stdout=subprocess.DEVNULL)
log = open(os.path.join(STACKS or work, f"server-{NAME}.log"), "wb")
os.mkdir(os.path.join(work, "image"))
DISK = f"""set -e; d=$(hdiutil attach -nobrowse -mountpoint {work}/image {image} | head -1 | cut -d' ' -f1); hdiutil detach $d"""
begin = time.time()  # the first image after the start of a Mac takes up to half a minute, with or without a volume
subprocess.run(["/bin/bash", "-c", DISK], check=True, stdout=subprocess.DEVNULL, timeout=120)
print(f"{NAME:11} a disk image before the volume is mounted: {time.time() - begin:.1f} s", flush=True)
server = subprocess.Popen([SERVER, "-how", HOW, "-port", PORT], stdout=log, stderr=log)
writer = None
try:
    time.sleep(1)
    options = subprocess.run([SERVER, "-options", "-port", PORT], check=True, capture_output=True, text=True).stdout.strip()
    if WSIZE:
        options = re.sub(r"wsize=\d+", "wsize=" + WSIZE, options)
    subprocess.run(["sudo", "-n", "/sbin/mount_nfs", "-o", options + ",nobrowse", "127.0.0.1:/mount", mount], check=True, timeout=30)
    with open(os.path.join(mount, "other.txt"), "wb") as f:
        f.write(b"x" * 4096)
    speeds = []
    for _ in range(3):
        begin = time.time()
        try:
            subprocess.run(["/bin/dd", "if=/dev/zero", f"of={mount}/speed.bin", "bs=1048576", "count=500", "conv=fsync"], check=True, stderr=subprocess.DEVNULL, timeout=60)
        except subprocess.TimeoutExpired:
            speeds.append(0)
            break
        speeds.append(500 / (time.time() - begin))
        os.remove(os.path.join(mount, "speed.bin"))
    print(f"{NAME:11} a copy of 500 MB: {', '.join('%.0f' % v for v in speeds)} MB/s", flush=True)
    if max(speeds) < 50:
        late.append("the copy of 500 MB")
    buffers("before")
    writer = subprocess.Popen(["/bin/dd", "if=/dev/zero", f"of={mount}/held.bin", "bs=1048576", "count=600"],
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    time.sleep(6)
    print(f"{NAME:11} the writer {'has ended' if writer.poll() is not None else 'still writes'}", flush=True)
    buffers("while the file waits")
    ask("16 MB over a network connection", NETWORK, LIMIT)
    ask("stat of the root", f"stat -f %i {mount}", LIMIT)
    ask("ls of the root", f"ls {mount}", LIMIT)
    ask("df of the volume", f"df -k {mount}", LIMIT)
    ask("read another file", f"cat {mount}/other.txt", LIMIT)
    ask("ls -l of the root", f"ls -l {mount}", LIMIT)
    ask("write another file", f"echo y > {mount}/second.txt", LIMIT, known=True)
    ask("write another file and fsync", f"dd if=/dev/zero of={mount}/third.bin bs=65536 count=4 conv=fsync", LIMIT, known=True)
    ask("mount list", "mount", LIMIT)
    ask("diskutil info of the volume", f"diskutil info {mount}", COMMAND_LIMIT)
    ask("diskutil list", "diskutil list", COMMAND_LIMIT)
    ask("attach and detach a disk image", DISK, COMMAND_LIMIT, again=True)
    ask("lsof of one process", "lsof -p $$", COMMAND_LIMIT)
    ask("sync", "sync", COMMAND_LIMIT)
    ask("diskutil list after sync", "diskutil list", COMMAND_LIMIT)
    ask("disk image after sync", DISK, COMMAND_LIMIT, again=True)
    # The file that waits itself, and who asks for all files of the Mac.
    ask("stat of the file that waits", f"stat -f %z {mount}/held.bin", LIMIT, known=True)
    ask("read the file that waits", f"head -c 4096 {mount}/held.bin", LIMIT, known=True)
    ask("fsync of the file that waits", f"python3 -c 'import os,sys; os.fsync(os.open(sys.argv[1], os.O_RDWR))' {mount}/held.bin", LIMIT, known=True)
    ask("lsof of the whole Mac", "lsof -n >/dev/null", 20, known=True)
    ask("fuser of the volume", f"fuser -c {mount}", COMMAND_LIMIT, known=True)
    ask("diskutil list at the end", "diskutil list", COMMAND_LIMIT)
    ask("disk image at the end", DISK, COMMAND_LIMIT, again=True)
finally:
    server.kill()
    subprocess.run(["sudo", "-n", "/sbin/umount", "-f", mount], timeout=60)
    if writer:
        writer.kill()
print(f"{NAME:11} longer than the limit: {', '.join(late) or 'nothing'}", flush=True)
sys.exit(1 if late else 0)
