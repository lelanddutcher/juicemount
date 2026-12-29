#!/usr/bin/env python3
"""client.py: starts one simulated Mac inside a container of the engine lab.

    client.py start fuse|direct USER [NAME=VALUE...]   jm5 and the kernel's NFS mount at /vol
    client.py mount                               a plain JuiceFS mount at /vol (the server's view)

Mount options and arguments are those of ../engine-direct-lab/edlab/lab.go.
"""
import ctypes
import os
import re
import subprocess
import sys
import time

STATE, VOL, PORT, HTTP = "/var/two", "/vol", 21049, "127.0.0.1:21050"


def secret(name):
    with open("/var/ed-secrets/" + name) as f:
        return f.read().strip()


def start(engine, user):
    """jm5 runs as the user with this number, in the group of a Mac's users (20)."""
    with open("/etc/passwd", "a+") as f:  # fusermount3 wants a name for the number
        f.seek(0)
        if not any(line.split(":")[2] == str(user) for line in f):
            f.write("user%d:x:%d:20::%s:/sbin/nologin\n" % (user, user, STATE))
    os.makedirs(STATE + "/.juicefs/cache", exist_ok=True)
    os.makedirs(VOL, exist_ok=True)
    for folder in (STATE, STATE + "/.juicefs", STATE + "/.juicefs/cache"):
        os.chown(folder, user, 20)
    if not os.path.lexists("/var/jfsCache"):
        os.symlink(STATE + "/.juicefs/cache", "/var/jfsCache")
    proxy = os.environ["ED_PROXY"] + ":6379/1"
    log = open(STATE + "/server.log", "ab")
    more = dict(kv.split("=", 1) for kv in sys.argv[4:])
    level = more.pop("TWO_LOG", "info")  # TWO_LOG=debug: every step of the server
    server = subprocess.Popen(
        ["/lab/bin/jm5", "--redis", "redis://%s:%s@%s" % (os.environ["ED_PRINCIPAL"], secret("mac.pass"), proxy), "--no-mount",
         "--listen", "127.0.0.1:%d" % PORT, "--metrics-addr", HTTP, "--db", STATE + "/metadata.db", "--fuse-path", STATE + "/fuse",
         "--manager-minio-url", "http://%s:9000" % os.environ["ED_SILO"], "--log-level", level],
        env={"HOME": STATE, "PATH": "/usr/sbin:/usr/bin:/sbin:/bin", "JM_ENGINE": engine, "JM_SPOOL_ENABLE": "1", "JM_SPOOL_DIR": STATE + "/spool",
             # macFUSE keeps no names (novncache); the Linux kernel would, for 60 s.
             "JM_META_ENTRY_CACHE": "0s", "JM_META_DIR_ENTRY_CACHE": "0s", "JM_META_NEGATIVE_CACHE": "0s",
             **more},
        stdout=log, stderr=log, cwd=STATE, start_new_session=True, user=user, group=20, extra_groups=[])
    export, end = None, time.time() + 120
    while not export:
        with open(STATE + "/server.log", "rb") as f:
            found = re.findall(rb'(?:"export":"|export[ =:]+)(/jm-[0-9a-f]+(?:/[^"\s]+)?)', f.read())
        export = found[-1].decode() if found else None
        if server.poll() is not None or time.time() > end:
            sys.exit("the server did not start; see " + STATE + "/server.log")
        time.sleep(0.1)
    options = ("vers=3,addr=127.0.0.1,proto=tcp,port=%d,mountport=%d,mountproto=tcp,nolock,hard,timeo=400,retrans=2,"
               "rsize=1048576,wsize=1048576,acregmin=1,acregmax=3,acdirmin=1,acdirmax=2" % (PORT, PORT)).encode()
    libc = ctypes.CDLL(None, use_errno=True)
    for _ in range(100):
        if libc.mount(b"127.0.0.1:" + export.encode(), VOL.encode(), b"nfs", 0, options) == 0:
            break
        time.sleep(0.1)
    else:
        sys.exit("mount: " + os.strerror(ctypes.get_errno()))


def mount():
    os.makedirs(VOL, exist_ok=True)
    subprocess.run(["juicefs", "mount", "-d", "redis://admin@%s:6379/1" % os.environ["ED_PROXY"], VOL, "--cache-dir", "/var/cache-two", "--cache-size", "4096",
                    "--free-space-ratio", "0.01", "--no-usage-report", "--no-bgjob", "--log", "/var/server-view.log",
                    # What the server has now, not what it had a second ago.
                    "--attr-cache", "0", "--entry-cache", "0", "--dir-entry-cache", "0", "--negative-entry-cache", "0"],
                   env=dict(os.environ, META_PASSWORD=secret("admin.pass")), check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def ready():
    end = time.time() + 120
    while True:
        try:
            os.makedirs(VOL + "/two-macs", exist_ok=True)
            os.listdir(VOL + "/two-macs")
            return
        except OSError as e:
            if time.time() > end:
                sys.exit("no answer through the mount: %s" % e)
        time.sleep(0.2)


if __name__ == "__main__":
    if sys.argv[1:2] == ["start"] and len(sys.argv) > 3:
        start(sys.argv[2], int(sys.argv[3]))
    elif sys.argv[1:] == ["mount"]:
        mount()
    else:
        sys.exit(__doc__)
    ready()
