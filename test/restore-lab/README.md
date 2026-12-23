# Restore lab

Loses the metadata of a volume, brings it back as `server/RESTORE.md` says, and
checks every file. It runs the stack of `server/docker-compose.yml` with two
enrolled client mounts (they stand in for Macs), all in private containers.

```bash
test/restore-lab/lab.py                  # about 5 minutes after the image builds
test/restore-lab/lab.py --parts gc       # one part; parts can run side by side
```

| Part | What it does | What must hold |
|---|---|---|
| `restore` | Dump, write 30 files, let the server and a second Mac cache them, lose Redis, load the dump, write 41 files. Then the same again with the same dump. **The old caches stay**, and the lab stops if the blocks of the lost files are not in both of them. | No slice or inode number is used twice. Every file reads back right on the server and on the second Mac. |
| `wrong-order` | The same loss, but the proxy keeps running and Redis is emptied with `FLUSHDB`, which `server/RESTORE.md` forbids. | As in `restore`. |
| `gc` | A client uploads two blocks and is paused, the blocks become 2 hours old, GC runs (from the Manager, and by hand in both containers), the client wakes and finishes the file. | The file is right. GC without `dry_run=false` deletes nothing; with it, GC still deletes an 8-day-old block that no file refers to. |
| `state` | The Manager starts with an empty state folder. | It stops with an error, both Macs stay in the proxy's list and can connect; with the folder back, everything is as before. |
| `rollback` | Runs the Redis commands that `server/RESTORE.md` gives for a rolled-back Redis folder and for an older proxy. | The counters move ahead, the log line is there, and new files are right. |

It prints one line per check and exits with 1 if any is wrong.

| Setting | Meaning |
|---|---|
| `JM_LAB_MANAGER_IMAGE`, `JM_LAB_RESPPROXY_IMAGE` | Use these images and do not build them |
| `JM_LAB_PROJECT` | Compose project name (default `jm-restore-lab-<pid>`) |
| `--subnet`, `JM_LAB_SUBNET` | Docker subnet (default `10.213.9.0/24`) |
| `TMPDIR` | Where the work folder goes |
| `--keep` | Leave the containers and the work folder |

Needs Linux, Docker with compose, Python 3.9+, curl 7.75+ and FUSE. The blocks
get their age through the object store's replication header, not by waiting.
Not covered: the macOS app and its own cache.
