# Client keys lab

Checks what the storage key of a client (a Mac, the farm, WebDAV) can change in the
bucket, that the server still writes its metadata dumps, and that overwritten
blocks come back. It makes three installs with `server/scripts/juicemount-setup.sh`,
side by side in private containers:

- a new install;
- 0.5.1 (one shared key, no versions of blocks), upgraded with `--upgrade`;
- 0.5.2 (a key per Mac), upgraded with `--upgrade`.

```bash
test/client-keys-lab/lab.py                       # after the image builds: about 5 minutes
test/client-keys-lab/lab.py --parts client,blocks   # some parts ("blocks" needs "client")
```

| Part | What it does | What must hold |
|---|---|---|
| `policy` | Twenty ways to change something outside the blocks (write, replace, copy, unpack an archive, delete, ...) with each kind of key. | No change. |
| `client` | A client mount writes, reads, renames 1,000 files and deletes 250 of them. The connection breaks every 5 seconds, and every 6th upload loses its answer. A second client reads all. | No error. A block that was sent again has the same content. |
| `upgrade` | Looks at both upgraded installs. | Versions are on for 8 days, the plan shows the size of the trash, old files are right, a Mac approved before the upgrade works on. |
| `dumps` | The server's own backup job, every 15 seconds in place of 6 hours. | Five whole dumps on each install. |
| `turn` | A client mounts the volume by hand, with its own backup job, which wants a turn every 2 seconds. The record of the last backup is dated a year ahead when the server starts. | The proxy removes that record. The server still writes five dumps on time. The client's mount saves and reads. |
| `card` | Plants a false, cut, empty, future-dated and zero-filled dump. | Data safety shows none of them as ok. |
| `blocks` | Writes other data over 100 blocks with the Mac's key (and over 20 blocks on the install that had no versions before), then follows `server/RESTORE.md`. The Manager's look for such blocks runs at once here, not once a night. | All found, also on the Data safety card, with the names of files; all back, every file byte-exact. No restore without a time; a second one changes nothing. |
| `expiry` | Writes versions with dates in the past and lets the store's own 8-day rule work. | The oldest version leaves first. Once the first content has left, a restore refuses and changes nothing. |
| `full` | Runs the commands of "The disk is full" in `server/COMPOSE-ROLLOUT.md`. | No old version is left, every block in use is there. |
| `stop` | Stops the `juicefs` container while its Redis does not answer. | It ends by itself (exit status 0, not killed). |
| `rollback` | Goes back to 0.5.2 with `--allow-downgrade`. | It starts, the files are right, the server writes dumps. |

It prints one line per check and exits with 1 if any is wrong.

| Setting | Meaning |
|---|---|
| `JM_LAB_MANAGER_IMAGE`, `JM_LAB_RESPPROXY_IMAGE` | Use these images and do not build them |
| `JM_LAB_PROJECT` | Start of the Compose project names (default `jm-keys-lab-<pid>`) |
| `--server` | Another `server/` folder to test, for a comparison |
| `--net`, `--first` | Docker subnets (default `10.213.21.0/24` to `10.213.23.0/24`) |
| `TMPDIR` | Where the work folder goes |
| `--keep` | Leave the containers and the work folder |

Needs Linux, Docker with compose, Python 3.12+, curl and FUSE, and the internet for the
images of 0.5.1 and 0.5.2. No other JuiceMount made from released images may run on the host. Not covered: the macOS app.
