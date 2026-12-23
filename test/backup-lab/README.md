# Backup lab

Checks that a JuiceMount volume can be backed up to every destination kind and
brought back. It runs the stack of `server/docker-compose.yml` beside real
destination servers, all in private containers, and drives the Manager only
through its HTTP API.

```bash
test/backup-lab/lab.py          # about 2 minutes after the image builds
```

| Destination | Server in the lab |
|---|---|
| `s3`, `b2` | SILO (the object store of the compose file), plain HTTP and TLS |
| `sftp` | OpenSSH, with a password and with a private key |
| `webdav` | Apache `mod_dav` with TLS |
| `file` | a folder at `/backups` in the Manager |
| `jfs` | a second JuiceFS volume with the same name as the first |

For each kind: Test Connection (right and wrong password), a backup, changes
(new file, longer file, a file replaced by an older-dated one, ...), a second
backup, a restore into an empty folder as `server/RESTORE.md` describes it, and
the SHA-256 of every file. The metadata dump must go with a backup of the whole
volume and not with a backup of a folder. Then: a wrong password at run time, a
full disk and a server that is gone (the history must name the cause), a run
stopped by the user, the Manager killed during a run, and a search for the logins in
command lines, logs, state files and API answers. The last check plants a
password to prove that this search can find one.

It prints one line per check and exits with 1 if any is wrong.

| Setting | Meaning |
|---|---|
| `JM_LAB_MANAGER_IMAGE`, `JM_LAB_RESPPROXY_IMAGE` | Use these images and do not build them |
| `JM_LAB_PROJECT` | Compose project name (default `jm-backup-lab-<pid>`) |
| `--subnet`, `JM_LAB_SUBNET` | Docker subnet (default `10.213.7.0/24`) |
| `TMPDIR` | Where the work folder goes |
| `--keep` | Leave the containers and the work folder |

Needs Linux, Docker with compose, Python 3.9+ and FUSE. The logins are random
in each run. Not covered: real Backblaze, AWS or Nextcloud servers.
