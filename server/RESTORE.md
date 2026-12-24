# Restoring a JuiceMount server

This page tells you how to bring the volume back when its Redis data is lost.
Read it before you need it. It also lists what else to back up.

## What holds what

A JuiceMount volume lives in two places.

| Store | Holds | Where (default compose) |
|---|---|---|
| **Redis** | The **metadata**: names, folders, sizes, which chunks make up each file. | `<data>/redis` |
| **Object store (MinIO/SILO)** | The **chunks**: the bytes of your files. | `<data>/bucket` |

Chunks without metadata are useless. Nothing can tell which chunks belong to
which file. **Redis is the single point of failure.** Redis keeps its own
copy on disk (AOF and RDB), but that copy is lost together with the disk, and a
damaged AOF may not load.

## Metadata backups

The `juicefs` service in `docker-compose.yml` runs the volume's background
jobs. One job dumps all metadata to the object store every **6 hours**
(`--backup-meta 6h`). Each dump is one file:

```text
<bucket>/<volume name>/meta/dump-YYYY-MM-DD-HHMMSS.json.gz     (UTC)
```

With the default compose this is `zpool/zpool/meta/` (bucket `zpool`, volume
`zpool`). JuiceFS keeps every dump for 2 days, then one per day for 2 weeks,
one per week for 2 months, and one per month after that.

**Why 6 hours and not 1 hour.** JuiceFS skips the dump, and only writes a line
to the log, when the interval is 1 hour or less and the volume holds more than
1,000,000 inodes (files, folders and links). A server that grows past that
number would silently stop backing up. An interval above 1 hour is never
skipped. Do not set `--backup-meta` back to `1h` or `3600`.

**How to see that it works.** The Manager's **Overview → Data safety** card
shows the age of the newest dump and whether you can use it. The Manager reads
each new dump once, from its first byte to its last (about one minute for each
GB, in the background; the card says "being checked" meanwhile). It lists the
`meta/` folder of the bucket and reads from it with its own object key, so the
card needs `JM_MINIO_URL`, `JM_VOL_NAME` and
`JM_OBJ_GC_ACCESS_KEY`/`JM_OBJ_GC_SECRET_KEY`, all of which the compose file
sets.

**Who can write there.** Only the server's own mount, with the `jm-gc` key. The
keys of Macs, the farm and WebDAV can write blocks (`<volume>/chunks/`) and
nothing else (`server/minio/jm-client-policy.json`). They can read the dumps.

**Other backup jobs.** An app older than 0.5.0, and a volume mounted by hand with plain
`juicefs mount`, run a backup job of their own. Behind the proxy that job cannot take the
server's turn: the server's backups go on, and the job only writes a refusal to its own
log, at most ten times in each of its intervals. To stop that, update the Mac, and mount
by hand with `--no-bgjob --backup-meta 0`. **If you run the server without the proxy (the rollback
setup, `--proxy-rollback` in `COMPOSE-ROLLOUT.md`), do both before you update the server:**
there such a job takes the server's turn, is not allowed to write the dump, and so there is
no new dump at all.

**The record of the last backup.** All backup jobs of a volume share one record: the time
of the last backup, in the field `lastBackup` of the Redis hash `x1`. The server writes a
dump when that time is older than 6 hours. A date in the future therefore stops every dump
until that date. The proxy removes a record that is more than 10 minutes ahead of its own
clock, when it starts and once an hour, at most once a day. Its log then says `the record of
the last backup says ...`, with both times. If it says `left in place`, the clock of the
server's `juicefs` service is ahead of the clock of the proxy: correct the clocks. Without
the proxy, look at the record yourself:

```bash
docker compose exec redis sh -c 'export REDISCLI_AUTH="$(cat /run/jm-redis/admin.pass)"
  redis-cli --user jm-admin -n 1 HGET x1 lastBackup'      # to remove it: HDEL in place of HGET
```

### Check the backups

What the card says, and what to do:

| The card says | What it means | What to do |
|---|---|---|
| **No metadata backup found** | The folder has no dump. | A new install writes its first one within the first hour. Later: read the log of the `juicefs` service. |
| **... old (older than 24 hours)** | The server stopped writing dumps. | Read the log of the `juicefs` service for `backup metadata`. If it has no such line, read the record of the last backup (above). A date in the future blocks every backup: remove the field. Without the proxy (rollback setup), it can also be a volume that somebody mounted by hand: mount it again with `--no-bgjob --backup-meta 0`. (The app, the farm and WebDAV do this.) |
| **... cannot be used: ...** | The newest file is empty, cut off, damaged, no dump at all, or from another volume. The card names the newest dump that can be used. | Use that one for a restore. Is the disk full? Then free some space. The server writes a new dump within 6 hours. |
| **... much smaller than the ones before it** | The newest dump is whole, but has less than half the size of the largest one of the last two days. | Right after you deleted many files, this is normal. If you did not, files are missing from the volume. Copy the older dumps off the server now (step 2 below): the server thins them out after 2 days. |
| **... a date in the future** | A file's name has a date that has not come yet. | The server's clock was wrong, or something else wrote the file. Do not restore from it. Remove it (below). |

To remove one file from the folder (the file's old version stays for 8 days if
versions are on):

```bash
mcroot() {      # runs mc as the store's administrator; the password goes in on stdin
  docker compose exec -T minio bash -c 'd="$(mktemp -d)" && export MC_CONFIG_DIR="$d" && trap "rm -rf $d" EXIT &&
    printf "%s\n" "$MINIO_ROOT_PASSWORD" | mc alias set r http://127.0.0.1:9000 "$MINIO_ROOT_USER" >/dev/null &&
    mc "$@"' mcroot "$@" </dev/null
}
mcroot rm r/zpool/zpool/meta/dump-<name>.json.gz
```

**What a dump does not hold.** A dump holds the JuiceFS metadata only. It does
not hold the proxy's own Redis keys: `jmlease:*` (the lease mode and the open
leases) and `juicefarm:*` (the farm's job queue). After a restore the proxy
runs the mode in `JM_RESPPROXY_MODE` until you set the mode again in the
Manager, and the farm queue is empty until the next sweep. (Checked in a drill: after
`dump` and `load`, `jmlease:v1:cfg` and the farm queue were gone and the
`setting` key was back.)

## What else to back up

Redis and the object store are not enough. Back up these files with the data.
Each is small.

| File | Why |
|---|---|
| `<data>/compose/.env` | **Every secret.** Without it the data cannot be opened. The tools never generate new secrets for existing data. |
| `<data>/manager-state/` (the whole folder) | The Manager's own state: `state.json` (backup and maintenance schedules, saved destinations, job history), `principals-store.json` and its Manager ID file (the enrolled Macs, people and agent tokens), `audit-anchors.json`, and the small files of smart folders and Overview. Copy the folder, not single files. If `state.json` is damaged, the Manager keeps the damaged copy beside it as `state.json.corrupt.<time>`, shows a critical warning in Overview, and saves nothing until you repair or remove the file and restart it. If the folder is empty or not mounted while the proxy still lists Macs, the Manager does not start, says so in its log, and changes nothing. |
| Nothing more for the version history | The versions are files of the volume, in `/.juicemount/history`: a metadata dump and the bucket hold them. After a restore, the versions from after the dump are gone, like the files from after it. The switches are in `history.json` in `manager-state/`; without that file the history is off, and Overview says so ([`docs/HISTORY.md`](../docs/HISTORY.md)). |
| `<data>/respproxy/principals.json` | What the proxy enforces. The proxy writes the server entries at each start; the Manager writes the Macs. |
| `<data>/headscale/` | JuiceMount Link state (only if Link is on): the tailnet's keys and nodes. Without it every device must join again. |
| `<data>/objkeys/` | Per-Mac object keys. Back it up **together with** `principals-store.json` and restore them together. See `COMPOSE-ROLLOUT.md`, "objkeys/ emptied". |

Copy them while the Manager is idle, or stop the Manager first. All of them
are secrets: keep the copies at mode `0600`, off the NAS, and out of git.

Also copy the newest dump out of the bucket now and then (step 2 below). A
dump stored only in the bucket is lost if the whole NAS is lost.

## Restore the metadata

Use this when Redis lost its data and the object store is intact.

All commands below ran in the drill (see "The drill" at the end), against a
scratch Redis and a scratch object store, except where a step says **not run
in the drill**.

### 1. Stop everything that writes

Stop every service except `redis` and `minio`:

```bash
docker compose stop juicemount-manager juicefarm juicefs respproxy
docker compose ps respproxy          # must list no container
```

The proxy (`respproxy`) must stay stopped until step 6. A proxy that runs while
you load the dump lets connected Macs write into the half-loaded volume.

(Use your `jm-compose` wrapper, or the same `-f`/`--env-file` flags as the
install, if you have overlays.)

### 2. Get the newest dump

If the Manager's Overview still works, note the name of the newest dump. List
and copy the dumps with `juicefs sync` (run `juicefs` from the image named in
step 4 if it is not installed on the host). The object key goes in the
environment, not on the command line. Reading needs only the no-delete
`jm-client` key from `.env`:

```bash
DATA=/mnt/zSSD/juicemount          # your data folder (<data>)
mkdir -p ~/jm-restore/meta && chmod 700 ~/jm-restore
# The subshell reads the key from .env; it never appears on a command line
# or in shell history.
( set -a; . "$DATA/compose/.env"; set +a
  MINIO_ACCESS_KEY="${JM_OBJ_CLIENT_ACCESS_KEY:-jm-client}" MINIO_SECRET_KEY="$JM_OBJ_CLIENT_SECRET_KEY" \
  juicefs sync --include 'dump-*' --exclude '*' \
  minio://<minio host>:30151/zpool/zpool/meta/ ~/jm-restore/meta/ )
ls -l ~/jm-restore/meta/          # names sort by time: take the last one that is not dated in the future
gzip -t ~/jm-restore/meta/dump-<newest>.json.gz && echo ok
```

(`.env` holds plain `KEY=value` lines with URL-safe values, so `.` can read it.
If you keep the key somewhere else, use `read -rs MINIO_SECRET_KEY; export
MINIO_SECRET_KEY` instead of typing it into the command.)

(Drill 3: this `sync` form, with keys in the environment and a volume whose
`setting` holds no key, copied the dump from a real SILO server. The drill
used the SILO root key; the `jm-client` policy allows List and Get, as
`server/minio/jm-client-policy.json` shows.)

### 3. Start from an empty Redis

**Do not empty Redis with `FLUSHALL` or `FLUSHDB`.** That deletes the old data,
which you may still need, and a proxy from before this page does not notice it:
new files can then read back as old ones.

`juicefs load` refuses a database that is not empty. Move the old data aside,
do not delete it. `<data>/redis` is usually a ZFS dataset on TrueNAS, and a
mounted dataset cannot itself be moved (`mv` fails with "Device or resource
busy"), so move the files **inside** it into a subfolder:

```bash
docker compose stop redis
R="$DATA/redis"; LOST="$R/lost-$(date +%F)"
mkdir "$LOST"
find "$R" -mindepth 1 -maxdepth 1 ! -name 'lost-*' -exec mv -t "$LOST" {} +
ls -A "$R"                          # must list only the lost-* folder(s)
docker compose up -d redis
```

(If you prefer ZFS tools: `zfs snapshot` the dataset first, or `zfs rename` it
and create a new dataset at the same mountpoint. Check the new folder is empty
either way.) Redis starts empty and writes its new files beside the `lost-*`
folder, which it ignores.

(Drill: a fresh, empty Redis showed `DBSIZE 0` and `juicefs status` failed
with "volume not found". That is the starting state.)

### 4. Load the dump

```bash
juicefs load redis://<user>@<redis host>:<port>/1 ~/jm-restore/meta/dump-<newest>.json.gz
```

Verified in the drill with a plain Redis. In this stack Redis refuses every
login except `jm-proxy` and `jm-admin`, and the `jm-admin` secret exists only
inside the Redis container. **This step is not run in the drill against the
real ACL.** The way to do it without putting the secret in a command line:

```bash
REDIS=$(docker compose ps -q redis)
JFS_IMAGE=juicedata/mount:ce-v1.3.1@sha256:ddba2917edee5af0e0dc367c79aae55f91de4666f8c13795d238b937d44e3b3c
docker exec "$REDIS" cat /run/jm-redis/admin.pass | docker run --rm -i \
  --network "container:$REDIS" --entrypoint sh \
  -v "$HOME/jm-restore/meta:/dump:ro" "$JFS_IMAGE" -c \
  'META_PASSWORD="$(cat)" exec juicefs load redis://jm-admin@127.0.0.1:6379/1 /dump/dump-<newest>.json.gz'
```

If Redis answers that the database is not empty, step 3 did not start from
empty data, or the proxy runs (it writes a key of its own): go back to step 1.

Then note the time. Step 6 needs it:

```bash
LOADED=$(date -u +%FT%TZ)
```

### 5. Empty the server's cache

`juicefs load` does not keep the volume's counters: it continues just above
the highest number that a file in the dump uses. The numbers of the files that
you lost are free again, and a cache still holds the bytes of those files
under these numbers. The proxy prevents a second use of a number (step 6
shows how to check it). Empty the caches too; everything in them is also in
the object store:

```bash
find "${DATA:?set DATA to your data folder}/cache" -mindepth 1 -delete     # the juicefs service is stopped (step 1)
```

### 6. Start the stack and check

The proxy must start new here. One that ran during the load still remembers which
Mac made which file before the load, and refuses some writes because of that:

```bash
docker compose stop respproxy        # does nothing if it is stopped since step 1
docker compose up -d
docker compose logs --since "$LOADED" respproxy | grep 'crash fence'
```

The proxy's log must say `bumped 3 existing counter(s)` with a number above
1,000,000,000,000. The line must be newer than your load: a line from an earlier
restore or from a restart of Redis does not count. `--since "$LOADED"` shows only
new ones. The proxy adds that much to the counters when it first meets a
volume that was loaded from a dump, so that new files never get the number of
a lost file. If the line is missing (a proxy older than this page, or one that
ran during the load), do it
yourself **before a Mac connects**, then go on:

```bash
docker exec "$REDIS" sh -c 'export REDISCLI_AUTH="$(cat /run/jm-redis/admin.pass)"
  for k in nextchunk nextinode nextsession; do
    redis-cli --user jm-admin -n 1 INCRBY $k 1000000000000; done'
```

On **each Mac**: quit JuiceMount, open it again, and click **Clear Cache** in the
menu. It deletes downloaded data only. Files that still wait to upload stay.

Open the Manager and check:

1. **Overview → Volume** shows the volume name and the file count you expect.
2. **Overview → Data safety** has no critical warning. The newest dump is new
   after the next 6-hour run.
3. The **Principals** page shows the proxy live.
4. Open a few files from a Mac. A file made after the last dump is gone from the
   listing, but its chunks are still in the bucket. Garbage collection
   (Manager → Maintenance) removes such chunks when they are older than 7
   days. **Do not run it until you have finished checking.**

Everything written after the newest dump is lost from the listing. With a
6-hour interval that is up to 6 hours of work.

## Bring back overwritten blocks

A file is stored as blocks. A block is written once and never changed: a changed
file gets new blocks. If a broken or stolen computer with a storage key writes
other data over a block, the file that uses it reads wrong. When the storage
keeps old versions (Overview → Data safety → **Old versions of blocks: kept**),
the right data is still there **for 8 days after it was written over**. Then the
storage removes it, oldest first, and it cannot be brought back. After that the
block looks like any other one: no check can find it.

**How you learn of it.** The Manager looks at the names of all stored blocks once a night
(01:00 in the zone of `TZ`, or later that day if it was off) and shows the result in
Overview → Data safety → **Overwritten blocks**: how many, when, until which day they can
be brought back, and up to 20 files that use them. It changes nothing. The first look
comes 10 minutes after the first start. If a look fails, the card says so and the
Manager tries again every hour. The steps below do not need the card: `blocks check`
looks now.

**1. Stop what can make it worse.** Revoke the computer in the Manager
(**Principals**). In **Maintenance**, set **Compact** to Off until you are done:
it copies the content of blocks, also a wrong one, into new blocks, and those
cannot be brought back.

**2. Look.** This changes nothing. It reads the list of all blocks, which can take
a while on a large volume:

```bash
docker compose exec juicemount-manager juicemount-manager blocks check
```

Each line is one block whose content was changed after it was first written: its
name, when it was written over, and until which day (UTC) the content from before
can be brought back. The last line counts them.

These cases are normal, or need another choice:

- **Sent twice with the same content.** A computer that lost the connection sends the
  block again. The command counts these and does not list them.
- **A block that you brought back.** The command writes down what it brought back
  (`blocks-restored.txt` in the Manager's state folder), and neither the list nor the card
  names it again. Without that file, a block whose first content has left shows the time
  of your restore as "written over" for at most 8 more days. It is right. Do not restore
  it to an earlier time.
- **An encrypted volume** (`juicefs format --encrypt-rsa-key`). The same block sent again
  looks different each time. The list then has honest repeats too. Both contents are
  right, so step 3 does no harm.
- **A volume that was once restored from a dump with JuiceMount 0.5.2 or older.** New files
  could get the numbers of lost files. Then the *newest* content is the right one. Do not
  restore blocks that were written over between that restore and the update.
- **The server lost power or crashed.** Redis can lose its last second of work, and with
  it the numbers it gave out in that second. A computer that still uses such a number
  and a new file can then share the name of a block, and each needs its own content.
  Look at the files (step 5) before you choose, and take single blocks, not all.

**3. Bring them back.** Choose a time just before the damage began: the first "written
over" time of step 2 is right. You must name it; the command never guesses. Without
`--apply` it only shows what it would do:

```bash
docker compose exec juicemount-manager juicemount-manager blocks restore --before 2026-12-23T14:00:00Z
docker compose exec juicemount-manager juicemount-manager blocks restore --before 2026-12-23T14:00:00Z --apply
```

Every block with more than one content gets back what it had just before that time.
Read the lines before you add `--apply`:

| The line says | What it means |
|---|---|
| **would put back the content of ...** | The block changes. |
| **unchanged** | The block has that content already. If it is one of the damaged blocks, your time is too late. |
| **NOT RESTORED: no content from before that time is kept** | The block was first written after your time (then choose a later time for it), or its old content has left (then it cannot be brought back). Nothing is changed. |

To take only some blocks, add their names from the list. If the blocks were damaged at
different times, run the command once for each time, with their names. You can run it
again: a block that is right stays as it is. Nothing is lost: the content that is
replaced becomes an old version, so you can undo a wrong choice for 8 days with
`--before` and the time of the restore.

**4. Empty the caches.** They can hold the wrong data:

```bash
DATA=/mnt/zSSD/juicemount          # your data folder (<data>)
docker compose stop juicefs juicefarm
find "${DATA:?set DATA to your data folder}/cache" -mindepth 1 -delete
docker compose up -d
```

On each farm node on another host: stop its container, empty its cache folder, start it.
On **each Mac**: quit JuiceMount, open it again, and click **Clear Cache** in the menu.

**5. Check, on the same day.** `blocks check` must end with `0 overwritten`. The card
follows within a few minutes. Open the files
that were wrong. Then set **Compact** back to what it was.

`test/client-keys-lab` runs these steps on 100 blocks and compares the SHA-256 of
every file. It also shows on the real object store that old versions leave oldest first
and that a restore after that refuses.

## Get files back from a backup

The Manager's **Backups** tab copies folders of the volume to a destination: an
S3 or B2 bucket, an SFTP or WebDAV server, a folder, or a second JuiceFS
volume. A backup holds your files as plain files with the same names. You do
not need JuiceMount, Redis or the object store to read them.

Two folders matter at the destination:

| Path | Holds |
|---|---|
| `<your path>/` | The files, as they were at the last backup that finished. |
| `<your path>/.juicemount-metadata/` | Only with a backup of the whole volume (source `/jfs`): the newest metadata dump at each run, as `dump-….json.gz`. A dump holds the names, sizes and dates of **all** files in the volume, and the address of the object store. It holds no file contents and no password. Use it with "Restore the metadata" above if you lost Redis **and** the dumps in the bucket, but still have `<data>/bucket`. |

A backup of one folder never carries a dump: the destination would otherwise
learn the names of all your other folders. If you back up folder by folder, make
one more schedule for `/jfs`, or copy the dumps yourself (step 2 above).

What a backup does not do:

- It never deletes at the destination. A file you deleted or renamed in the
  volume stays there under its old name. Old dumps stay too.
- It keeps one version of each file: the newest one it copied. For older
  versions turn on versioning or snapshots at the destination.
- It compares size and date (whole seconds). A file whose bytes changed with
  the same size **and** the same or an older date is found only when
  **Verify** is on for the schedule.

What a backup leaves out:

- **Empty folders.** A folder without a file in it does not reach the
  destination.
- **`._NAME`, `.DS_Store`** and other files that an operating system makes for
  itself (`.Spotlight-V100`, `.Trashes`, `.fseventsd`, `.TemporaryItems`,
  `Thumbs.db`, `desktop.ini`, `.sync.ffs_db`), while **Skip OS metadata files**
  is on. It is on by default. `._NAME` holds the Finder tags, comments and
  resource fork of the file NAME: clear the box if you need them.
- **Links that cannot be followed:** a link to nothing, and a link with an
  absolute path. The schedule's history says how many. Every other link arrives
  as a copy of the file or folder that it points to, also when that is outside
  the source folder. A second JuiceFS volume is different: it gets every link as
  a link, and you need `--links` in the restore command to get them back.

### Copy a backup into the volume

This takes two steps: from the destination to a folder on the NAS, and from there
into the volume.

**1. Get the files.** The command runs in the Manager container, which has the
right `juicefs`. It writes to `/backups`, which is `JM_BACKUP_DIR` on the NAS
(default `<data>/backups`). There must be room for the files: if not, restore one
folder at a time. Do not use `/jfs` as the target: this container has no volume
there, and the files would land in the container itself. Type the password when
the command waits for it; it then goes through the environment and never onto a
command line:

```bash
M=$(docker compose ps -q juicemount-manager)
read -rs JM_SYNC_PASSWORD; export JM_SYNC_PASSWORD
docker exec -e JM_SYNC_PASSWORD "$M" juicefs sync --exclude '.juicemount-metadata/' \
  sftp://<user>@<host>:<port>:<folder>/<path>/ file:///backups/restored/
unset JM_SYNC_PASSWORD
```

Keep the `--exclude` for every kind. Without it a metadata dump would reach the
volume in step 2, where every Mac can read the names of all files.

For the other kinds, change the `-e` names and the source address:

| Kind | Environment | Source address |
|---|---|---|
| SFTP with a password | `JM_SYNC_PASSWORD` | `sftp://<user>@<host>:<port>:<folder>/<path>/` |
| SFTP with a key | `SSH_PRIVATE_KEY_PATH` = a key file inside the container | the same |
| WebDAV | `JM_SYNC_USER`, `JM_SYNC_PASSWORD` | `webdav://<host>:<port>/<path>/` |
| S3, B2 | `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` | `s3://<bucket>.<endpoint host>:<port>/<path>/` |
| Folder | none | `file:///backups/<path>/` |
| JuiceFS volume | `backup` = its Redis address, with its password | `jfs://backup/<path>/` |

- `<folder>` for SFTP is the path in the destination's settings. With none, it is
  `juicemount-backup` in the login's home folder.
- In a folder name write `%23` for `#`, `%3F` for `?` and `%25` for `%`. In an
  SFTP user name write `%40` for `@`.
- Add `--no-https` for a server without TLS.
- For B2 the endpoint host looks like `s3.us-west-002.backblazeb2.com`.
- To get the metadata dump itself, use the same command without `--exclude`, with
  the source address `…/<path>/.juicemount-metadata/` and the target
  `file:///backups/metadata/`.

The command ends with `Found: N, ... copied: N` and exit status 0. Any
`failed` above 0 means that files are missing: run it again, it copies only
what is not there yet.

**2. Copy them into the volume.** In the Manager, open **Migrations**, choose the
source `/backups/restored` and the destination `/jfs/data/restored`, and start. A
backup to a folder needs only this step: choose `/backups/<path>`. Check the files
from a Mac, move them where they belong, then delete `restored` in
`JM_BACKUP_DIR`.

**If the whole server is lost,** install a new server first (a new, empty
volume), then run the same command there. Your settings and Macs come from
the files in "What else to back up", not from this copy.

`test/backup-lab` runs this for all six kinds against real servers in
containers: back up, change the files, back up again, copy into an empty
folder, and compare the SHA-256 of every file. It runs step 2 for one of them.

## The drill

The drill proves that a dump brings the files back byte for byte. It runs on a
scratch Redis and a scratch object store, never on the NAS:

1. Start a throwaway Redis. Format a volume on a scratch object directory.
2. Mount it, write 145 files (small, medium, a few 30–70 MiB files across the
   4 MiB block size, an empty file, a name with spaces and accents, a symlink,
   nested folders), and record `sha256sum` for each.
3. `juicefs dump <redis> dump.json.gz`.
4. Delete the Redis container and its data. Start a new, empty Redis.
5. `juicefs load <new redis> dump.json.gz`.
6. Mount the restored volume. `sha256sum -c` over every file.

Result (2026-12-16, juicefs 1.3.1 with the JuiceMount patches, this
repository's `third_party/juicefs`):

| Drill | Dump from | Object store | Files | SHA-256 match |
|---|---|---|---|---|
| 1 | `juicefs dump` | local directory | 145 | 145 / 145 |
| 2 | the file the `--backup-meta` job wrote | local directory | 40 | 40 / 40 |
| 3 | the file the `--backup-meta` job wrote, fetched with `juicefs sync` | SILO (the compose image), keys in the environment | 40 | 40 / 40 |

Drill 3 also ran the Manager's Overview probe (`TestMetaBackupProbeLiveObjectStore`,
`internal/manager/overview_safety_lab_test.go`) against the real SILO server:
it read the dump as fresh, and a wrong key read as "could not be checked".

`test/restore-lab` runs steps 1 to 6 on the real compose stack with two
client mounts, twice in a row, and leaves out the cache steps on purpose: the
old caches stay, and every old and new file must still read back right.

To repeat the drill in your own setup, set `JM_LIVE_BUCKET_URL`,
`JM_LIVE_VOL`, `JM_LIVE_AK` and `JM_LIVE_SK` and run that test.

Run the drill on a copy of your own settings at least once a year, and after
any Redis or MinIO upgrade.

## Other failures

- **A Redis AOF that will not load.** Run `redis-check-aof --fix` on a copy
  first. If the AOF cannot be saved, restore from the newest dump above.
  Do not replay a damaged AOF into a live Redis: a partial replay can leave
  metadata that disagrees with itself.
- **`<data>/redis` put back from a snapshot or a copy.** The counters go back
  too. Before you start the proxy, delete its marker, so that it moves the
  counters as after a dump, then do steps 5 and 6:
  `redis-cli --user jm-admin -n 1 DEL jmproxy:v1:last_run_id` (login as in
  step 6).
- **The object store lost, Redis intact.** The dump does not help. The files'
  chunks are gone. Restore the bucket dataset from your own backup.
- **`.env` lost.** Back it up. Secrets cannot be recovered from the data.
