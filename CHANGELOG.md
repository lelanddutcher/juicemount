# JuiceMount Changelog

## Unreleased

### Server

- Link becomes ready on a NAS that cannot reach GitHub. Headscale asked GitHub
  for a newer version with nearly every command. Where a firewall drops such
  traffic, each command took 30 s, the Manager stopped waiting after 10 s, and
  Macs could not connect from outside. The Manager turns that question off now,
  also for existing installs.
- **After a metadata restore, a new file never reads back as a lost file.**
  `juicefs load` hands out the numbers of files made after the dump a second
  time, and a cache on the server or a Mac then answered with the old bytes.
  The proxy now moves the counters far ahead when it meets a volume that was
  loaded from a dump, also when the load happened while the proxy ran. While
  Redis holds no volume, or a load is not finished, the proxy hands out no
  numbers. `server/RESTORE.md` also empties the caches.
- **Garbage collection keeps blocks of the last 7 days that no file refers to**
  (before: one hour). A laptop that slept in the middle of an upload lost the
  part it had sent, and its file gave read errors. With the new
  `docker-compose.yml` this also holds for a `juicefs gc --delete` that you run
  by hand in the `juicefs` or `juicemount-manager` container.
- **`POST /api/maintenance/gc` only reports** unless it gets `dry_run=false`.
  Before, a request without a parameter deleted. **Change scripts that call
  it.** The Maintenance tab and the GC schedule work as before.
- **The Manager does not start with an empty or unmounted state folder** while
  the proxy still lists Macs. Before, it took it for a new install and removed
  every Mac from the proxy's list. The log says what to do and names the folders
  on the NAS.
- `test/restore-lab` checks all of this on the real compose stack, also in CI.
- **Backups work with every destination kind.** S3, B2, SFTP and WebDAV
  backups failed at the start: the Manager gave the address and the login to
  juicefs in a form that it does not read. All six kinds (with folder and
  JuiceFS volume) now copy, copy again after a change, and restore byte for
  byte in `test/backup-lab`, which runs in CI against real servers. Logins go
  through the environment of the copy process (an SFTP key through a pipe),
  never onto a command line or into a log, a job record or an error text.
  Bundled JuiceFS patch 0043, `-jm29`.
- **A backup to a second JuiceFS volume goes to that volume.** When both
  volumes had the same name (the default name is the same for every install),
  the copy went into the source volume. **Look for a stray copy in your volume**,
  a folder with the path of the backup. Delete it only after you have checked
  that it is a copy.
- **A file that you replace with an older-dated one is backed up again.**
  Before, a backup skipped every file whose date was older than the copy at the
  destination, also when the size was different. Verify now checks those
  files too.
- **A folder with `#`, `?` or `%` in its name is backed up.** Before, the
  copy read another folder, or nothing.
- **The history of a schedule shows how each run ended:** done, FAILED or
  stopped, with the reason, also when the Manager restarted during a run.
  Overview warns about a schedule whose last run failed, that has not
  finished for twice its period, or that only does dry runs.
  The reason names the usual causes (full disk, login refused, no connection),
  and a row says how many links were left out.
- **A backup of the whole volume (`/jfs`) also takes the newest metadata dump
  along**, to `.juicemount-metadata/` at the destination (not for dry runs). A
  dump lists the names of all files, so a backup of one folder never carries it.
  `server/RESTORE.md` has a new section, "Get files back from a backup", which
  also lists what a backup leaves out.
- **A WebDAV upload has no limit on its total time.** It ends when the server
  takes no data, or gives no answer, for 30 minutes.
- **A schedule queues one waiting run at most.** An hourly schedule whose first
  copy took a day queued a run for every hour.
- **The default compose has a writable `/backups` folder** for file
  destinations. Set `JM_BACKUP_DIR` in `.env` to a folder on another disk.
- Test Connection for S3 and B2 now signs its request, so a private bucket no
  longer reports "403 forbidden".

**After the update:** the new `docker-compose.yml` is needed for file
destinations (`juicemount-setup.sh --upgrade` installs it). Open each saved
destination and press Test Connection. A destination without a usable address
now shows an error when you save it or run it. An SFTP destination without a
path now writes to `juicemount-backup` in the login's home folder.

If the server last ran with a proxy from before 0.5.2,
the first start moves the volume's counters ahead once. New files then have
large inode numbers. Nothing else changes.

