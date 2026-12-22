# Fault lab

This lab breaks one file at each step of a save, an upload, a rename and a
replace. Then it starts the app again and reports what the user is left with.

```sh
go run ./test/fault-lab                          # every fault, 4 slow flushes, then 40 kills during an upload
go run ./test/fault-lab -only rename             # scenarios whose name contains "rename"
go run ./test/fault-lab -kills 0 -stalls 0       # the single faults only
go run ./test/fault-lab -only "slow flush" -stalls 25  # 50 slow flushes: 25 of 5 s, 25 of 15 s
go run ./test/fault-lab -only "mid-upload kill"  # the kills only
go run ./test/fault-lab -gate                    # exit 1 when a rule below is broken
```

Half of the kills hit the upload of a new file. The other half hit an upload that
overwrites a file on the NAS. A run takes three to six minutes; start the last two
halves side by side to save time. It needs no other service.

## How it works

Each scenario has its own folder. A plain directory stands for the NAS mount, a
Go NFS client stands for the Mac, and the lab program starts itself again as
the app: the real store, spool, drainer and NFS server, in their real start
order. The product has no hook for the lab. A SQLite trigger stops the app
(`SIGKILL`) or makes one statement fail at the chosen step, or the lab edits the
files on disk while the app is down.

A slow flush is a disk that answers no flush for 5 or 15 s. `strace` holds the
flushes of the app at a random moment while two files are saved at once. Without
`strace` (macOS) these cases are left out, and the lab says so. One more case
hangs an upload for ever and writes on: macOS repeats a write that is told "try
later" without an end, so the server must answer with an error (after 2 minutes).

`-keep <folder>` keeps each scenario's database, spool, NAS folder and `app.log`.

## The rules

- **Launch refused**: one bad file must never stop the volume. Only a fault of
  the whole volume may, for example a database that cannot be read.
- **Bytes safe**: a complete copy of each acknowledged save exists somewhere.
- **Recovers alone**: the NAS has the whole file and nothing is left to do.
- **Listed as held**: a file that cannot recover alone is in `GET /spool` with a
  reason.
- **No overwrite**: bytes that another client wrote while the app was down stay
  under their name, and this Mac's save lands beside them as a conflict copy.
- **A save ends**: after a slow flush, both saves end within 30 s without an
  error and both files land whole. A write that cannot succeed fails within 160 s.
- **No false conflict copy**: without another client there is no conflict copy.

## What the lab does not cover

macFUSE, the macOS NFS client, Redis, a real network and the direct engine.

The two "power cut" cases put the disk into a state that lost writes can leave.
They do not cut power: what a drive or APFS keeps after a real power cut is not
proven here.

## Cases added later

Result before the change that they check, and after it:

| Fault | Before | After |
|---|---|---|
| overwrite: killed half way, then another client saves (4 sizes) | **overwritten** | stays; conflict copy |
| state: NAS copy missing, the local copy cannot move to quarantine/ | **bytes lost** | file held |
| one start with another database | **every waiting save moved away** | recovers alone |
| one start with the folder of waiting files empty | **file held for good** | recovers alone |
| power cut: the database forgets the save | starts; file listed | starts; file listed |
| power cut: the move to quarantine/ is undone | starts; file listed | starts; file listed |

## Baseline

This is the result before the volume learned to set one file aside: 32 of 40
single-file faults stopped the whole volume, and 0 of 20 kills during an upload
recovered. No bytes were lost.

| Fault | Result |
|---|---|
| save: killed between the write and the fsync answer | starts; file held |
| save: killed right after the fsync answer | starts; file held |
| save: killed while the save is marked ready | starts; file held |
| upload: killed as the upload is claimed | recovers alone |
| upload: killed after the copy, before the name is taken | **refused** |
| upload: killed with the file whole on the NAS | **refused** |
| upload: killed before the row is marked done | **refused** |
| upload: killed before the last clean-up | **refused** |
| upload: first completion statement fails once | **refused** |
| upload: marking the row done fails once | **refused** |
| upload: the last clean-up fails once | **refused** |
| upload: the NAS refuses writes until retries end | recovers alone |
| rename of a queued file: killed before the row moves | recovers alone |
| rename of a queued file: killed after the row moved | **refused** |
| rename of a folder with a queued file: the NAS refuses | **refused** |
| replace: killed after the copy, before the swap | **refused** |
| replace: killed after the swap | **refused** |
| replace: killed before the last clean-up | **refused** |
| in-place write: killed before the bytes | recovers alone |
| in-place write: killed after the bytes | **refused** |
| in-place write: one failure, the client retries | **refused** |
| state: upload was running | **refused** |
| state: completion hold on a running upload | **refused** |
| state: completion hold on a done row, NAS copy whole | **refused** |
| state: completion hold on a done row, NAS copy missing | **refused** |
| state: done row, spool file still there | **refused** |
| state: queued file missing from the folder tree | **refused** |
| state: part of the saved file was freed | **refused** |
| state: failed row without a size | **refused** |
| state: unfinished private file record | **refused** |
| state: unfinished publication record | **refused** |
| state: unfinished stage record | **refused** |
| state: damaged replacement record | **refused** |
| state: unfinished completion effects record | **refused** |
| state: a folder where the saved file should be | **refused** |
| state: saved bytes changed on this disk | starts; file held |
| state: unfinished create record | **refused** |
| state: .DS_Store in the spool folder | **refused** |
| state: unknown file in the spool folder | **refused** |
| state: unknown private file marker | **refused** |
| control: the local database is unreadable | refused, as it must be |
