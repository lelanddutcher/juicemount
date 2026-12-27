# Safe-save lab

Apple's programs do not write into the old file. TextEdit makes a folder `note.txt.sb-A`, writes the new file in it, renames the old
file to `note.txt.sb-B`, renames the new one to `note.txt`, deletes `note.txt.sb-B` and removes the folder. This lab saves files in the
ways of TextEdit, Preview and Blender through JuiceMount's own server, over a real NFS mount, and counts each wrong answer.

    test/safe-save/run.sh                       # 1,120 saves, about 2 minutes after the build
    SS_LOAD=1 test/safe-save/run.sh             # the same on a busy computer
    SS_JM5=/path/to/other/jm5 test/safe-save/run.sh    # the same against another build
    SS_ENGINE=direct test/safe-save/run.sh      # both servers with the engine that has no mount

It needs Docker with `/dev/fuse` and the kernel's NFS client. It makes one private network and three containers named
`jm-safe-save-*`, and removes them. Exit 1 means that a check failed. The other settings are at the top of `run.sh`.

| Way | What it does |
|---|---|
| `textedit` | as above; the next save waits until this one is on the volume |
| `quick` | the same, but the next save comes within 3 seconds, before the upload |
| `preview` | the old file is renamed to `.nfs.<number>` and deleted 7 to 16 seconds later |
| `blender` | `proj.blend@` is written, `proj.blend` becomes `proj.blend1`, `proj.blend@` becomes `proj.blend` |
| `late` | TextEdit's way, but the new file waits 4.5 to 6.5 seconds in its folder. The upload starts at that moment, and must not bring the removed folder back |

Each way runs on two mounts of the server: one that keeps no attributes, and one with the attribute times of the app.
A second client, with its own server, lists and reads all files the whole time. Each save begins with its own number
(`note3.txt save 8`), so the lab can say which save a reader got. Two more readers ask the second client's server itself, in
single NFS calls, with no kernel cache in between (`SS_WATCHERS`).

| Line of the result | Meaning |
|---|---|
| `error: CALL CODE` | the program was told an error. The lab counts it and tries the call again |
| `gave up` | the call still failed after a minute |
| `program: ...` | what the program's own mount showed was wrong |
| `server: ...` | the same, asked with single NFS calls, with no client's cache in between |
| `second client: ...` / `second server: ...` | what a reader on the second client got, through the kernel or from its server itself: `bytes of no save` (a mix, or a cut file), `the size does not fit the bytes`, `an older save after a newer one` |
| `second client: an older save` | only with `SS_SECOND=N`: the second client returned an older save more than N seconds after the save was on the volume |
| `end, volume` / `server` / `second client` | a file is missing, wrong or too many after the end. Every file is compared |
| `end, second client: bytes of no save` | after the last save the second client returned bytes that no save had |
| `did not reach the server` | a save was not on the volume after a minute |
| `known: ...` | counted, but it does not fail the lab (below) |

A line with `wrong content` of the second client also says what each side showed: `showed` (which save), `its mount` (size, date
and number in its kernel), `its server` (the same from its server, with the first bytes), `first server` and `volume`.

`longest` is how long the longest one lasted. All must be 0, except for:

- `known: second client ...`: the second client can keep a deleted name in its list for a while.
  This is not about the saving computer. `SS_STRICT=1` makes it fail the lab.
- `stale once`: at the end of an upload a file gets its number on the volume. The Linux client calls a file "stale" once when its number
  changes; the lab opens it again. Apple's published NFS client takes the new number.

## The end

After the last save each folder is looked at on the volume, through the server and on the second client, until it is right.
A side has `SS_END` seconds (45). The look that begins after that time is the last one, and what is wrong in it fails the lab.

With `SS_NAMES=60`, one look at a folder of the second client can take a minute. The mounts below the two servers keep no
file names by default, as a Mac's mount does (juicefs mounts with `novncache` there). The Linux kernel would keep them for as
long as `--entry-cache` says, 60 seconds with the app's settings, and `SS_NAMES=60` runs the lab that way. When a teammate's save
takes the name in that time, the server does not read the old file: it answers "try again" until its mount shows the new one
(41 to 62 seconds in the end check), and the Linux client waits. What the look read before that wait is old by then.
A look that only ended after the time was the last one before, and a file that it had read just before the file's last save
arrived counted as wrong. `probe.py --self-test` holds this rule; `run.sh` runs it first. Two lines of the result tell about it,
and neither fails the lab:

- `after the last save the second client showed other bytes of N files: ...`: what the looks saw before they were right, and
  when the last file was right.
- `a look at FOLDER of the second client began ... and ended after ...`: the former rule would have failed this run.

With `SS_ENGINE=direct` there is no such mount and no such wait: the end is right at once.

The client is Linux. It does not show how macOS or macFUSE cache names, and no real program takes part.
