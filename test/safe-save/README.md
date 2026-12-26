# Safe-save lab

Apple's programs do not write into the old file. TextEdit makes a folder `note.txt.sb-A`, writes the new file in it, renames the old
file to `note.txt.sb-B`, renames the new one to `note.txt`, deletes `note.txt.sb-B` and removes the folder. This lab saves files in the
ways of TextEdit, Preview and Blender through JuiceMount's own server, over a real NFS mount, and counts each wrong answer.

    test/safe-save/run.sh                       # 1,120 saves, about 2 minutes after the build
    SS_LOAD=1 test/safe-save/run.sh             # the same on a busy computer
    SS_JM5=/path/to/other/jm5 test/safe-save/run.sh    # the same against another build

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
A second client, with its own server, lists and reads all files the whole time.

| Line of the result | Meaning |
|---|---|
| `error: CALL CODE` | the program was told an error. The lab counts it and tries the call again |
| `gave up` | the call still failed after a minute |
| `program: ...` | what the program's own mount showed was wrong |
| `server: ...` | the same, asked with single NFS calls, with no client's cache in between |
| `end, volume` / `server` / `second client` | a file is missing, wrong or too many after the end. Every file is compared |
| `did not reach the server` | a save was not on the volume after a minute |
| `known: ...` | counted, but it does not fail the lab (below) |

`longest` is how long the longest one lasted. All must be 0, except for:

- `known: second client ...`: the second client can keep a deleted name in its list for a while.
  This is not about the saving computer. `SS_STRICT=1` makes it fail the lab.
- `stale once`: at the end of an upload a file gets its number on the volume. The Linux client calls a file "stale" once when its number
  changes; the lab opens it again. Apple's published NFS client takes the new number.

The mounts below the two servers keep no file names, as a Mac's mount does (juicefs mounts with `novncache` there). The Linux
kernel would keep them for as long as `--entry-cache` says, 60 s with the app's settings. Then a file that a teammate replaced is the
old file for the second client for up to a minute, and each read of it is answered "try later" until then: the end check took 41 to
62 s. `SS_NAMES=60` runs the lab that way.

The client is Linux. It does not show how macOS or macFUSE cache names, and no real program takes part.
