# finder-open

Where does the time go when Finder opens a large folder on the volume for the
first time? This folder holds the tools that answer with numbers: a replay of
the calls on Linux, a recorder for the real calls on a Mac, and a server with
nothing behind it.

## The path of one call

Finder asks macOS. The NFS client in macOS sends calls to JuiceMount's file
server on the same Mac. The server answers from its list in memory, or it asks
the volume (the JuiceFS mount; its metadata is in Redis).

## The commands

One binary: `go build -o fo ./test/finder-open` (on Linux add
`-tags nosqlite,nomysql,nopg,notikv,nobadger,noetcd` and `CGO_ENABLED=0`).

| Command | What it does |
|---|---|
| `fo open` | Sends the calls of one opening to a server, one call at a time, without any cache of its own. Prints the time for each kind of call: at the client, in our server, in the volume. |
| `fo tap` | Stands between the NFS client of a Mac and the server. Writes one line for each call: kind, name, start, duration, bytes. |
| `fo calls` | Reads a recording. Prints the calls for each kind, the time the client waited for answers, and the time between calls (the client's own time). |
| `fo null` | A file server with nothing behind it: folders of empty files in memory, the same protocol code. What a Mac needs against it is the time that no change of our server can remove. |
| `fo replay` | Sends the calls of a recording to another server, in the same order. |
| `fo peer` | A teammate makes, changes, replaces and removes files while the client looks. Prints for how long the client saw the old state. |
| `fo fill`, `settle`, `load`, `summary` | Helpers of `run.sh`. |

`run.sh` builds a private lab in Docker (Redis, an object store, two JuiceFS
mounts of one volume with one server over each) and runs the openings and the
teammate's changes. With `FO_BEFORE=/path/to/jm5` a second build serves a third
mount, and the openings of the two builds alternate: a before and an after
that meet the same machine. See the head of the script for the settings.

## What the model of an opening rests on

`fo open` is a model. It is not a recording of Finder.

Read in Apple's source (xnu `bsd/vfs/vfs_attrlist.c`, `bsd/vfs/vfs_xattr.c`,
and the NFS client `nfs_vnops.c`, `nfs_bio.c`, `nfs_subs.c`):

1. A folder listing with attributes (`getattrlistbulk`) has no fast path on
   NFS. The kernel reads the names (READDIR) and then asks for each name
   (LOOKUP with the mount option `nordirplus`).
2. Finder info and the size of the resource fork are extended attributes. On
   NFS version 3 they live in the file `._NAME`. Each question about them is
   one LOOKUP of `._NAME`. With `nonegnamecache` the answer "no such file" is
   not remembered, so each question is a new call.
3. "May this user read the file" is one ACCESS call for each file. macOS keeps
   the answer for 60 s.
4. When the date of the folder changes, macOS drops what it knows about the
   folder's names and asks again.

A guess, until a recording from a Mac says otherwise:

1. How many times Finder asks for the extended attributes of one file. The
   model asks twice.
2. Whether Finder reads the start of each file the first time it sees the
   file (flag `-read-heads`). A read of a file that the server has not opened
   yet costs one open through the volume. This is the largest time in the
   model. The flag is off by default.

## A recording on a Mac

```
fo tap -listen 127.0.0.1:CPORT -to 127.0.0.1:NFS_PORT -out real.jsonl
```

Mount the volume a second time through `CPORT` with the options of the real
mount, open the folder in Finder, stop the tap, then:

```
fo calls -in real.jsonl
```

The table shows what Finder asks, how long our server needs, and how long
Finder works between two calls. The same opening against `fo null` gives the
time of macOS and Finder alone.
