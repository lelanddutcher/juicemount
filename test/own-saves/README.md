# Own-saves lab

One client saves files in the ways macOS programs do. Its Redis feed arrives up to 3 seconds late, and out of order between
connections. No other client writes. Afterwards every save must be uploaded, with the right bytes, under one name.

    test/own-saves/run.sh                          # 200 names x 5 saves
    OS_NAMES=60 OS_SAVES=3 test/own-saves/run.sh   # under a minute
    OS_REFUSE=5 test/own-saves/run.sh              # with refused WRITEs
    OS_JM5=/path/to/other/jm5 test/own-saves/run.sh   # the same against another build

It needs Docker with `/dev/fuse`. It makes one private network and three containers named `jm-own-saves-*`, and removes them.
Exit 1 means that a check failed. The other settings are at the top of `run.sh`.

The client is not macOS. It sends single NFS calls, sees the status of each answer, and follows macOS in two points: it sends a
call again only after "try later" (NFS3ERR_JUKEBOX), and takes "not found" on a RENAME for success.

The server keeps its database and its waiting saves in memory (tmpfs). On a busy disk one call can wait for more than a minute
behind other calls. That measures the disk, and it takes ten times as long.

| Field of the report | Meaning | Must be |
|---|---|---|
| `failed_saves` | the client was told an error, or "try later" for a minute | 0 |
| `stuck` | uploads that did not finish | 0 |
| `conflict_copies` | copies made although nobody else wrote | 0 |
| `empty_or_missing`, `wrong_bytes` | the file on the volume is not the save | 0 |
| `wrong_through_nfs` | the server shows another size or other bytes | 0 |
| `ghost_names` | names that are listed but were renamed or deleted | 0 |
| `try_later` | how often the client had to send a call again | no limit |
| `refused_writes` | how many WRITEs the server refused because their row changed | more than 0 with `OS_REFUSE` |
| `settle_seconds` | from the last save to the end of the last upload | no limit; more than 45 means that a save was held for nothing |

Without `OS_REFUSE` hardly any WRITE is refused, and the run says nothing about `nfs/refused_write.go`. With `OS_REFUSE=5` the
script builds a server with one more call (`refuse/refuse.go`): it makes a new row for the file of about each 5th WRITE, after the
lookup of its handle and before its turn. A WRITE to a save that waits and a WRITE to a file on the volume are refused then.

`-seed` picks the order of the saves. Two runs with one seed differ, because the timing does.
