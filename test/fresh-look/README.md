# Fresh-look lab

Before an upload writes over a file on the server, the app looks whether a teammate changed that file. This lab counts how
often a change of the last seconds is lost: replaced by a save of this Mac without a conflict copy.

    test/fresh-look/run.sh                                 # all cells, 20 files each: about 20 minutes
    FL_T=0.1 FL_SAVES=rename test/fresh-look/run.sh        # one row, about a minute after the build
    FL_JM5=/path/to/other/jm5 test/fresh-look/run.sh       # the same against another build
    FL_ROOT=/path/to/checkout FL_BUILD=/path/to/jm5 test/fresh-look/run.sh    # only build that server

It needs Docker with `/dev/fuse`. It makes one private network and three containers named `jm-fresh-look-*`, and removes them.
Build other checkouts with `FL_BUILD`: the server has one hook (`hook/hook.go`), which holds an upload back until the teammate's
change is `T` seconds old. The change counts from the moment that the server has it. The other settings are at the top of `run.sh`.

| Setting | Values |
|---|---|
| `FL_SAVES` | `rename`: a new file is renamed over the old one, as most programs save. `twice`: the same two times, with the teammate's change between them, before any upload (`T` below 4 s). `direct`: the file itself is written while online. `offline`: the file itself is written while offline, and uploaded later. `again`, `again-big`: a second save after an upload whose last step was refused; 4 KiB, and more than 1 MiB |
| `FL_CHANGES` | `inplace`: into the file. `rename`: a new file over it. `samedate`: into the file, with the same length, and the old date set back |
| `FL_WHO` | `plain`: a `juicefs mount`. `mac`: a second server like this one, over NFS. `webdav`: the server's WebDAV |
| `FL_FEED` | `off`: this client gets no news of any change, as when its connection for the news is broken |
| `FL_LEASES` | `passthrough` (a new installation) or `enforce`: both clients are Macs behind the server's proxy, and the files are in a project. One Mac at a time has the project. Each client says "Done editing" after its own save |

For `T` of up to about 5 seconds the change comes after our save, and before its upload. For a longer `T` it comes before our save.

| Column | Meaning | Must be |
|---|---|---|
| `lost` with `shown` false | the teammate's bytes are gone, and this client had not shown them before our save began | 0, except for the two cases below |
| `lost` with `shown` true | this client showed the change first: our program saved over a version that it could see | no limit |
| `conflict copy` | both versions are there | - |
| `ours missing` | only the teammate's version is there: it came after our upload | - |
| `other_mac_waits` | with `FL_LEASES`: the teammate's save waits on their Mac, because we have the project | - |
| `error` | our program was told that its save failed | - |

Two cases stay. `direct`: an online write into an existing file goes to the server at once, and the last writer wins, as on
every file server. `samedate` with a `T` of more than 15 seconds: nothing on this client can tell that the file has other bytes.

A Mac cannot set the old date back within one save here, so use `FL_CHANGES=inplace,rename` with `FL_WHO=mac` and `FL_LEASES`.

The client is Linux. Its kernel keeps attributes and names as long as the app's settings say (10 and 60 seconds). It does not
show how macFUSE uses these settings.
