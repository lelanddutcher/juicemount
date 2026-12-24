# Feed lab

JuiceMount learns from a feed of Redis events what other clients change. This
lab cuts that feed in the ways a real network does, lets a teammate change
files in the gap, and measures how long this client's list of the volume stays
wrong.

It runs in one private container without a network: a real Redis, a real
JuiceFS volume with two mounts (the teammate's and this Mac's), and for each
cause one process with the app's metadata client behind its own small proxy.
The proxy can reset a connection, hold its bytes, or let the server's side
vanish while the client's side stays open.

```sh
test/feed-lab/run.sh OUT                          # all causes, about 6 minutes
test/feed-lab/run.sh OUT -only reset-5,forgotten  # some
JM_LAB_FEED_BIN=/path/old test/feed-lab/run.sh OUT   # a binary built from another commit
```

In the gap the teammate makes a file, replaces one, writes into one, renames a
folder and deletes a file. `OUT/table.md` has the seconds from "the link is
whole again" until the list is right; "not seen" means not within `-limit`
(180 s). `OUT/run/CAUSE` has the raw numbers and the client's log.

After a cut the full read starts at a random moment, 0 to 10 s later on a near
link and 0 to 60 s later on a far one, so that the Macs of a team do not start
together. "One scan" below includes that wait.

| Cause | Right when |
| --- | --- |
| `none`, `silent-5` | Nothing is lost: seen in seconds, no scan. |
| `kill`, `reset-*`, `silent-*`, `forgotten`, `restart*` | Every change within one scan plus 10 s. |
| `all-*` | The same, but a deletion only after the safety minute that follows an outage (about 70 s). |
| `busy` | As `reset-5`, although a teammate saves files all the time. |
| `flap`, `flap-far` | No scan while the link breaks every 3 s; right one scan after the last cut. |
| `looked*` | A deletion is seen although this Mac's mount still remembers the name. |
| `burst` | More folders change at once than the feed follows one by one: all are seen. |
| `quiet` | No scan and no more traffic than before. |

`JM_LAB_RESPPROXY=/path/jm-respproxy` puts the server's real proxy between the
clients and Redis. `JM_LAB_JUICEFS_IMAGE` is any Alpine image with `juicefs` and `fuse3`.

What it does not show: macOS. Its TCP gives up later than Linux's, a Mac
sleeps, and Finder keeps its own caches on top of the list.
