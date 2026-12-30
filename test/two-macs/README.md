# Two Macs, one volume

This test answers one question: when two people work on the same volume, does a
version of a file ever vanish? It needs two Macs, or two simulated ones.

## The parts

| Part | Where it runs | What it does |
|---|---|---|
| `agent.py` | on each Mac, and once near the server | Saves, reads, renames and deletes files when it is told to, with plain file calls, in one folder of the volume. |
| `drive.py` | on the lab's Linux machine | Tells the agents what to do, at the same moment if need be, and judges the result. |
| `linux.sh` | on the lab's Linux machine | Two simulated Macs in containers, to try the test and to find faults without a Mac. |

Python 3.9 or later is enough. Nothing is installed, and no part needs
administrator rights.

Each file describes itself: every 4 KiB block names the save that it belongs to
and the version that this save was made from. So the test knows of each byte who
wrote it, and sees a mix of two saves.

## The rule

A save that ended without an error must be on the server at the end, under its
own name or as a conflict copy beside it. There is one exception: somebody read
this version and saved a newer one. The test also reports a file that shows an
older version than it did, a damaged file, and two Macs that do not show the
same in the end.

## The cases

| Case | What happens |
|---|---|
| `see` | One saves, deletes or renames; how long until the other one sees it? |
| `fresh` | One saves a file: a new one, `cat >` over it, a temporary file renamed over it, moved away and then new (TextEdit), changed in place. The other opens it 0.1, 1 and 5 s (`--delays`) after the save is on the server: once with a name that it has read before, once with one that it never asked for. The number is the time from that open to the first read with the new bytes, for `--rounds` files in each line. |
| `many` | One copies `--files` files into a folder. When the server has them all, the other opens them one after the other. With `--churn` the folder goes on to change meanwhile. The numbers are the seconds for one file. |
| `reads` | Both save and read the same 16 files at random, `--saves` saves in all. Every read must show one whole version, one that was saved before the read ended, and none older than this Mac showed before. Counted, and no fault: `stale once` (the Linux client says "stale file handle" once when a file gets another number) and a half-written file on the Mac that writes it in place. |
| `alone` | One reads `--files` files twice while nobody changes anything. The numbers are the commands and round trips that reached the server's Redis proxy. Linux lab only (`linux.sh counter`). |
| `same` | Both read 20 files and save them at the same moment, in five ways of saving. |
| `again` | Both save the same 20 files at the same moment. Then one saves again, first without a look at the file, then after one. |
| `behind` | One Mac saves a file, the other one saves the version it read before `--gaps` seconds later. Both versions are kept. |
| `users` | One changes everything in folders that belong to the user of the other Mac, or to user 0 of the server, with the usual rights (755, 644) and with private ones (700, 600). Then both try to write into read-only files and folders. |
| `open` | One has a file open. The other replaces, moves or deletes it. |
| `folder` | One copies 200 files into a folder that the other renames or deletes meanwhile, or whose parent the other renames. After a rename every file is in the renamed folder, once, and nothing has the old name. |
| `folder_far` | The same while the Mac that copies is 200 ms away. `--copied 50` makes it shorter. |
| `folder_offline` | The Mac that copies has no link during the rename and for `--outage` seconds. |
| `offline` | One loses its link. Both go on with the same files. The link returns. |
| `far` | One Mac is 200 ms away, and one folder has 5,000 files. |
| `mix` | Both work at random on 24 files for `--minutes`, with `--cuts` if you like. No save is lost, and a Mac that has its server takes every save. |
| `gone` | One Mac saves each of `--files` files while the other reads and deletes it, `--rounds` times. The delete comes a random time from `--window` after the save (with `--lead`, the read comes that long before the save, and `--again` reads once more directly before the delete). A delete may remove only the version that its Mac showed: every other save stays. A write in place reaches the other Mac's list within about 0.1 s, so its race is measured with the read directly before the delete (`--window 0,0.25`). |
| `mine` | One Mac changes files that it made itself (a copy over it, a tag, a date, a mode, a write in place, a new file, a new file whose upload has just ended) and deletes each one at once. Nothing may stay. |
| `cost` | One Mac deletes a folder of `--files` files with `rm -r`, near and far: the time, and with `--counter` the server's requests for one delete. |

## With simulated Macs

```sh
cd test/two-macs
./linux.sh up                          # a few minutes
./linux.sh run --out /srv/x see same open folder offline far
./linux.sh run --out /srv/x --minutes 10 --cuts mix
./linux.sh run --out /srv/x --rounds 20 --par 6 fresh    # 600 opens, about 10 minutes
TWO_FAR_MS=40 ./linux.sh link b far                      # b is 40 ms away (200 without the number)
./linux.sh run --out /srv/x --files 1000 many alone
./linux.sh run --out /srv/x --saves 300 reads
./linux.sh logs /srv/x && ./linux.sh down
python3 two_macs_test.py               # the test's own judgement
```

The two servers run as the users 501 and 502, as the first and the second account
of a Mac. `TWO_USERS="0 0"` runs both as root, who may do everything.

`TWO_ENV="NAME=VALUE ..."` gives both servers more environment. `TWO_LOG=debug`
in it makes them log every step.

Several labs on one machine replace each other's images. Give each one its own
name for them: `JMLAB_TAG=mine`.

These clients use the Linux kernel's NFS client. A fault here is a fault. A pass
here says nothing about what a Mac keeps in its memory.

## With two real Macs

1. On the Linux machine: start the server with a door (see "Real Macs through
   the door" in `../remote-lab/README.md`) and name both Macs `near`.
2. On each Mac: mount the lab's volume with JuiceMount. Use a test volume, never
   one with real files.
3. On the Linux machine, with a file that holds a random word (or the line
   `sha256:HEX` of a word that only the Mac knows):

   ```sh
   ./drive.py --listen 192.0.2.10:47100 --token word.txt --out results \
     --link ./door-link.sh see same open folder offline far mix
   ```

   `--link` is a command of your own. It gets `a` or `b` and `near`, `far` or
   `cut`, and calls `../remote-lab/lab.sh door STATE ADDRESS`.
4. On each Mac, with the same word in a file:
   `python3 agent.py a /Volumes/NAME/two-macs 192.0.2.10:47100 word.txt` (`b` on
   the second one). A Mac at the engine level `direct` cannot write inside a file
   yet: `--not-inside b` for the driver.
5. Near the server, on a plain JuiceFS mount:
   `python3 agent.py server /mnt/two-macs 192.0.2.10:47100 word.txt`.

`results/results.json` has a line for each check, and `events.jsonl` every step.
The connection between the parts is not encrypted, and the agent cannot know who
the driver is. Use it in your own network. The agent touches only its folder on the
volume and one temporary folder; on a Mac with other work on it, let macOS hold it
to that, with `sandbox-exec` and a profile that allows writes in these two only.
