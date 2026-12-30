# Engine-direct lab

JuiceMount on a Mac needs macFUSE, a kernel extension that each user must
allow in Recovery mode. `JM_ENGINE=direct` works without it: a helper process
(`juicefs jm-engine --jm-direct`) reads and writes the volume, and the NFS
server talks to it over a private Unix socket. It is off by default.

This lab tells when `direct` is good enough to replace the FUSE mount. It runs
the real server (`cmd/jm5`), the real bundled `juicefs`, Redis behind the
server's RESP proxy, and the object store. Every case also runs with
`JM_ENGINE=fuse`, for comparison.

## Run it

You need Docker with Compose v2, Go, jq, gcc with a static libc, and a Linux
kernel with FUSE, NFSv3 client support and `pidfd_getfd` (5.6 or later).

```sh
cd test/engine-direct-lab
export TMPDIR=/some/short/path     # optional; Unix sockets need short paths
./run.sh up                        # about 2 minutes; the first build takes longer
./run.sh case rewrite lan          # one case, both arms
./run.sh case kill lan direct      # one case, one arm
./run.sh all lan                   # every case, 20 minutes for each arm
./run.sh all abroad                # 30 to 60 minutes for each arm
./run.sh long lan                  # kill for 10 minutes with a 20 GB read
./run.sh long abroad               # 100 renames in each of 5 runs; 1 to 2 hours
./run.sh selfcheck                 # plant a fault in each case; see below
./run.sh summary                   # the table of the last run
./run.sh link far-100              # change only the link
./run.sh down                      # remove every container, network and volume
```

`run.sh` uses `../remote-lab` for the servers, the link and its profiles, as
its own Docker project (`ED_PROJECT`, subnets under `ED_NET`). It publishes no
port. The first kernel mount loads the host's `nfsv3` module, if it is not
loaded already. That, and the `tc` modules of the remote lab, are the only
effects on the host.

The arms take turns. If both ran at the same time, they would be two Macs that
work on one volume, and one would change the results of the other. To run them
at the same time, start a second lab and give each one arm:

```sh
export ED_PROJECT=jm-engine-lab-b ED_STATE=.state-engine-b ED_NET=10.238
./run.sh up && ED_ARMS=direct ./run.sh all lan
```

One round of all cases adds about 4 GB to Docker's disk, and `down` frees it. Keep
that disk under 88 % full: JuiceFS stops caching on a disk that is almost full,
and then `pins` and the read cases give false results.

Do not run `up`, `build` or `probe` while a case runs: a client executes the
programs that they replace.

`ED_BIN=DIR ./run.sh up` tests binaries built elsewhere (`jm5`, `juicefs` and
`jmapp`), for example the ones of another commit.

## The parts

| Part | What it is |
|---|---|
| `<project>-fuse`, `<project>-direct` | One client container for each arm, with its own network name space, block cache and write buffer. Each logs in to the proxy as an enrolled Mac, never as admin. |
| `/vol` in a client | The server's NFS export, mounted by the **Linux kernel's NFSv3 client** with the app's mount options, as far as Linux has them. All application calls go through it. |
| `/mate` in a client | The teammate: a second JuiceFS client of the volume. It makes the files, replaces them, and checks the bytes on the server. |
| `edlab/` | The program that runs a case in a client: it starts `jm5`, mounts it, acts as the applications, breaks things and compares. |
| `mountprobe/` | On a Mac, the app reads the mount table and holds its FUSE mount through a small macOS helper. This stands in for it on Linux, so the fuse arm uses the app's own mount code and arguments. |
| `app/labmain.go.txt` | `cmd/jm5` has no pins. For the case `pins`, `run.sh` builds the app's library (`./bridge`) as a program (`jmapp`). This file starts it. |

The volume keeps deleted files in the trash for one day, as a real server does.

`edlab` starts the server through `edlab noio`, which marks it as a process that the kernel's file systems wait for
(`PR_SET_IO_FLUSHER`; the client containers have `SYS_RESOURCE` for it). The NFS client here is the kernel of the
machine that also runs the server. Without the mark, a server that asks for memory on a machine short of it can be
made to wait for blocks of its own volume, which only it can make safe. Then it stands still, and so does every other
process of the machine that asks for memory. If `ps` hangs during a run, kill the lab's `jm5` first.

## The cases

| Case | What happens | Passes when |
|---|---|---|
| `rewrite` | On files that are on the volume already: copy over one, append to one, truncate one to 0. Also write a new file with a 60 s pause in the middle. | Every call succeeds. The SHA-256 on the server is equal. |
| `kill` | `kill -9` the helper every 30 s during a long read, a copy and 100 saves. The first kill comes after 10 s. | 0 application errors, equal checksums. |
| `busy` | List a folder of 5,000 files in a loop, save 200 times and read a clip at the same time. | 0 errors. The helper's count of open handles returns to its start value. |
| `flags` | Start the FUSE mount and the helper for each of the four link classes. | The arguments are equal, except those that only a mount or only a helper has. |
| `pins` | Set the cache to 250 MiB, pin 300 MiB, read 400 MiB of other data. Then kill and start the app, and do it again. | Reading the pinned files downloads nothing. |
| `stages` | Run the app's library (`jmapp`) and stop everything at once in the middle of uploads, 5 times. Then ask it to save the set-aside files to this machine. Only `direct`; not a part of `all`. | A minute after each start no half-uploaded file of the stopped process is on the server, and no name is listed with 0 bytes. The app lists each set-aside file with its size. At the end every finished copy is whole, on the server or in the folder of kept files. |
| `replace` | A teammate replaces a file. Open and read it at once. 100 files. | New bytes, 100 of 100. A retry that ends in new bytes is good. |
| `rename` | Rename files in a folder eight levels deep, 5 runs. | `direct` takes at most 1.5 times the fuse time (the table compares the medians). |
| `renamekinds` | The same folder, five kinds of rename, 5 runs of 4 each: a file to a free name (`plain`), over a file (`over`), a new file over a file as an app saves (`save`), into another folder (`into`), a folder (`folder`). Not in `all`: `./run.sh case renamekinds abroad`. | Every call succeeds, every save is on the server, every name is right on the teammate's mount. The numbers `s_<kind>` are the medians. With `-trace`: two renames of each kind, one by one, each printed with its start time, for a count of round trips. |
| `spool` | Copy 1.5 GiB with a write buffer of 1 GiB. | No error, equal SHA-256. |
| `freeze` | Stop the helper with SIGSTOP while reading, saving and listing. | No call takes longer than 90 s. No accepted save is lost. |
| `linkdown` | Drop every packet for 60 s during the same work. | The same. |
| `pinchange` | Pin a folder of 20 files, 10 times. During each pin the teammate changes something beside them (`-change`). | All 20 get ready in every round, and every read gives the right bytes, at the end also with the link cut. |
| `folders` | Read a 4 GiB file that stays open and 100 small files once a second, all from the local disk, while the teammate makes a folder every second elsewhere. | Every read gives the right bytes. The numbers are what counts: the times of the reads, and `from_unix` and `to_unix` to count the questions in the log of Redis (`MONITOR`). |
| `reopen` | Read 100 small files from the local disk, one after the other, again after a pause (`-settle`, 31 s) in which the server's lists of their blocks got too old to trust. `-rounds` times. | Every read gives the right bytes. The numbers are what counts: the seconds for the 100 files. |
| `offlinesave` | Cut the link. Save by rename over files of the server, as macOS does: with "._" files, with a file that is open, twice, and `cp` over a file. First before the app knows that it is offline, then offline. Bring the link back. | Offline each call works in less than 1 s. The server ends with the last save of each file and no other name. |
| `offlinemove` | Cut the link for 40 s, `-rounds` times (at most 5; `-seconds` for a longer cut). Meanwhile three programs save as TextEdit, Preview and Blender do: they move the old file away, give its name to the new one, and delete the old one or keep it as a backup. The first save is before the app knows that it is offline. With `-again` the app is killed during each cut and starts without a link. With `-peer` a teammate saves over a file just when the app gives it another name on the server (start `edlab peer` in the client of the other arm first, and clear `/mate/peer`). | Every save works, and each one after the first takes less than 0.5 s. A minute after the link is back the server has the last saves, the backup, and no other name. With `-peer`: every file that the program or the teammate saved is there, and no file has a technical name. |
| `offlinefolders` | An editor lays out a folder tree without a link: `-files` folders (200), five deep, some renamed or removed again, three copied folders with their files, dates and rights, and new rights and dates for 16 files and folders of the server. A save follows as soon as the link is back. With `-again` the app ends in the middle and starts without a link. With `-peer` a teammate changes the same names during the cut (start `edlab teammate` in the client of the other arm first). | 60 s after the link is back (15 min for more than 1,000 folders) the server has the tree, the bytes, the rights and the dates, and no other name. With `-peer` the later change wins, and a folder whose name a teammate's file took is beside it. No call offline takes 1 s. |
| `offlinerandom` | Random changes of a tree against a model: make, rename and remove folders, save files, set rights and dates. The link is cut `-rounds` times. With `-again` the app is ended in every second cut. `-files N` is the seed, to repeat a run. | The server has what the model has within 60 s of each cut. A save over a file that the restart set aside may be missing, and is in the person's list. |
| `onlinecost` | With a link: 200 folders, five deep, and `-files` (1,000) files. Counts the calls to Redis, less those of a quiet time. Nothing else may use the lab's server. | Nothing: compare the numbers of two builds. |
| `cutduringsave` | Seven programs save in seven ways without a pause (a new file, `cp` in two ways, by rename, TextEdit, macOS with the old file open, inside the file). The link is cut 0, 0.2, 1 and 2.5 s after they began, `-rounds` times each, for `-seconds` (25), and they go on. A file that is not on this Mac is read at the same time. `-files N` takes only the first N cuts. With `-again` the app ends offline and starts without a link; an app that sets saves aside when it stops before they are complete fails the last check then. | No program waits longer than 10 s, and every save works (one inside a file is refused offline, and works again when the app is online). The read ends within 2 s after the app knows that it is offline. The server has the last save of each file, no other name and no conflict copy. |
| `writeaftercut` | A program has a file of the server open and writes inside it, with fsync. The link dies during that write, for `-seconds` (25). When the app is online again the program calls fsync once with nothing written, because the kernel can still have errors of the WRITEs before (the notes say so, and how many WRITEs were refused since). Then it writes again: with the same open file, and with a new one. Five files, `-files N` takes only the first N. On `abroad` they have at most 2 MiB. | Both writes work at the first try and are on the server. No read gives bytes that nobody wrote, also behind the end of the file that was to grow. |
| `cutduringchanges` | Programs that do not save: they make and remove folders, change modes, lengths and dates, make links and delete files. The link is cut for `-seconds` (25), `-rounds` times (at most 4). | The server has what the programs were told, and nobody hears "file exists" about its own new folder or link. How many modes, dates and folders of the time offline are missing later is only counted. |
| `begunupload` | Save three files with a second name (hard link) in place offline: such a file is written over by its upload. Bring the link back until their uploads have begun, and cut it: the server has empty or half files. Offline, save over one by rename, rename one, and do both with one. Bring the link back. Use `abroad`, else the uploads are too fast. | The server ends with the last saves under the last names, and no other name. |
| `manysaves` | Save by rename 200 times over ten files, with short pauses, and 50 times offline. | No conflict copy, and the last save of each file is on the server. `online_save_median_s` is the time of one save online, to compare two builds under the same load. `own_number_after_*` counts the files that the app's list still has under its own number after the uploads. |
| `saveinplace` | Programs that empty a file of the server and write it again (`cat > x`): 50 MB once, 1 MB many times, 20 files that a teammate changes at the same moment, a file with a mode and an attribute. The server's file is looked at every 100 ms. For the times: a line added to a file and a change in its middle. | The 50 MB take the program less than 2 s, with no error. Each look sees a whole old or a whole new file. The teammate's change stays, 20 of 20, and the save is beside it as a conflict copy. Mode and attribute stay. |
| `longcopy` | Copy a file of `-mb` MB (60) as macOS does: up to 16 WRITEs at once, and after "try later" the same call comes again after 4, 8, 16 and 30 s. `-pauses` times (2) the writer sends a COMMIT and stops for 6.5 s, so that the app takes the file for complete. Meanwhile ask for the root, the folder, its list and other files twice a second, and write small files. `-over` copies over a file of the server. `-dated` sets a date after the last COMMIT, as `cp -p` and Finder do: the app takes it for a sign that the file is complete. `-part` is the size of one WRITE in KB; with 1001 a COMMIT comes in the middle of a block, as a flush of a program does. Use `thin-far` (10 Mbit/s, 200 ms), or `far-100` (100 Mbit/s, 200 ms) for a large file with a pause (`-mb 512 -part 1001 -pauses 1 -pause 40s`). | The copy takes as long as the same copy without a pause. No WRITE takes longer than 2 s, and no question about another file. The server ends with the whole file, a teammate never sees a half one, and no other name is left. `sent_on_the_link_percent` shows what the wrong guesses cost. The parts of a file of more than 16 MiB go up in the pauses, into a hidden file; its name comes 45 s after the last byte, or at once after a sign of its end (`-dated`). `looks_that_saw_a_half_file` counts the looks of the teammate that saw another length or other bytes. |
| `largesave` | The room for local copies is 64 MB, and each file has `-mb` MB (200). `-rounds` times, a program saves such a file: a new one, over a file, by rename, as the Finder copies, and with the front written last (`faststart`). `-then new,mac,...` takes other ways, also `moved`, `deleted`, `second`, `teammate` and `quit`: what a person or a teammate does in the middle. `-again`: a pause of 30 s in the middle. `-files 2000 -env JM_SPOOL_SIZE_MB=240`: a save that fits, beside 2,000 small files that wait. A teammate looks at the name every 100 ms, and small files are saved beside it. Use `far-20` (20 Mbit/s, 200 ms) for the times. | The server ends with the right bytes, and never has a part of a file under its name. The local copies stay in the room. Each small save ends in 10 s. On a slow link the time is at most 1.15 times that of the bare link. |
| `largekill` | `kill -9` the server and its helper at a random moment of such a save, and start it again. `-rounds` times. On `fuse` the lab takes the old mount away first, as the app does. | The server has the whole new file, or the old one, and then the app lists the save. No half file is ever seen. |
| `largecut` | The link is dead for `-seconds` in the middle of such a save. | Every call gets an answer in 10 s. After the limit the program is told that there is no space, the old file stays, and the app lists the save with the reason. After a short cut the save goes on and is right. |
| `killsave` | `kill -9` the server and its helper at a random moment 0 to 7 s after a save in place, and start it again. `-rounds` times, 30 by default. On `direct` only: a start after a kill needs macOS for the mount. | The server has the whole old file or the whole new one. The save is not lost. |
| `killhalf` | `kill -9` the server and its helper in the middle of a save in place over a file of 50 MB that the server has, and start it again. 20 files, `-rounds`. In turn: no COMMIT was sent, one after each 4 MiB, and the kill comes at once after one that ends in the middle of a block. On `direct` only. | A while after the last start each file is the whole old one, on the server and through this Mac, and the app lists every cut save. |
| `inside` | Programs that change a part of a file of the server: 200 lines with `echo >>`, 200 changes in the middle (each read back at once through another open file), shorter and longer, 60 MB written over a part of a film, and an export that pauses for 60 s and then writes its header. On a far link 20 and 6 MB. | No error, and the server has exactly the bytes that the program wrote. The numbers are the times, and the WRITEs that got "try later". |
| `insidekill` | A database (SQLite, 500 transactions) while the helper is killed five times. Then lines are added to a log for two minutes with a kill every 5 s. On `fuse` without the kills. | No error. The database is whole and has every transaction. No line is lost or there twice. |
| `newdatabase` | Programs make 10 databases (SQLite) with each of the two kinds of journal, and keep them open. They write in 5 groups of ten transactions, with a pause (`-pause 20s`) in which the files are uploaded. `-files`, `-rounds`: other counts. `-again`: the server is killed in the middle, and the mount stays (on `direct` only: a start after a kill needs macOS for the mount). | No transaction is refused. Each file has its first number by its name, by the open file and in the list. After each pause the server's file is whole and has every row. |
| `oldnumber` | A program has a file open that it made. The file is uploaded and renamed, another file is made at its first name, and a teammate replaces or deletes the renamed one. The program reads for a minute. Four rounds: opened when it was made, or after the rename. | The open file gives its own bytes, the file that took its name, or an error. It never gives the other file at the first name. |
| `openproject` | An editor opens a project: 500 small files (`-files`) at the same moment, all in the cache. Right after a start of the app, after a teammate and after this machine has saved the project (the folder has a new date, so each path must be proven again), 31 s later, one file after the other, and 200 files beside four clips that play. | No READ is told "try later", the bytes are right, and no READ of a clip waits more than 0.2 s. The numbers are the times. |
| `opencold` | 300 small files (`-files`) at the same moment that this machine has never read. | No file ends in an error. |
| `farfolder` | An editor far from the server opens a folder: 500 files (`-files`) of 4 to 150 KB that this machine has never read, all at the same moment. Five parts: 20 such files one after the other (what one file costs); a film of `-film` Mbit/s (20), a list and a small save with nothing beside them; the 500 files; 500 more and, 1 s later, 200 files that are on this machine's disk; 500 more beside the film, a list each second and a save every 2 s. Use `far-100` (100 Mbit/s, 200 ms) or `thin-far` (10 Mbit/s, with `-film 0`), and `-link-later`. | The right bytes, and no READ is told "try later" on `far-100`. The numbers are the times, the READs that were told to come again, how long the film stood still, and the state of the line for the far server (`LINE` in the log). |
| `farmove` | A laptop leaves the office while the app runs: 500 small files on the near link, then the link becomes slow (`-link-later`, required), and `-pause` later (6.5 s) 200 files that are on this machine's disk, 500 that it never read, 500 more, and twice 500 more, each `-pause` after the ones before. Use `far-100`. | The right bytes. The numbers are the times of each part; the second folder must be about as fast as in `farfolder`. |
| `besidefetch` | The app fetches a pinned folder of `-mb` MB in the background, and a person asks for something else. `-then files` (the default): 500 files (`-files`) that this machine has never read, with nothing beside them, then the same beside the fetch; `-rounds` of each. With `-moved` the fetch begins on the near link, and the link changes while it runs (`-again`: no fetch, to compare). `-then fetch`: the fetch with nothing beside it. `-then film`: beside a film of `-film` Mbit/s (`-again`: the film without a fetch). `-then busy`: beside a program that reads one small file after the other all the time. Use `far-100` or `thin-far`, and `-link-later`. The app itself runs, not `jm5`, which has no pins. | The right bytes. The fetch ends, and then the pinned files read right and nothing of them comes from the server. The numbers are the times. |
| `killread` | 16 programs read twelve files of 48 MB that this machine does not have, over a far link, and the helper is killed four times in 50 s. Use `far-100` and `-link-later`. | No read ends in an error, and the bytes are right. (`kill` reads mostly blocks that are on this machine.) |
| `closes` | The server asks the kernel of its own machine which program has which file open for writing (`JM_VOLUME_PATH=/vol`, set by the case; on a Mac the app asks libproc). A program writes 24 of 40 MB, flushes, is silent for `-pause` (25 s; `-long`: 5 minutes) with the file open, writes the rest and closes. Then 100 MB with `dd conv=fsync` and with `cp`, a file of 10 KB, and `-rounds` programs at once (20), each with a random order of writes, flushes, pauses, looks of other programs, a new name, a delete and a kill. A teammate lists the folder every 100 ms. `-env JM_VOLUME_PATH=` runs it with a server that cannot ask. `-files N` does only this: N files of 10 KB are copied one after the other while a program has a file of 4 MiB open, for a comparison of two builds in pairs (`small_files_copy_s`). | No look sees a file whose program still has it open. On `lan` the file is on the server within 10 s of its close. The numbers are the seconds from a close to the file on the server, and what the looks at open files cost (`look_time_percent_of_one_processor`). A plain `cp` on Linux sends its first byte after the close, so no program is ever seen with it, and it ends by silence as before. |
| `restart` | Save 30 times, quit at once, start again. | All 30 are there. No error, no call longer than 90 s. |
| `crash` | `kill -9` the server itself (`jm5`) every 30 s, and start it again 2 s later, during a copy of 40 files, 40 project saves in four ways of real programs, and a render that writes one file the whole time. The kernel's mount stays. `-long`: 10 minutes, 200 files up to 1 GiB, 100 saves. `-again`: the same work without a kill, to compare. | 0 application errors, every file with the right bytes in its folder and on the server, no conflict copy, nothing set aside, the volume back within 10 s each time. |
| `crashdone` | Four copies of 100 MiB, a new folder and a rename end. Two seconds later the server is killed. `-again`: the mount goes too, as after a start of the machine. | All four are in their folders with the right bytes, and on the server. Nothing is set aside. |
| `speed` | Five rounds: 300 small files, 50 saves, one file of 1 GiB. | It measures; compare two builds with `ED_BIN`. |
| `insidespeed` | A program changes `-mb` MiB (60) inside a file of the server, in WRITEs of `-part` KB (1024; macOS uses 128 to 512). `-way mac` sends the calls itself as macOS does: in the order of the file, on one connection, each one once, at most `-at-once` (128) without an answer. `-way dd` is the same change through the kernel's mount with that `wsize`. `-way small -rounds N` is one small write alone, N times. First make the files on a fast link: `-way prepare -files N`; a run changes file number `-run`. `-bin NAME` runs the `jm5` and `juicefs` in `/lab/bin/NAME`, for example a build of before a change. Links: `lan`, `mid` (50 Mbit/s, 40 ms) and `thin-far`. | The server has exactly the bytes. The numbers are what counts: `mbit_per_s`, the longest wait of one write of the program, and what the change cost on the link: `trips_to_the_database`, `trips_to_the_blocks`, `sent_on_the_link_percent` (counted from the packets of the client). |
| `insidedate` | The date of a file of the server while a program changes bytes inside it. The case sends the calls itself and keeps the date and the bytes as macOS does: a date that it does not expect makes macOS write out all that it holds and forget what it has read. `-way stream`: `-mb` MiB in WRITEs of `-part` KB inside a file of `insidespeed`, a look each 0.25 s and a COMMIT each 3 s (`-pauses 0`: none). `-way dates`: `-rounds` saves of a few WRITEs with COMMITs in between; `-run` is the seed. `-way database`: `-rounds` transactions, each with its COMMIT. `-way teammate`: `-rounds` files with random WRITEs, COMMITs, looks and READs here and changes by the teammate, some of which keep the date. `-bin NAME` as above. | The date at the close is the one that the file has 10 s later, and that the teammate sees, to the nanosecond. After a change of the teammate the Mac keeps no old byte. The numbers: `look_longest_s`, `looks_with_another_date` and `mac_forgot_its_pages`. |

`crash`, `crashdone`, `speed`, `insidespeed` and `insidedate` are not part of `run.sh all`.

The kernel's client of Linux sends every WRITE of a flush at once, some hundred of
them. The server lets 256 WRITEs of one file wait (twice what macOS sends) and tells
the others to come later, which Linux does after 5 s. So `insidespeed -way dd` has
those 5 s in it; `answers_try_later` counts them. macOS never has more than 128 on
the way.

A case with `-link-later` (`openproject`, `opencold`, `farfolder`, `besidefetch`, `killread`, and `farmove`, which keeps the app running) makes its files on
the near link: a teammate needs minutes for 500 files on a far one. `run.sh case`
sets the link to `lan`, waits until the case says that it is ready, and then sets
the profile that you named.

A program that asks for 500 files at once has 500 threads that wait in the kernel.
Linux counts them in the load average: `uptime` shows 100 and more during such a
case, although the processors are idle.

`run.sh power [ROUNDS]` is the power cut. The server's state is on a disk
that logs every write (the kernel's `dm-log-writes`). Three writers copy,
save, rename, delete and set dates and modes, and note in a journal outside
that disk when each call began and returned. At a moment of chance the log
gets a mark. `powercut` then builds the disk as a cut at the mark leaves it:
with every write up to the last flush before the mark and none after it. The
server starts on that disk with another boot id, and `powercheck` looks for
every call that had returned before the mark. A round passes when nothing
that a program was told is missing or different, no file holds bytes that no
program wrote under its name, and the files reach the server. A file whose
program had not returned must not be on the server with only a part of its
bytes. Two things are allowed and counted: a date that was younger than 2 s
(`dates_younger_than_2s_lost`), and a finished file that nothing but a COMMIT
of whole blocks speaks for, set aside and named to the person
(`told_and_set_aside_in_doubt`). It needs
`sudo` without a password for `losetup`, `dmsetup`, `mkfs.ext4` and `mount`,
and up to 10 GB of disk for a round, in `ED_POWER_DIR`. The disk is ext4; a
Mac has APFS.

A cut at a moment of chance comes after some other flush nearly always. So
`run.sh power last [CALL...]` has one writer and cuts at once after its last
call: `file`, `save`, `mkdir`, `rename`, `remove`, `date` or `mode` (without
a name, one round for each). That call is the one that must be there.

`run.sh power alone [ROUNDS]` has one writer that copies 8 GiB and asks for a
COMMIT after each 64 MiB, as macOS does by itself in a large copy. No other
call flushes the disk. The cut comes in the middle, soon after a COMMIT. Half
the file must not be on the server.

`run.sh power half [ROUNDS]` is `killhalf` with a power cut: the cut comes in the
middle of a save in place over a file of 50 MB that the server has. After the
start the server must have the whole old file. `half` rounds send their NFS calls
themselves (`edlab/savehalf.go`): a program with unsent bytes for a dead server
cannot end, and the kernel's client can then stop the whole machine.

90 s is how long the server lets a read wait for a lost backend
(`pin.OfflineReadStallWindow`).

An application error is any failed system call: `open`, `read`, `write`,
`fsync`, `rename`, `close` or a listing. "Try again" answers of the server are
not errors, because the kernel repeats them, as macOS does. In `freeze` and
`linkdown` errors are counted in the result (`errors`), but they do not fail
the case.

On the fuse arm, "the helper" is the `juicefs mount` process. After a kill, the
app mounts again through its unmount helper, which exists only on macOS. So the
fuse arm of `kill` always fails here, at the first kill. That result says
nothing about the product.

Most cases take one to two minutes. `pins` takes up to four: the app makes its
cache larger for a pinned set on a pass that runs once a minute. A case that
fails can take longer, because it waits 60 s for uploads and 90 s for a call.

`pinchange`, `folders`, `reopen`, `offlinesave`, `offlinemove`, `offlinefolders`, `offlinerandom`, `onlinecost`, `cutduringsave`, `writeaftercut`, `cutduringchanges`, `begunupload`, `manysaves`, `longcopy`, `inside`, `insidekill`, `newdatabase`, `oldnumber`, `openproject`, `opencold` and `closes` are not part of `all` and `selfcheck`; run them with `case`.
`pinchange` asks for one
change at a time: `./run.sh case pinchange lan fuse -change add`. With `folder`
it passes when no file is ready under the old name. On `abroad` its files are 1 MiB
instead of 8 MiB, and `storm` has 16 writers for a minute instead of one for 10 s: one
stream carries about 5 Mbit/s there. The teammate is on the same far link, so
`storm` makes only about one file a second (`storm_files_per_round`).

Flags after the arm change a case, for example
`./run.sh case replace lan direct -settle 15s`:

| Flag | Meaning |
|---|---|
| `-seconds N` | The length of `kill`, `busy`, `freeze`, `linkdown`, or of the pause in `rewrite`. |
| `-files N` | `kill`, `busy`: the saves go to N files in turn. `folders`: pin N more files; they must stay ready. |
| `-again` | `busy`: at the end, stop the server and start it on the same state. `crash`: no kill. `crashdone`: take the mount away too. |
| `-then LEVEL` | `restart`: start again at this level. With `-then fuse` on the direct arm, the saves that wait must survive the change of level. |
| `-settle D` | `replace`: wait before the first read, to see if the new bytes come at all. `reopen`: the pause. |
| `-link-later` | `openproject`, `opencold`: make the files, then wait until the link was changed and `/var/ed-link-changed` is there. On a far link the files alone take minutes. |
| `-spool-gb N` | `spool`: the write buffer. With `3` the file fits, and the case must pass. |
| `-hang-limit D` | The longest that one call may take. |
| `-change WHAT` | `pinchange`: `replace` (the default), `add`, `rename` or `delete` one file, `storm` (small new files for 10 s), `folder` (rename the pinned folder), `none`, or `fresh` (no change, but the folder was filled a moment ago). |
| `-rounds N` | `pinchange`: how many folders. `reopen`: how many pauses. `killsave`: how many kills. |
| `-trace` | `renamekinds`: one rename at a time, printed, with a pause of `-settle` after each. |
| `-env NAME=VALUE` | One more variable for the server. |
| `-break` | Plant the fault of `selfcheck`. |

To work by hand, `docker exec <project>-direct /lab/bin/edlab hold -arm direct`
starts the server, mounts it at `/vol` and waits for 60 s.

On `abroad` (200 ms, 1 % loss, 30 Mbit/s) `kill` copies one file of 16 MiB and
`busy` saves 48 times, because the uplink carries no more in a minute. `flags`,
`pins` and `spool` do not run there: the link class is set and not measured,
and 1.5 GiB would take an hour.

## Read a result

Each case prints one JSON line to `results/<time>/results.jsonl` (`ED_OUT`
chooses another folder): the checks with their details, numbers such as
`longest_call_s`, and the first errors with their time. The logs of the server,
the helper and the mount are beside it.

"Holds other bytes" does not always mean that a save is lost. When the server
is not sure that the file is still the one the application opened, it uploads
the save under another name (`conflict_copies` counts these). The file itself
then keeps its old bytes. In this lab nobody else edits these files, so each
one is a wrong decision.

`run.sh selfcheck` proves that a case can fail. On the fuse arm it plants one
fault in each case: one changed byte on the server, a lost file, a forgotten
handle, another link class, one pinned file of 30, a slow rename. The check that
looks for that fault must report it. A case that fails for another reason does
not count. It takes about 20 minutes.

## What it does not show

The lab has no Mac. These need one:

- The macOS NFS client. Its page cache, its waits between retries (4, 8, 16,
  30 s; Linux waits 5 s), its caches for names and attributes, `mmap`, and what
  Finder, Premiere or Resolve do with an error.
- Finder itself. `copy` here writes 1 MiB at a time and then sets the date. It
  writes no extended attributes and no `._` files.
- macFUSE. The fuse arm uses Linux FUSE, whose kernel caches and limits
  differ. The app cannot recover from a killed mount here (see `kill`).
- A crash of the app at level `fuse`: the next start clears the lost mount
  through the same macOS helper. `pins` and `restart` quit the app normally.
- The shipped app. `jm5` and `jmapp` run the engine in their own process. The
  installed app runs it in a background service.
- Sleep and wake, a change of network, and the app's own classification of the
  link. The lab sets the class: `fast` on lan, `slow` on abroad.
- Speed on a real network. The lab's servers and clients share one machine.
