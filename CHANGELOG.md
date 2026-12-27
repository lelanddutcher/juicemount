# JuiceMount Changelog

## Unreleased

### App

- **Export Diagnostics keeps the logs.** A log larger than the limit was left
  out as a whole. Now its newest part is in the zip (5 MB of `juicemount.log`,
  1 MB of each older one). An entry that may hold a password, a key or a token
  is left out alone, and the first line of the file says what is missing. The
  list of plug-ins holds only those of JuiceMount, `mount.txt` holds every NFS
  and FUSE volume, `nfsstat.txt` is no longer empty, and the export ends within
  60 s. It no longer asks macOS about the file providers, so it should no
  longer bring up the question about iCloud Drive.
- A folder of hundreds of small files that this Mac does not have yet opens several
  times faster over a far link (for example from abroad). Each such file costs two
  trips to the server, one after the other. Only four files were on their way at once,
  whatever the link could carry, so 500 small files took 45 seconds and more on a link
  that carries them in four. The files that waited were told "come again later", and
  macOS then sleeps 4, 8 and 16 seconds. Files that ARE on the Mac waited behind them:
  up to half a minute for a file on the local disk. Now the number of files on their
  way follows the link: the app makes it larger while a file still takes only a few
  times as long as one file alone, and smaller when files get much slower. A read
  that waits for the server no longer keeps one of the 128 places for reads, not
  during the first trip either (the question for the true size of the file), so
  files on the Mac are answered at once. A read that must be told "come again"
  (after 9 seconds without an answer) keeps its turn, and finds its bytes when it
  comes again. Without macFUSE up to 64 small files are on their way at once. With
  macFUSE the limit that protects it stays at 8, so there the folder itself gains
  little; files on the Mac and a film that plays beside it no longer wait.
- Without macFUSE, a small file that was read over a full link could end in
  "input/output error": the app asked its helper for the size of the file, and an
  answer that took longer than two seconds counted as an error. Now the program is
  told to come again.

- A save that you make without a link, over a file that this Mac had read before,
  now goes to the server when the link is back. Versions 0.5.0 to 0.5.2 kept it on
  this Mac without an end, and the next save over the same file failed. Saves that
  wait from one of these versions go up after the update. If a teammate changed the
  file while this Mac had no link, both versions are kept, also when their version has
  the same length and date as the old file, and when the app was started again before
  the save. For the last of these the app now writes down when it last heard from the
  server. After a crash that note can be some minutes old, and then a second file can
  appear where nobody else changed anything. What counts is the last answer of the
  server, not when the app noticed that the link was gone, so this also holds for a Mac
  that slept. One case is left: a file that this Mac had not read, which a teammate
  changed in the very moment in which the link went, with the same length and date. The
  save then replaces that version. The comparison goes by the clocks of the two Macs, so
  they must be right.
- After a day on which nobody changed anything, the next start of the app did not read
  the list of files again, and what teammates had changed while the app was not running
  could stay unseen for up to a day. Now each start reads the list, beside your work. On a
  slow link it may wait with that until somebody changes something.
- A program that opens a project gets hundreds of cached files at once. Before the
  first read of a cached file the app asks the server whether the path still leads to
  it. Four such questions ran at the same moment, the others were refused, and each
  refused read came back after 4 to 5 seconds. After somebody saved into the project
  folder, 500 small files took more than two minutes, and without macFUSE some of
  them ended in "input/output error". Now many files ask in one round trip, and a
  read waits for its turn. The same holds for the lists of blocks of these files,
  for more than 128 reads at the same moment, and for files that are not in the
  cache yet.
- A program that opens or saves a file right after the start no longer gets "input/output
  error" when an earlier save of that file is in the menu's list. The app first asks the
  server which version the name shows. That takes a moment, or some seconds when the first
  question fails, and programs wait for it now.
- A file that is larger than the free space of the Mac can be saved, exported and
  copied. It ended with "no space left" after hours. Now the first part of a large
  file goes up to the server while the program still writes, into a hidden file, and
  its space on the Mac is free again. The file gets its name when all of it is there:
  until then every Mac shows the old version, or none. The program can go back and
  change what it wrote before, as `ffmpeg -movflags +faststart` does. After a crash
  of the app the program goes on; after a power cut the part that came is in the list
  of failed saves, and "Save to this Mac" puts it together. A file that fits is saved
  as before.
- "Cancel Quit" works again when you quit from JuiceMount's menu while a program has a
  file open. The button did not react, and the countdown went on until the volume was
  ejected by force.
- A program that pauses in the middle of a large new file no longer shows teammates
  half of it. NFS has no "close": a flush and five seconds of silence counted as the
  end of a save, so the half file got its name on the server, and teammates watched it
  grow for a minute. Now a file of more than 16 MiB that shows no sign of its end goes
  up after the same silence as before, but into a hidden file, and gets its name after
  45 s of silence. A program that goes on in that time loses nothing: only what it
  changes goes up again. Signs of an end are a date that the program sets (Finder,
  `cp -p`, rsync), a new name, and an ordinary unmount; a file with one of them gets
  its name as fast as before. A large file from a program that gives no sign, such as a
  plain `cp`, is seen by teammates up to 40 s later than before on a fast link. The Mac
  itself shows the file all the time and reads it from its own disk. Smaller files are
  saved as before. When the Mac loses power in such a wait, the file is in the
  list of failed saves, also when the program had written all of it: the app cannot know
  that. "Save to this Mac" gives it back. Check it, and copy it to the volume again.
- "Cancel Quit" works again when you quit from JuiceMount's menu while a program has a
  file open. The button did not react, and the countdown went on until the volume was
  ejected by force.
- `ls` and Finder answer at once beside a program that writes a large file. macOS took
  each new date of that file for a change by another computer: it wrote out all that it
  held of the file before it answered, up to 18 s on a slow link. JuiceMount now tells it
  which changes are its own. macOS also keeps more of what it wrote in memory, so a file
  that was just saved opens faster.
- A program that only looks at a file no longer puts half of it on the server. When a
  program paused in the middle of a new file, and Finder, `ls` or Quit looked at that
  file, it showed a date that macOS did not know yet. macOS then wrote out what it held,
  as it does when a file is closed. Five seconds later teammates saw a half film. The
  date now stands still until the program goes on or closes the file.
- A copy that waits for space on the Mac no longer blocks everything else. Small saves
  keep a part of the space, and a request waits for 8 s at most before the Mac is told
  to try again. A Mac sends only 128 writes of a volume at once, and a large file that
  waits had them all: no other program could save. Now four of them get an answer in
  each second, as long as a last part of the space lasts. When not one byte reaches the
  server for 12 minutes, or for 3 when that part is used up, the program gets "no space
  left", and the app says that the server was the reason, how much of the file is safe
  and what to do. Before, offline copies waited without an end.
- Without macFUSE, a read over a slow link could end in "input/output error" about a
  second after it began. The helper process saw the end of the time for the call a
  moment before the app did, and the app took that for an error of the file. Now the
  Mac asks again, as after every other answer that comes too late.
- A program that changes many bytes inside a file of the server uses the link: a
  database, `rsync --inplace`, `dd conv=notrunc`. macOS cuts such a change into
  requests of 128 KB to 1 MB and sends up to 128 of them at once. Each one was a
  whole operation with seven round trips to the server, one after the other, and
  the server got one small piece for each. On a link with 10 Mbit/s and 200 ms the
  program had 0.6 of the 10 Mbit/s, and 60 MB took 25 s on a fast link. Now the
  requests that wait for the same file go to the server together, as one
  operation, and each one gets its own answer when the server has its bytes.
  60 MB in requests of 128 KB take 0.7 s on a fast link (1.1 s with the mount).
  Nobody is answered before the server has the bytes. When an operation fails,
  each request is done again by itself, so each one hears the answer to its own
  bytes. Bytes that overlap are written in the order in which the requests came.
  One small change alone costs what it did.
  - With the helper (engine `direct`), and for a file that keeps its length, the
    next bytes go to the server while it commits the ones before: one operation
    has rounds, and each round is answered when the server has it. The slow link
    then carries 7 to 8 of its 10 Mbit/s. This needs a new call between the app
    and its helper (JuiceFS patch 0055, `-jm39`): "send what is written so far,
    and do not hold the later writes".
  - With the mount, and for a file that grows, one operation is one round. The
    slow link carries about 5 of its 10 Mbit/s there. With the mount, one
    operation also asked the server six times for the free space of the volume
    (twelve round trips); it asks once for each mount now.

- A program that empties a file and writes it again (`cat > x`, `cp` over a file,
  many editors and exporters) no longer waits for the server. Such a save changed
  the server's file directly: on a slow link it took minutes or failed, and it
  left an empty or half file for everybody else. With the engine without a mount
  it failed always. Now the save goes to the local copy and is uploaded like a new
  file. The server and other Macs go from the whole old file to the whole new one.
  If a teammate changed the file meanwhile, that change stays and the save becomes a
  conflict copy beside it. The file keeps its mode, group, Finder tags and other
  attributes. The server is changed directly, as before, for a file with several hard links, a file of
  another user, and for logs, lock files and database journals (`.log`, `.lock`,
  `.pid`, `-journal`, `-wal` and the like). If this Mac's disk gets full during the
  save, the program gets "no space left" and the server keeps the old file.
- A volume that goes away by force in the middle of a save (Force Eject, `umount -f`,
  or macOS gives it up) leaves the whole old file on the server. The part that came is
  in the menu's list. Before, that part replaced the file some seconds later. This
  needs room on this Mac for a copy of the file, and a program that writes the file
  again from its beginning.
- The same goes for a new file of more than 16 MB. Before, half of an export stood on
  the server under its final name, and nothing showed that it was half. Now it is in the
  menu's list, unless something shows that its program was done: it set the date, gave
  the file another name, or ended in the middle of a block. A smaller file is in the
  list when its program still had it open and more bytes had come.
- Ejecting the volume while a program saves no longer shows others half a new file. Before
  macOS refuses an eject because a file is open, it sends the app all that it holds, and
  that looked like the end of the save. The app now waits until the eject is over: from
  Finder, from the app's menu, and at a Stop. After a refused eject such a file can reach
  the server up to half a minute later than usual. An eject that the app began before it crashed is
  taken back; the volume no longer goes some time later.
- A program that saves over a file and pauses in the middle shows others no cut file
  while the new one is still much shorter than the old one (by more than a tenth and
  by more than 1 MB). The app then waits 30 seconds, not five, before it takes the
  save for finished. An export that really is that much shorter shows after 30
  seconds, or after five when the program sets its date at the end, as the Finder does.
  A file that was emptied and is written again and again, such as a log under a running
  job, shows after at most five minutes. If the app is killed in these 30 seconds, a
  finished save of that kind is in the menu's list, and the server keeps the old file.
- A program that keeps a file open can go on with it after the upload, also when
  another program on this Mac saved over that file, as in `: > output.txt` under a
  running job. The file got a new number after the upload, and Linux clients
  answered "Stale file handle" from then on.
- A program can make a database, a catalog or a library on the volume and keep it
  open. The new file got another number after its first upload, and SQLite then
  refused each further change ("attempt to write a readonly database"). A file now
  keeps its first number for as long as the volume is mounted: by its name, for a
  program that has it open and in the list of the folder.
- A program that has a file open never reads another file through it. Before: a render
  `out.mov` was renamed to `out_old.mov`, a new `out.mov` was written, and a teammate
  replaced or deleted `out_old.mov`. A player or a copy that still had the old one open
  then got the bytes of the new `out.mov`, with no error. Files on the server were never
  damaged this way.
- Copies to the volume are faster, most of all on a Mac with little memory, where macOS
  sends many small writes. For each write the app asked its own database four to six
  questions, and the database read their text anew each time. In a test on Linux with
  writes of 128 KB: about 190 MB/s before, 360 MB/s after.
- A program that changes a part of a file no longer stands still for four seconds or
  more now and then. The part had arrived on the server, but when the app was busy with
  the same file just then, macOS heard "try again later" and sent it once more.
- After such a save an open program could still read the old bytes of the file
  for some seconds. The app now closes the replaced file when the upload ends.
- When a Mac's disk is full and a program sends only some of the refused parts
  again, the file with the missing part no longer replaces the whole one on the
  server.
- When the app crashes, the Mac loses power or the volume is ejected by force in the
  middle of such a save, the server keeps the whole old file. The part that came is in
  the menu, and can be saved to this Mac. The same when this Mac had no room for all of
  the save, also if the program closed its file as if nothing had happened. A program
  that goes on writing after "no space left" gets that answer again, and no longer
  changes the old file.
- Two people who save the same file in the same moment keep both versions. In
  about one of ten such saves the version of the first one vanished without a
  word: both Macs looked, saw the old file, and the second save replaced the
  first. Now the server compares the file in the same step that replaces it.
- After such a conflict both Macs show the same files within seconds. The name
  has the version that arrived first, and the other one is beside it as
  "NAME (conflict MAC DATE)". Before, the Mac that came second went on showing
  its own version under the name and never the teammate's.
- If an app still has the document open and saves again, the new version goes to
  the conflict copy, and the teammate's version stays. When somebody on this Mac
  has opened the teammate's version, the next save replaces it, as usual. A
  Finder preview that reads a whole small file counts as opened.
- After a conflict the file can be saved, renamed and deleted again on that Mac.
  Until now all of that ended with "input/output error", also after a restart.
  `cp` over the file goes beside the teammate's version too. Only a program that
  changes a part of the file (a line added) gets "read-only file system", until
  somebody on this Mac has opened that version: it would be gone, and no copy of
  it exists.
- Some apps save by moving the old file away, putting the new one in its place and
  deleting the old one. When a teammate had saved a moment before, that deleted
  the teammate's version. Now it stays as "NAME (conflict teammate DATE)".
- A save that became a conflict copy is no longer in the list of failed uploads.
  `/spool` lists these files as `file_conflicts`. Conflicts from earlier versions
  leave the failed list at the next start, and their names show the server's file.
- Every Mac of a team can change everything on the volume, whatever user number
  its account has. macOS gives the first account of a Mac the number 501 and the
  second one 502, and folders that the server made belong to user 0. A save into
  a folder, or over a file, of another number was taken by the Mac and never got
  to the server, and nobody was told. New files, saves, renames, deletes, new
  folders, dates, rights and Finder tags now all arrive, also in folders with
  private rights. A changed file keeps its owner; a new one belongs to the user
  who made it. Bundled JuiceFS patch 0049, `-jm35`.
- A read-only file is read-only on every Mac. Each Mac knew only the rights that
  it had set itself and took all other files for writable, so an app could open
  a teammate's read-only file and save. The rights now come from the server, and
  the app that opens such a file for writing, or adds to a read-only folder, gets
  the error at once. "Get Info" can still make it writable. A program that saves
  by replacing the file can still do so, as on any disk. macOS may use an older
  answer for up to a minute; a save made in that time becomes a copy beside the
  read-only file.
- Update all Macs of a team at the same time. A Mac with an older version still
  cannot change files and folders of another user number, and an updated Mac now
  puts such files into its folders: a save by replacing gives the file the number
  of the Mac that saved. The older Mac then gets "Permission denied" for its own
  former file, or its new file in such a folder waits on that Mac for a day.
  After the update it can change everything again, and what waited is sent.
- A copy of a read-only folder (from a disc image, or with `cp -R`) arrives whole.
  The folder was closed on the server at the end of the copy, before its files
  were uploaded, and the server refused all of them. Teammates now see the
  folder open until its last file is there; on the Mac that copies it is
  read-only at once.
- A new symbolic link no longer opens what it points to. The rights of the link
  went to its target, so a read-only or private file, also one on the Mac's own
  disk, became writable for everybody.
- A save that the server refuses because of the rights goes to the list of failed
  saves within a minute, with the reason. It waited for a day before.
- Saving works while the Mac is offline. Most apps write `X.tmp` and rename it
  to `X`. Offline, that save blocked the app until the link was back, or ended
  with an I/O error or "Operation not permitted", because the app asked the
  server to delete or rename files that were only on this Mac. Now such a save
  ends at once, also with Finder tags, over a file that another app has open,
  and several times in a row. When the link is back the server gets the last
  save. If a teammate changed the file meanwhile, that change stays and the save
  becomes a conflict copy beside it.
  A program that still has the replaced file open and writes to it gets an
  error at once; before, it hung until the server was back.
- When the link dies during an upload and the user saves again or renames the
  file before it is back, the server ends with the last save under its last
  name. Before, the server could keep an old or half-sent file, and the user's
  own save became a conflict copy. If a teammate wrote into that file meanwhile,
  the teammate's version stays, also when it is empty or begins like the user's
  save. An upload that a newer save replaced now stops, so the newer one does not
  wait for all of it.
- Renaming a file within seconds after an app saved it no longer leaves the old
  version under the old name on the server.
- Two quick saves no longer replace a change that a teammate made between them.
  The second save now becomes a conflict copy, as a single save already did.
- A program that saves in the moment the link dies no longer stands still. Its save
  waited for the server for one to four minutes, long after JuiceMount knew that the
  Mac was offline. Now the call ends about 2 s after that, and the save goes on as an
  offline save: the slowest program waits about 9 s in all. If the server had done
  the change after all, the two are brought together when the link is back, without a
  second file or a conflict copy. A read of a file that is not on this Mac ends as
  fast. Calls end only when for about 5 s no answer of the server came within 1.7 s.
  A write inside a file of the server (a database, a tag editor) gets an I/O error
  then instead of waiting for the link, and the file can be written again when the
  link is back. A pinned file on a slow disk is read as before. Bundled JuiceFS
  patch 0051, `-jm38`.
- When the link comes back just after a rename or delete lost its answer, the app
  asks the server which file has the name now, and does not send the change again
  blindly. A file that a teammate saved under that name in the meantime stays.
- An upload on a slow or dying link no longer leaves an empty hidden file
  (`._.juicemount-streaming-drain-…`) in the folder on the server.
- TextEdit, Preview, Blender and other programs can save offline over a file that
  is on the server. They move the old file away before they give its name to the
  new one, and every such save failed with "Device not configured", the first one
  after two minutes. Now a file of the server can get another name without the
  server, also with `mv` and in another folder. The Mac shows the new names at
  once, and after a restart. When the link is back the server follows before
  anything is uploaded: an old file that was moved away and deleted is replaced in
  one step, a backup gets its name. If a teammate changed, renamed or deleted the
  file meanwhile, that stays, and your own version is beside it. An earlier version
  of the app does not know about names that still wait: it shows the server's names
  again, and a save that waits becomes a conflict copy.
  A teammate's file is never deleted or renamed by mistake, also when it arrives in
  the moment in which the server follows: each file first gets a hidden name for a
  moment, and the app looks at what it has there. When a file was replaced by a moved
  one, it goes only after that one has its name. A change that the server refuses for
  a minute, or cannot do for ten, is given up, and every file has its name again.
- Folders that you make while the Mac is offline reach the server. They stayed on the
  Mac without a word, and only the ones that got a file came later. Now an empty tree
  is there within a minute after the link is back, also when the app stopped or
  crashed meanwhile, and a folder that you removed or renamed before that never shows
  up under its old name. If a teammate made a folder with the same name, there is one
  folder with the files of both. If a teammate made a file with that name, the file
  stays, and your folder is beside it with "conflict" in its name. A folder that was
  just on its way when the link went cannot be renamed or removed until the link is
  back, as any folder that is on the server.
- Rights and dates that you set while the Mac is offline reach the server too, for
  files and folders. Before, they were on the Mac only and went away later. If a
  teammate changed the same file after you did, the teammate's change stays. The
  server has one time for all changes of a file, and it comes from the clock of the
  Mac that made the change. A folder gets its date after the files that go into it.
- A program that sets the rights of a file is no longer stuck until the link is back.
  It happened when the link went at the very end of an upload of that file. Now it
  gets the answer "not available offline" at once.
- A volume that is stopped and started again at once no longer fails now and then with
  "metadata store already open". A helper program that began at that moment kept the
  lock for some milliseconds.
- A save after a trip does not wait for thousands of new folders: they go to the server
  beside the uploads, and the folders that a save needs go first.
- Offline, a delete or a rename no longer takes six seconds when the disk of the Mac
  is slow for one.
- Offline, deleting a file that is on the server, and renaming or deleting a
  folder there, answers at once with "Device not configured" and changes nothing.
  It waited for a minute or more before. Deleting a file that an app still has
  open shows no error, and the file stays: macOS does not tell the server that it
  means a delete.
- Offline, `cp` over a file that is on the server no longer hangs. macOS first
  reads the Finder data of that file (`._X`), and the app waited for the server
  although it had the data in memory. A file that is not on this Mac now says
  "Device not configured" at once, where some reads said "try later" until the
  link was back.
- After a crash, a save that could not be proved complete has a way out.
  **Save to this Mac** in the menu moves every such file, with its name and
  folders, to `JuiceMount files kept from <volume>/<date time>/` in your home
  folder. It replaces nothing, and a crash in the middle loses nothing. Before,
  the only button that did something deleted these files. When JuiceMount stops
  in the middle of a copy to another disk, the next start removes the unfinished
  copy.
- The menu shows the true size of a failed upload. It said "Zero KB" for files
  of any size. **Delete failed…** lists every file with its size and says that it
  is the only copy, and offers to save the files first. It deletes only the list
  that you saw. It also says when the version on the server is damaged.
- **Retry failed** says what it did: how many uploads start again, and how many
  files cannot be uploaded.
- The question at Quit says which files are only on this Mac, and can save them.
- A folder no longer shows a file of 0 bytes for a save that was not finished at
  a crash. The name shows the version on the server, if there is one, and can be
  used again. The unfinished save is in the menu.
- A new save no longer disappears from its folder, and its upload no longer
  hangs, when a program renamed the older file away a moment before.
- A file on the server that an upload left half old and half new gives an I/O
  error on this Mac, under every name, and never opens as if it was whole. It
  opens again when an upload or another client writes or replaces it, or when you
  save or delete its kept copy in the menu.
- Half-uploaded hidden files (`._.juicemount-streaming-drain-…`) that a crash left
  on the server are removed at the next start, as soon as the server answers.
  Before, they stayed for ever.
- A rename far from the NAS no longer stands still. On a link with 200 ms, a
  rename in a folder eight levels deep took 5 s, and 7 s with the engine
  without macFUSE. The app and the kernel asked the server 16 to 23 questions,
  one after the other; after 2 s the app answered "try later", and the Mac
  came back seconds later. They now ask 3 questions. In the lab a rename on
  that link takes 0.7 s, with macFUSE and without it: a file, a file over
  another file, a file into another folder, a folder. At home nothing is
  slower. The server still decides every rename, the look before an upload
  writes over a file is as before, and a Mac that is offline behaves as
  before. Measured on Linux; the time through macFUSE on a real Mac is still
  to be measured. `JM_ASK_AHEAD=0` gives the old way through macFUSE.
  When a teammate changes a file during such a rename, this Mac shows the new
  size at once and does not go back to the old one. Bundled JuiceFS patch
  0046, `-jm32`.
- Still slow on such a link: a rename while the same Mac uploads several
  saves into the same folder. Changes in one folder go to the server one at a
  time, so the rename waits behind the upload steps and can take 7 s. In the
  lab this was 7 of 100 renames with macFUSE and 4 of 100 without it; before,
  47 and 100 of 100.
- After one question that failed on a bad link, JuiceFS asked the server twice
  for every file name until the next start. It now goes back to one question.
- JuiceFS no longer asks the server for every folder above a file before a
  rename, a new file or a delete when no folder on the volume has a quota.

- A large copy over a slow link no longer stops in the middle. macOS never says
  that a copy has ended, so the app takes a file for complete when nothing came
  for five seconds. A copy that paused for longer had to wait for the upload of
  its own first part: a minute for 20 MB at 10 Mbit/s, and many minutes for a
  large file. Other programs that write to the volume waited too. Now the copy
  goes on at once. The app stops that upload, keeps every byte, and sends the
  whole file later. The more often a copy pauses, the longer the app waits before
  it takes it for complete. Others never see a file whose upload was stopped.
- A copy to the volume runs at full speed on a Mac with little memory. macOS keeps
  the bytes of every write that the volume has not taken yet in memory for network
  connections, and has room for 32 to 85 MB of them on a Mac with less than 32 GB.
  The app let macOS keep up to 128 MB there. On a test Mac with 7 GB a copy of 500
  MB then ran at 5 MB/s or stopped, although nothing was slow. Now it runs at 200
  to 500 MB/s: on such a Mac macOS sends smaller writes.
- A program that writes a large file no longer stands still for 20 to 30 seconds. When
  that same room is used up, macOS puts the program to sleep and can forget to wake it.
  A test Mac with 8 GB stood still in 3 of 24 files. All writes together now leave enough
  of the room for others: macOS sends 64 KB at a time on a Mac with 8 GB, 256 KB with
  16 GB and 1 MB, as before, with 32 GB or more.
  A change inside a file on the server sends these one after the other and gets slower
  for now on such a Mac. A save of a whole file does not.
- The upload of a large file over a slow link no longer begins again from its first
  byte. JuiceFS ended an upload with an error when 16 MB took longer than five
  minutes, also while the bytes were still moving. Bundled JuiceFS patch 0053,
  `-jm38`.
- Uploads into a folder no longer stop for good at the first replaced file of
  an hour. In about one folder of 1,000, the first save over a file in an hour
  made JuiceFS wait for itself, when this Mac had deleted or replaced nothing
  else in that hour. From then on every change in that folder waited until the
  app started again. No save was lost: they stayed on the Mac and were sent
  after the restart. Every version so far has this fault. Bundled JuiceFS patch
  0050, `-jm36`.

- One save has one date. TextEdit and other Mac apps said "The file has been
  changed by another application" at every second save, although nobody else
  wrote. The app gave one save three dates: the time of the write, whole
  seconds when the upload ended, and some hundred nanoseconds less after the
  next look at the server. Now the date stays the same to the nanosecond while
  the save waits, after the upload, after a restart, after a rename and on
  other Macs. Files that an earlier version uploaded can move by a part of a
  second once.
- A date that an app sets is kept. `cp -p`, `ditto`, Finder copies and `touch`
  set the date of a file, and the app ignored that: every copy got the time of
  the copy.
- A date that an app sets reaches only the file that the app means. When a
  teammate has put another file at the name, that file keeps its date, and the
  app gets the same answer as for a write. The date of an offline save that
  replaces a file is set when the save is on the server; quitting the app before
  that loses the date. `1 January 1970, 00:00:00` is a date like any other.
- Setting the date of a folder, or of a file whose upload ends just then, no
  longer makes an app wait. JuiceMount takes the date and sets it when the
  folder or file is on the server. Folders keep a date that an app sets, until
  something in them changes.
- Finder tags that another Mac changes twice in one second show the second
  change.
- Adding to a file that was already uploaded no longer empties it. macOS can
  send "create this file" for a file that exists, when it does not know the
  name yet. The server then emptied the file and kept only the new bytes. Now
  it answers "exists", macOS looks the name up and opens the file with its
  contents.
- One failed operation no longer blocks its files and their folder until the
  app restarts. The server looks at the volume, repairs its own list and frees
  the names. It writes a warning with the operation, the names and the error.
  While it works, a file that exists is no longer reported as missing, and a
  folder no longer as "not a directory".
- Uploading a file no longer deletes its `._` file (Finder tags and other
  extended attributes) from the volume. macOS did that when the upload moved
  into place, because the temporary name had no `._` file of its own. This was
  also the usual cause of the blocked names. If macOS on another Mac deletes a
  `._` file while its upload ends, the server sends it again. A file that
  somebody deleted does not come back; its local copy is kept and listed.
- When the last step of an upload fails because the uploaded file could not be
  closed, the server reads the file back before it deletes the local copy.
- A save over a name no longer fails until the next restart when the server's
  memory and its database disagree about that name.
- A copy that pauses with a gap in the file is uploaded now. When an app wrote
  past the end of a new file and then paused for about 5 s, or left the gap
  for good, JuiceMount recorded a wrong checksum. The upload then took the
  good save for a damaged one ("sha mismatch (spool)"), moved it to the
  `quarantine` folder and answered every later write with an I/O error. The
  file never reached the server. Files that an earlier version set aside this
  way are complete in `quarantine`, up to the last write that was accepted.
- Every way to ask for a file's attributes reports the same owner and link
  count. For a file the Mac had not seen yet, one path reported the server's
  user. macOS refuses a "._" companion whose owner differs from its file's,
  so this may be related to #168.
- Reading a file a teammate has just replaced gives the new file. With the
  default settings such a read ended in "input/output error" until the Mac
  had heard of the change.
- A file that an application has open stays readable while a teammate renames or
  moves it, or a folder above it. For a moment such a file was "stale" or did
  not exist, also on the Mac that made the change.
- An application that writes into an open file goes on when a teammate renames
  the file or a folder above it. Such a write failed for a moment. It never goes
  into a new file that the teammate saved under the old name, which could happen.
- A file is no longer "not found" for the moment in which this Mac writes to it.
- After a teammate's rename of a folder, a save this Mac was still making in it
  could be read back as the former version once it was uploaded. It is not now.
  An upload that ends while the old folder name is cleaned up stays listed.
  The former version is listed in the renamed folder at once, also when the
  upload ends at that moment.
- A rename on this Mac no longer fails with "input/output error" because a
  teammate's change of the same file arrived at the same moment.
- A Mac that moves a folder in which one of its own saves still uploads no longer
  answers with "input/output error" for that folder afterwards.
- All names of a file with several hard links are listed. Of two names in
  different folders the Mac showed only the last one it had read.
- A file or folder renamed by a machine that sends no change messages (a
  Linux mount, a render farm) no longer comes back under its old name after
  a restart of the app.
  When it moves a folder to another one, the files in it stay listed.
- For about a second after a teammate's rename or delete the volume's mount
  can still show the old name. The app no longer takes the mount's word for
  it: it used to put the old name back, lose the new one, or give a new file
  the size and date of the deleted one.
- A Mac that saves all the time shows what teammates change. Its reads of a
  shared folder lost to its own saves, for 45 seconds and more in the lab.
- A folder that a teammate renames or moves keeps its contents on every other
  Mac. The Mac used to take over the folder's new name alone: the files below
  it stayed listed at the old path, so the renamed folder looked empty, or its
  files had 0 bytes, until the next full read of the volume. Now all rows
  below the folder move with it, in small steps, so a folder of 10,000 files
  does not hold up other changes. Files this Mac is still uploading into the
  old folder stay reachable there. A save that waits for its upload, or whose
  upload failed, keeps its own name, size and open file, and the version it
  replaces is listed under the new name. No empty folder stays under the old
  name.
- A Mac that lists a folder while a teammate's rename of it is still being
  applied waits for it. It used to get no files, or a part of them. A clip that
  is open in the folder plays on as soon as that clip has its new name. Saves
  elsewhere do not wait for the folder.
- "Rename the project aside, then save a new one": other Macs list both files.
  The new one could be missing until the next change in its folder.
- What one Mac writes can no longer end up in another Mac's file. Every Mac
  numbered its new files 1, 2, 3 until they were uploaded, and sent that number
  along when it renamed one. Another Mac with an open new file of the same
  number then wrote on into the renamed file, without an error, and its own
  file stayed empty. The numbers are random now, and a Mac does not take over
  a number that one of its own files has. This also keeps an unfinished upload
  of the last session in the Mac's listing: a file saved after a restart could
  push it out.
- Copying a file with extended attributes (for example a downloaded file) into a
  folder that had just been listed no longer fails with "Operation not
  permitted" or leaves an empty file. macOS refused to create the companion
  `._` file by itself; the volume is now mounted with `nordirplus`, which avoids
  that path (issue #168). Plain `ls` of a folder with thousands of files is
  slower than before; Finder and `ls -l` are about the same.
- Finder tags, download marks and other extended attributes are no longer lost
  when their `._` file uploads before the file they belong to. macOS deleted
  such a `._` file on JuiceMount's internal mount without a message. Attributes
  lost earlier do not come back; copy the file again if you need them.
- Preview, TextEdit and other Mac apps can save a file again whose `._` file is
  gone from the server ("The file doesn't exist"). The Mac kept listing such a
  `._` file for as long as its main file existed, also after a restart. macOS
  then found the name, could not read it, and gave up the save. Now the name goes
  with the next change in the folder, the next full read of the volume, or the
  first program that reads it. Tags that were lost do not come back; the next one
  you set stays. `JM_PRUNE_APPLEDOUBLE=0` turns this off.
- The first save after an update works in such a folder too. JuiceMount reads a
  folder again, beside the app, when macOS looks for a `._` file in it for the
  first time since the start. A full read of the volume does the same for every
  folder with such a name, some folders at a time. So the names also go over a
  tunnel, and without the internal mount.
- One damaged or half-finished save no longer stops the whole volume at the next
  start. JuiceMount keeps the file and lists it with the reason, and everything
  else starts. An upload that a crash interrupted goes on by itself. It
  never writes over a file that another client changed in the meantime; the save
  then arrives as a conflict copy.
- A failed write into a file on the server no longer seals that file until a
  restart, and the next start is no longer refused because of it.
- Looking at a save that waits for its upload no longer removes its name. The
  save was then held back instead of uploaded.
- A file that replaced a larger one no longer shows the old size. An application
  that then added a line wrote it far behind the end of the file, with zeros in
  between, also on the server.
- The size of a teammate's shorter version shows after about a second. Before,
  JuiceMount could show its own older, larger size for ten minutes, and a line
  added in that time damaged the file on the server.
- On a Mac, a line can be added to a file at once after a teammate made it shorter.
  When this Mac had saved the file a moment before, the volume's mount kept the
  old length for minutes. The line was refused, and the application got an error
  after 2.5 minutes. Bundled JuiceFS patch 0045, `-jm31`.
- The same after a teammate saved the file as a new one, as most programs do. The
  first line that this Mac then added gave an I/O error at once, because JuiceMount
  still held the old file open.
- Changing many bytes inside a file that is on the server no longer takes minutes.
  macOS sends many writes of a file at once. JuiceMount took one and told the
  others to come back later, and macOS then waited up to 30 s before each next
  try. On a Mac with a fast network, 58 MB were not done after 2 minutes; now they
  take 3 to 5 s. The writes wait in line and go one after another, and copies of
  other files go on. Finder and `ls -l` show the file during such a save instead
  of waiting for its end.
- A teammate no longer gets an I/O error at the end of a file, or its old contents
  under the new date, right after this Mac saved it. When a program renamed a save
  that was not uploaded yet, JuiceMount told the other Macs its new size at once,
  while the server still had the former version. The other Macs now ask the server
  what is there.
- A write through a file that is still open no longer lands in another file that
  took its name. The application gets "stale file handle" and nothing is written.
- When macOS sends a rename again because the answer was late, the save is no
  longer deleted or hidden, and its temporary name does not stay in the list.
- A second save into a file whose upload was just ending no longer gets lost. If
  the application used the file at that moment, the upload started again later,
  and when both versions had the same length it took the first one for finished
  and dropped the second. With another length the second save could arrive as
  a conflict copy.
- Saves of one Mac no longer get stuck, turn into conflict copies, end empty or
  leave deleted names behind when the news of its own earlier change comes back
  late. A write that could not be taken at that moment is sent again by macOS
  instead of failing.
- A teammate's change of a file is never taken for this Mac's own upload. When
  an upload could not end because an application used the file, and a teammate
  changed the file at that moment and kept its length and date, the next upload
  replaced the change.
- A file saved again after the app stopped at the end of its upload gets its
  name. The save became a conflict copy, and the name kept the older version.
- A large file whose upload could not end is not read back from the server. A
  rename at that moment no longer leaves the old name on the server.
- A change of a file's permissions is done on the server too when the app says
  so. When the volume was busy, the change could stay on this Mac alone.
- The older version of a file is its own file in every case. When you saved over
  a file, for example without a connection, and a teammate renamed the older
  version, that one could show your new content, and a change of it went into
  your new file.
- An application that still writes to a file which this Mac has replaced or
  deleted gets an error at once, also without a connection. It could wait for a
  minute, or without an end when the server did not answer.
- Quit no longer waits for a server that is away. With macFUSE, "Quit" and "Quit
  Anyway" were refused for about 30 seconds, and only a third try ended the
  app, because JuiceFS tried to say goodbye to a server that was not there. It
  now gets 3 seconds. On a very busy Mac no try ended the app: the app waited
  for ever for a small process that still held the hidden mount. The app now
  ends that process. At `direct` a Quit without the server took up to 31
  seconds, also when only the object store was away; the helper now gets 3
  seconds there too. Saves that wait for their upload stay on the Mac, as
  before.
- Quit also works at once while a large file is being uploaded and the server
  stops answering. The upload hung in JuiceFS, the quit waited 30 seconds for it
  and was refused, with the volume off and JuiceFS still running. JuiceFS now ends
  first, and the upload begins again after the next start. With the server there
  an upload keeps its 30 seconds. Then everything ends too: a quit no longer
  leaves JuiceFS behind because an upload needs longer.
- Quit also notices that only the object store is away when "S3 endpoint
  override" is empty, as it is on most Macs. It asked the store only with that
  setting, so a quit with uploads waiting was refused after 30 seconds. The
  address now comes from the volume's own settings, as it does for JuiceFS.
- After a Stop or a Quit that failed with the volume already off, Start finishes
  that stop first and then starts. Before, it answered "previous shutdown is
  incomplete", and only a second Quit helped.
- The app can run without macFUSE, as a test (off by default). Quit JuiceMount,
  run `defaults write com.juicemount.app engineLevel -string direct` and open
  it again. A helper process then reads and writes the volume, with no mount,
  no check for macFUSE and no prompt about it. Set `fuse` in the same way to go
  back; saves that wait for upload are kept. This level is still being tested, so
  do not use it for real work yet.
- At `direct` a program can change a file that is on the server: add a line, write
  in its middle, make it shorter or longer, and go on after a pause. Before, each
  of these ended with an input/output error, and `echo >> file` in a shell did not
  even show it. A write is confirmed only when the server has it. When the helper
  process stops in the middle of a write, the app sends the write again to the new
  one: no confirmed line is lost, and none is there twice.
- At `direct`, a program that reads a file while the helper process starts again
  waits a moment. It got an input/output error, and a database called its file
  "malformed".
- At `direct` the helper gets the same settings as a mount. Before, a Mac at
  this level could do clean-up and metadata backup work that belongs to the
  server, and pinned files never downloaded.
- An unknown `engineLevel` stops the start with a message. So do the levels
  `reads` to `writes` in the installed app: they never worked there, and the
  app ignored them without a word. The message says how to go back. `/health`
  (`engine_level`) and the log name the level in use.
- **Pinning a folder works while somebody else works in it.** When a teammate added,
  replaced, renamed or deleted one file, or made a new folder beside it, every
  file of the pin that was not complete yet failed, also the unchanged ones, and
  the retries failed too.
- **A pin that is ready stays ready while others work on the volume.** Any new or
  changed folder, anywhere, made the app forget where the blocks of every file
  are. All pins then lost "ready", and each open file asked the server again.
  Now news of a folder costs no file anything. Also after a restart of the app.
- When the app has to ask again where the blocks of a ready pin are, the pin is
  ready again within about a minute, and the file is not read again.
- Without a connection, a file that is on this Mac's disk opens also when
  something beside it had changed since it was last read.
- **A file that a teammate changed does not stay old when the app missed the
  news.** Small files on this Mac's disk opened in their old version until the
  next full scan. Now the app asks the server when what it knows about a file is
  older than 30 s, for up to 64 files in one question. Ready pins are asked about
  in turn: 256 a minute, or 64 on a slow or metered link.
- On a far link the app gets its connection back also when it knows the blocks of
  many files. The check at the start of a connection used to begin again and
  again. Now it goes on where it stopped, and the app remembers fewer files that
  are not pinned.
- Once a minute the app asks the server again about pinned files whose folder has
  changed since they were checked. So a pinned file that somebody replaced does
  not stay ready with its old version when the app missed the news, and a save
  over a pinned file works without a connection also after the folder changed.
- When the server has said that another file is at a path, the old bytes on this
  Mac's disk are not used for it any more, also without a connection and after a
  restart of the app.
- On a far link, a pin gets ready also while somebody writes many files elsewhere
  on the volume.
- The pin list tells a file that has left its folder from one whose upload is
  still waiting.
- At `direct`, reading or renaming a file in the first moment after a start no
  longer gives an I/O error. The volume answers when its helper is ready.
- At `direct`, after a crash of the background service, the new helper starts
  only when the old one has sent its last writes and is gone (at most 30 s).
  Before, both ran at once, and the old one could write older bytes over a save
  that the new one had confirmed.
- **A volume that macOS has given up comes back by itself.** When JuiceMount's
  service stood still for more than five minutes, macOS could mark the volume
  dead and still leave it in the list of volumes. Every call on it then failed,
  and nothing brought it back. JuiceMount now asks macOS about its own mount,
  twice, and mounts the volume again within about one minute.
- **The volume comes back after a restart of a slow Mac.** JuiceMount asked an
  old socket file for a tenth of a second and gave up when no answer came in
  time. One failed start was also the end, and the message blamed the settings.
  JuiceMount now gives each step the time it needs, and its service starts the
  volume again, with pauses, until it is on or you stop it. The message names the
  true reason, and it blames the settings only when the server refused them.
- **An eject in Finder ends in seconds while the server is away.** A program that
  waited for room in the full local buffer held the eject for four to five
  minutes, and then the volume came back by itself. JuiceMount now hears of the
  eject before it begins and ends that wait. An ejected volume stays away until
  Mount Now, the next start of the app or a login. A volume that macOS drops by
  itself still comes back.
- **The menu opens while the volume does not answer, also with a pinned folder.**
  The menu looked at the volume to show the folder's name, and it hung. No window
  of the app asks the volume on its main thread now.
  "Pin Folder…" and "Export Diagnostics" hung too: a macOS file panel looks at
  every volume. Now Pin Folder says that the volume does not answer, and the
  export goes to the home folder without a question.
- On a small screen the lists of the menu scroll, and the buttons stay in view.
- A Quit that JuiceMount's storage engine does not answer is refused after about
  90 seconds. It took three minutes.
- **The menu says when the volume does not answer.** It showed "Healthy" before.
  The health details have a line "Volume". The menu also keeps up while a
  message of JuiceMount is open.
  It also says when JuiceMount's background service itself does not answer; the
  icon stayed green then. The menu no longer waits for that service or for the
  free disk space before it opens.
- **A Stop or a Quit that could not finish no longer needs a second one.** The
  volume was off then, the uploads stood still, "Mount Now" and Start failed, and
  a new start of the app did nothing. Now every start finishes the old stop
  first. Without a click JuiceMount finishes it by itself. After a Quit, when you
  leave the app open, the volume then comes back and the uploads go on. After a
  Stop the volume stays off.
- "Stop everything" during a large copy with a full local buffer ends at the first
  click. The copy waited for room, macOS waited for the copy, and Finder hung for
  up to five minutes. Now the copy gets an error at once, also at a Quit and when
  you eject the volume in Finder. JuiceMount also said that the stop was complete
  while macOS was still busy with it. It now waits for the end.
- The open menu no longer collects more and more waiting questions while the
  background service does not answer.
- After "Stop everything" the volume's folder stays closed, also when you quit.
  Before, a copy that was still running could go on into the folder on the Mac's
  own disk, and after a restart of the Mac the next Start could ask for an
  administrator password. To go back to 0.5.2 you now run one line in Terminal;
  see "Going back" below.
- When an environment variable stops the start, the message names it and the
  command that removes it. `JM_NFS_DEADTIMEOUT`, which
  `docs/mount-folder.md` describes, no longer stops the start of the app.
- **After a crash of the background service the volume comes back without a
  restart of the Mac.** The new service asked the eject helper once, hid a
  refusal, waited for one minute and then never looked again, also when the old
  mount was long gone. It now asks at every try, closes the record of a mount
  that is gone, and goes on for as long as it runs. The log and the service's
  status name the reason. A crash in the middle of mounting still needs a restart
  of the Mac.
- After a crash of the background service a leftover process could block the
  volume until the Mac restarted: it unmounted the dead volume itself, macOS
  held it in that step for ever, and it kept the record of the mount locked. The
  eject helper now does this unmount. The leftover process does it only when the
  helper has not done it 40 seconds after the crash. It then forces it, which
  does not hang, and it locks nothing. A new service also takes the record over
  from such a process of an older version.
- The folder in /Volumes is closed to writing from its first moment. When the
  very first start stopped halfway, it could stay open without a volume, and
  copies into it would have gone to the Mac's own disk.
- As a last safety net, macOS itself removes a volume that got no answer at all
  for 5 minutes. Files that are open on it then get an error, and data that macOS
  had not sent yet is lost. JuiceMount mounts the volume again when its service
  runs again, also when that service only stood still. Before, a dead volume could
  block Finder until the Mac restarted when the eject helper hung too. A server
  that is away does not end the volume. `JM_NFS_DEADTIMEOUT` (60 to 3600 seconds,
  0 for never) changes it; `docs/mount-folder.md` says how.
- A Stop that macOS carried out stays a Stop, also when JuiceMount cannot read the
  list of mounts right after it. The menu then says that the state of the volume is
  not known. It could say "The volume stays on" and bring the volume back later.
- A background service that ended while a program still wrote to the volume could
  hang in its end, with the volume, until the Mac restarted: every later unmount
  waited behind one ordinary try. The eject helper and the leftover process now
  see that the service is ending, and their first try is then a forced one. They
  never force the volume of a service that lives.
- The eject helper starts again by itself after the app was replaced on the disk,
  also by a copy of the same build. Before, macOS could refuse the helper that
  still ran from the deleted copy.
- At `direct` the helper also starts when the cache is on a disk of 10 GiB or
  less, with a cache of at most 512 MiB.
- **A teammate's change is no longer missed when the network blinks.** The app hears
  about other people's changes through a feed from the server. When that connection broke
  for a moment (a change of network, a sleeping Mac, a restarted router or server), the app
  did not notice, and what a teammate changed meanwhile could stay unseen for up to 24
  hours. Now it notices within 8 seconds (30 on a slow link) and reads the list again.
  Folders that you looked at in the last half hour come first, within seconds. The full
  read starts at a random moment in the next 10 seconds, so that the Macs of a team do
  not all ask the server at once.
- A link that breaks all the time does not cause one full read after the other. On a slow
  or metered link the app waits between two of them, longer on a large volume and at most
  10 minutes, so there a change made during a second short break can take that long to
  show.
- Two more cases are fixed that could stay wrong for a day: more than 200 folders that
  change at once, and a file that a teammate deletes in the first minute after an outage.
  While people work on the volume, the app brings 200 changed folders up to date in one go
  and the others in the next ones.
- A file you saved that is still waiting for its upload keeps its size and date in the
  list when a teammate changes another file in the same folder. Before, the list could
  show the server's older values until the upload was through.
- **The first start on a new Mac.** macOS could store the app's background
  service without its app and then refuse it, so a clean install did not start.
  The app now registers this service before the eject helper; the other order
  caused it. It also names the service by its full path in /Applications. That
  heals a Mac on which 0.5.2 never started, too. A copy of the app in another
  folder works as before. From a disk image the app now asks you to move it to
  Applications first. If the service still does not start, the window says what
  helps (switch JuiceMount off and on in Login Items, or restart the Mac) and
  opens that page.
- `scripts/uninstall.sh` also ends the background service. It now sees a volume
  that is still mounted; it looked for an older name. It removes the empty mount
  folder that JuiceMount kept in `/Volumes`.
- While macOS checks a new app, the menu says so. Before, the app waited without
  a word.
- After an error, Start works at once, and the menu names the button that helps.
  Before, Start was grey and Stop could fail again and again when there was
  nothing to stop.
- When the background service already has the volume on, the app joins it.
  Before, it could say "Not started" while the volume was mounted.
- At `direct` the menu no longer says "Disconnected" and "FUSE down" while the
  volume works, so Search, Open in Finder and Sync Now work there too.
- While the volume waits for its last connection to end after a crash, the menu
  says so and names the button that tries at once.
- A volume that somebody ejected in Finder is "Ejected" in the menu, with Mount
  Now beside it.
- **An update no longer waits for ever for the previous version.** That version's
  service can be unable to release its volume, because the new eject helper
  refuses it or somebody ejected the volume. The app now says so, and after a
  minute it ends that service, only when no app has a file open, every save is on
  the server and macOS does not say that the volume is in use. The new version
  then clears up and brings the volume back.
- An update of an app outside `/Applications`, or a second copy in another folder,
  never cuts off the volume that is on. The old service first finishes its
  uploads and waits for open files, as in `/Applications`.
- After a Cancel in the password window the menu says what is missing and offers
  "Mount Now". Before, at `direct`, it stayed on "Starting up 5%".
- Setup says "Not asked yet" for Local Network until the background service has
  reached the server. Before, it showed "Allowed" too early.
- **The volume comes back without a password.** macOS removes an empty folder in
  `/Volumes` at every unmount, and only an administrator can make it again. The
  app now keeps one hidden, empty file in the mount folder and closes the folder
  to writing while the volume is away. A program that goes on writing then gets
  an error and does not fill the Mac's own disk.
- When the background service of an older version ends while its volume is on, the
  new version's service now clears up what it left (the mount, the cache mount
  and their owner) and brings the volume back. Before, the volume stayed away.
- **A volume that you eject in Finder stays away** until you click Mount Now, open
  the app again or log in. Before, JuiceMount tried to bring it back, and after
  an eject Mount Now and Quit were refused. The volume still comes back by
  itself after a crash, when it had stopped answering, and when macOS dropped it
  during sleep.
- Files that Finder copied into that folder while the volume was away (it asks
  for a password first) move to `~/JuiceMount files kept from <volume>/` before
  the next mount, and the app says so once. If a file cannot be moved, the app
  does not mount over it and names it.
- **Two accounts on one Mac.** That folder belongs to the account that mounted
  first. The app names that account to the other one, and with an administrator's
  password macOS hands the folder over. It does so only while nothing is mounted
  there and nothing but the hidden file is in it. `docs/mount-folder.md` has the
  two commands that remove the folder.
- When a killed background process hangs in macOS and keeps the volume's lock, the
  service's status says that the Mac must restart. Before, it only went on waiting.
- When the volume goes away, the log says how long ago the Mac woke up and
  whether macOS had announced the unmount.
- **A Stop that macOS refuses, because a file is open, changes nothing.** Before,
  the volume stayed on, but after the next crash of the background service it did
  not come back, and nothing mounted it again when macOS dropped it. The menu now
  goes on as before. It says that the volume is still on and which program uses it.
  Before, it said "Shutdown is incomplete" and offered Start.
- **The eject helper's log is in the diagnostics.** The helper now writes to the
  macOS system log which volume it unmounted, when, for which process and why, and
  whether it was forced. Before, its lines went nowhere. "Export Diagnostics…" adds
  the last three days; macOS gives them only to an account that is an administrator.
- `scripts/uninstall.sh` leaves the mount folder as it was when it cannot remove it
  without a password, so a second run finds it.
- **Going back to 0.5.2 or older:** click "Stop everything", quit, replace the
  app, restart the Mac, run the line below in Terminal, then open the older app.
  Before, 0.5.2 never started again after that restart. Saves that wait for
  upload stay. Without "Stop everything" the older app still refuses to start:
  open the newer app again and click it there. The line opens the volume's
  folder, which 0.5.2 refuses with JuiceMount's hidden file in it. Put the name of
  your volume at its end. It changes nothing while a volume is mounted there or
  when the folder holds other files. `docs/mount-folder.md` has all steps.

  ```sh
  sh -c 'd="/Volumes/$1" m=.juicemount-mount-point; if mount | grep -qiF " on $d ("; then echo "Nothing changed: a volume is mounted at $d."; exit 1; elif [ -L "$d" ] || [ ! -O "$d" ] || [ "$(ls -A "$d")" != "$m" ] || [ -s "$d/$m" ]; then echo "Nothing changed: $d is not there, is not yours, or holds other files."; exit 1; fi; chmod 700 "$d" && rm -f "${d:?}/${m:?}" && echo "Open: $d"' sh '<name>'
  ```
- A file or folder that a teammate deletes during a short cut of the connection leaves
  the list again. After a few cuts in a row, its name stayed for many minutes, or until
  something else changed in that folder. It is gone within 90 seconds after the link
  is back. On a far link, with deletions in more than about 15 folders, it can take
  longer.
- **Search window:** the arrow keys move through the results while you type.
  Command-Y opens and closes a preview that follows the selection (Space only
  does it when the list has the focus). The folder menu lists the real folders
  of the volume. When the volume is unmounted, the old results and the folder
  choice go away. The "._" files that macOS writes next to a file are no longer
  in the results.
- A save no longer turns into a "conflict" copy of itself on a Mac that is the
  only writer. When the app started one of its helper programs at the wrong
  moment, it read JuiceFS's answer to an earlier question. It then took a small
  file that was saved for one that was not, sent it again, and met its own
  file. After that all small files uploaded the slower way until a restart, and
  a new folder could be taken for made when it was not. Every question now has
  a number that its answer repeats. An answer that does not fit means "unknown":
  the app looks at the volume before it does anything else.
  Bundled JuiceFS patch 0044, `-jm30`.
- A small file whose first upload got no answer is recognised when it appears
  at its name during the second one. It became a conflict copy of itself.
- Small files go the fast way again a minute after JuiceFS refused it, for
  example while the volume was away for a moment. Before, only a restart of
  the app helped.
- A small file that is saved again while its first upload has no answer counts
  as uploaded only when the volume holds the newest save. Before, an older save
  could stay on the volume, and the app showed the file as uploaded.
- A small file does not wait for ever when macOS hands a long message to
  JuiceFS in an unexpected way, or when its fast upload gets no clear answer
  three times. It then uploads the slower way.
- A save that waits for its upload no longer replaces a change that a teammate
  made seconds before it.
  JuiceMount compared the server's file with the one you had opened, but the
  Mac answered that question from its memory, which can be 10 seconds old, and
  60 for a name. A teammate's save in that time was replaced without a
  conflict copy. JuiceMount now asks the server itself, directly before it
  writes, and keeps both versions. While the server does not answer, the save
  waits. This also finds a change that kept the file's length and date.
  It asks in the folder that has the name at that moment, also when a teammate
  has just renamed a folder and made a new one under its name. An error that the
  server answers with, such as a missing permission, is shown at the save.
  As on every file server, a program that writes into a file on the server still
  replaces the other version at once.
- An application that saves by way of a folder of its own (TextEdit and other
  Apple programs) no longer leaves that folder behind for everyone. When the
  upload began in the moment in which the application ended its save, the upload
  made the folder `NAME.sb-...` again, empty, and nothing removed it.
- Reading a file in the moment in which its upload ends gives the file. The
  application could get "input/output error" or "no such file" for a file that
  was there.
- Files that a program had finished when the app's background service crashed,
  or when the Mac lost power, are in their folders afterwards and are
  uploaded. Until now every file of the last six seconds was set aside, and
  its folder showed 0 bytes. With each "make this safe" of macOS the service
  now notes on the local copy which bytes are safe, in the same write to the
  disk. The volume itself is mounted again after a crash, as before: a program
  that was in the middle of a file gets an error.
- The same holds offline. While the Mac had no link, no save counted as
  finished, so a crash or a power cut put aside everything that was saved
  since the link went.
- Half a file does not become the file on the server. macOS also asks to make
  bytes safe in the middle of a large copy. So the service uploads a file after
  a crash only when something else shows that its program had ended: its last
  piece was sent, it got its date or its last name, or nothing came for five
  seconds. A file in doubt is set aside with all its bytes, and the app says so.
- One damaged or unknown file among those that wait for their upload no longer
  keeps the volume from starting. It is set aside with its name.
- The dates of files that wait for their upload are safe one second after they
  are set, also in a power cut. A new mode is safe at once.
- A new folder no longer fails with "file exists" when the service answered
  "try again later" to the first request and macOS sent it again.
- A program that keeps a backup of its file (Blender does) no longer gets a
  "conflict" copy of the backup when it saves again before its last save was
  uploaded. The waiting save replaces exactly the older backup on the server.
- `ln a b` on the volume says "Operation not supported", as on other volumes without
  hard links. Before, it said "RPC struct is bad", and the volume told programs that
  it has hard links.
- Programs can lock files on the volume. Before, each lock was refused, and a program
  that uses the SQLite of macOS could not make a database there ("disk I/O error"). A
  lock holds between the programs of one Mac. Other Macs do not see it: open a database
  on the volume on one Mac at a time.
- The date that a program gives a file on the server (`touch`, a copy tool) no longer
  jumps back to the former one for up to a second. An answer of the server that was
  older than the change could still be shown, most often in a busy folder.
- A folder list no longer misses files. Before, when programs made or deleted files in
  a folder while another program listed it, the list could leave out files that were
  there, and a backup or a sync program could take them for deleted.
- A folder list no longer ends with an I/O error when a file goes away and comes back
  while two programs list its folder, as with temporary files of a render.
- For developers, no change for users: the safe-save lab (`test/safe-save`) no longer
  fails by chance at its end. A look at a folder of the second client that read a file
  just before the file's last save arrived, and then waited a minute for the next file,
  counted the first file as wrong. The lab now also tells which save a reader got, and
  asks the second client's server itself beside its kernel.
- A rating, or another note about a clip, goes into the small file beside the clip
  (`.logger.json`) and leaves everything else in it as it is. Before, JuiceMount wrote
  the file again from what it knew of it, and the notes of another program in the same
  file were gone. When a program writes the file at that moment, the rating waits for it
  or is refused, and the sender hears it.
- A program saves a file: it writes a new one beside it and gives that the name of the old
  one. When the old one was itself not uploaded yet, that last step was two steps on the
  Mac. After a crash or with a full disk between them, the text was there only under the
  program's temporary name. And another program that opened the file in that moment could
  hear that there is no such file. Now it is one step.
- A file on the volume is moved over a file whose last save is not uploaded yet, and the
  server refuses the move. That save was gone, though the move did not happen. Now it stays
  until the server has said yes.
- A teammate's new file takes a name at which a save of this Mac waits for its upload, and
  a program here (Blender, for example) then moves "the old file" away. The save that moved
  could be missing in Finder, with "server copy incomplete" in the menu, until the folder was
  read again. All versions were on the server. Now the save has a row of its own, except
  when the app was started again in between.

### Server

- **Two Macs in one project:** the saves of the second person reach the server
  at once. A project is a folder at the second level of the volume. The server
  can be told to let one Mac at a time write in it; that is off by default. The
  server still answered "held by another Mac", and the second Mac kept its
  saves back, without an error, until the first Mac was idle for four hours or
  gone for ten minutes. Now it says that only when the rule is on. Saves that
  wait on a Mac go up within about 20 seconds after the server is updated; the
  Mac app needs no update for this. Until the app is updated too, its menu
  hides the "Projects" list while you save into a project of somebody else.
- **Version history (off by default).** The server can keep the old versions of project
  files. In the Manager, **Version history** lists the versions of a file and brings one
  back as a copy beside it, with no upload or download. Switch it on for each folder at
  the top of the volume. A program that writes over its file in place leaves no version.
  `docs/HISTORY.md` says what is kept and for how long.
- Emptying the trash and shortening its time first take the versions out of it, when the
  version history is on.
- The version history keeps the saves of Preview and of other programs that replace a file
  while they still have it open. macOS hides the old file as `.nfs.<number>` then, and its
  name was lost. JuiceMount on the Mac now writes the name down in the same step, so a save
  takes no longer than before.
- The version history finds the former saves of Blender, TextEdit and other programs that
  move the old file away before they save, and lists them under the file itself. The
  versions of a deleted file leave after 90 days. You can remove the versions of one file.
- **Client keys can no longer write to the backup folder.** The storage keys of
  Macs, the farm and WebDAV can write file blocks and nothing else. Only the server
  writes the metadata dumps. Keys that Macs already have get the new limit with
  `juicemount-setup.sh --upgrade`; no Mac needs a new key. An app older than 0.5.0, and a
  volume mounted by hand with plain `juicefs mount`, run a backup job of their own. Behind
  the proxy that job can no longer take the server's turn (see the next point): the server's
  backups go on, and the job only writes a refusal to its own log, at most ten times in each
  of its intervals. To stop that, update the Mac, and mount by hand with
  `--no-bgjob --backup-meta 0`. **If you run the server without the proxy (the rollback
  setup), do both before you update the server:** there such a job still takes the
  server's turn, and then there is no backup.
- **A client login can no longer take the server's backup turn.** All backup jobs of
  a volume share one record of the last backup. A volume mounted by hand with plain
  `juicefs mount` wrote that record too, and the server then skipped its own backup.
  The proxy now lets only the server's logins write it. Such a mount works as
  before; its log shows a failed `setxattr ... lastBackup` each time.
- **A backup record dated in the future no longer stops the backups.** A clock that was
  wrong once could leave one, and the server then wrote no backup until that date,
  without a message. The proxy looks at its start and once an hour. It removes a record
  that is more than 10 minutes ahead of its own clock, and says so in its log.
- **The farm's folders for posters, proxies and waveforms hold files only.** A Mac can
  still make and delete `.juicemount/derivatives/<file number>/` and all files in it.
  The proxy refuses a Mac that puts a folder inside, or moves folders into or out of
  `.juicemount/derivatives`.
- **Many deletes at once are no longer refused.** The proxy opened and closed so many
  connections to Redis that a long mass delete used up its network ports, and a program
  then saw "Read-only file system". It keeps 64 connections open now (before: 8).
- **Data safety reads the newest metadata backup** and says whether you can use it:
  empty, cut off, damaged, no dump, from another volume, much smaller than the ones
  before it, or dated in the future. Before, it looked only at the date in the
  file's name.
- **An overwritten block can be brought back.** `juicemount-manager blocks check`
  lists the stored blocks whose content was replaced and until when it can be brought
  back, and `blocks restore --before TIME` puts back the content of that time
  (`server/RESTORE.md`, "Bring back overwritten blocks"). This needs old versions of
  blocks, which a new install keeps for 8 days. **`juicemount-setup.sh --upgrade` now
  turns this on for existing installs.** It needs more disk: as much as you
  delete in 8 days, and the space of deleted files comes back 8 days later. It stays
  off if `.env` says `JM_OBJ_VERSIONING=off` or if less than 15 % of the disk is
  free. The upgrade prints how much it expects. Overview warns while it is off.
  What to do on a full disk: `server/COMPOSE-ROLLOUT.md`, "The disk is full".
- **The Manager looks for overwritten blocks by itself, once a night.** Overview → Data
  safety says how many blocks were written over, when, until which day the content from
  before can be brought back, which files use them, and where the steps are. It changes
  nothing. It also says when it looked last, when a look failed, and when it cannot look.
  A block that `blocks restore` brought back is not named again.
- An upgrade or a restart no longer hangs on the server's own mount. If the
  `juicefs` container was stopped while Redis was down, its process could wait for
  itself for good, and Docker could not remove it.
- The farm's container stops cleanly too. It has its own mount, and a stop while Redis
  was down could leave a process that never ends. It now ends the work, the mount and
  then itself, in under 10 seconds.
- A backup of the whole volume copies the newest metadata backup that can be used. Before,
  it copied the newest one also if that was damaged.
- The Trash tab works in the standard install, where the Manager has no mount
  of the volume. It lists deleted files, newest first, with a deleted folder as
  one row, and finds them by name. A restore brings back the contents, times,
  mode and attributes, and a folder with everything the trash still holds from
  it; other people see the folder appear complete. It never replaces a file:
  if the name is in use, the restored one gets a new name. If the original
  folder is gone for good, the file goes to "Restored from Trash" at the top of
  the volume, and the page says so. "Empty trash" first counts, and then
  deletes exactly what it counted. If a folder restore was interrupted, the
  count includes the items that are inside the folder already, and the page
  says how many. Every change is made by JuiceFS's own code
  in a short helper process, with the `bg` login that gc uses.
- The farm no longer fills the trash with its own files. It replaced each
  clip's manifest several times, and every old copy stayed for the retention
  time. Files that users delete still go to the trash. Unfinished files of a
  farm that was killed are removed after a day.
- With a mount, the Trash tab shows a deleted file's name without the numbers
  that JuiceFS puts in front of it, and restores it under that name.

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

## 0.5.2 — 2026-12-17 (build 42)

### Highlights

- **Mac app & read-path reliability:** Go 1.26.12 toolchain, Finder volume display-name fix, parallel `ClassFast`/`ClassMedium` readahead with `(ino, blockIdx)` deduplication and `1 MiB` subread tuning, canonical `internal/serve` engine wiring, monotonic `release/builds.tsv` build ledger, and fail-closed `JMRequireIsolation` for isolated acceptance runs.
- **Server hardening (S1–S5):** Automatic 6-hour `--backup-meta` schedules, Redis OOM `-900` protection, loopback-only MinIO console default (`127.0.0.1:30152`, reachable via SSH tunnel), disaster-recovery guide (`server/RESTORE.md`), optional MinIO bucket versioning (`JM_OBJ_VERSIONING`), 38 pinned `juicefarm` Lua SHAs, Redis `run_id` crash fence, `keyd.sh --revoke`, atomic file helpers, and `juicemount-setup.sh --upgrade` with 0.5.0 ACL refusal, downgrade guard, and fail-closed automatic rollback.
- **Agent-friendly setup:** Added turnkey setup skill (`skills/juicemount-setup/SKILL.md`) and guide (`docs/agent-setup.md`) so an AI coding agent can install, verify, and upgrade a NAS + Mac setup safely.
- **Engine-direct foundation (off by default, bundled JuiceFS `-jm28`):** Built the engine-direct wire protocol (Steps 1–6: zero-copy reads, `OpPrefetch`, dynamic `1106 PrefetchWorkers`, `OpControl` 1101–1107, metadata/write RPCs, standalone `jm-engine --jm-direct`), `nfs.readHandlePool`, `nfs.HybridEngine`, `nfs.MetaEngine`, `nfs.WriteEngine`, and standalone `nfs.DirectEngine`. Default runtime remains `JM_ENGINE=fuse`.

### App

- Engine-direct, step 1 (off by default). The app can start the bundled
  juicefs as a helper process with no mount (`juicefs jm-engine`, bundled
  juicefs patch 0037, `-jm22`), watch it over a private local socket, restart
  it if it dies or stops answering, and stop it on quit. In this step the
  helper is read-only, has no cache and carries no user data; the macFUSE
  path is unchanged. The helper gets the Redis password and the object key
  through a private pipe, not its environment. Turn it on for a test with
  `defaults write com.juicemount.app engineLevel -string shadow` (or
  `JM_ENGINE=shadow` for the command-line server); unset is today's
  behaviour. The helper's log is `juicefs-engine.log` beside `juicefs.log`.
- JuiceFS no longer answers "input/output error" to a read whose data had
  already arrived. A cleanup could drop a finished block buffer while a read
  still waited on it, and the read-error retry change (bundled JuiceFS patch
  0030) turned that into an error. The Linux lab saw 6–41 such reads in 30 s
  of one sequential read (the Linux kernel retried most of them). The app's
  NFS layer retries a failed cold read, so on the Mac they mostly cost a
  second read. No released version has this bug. Bundled JuiceFS `-jm20`.

- A Mac away from the NAS no longer repacks a teammate's file when it reads
  it. JuiceFS repacks ("compacts") a part of a file that was written in 5 or
  more pieces whenever it reads that part: it downloads every piece and
  uploads the merged result. For a 48 MiB file saved in 48 pieces that is
  about 50 MB down and 50 MB up, even to read a few bytes, and abroad it
  takes minutes. When the teammate's own JuiceFS, near the NAS, repacked the
  same part first, the Mac's upload was thrown away ("compaction ... is
  wasted"): on a remote laptop this cost about 100 MB once per session. Now
  the app turns read compaction off unless the link is medium or fast, the
  round trip is short and the route is not a tunnel (bundled juicefs patch
  0036, `-jm19`); it follows the live link class. Every writer still repacks a
  part at 99 pieces, so slice counts stay bounded; readers near the NAS
  still repack too. The Manager's weekly compact (on by default, see
  Server) repacks on the NAS without WAN traffic. Reads are unchanged:
  compaction is never needed for a read to be correct.
  `JM_JFS_READ_COMPACTION=1` restores compaction on every link. In the Linux
  remote lab abroad (200 ms, 1 % loss, 30 Mbit/s) a first read of such a
  file moved 1 MB instead of 51 MB down and 50–55 MB up; on lan nothing
  changed. The Mac still needs the laptop run.

- Playing a clip while a teammate saves it no longer stalls as often on a
  far link (finding R1). Each part of the teammate's save used to change the
  file's modification time the Mac sees, and the Mac then threw away the
  pieces it had just downloaded and fetched them again. Abroad, one round of
  downloads takes 2–6 s, so a single player read could need 3–4 rounds
  (12–17 s on the laptop). Now the app shows the Mac the save's first part at
  once, then at most one change per interval while the save runs, and one
  change after the last part. The interval follows the measured round trip
  to the NAS: 1 s up to 30 ms (a Mac at home, also through Tailscale), 3 s
  up to 100 ms, 10 s above. Before the first measurement it follows the link
  class. The app logs the interval it chose and why. A change that makes the file shorter is always
  shown at once. `JM_PEER_REFRESH_INTERVAL` sets the interval (0 turns this
  off). In the Linux remote lab abroad the content refreshes per session
  fell from 166–189 to 16–19, and the modelled repeat downloads from
  61–73 % to 11–23 %. The Mac still needs the laptop run.

- On a far link, saving a file no longer makes the whole volume answer
  "input/output error". The laptop run of 2026-11-14 found it in 8 of 13
  abroad sessions (0 of 9 on lan): a Premiere-style temp-file save, an
  in-place save or a rename failed, and then every `stat` of the volume
  failed until a remount. Abroad the app's own write or rename takes
  0.5–9 s through JuiceFS. Three things went wrong in that time:
  - **The background feeds recorded the change first.** The file attribute
    push, the folder push and its prune, and the echo of the app's previous
    write saw the change in Redis and updated the local mirror. The save's
    own record then no longer matched what it had read before, so the save
    failed after its bytes had already changed. Now the feeds leave a file
    or name alone while one of the app's own operations changes it, and read
    it again a second later.
  - **A rename to a new name failed on any other write.** The record of a
    name that does not exist yet was the mirror's global change counter, so
    any other file's change during the rename's second failed it. Now the
    rename checks only that its destination is still absent.
  - **One failed name blocked the whole volume.** The app keeps a failed
    name blocked, and the block covered every folder above it, the volume
    root included. Now only the failed name (and what lies beneath it)
    answers the error; listing its own folder also fails, so the listing
    never shows its uncertain attributes. While a save runs, the folders
    above the file also kept answering "try later", and a lookup of them
    "no such file"; now they answer normally.
  The Linux remote lab (`test/remote-lab/experiments/own-save-lab.sh`, a new
  `peerprobe ownsave` step) reproduced the volume-wide failure in 5 of 5
  abroad sessions on main and in 0 of 10 with the fix. The Mac still needs
  the laptop run.

- A teammate's save now reaches a Mac that is playing or has already read the
  file. The laptop run of 2026-11-14 (on #94) found five Mac-side gaps:
  - **The open file kept its old bytes (P1).** macFUSE gives every open
    descriptor of a file one JuiceFS handle, so #94's reopen of the pooled
    descriptor never reached JuiceFS while the file was read (12 of 12 lan
    trials). The app now sends the bundled JuiceFS a new control message
    (patch 0031, `JMRefreshInode`, `-jm16`) when its mirror learns of the
    edit. JuiceFS drops that file's slice list and its read buffers for the
    descriptors already open, reads the new length, and sends the kernel a
    notify for the whole file (attributes and pages). The reply says whether
    the kernel accepted the notify; whether macFUSE then drops its pages
    needs the laptop. It costs one metadata round trip per edit of another
    client, in the background, and only for files the app has opened in the
    last 5 minutes; this client's own saves, which come back on the same
    feed, cost nothing. Reads cost nothing more.
    JuiceFS's own open of a changed file on macOS now also purges the
    kernel's pages (`FOPEN_PURGE_UBC`): a re-pin read 48 MiB of old pages
    before.
  - **Old bytes under the new date stayed on the Mac for good (P2).** For up
    to 2.2 s the app answered READs with the old bytes and the new mtime, and
    the Mac kept them (20 of 24 trials still old at 30 s). A READ now waits
    for the pending refresh of its file before it reads, so a reply with the
    new mtime always carries the new bytes. If the refresh takes longer than
    5 s (8 s on a far link), fails, or the kernel did not accept its notify,
    the READ answers JUKEBOX and the Mac's retry sends the refresh again;
    after 3 failed refreshes of one edit, READs go on.
  - **Appends were invisible for up to an hour (P3).** The Mac sends no
    GETATTR when it opens a file whose attributes are younger than
    `acregmin`. The file attribute window is now 1–3 s (was 3600 s), like the
    folder window; each GETATTR is answered from RAM over loopback (about
    4 µs of server work). `JM_NFS_ACREG=3600,3600` restores the old window.
  - **A save froze playback for 4 s (P4).** A READ from the verified local
    cache that a teammate's save overtook answered JUKEBOX, and the Mac
    retries only after 4 s (9 of 24 trials). An in-place update or append
    now falls through to the live read; a shorter or replaced file still
    refuses.
  - **A teammate's edit un-pinned a pinned file for good (P5).** After an
    append the pin kept its old size and every re-pin refused the file; the
    pin now takes the file's current size. After an in-place edit the re-pin
    read stale kernel pages and its check refused it; the open now purges
    them (P1).
  Linux remote lab (`peer-edit-lab.sh`, new `pair` case; P1–P3 cannot show
  on Linux, where every open reaches JuiceFS): after a peer's edit, JUKEBOX
  replies abroad went from 3 to 0. Of the 5,600 READ replies that carried the
  new mtime, none carried old bytes. lan bounds are 0.21–0.22 s, and a read of an unchanged
  file costs the same. The Mac-only parts need the laptop run.
- A clip that a teammate keeps saving no longer freezes playback because of
  the refresh above (laptop run 2026-11-14, bug F1: one 135 s freeze abroad).
  A long save on a far link commits parts early, so the app saw the clip
  change every 2–4 s, and a refresh was always pending. A READ waited for "no
  refresh pending", which never held, then answered JUKEBOX, and the Mac
  backed off for up to 30 s. Now:
  - A READ waits only for a refresh that started after the edits it can see
    (a count per file). Later edits do not hold it back, and a new edit's
    attributes still never come with old bytes. Refreshes of one file are
    coalesced and paced: one more run after the current one, then a pause as
    long as the last run (at most 1 s). The wait bound is 12 s on every link
    (was 5 s, 8 s far); the mount's own timeout is 40 s, and a JUKEBOX costs
    the Mac at least 4 s.
  - The bundled JuiceFS (patch 0032, `-jm17`) keeps the read buffers whose
    byte range the edit did not change, and drops in the kernel only the byte
    ranges that changed (whole file on a length change, a local write, or
    when unsure). Before, every refresh restarted the player's block
    downloads and waited for every read of the file in flight. Ranges are
    used only when JuiceFS knows every page the kernel holds; after a new
    length, a local write or a refused notify the next refresh drops the
    whole file. The kernel notify may take up to 6 s (was 2 s), and the app
    polls for it instead of holding JuiceFS's control channel, which its
    saves (drain), pins and network follower share. A slow refresh logs its
    phases in both logs; any control message that waits 200 ms or more for
    the channel is logged.
  - The stat after a refresh runs only when the length changed, and for at
    most 2 s. On Linux it took 3–20 s during a save (FUSE drops all pages on
    a new mtime).
  Remote lab (`peer-edit-lab.sh`, new `playedit` case: 1 GiB clip played,
  the peer saves it back to back for 60 s, about 55 s per save): READs
  answered JUKEBOX by the refresh 21 → 1 and failed refreshes 10 → 0 (0.5
  MiB/s, 2 trials each); at 2 MiB/s 13 → 0 and 13 → 1. Freezes here are still
  dominated by cold reads over the lab's lossy link (also before any save).
  The Mac part needs the laptop run.
- Playing a clip abroad while a teammate saves it no longer freezes while
  the Mac's own saves upload (laptop run 2026-11-14, bug F2: 35–49 s
  freezes; main 97–133 s). Two causes:
  - **The refresh waited for the drain.** On macOS JuiceFS keeps one control
    handle per process, so the app sent its control messages one at a time:
    the drain's create-files messages (each holds the channel until its
    uploads end), pins, the network follower and the content refresh. Abroad
    a refresh waited up to 6.7 s for the channel, and each READ of the clip
    waited for a refresh. The bundled JuiceFS (patch 0033, `-jm18`) now has
    a second, hidden control file, `.jmcontrol`, with its own handle; the
    content refresh uses it. The drain, pins and the follower keep the
    first channel and its order. An older JuiceFS has no such file, and the
    refresh falls back to the shared channel.
  - **Every READ waited for the refresh, even one that never touches the
    caches it drops.** While a refresh of the file is pending, a READ now
    first tries the verified local cache, which reads JuiceFS's cached
    blocks by slice from a mapping the edit already dropped, and never
    JuiceFS's read buffers or the kernel's pages. Only a READ that must go
    through JuiceFS still waits for the refresh (and its kernel notify,
    which waits behind the file's reads in flight), so a reply with the new
    mtime still never carries old bytes.
  Linux remote lab (`peer-edit-lab.sh` `playedit`, abroad, the Mac saving a
  256 KiB file every second, now through its spool as on the Mac):
  longest READ 166–192 s → 4.7–8.7 s in 7 of 8 sessions (one 15.8 s), the
  refresh's wait for the control channel up to 78 s → 0 ms, P2 0. The 0–5
  JUKEBOX replies left per session all come from the verified cache's path
  check, which main has too. With the same playback and no refresh, main's
  drain is no faster. The Mac part needs the laptop run. While a refresh is
  pending, a READ from the verified cache that sees the file's row move
  waits for the refresh instead of answering JUKEBOX. The lab's `playedit` also reports the drain time per file,
  and counts the bytes the Mac would keep under an mtime the server goes on
  reporting after a newer save closed (`p2_kept`, `p2_final`).
- A teammate's save whose parts reach the NAS after its final date no longer
  leaves old parts on the Mac for good. JuiceFS stamps a save's final mtime
  with its first commit after the app (or `cp -p`, `rsync -t`) sets the
  file's date, and commits the other parts later; those change only the
  ctime. The Mac's NFS client keeps a file's pages until it sees another
  mtime (a ctime-only change does not drop them: laptop run 2026-11-14), so
  the parts it read between the first and the last commit stayed old. The
  app's own caches missed the later commits too. Now every publication of a
  file's attributes from Redis records what it read (mtime, ctime, slice
  signature). When the attr push sees another ctime under the same mtime and
  size, the file's slice signature decides: each chunk list's length and
  last slice, read in the same round trip as the attrs. A commit changes the
  last slice of its chunk; a chmod, chown, rename or link changes no slice,
  and a compaction rewrites only the head of a list. A late commit drops
  the app's byte caches and refreshes JuiceFS as any edit does, and the
  mtime the Mac sees moves to 1 ns above the highest value it was ever given
  for the file. That reported mtime never repeats a value: not when JuiceFS
  steps the mtime back during a save, not when an old date comes back, not
  after a restart, not for a row read back from SQLite (the new table
  `nfs_mtime_reported` keeps moved values, at most 8 per file, pruned of
  deleted files at open; an ordinary change writes no row). The Mac's own
  saves, truncates, renames and chmods keep their true mtime. The shown date
  (seconds) stays, and the true mtime stays in the mirror for every check
  against JuiceFS. Linux remote lab (`playedit` abroad, the peer dates each
  save before its close; first version of this change): READ replies whose
  old bytes the Mac would keep under the final mtime 1,397 → 0, and the last
  save's bytes became visible 24 s after its close (before: not within
  90 s). Laptop: the macOS NFS client drops its pages for a 1 ns mtime step.
- A clip that was playing when the network went away plays again a second or
  two after the network returns. Before, after a longer outage (3 minutes on
  the laptop run of 2026-11-14), every read of that clip returned an
  input/output error until the app restarted, while other clips played. The
  cause: JuiceFS keeps the first read error of an open file and answers every
  later read of it with that error until the file is closed. With the network
  gone every try fails at once, so the retries are spent in about 2 s on a
  slow link. On a Mac the file is never closed: macFUSE gives all opens of a
  file one shared handle, and the app and the macOS NFS client keep the clip
  open. Now JuiceFS asks the backend again when the stored error is older
  than 1 s (bundled JuiceFS patch 0030, `-jm15`). A missing or damaged block
  still returns the error. Remote lab (`roam-lab.sh held-drop60`, one
  descriptor held across the drop): before, the file stayed unreadable for
  the rest of the run; after, reads came back 1.3–1.8 s after the network
  returned, for 30 s, 60 s and 3-minute drops.
- A save no longer gets a duplicate "(conflict …)" copy after a network drop
  when the name already holds exactly that save's bytes under another inode
  than the one the drain published. Laptop run of 2026-11-14: 1 of 2 30 s
  drops left `f0062 (conflict …).bin` beside `f0062.bin`, both the same
  bytes. The retry now adopts the file when only this Mac held the project
  and the bytes (size and SHA-256, small saves up to 1 MiB) match. Different
  bytes, or another Mac holding the project in between, still give a
  conflict copy. The drain now logs both inodes when the published name shows
  another file, so the next field run shows why the inode differs.

- A teammate's edit to a file is now seen while the app has that file open.
  Before, once the Mac had read any part of a file, a peer's later overwrite
  stayed invisible for as long as the app kept the file open (9+ minutes on
  the laptop run of 2026-11-13), and a peer's append never changed the size
  or mtime the Mac showed. Two causes: the metadata push watched only folder
  keys, so a write to an existing file (which changes only its `i{inode}`
  key) reached the mirror only at the 24 h backstop SCAN; and the NFS layer
  kept its pooled JuiceFS descriptor open, so JuiceFS kept serving the open
  file's old slice list. Now the push also follows file attribute keys
  (`__keyspace@N__:i*`, one MGET per short batch, no round trip on any read),
  refreshes the file's size and mtime in the mirror, and the next READ reopens
  the file through JuiceFS, which drops the stale slices and pages. Remote lab
  (Linux, jm5 plus a second JuiceFS client as the peer; median, 3 trials):
  lan, held-open overwrite 0.22 s (before: old for 6.5 s or more, 1 of 3
  never), size after an append 0.20 s (before: never); abroad (200 ms, 1%
  loss), held-open overwrite 2.0 s, the cold fetch of the changed bytes
  (before: old for 6 s or more), size
  0.46 s (before: never). Reads of an unchanged file cost the same metadata
  round trips as before. A pinned file a peer changes is re-pinned by the pin
  guard within its next pass (1 min). The server's Redis must publish
  string-class keyspace events (`KEA`, as `server/redis.conf` ships, or add
  `$` to `Kghx`); without them the app logs `metadata attr push: off`.
  `JM_METADATA_ATTR_PUSH=0` turns the file feed off. `JM_NFS_ACREG="min,max"`
  (two whole seconds) sets the Mac NFS client's file attribute cache (its
  default is now 1–3 s, see above).
- A playing or copying file now recovers within about half a minute after
  the Mac changes networks (Wi-Fi to another Wi-Fi or to a hotspot). Before,
  the read froze for up to two minutes after the new network was up. The
  cause: JuiceFS kept its connections to the object store open on the old
  address, and a request on one of them waited for its whole deadline
  (`--get-timeout`, 2 minutes on a slow link). Now those connections send
  keepalive probes after 10 s of silence and give up after 25 s of
  unacknowledged data, so the request is retried on a new connection over
  the new network (bundled JuiceFS patch 0029, `-jm14`). Through JuiceMount
  Link, JuiceFS talks to a local proxy, so the same settings now also apply
  to the proxy's direct connection to the NAS on the LAN, the one that dies
  when the Mac leaves home (the encrypted Link path follows the Mac to its
  new network by itself). Remote lab
  (`test/remote-lab/experiments/roam-lab.sh ipchange`, client address
  changed under a 2 MiB/s read): object requests on dead connections
  ended at 25.5 s in every run, against 30 s for a request waiting for its
  reply and 2 minutes for a stalled block before. The read played again
  37.5 s after the change in three runs, against 42–120 s. What remains is
  the metadata client's own 30 s read timeout, unchanged here.
- A file that was uploading when the link dropped no longer gets a
  duplicate "(conflict ...)" copy beside itself. The upload's final rename
  reached the NAS, but its reply was lost with the link, so the next try
  found the name taken and treated the file as someone else's. The drainer
  now records, before the rename and on disk, which complete file it is
  installing. A retry that finds that file at the name, even after an app
  restart, completes without uploading it again; other Macs never see it
  half rewritten. If another Mac held the project meanwhile (it may have
  edited that file), the retry publishes a conflict copy and never
  overwrites the edit; the same now holds for a file an older save of this
  Mac put there (remote lab, a 30 s drop under an 8 MiB upload). A rename
  that did not reach the NAS drops that record again, so the retry is not
  paused or turned into a conflict copy.
- Opening a clip that is not cached waits for fewer round trips on a far
  link. Before, on a 200 ms link, a cold open waited for six metadata round
  trips in a row before the first object download: the cache reader's path
  check, its block-map lookup, then the FUSE open's own lookups and JuiceFS's
  slice-list read. Now, on a slow or high-latency link, the FUSE open and the
  block-map lookup start at the same time as the path check, and JuiceFS reads
  the file's attributes and its first slice list in one round trip and
  answers the kernel's follow-up attribute request from that read (patch
  0028, `-jm13`). Every open still reads the file's current state from the
  server, so an edit another Mac saved before the open is seen. An edit saved
  after the open is seen by any read more than 1 s after the open; within
  that second the first read sees the file as it was at the open. Remote lab (Linux,
  200 ms, 1% loss, 30 Mbit/s, server BBR, median first byte): first clip of a
  session 2.87 s to 1.96 s, later clips 2.33 s to 1.39 s; lan unchanged.
  `JM_OPEN_OVERLAP=0` turns the app-side overlap off.
- A volume mounted on a fast link now reads like one mounted on a slow link
  once the link turns slow, with no app restart. Before, an editor who
  started the app at home and woke up abroad read unpinned clips about 3x
  slower until a relaunch (laptop run 2026-11-12, 200 ms and 1% loss: first
  byte 6–7 s and 1 MiB scrubs 5–6 s, against 3.7 s and 1.5 s after a launch
  abroad). The cause: the app chose JuiceFS's slow-link read settings
  (`--demand-first`, which reads 256 KiB parts instead of whole 4 MiB
  blocks) and its object timeouts and retries once, at mount. Now the NFS
  server follows the live link class and changes them in the running JuiceFS
  (patch 0027, `-jm12`, control message 1106). Open files and editors notice
  nothing. A move to the slow settings waits until the slow class has held
  for 10 s, a move back for 60 s, so a flapping link does not switch back and
  forth. The first decision after the NFS server starts has no hold: the
  mount settings came from an older sample, so the follower applies the live
  class at its first successful check, about 2 s after the server starts. Demand-first and the timeouts hold separately, so a far link whose
  bandwidth hovers near 3 MiB/s (slow and metered timeouts alternating) still
  gets demand-first after 10 s. The read retry budget and the flush deadline
  follow the live retries too, so a failing read abroad still ends with an
  error after about as long as on a mount made abroad. An older JuiceFS is
  asked once. `JM_JFS_LIVE_POLICY=0` keeps the mount-time settings, as before.
  Remote lab (Linux, 200 ms, 1% loss, server BBR, mounted on lan): scrub
  p50 2.6–2.7 s before the switch, 1.34 s after it, 1.24–1.26 s on a fresh
  mount on that link.
- A volume mounted through a tunnel now gets the slow-link JuiceFS settings
  from the start. The app caps the link class at slow when the route to the
  NAS goes through a tunnel (a macOS `utun` interface, such as WireGuard or
  the Tailscale app, or Linux `tailscale0`), because a tunnel can hide a
  phone hotspot behind a 2 ms RTT. Only the process that serves NFS applied
  that cap. The background owner process that mounts JuiceFS did not, so a
  mount made at home through WireGuard got the lan settings: no
  `--demand-first`, a 4096 MiB buffer and lan object timeouts (laptop run
  2026-11-13). The live link follower fixed demand-first and the timeouts
  about 2 s later, but the buffer, which only a mount sets, stayed at 4096
  MiB. Now both processes apply the cap through one function, and the mount
  resolves the route to the configured NAS address (not the loopback address
  of the Link proxy). A tunneled mount starts with `--demand-first`, slow
  timeouts and a 512 MiB buffer, and the follower has nothing to switch.
  When the route lookup fails, both processes now do the same thing: they
  keep the cap from the last successful lookup, or cap at slow when no lookup
  has succeeded. The serving process used to guess from the default route.
  The embedded JuiceMount Link is a userspace tunnel with no `utun`, so the
  cap never applies through Link.
- A volume mounted through JuiceMount Link now gets mount settings that
  match the measured link. Through Link the metadata address is a loopback
  proxy, so the mount's one TCP dial measures nothing and was skipped. The
  mount then chose `--buffer-size` and `--prefetch` from whatever samples
  the mounting process held. At first launch that was the startup Link
  probe, but after an offline start, or after a network change reset the
  link estimate (a Wi-Fi to hotspot move), it was nothing: a remount abroad
  got the medium buffer (4096 MiB) for its life while the NFS server said
  slow. Now every mount through Link first takes one Redis round trip
  through the Link node (at most 2 s), the measurement the routine Link
  probe makes, so both processes classify the link alike. A failed round
  trip feeds nothing, as before; an offline start does not mount and is
  unchanged.
- JuiceFS demand-first (`--demand-first`) is now the default on every link
  class except fast. It was on for slow and metered links only. Fast stays
  off because a wired multi-gigabit Mac has not been measured: the Mac runs
  were capped by Wi-Fi at about 330 Mbit/s, and with demand-first a
  sequential read goes through 256 KiB ranged GETs, whose throughput at
  10 GbE is unknown. On lan (medium) it was never slower and usually
  faster. Founder's Mac on the home LAN, straight to the
  NAS over Wi-Fi with no tunnel, 3 cold rounds each, off against on:
  sequential 512 MiB 84/291/287 against 313/324/338 Mbit/s; 1 MiB scrub p50
  0.01/0.20/0.20 s against 0.12/0.08/0.07 s and p95 3.84/0.31/0.31 s against
  0.31/0.23/0.26 s; scrub data fetched 470/178/182 MB against 142/109/105 MB
  for 30 MiB read. The same Mac through a WireGuard tunnel and the Linux lab
  at about 2 Gbit/s agreed. A wired 10 GbE Mac was not measured.
  `JM_JFS_DEMAND_FIRST=0` turns it off on every link, at mount and live.
  The live follower turns it off when the class becomes fast and on again
  when it leaves fast.
- A pin ("pack for the trip") no longer waits behind unpinned playback on a
  lan or fast link. With demand-first on lan, each of the 4 pin downloads
  waited up to 10 s per block while any other block was being read for an
  editor. Now only a pin on a slow or metered link waits, where the app
  already pins one block at a time so reads go first (bundled JuiceFS,
  `pkg/chunk/jm_pin.go`).
- The log no longer warns "juicefs link policy: exchange failed; retrying"
  at every start. The first check comes before JuiceFS serves its control
  file. Failures before JuiceFS first answers, in the first 30 s, are now
  logged at debug level. A JuiceFS that never answers is still warned about.

- A crash, kill, power loss or reboot no longer blocks the next launch. The
  app records which background owner process holds the volume. When that
  process ended without finishing its stop (for example a Quit while offline,
  then a restart), every later Start failed with "selected owner unavailable;
  original intent retained, no replacement launch" until the record was
  deleted by hand. Now the next Start, online or offline, proves the old owner
  is gone (its lifetime lock is free and its socket does not answer) and
  starts a new one. A changed setting no longer blocks it either. The
  automatic resume at service start does the same, and it accepts an NFS
  mount record from before a reboot when nothing is mounted at the path now
  (laptop lab 2026-11-12, scenario 5).
- The new owner can also mount again after a reboot. Each JuiceFS mount gets
  a reserved folder (a "generation"). One that was never retired used to
  refuse every new mount ("prior generation unresolved"). Two kinds are now
  retired by themselves, because no process or mount can remain:
  - one whose JuiceFS process was never started. This includes a
    reservation that failed partway (for example its second mount-table
    check timed out), or power loss during it;
  - one from an earlier boot, even if an explicit recovery had started on it.
  A generation holds no data. Unsent writes stay in the upload queue, and
  JuiceFS re-uploads its own staged blocks at the next mount. Nothing is
  retired while anything is mounted under the generations folder.
- Exactly these holds remain, and each says what to do:
  - The old owner's lock is held: the owner is still running, or a recovery
    step is using the lock. Start says to try again in a minute and to
    restart the Mac if it persists.
  - A JuiceFS process was started since this Mac last started, its owner
    died, and the unmount helper could not retire it. That process may still
    be running. Start says to quit JuiceMount and restart the Mac; after the
    restart, Start recovers by itself.
  - An explicit recovery started on a generation since this Mac last
    started. Start says to finish it with `--recover-retained-generation` or
    restart the Mac.
  - Anything is mounted under the generations folder. Start refuses with
    "generation namespace occupied".
- While started offline, cache status no longer reports the whole free disk
  (407 GB in the lab) as the cache size with a budget of 0. With no mounted
  cache, `capacity.cache_capacity_bytes` is 0 ("unknown") and the pinned set is
  not reported over capacity; the menu bar hides its cache bar. The real
  figures return when the volume mounts. A short pin-store error under a
  mounted cache keeps the last verdict instead of clearing it.
- "Pin before travel" is now reliable while the server is reachable. An
  editor pins a project at home; abroad, over Link, it plays and scrubs from
  local disk, also after the app restarts. Three problems are fixed (laptop
  lab, 2026-11-12):
  - Large pins failed and were never retried. A pin read the file through
    FUSE in 128 KiB reads, and JuiceFS saved whole blocks to its cache only
    through a background queue that drops requests when full: 3 of 4 clips
    ended with missing blocks, and the pin downloaded 1.8 times the project.
    Now the app asks the bundled JuiceFS (patch 0026, `-jm11`) to download
    each missing block whole and write it to the cache before it reports
    done; then the app checks the file as before, from local disk. Encrypted
    volumes pin the same way. On a slow or metered link a pin downloads one
    block at a time in the whole app (the pin workers and the pin guard
    together) and waits for reads the editor is waiting for. A failed
    pin is retried after 30 s, then with a doubling wait of at most 30
    minutes; a file that no longer exists is retried 3 times.
  - Ordinary reads evicted pinned blocks, and the app still said "ready".
    JuiceFS now never evicts a pinned block, and it keeps its list of
    pinned blocks on disk, so a restart keeps them. Pinned blocks that a
    failed or canceled pin never downloaded do not stop the cache from
    freeing the rest of its space. Pinned files may use at most 90% of the
    cache; the app grows the cache when the pinned set needs it. A pin
    never fills the disk below the cache's free-space floor: it first evicts
    ordinary cached blocks, and only when none are left does it fail with
    "not enough room on the cache disk for the pinned files; free disk space
    on that disk, or unpin a folder". Unpinning a folder stops its
    downloads at once. Every minute the app checks, without the server,
    that every ready pin is complete and matches the file's length and
    mtime, and fetches it again when it is not; while the server is
    reachable it also checks a few pins a minute against the file's data
    layout, which compaction changes without changing the length or mtime.
    A pin that goes back to the queue keeps its pinned blocks meanwhile.
  - The app showed "0 of 44, 0 bytes" for minutes, then a jump. Now
    `/cache-status` counts the bytes already on disk of files being
    downloaded, and reports the files in progress, the download rate and
    an estimated time left (`prefetching_files`, `rate_bytes_per_sec`,
    `eta_sec`), and the pinned bytes against the limit.
  In the Linux remote lab (2.15 GB project, 3 GiB cache): pinning on lan
  took 4.0–5.5 s with 552 whole-block downloads (before: 8,232 requests).
  After 1.5 GiB of other reads, 0 pinned bytes were lost (before: 503 MB,
  and 13 of 40 project files). Abroad (200 ms, 1% loss), a pinned clip
  played in 1.7–2.0 s with no download (before: 339 s, 123 MB from the
  server), and a scrub took 0.5–2.3 ms per 1 MiB read (before: p95
  7.6–9.8 s). With the link cut, JuiceFS killed and restarted, and the cache
  disk pushed below its free-space floor, JuiceFS still listed all 44
  pinned files as complete with no server, while 66 unpinned blocks were
  evicted, and a new 1.5 GiB pin was refused with nothing downloaded.
  On a Mac laptop with the real app (abroad link, enrolled-Mac login):
  pinning took 66 s with 1.00× download and no failed file (before: 3 of
  4 clips failed, 1.8× download); after 1.5 GiB of other reads all 552
  pinned blocks stayed (before: 31 of 128 lost); pinned clips abroad
  opened in 4–34 ms with 0 downloads; a relaunch abroad kept all 44 pins.
  A relaunch with no connection at all starts offline and still opens
  pinned files: the app's offline reader serves them from the cached
  blocks (all 44 matched the server). Unpinned files then fail with
  "Device not configured".
  A pin that needs a bigger cache now grows it at once (before: up to a
  minute at "pending").
  Field switch: `JM_PIN_WHOLE_BLOCKS=0` returns to the read-through pin and
  unpins every file in JuiceFS once at launch.
- On a slow or distant link, small saves reach the server about 2.5 times
  faster. Before, the app published each saved file through a hidden
  temporary file in its folder: create, write, flush, set the time, then
  rename it to its real name. That cost about 16 metadata round trips per
  file. The kernel holds the folder's lock over 7 of them, so saves into one
  folder reached the server one every 1.6 to 1.9 s at 200 ms, however many
  uploads ran. Now a file of 1 MiB or less under a new name goes to the
  bundled JuiceFS whole (patch 0025, `-jm10`). JuiceFS uploads its bytes,
  then creates the file with its data, time and permissions in one metadata
  transaction: 2 round trips, and one transaction for all the files of a
  folder that are sent together. The name never appears empty or half
  written, an existing name is never replaced (a conflict copy is made, as
  before), and a juicefs or a server without the message makes the app use
  the old way. In the drain lab (200 ms; 200 small files), the files reached
  the server in 147 s in one folder (before: 385 s), 130 s over 10 folders
  (before: 223 s), and 222 s beside a 500 MB file (before: 405 s); with 1%
  loss, 154, 152 and 167 s (before: 395, 236 and 420 s). Round trips per
  file fell from about 28 to 11 to 14. The 500 MB file uploads as before.
  Each file is sent with an inode number the app reserved and recorded
  first, so after a lost reply, a late commit, a crash or a quit the app
  recognises its own file and never makes a conflict copy of it. On macOS
  the app waits out the kernel's few seconds of "no such file" for a name
  it looked up before JuiceFS created it.
  Field switch: `JM_DRAIN_DIRECT_CREATE=0` (the old way for every file).
- On an enrolled Mac, creating a folder over a distant link is instant
  again. The app reserved folder numbers 256 at a time, but the server's
  Redis proxy lets a Mac reserve them only exactly 1024 at a time, so it
  refused every request and each new folder fell back to waiting for the
  server: 6 s on a 200 ms link (measured against a real NAS). The app now
  reserves 1024 at a time.
- On an encrypted volume over a slow or distant link, a slow cold read no
  longer turns into a retry wait. An encrypted volume (one formatted with an
  RSA key) fetches a whole 4 MiB block for any cold read. On a 200 ms link
  with 1% loss, some blocks took 9 to 11 s. The app stopped waiting at 8 s and
  answered "try later" (JUKEBOX), and macOS asked again about 4 s later, so
  those reads took 12.2 s. The app now reads the volume's encryption and block
  size from the volume settings it already loads, and on a slow link gives
  such a read the time a whole block needs at 2 Mbit/s plus 6 round trips: at
  least 8 s, at most 20 s, below macOS's 40 s limit. A 4 MiB block at 200 ms
  gets about 18 s. In the laptop lab with server BBR, the slow scrub reads
  took 9.7 to 10.8 s (before: 10.5 to 12.3 s), scrub p95 went from 12.3 s to
  10.7 s, and no read timed out (before: 4). Unencrypted volumes, and volumes
  whose settings name an algorithm but hold no key, do not change.
  Field switch: `JM_FUSE_UNRANGED_READ_TIMEOUT=0` turns it off.
- On a slow or distant link, small saves (project files and other files of
  1 MiB or less) no longer wait behind a large file's upload inside JuiceFS.
  JuiceFS uploads at most four blocks at a time (`--max-uploads 4`, kept for
  cellular links), and before, every upload waited in one line. While a
  render uploaded in 4 MiB blocks, each small save waited for one of them:
  about 38 s per save in the laptop lab (200 ms, 1% loss, server BBR). The
  bundled JuiceFS (patch 0024, `-jm9`) now keeps two more upload slots
  (one on a metered link) that only the fsync or close of a file of 1 MiB
  or less may use. A large file's blocks still use at most four slots, also
  when JuiceFS uploads them in small pieces on a very slow link, so at most
  2 MiB more is in flight. A save still returns only after its data is on
  the server. In the laptop lab with a 500 MB render draining after reads,
  168 and 169 of 201 saved files reached the server in 10 minutes (before:
  70 and 73), and 34 and 35 in the first 2 minutes (before: 13 and 19). The
  render uploaded as much as before (about 200 MB in those 10 minutes), and
  reads did not change. Small saves now drain at the same rate as with no
  render at all (166 to 168 of 200). The rest of their time is metadata
  round trips, not the upload, so 200 small saves still take about 12
  minutes on that link.
  Field switch: `JM_JFS_SMALL_UPLOADS` (0 to 4; 0 or any other value turns
  the slots off).
- On a slow or distant link, a large file no longer holds back every other
  save. Before, after the app had read any uncached file, a project save
  (`.prproj`, `.drp`) did not reach the server until a large render saved
  beside it had finished uploading: at 0.9 Mbit/s up, a 500 MB render takes
  about 75 minutes. In the laptop lab (200 ms, 1% loss) 2 of 201 saved files
  reached the server in 10 minutes. Now 68 do with server BBR and 64
  without it. With the link class forced to metered (as when macOS marks a
  link costly), 124 do. With small saves only, 166 to 168 of 200 reach it
  after reads (before: 70). Reads are about as fast as before: with server
  BBR the first byte took 2.8 s (was 3.5 s). Without it, it took 7.5 s (was
  7.9 s), and macOS retried 21 slow reads ("timed out"), against 16 before.
  That is one session each, and the upload of the saves likely shared the
  link with those reads. Two causes, both fixed:
  - The first cold reads on a distant link measure under 3 MiB/s, and the app
    then treated the link as "metered" (costly, like cellular). That cut the
    drain to one background slot, and the render's upload held it. A
    distant link now stays "slow" for the drain when its reads are slow;
    `/metrics` shows `network.low_bandwidth`. What the app downloads ahead
    of time on such a link is unchanged: read-ahead, JuiceFS prefetch and
    its upload and download time limits still follow the metered rules
    (`network.read_class`), because a phone hotspot that macOS does not mark
    as costly looks the same. A link stays fully metered when macOS marks it
    expensive or constrained (cellular, a hotspot, Low Data Mode), when it is
    forced, or when a near link reads under 3 MiB/s.
    Field switch: `JM_NET_SLOW_RTT_FLOOR=0` restores the old rule.
  - Small saves now have drain slots of their own: 2 on a metered link,
    1 on a slow link, so they keep draining while a large file uploads. The
    slots are background work: they never refuse a read the editor waits
    for, and they never take the large file's slot. On fast and medium
    links they stay unused. Inside JuiceFS small saves also have upload
    slots of their own now (the entry above).
    Field switch: `JM_DRAIN_SMALL_RESERVE` (0 to 4; 0 turns the slots off).
  - On such a slow, thin link the drain saves its progress in steps of at
    most 60 s of the measured speed (at least 1 MiB), not 16 MiB. On a
    phone hotspot throttled to 128 kbit/s a 16 MiB step would take about
    1050 s, past the 900 s limit after which macOS treats the volume as
    stuck.
- On a slow or distant link, the app no longer sometimes starts offline with an
  empty volume. At startup the app measures the time to connect to the server.
  Above 500 ms it starts offline, which keeps a slow link from blocking the
  start for minutes. Before, it decided on ONE measurement. In the laptop lab
  (200 ms delay, 1% loss) one delayed packet measured 611 ms, and a Mac with no
  saved file list started offline: every file returned "No such file or
  directory". Now a slow first measurement is taken again, up to two more
  times. The app starts online if any measurement is at or under 500 ms. A
  measurement that gets no answer never counts as fast. When the app runs as
  a separate volume owner (JuiceMount Link), there is one measurement only,
  and it starts offline only above 1 s (twice the limit). An offline start with
  no saved file list now says "no saved file list on this Mac yet". After an
  offline start, the file list refreshes as soon as the server is back and
  checked (before: up to 60 s later), and the activity status says "Loading
  the file list" or "Refreshing the file list" until that refresh lands.
  Field switch (unchanged): `JM_BOOT_DEFER_RTT_MS` (`0` turns the slow-start
  rule off).
- On a slow or distant link, the first clip you open in a session no longer
  sometimes takes about 7 s to show its first frame (lab worst case 7.3 s to
  4.5 s). macOS asks for the first two 1 MiB pieces of a file at
  the same time, and before, each request opened the file in JuiceFS on its
  own. macFUSE runs one request of a file at a time, so the second open
  waited behind the first read, timed out after 2 s, and macOS asked again
  about 4 s later. Requests for the same file now share one open. A rename,
  a delete or a remount during that open still makes the later requests open
  the file again, and an open stuck for over 10 s is not shared. On a slow
  link, opening a file for reading may now take up to 4 s (before: 2 s)
  before macOS is told to retry.
- On a slow or distant link, creating a folder no longer freezes the app.
  Before, MKDIR waited for the server. On a link with 200 ms delay that took
  1.0 to 1.2 s in the remote lab. On a Mac in the laptop lab it took 6.0 s: the
  slow-link deadline for a change (2 s) expired, the app answered "try
  again", and macOS waited 4 s before it tried again. Now the app creates
  the folder locally and answers at once (about 2 ms in the lab). The folder
  gets its final file id at once: the app reserves JuiceFS inode numbers
  ahead of time, and the server folder is created with the reserved number.
  The drainer creates folders on the server before the files inside them,
  parents first. A folder that already exists on the server is used as it
  is. A parent that another Mac removed is created again. If the server has
  a file with the folder's name, the folder and everything in it move to
  "<name> (conflict <Mac> <time>)", and `GET /spool` lists the conflict
  (`folder_conflicts`). A folder renamed or removed before it reaches the
  server is renamed or dropped locally, and an empty one never reaches the
  server. Offline, folders wait locally with
  the files. Project rules are unchanged: the drainer checks the project
  lease before it creates a folder. Field switch: `JM_SPOOL_MKDIR=0`. The
  bundled JuiceFS is now build `-jm8`.
- On a slow link, a large saved file no longer waits behind many small ones.
  Before, the drainer took files strictly oldest first, and it waited for a
  free slot for small files even when the slot for large files was idle. In
  the remote lab, a 500 MB file saved after 200 small files sent nothing for
  390 s. Now the drainer sends both at once: on a 200 ms link without loss,
  the 500 MB file reached the server in 204 s (before: not done in 600 s),
  and everything was there in 463 s.
- On a slow link, a large file uploads faster. The drainer now confirms the
  upload every 16 MiB (before: every 2 MiB). Each confirmation waits for
  every upload in flight, so 2 MiB allowed only one 4 MiB block at a time.
  16 MiB keeps the four parallel uploads busy. On a 200 ms link with 1%
  loss, the upload rate went from 0.6 to 2.7 Mbit/s. `JM_DRAIN_SYNC_BYTES`
  still overrides it, now up to 64 MiB.
- A mount check that stops answering no longer pauses uploads for good.
  Before, one `statfs` call that never returned held the only check slot,
  and the drainer stayed paused with no sign. Now a new check starts after
  30 s (at most 4 stuck at once), checks that arrive together share one
  answer, and after 2 minutes paused `GET /spool` shows `drain_paused`.
- Each saved file reaches the server with 2 fewer Redis round trips: the
  JuiceFS rename that publishes it now takes 3 round trips instead of 5.

- On a slow or distant link, the first frame of a clip that is not cached,
  and each jump while scrubbing it, arrive much sooner, and read-ahead no
  longer holds up the reads the editor waits for. A "demand read" is a read
  that an application is waiting for. Three changes:
  - JuiceFS (bundled, now `-jm7`): a read that misses the cache fetches the
    1 MiB around it as four 256 KiB requests that run at the same time, and
    serves the rest of that 1 MiB from memory. Before, macOS sent the 1 MiB
    as eight 128 KiB reads, one after another, each its own request, and each
    also started a download of the whole 4 MiB block. A jump now costs about
    one request instead of eight, and fetches about the bytes it needs
    instead of about seven times as many. A block that is read all the way
    through still goes to the local cache. Encrypted volumes are unchanged:
    they must fetch whole blocks.
  - Read-ahead can no longer use the slots that demand reads need. Before,
    on a slow link both shared one limit of 8 concurrent file reads, so a
    read the editor waited for could be refused while read-ahead held the
    slots. macOS then waited up to 30 s before it asked again.
  - When read-ahead blocks take longer than 8 s, or two reads the editor
    waits for take over 3 s for 256 KiB within a minute (for example 200 ms
    delay and 1% loss without server BBR), a scrub gets no read-ahead for a
    minute, and read-ahead waits until the reads the editor waits for have
    finished. A retry of a
    read that is still in progress joins it for up to 150 s (before: 24 s),
    instead of starting a second read of the same bytes.
  - Read-ahead reads a block in 1 MiB pieces and lets the editor's reads go
    first between pieces, for at most 8 s each time, and without holding a
    file-read slot while it waits. macOS runs one read of a file at a time, so before,
    a jump in a clip could wait 5 to 6 s behind a 4 MiB read-ahead of that
    same clip.
- `JM_READ_TIMELINE=1` (a lab switch) logs every step of each read: the NFS
  read, the file-read slot, the JuiceFS request with its first byte, and
  read-ahead. Without it, the app logs these steps at Debug level only.
- On a lossy but working link, the volume no longer goes offline by mistake.
  Before, one failed connection check marked the server unreachable. On a
  link with 200 ms delay and 1% packet loss, one lost packet was enough, so
  the volume went offline 38 times in 80 minutes. Each time, files that were
  not pinned or cached returned "Device not configured" (ENXIO), and an editor
  such as Premiere or Resolve could mark media offline. Now the app needs two
  failed checks in a row, gives each check time for one lost packet on a
  distant link, and treats any recent reply from the server as proof that the
  link works. A reply counts only if it came back within 2 s, so a link too
  slow to use still goes offline. A link that is really down still goes
  offline in 4 to 8 s on a local network (before: about 3 s) and 6 to 10 s on
  a distant one. When the offline mode refuses a file, the app now writes one
  line per 10 s to the normal log with the reason, and a summary line when
  the volume comes back online.
- Built with Go 1.26.11, which fixes a net/http vulnerability (GO-2026-6859).
- Over a slow or distant link, a file that is not in the local cache starts
  to play or open sooner. JuiceFS stores files in 4 MiB blocks. Before, the
  first read of a block waited until the whole block had downloaded. Now a
  small first read fetches only the bytes it needs, and the rest of the block
  downloads in the background into the cache. This applies when JuiceFS
  prefetch is on (every link class except metered) and the volume is not
  encrypted.
- On an encrypted volume, a small read inside a block now downloads that
  block once. Before, it downloaded the block twice: an encrypted object
  must be fetched whole to be decrypted, so the partial read fetched the
  block, and the background fill fetched it again.
- On a slow or distant link, a long file read that is not in the cache uses
  more of the link. Before, the app fetched about one 4 MiB block ahead at a
  time, so most of each block's request time left the link idle. Now it
  fetches up to three whole blocks ahead in parallel, keeps a window of six
  blocks (24 MiB) ahead of the reader, and never fetches a block twice. In a
  simulation of a 200 ms, 30 Mbit/s link, a cold sequential read went from
  about 11 to about 25 Mbit/s. The app still keeps half of its concurrent
  file reads and bulk-read slots for what you open, and leaves room for
  uploads and the background cache warmers, so they are not held behind the
  prefetch. Short reads (Finder previews) still do not start it, and it stops
  when the reader stops or seeks, at the end of the file, and when the link
  becomes metered. Metered (cellular) links and fast or LAN links behave as
  before.
- Saving many small files over a distant link is about twice as fast. Each
  change to the folder tree is a Redis transaction, and JuiceFS waited for a
  separate reply to every WATCH (the command that makes a transaction fail if
  another client changes the same data first) and to a final UNWATCH. Now
  each WATCH travels with the read that follows it, and the needless UNWATCH
  is not sent. Creating a small file and committing its data on close takes
  4 round trips to Redis instead of 12. In the remote lab, writing a 64 KiB
  file took 1.8 s instead of 3.4 s at 200 ms round-trip time, and 0.17 s
  instead of 0.36 s at 20 ms. Transactions watch, read and write the same
  keys as before. The bundled JuiceFS is now build `-jm5`.

- On a slow or distant link, the bytes you are waiting for now come first.
  Before, a read of a clip that was not cached often waited for a whole 4 MiB
  block: the second read in a block joined the background download of that
  block, and the app's own read-ahead started several more blocks after a
  single 1 MB scrub read. On a lossy link one block takes about 50 s, so the
  app's 8 s read limit expired and the Mac retried, and each retry started
  another read. Now, on a slow or metered link:
  - a small read fetches its own bytes unless the block download is nearly
    done, up to a quarter block of such reads per download;
  - the JuiceFS prefetcher waits (at most 10 s) while reads of other blocks
    are in flight, and the app's read-ahead waits (at most 8 s) while a read
    you are waiting for is in flight;
  - read-ahead starts with one block in flight and grows as you keep reading
    in order, and it claims nothing for a position you have left;
  - a retry joins the read that is still running for the same bytes of the
    same file instead of starting another one. A finished read is never kept
    for later reads.

  In the remote lab at 200 ms with 1% loss, a random 1 MiB read took 8.0 s
  (p50) and 10.6 s (p95) instead of 36 s and 57 s. Without loss, the p95 went
  from 3.8 s to 1.9 s, and a cold sequential read went from 8.95 to
  8.65 Mbit/s. The time to the first byte did not change in the lab (2.2 s,
  mostly metadata round trips); the lab has no NFS layer, so the Mac must
  confirm the first-byte fix. Limits: the JuiceFS part is chosen when the
  volume mounts, so a volume mounted on a fast link keeps the old behavior
  after the Mac moves to a slow link (and the reverse) until the next mount.
  Encrypted volumes still download whole blocks; only the app's read-ahead
  rules apply to them. Fast and medium links behave as before. Field
  switches: `JM_JFS_DEMAND_FIRST=0`, `JM_DEMAND_FIRST=0`,
  `JM_FUSE_READ_JOIN=0`. The bundled JuiceFS is now build `-jm6`.

### Server

- The Manager's Compact sweep (`juicefs gc --compact`) is now on by default,
  weekly on Sunday at 03:00. Since the app stopped repacking on read away
  from the NAS (patch 0036), nothing repacked a teammate's file that was
  saved in many small pieces unless a Mac near the NAS read it. The sweep
  repacks on the NAS, next to the data, and sends nothing over the
  internet. It applies to new installs and to installs that never saved a
  Compact choice; a saved choice (Off or another cadence) always wins.
  Times are in the Manager's zone: UTC unless `TZ` is set in `server/.env`
  (now passed to the Manager; an unknown zone is logged at start); the
  Maintenance tab shows the next run in the browser's time. Scheduled GC,
  FSCK and Compact never run at once, also when they fire on the same
  minute: a sweep that finds another one running waits for it (at most 6
  hours, then skips and records the skip). A run missed while the Manager is
  down is not made up.
  **Upgrading:** before this version the tab showed Compact as Off without
  saving a choice. If Compact showed Off and you want it off, choose Off
  again after the upgrade.
  **Cost:** after a sweep, each Mac away from the NAS downloads again, once,
  the repacked parts of files it had cached or pinned. The first sweep
  repacks everything stored in pieces so far (captures and growing files,
  renders, files edited in place) and can take hours; for a big pinned
  folder of such files the re-download can be large. Files written in one
  go are not touched. `GET /api/maintenance/compact-meta/estimate` counts,
  read-only, what the next sweep would repack and how many bytes; on a lab
  volume it predicted 7 parts and 306,184,192 bytes, and the sweep repacked
  exactly those 7 (and left 2 files in three 1 MiB pieces alone, as JuiceFS
  does). In the Linux remote lab (6 files of 48 MiB in
  48 pieces each, 2 files written in one piece) the sweep took 1.3 s, moved
  304 MB in and 317 MB out of the object store and 0 bytes over the WAN,
  and every file read back correct; a remote client that had all 8 files
  cached then downloaded 302 MB (the 6 repacked files) and nothing for the
  2 others. A second sweep with nothing to repack took 0.7 s.
- New installs made by `juicemount-setup` give each approved Mac its own
  object-store key, and a revoke removes that key within about 3 seconds.
  Setup writes both switches, a key admin secret and the `per-mac` profile
  into the new `.env`, so `minio-keyd` starts with the stack. Existing stacks
  are unchanged until switched on by hand (`server/COMPOSE-ROLLOUT.md`,
  "Per-Mac object keys", now with the full order and a rollback per step).
- `minio-keyd` no longer slows down by one object-store call per Mac on
  every cycle: it reads a new key's details at once and a known key's again
  every 30 seconds. In the lab, with 20 Macs, an approve took 5.1 s (p95)
  before and 2.9 s after; a revoke took effect in 4.9 s before and 2.7 s
  after.
- `minio-keyd` recreates its `results/` folder when it disappears while it
  runs. Before, every new key was removed again as undeliverable until keyd
  restarted.
- `test/per-mac-keys-lab.sh` runs the per-Mac key checks against the pinned
  object-store image, the real `minio-keys` and `minio-keyd`, and the
  Manager's principal store.

- Revoking a Mac that holds the shared storage key (`jm-client`) now needs a
  confirmation: `POST /api/principals/revoke` with `"confirm_shared_key":
  true`. Without it the Manager changes nothing and answers 409 with
  `confirm_required` and the warning. The Principals page asks before it
  sends the confirmation. Rejecting a pending request, and revoking a Mac
  with its own per-Mac key, are unchanged. See "Rotating the shared object
  key" in `server/COMPOSE-ROLLOUT.md`, and `test/shared-key-lab.sh`.
- Server images are built with Go 1.26.11 (net/http fix GO-2026-6859).
- The Manager image ships the same JuiceFS build (`-jm6`). The Manager still
  accepts `-jm3` or later.
- New opt-in file `server/docker-compose.tcp-bbr.yml`: the object store and
  the Redis proxy send with TCP BBR instead of cubic. Downloads to a Mac on a
  distant link that loses packets become much faster. Nothing changes on a
  LAN, for uploads from a Mac (macOS has no BBR), or for the host's own
  settings. Use it only on a kernel that has BBR (`modinfo tcp_bbr`
  succeeds): on a kernel without it, Docker refuses to start the object
  store and the proxy. The setup command refuses the file on such a kernel.
  See "Faster downloads to remote Macs" in `server/INSTALL-TrueNAS.md`.

### Server: Link

- Link now starts when the NAS has no internet. Before, a NAS that booted
  before its router had a WAN link (for example after a power cut) had no
  Link until the internet came back. Macs at home that reach the NAS through
  Link lost access too. The cause: Headscale, Link's control server, must
  load a relay (DERP) map before it serves. The Manager's generated config
  told it to download Tailscale's public map, and Headscale exits when that
  download fails. Clearing `HEADSCALE_DERP_URLS` did not remove it.
- Now the Manager downloads the map itself and keeps it in
  `/data/headscale/derpmap.yaml`. Headscale reads only that file. Without
  internet, the Manager uses the copy from its last download, or on a first
  start the copy built into the Manager. It downloads the map again every
  minute until that works, then every hour. Headscale reads the file again
  every 5 minutes. With internet, the public relays are used as before.
- On start, the Manager rewrites the relay section of an existing
  `/data/headscale/config.yaml` only if it is exactly what an older Manager
  generated. A relay section you edited stays as it is.
  If you edited that section and it still lists a map URL, the Manager logs
  that Headscale will not start without internet, and how to fix it.
- New setting `JM_NET_DERP_MAP_URL` (in `server/docker-compose.link.yml`).
  Unset: Tailscale's public relays, as before. An https URL: only the relays
  in the DERP map at that URL, such as your own relay's; the public relays
  are not used, and a saved copy of the public map is not reused for it.
  Plain http needs `JM_NET_DERP_MAP_ALLOW_HTTP=1`, because anyone on the path
  could add relays. Any other value stops Link with an error in the Link
  status. `off`: no downloaded map; list your own map file in `config.yaml`
  (`derp.paths`) or `HEADSCALE_DERP_PATHS`. With `off` and no other map, Link
  stops with an error that says so.
- If you go back to an older Manager after this one, it keeps
  `derpmap.yaml` as last written and never updates it.
- The NAS node now runs in its own container, `juicemount-link`, with host
  networking. The NAS node is the Link member that Macs reach the NAS
  through. Before, it ran inside the Manager's container, behind Docker's
  NAT and then the router's NAT. There it could not ask the router for a
  port (NAT-PMP, UPnP, PCP), usually had no IPv6, and told other nodes only
  its container address. Result: a Mac at home could not reach it while the
  internet (and so the relay) was down, and paths from away fell back to the
  relay more often. Now it sits on the NAS's LAN: it maps a port on a router
  that allows it, uses IPv6, and tells other nodes the NAS's LAN address.
  The Manager, Headscale and every other service stay on the bridge network.
- The node container gets only what it needs: no Linux capabilities, a
  read-only root, userspace networking (no TUN device), its identity in its
  own volume (`juicemount-link-state`). It reaches the Redis proxy and the
  object store at the ports this host publishes on 127.0.0.1 (30179, 30151),
  and Headscale at 127.0.0.1:30193. It reaches the Manager only through two
  Unix sockets in the volume `juicemount-link-run`, which only the Manager
  and the node container mount. On the control socket the Manager mints the
  node's keys, tags it, approves its route, keeps a copy of its identity and
  reports its state in `GET /api/net/link`. Only the node uses it: nothing a
  Mac sends over Link reaches it. The Manager acts there only on the NAS
  node's own node key (the one in its copy of the identity, or a node with
  the NAS node's name that registered with a key it minted), and keeps at
  most one unused key outstanding. A posted identity must be a valid tsnet
  state file of that node. Requests to the Manager's port 30190 over Link
  go through the relay socket, which serves only the Manager's own API, so
  the Manager still sees each Mac's own tailnet address. The node restarts
  after a failure with the same backoff as before (1 s, doubling to 60 s).
- The Manager image is built without Tailscale's peer API server
  (`ts_omit_peerapiserver`). In userspace networking it listened on every
  host address; with host networking that would be the NAS's LAN. Link does
  not use it.
- `server/docker-compose.link.yml` sets `JM_NET_NAS_NODE=container` and adds
  the `juicemount-link` service. It no longer publishes UDP 41641: the node
  binds `JM_NET_NAS_UDP_PORT` (default 41641) on the host itself. If another
  program (for example a Tailscale install on the NAS) holds that port, the
  node uses a random port, and a router forward to 41641 then does not reach
  it: set `JM_NET_NAS_UDP_PORT` to a free port and forward that one.
  `JM_NET_NAS_NODE=on` still runs the node inside the Manager.
- The NAS node no longer sends logs to Tailscale's log server
  (`TS_NO_LOGS_NO_SUPPORT` on the node container and, in the overlay, on the
  Manager).
- With Headscale's own TLS (`JM_NET_TLS_CERT`), the node dials
  `JM_NET_SERVER_URL`, which needs hairpin NAT or a local DNS entry, as
  before. To avoid both, set `JM_NET_NAS_CONTROL_URL` to that URL and add
  `extra_hosts: ["<public-name>:127.0.0.1"]` to `juicemount-link`.
- In the Link lab (`test/link-lab`), with the node container: a Mac at home
  connects directly while the home has no internet; a Mac away connects
  directly through NAT-PMP port mapping with hard NAT at both ends.
  Details in the lab README.

### Upgrading to the Link node container

- An install with Link on moves to the new layout without pairing any Mac
  again. Update the overlay file with the rest of the release and run
  `docker compose -f server/docker-compose.yml -f server/docker-compose.link.yml up -d`
  (on a setup-made install, copy the new overlay into
  `<data>/compose/overlays/` and run `<data>/compose/jm-compose up -d`; on
  TrueNAS, render with `config` and paste). On its first start the node
  container takes the NAS node's identity (`/data/headscale/nas-node/tailscaled.state`)
  from the Manager over the socket. The node keeps its node key and tailnet
  address. The Manager keeps a copy, and the node container sends it the
  identity again whenever it changes, so the copy stays current also on an
  install that started with the node container.
- To go back: put back the previous overlay (or set `JM_NET_NAS_NODE=on`,
  publish `${JM_NET_NAS_UDP_PORT:-41641}:${JM_NET_NAS_UDP_PORT:-41641}/udp`
  on the Manager again and remove `juicemount-link`), stop `juicemount-link`
  first, then recreate the Manager. The Manager's node starts from its copy
  of the identity, so it is the same node. The volumes
  `juicemount-link-state` and `juicemount-link-run` can stay.
- Never run both: they hold the same identity. A Manager with
  `JM_NET_NAS_NODE=on` that still shares `juicemount-link-run` with a node
  container tells it to stop its node, and does not start its own node
  while that container still calls it (`GET /api/net/link` says why). With
  the previous overlay (no shared volume), the Manager waits up to 2 minutes
  50 seconds after the node container's last report, unless it stopped
  cleanly. That wait needs this release or later: an older Manager image
  does not check, so with an older image always stop and remove
  `juicemount-link` first. A node container that has not reached the Manager for 2 minutes
  stops its node. `docker compose up` with the previous overlay leaves the
  container running: remove it (`docker compose rm -sf juicemount-link`
  before switching, or `up -d --remove-orphans`).

## 0.5.1 — 2026-11-07 (build 38)

A reliability update to 0.5.0, with a security fix in the Redis proxy, the
first part of Teams (off until you add a person) and changes to JuiceMount
Link. Update checks remain manual through **Check for Updates…** in the app.
Read the **Upgrading** sections at the end before updating the server, Link
or farm workers.

### App and Link

- Starting the mount after updating the app works when the previous version's
  mount was stopped cleanly. Before, the new build refused the old build's
  stopped owner record, so Start failed after an upgrade. A previous owner that
  is still running, or whose stop cannot be proven, is still refused.
- A mount started by the volume owner now uses this Mac's own object-store key.
  Before, the key was dropped at that step, so the mount used whatever
  object-store credentials it inherited instead of this Mac's key.
- Over JuiceMount Link's adaptive path, a Redis reply that stops partway
  through no longer hangs the mount. The response watchdog now stays armed until the whole reply
  has arrived, so a stalled connection is closed after 2 seconds without
  progress and reconnects. Before, the first byte of a reply disarmed it, and a
  stall mid-reply could leave Finder waiting indefinitely. Waiting for a slow
  reader on the Mac does not count as a stall.
- A file whose stored name differs from the requested name only in Unicode
  normalization (for example an accented name created on another system in a
  different form) now opens instead of reporting that it does not exist.
  Stored names are never changed. If two names in a folder match the same
  canonical form, or the local view of the folder is incomplete, no match is
  guessed and the lookup reports the file missing as before.
- Support commands for a mount left behind after its processes stopped (issue
  #4), run from a standalone build and never as root:
  `--unmount-operation-status` reads the eject helper's progress for an
  unmount without changing anything. `--recover-retained-generation` runs that
  mount's ordinary retirement; with `--withdraw` it withdraws it instead, and
  `--eject-now` ejects it, but only after a withdrawal has completed. It works only on an isolated test install (`JM_APP_ISOLATION`), only
  after the owner and its NFS export are proven gone, and leaves queued saves
  and local databases in place. Ordinary installs are unchanged, and packaged
  recovery acceptance remains open.
- Handing a resident file's cached blocks over for upload now rereads any block
  written in the last two seconds and checks it against its recorded hash.
  Before, an in-place edit that kept the file's size and timestamp, and landed
  in the same timestamp tick as the block's last change, could hand over bytes
  that no longer matched the hash. Older blocks keep the metadata check.
- A rename, delete or file creation that the Mac sent again because the
  mount was busy, for example during a large copy onto it, no longer loses
  data. The first request had already finished, and running it a second time
  could discard a just-copied file's not-yet-uploaded bytes and leave its
  name reporting an I/O error while Finder showed no error, delete or empty
  a file another app had just put at that name, or replace a moved file with
  a new one. A resent request that already finished is now answered as the
  success it was, once, for up to 40 seconds, without running it again. The
  Mac cannot tell a resend from an identical new request within that time,
  so such a request is also answered without running; repeat it if needed.
  A rename of a missing source no longer touches the destination.
- A folder the Mac had listed only in part now lists again until it is
  complete. Before, a listing cut short by a slow reply (most often on a slow
  or metered link), or a folder the Mac knew only from a file it had opened,
  created or renamed there, could stay short of files until the server
  reported a change in that folder or the daily rescan ran. Retries back off,
  and a stuck one no longer holds up other folders. On a slow link a folder
  of a few dozen files also lists completely now: before, time spent waiting
  its turn counted against the listing's own time limit, so every attempt ran
  out.

### Server

- The object store image is now SILO (`pgsty/silo`, multi-arch, pinned by
  digest), a maintained community fork of MinIO. The `minio/minio` image that
  0.5.0 pinned can no longer be pulled, so fresh installs failed. SILO keeps
  the S3 API, the `MINIO_*` settings, `mc` and the on-disk format: an existing
  server keeps its bucket data, and the service is still named `minio`.
- Restarting the metadata Redis no longer loses recent file changes. Redis
  rebuilds its data at start by replaying its append-only file. In 0.5.0 the
  Redis ACL made it refuse every replayed transaction, and JuiceFS writes
  almost all file metadata in transactions. So each restart of Redis (a
  container recreate, a server update or a NAS reboot) dropped the file
  changes made since Redis last compacted that file: new and renamed files
  could disappear or point at missing data. Redis logged each refusal as
  `CRITICAL ... AOF-loading-client: '-NOPERM ACLs rules changed`. The fix is
  one line in `server/redis.acl`: the `default` user stays off, so nobody
  can log in as it and unauthenticated clients are still refused, but it now
  holds the permissions the replay needs. Transactions were not the only
  loss: Redis records JuiceFS's switch to its database inside a transaction,
  so after a refused one, plain writes could replay into the wrong database.
  Update a 0.5.0 server only in the order under **Upgrading the Redis proxy
  and Manager** below: in the wrong order, the update itself can corrupt
  the folder tree.
- Server scripts that recreate Redis first make it rewrite its append-only
  file, and stop before anything stops if that rewrite does not finish. So
  the restart replays no transaction that an earlier start refused. A
  release rollout does not restart Redis. But while the running Redis still
  has the 0.5.0 ACL, the rollout makes Redis rewrite the file while it keeps
  running, so a later NAS reboot is safe too. Before such a rewrite, the
  scripts ask you to confirm that you copied Redis's data folder.
- The object store image is now SILO (`pgsty/silo`, multi-arch, pinned by
  digest), a maintained community fork of MinIO. The `minio/minio` image that
  0.5.0 pinned can no longer be pulled, so fresh installs failed. SILO keeps
  the S3 API, the `MINIO_*` settings, `mc` and the on-disk format: an existing
  server keeps its bucket data, and the service is still named `minio`.
- A Manager migration or backup with **Preserve folder structure** off no
  longer copies sibling folders whose names start with the source folder's
  name (for example `photos-old/` next to `photos/`) into folders next to the
  destination. Both settings copy the source folder's contents into the
  destination, as before.
- The Manager keeps every path it works on inside the volume or inside the
  configured source folders, also when the volume holds symlinks that Macs
  wrote. Folder browsing, previews, migrations and backups, schedules,
  permission fixes and the trash all check a path the way the kernel will
  open it, and refuse a path that leads outside. Details are in this
  repository's GitHub security advisories.
- Migrations and backups run the JuiceFS copy confined to the folders they
  copy between. The Manager image ships a JuiceFS build (`-jm3`) whose local
  folder backend cannot open anything outside the folder it was given.
  Symlinks are copied as symlinks only into the volume. A symlink that cannot
  be followed inside the folder being copied (for example an absolute macOS
  path such as `/Volumes/Media/clip.mov`) is skipped, and the job reports how
  many it skipped and names the first few. Before, such a link could make a
  backup copy files from outside the volume, or fail the whole job.
- A migration into the volume stays inside the projects it has checked out.
  Before, a symlink in one project could lead the copy into another project
  without that project's lease. Now such a write is refused and the job
  fails. A symlink whose target leaves its project is not copied: it is
  skipped and reported like the other skipped links. A destination that
  leads into another project through a symlink is refused. A symlink at the
  project level itself, or above it, is neither followed nor copied.
  Symlinks that stay inside one project work as before. A migration into
  the volume now needs the JuiceFS build the Manager image ships (`-jm3`);
  with any other `juicefs` it is refused. Details are in this repository's
  GitHub security advisories.
- A sync request with an unknown direction is refused. Before, a request
  naming a saved destination skipped the source check.
- These checks need Linux 5.6 or later, and a Docker seccomp profile that
  allows `openat2` (Docker 20.10 or later). On an older kernel or profile,
  every migration or backup between local folders fails with a message
  saying so, and none runs unconfined.
- A fresh server install creates the `zpool` bucket before it sets up the
  object-store users. Before, setup used the restricted format key, which
  cannot create buckets, so a first install failed. An existing bucket and its
  data are left as they are, and setup stops unless the object store confirms
  the bucket.
- The Redis proxy applies tightened checks to records that the server's own
  background cleanup acts on. JuiceFS clients on Macs and farm workers write
  these records as before. The details are in this
  repository's GitHub security advisories.
- Approving, revoking or forgetting a Mac, and changing people or grants, now
  either takes effect everywhere or nowhere. The Manager writes the Redis
  proxy's login table first and its own record second. Before, if the second
  write failed (for example on a full disk), the change was reported as failed
  but the proxy already enforced it: a revoked Mac was locked out while the
  Manager still showed it approved, or the reverse. Now the proxy's table is
  put back and the proxy is not told to reload.

### JuiceFarm and Manager

- Experimental smart folders, off by default (`JM_SMART_FOLDERS=on` to try
  them): the Manager keeps a top-level **Recents** folder
  (`JM_SMART_FOLDERS_ROOT`) with one view per top-level folder of the volume,
  each listing that folder's most recently changed files as links. Every Mac
  and every app's file picker sees the same views. The feature never deletes,
  overwrites or adopts your files, respects project leases, and turns itself
  off rather than stopping the Manager if it fails.
- The first successful **Test Connection** of an SFTP destination stores the
  server's host key. Later connections must present the same key, or they stop
  before any password or key is sent. Sync jobs use the stored key and refuse
  to run until the destination has been tested once. Editing a destination
  keeps its key while the host and port are unchanged.
- A farm worker that was partitioned past its claim lease, reaped, and replaced
  can no longer publish a legacy job's outcome, dispatch, or acknowledgement
  over the worker that now owns the job. The reaper also waits for the legacy
  delivery lease instead of releasing a claim as soon as a heartbeat lapses.
- A legacy job claimed while the claim's reply was lost (a dropped
  connection, a Redis restart, or a client retry after a timeout) is returned
  by the worker's next claim, or put back in its queue if the worker has
  stopped claiming (disabled, paused, draining, or waiting on the storage
  permit). Before, it stayed queued in that worker's processing list, run by
  no one, until the worker exited. The fix runs in each worker's own claim, so
  every jmfarm worker must be upgraded to get it.
- A legacy job claimed for a worker that never learned of the claim (a claim
  request that reached Redis late, after the worker had moved on) is put back
  in its queue once it has waited a minute unstarted, even while that worker
  is alive and working on something else. Before, it waited in that worker's
  processing list until the worker exited. A worker that starts the job at the
  same moment either keeps it or is refused the start, so the job runs once.
- A worker whose request to put a job back in its queue was retried after a
  lost reply no longer stops as if it had lost the job. The retry now reports
  that the first request succeeded. This runs in the worker's own request, so
  an un-upgraded worker still stops.
- A worker retries a transient Redis fault while publishing a job's outcome. If
  the outcome still cannot be published, the worker stops so another worker
  recovers the job, instead of leaving it shown as running.
- Legacy job records no longer expire while queued or running. The 7-day
  retention starts when a job finishes or is dispatched.
- The job-index cleanup now walks the whole index from a shared cursor, runs
  from the workers as well as the Manager status page, sweeps at most once per
  15 seconds across the farm, and skips index entries that are not job records.
- Known limit: a queued or running legacy record whose job is no longer in any
  queue or worker receipt now stays in the jobs list until it is removed by
  hand. Before, it expired 7 days after it was queued.
- A poster, filmstrip, or waveform that could not be written because the
  derivative storage was full, read-only, or unmounted is retried. Before, it
  was recorded as a failure for the build, so the retry skipped the file as
  done and the preview stayed missing until the next farm update. A fault
  that has not cleared after three tries over 6 hours
  (`JM_FARM_BLOB_RETRY_WINDOW_SEC`; permission faults count as faults that may
  clear), a broken derivative folder (a symlink or a file where a folder
  belongs), and media that ffmpeg cannot decode are
  recorded as failed and tried again only after the next farm update.
- A worker's claim poll inspects at most 64 queued jobs per queue and continues
  where it stopped on the next poll, so an idle worker behind a large backlog
  meant for another GPU no longer holds the shared Redis for up to 0.3 s on
  every poll. Each poll also checks up to 64 jobs queued since the worker's
  last poll, after older jobs, so new work behind such a backlog is claimed
  within a poll or two once the worker is polling. An idle worker polls less
  often, up to every 2 seconds, so new work can wait up to that long, and it
  walks a backlog it cannot serve at up to 4 polls a second; a claim speeds it
  up again. Claiming a job found deep in a long queue costs more than a poll:
  up to about 2 ms in the middle of 100,000 jobs.
- The backend storage permit is timed by the Redis clock. A server whose clock
  ran a few seconds ahead of Redis blocked every render claim.
- A directory job replayed after a worker crash queues every file it finds. A
  file added between the crash and the replay could be left without a job.
- The watch backstop finds a folder copied to the top of the volume with its
  original dates (rsync -a, cp -p, Finder), and looks back up to 2 minutes
  before its cursor (`JM_FARM_WATCH_BACKSTOP_SKEW_SEC`) to catch files from
  editors whose clocks are behind the farm's. A change just before a scan can
  start one extra catch-up pass, which finds its previews current. To keep it
  to one, the look-back never reaches before the previous catch-up pass: with
  the default 15-minute interval that is the full 2 minutes, but when the
  backstop scans again soon after a catch-up pass (a restarted farm, or a short
  `JM_FARM_WATCH_BACKSTOP_SEC`) it can be shorter.

### Teams: people, write grants and the audit log

- Teams is in this release and stays off until you add the first person on
  the Manager's **People and access** page: until then every Mac writes
  everywhere and nothing is logged (unless `JM_AUDIT=on`), as in 0.5.0. This
  first version has two limits. Grants limit writing only: every Mac on the
  volume can still read every folder, granted or not. And while grants are in
  force, quotas work only on project folders and below (see the quotas entry
  below).
- The Manager has people (**People and access**). Each Mac belongs to one
  person. A person with access "all" writes everywhere; the first folder you
  grant limits that person to granted client folders or projects, in every
  proxy mode, also passthrough. Refused writes fail on the Mac as read-only.
- Once any grant exists, grants are in force: a Mac that belongs to no person
  (a new or auto-approved Mac, or the Macs of a person you removed) can read
  but not write until you assign it. Removing the last limited person does
  not lift this; **Let Macs with no person write again** on the People page
  does. A Mac that enrolls as a rotated copy of another Mac gets that Mac's
  person when you approve or confirm it, never from the auto-approve window.
- A limited person can no longer write into, change, or restore a file
  deleted from a project they have no grant on, can no longer remove the
  quota of a folder above their projects, and can no longer change another
  project's quota usage or folder statistics, also not inside a transaction
  that writes their own files (that let them make another project refuse
  every new file with "disk quota exceeded").
- Quotas and grants: quotas on project folders and below work as before.
  Quotas above the project folders (on the volume or on a client folder
  such as `/Clients`) are not supported while per-person grants are in
  force: such a quota adds up every project below it, so a limited person's
  Mac could not report its usage without being able to change it for the
  other projects. The Manager does not put grants in force while one exists
  and says which and how to remove it (`juicefs quota delete <META-URL>
  --path /Clients`), and it cannot put grants in force without a metadata
  URL to check with. While grants are in force the proxy refuses to create
  one, including through the admin's juicefs, and refuses writing the quota
  hashes as a whole; the admin's raw maintenance commands that name no key
  (FLUSHDB, SWAPDB, scripts) can still rewrite them, as any key. The
  Manager reads the project depth the proxy uses. If one exists anyway
  (made directly in Redis), the People page names it: until it is removed,
  the quota usage of limited people's writes does not update, because
  JuiceFS sends all quotas in one update and the proxy refuses it. Before, a limited person could add or
  subtract any amount to such a quota's usage, which made every other
  project in the folder refuse new files or lifted the folder's quota.
- No writer but the background jobs can store a value other than a whole
  number in the folder statistics or quota usage (for example with
  HINCRBYFLOAT), with or without people, in every proxy mode. One such value
  stopped every JuiceFS client that started afterwards from loading quotas,
  so no quota was enforced, and made the running clients count other
  folders' usage several times.
- The Redis proxy keeps a hash-chained audit log of who changed what in
  `respproxy/audit` beside the principals file. It starts when the first
  person is added (`JM_AUDIT=on` logs from the start, `off` never) and keeps
  at most 2 GB and 400 days (`JM_AUDIT_RETAIN_MB`, `JM_AUDIT_RETAIN_DAYS`;
  the oldest segments are removed with a record that keeps the chain
  verifiable). While grants are in force, a Mac's change reaches Redis only
  after its record is on disk, and Mac writes are refused when the log cannot
  write (a full disk, for example); the People page says so and why. On this
  test machine that wait added about 1.3 ms to a create. Content writes are
  summarized per file and 10 seconds and are not waited for. Refused writes
  are logged one by one up to 20 per Mac and minute, and after that the first
  refusal in each project (up to 64 more), and counted per project after
  that, so a Mac retrying a refused write in a loop cannot push the history
  out through the size limit, nor hide an attempt on another project behind
  it. A change with very many entries (a transaction that adds thousands of
  names) lists its first entries (at most 256, and at most 1 MB in all), how
  many it leaves out, and a SHA-256 of the change's commands as the Mac sent
  them, which matches a capture of its traffic (and Redis's AOF when every
  command of the change wrote something). The log never
  writes a line longer than 4 MB; one longer line once made the whole log
  unreadable. A log that fills its disk past its size limit
  removes its oldest segments and recovers; under the limit it stays failed
  and the People page says to free space or lower the limit.
- A volume with no person writes nothing for the log, not even its health
  file, as before.
- The Manager checks the log every minute and records its head in its own
  state (`audit-anchors.json`), so a rewritten log, one cut back to before
  the last check, or a removed audit directory is reported. It also checks
  every retention record against the size and age limits: a cut of the oldest
  records that the limits do not explain is reported, and a retention that
  removes records less than a week old is a warning (a flood of records, or
  a size limit too small for the volume), as is a size limit that, at the
  rate the log grows, will keep less than a week. A log the Manager cannot
  read in two checks in a row is reported until a read succeeds; before, its
  check stopped there and the page said the chain was fine. The full read
  the check sometimes needs no longer holds up the People page, and a
  failure of that read is reported as such, not as removed records. What it cannot catch: records
  written after the last check can be cut unnoticed, a cut of the oldest
  records that the limits could have made passes, and someone who can write
  both the proxy's directory and the Manager's state can rewrite both. If
  you delete the log on purpose, delete `audit-anchors.json` too.

### JuiceMount Link

- Link has two ways to expose the NAS, chosen by `JM_NET_NAS_EXPOSURE`:
  - `services` serves only the JuiceMount ports (Redis proxy 30179, object
    storage 30151, Manager 30190) on the NAS node's own tailnet address. The
    node carries `tag:jm-nas`, which is how a Mac app from this release finds
    it; while that node is online, the app dials it for the NAS's ports even
    when some other node's route covers the NAS's LAN address. Mac apps from
    earlier releases, and remote farm nodes, cannot reach it: they follow
    subnet routes only.
  - `subnet` advertises a LAN prefix through the NAS node, the only path
    Link had before. Every Mac app version and remote farm node reaches it.
    The prefix is `JM_NET_NAS_ROUTE`, or `192.168.0.0/24` when that is unset,
    as before. The Manager does not tag the node, so a Mac waits for the
    route instead of using the node's tailnet address. A NAS node that ran
    with `services` keeps `tag:jm-nas` after a switch to `subnet` (Headscale
    cannot take a tagged node's last tag away), so a current Mac reaches it
    at its tailnet address, which serves the same ports, rather than through
    the route.
  - `JM_NET_NAS_LAN_ADDR` is the NAS's own LAN address. Under `subnet` it
    must be inside the route, and narrows the policy to the JuiceMount ports
    on that address instead of on every host in the route. Under `services`
    it tells status which routes matter (see below).
- When `JM_NET_NAS_EXPOSURE` is unset, setting `JM_NET_NAS_ROUTE` selects
  `subnet`. Otherwise an install whose NAS node already ran
  (`/data/headscale/nas-node` exists) keeps `subnet`, and a new install uses
  `services`. Before the NAS node first starts, the Manager records the
  exposure it starts with (whichever of the above chose it) in
  `/data/headscale/nas-exposure`, and that record is the default from then
  on, so removing a variable later does not change the exposure. The node
  does not start until the record is written. To switch, set
  `JM_NET_NAS_EXPOSURE` and restart the Manager.
- `JM_NET_NAS_EXPOSURE=services` together with `JM_NET_NAS_ROUTE` stops only
  the NAS node, whose status names the conflict. The control server keeps
  running.
- The Manager finds its NAS node by the node's key, never by the name
  `juicemount-nas`, which any node can register under. It tags, approves
  routes for and reports on that node only. While another node carries
  `tag:jm-nas`, or (under `subnet`) advertises a route overlapping the NAS
  prefix, or (under `services`) holds an approved route over
  `JM_NET_NAS_LAN_ADDR` (any approved route while that is unset),
  `GET /api/net/link` reports the route not ready and the NAS node logs a
  warning, naming each such node. After the NAS node's state is reset, its
  earlier registration (same name, offline, older) is named as such.
  Remove one that is not a device of yours with
  `docker exec <Manager container> headscale nodes delete --identifier <id>`.
- Remote farm node enrollment needs `subnet`: the node's JuiceFS mount reaches
  object storage at the LAN address stored in the volume. Under `services` the
  Manager refuses the remote plan and says what to set.
- The generated policy gives no tag an owner, so no node can tag itself (an
  untagged Mac could otherwise claim `tag:jm-nas`). Keys the Manager mints
  still get their tags.
- Under `services`, the Manager on 30190 is served in-process on the tailnet
  address, so its per-address enrollment limits count each Mac once, at its
  IPv4 tailnet address, whichever of its addresses it connected from. The Redis proxy and object storage are forwarded from the Manager
  container, as is everything through a subnet route, so they see all remote
  clients as that one address. The Redis proxy's AUTH lockout is per address
  and principal, and each Mac has its own principal, so one Mac's wrong secret
  does not lock out another. An AUTH flood from one remote Mac can delay the
  others by up to the 10 second pre-auth timeout.

### Release integrity

- Built with Go 1.26.10 (crypto/x509 fix GO-2026-6809), go-jose v4.1.6 and
  x/net v0.62.0, which close the published advisories against the earlier
  versions. CI runs Redis at the same pinned 7.4.11 build the server ships.
- `scripts/install.sh` installs only a verified JuiceMount Developer ID signed
  bundle and keeps its signature intact. It refuses to run while JuiceMount or
  its serving processes are running, and never quits or kills them; Stop and
  Quit first. It verifies a staged copy, keeps the previous bundle, and leaves
  failed staging artifacts in place for inspection. `--source` installs an
  existing signed release and `--destination` installs to a disposable path.
- The Finder release battery has a strict mode (`QA_STRICT_RELEASE=1`) that
  passes only when every category and required case completes, verifies
  copied bytes with an independent backend read, and keeps all data and
  failed Finder operations until their custody is reconciled. A failed
  snappiness measurement during drain still waits for its Finder copy and
  checks it before reporting the failure.

### Upgrading the farm

Stop all old farm workers before starting new ones, and do not run v0.5.0 and
new workers against the same Redis at the same time:

- A stale v0.5.0 worker still writes outcomes by job ID alone, so it can
  overwrite the outcome of a job that a new worker now owns.
- v0.5.0 reapers ignore the delivery lease and release a legacy claim as soon
  as its worker's heartbeat lapses, so a live job can be run twice.
- Rolling the farm back to v0.5.0 leaves records written by the new version
  without a TTL: v0.5.0 sets retention only when a job is queued. Remove
  finished records with **Clear finished**.
- A v0.5.0 server publishes the storage permit by its own clock, so render
  claims still depend on that server's clock until it is upgraded.
- A v0.5.0 render worker still judges the storage permit by its own clock
  before it tries to claim, so a render host whose clock is off may wait or try
  claims that Redis refuses until it is upgraded.
- A directory job split by one version and replayed by the other queues its
  files a second time. The repeat finds the previews current and skips them.
- Jobs queued by a v0.5.0 worker or Manager are not counted as new, so a new
  worker finds them only by walking the queue, which can take minutes behind
  a large backlog meant for another GPU.
- The return of a legacy job a live worker never started runs in the
  workers' recovery scan, so it covers an un-upgraded worker's claims too, as
  long as one upgraded worker is running: its claims carry no claim time, so
  the minute counts from when an upgraded worker first sees the claim, up to
  15 seconds later. An un-upgraded worker that tries to start such a job after
  it was put back is refused the start and stops, as when a reaper recovers its
  job today, and its service manager restarts it.

### Upgrading the Redis proxy and Manager

- Update a 0.5.0 server's Redis in this order. The order matters: on a
  server whose Redis was already restarted under 0.5.0, starting Redis with
  the new `server/redis.acl` before step 3 replays the transactions refused
  at that earlier start on top of everything written since, which silently
  corrupts the folder tree (`juicefs fsck` does not report it). A NAS reboot
  after the new file is in place counts as such a start.
  1. Keep the 0.5.0 Redis running. Do not pull the new `server/redis.acl`
     yet.
  2. Copy Redis's data folder (its `appendonlydir`) somewhere safe. If Redis
     was restarted under 0.5.0 since its last rewrite, that copy is the only
     place the changes lost at that restart still exist.
  3. Make Redis rewrite its append-only file from what it holds now. First
     note the number in the name of the `.base.` file in `appendonlydir`
     (for example `appendonly.aof.3.base.rdb`). Then run
     `docker exec <redis container> sh -c 'REDISCLI_AUTH="$(cat
     /run/jm-redis/admin.pass)" redis-cli --user jm-admin BGREWRITEAOF'`
     (the password stays in the environment, out of `ps`).
     Wait until `INFO persistence` (same login) shows
     `aof_rewrite_scheduled:0`, `aof_rewrite_in_progress:0` and
     `aof_last_bgrewrite_status:ok`. A rewrite requested while a background
     save runs is only scheduled, so check all three. If Redis answers that a
     rewrite is already in progress, wait for it to finish, then ask again:
     only a rewrite started after step 2 counts. Then check that the
     `.base.` file in `appendonlydir` has a higher number than the one you
     noted. A rewrite that was stopped halfway passes the three checks
     above but leaves the old files in place; if the number did not rise,
     ask again.
  4. Now update `server/redis.acl` and restart Redis. The rewritten file
     holds no transactions to refuse, so nothing is lost or replayed twice.
  Changes lost at an earlier 0.5.0 restart are not recovered by these steps.
  Recovering them from the copy in step 2 is a manual restore, not a
  replay.
- If you update through `server/scripts/rollout-compose.sh`, the script can
  do step 3 for you, but not always in time:
  - First check whether Redis already had a lossy start. Run
    `docker logs <redis container> > redis.log 2>&1; echo $?`, then
    `grep -c 'Ready to accept connections' redis.log` and
    `grep -c AOF-loading-client redis.log`. You can tell only if the first
    command printed 0 (it read the log) and the log shows the current start
    (the `Ready to accept connections` count is at least 1). Otherwise you
    cannot tell, for example with a logging driver that cannot be read, or
    after log rotation dropped the start. `grep -c` prints 0 in both of
    those cases too, so 0 alone proves nothing.
  - If you cannot tell, or the `AOF-loading-client` count is not 0, take the
    manual path: do steps 1 to 3 by hand before you update the checkout.
    Redis restarts by itself if it crashes (`restart: unless-stopped`). A
    crash after the checkout is updated, but before the script's rewrite,
    would start Redis under the new ACL with no script involved. Then update
    the checkout and run the release rollout with `--ack-redis-aof-backup`.
    Its rewrite is then a second one, and harmless.
  - Only if you can tell and the `AOF-loading-client` count is 0: do step 2,
    update the checkout, and run the release rollout right away with
    `--ack-redis-aof-backup`, which confirms that you did step 2. Do not
    reboot the NAS or restart Redis in between. A running Redis does not
    read the new `server/redis.acl`.
  - Once the rollout's rewrite succeeds, a later NAS reboot or Redis restart
    is safe. In detail:
  - The script acts only on this checkout's Redis: the redis container of
    the `--project` you name whose Compose working directory is this
    checkout's `server/` folder. If a redis container of that project runs
    from another directory, the script names that directory and refuses.
  - A release rollout never restarts Redis. Right after it takes its lock,
    before any other check, it reads the ACL that the running Redis loaded
    at its start (`/run/jm-redis/users.acl` in the Redis container). If that
    ACL still has the 0.5.0 `user default ... -@all` line, the rollout
    refuses without `--ack-redis-aof-backup`, and names the host folder to
    copy: the rewrite deletes the old files, the only copy of changes lost
    at an earlier 0.5.0 restart. With the flag, it makes Redis rewrite its
    append-only file now, with no restart. A Redis whose ACL cannot be read
    is rewritten too, with no flag needed. A Redis that runs without an ACL
    file needs no rewrite. Every re-run checks again. After the rewrite, the
    file holds only the live state and later writes. The next start, a NAS
    reboot included, renders the fixed ACL from the checkout and replays
    only those writes, which it accepts.
  - The script counts a rewrite as done only when Redis reports it finished
    with no error and wrote a new base file. A rewrite that was stopped
    halfway leaves the old files, so it counts as failed.
  - Every exit, in every mode, warns while the running Redis may still have
    the 0.5.0 ACL and no rewrite succeeded in this run: do not reboot the
    NAS or restart Redis until a rewrite succeeds. That includes a usage
    error (a mistyped flag), a held lock, a missing flag, a refused rewrite,
    a rewrite that does not finish within 10 minutes
    (`JM_REDIS_COMPACT_TIMEOUT`, in seconds), and a dry run (which only reads
    the ACL). The rewrite runs before the release's other checks, so it has
    run even if the release then stops, for example for an unhealthy
    service.
  - `--cutover-proxy`, `--proxy-rollback` and `--proxy-restore` recreate
    Redis. They run the rewrite before they stop anything, and stop with
    the stack unchanged if it does not finish. They also stop unchanged if
    Redis is down by then and the script read the 0.5.0 ACL (or could not
    read it) and has not finished a rewrite. They need
    `--ack-redis-aof-backup` too while the running Redis has the 0.5.0 ACL.
  - Their automatic rollback, after a failure later in the change, also
    asks for a rewrite before it recreates Redis. Services are already
    stopped at that point. A failed rewrite there does not stop the
    rollback: it warns and goes on, because this run already finished a
    rewrite or read the fixed ACL. If Redis is down at that point, the
    script says that the start replays the whole file. It refuses to start
    Redis while `server/redis.acl` still has the 0.5.0 default line, unless
    you pass `--allow-aof-replay`. Only the automatic rollback can reach
    that refusal or use the flag: a forward change needs a running, healthy
    Redis, and a release never restarts Redis. If the rollback stops there,
    the services the change had stopped stay stopped, and the script keeps
    its lock.
  - `server/scripts/update-server.sh` never restarts Redis and does not do
    this check. If you update by hand (pull the checkout, then restart Redis
    or reboot the NAS yourself), follow steps 1 to 4 above.
- The security fix under **Server** is in the Redis proxy, so it protects a
  volume once that volume's proxy runs this release. Macs and farm workers
  need no update for it. `server/scripts/rollout-compose.sh` refuses a proxy
  image built before the fix.
- Upgrade both. Do not run an older Manager against a proxy directory or a
  principals store written by this one: an older Manager drops the people,
  their Mac assignments and grants when it next saves the principals file
  (and its own store), which lifts every grant.
- Grants reach a proxy only once it advertises the new file format. For about
  2 seconds (at most 4) after the upgraded proxy starts, the Manager still
  writes the old format, so grants are not enforced yet; until they are, the
  People page says the proxy has not applied the latest grants.
- The proxy exits at start if it rejects the principals file (one edited by
  hand, for example), and its container restarts until the file is fixed.
  A file the proxy rejects on a reload is refused and the old one kept.
- Do not downgrade the Redis proxy below this version while people exist. An
  older proxy cannot read person grants, so the Manager writes it the old
  file format without people: every grant is lifted (Macs with no person can
  write again) and nothing is logged per person until you upgrade. The
  Manager logs a warning and the People page says so.

### Upgrading Link

- Upgrading changes what linked devices can reach. With the embedded control
  server and NAS node (`JM_NET_HEADSCALE=on`, `JM_NET_NAS_NODE=on`), the
  Manager now enforces an ACL policy where earlier releases allowed all
  traffic: Macs and farm nodes reach only ports 30151, 30179 and 30190 on the
  NAS node and, under `subnet`, inside the route. Anything else used through
  Link (other ports or hosts on the NAS LAN, one Mac to another) stops
  working. `JM_NET_POLICY=off`, or a `policy:` stanza of your own in
  `config.yaml`, keeps the previous behaviour. With `JM_NET_NAS_NODE` off
  (your own subnet router carries the NAS) the Manager applies no policy and
  mints untagged keys, as before.
- Unless you set `JM_NET_NAS_EXPOSURE`, an install whose NAS node already
  ran keeps `subnet`, so every Mac and remote farm node keeps reaching it.
  Before switching an existing install to `services`, update every linked
  Mac: Macs with an earlier app, and remote farm nodes, reach the NAS only
  under `subnet`.
- With `services` under `JM_NET_POLICY=off` or your own Headscale policy, the
  NAS node's key carries `tag:jm-nas`. Headscale cannot add the tag to a NAS
  node registered before this release unless the policy defines the tag
  (`"tag:jm-nas": []` in `tagOwners`). Until then the node keeps retrying
  and `GET /api/net/link` shows why. Route readiness under `services` now
  also requires the control server to list the NAS node online with the tag.
- `POST /api/net/routes/approve` no longer takes `?host=`: it approves on
  the NAS node, or on `?id=<node id>` (IDs are in `GET /api/net/paired`).

## 0.5.0 — general release (build 37)

Update checks remain manual through **Check for Updates…** in the app.
Bounded packaged Finder copy and directory checks passed, along with focused
offline write and recovery checks. Full Finder, offline, Link, two-Mac, and
consumer acceptance remains open. See the [0.5 release notes](docs/release-0.5.md)
for installation and limits.

### App and Link

- The write spool is on by default, persists an explicit opt-out, protects
  acknowledged writes with local durability and SHA-256-verified drain, and
  exposes recovery controls for stalled or failed uploads.
- A late Finder continuation write now atomically reopens the same unclaimed
  spool image instead of waiting behind the drain queue and surfacing repeated
  retry errors. Rows already claimed by the drainer or partially streamed stay
  on the corruption-safe defer path.
- A verified bounded Finder-metadata image is retained across spool drain so an
  already-drained `._` sidecar or `.DS_Store` can be rewritten safely after an
  offline transition; ordinary partial file edits still fail closed.
- Large Finder directories keep each AppleDouble sidecar beside its principal
  at the final NFS protocol ordering layer with a linear merge, eliminating the
  redundant lookup storm and second full sort seen with 5,000-file folders.
  Bounded metadata mutations no longer share navigation's RPC admission pool,
  so a burst of slow sidecar removes cannot block READDIR/GETATTR. Late metadata
  updates on an already-unlinked sidecar retain handle semantics without
  resurrecting the deleted name or returning a stale-handle error. A directory
  removed while macOS still holds its NFS handle now does the same for late
  metadata requests, preventing a successful Finder tree deletion from ending
  in a stale-handle warning. Renames of new spool-only files no longer issue a
  remote FUSE rename solely to discover that the source is absent. The NFS
  response writer also flushes continuously refilled Finder traffic in bounded
  batches, preventing a ready navigation reply from waiting indefinitely for
  the response queue to become empty.
- JuiceMount Link includes persistent pairing authorization and fail-closed
  route checks. Its full route, reconnect, and revoke workflow still needs
  acceptance.
- Update checks are manual-only. JuiceMount makes no background Sparkle network
  request; choosing **Check for Updates…** starts the signed updater and contacts
  the documented GitHub appcast.

### JuiceFarm and Manager

- Automatic recursive discovery has a durable catch-up cursor, bounded server
  planning shards, renewable processing claims, GPU admission controls,
  HEVC-first proxy routing, explicit hardware H.264 and CPU H.264 fallback, and
  per-file incompatible-source isolation.
- Durable proxy commit receipts and codec-agnostic automatic freshness prevent
  retries or a returning HEVC worker from replacing valid proxies and amplifying
  JuiceFS trash. Storage permits and an atomic safety pause stop new render
  claims below physical-pool headroom.
- Proxy and Quick Look MP4 muxing now completes on node-local scratch before a
  single sequential publish into JuiceFS. This prevents FFmpeg append/seek and
  `+faststart` rewrites from creating tens of gigabytes of retained object slices
  for only a few gigabytes of visible output.
- Embedded audio cover artwork is excluded from motion-video classification, so
  audio-only assets cannot be routed into the MP4 proxy encoder.
- Farm mission control now shows every queue lane and each node's current
  `{job, kind, path, stage, percent}`; supports per-node pause, drain, resume and
  verified restart; returns a bounded 200-line runtime log; cooperatively
  cancels queued/running work; and requeues a failed job exactly once from its
  stored immutable payload while preserving the original terminal record.
- The TrueNAS release compose requires digest-pinned first-party artifacts, the
  existing Manager and MinIO credentials, and exact physical zpool capacity at
  render time. Installation guidance explicitly excludes the MinIO object
  dataset from recursive ZFS snapshots.

The actual GPU worker and deployed derivative queue recovery remain under
test; the consumer pin workflow is also unfinished.

### Release integrity

- Go dependency and reachable-vulnerability gates include the `go-billy` path.
  Linux CI runs Redis-backed Farm durability tests; macOS CI builds and verifies
  a signed-equivalent app and rejects stale source identity.
- The Finder release battery scales drain deadlines by both bytes and object
  count and avoids `pipefail`/early-exit false negatives when reading live
  offline and keyspace-push status. Its directory and Stat latency probes now
  start their clocks inside the process performing the syscall, so process
  launch scheduling under a hot copy cannot masquerade as filesystem latency.
- Container builds embed and execute exact version/commit identity, publish SBOM
  and provenance, and production deployment references accepted manifest
  digests rather than mutable tags. Distribution Mac builds fail closed unless
  Developer ID signing, notarization, stapling, Sparkle signing, and a matching
  appcast all succeed.

### Explicitly gated from 0.5

- The incomplete Teams/seats authorization surface remains fully feature-gated.
  Camera catalog and public website work are outside this release.

## 0.4.0 — 2026-07-15 — Resilience & recovery, faster navigation on slow links

### Added
- **The app tells you when macOS is blocking it.** If macOS's Local Network
  permission is denied, JuiceMount now detects it and says so with a clear,
  actionable alert — instead of silently appearing "offline" while the network
  is actually fine.
- **"Why is it slow?" self-diagnosis.** A new diagnostic surfaces *why* the mount
  feels slow at a given moment (warming up, on a metered link, backend
  unreachable) rather than leaving you guessing.
- **QuickLook thumbnails in Finder.** When the server has pre-rendered a poster
  for a clip, Finder shows it from a local cache instead of streaming and
  decoding the remote video just to draw an icon; on any miss it falls back to
  Apple's generator. (Thumbnail generation is a server-side feature.)
- **Instant folder sizes.** Folder sizes are aggregated incrementally, so a
  directory reports its total size immediately instead of after a full walk.

### Fixed
- **Automatic recovery when the mount drops.** If the volume disappears while the
  backend is still alive, the app now remounts it automatically instead of
  getting stuck showing the drive as unavailable.
- **Survives a backend restart mid-operation.** In-flight reads and writes now
  park and retry across a brief backend (Redis) restart instead of failing the
  copy or read outright.
- **Moving a folder keeps its contents.** Renaming or moving a folder now carries
  all of its children with it — no more items appearing to vanish after a move.
- **Copying bundles and packages is reliable.** Fixed the remaining cases where
  copying `.app`/`.framework`/NLE bundles could fail with a stale-file error,
  by keeping symlink identity and inode numbers stable.
- **Faster, more reliable startup.** Removed a startup deadlock and added a
  boot fast-path that skips redundant index work when the local mirror is
  already fresh — the mount becomes responsive sooner.
- **No more repeated disconnects on machines with a large local cache.** The
  mount health-check now allows enough time for a big on-disk cache to warm up
  at launch, so the app no longer mistakes a busy-but-healthy mount for a failed
  one and cycles it — which previously showed up as the drive dropping and
  reconnecting every couple of minutes.
- **Interrupted downloads are flagged, not served as good.** A file left
  zero-tailed by an interrupted download (e.g. a browser download that dropped)
  is detected at finalize so it can't masquerade as complete.

### Changed
- **Much faster navigation on cellular and other slow links.** Directory listings
  and first-visit folder opens are dramatically quicker over metered/high-latency
  connections: AppleDouble sidecar bodies are served from RAM (and persist across
  restarts), reads use a two-lane gate so a big transfer can't starve browsing,
  drains are serialized so uploads don't saturate the uplink, and the metadata
  push channel self-heals so the app no longer periodically drops into a long
  "rebuilding index" over a slow link.
- **Newly created content shows up in seconds, not up to an hour.** Tightened the
  directory attribute cache so files created on another machine become visible
  almost immediately.
- **A warm-up phase card with progress.** After launch or a reconnect, the popover
  now shows the warm-up phase and its progress, with a note that the mount may be
  slower until it reaches steady state.
- **Cache bar shows how much is pinned.** The menu-bar cache bar now overlays the
  portion of your cache budget consumed by pinned items.
- **Changing the SSD cache size prompts a restart.** The cache size is set when the
  daemon launches, so the app now offers Restart Now / Later when you change it —
  rather than silently not taking effect until the next launch.
- **Pinned items can't be evicted.** Hardened the guarantee that pinned files stay
  resident even under cache pressure, with eviction-triggered repair.

### Server & Manager (control-plane container)
- **Security — trash-restore and scheduled backups are now confined to the volume.**
  The manager runs as root on the NAS; two path-confinement holes are closed:
  trash-restore could move a caller-controlled file to any host path (a root
  code-execution path), and a scheduled backup could read outside its permitted
  source roots (arbitrary-file exfiltration). Both are now gated exactly like
  interactive migrations.
- **Trash retention is readable and settable in embedded mode.** Embedded
  deployments now surface and change the JuiceFS `--trash-days` setting (set
  `JM_OVERVIEW_META`); the UI distinguishes "disabled (0)" from "unknown".
- **Scheduled maintenance (GC / FSCK / compact).** Each maintenance lever can now
  run on a schedule — off by default, each pre-filled with a conservative
  recommended cadence and inline guidance. JuiceFS already auto-handles the
  routine cleanup (trash expiry + slice compaction), so these are opt-in hygiene.
- **Farm tab — "Clear finished" + running sweep to the top.** Clear terminal jobs
  from the recent-jobs list; the currently-running sweep floats to the top.
- **Under the hood.** Fixed a jobs-API data race and an unbounded Redis
  job-index leak.

## 0.3.0 — 2026-07-06 — Reliability: no more "connection interrupted", instant saves & exports

### Fixed
- **"The server connection was interrupted" is gone.** Finder no longer flashes a
  spurious connection-interrupted error during copies, at the moment a Premiere
  export finishes, or when working with unicode / emoji filenames. Root cause: the
  server could briefly report a just-written file as unavailable while it was still
  settling — it now stays consistently visible.
- **Saving and exporting feel instant.** Closing a file — a Premiere project save,
  a video export — now finalizes in a few seconds instead of up to ~30, and no
  longer stalls on "the last 1%". Large exports finalize as soon as the app signals
  it's done, not after a fixed wait.
- **No more black frames for images in Premiere.** A stale in-memory copy could
  serve a truncated image (fixed only by restarting the app); images now read from
  the always-fresh path and stay correct.
- **Copies no longer stall ~a minute per file.** A Finder copy of files carrying
  Finder tags or a quarantine flag no longer hangs ~73 s per file.
- **No data-integrity issues under heavy concurrent copies.** Hardened the write
  spool so a continuation write during a drain can never truncate an already-written
  file, and out-of-order writes are tracked correctly.

### Changed (app)
- **Clear Cache updates the number immediately.** The menu-bar "X cached" figure now
  drops as soon as the cache is cleared.
- **Clearer Cache & Storage settings.** Numeric fields use the standard bordered
  input styling so it's obvious where to type.
- **More complete diagnostics export.** The exported bundle now includes the full
  rotated logs (write-spool + NFS activity) and a live spool snapshot.
- **Removed the obsolete "Reconcile interval" setting.** Metadata now syncs in real
  time via change notifications; there's no interval to configure.

## 0.2.0 — 2026-06-29 — Bundles & packages, offline hardening, auto-updates, server-side generation

### Added
- **Automatic updates (Sparkle).** JuiceMount now checks for and installs signed
  updates in the background (Developer-ID + notarized builds; EdDSA-signed appcast).
- **App bundles & packages copy correctly.** `.app`, `.framework`, `.fcpbundle`, and
  NLE project folders — which contain internal symlinks — now copy without the
  "you don't have permission to access some of the items" error. NFS SYMLINK /
  READLINK are implemented.
- **JuiceFarm (advanced, optional).** Server-side generation of playback proxies,
  poster frames, filmstrips, audio waveforms, technical metadata, and transcripts, so
  clients don't transcode on-device. See [`docs/JUICEFARM.md`](docs/JUICEFARM.md).
- **OpenLoupe integration.** A versioned wire contract for portable derivatives and
  human assertions (ratings / picks / person names), shared with the OpenLoupe DAM.

### Changed
- **Faster, less-disruptive metadata sync.** The index updates from live Redis
  keyspace notifications (push) instead of a constant full re-scan, so a background
  index refresh no longer stalls Finder; the full scan is demoted to a rare backstop.
- **Snappier folder opening under load.** Opening a directory while a large copy
  drains returns instantly from the local index instead of showing a spinner.
- **Correct cache-size reporting.** "Cache used" reflects the JuiceFS block cache,
  not just pinned files.

### Fixed
- **Offline bundle copies.** Copying a package with internal symlinks while offline
  no longer fails — the symlinks are deferred and materialized on reconnect.
- **No spurious "connection interrupted" when toggling offline mid-copy.** The health
  watchdog is now offline-aware and won't remount a busy-but-healthy mount.
- **AppleDouble (`._`) sidecars** no longer trip a transient stale-handle warning
  during a metadata sync.
- Additional data-integrity, concurrency, and offline-ingest hardening.

## 2026-06-10 — Launch hardening, Phase 4 (OSS publication hygiene)

- **Apache-2.0.** `LICENSE` + `NOTICE` added (JuiceFS and go-nfs/go-nfs-client
  attribution); README license section matches.
- **Publication README** replaces the developer-oriented one (which moved to
  `docs/dev-setup.md`): verified feature/requirement claims, honest
  comparisons, author-attributed performance numbers.
- **`scripts/uninstall.sh` (new):** stops the app, unmounts NFS/FUSE with a
  refuses-to-rm-through-a-live-mount guard, inventories everything with sizes
  before one confirmation, requires a separate explicit confirmation (or
  `--delete-pending-uploads`) before touching a spool with un-uploaded files,
  shows the JuiceFS chunk-cache size before offering to remove it, and
  supports `--dry-run`/`--yes`. Refuses to run as root.
- **LaunchAgent fixed:** `scripts/com.juicemount.agent.plist` now launches via
  `open -a` (LaunchServices single-instance — can no longer double-launch
  against the in-app "Start at login" toggle) and logs to
  `~/Library/Logs/JuiceMount/agent.log` instead of world-readable /tmp.
- Personal LAN IPs/paths scrubbed from CLI help strings, QA scripts (NAS IP is
  now the `JM_QA_NAS_IP` env var), and example text; docs drift corrected
  (spool opt-in is the Preferences toggle, sudoers examples include
  `/sbin/umount`, Gatekeeper guidance modernized, MENU_BAR_APP reflects the
  current UI, OPEN_BUGS closed out against the hardening commits).

## 2026-06-08/10 — Launch hardening, Phases 1–3b (write-path correctness, spool durability + UX, identity/onboarding, preferences redesign)

Four serialized hardening batches preparing the open-source launch
(ledger: `docs/LAUNCH_PLAN.md`; commits `c29a19f`, `95882fc`, `848dd9e`,
`b47834e`). User-visible summary:

### Phase 1 — write-path correctness (`c29a19f`)
- **Finder mv/rename is now spool-aware.** Renaming a file or folder whose
  contents were still queued for upload previously broke the upload silently
  (data landed at the old path or not at all); renames now migrate queued
  spool entries, including a post-claim re-read that closes the race against
  an in-flight drain.
- **`cp` to the volume no longer exits 1** and truncate over NFS no longer
  fails with "RPC struct is bad" — the SETATTR{size} path is implemented for
  spooled files instead of stubbed.
- Fixed a spool file-handle refcount leak that left entries permanently
  "writing" after interrupted copies (the boot scrubber now also clears them).
- SQLite write contention under rsync-style load fixed (`_txlock=immediate`);
  stress run went from 2/5 failures to 0/10.

### Phase 2 — spool durability + UX (`95882fc`)
- **No more stranded uploads:** disabling the spool, quitting the app, or
  Stop-Everything now waits for (or explicitly hands off) pending uploads
  instead of silently orphaning them; "everything failed" no longer
  auto-quits past the problem.
- **Pending uploads UI:** the popover shows pending/in-flight counts, per-file
  age and last error, stalled/failed badges, and Retry failed / Recover
  stalled buttons (`GET /spool-recover?action=…` on the control plane).
- `/spool` reporting corrected (live size for in-progress writes; done rows
  no longer listed as pending).
- A full spool now reports "disk full" (NFS3ERR_NOSPC) to Finder instead of
  a generic I/O error.

### Phase 3 — identity, onboarding, mount honesty (`848dd9e`, assets `e557a3d`)
- **State-tinted menu-bar icon:** the citrus logo replaces the SF-Symbol
  drive — green healthy, amber degraded, blue offline-files mode, red fault,
  dimmed when idle — plus an upload-activity badge while drains run. Proper
  app icon (AppIcon.icns) from the same mark.
- **First-run Setup Assistant** with preflight checks (juicefs binary,
  macFUSE, backend reachability) and guided errors; reachable later via
  menu → Setup Assistant…. Existing configured installs are migrated as
  already-onboarded (no surprise first-run window).
- **Mount honesty:** NFS-mount state is part of the health model; the popover
  shows "Volume not mounted" with a Mount Now remedy row (single-flight
  `/mount-now` endpoint) instead of pretending all is well.
- At-a-glance popover header: one-word health, cache-vs-free bar, uploads row.

### Phase 3b — preferences redesign (`b47834e`)
- Preferences rebuilt as four grouped tabs (General / Connection /
  Cache & Storage / Maintenance) with sane sizing, clamped numeric fields,
  and whitespace-stripped URL fields.
- **Placebo settings eliminated:** memory-buffer budget, buffer file-size
  limit, and reconcile interval are now actually wired end-to-end (defaults
  byte-identical to before).
- Volume name now derives the mount point; hardcoded `127.0.0.1:11050` /
  mount-point strings removed from the UI (everything respects Preferences).
- Reset Local Metadata Cache flow (soft-stop → delete → Start Now/Later;
  pin database preserved).

## 2026-05-28 — Write spool (Option 2): local-SSD write intermediary

A foundational write-path change, behind `JM_SPOOL_ENABLE` (default off). Interposes
a JuiceMount-owned write spool on local SSD **between the NFS handler and JuiceFS's
raw staging**, so Finder writes ack the moment they're durable on local SSD
(`fsync()`) and a background drainer copies them into JuiceFS at MinIO's pace. Fixes
the WAN write cliff — 2 GB / 600-file Finder copies over Tailscale had hit ~2-hour
ETAs (~280 KB/s) because JuiceFS back-pressures on a RAM-tracked `--buffer-size`
budget even with 700+ GB of disk headroom. This is the Dropbox / LucidLink / Suite
write model, without forking JuiceFS. All 8 slices CI-green on `production-hardening`
(mirrored to `main`).

### What landed (slices A–H)

- **Spool primitives + SQLite index** (`nfs/spool.go`, `nfs/spool_index.go`,
  `metadata/spool_schema.go`, `metadata/spool_store.go`). `spool_entries` table in the
  existing metadata DB (shares its WAL + `writeMu`); capacity cap with atomic CAS
  reservation (default 50 GiB); refcounted `SpoolEntry` with streaming SHA-256.
- **Drainer** (`nfs/drainer.go`). Single dispatcher + bounded worker pool (default 4);
  `ListReady → MarkDraining → copy-to-FUSE → SHA-verify → MarkDrainComplete`.
  Exponential-backoff retry (out-of-worker timer so a slot isn't held during backoff),
  `MaxAttempts` 5 → `failed`; SHA mismatch → quarantine (never deleted).
- **Write-path integration** (`nfs/handler.go`, `nfs/spool_writefile.go`). `O_CREATE`
  routes through `spoolWriteFile`; acks at local SSD speed. nil-spool = unchanged
  `writeFile` path.
- **Read-path 3-tier lookup** (`nfs/handler.go`, `nfs/spool_readfile.go`). `spoolReadFile`
  + Stat/Lstat shadow serve not-yet-drained files from the spool. QA-35 perf-gated:
  empty-spool lookup benchmarked ~8 ns.
- **Runtime wiring + `GET /spool`** (`bridge/cbridge.go`, `cmd/jm5/main.go`,
  `nfs/spool_status.go`). Live pending/in-progress/failed/quarantined + per-entry list
  on the control plane (port 11050); 503 when disabled.
- **Crash recovery** (`SpoolStore.RecoverOnBoot`, `nfs/spool_recover_test.go`). Boot
  scrubber reconciles on-disk files vs SQL rows: orphan cleanup, `writing`→failed,
  `draining`→ready, capacity re-accounting. Runs before `drainer.Start`.
- **Integrity audit log** (`nfs/spool_manifest.go`). Append-only `manifest.log` with
  SHA-256 + timestamp for every drain-done and quarantine event. SHA-256 verified at
  three hops: streaming on write, on drain-read, and at-rest through FUSE after copy.
- **WAN-mode polish** (`health/fuse.go`). `JM_WAN_MODE=1` raises JuiceFS `--max-uploads`
  20 → 64; `JM_MAX_UPLOADS=<n>` overrides directly. `--buffer-size` stays at the QA-33
  value of 4096 — the spool, not a bigger RAM buffer, absorbs the write burst.

### Configuration

`JM_SPOOL_ENABLE=1` to opt in. `JM_SPOOL_DIR` (default
`~/Library/Application Support/JuiceMount/spool/`), `JM_SPOOL_SIZE_GB` (default 50),
`JM_WAN_MODE`, `JM_MAX_UPLOADS`. Rollback: set `JM_SPOOL_ENABLE=0` and restart.

### Deferred (not in this change)

Swift menu-bar "Pending uploads" section + icon badge, Manager web-UI tile,
`App.swift` graceful-quit dialog, Preferences "Sync & Upload" pane, 24-hour live soak.
The `/spool` JSON contract is stable, so these can land independently.

Full design + architecture: `docs/ROADMAP/option-2-spool.md`, `ARCHITECTURE_juicemount.md` § 15.

## 2026-05-13 — Phase A+B+C: production safeguards landed in parallel

Three agents working in parallel landed the next batch of production-readiness
work the day after the FileProvider ghost incident. Diff: 622 lines across
8 files; no unit-test regressions.

### Phase A — self-defense against environmental conflicts

- **Pre-mount conflict probe** (`bridge/cbridge.go:128`, `preMountConflictCheck` + `mountAt` helpers). Before the juicefs and NFS mounts run, walk the kernel mount table; if a foreign mount already owns the FUSE or NFS path, refuse to mount and surface a clear error string to Swift (including the source, type, and a `diskutil unmount` hint). Our own mounts (`JuiceFS:*` at FUSE path, `127.0.0.1:*` at NFS path) pass through and the existing soft-Stop reuse logic kicks in. Catches the "another FileProvider claimed /Volumes/zpool" failure mode at launch instead of in production.
- **Post-mount self-test** (`bridge/cbridge.go` `runSelfTest`/`SelfTestResult`, HTTP `GET /self-test` + `POST /self-test`). 10 MB read against the live NFS mount, classified green (≥200 MB/s) / yellow (50–200 MB/s) / red (<50 MB/s). Target selection: walks SQLite for any file ≥10 MB; falls back to a tmp file in the mount if none. Auto-runs once at server start, rerunnable via POST. Swift integration: `NFSBridge.SelfTestResult` + `selfTest(force:)` API; `ServerController.refreshSelfTest`; `MenuBarController` overlays a 5-pt colored dot in the icon's lower-right when self-test is yellow/red/error; `MenuPopoverView` `selfTestRow` shows "Self-test: 247 MB/s ✓" in the cache section.

### Phase B — observability

- **`/debug/pprof/*` endpoints** on the existing metrics server (port 11050). Five routes: `/`, `/cmdline`, `/profile`, `/symbol`, `/trace`. Live goroutine/heap/CPU/trace inspection without a separate listener. Would have saved hours of stack-archaeology during the 2026-05-12 incident.
- **Export Diagnostics button** in the menu-bar popover (`app/JuiceMount/Sources/JuiceMount/Core/DiagnosticsExporter.swift`, new). Bundles a 10-file zip onto the user's Desktop: tail of `juicemount.log` (5 MiB) and `juicefs.log` (1 MiB); current `/metrics` and `/cache-status` snapshots; `pluginkit -m`, `fileproviderctl dump` (first 200 lines), `df -h`, `mount`, `nfsstat -m`, plus a `system.txt` with macOS version, app version, anonymized hostname, and pid map. Cross-volume safe (copy+remove fallback), timeout-bounded subprocesses, deadlock-safe pipe draining on dispatch queues. `errors.txt` only when something fails — never crashes the export.

### Phase C1 — Developer ID signing + notarization

- **`scripts/build-app.sh` codesigning rewrite**. Auto-detects a Developer ID Application cert via `security find-identity`; falls back to ad-hoc with a yellow WARNING on the dev path. Env vars: `JM_SIGN_IDENTITY` (override cert), `JM_NOTARY_PROFILE` (default `JuiceMount`), `JM_QUICK=1` (skip notarization). Builds with `--timestamp --options runtime` when signing real, omits `--timestamp` on ad-hoc (Apple rejects it). Build footer now prints `Identity / Notarized / Staple` lines.
- **Notarization gated**. Only fires when: `JM_QUICK` unset, identity is not ad-hoc, AND a notary keychain profile is reachable. Uses `xcrun notarytool submit --wait` → `stapler staple` → `stapler validate`. Failures degrade to a WARNING (dev iteration never breaks).
- **`docs/signing.md`** (new) — first-time-setup walkthrough: how to create the Developer ID Application cert in Xcode, how to store the notarization credential profile (`xcrun notarytool store-credentials`), what each env var controls, verification commands (`spctl`, `stapler validate`), common errors, and a back-reference to `docs/no-fileprovider.md`.

### Coordination notes

- All three agents were briefed to work on non-overlapping file sections; merge was conflict-free.
- `bridge/cbridge.go` grew 391 lines (mostly Phase A's self-test + conflict probe logic).
- `MenuPopoverView.swift` grew 66 lines (Phase A self-test row + Phase B Export button).
- Pre-existing test failures in `nfs/` E2E tests confirmed environmental (need a live FUSE+Redis backend); unit packages `internal/jmlog`, `internal/cache/pin`, `cache`, `metadata` all green.

## 2026-05-07 / 2026-05-08 — Production-Hardening Branch (Phase 3 ship)

Eight commits on the `production-hardening` branch turning the prototype-quality menu-bar app into something a video editor can put real cellular sessions through. The headline features were already in earlier prototypes; this work is what made them survive contact with a 97%-full disk, an unreachable NAS at launch, and a pinned-set bigger than the configured cache.

### Offline mode + pin store (prototype 03 → production)

- `internal/cache/pin/` SQLite-backed pin registry with statuses Pending / Prefetching / Ready / Failed / Unpinned, indexed primary-key lookup via `IsPinnedReady(path)` (hot path on every NFS OpenFile when offline mode is on).
- 4-worker bounded prefetcher pool reading through FUSE in 1 MB chunks. JuiceFS LRU caches each block as it streams.
- `Prefetcher.PullPending(ctx, batchSize)` long-running daemon that drains Pending rows into the worker queue every 5s. Avoids the queue-overflow problem (256-slot ring) when the user pins large sets at once.
- `Prefetcher.ReWarmupLoop(ctx, ttl, batchSize)` periodic re-warmer (every 15 min, files older than 6 hours).
- `Prefetcher.VerifyAndRepair(ctx)` walks every Ready / Prefetching / Failed entry and marks them Pending so PullPending re-feeds the worker pool. The recovery path for "FUSE was momentarily unmounted at restart, every open() returned ENOENT, all 329 entries got marked Failed."
- Atomic `pin.IsOffline()` flag, set via `pin.SetOffline(bool)`. Read on every OpenFile and ReadAt; lock-free.
- **Open-time gate** in `nfs/handler.go` `OpenFile`: refuses un-pinned reads in offline mode in ~6 ms (vs. the 14-second NFS-retry timeout the read-time-only gate produced earlier).
- **Read-time gate** in `cachedFile.ReadAt`: only refuses reads on un-pinned files; pinned files fall through to FUSE/JuiceFS LRU at multi-GB/s.
- `Prefetcher.stripMountPrefix(path)` translates canonical pin keys back to FUSE-relative paths using the configured `mountPoint`, replacing the hardcoded `/Volumes/zpool/` constant.
- `JuiceMountHandler.canonicalize(filename)` translates in-mount filenames to canonical pin-store keys, handling plain-relative, leading-slash-relative, already-absolute, and trailing-slash-on-mount-point cases. Replaces the hardcoded `/Volumes/zpool/` + filename concat.

### macOS Services right-click + Pin Folder UI

- `app/JuiceMount/Sources/JuiceMount/Core/FinderService.swift` `@MainActor` class implementing `pinForOffline` and `toggleOfflineMode` via `@objc` methods, registered as `NSApp.servicesProvider`.
- `Info.plist` `NSServices` array declares both services with `public.file-url` send types. After enabling once in System Settings → Keyboard → Keyboard Shortcuts → Services, "JuiceMount: Pin for Offline" appears in Finder right-click → Services.
- `MenuPopoverView` Pin Folder button with native `NSOpenPanel` rooted at the mount point. Multiple-folder selection. Pin work runs on a background queue.

### JuiceFS cache config (the hardest-fought regression fix)

- **`--cache-size` plumbing.** GUI shim (`bridge/cbridge.go`) was constructing `FUSEManager` without forwarding `cfg.CacheSize`, so the user's `ssdCacheGB` preference was silently ignored. CLI (`cmd/jm5/main.go`) had been passing `100000` (100 GiB) all along.
- **`--free-space-ratio 0.01`.** JuiceFS default is 0.1 (refuse to cache when disk drops below 10% free). On a 97%-full video-editor's laptop, that meant every read went straight to S3. Lowered to 1% — the disk IS the cache.
- **`--cache-size` auto-expansion.** `FUSEManager.Mount()` now sizes the cache to 85% of total disk (with the user's configured value as a *floor*, not a ceiling). On a 926 GiB MacBook this expands a 100 GiB configured cache to 787 GiB, headroom enough for any realistic pinned set. Free-space-ratio still enforces the upper bound at write time.
- **`tailJuiceFSLog()`** goroutine watches `~/.juicefs/juicefs.log` and promotes WARNING/ERROR lines into `jmlog`. The chatty "space not enough on device" pattern is aggregated (one summary per 60 s with a count) so a flooded daemon log doesn't drown our log, but the user CAN see when the JuiceFS daemon is unhappy.
- **`checkCacheVolumeHealth()`** runs at mount time, emits a `jmlog.Warn` if the volume's free ratio is below the configured threshold.

### APFS purgeable-space reclamation

- `health.ReclaimPurgeableSpace(volume, targetBytes)` shells out to `tmutil thinlocalsnapshots <vol> <amount> 4` (urgency 4 = thin as much as possible). Measures freed bytes via statfs before/after.
- **Auto-reclaim before mount.** `FUSEManager.Mount()` checks free space; if below 50 GB it calls `ReclaimPurgeableSpace`. On the user's machine this freed 210.5 GB (49 GB → 260 GB free) by thinning a single Time Machine local snapshot.
- HTTP `POST /reclaim` endpoint on the control plane returns `{ok, freed_bytes, freed_gb}`.
- Swift popover shows a one-line "X GB free · Y GB reclaimable" with a Reclaim button when there's ≥ 5 GB reclaimable. Disk numbers are read via Foundation's `URLResourceKey.volumeAvailableCapacityForImportantUsageKey` — the only public macOS API that reports purgeable-aware capacity correctly.
- Disk-pressure banner in popover with three real states:
  - free < 1% of total → red, "JuiceFS has stopped caching"
  - free < 3% of total → orange, "JuiceFS will stop caching at 1% free"
  - pinned set > total disk capacity → red, "Pinned set exceeds disk capacity"

### Logging + control plane

- `internal/jmlog/jmlog.go` `rotatingFile` wrapper: 16 MB × 5 generations = 80 MB cap. Per-instance rotation flag (was package-level — re-Init bug). Auto-mkdir.
- `Preferences.defaultLogPath()` → `~/Library/Logs/JuiceMount/juicemount.log`. Swift app forwards `logFile` and `logLevel` to cbridge.
- HTTP control plane on the metrics port (11050):
  - `GET /metrics` — Prometheus-style counters
  - `GET /cache-status` — pin aggregate, per-root totals, live prefetch stats, offline mode flag
  - `POST /pin?path=...` — register a path/folder for offline pinning
  - `POST /unpin?path=...` — remove from registry
  - `GET /offline?on=1|0` — toggle offline mode
  - `POST /reclaim` — thin Time Machine local snapshots
  - `POST /verify-pins` — re-verify all pinned coverage by marking everything Pending

### Resilience

- `connectRedisWithRetry()` wraps `metadata.NewRedisClient` with exponential backoff (1 s, 2 s, 4 s, 8 s, 16 s = 5 attempts ≈ 31 s worst case). Survives wifi/cellular handoffs at launch. Logs each retry; emits "redis connect recovered" on success.
- Sync Now button now triggers BOTH metadata sync AND `verify-pins`. The user's mental model — "press Sync to make sure everything's current" — actually does what they expect.

### NLE project parsers (deferred, not wired into menu UI yet)

- `internal/nle/parser.go`, `premiere.go`, `resolve.go`, `fcpx.go` — extract media references from `.prproj` (gzipped XML), `.drp` (zip + SQLite), `.fcpxml`. 13/13 unit tests pass. Smoke-tested on a real Tampa Restaurants Premiere project. CLI exposed as `juicemount prefetch-project <file>` but no UI button yet.

### Tests added

- `internal/jmlog/TestRotation` — locks in 16 MB × 5 generations cap.
- `nfs/canonicalize_test.go` — 7 cases: plain, leading slash, absolute under mount, trailing slash on mount, non-default mount, empty fallback, root file.
- `nfs/billyfile_offline_test.go` — 4 states: online unpinned, offline unpinned, offline pinned, ReadAt and Read variants.
- `internal/cache/pin/TestIsPinnedReadyWindow` — 6 transition states including the late-Ready window where status is still Prefetching but bytes_cached >= size.
- `internal/cache/pin/TestStripMountPrefix` — 6 cases for the prefetcher's path translation.

### Bug fixes worth flagging

- **`OpenFile` open-time gate added.** Previously offline mode only refused reads at `cachedFile.ReadAt` time; small reads (<= 1 MB) succeeded silently because they'd hit the kernel page cache or memory buffer first. A 137 MB file took 14 seconds to fail. Open-time gate now fires in ~6 ms regardless of read size.
- **`cachedFile.pinned` snapshot** captured at OpenFile time. Without this, the read-time offline gate refused pinned files when the SSD cache reader missed (a separate cache layer from JuiceFS LRU), even though FUSE could have served the bytes locally.
- **`billyFile` offline-guard gap** (caught by independent code review). billyFile is the read path for files not yet in the SQLite metadata cache (fresh directory traversal). It had no read-time offline gate. Fixed: `billyFile.Read` and `billyFile.ReadAt` now both check `pin.IsOffline() && !f.pinned`.

### Verified live (snapshot at end of session)

- Pinned set: 331 files, 159 GB. All Ready after Sync triggers a verify-and-repair cycle.
- 200 MiB sequential read on a pinned file: **431 MB/s, 4.6 MB of network traffic** (Redis chunk-mapping lookups only — no bulk S3 fetches).
- Random-seek reads on pinned media: 50 MB blocks at 16–481 MB/s depending on cache hit rate.
- Pinned-offline reads: 215+ MB/s sustained (FUSE → JuiceFS LRU).
- Unpinned-offline reads: 4–67 ms fail-fast EIO (was 14 s pre-fix on a 137 MB file).

### Branch state

8 commits on `production-hardening`, parented on `prototype/offline-pin`. Squash-merge candidate to `main` once cellular soak test confirms no regressions.

```
9a1f229 feat(verify): Sync now also re-verifies pinned coverage; surface cache pressure
983b795 fix(cache): auto-expand --cache-size; user's 100 GiB cap was evicting all reads
56c2f6c feat(cache): reclaim APFS purgeable space for JuiceFS cache
21da8ee fix(cache): restore JuiceFS local caching — biggest GUI regression
f96ba16 production-hardening: address review findings + cold-start retry
a6db0c3 production-hardening: logging, path canonicalization, offline gate fixes
0c72399 prototype: baseline offline-pin + production hardening branch
c177cab prototype 03: offline-pin (power-user pre-cache + offline mode)
```

---

## 2026-05-07 — Phase 2 Menu Bar App + Phase 3 Observability

### Phase 2 — Native macOS Menu Bar App

JuiceMount now ships as a proper macOS menu bar application built in SwiftUI 6.2 with a Go c-archive backend. No more CLI-only operation.

**Architecture:**
- `app/JuiceMount/` — Swift Package with executable target
- `app/JuiceMount/Sources/JuiceMountCore/` — C interop layer that imports the Go-generated `libnfsd.h`
- `bridge/cbridge.go` — Go c-archive exports: `NFSServerStart`, `NFSServerStop`, `NFSServerIsRunning`, `NFSServerStats`, `NFSServerSyncNow`, `NFSServerSearch`, `NFSServerFreeString`
- All NFSBridge calls dispatched to a background queue so the UI never blocks

**Menu bar UI** (`MenuBarController` + `MenuPopoverView`):
- SF Symbol-based status icon with state-driven badge: idle, starting, running, syncing, degraded, disconnected, error
- Polished popover with header, volume info (entries count, last sync), per-backend health (Redis/MinIO/FUSE), and action buttons
- AppKit `NSStatusItem` for native feel; popover content is pure SwiftUI

**Search window** (`SearchWindowView`):
- Type-as-you-search with 150ms debounce and parent-path scope picker
- Native `Table` view with name/path/size columns and color-coded file-type icons
- **Spacebar opens `QLPreviewPanel`** for native Quick Look preview — the workflow you wanted for finding sound effects/footage by name and previewing instantly
- Enter / double-click reveals selection in Finder
- Drag to NLE (Premiere/Resolve/FCPX) supported via standard NSURL drag
- Result limit configurable: 50/100/250/1000

**Preferences window** (`PreferencesWindowView`):
- 4 tabs: General, Server, Cache, Advanced
- Persists to `UserDefaults`; volume name, mount point, Redis URL, NFS listen addr, SSD cache size, memory buffer budget, reconcile interval
- "Start at Login" via `SMAppService.mainApp` (macOS 13+)
- "Reset Local Metadata Cache" maintenance action

**Global hotkey** (`HotkeyManager`):
- ⌘⇧F opens search window from any app
- Carbon Event Manager (no Accessibility permission required)
- Toggleable in Preferences

**Build & deploy:**
- `scripts/build-app.sh` — full pipeline (Go c-archive → Swift build → `.app` bundle assembly → ad-hoc codesign)
- `scripts/build-cli.sh` — CLI-only build with entitlement codesigning
- `scripts/install.sh` — install to `/Applications`, optionally enable LaunchAgent
- `scripts/com.juicemount.agent.plist` — LaunchAgent for auto-start with crash-only relaunch

### Phase 1.4 — Codesigning

CLI binary is now codesigned with `com.apple.security.network.client` + `com.apple.security.network.server` entitlements via `scripts/build-cli.sh`. Eliminates the `ssh localhost` workaround needed to bypass macOS's 10GbE network filter.

### Phase 3 — Production Hardening (in progress)

Started during the same session by a background agent:

- **Structured logging** (`internal/jmlog`): replaces `log.Printf` with `log/slog` JSON handler. Levels: Debug/Info/Warn/Error. Optional file output via `--log-file`.
- **Per-RPC latency histograms** (`internal/metrics`): GETATTR, LOOKUP, READ, WRITE, READDIR, READDIRPLUS, CREATE, REMOVE, RENAME timed individually. Counters for total RPCs, errors, bytes.
- **/metrics endpoint**: small zero-deps HTTP server bound to `127.0.0.1:11050`. JSON output with p50/p95/p99 percentiles.
- **NFS auto-remount on stale mount**: Health monitor detects stale FUSE/NFS mounts via 5s `Stat()` timeout, gates remount on 3 consecutive failures + 60s cooldown.

### Files Added

| Path | Purpose |
|------|---------|
| `app/JuiceMount/Package.swift` | Swift Package definition |
| `app/JuiceMount/Sources/JuiceMountCore/include/JuiceMountCore.h` | C bridge header |
| `app/JuiceMount/Sources/JuiceMount/App.swift` | App entry point |
| `app/JuiceMount/Sources/JuiceMount/Core/NFSBridge.swift` | Idiomatic Swift wrapper around c-archive |
| `app/JuiceMount/Sources/JuiceMount/Core/ServerController.swift` | `@Observable` lifecycle controller |
| `app/JuiceMount/Sources/JuiceMount/Core/Preferences.swift` | UserDefaults-backed prefs |
| `app/JuiceMount/Sources/JuiceMount/Core/HotkeyManager.swift` | Global ⌘⇧F hotkey |
| `app/JuiceMount/Sources/JuiceMount/Core/LoginItemManager.swift` | SMAppService start-at-login |
| `app/JuiceMount/Sources/JuiceMount/UI/MenuBarController.swift` | NSStatusItem + popover host |
| `app/JuiceMount/Sources/JuiceMount/UI/MenuPopoverView.swift` | Menu popover SwiftUI view |
| `app/JuiceMount/Sources/JuiceMount/UI/SearchWindowView.swift` | Search window with QuickLook |
| `app/JuiceMount/Sources/JuiceMount/UI/QuickLookCoordinator.swift` | QLPreviewPanel bridge |
| `app/JuiceMount/Sources/JuiceMount/UI/PreferencesWindowView.swift` | Preferences tabs |
| `app/JuiceMount/Resources/Info.plist` | Bundle Info.plist (LSUIElement, sandbox keys) |
| `scripts/build-app.sh` | Full build pipeline |
| `scripts/build-cli.sh` | CLI-only build with codesigning |
| `scripts/install.sh` | Install to /Applications + LaunchAgent |
| `scripts/com.juicemount.agent.plist` | LaunchAgent definition |
| `internal/jmlog/` | Structured logging package (Phase 3) |
| `internal/metrics/` | Latency histograms + /metrics HTTP server (Phase 3) |

---

## 2026-03-31 — Code Audit & Full-Stack Overhaul

### Summary
Comprehensive code audit identified 8 correctness bugs, 8 performance issues, and 8 architectural gaps. All critical items addressed. JuiceFS FUSE mount management integrated into the JM5 process — JM5 is now a complete self-contained stack.

---

### Correctness Fixes

1. **Race condition in inode counter** (`nfs/handler.go`)
   - `inodeCounter` was bare `uint64` incremented without synchronization across goroutines
   - Fixed: changed to `atomic.Uint64`

2. **MemoryBuffer never invalidated on writes** (`nfs/handler.go`)
   - A file cached in MemoryBuffer would serve stale data after NFS writes, renames, or deletes
   - Fixed: `writeFile.Close()`, `Rename()`, and `Remove()` now call `memBuf.Invalidate()`

3. **writeSizes map leaked memory** (`nfs/handler.go`)
   - `trackWriteSize()` added entries but nothing ever removed them
   - Fixed: `writeFile.Close()` deletes the entry after use

4. **Remove() deleted from FUSE in background** (`nfs/handler.go`)
   - Returned success to NFS client before the file was actually removed on disk
   - Fixed: FUSE `os.Remove()` is now synchronous

5. **FDPool double-check race** (`nfs/fdpool.go`)
   - `Get()` and `GetWrite()` accessed entry fields outside the lock after the double-check
   - Fixed: all entry access is now under the lock

6. **UID/GID=0 on metadata-cached entries** (`metadata/types.go`, `nfs/handler.go`)
   - `metadata.FileInfo.Sys()` returned `*metadata.Entry` which the NFS attribute builder didn't recognize, falling back to UID=0/GID=0 (root:wheel)
   - macOS Finder showed red "no access" minus signs on every folder
   - Fixed: `Sys()` now returns `*syscall.Stat_t` with the current user's UID/GID
   - Same fix applied to `rootDirInfo`

### Performance Improvements

1. **O(1) ListChildren** (`metadata/store.go`)
   - Added `childrenIdx map[string]map[string]*Entry` (parent -> children)
   - `ListChildren()` was O(total entries) scanning all 147K entries per ReadDir
   - Now O(children count) — direct map lookup
   - All 8 mutation points (Insert, Delete, BulkInsert, etc.) maintain the index

2. **READ/WRITE buffer pools** (`internal/nfs/nfs_onread.go`, `nfs_onwrite.go`)
   - Added `sync.Pool` for 1MB read data buffers (eliminates per-RPC allocation)
   - Response writers use the existing `responseBufferPool` instead of `bytes.NewBuffer([]byte{})`

3. **Pre-serialized GETATTR XDR** (`internal/nfs/nfs_ongetattr.go`)
   - Already implemented in codebase; now works correctly with the UID/GID fix
   - 88-byte cached response body, zero XDR marshaling on cache hit

4. **BulkClearLocalOnly** (`metadata/store.go`, `metadata/redis.go`)
   - Discovered during testing: `syncMetadata()` called `ClearLocalOnly()` individually for 147K entries (147K SQLite UPDATE transactions)
   - Added `BulkClearLocalOnly()` that batches 500 per transaction
   - Redis sync time on cell hotspot: >60s timeout -> 85s pass; on 10GbE: ~7s

5. **Readahead uses FDPool** (`nfs/readahead.go`)
   - Prefetch goroutines now reuse pooled file descriptors instead of opening new ones

### Architecture Changes

1. **Removed double handle caching** (`nfs/server.go`)
   - `helpers.NewCachingHandler` wrapper was adding UUID-based LRU handles on top of our deterministic inode-based handles
   - Removed: NFS handler now served directly, eliminating UUID allocation, LRU eviction, and mutex contention

2. **Bounded prefetch goroutines** (`nfs/handler.go`)
   - Recursive `prefetchChildren` could spawn unbounded goroutines
   - Fixed: non-blocking semaphore acquisition before spawning sub-prefetches

3. **TCP keepalive** (`nfs/server.go`)
   - Added `SetKeepAlive(true)` + `SetKeepAlivePeriod(30s)` on NFS connections
   - Stale client connections (laptop sleep, WiFi drop) are now detected and cleaned up

4. **Graceful shutdown ordering** (`cmd/jm5/main.go`)
   - Replaced defer-based shutdown with explicit ordered sequence:
     unmount NFS -> stop server -> stop handler -> stop health -> stop Redis -> close SQLite -> unmount FUSE

5. **Stale prefetch map cleanup** (`nfs/handler.go`)
   - `prefetched` map entries now evicted after 2 minutes by the existing cleanup loop

6. **JuiceFS FUSE mount management** (`health/fuse.go`, `cmd/jm5/main.go`)
   - JM5 now mounts JuiceFS FUSE automatically on startup (no manual `juicefs mount` needed)
   - Background monitor checks mount health every 10s, auto-remounts on crash
   - Kills stale JuiceFS processes before remount
   - FUSE mounted at hidden `~/.juicemount/fuse-internal` (invisible to user)
   - Users only see the NFS volume at `/Volumes/zpool`
   - `--no-fuse` flag for testing/development

7. **Real FUSE health check** (`health/monitor.go`)
   - Old check: `os.Stat(fusePath)` — passes even when FUSE is unmounted (directory still exists)
   - New check: verifies mount table entry exists AND `ReadDir` responds within 5s

### Dead Code Cleanup
- Removed unused `cacheWarm` field from ReadaheadManager
- Removed dead `rdb` creation in main.go (was printing a pointer address)
- Removed unused `context` import in cbridge.go

### Test Fixes
- `TestReadCachedBlock`: added 30s context timeout and reduced scan iterations (was hanging forever over slow networks)
- `TestFileInfo`: updated to expect `*syscall.Stat_t` from `Sys()` instead of `*metadata.Entry`
- `ReadaheadManager` test calls updated for new constructor signature and `Stats()` return values

---

### Files Modified (16 files)

| File | Changes |
|------|---------|
| `cmd/jm5/main.go` | FUSE manager integration, graceful shutdown, dead code, flags |
| `nfs/handler.go` | atomic inode, membuf invalidation, writeSizes cleanup, sync Remove, bounded prefetch, prefetched cleanup, rootDirInfo UID/GID |
| `nfs/server.go` | Removed CachingHandler wrapper, TCP keepalive |
| `nfs/fdpool.go` | Double-check race fix |
| `nfs/readahead.go` | FDPool integration, removed unused field |
| `nfs/readahead_test.go` | Updated constructor and Stats() calls |
| `metadata/store.go` | Children index, BulkClearLocalOnly |
| `metadata/types.go` | Sys() returns *syscall.Stat_t with correct UID/GID |
| `metadata/redis.go` | Uses BulkClearLocalOnly |
| `metadata/store_test.go` | Updated TestFileInfo for new Sys() |
| `cache/reader_test.go` | Context timeout on TestReadCachedBlock |
| `internal/nfs/nfs_onread.go` | Buffer pool for read data + response |
| `internal/nfs/nfs_onwrite.go` | Buffer pool for response |
| `health/fuse.go` | NEW — JuiceFS FUSE mount lifecycle manager |
| `health/monitor.go` | Real FUSE health check (mount table + readdir) |
| `bridge/cbridge.go` | Dead code cleanup |
