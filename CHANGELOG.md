# JuiceMount Changelog

## Unreleased

### App

- The menu says when a file has two versions. When somebody else saved a file while you
  worked on it, your save goes to a file of its own beside it, and the open window still
  showed the old name. Now the menu-bar icon gets an orange mark, and the menu names the
  file and shows both versions in Finder. This goes away when you open the other version.
- A file that a teammate has just saved opens at once on another Mac. Before, a
  new file was "no such file" there for about two seconds after it had reached
  the server, and a file that was saved the way TextEdit does it for about one
  second. With a slow connection it took three to seven seconds. The cause: the
  server says only that a folder changed, and the app read that folder a moment
  later (after 0.2 to 1.5 seconds, so that many changes cost one read). A program
  that asked in between got the old list, and macOS keeps the answer "no such
  file" for one to two seconds more. Now a question about a folder that is known
  to have changed has that folder read at once. A question for a name that the
  list lacks, for the folder itself and for its list waits for that read, for at
  most 1.5 seconds. While a teammate copies into a folder, programs stand still for
  at most 1.5 seconds in 20 for that folder, and for at most 4 seconds in 20 for
  all folders together. Nobody waits for a folder that takes longer than that to
  read, or when the server does not answer. Nothing more is asked of the server for a
  folder that nobody changed. Nothing waits while this Mac saves or uploads itself, and nothing
  changes offline.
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
- Without macFUSE, a read over a slow link could end in "input/output error" about a
  second after it began. The helper process saw the end of the time for the call a
  moment before the app did, and the app took that for an error of the file. Now the
  Mac asks again, as after every other answer that comes too late.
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
- `ls` and Finder answer at once beside a program that writes a large file. macOS took
  each new date of that file for a change by another computer: it wrote out all that it
  held of the file before it answered, up to 18 s on a slow link. JuiceMount now tells it
  which changes are its own.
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

