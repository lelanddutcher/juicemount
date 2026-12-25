# Save-dates lab

An application remembers the date of a file it saved, to the nanosecond, and warns that another application changed the file when
it finds another one. So one save must have one date. This lab saves files through one client in the ways Mac apps do, reads each
date 20 times a second for 90 seconds, and compares it with the server's file and with a second client of the same volume.

    test/save-dates/run.sh                          # 200 saves in each of 6 ways, about 8 minutes
    SD_N=20 SD_WATCH=15s test/save-dates/run.sh     # about 2 minutes
    SD_JM5=/path/to/other/jm5 test/save-dates/run.sh   # the same against another build
    SD_TIME=1 SD_ROUNDS=5 SD_JM5=OLD SD_JM5_B=NEW test/save-dates/run.sh    # two builds in turn: the time per WRITE and how often the date moves; the uploads are in jm5-a.log and jm5-b.log ("drain-phase")

It needs Docker with `/dev/fuse`. It makes one private network and three containers named `jm-save-dates-*`, and removes them.
Exit 1 means that a date moved.

| Field of the report | Meaning | Must be |
|---|---|---|
| `one_date` | saves that had one date all the time | all |
| `last_date_is_the_apps` | the last date is the one the program set (`cp -p`, `ditto`) | all |
| `server_has_it`, `second_client_same` | the server's file and the second client have the same nanoseconds at the end | all |
| `second_client_one_date` | the second client saw no other date on the way | no limit: an in-place save is several writes, and a renamed save is listed there before its upload |
| `same_after_rename`, `same_after_rename_on_second` | the date after a rename (half of the files), here and on the second client | half |
| `peer_save_moves_it` | another client's save, dated 1 ns earlier, moves the date (the other half) | half |
| `busy`: `date_moves`, `date_moves_on_second` | moves of the date for 50 WRITEs in place in 5 seconds; macOS drops its pages at each | at most 10 here (one a second, and two at the start) |
| `waiting_same`, `uploaded_same` | the dates after a normal quit and a new start | all |

The client is not macOS. It shows what the server answers, not what the Mac caches.
