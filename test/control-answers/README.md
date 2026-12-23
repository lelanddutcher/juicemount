# Control answers lab

The app asks juicefs things through a hidden file in the root of the mount, `.control`, and a second one for urgent questions,
`.jmcontrol`: reserve file numbers, make a folder, create small files, pin, set the link policy, refresh. One exchange is: open, write
one message, read the answer behind it, close. This lab checks that each exchange gets **its own** answer.

On macOS that went wrong. All descriptors of the file share one buffer in juicefs, which is dropped at the last close, by the number of
the process that closes. When the app starts a helper program, the child holds a copy of the descriptor for a moment. Its close is then
the last one, our buffer stays, and the next exchange reads the old answer. See
`third_party/juicefs/pkg/vfs/jm_control_exchange.go` and `nfs/jfs_control_wire.go`.

    test/control-answers/run.sh                                  # all parts, about 5 minutes
    CA_PARTS=probe CA_PROBE="-n 40" test/control-answers/run.sh  # a short look
    CA_TREE=/path/to/other/tree CA_PROBE=--plain test/control-answers/run.sh   # the same against another build

It needs Docker with `/dev/fuse`, a C compiler and Go. It makes two containers named `jm-control-answers-*` and removes them. No port
is published. Exit 1 means that a check failed. The other settings are at the top of `run.sh`.

| Part | What it does | Must be |
|---|---|---|
| `probe` | `probe.py`: each kind of message on both files, while a child shares the descriptor for 0, 5, 50 or 500 ms after the answer, or closes it while the message runs; then 8 threads at once. The kind `large` sends new files of 70 KB, 300 KB and 1.9 MB in one message, which the kernel hands on in parts | 0 wrong, 0 unknown |
| `threads` | the app's own client, 8 threads at once, a child about every 5 ms (`TestControlLiveThreadsAtOnce`) | 0 wrong, 0 unknown |
| `files` | the app's uploader sends 12,000 small new files, a child every 100 ms (`TestControlLiveSmallFiles`) | 0 conflict copies, 0 failed, all sent the direct way |
| `large` | the app's own client with the same large messages (`TestControlLiveLargeMessages`); then with parts that come at other places than juicefs expects (`TestControlLivePartsNumberedOtherwise`) | all bytes right; every file uploads |

## The macOS stand-in

Linux does not show the fault: every open has its own buffer. So `run.sh` builds juicefs with `standin/standin.go.txt`, which uses one
buffer per process and passes on one FLUSH, at the last close, with the number of the process that closes. No file of the product
changes for this. `CA_STANDIN=0` leaves it out.

What only a Mac can show: when macFUSE really sends the FLUSH and with which process number, and that every new descriptor starts to
write at offset 0.

## On a Mac

Mount a private volume with the juicefs of the app, for example at `~/jm-control-lab`. Then:

    python3 test/control-answers/probe.py ~/jm-control-lab probe           # as this app sends: exit 0
    python3 test/control-answers/probe.py --plain ~/jm-control-lab probe   # as an app from before the ids sends: exit 0
    JM_TEST_CONTROL_MOUNT=~/jm-control-lab JM_TEST_CONTROL_HOLD=50ms go test ./nfs -count=1 -v -run '^TestControlLive'

`probe.py` prints one table and ends with 0 (every answer was right), 1 (one was not) or 2 (it could not run; a juicefs without ids needs
`--plain`). It makes files and folders on the volume. Never run it on a volume that somebody uses.
