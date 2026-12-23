# Trash lab

In the standard install the Manager's container has no mount of the volume.
This lab shows that a user can still list, restore and empty deleted files
there, that nothing is lost when things go wrong in the middle, and that the
farm leaves nothing in the trash.

It runs `server/docker-compose.yml` as it is, in private containers: Redis,
the proxy, the object store, the volume's own mount and the Manager. Three
enrolled clients play Macs. Two are JuiceFS mounts. On the third runs
JuiceMount's server (`cmd/jm5`), mounted with the kernel's NFS client, as on a
Mac.

```sh
test/trash-lab/lab.py                      # everything
test/trash-lab/lab.py --only kinds,both    # some parts
test/trash-lab/lab.py --keep               # leave the containers for a look
```

It needs Docker with Compose v2, Go, a static libc for cgo, `/dev/fuse` and,
for `see`, the kernel's NFSv3 client. It prints one line for each check and
ends with status 1 if one is wrong. `--subnet` moves its network, `--work`
its data folder.

| Part | What happens | Right when |
| --- | --- | --- |
| `kinds` | 200 things of every kind (odd names, links, attributes, empty and 5 MB files, a folder tree) are deleted and restored. One more is restored while its name is in use. | Equal SHA-256, size, times, mode, owner and attributes; the file that has the name now is untouched. |
| `both` | Two people restore the same file at the same moment, 20 times. | One gets the file, the other reads where it is. The Manager refuses the second request itself, so 40 more go to two helpers without a Manager. |
| `see` | A file and a folder are restored while JuiceMount's server is connected. | It shows them at most 1 s later than a teammate's new file (a folder: 1.5 s, one look of the NFS client more), with the bytes that were deleted, and still does later. |
| `kill` | The Manager is killed (`SIGKILL`) in five folder restores and in an empty. | Every file has exactly one place; nobody sees half a folder; a deletion counts also what is inside the folder already; the next try finishes; other files are the same. |
| `farm` | 1,000 farm jobs: 500 clips, then other pictures and sound in the same clips. The tests of the farm's file code run on a JuiceFS mount. Then the farm is stopped while Redis does not answer. | 0 entries in the trash, no temporary file left; every poster, strip, waveform and manifest is whole and not the one of the first round; a user's deleted clip is there; the farm's container ends by itself in under 10 s. |
| `many` | 100,000 entries. | First page under 2 s, Manager under 300 MB, all removed. |
| `enforce` | The same with project leases enforced. | A project that a Mac edits is refused by name, and works when it is free. |

`JM_LAB_MANAGER_IMAGE`, `JM_LAB_RESPPROXY_IMAGE` and `JM_LAB_BIN` (a folder
with `jm5`, `jmfarm` and `derivtest`, the tests of `internal/derivatives`) test things built elsewhere.

One setting differs from a real install: the proxy may reuse its local ports
at once (`net.ipv4.tcp_tw_reuse`). Without it, making the 100,000 entries in a
minute can use up the proxy's ports, and it refuses some of the deletes.

What it does not show: a real Mac (macOS keeps its own caches on top of the
NFS server), a real NAS, and the hour that JuiceFS waits before it deletes the
objects of an emptied trash.
