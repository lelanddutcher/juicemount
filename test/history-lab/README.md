# History lab

Shows that the version history (`docs/HISTORY.md`) keeps every save that
replaces a file, gives each one back with the same bytes, and loses none when
things go wrong. It runs the stack of the trash lab (`test/trash-lab`): the real
compose file, the proxy, client mounts that play Macs, and JuiceMount's server
behind the kernel's NFS client.

```sh
test/history-lab/lab.py                    # everything
test/history-lab/lab.py --only saves,last  # some parts
test/history-lab/lab.py --keep             # leave the containers for a look
```

It needs what the trash lab needs. `JM_LAB_MANAGER_IMAGE`,
`JM_LAB_RESPPROXY_IMAGE` and `JM_LAB_BIN` work here too.

| Part | What happens | Right when |
| --- | --- | --- |
| `saves` | 100 saves by "temporary file, then rename" through JuiceMount's own upload, each waited for on the server; saves in place too. | 100 versions, 100 copies with the SHA-256 of what was saved; 0 live files changed; 0 new objects; a save in place is shown as one. |
| `last` | Then: the trash runs out, `gc --delete`, `compact`, and the metadata is dumped and loaded into an empty Redis. | The same 100 versions, all with the same SHA-256, after each step. |
| `programs` | 20 saves each in the steps that TextEdit, Preview and Blender make on a Mac, on a client mount (with `--upload`: through JuiceMount's own server). Then: remove the versions of a file, rename a file, move the history folder, empty the trash without it. | Each former save is in the one list of its file and comes back with the same SHA-256; 0 live files changed; every refusal has a way out. |
| `names` | JuiceMount's own server: files of each kind are hidden as macOS does it (`.nfs.<number>`); 20 saves in Preview's way; 80 saves at any moment of the upload before. | The app writes the right name down, or none where it must not; programs do not see it; 20 versions of 20; no version in the list of a wrong file. |
| `direct` | The same with a JuiceMount that has no mount of the volume (`JM_ENGINE=direct`). | The same. |
| `many` | 100,000 entries in the trash, 10,000 of them versions; then `rm -rf` of a folder with 10,000 project files. | A pass under 60 s, Redis busy at most half of the time, 0 failed. |
| `kill` | The Manager is killed 20 times at random moments of a pass; Redis goes away in one. | 0 versions lost or twice, 0 live files changed, the next pass finishes. |
| `enforce` | A restore with the project leases enforced. | Refused by name while a Mac has the project, and works after. |

What it does not show: the real programs (a script repeats the steps that were
measured with them), and the days that the rules about time need (`internal/voltrash` tests those with
another clock).
