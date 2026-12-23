# Lifecycle check

The volume must come back by itself after quit, logout, restart, update and power loss. Two checks cover this.

**In CI, on every change.** These need no Mac app:

- `bridge/lifecycle_matrix_test.go` runs every pair of last event and next action against the real intent, journal,
  owner and shutdown code. After each pair it also proves that Stop, then Start, still works.
- `bridge/serving_handover_test.go` covers the hand-over between two versions, and Quit while stopped.
- `app/JuiceMount/Tests/LifecycleDecisionProbe.swift` covers the app's side of both.
- `test/lifecycle/test_run.sh` checks the script below with stand-in commands.

**On a real Mac, before a merge or a release.** `run.sh` measures the installed app. Target for every row: the volume is
mounted and writable within 60 seconds, with 0 windows or alerts and 0 password prompts.

## Never on a Mac whose volume holds real work

The run kills the app and the service, replaces the app, and stops the system during uploads. Use a test Mac or a virtual
machine, a test server and a test volume. `begin` refuses a Mac that already has a JuiceMount volume, app or settings that
this test did not create. Only a person at a terminal can overrule that, by typing an exact sentence.

The Mac ends on the test build, and the test volume keeps the folder `juicemount-lifecycle-copy`. Erase both afterwards.

## Before the run

- Three signed, notarized builds. **RELEASED**: the released build. **A** and **B**: two builds of the new code from two different
  commits. The hand-over between A and B is the new part; the released build only shows the older path.
- "Start at login" **off**. Then only the background service can bring the volume back.
- **A virtual Mac on Apple silicon cannot load macFUSE**, also when recovery mode allows kernel extensions (macOS 26.6.2,
  macFUSE 5.4.0: "Error creating linked manifest"). There, run A and B without it: after `begin` and before the app opens for
  the first time, `defaults write com.juicemount.app engineLevel -string direct`. Leave out the RELEASED steps, because that build
  needs macFUSE. This covers the service, the hand-over and the user's volume. It does not cover the macFUSE mount: that needs
  a physical test Mac.
- FileVault off and automatic login on. Then an agent can do `restart` and `crash` alone. Without it, a person logs in.
- `sudo` without a password for the test user. Without it, a person does those two steps (see below).
- Run `begin` **before** JuiceMount is installed for the first time.

## The run

`./run.sh plan` prints this list. `agent`: also over SSH, nobody at the screen. `person`: at the screen.

```plan
agent  | ./run.sh begin /Volumes/<name>
person | Install the RELEASED build, finish the setup, click Start, answer the prompts
person | ./run.sh start
agent  | ./run.sh quit
agent  | ./run.sh relaunch
agent  | ./run.sh update-mounted <A.app>
agent  | ./run.sh service-kill
agent  | ./run.sh update <B.app>
agent  | ./run.sh update-mounted <A.app>
agent  | ./run.sh update-open <B.app>
agent  | ./run.sh restart
agent  | ./run.sh crash
person | Click Stop everything
person | ./run.sh arm stopped-restart
person | Apple menu, Restart. Log in, wait 60 seconds
person | ./run.sh arm stopped-logout
person | Log out, log in, wait 60 seconds
person | Click Start, wait until the volume is there
person | ./run.sh arm logout
person | Log out, log in, wait 60 seconds
person | Click Stop everything, then: sudo cp /etc/hosts /Volumes/<name>/juicemount-lifecycle-kept
person | Click Start. Expected: no password prompt, the volume, and a message that names 1 file and opens its folder
person | ./run.sh note kept-files PASS|FAIL "<what you saw>"
person | Click Stop everything, then: sudo rmdir /Volumes/<name>
person | Click Start and Cancel the password prompt. Click Mount Now and type the password
person | ./run.sh note cancelled-prompt PASS|FAIL "<what you saw>"
person | Click Stop everything
agent  | ./run.sh install <RELEASED.app>
person | Click Start, wait until the volume is there
agent  | ./run.sh update <A.app>
agent  | ./run.sh finish
```

An agent alone does the first 12 lines, except the setup. A person is needed for one setup and one sitting of about
15 minutes. Close all JuiceMount windows before `start`, because an open window counts. If macOS asks whether "bash" may
use a network volume, click Allow.

Each step prints one row and has a time limit. A step that comes over SSH runs in the session at the screen by itself.

- `restart` quits the app as macOS does, then restarts. `crash` copies files, then stops the system without a shutdown.
- Without `sudo`: `./run.sh arm restart` and restart from the Apple menu. `./run.sh arm crash`, copy files, cut the power.
  For a virtual machine, the host can stop it in the same way.
- `update-mounted` ends the app as a crash does, so the previous service still holds the volume.
- `update-open` also keeps a file open for longer than one release attempt. The volume must stay, then hand over.
- Updating from the released build after a Quit is also the case "Stop on the old build, then update": that build writes
  the same record for both. The volume comes back this one time. This is intended.

## Reading the result

| Result | Meaning |
|---|---|
| `PASS` | The target is met |
| `FAIL` | It is not. One such row decides against the merge |
| `HAND` | The volume is right, but the script could not count windows. Look at the screen, then `./run.sh note <step> PASS\|FAIL "<what you saw>"` |

`finish` prints the table, what is missing, and `VERDICT: MERGE` or `VERDICT: DO NOT MERGE YET`. A step that stops with
"nothing was done" or "not measured" writes no row: fix the cause and run it again.

`restart`, `crash` and `logout` need no password. JuiceMount closes the folder `/Volumes/<name>` and puts a marker file into it,
so that macOS keeps the folder ([docs/mount-folder.md](../../docs/mount-folder.md)). `folders.tsv` holds the folder before and
after each login. `after: missing` there means that macOS removed the folder all the same: that is a `FAIL`, not a wait.

## By hand before a release, not for the merge

| Step | Do | Expected |
|---|---|---|
| Real update | Use "Check for Updates" in the released build | As the `update` row |
| Real power cut | Cut the power of a physical Mac during a copy | As the `crash` rows |
| Start at login on | Restart with the setting on | Mounted, no window |
| Two copies | Open a second copy of another build while the first has the volume mounted | The second copy refuses. The first keeps its volume |
| Open file | During `update-open`, open the menu | It names the app that holds the file |
