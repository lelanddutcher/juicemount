# Lifecycle check

The volume must come back by itself after quit, logout, restart, update and power loss. Two checks cover this.

**In CI, on every change.** These need no Mac app:

- `bridge/lifecycle_matrix_test.go` runs every pair of last event and next action against the real intent, journal,
  owner and shutdown code. After each pair it also proves that Stop, then Start, still works.
- `bridge/serving_handover_test.go` covers the hand-over between two versions, and Quit while stopped.
- `app/JuiceMount/Tests/LifecycleDecisionProbe.swift` covers the app's side of both.
- `test/lifecycle/test_run.sh` checks the script below with stand-in commands.

**On a real Mac, before a release.** `run.sh` measures the installed app. Target for every row: the volume is mounted and
writable within 60 seconds, with 0 alerts.

## Before the run

- Use a test Mac or a virtual machine, a test server and a test volume. Power is cut on purpose.
- Use two signed, notarized builds: the released one and the new one.
- Give the terminal the Accessibility permission. Without it the script cannot count alerts, and the row fails.
- Turn "Start at login" **off** for one full run and **on** for another.
- The script never forces an unmount and never kills a process. It writes one small file on the volume and removes it.
- Allow administrator prompts only in step 1.

## Run

1. Install the released build. Finish the setup, including both switches in Login Items. Click Start and answer the prompts.
2. `./run.sh begin /Volumes/<name>`, then `./run.sh start`
3. `./run.sh quit`, then `./run.sh relaunch`
4. `./run.sh arm restart`, then choose Restart from the Apple menu. Log in and touch nothing for 60 seconds.
5. `./run.sh arm logout`, log out, log in, wait 60 seconds.
6. `./run.sh update <new JuiceMount.app>`. Repeat the whole run once with a real "Check for Updates".
7. `./run.sh arm power-off`, start copying a large file to the volume, then cut the power (virtual machine: stop it
   without a shutdown). Start the Mac, log in, wait 60 seconds. The copied part must upload.
8. `./run.sh finish` prints the table and fails if any row failed.

## Check by hand

| Step | Do | Expected |
|---|---|---|
| Stopped volume | Stop everything, then Cmd-Q. Then Restart from the Apple menu | No question. The restart is not blocked. The volume stays off after login |
| Power loss, then update | Arm `power-off`, cut the power, replace the app before the first login | Mounted; no file deleted by hand |
| Cancelled prompt | New user account, Start, click Cancel. Then Mount Now. Then Stop everything, Start | Each button works |
| Upload running | Save a large file, choose Stop everything and confirm | It stops. The file uploads after the next Start |
| Update with an open file | Quit anyway with a file open, update, open the app | The menu names the app that holds the file. After it closes, the volume comes back |
