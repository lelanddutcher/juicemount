# The mount folder in /Volumes

The volume appears at `/Volumes/<name>`. Only an administrator can make a folder there, so macOS asks for a password when
JuiceMount makes it. macOS also removes that folder at every unmount when it is empty.

## What JuiceMount keeps in it

JuiceMount puts one hidden, empty file into the folder, `.juicemount-mount-point`, and closes the folder to writing (mode
`0500`). So the folder stays, and the volume comes back after a quit, a crash, an update or a restart without a password. While
the volume is away, a program that writes to `/Volumes/<name>` gets "permission denied". It does not fill the Mac's own disk.

The folder also stays closed after **Stop everything** and after you quit. A copy that still runs then gets the error at once, and
the next **Start** needs no password, also after a restart of the Mac.

## Files that were put there while the volume was away

Finder can still copy into the folder after it asks for an administrator password. Such files are only on this Mac. The next
mount would hide them. So JuiceMount first moves them to `~/JuiceMount files kept from <name>/<date and time>/`, and the app
says so once. It deletes nothing and replaces nothing.

If a file cannot be moved, JuiceMount does not mount. The message names the file and the folder. Move the file in Finder, then
click **Mount Now**.

## Ejecting the volume

Eject the volume in Finder and it stays away. Uploads go on. It comes back with **Mount Now**, when you open JuiceMount the next
time, or at the next login. The menu says "Ejected" and shows **Mount Now**. Files that wait for upload stay on this Mac, and
their upload goes on.

When the server is away and the local buffer is full, a program that writes waits for room. An eject ends that wait: the program
gets an error, its file is not complete, and the volume goes. Copy that one file again later. If the program does not close its
file in time, Finder says that the volume is in use. Eject it once more then.

A forced eject (Force Eject in Finder, `umount -f`) can cut a program in the middle of a save. If it was writing a file that the
server already had, the server keeps the whole old file, and the part that came is in the menu's list of files that are not on
the server. The same holds when macOS drops the volume or gives it up. Two kinds of saves have no such protection, because their
bytes go into the server's file at once: a save for which this Mac has no room for a copy of the file, and a program that
changes a part of a file and does not start it again from its beginning. An ordinary eject waits until no program has a file
open, so its saves are whole and are uploaded. A new file is uploaded as its program left it.

JuiceMount mounts the volume again by itself only when nobody ejected it: after a crash of its service, when the volume had
stopped answering, when macOS dropped it while the Mac slept, or when it went away while JuiceMount's service stood still. When
JuiceMount cannot tell, it takes the volume for ejected. One exception: a forced eject (`umount -f`) while the service stands still
looks the same as a volume that macOS dropped, so the volume comes back once. Eject it again and it stays away. The same holds for
a volume that macOS has given up.

## A volume that gets no answer for 5 minutes

JuiceMount mounts the volume with the macOS option `deadtimeout=300`. When the volume gets no answer at all for 5 minutes, macOS
gives it up: it removes the volume, or it leaves it in the list of volumes and answers every call on it with an error. JuiceMount
mounts the volume again in both cases, within about one minute after its service goes on. "Try later" is an answer, so a server
that is away does not end the volume.

- **Open files.** When the service stands still for 5 minutes and then goes on, files that were open on the volume get an error, and
  data that macOS had not sent yet is lost. We keep it so, because a service that never comes back would otherwise block every program
  that touches the volume until the Mac restarts.
- **Late changes.** While one read waits long for the server, macOS may show older sizes, dates and rights for the other files of the
  volume, so a teammate's change can show later. MacBooks always did this; with the option a Mac without a battery does it too.

To turn it off, click **Stop everything**, run these two commands in Terminal and click **Start**. This holds until you log out. A number
from 60 to 3600 in place of `0` sets another time in seconds. The second command is needed: JuiceMount's service goes on after a
Quit, and it reads the value only when it starts.

```sh
launchctl setenv JM_NFS_DEADTIMEOUT 0
launchctl kickstart -k gui/$(id -u)/com.juicemount.serving
```

## Two accounts on one Mac

The folder belongs to the account that mounted the volume first, and it stays when that account logs out. When another account
mounts a volume of the same name, JuiceMount says who owns the folder. Click **Mount Now** and type the password of an
administrator: macOS then gives the folder to this account. That happens only while nothing is mounted there and the folder is
empty but for the hidden file. JuiceMount never takes over a folder with other files in it. The first account gets the folder back
in the same way.

## Removing the folder

The folder stays in `/Volumes` when you only move the app to the Trash. `scripts/uninstall.sh` removes it. Without that script an
administrator removes it with these two commands in Terminal, while the volume is not mounted. The second command refuses a folder
that still holds files. When the name has a `'` in it, type `'\''` in its place:

```sh
sudo rm '/Volumes/<name>/.juicemount-mount-point'
sudo rmdir '/Volumes/<name>'
```

## Going back to JuiceMount 0.5.2 or older

1. Click **Stop everything**. That closes the records of the volume, which the older version reads.
2. Quit JuiceMount and replace the app.
3. Restart the Mac. The older version refuses the background service of the newer one while it runs.
4. Open Terminal and run this one line, with the name of your volume at its end in place of `<name>`. It takes the hidden file out
   and opens the folder, which the older version needs. It changes nothing while a volume is mounted there, or when the folder holds
   other files. Leave the `'` before and after the name. When the name itself has a `'`, type `'\''` in its place. Run the line
   after the restart: macOS can remove an open, empty folder at a restart, and the older version then asks
   for a password.

```sh
sh -c 'd="/Volumes/$1" m=.juicemount-mount-point; if mount | grep -qiF " on $d ("; then echo "Nothing changed: a volume is mounted at $d."; exit 1; elif [ -L "$d" ] || [ ! -O "$d" ] || [ "$(ls -A "$d")" != "$m" ] || [ -s "$d/$m" ]; then echo "Nothing changed: $d is not there, is not yours, or holds other files."; exit 1; fi; chmod 700 "$d" && rm -f "${d:?}/${m:?}" && echo "Open: $d"' sh '<name>'
```

5. Open the older version. Files that wait for upload are still there.

Older versions refuse a folder with a file in it, and the records of a volume that was not stopped. If the older version is already
installed and still refuses after step 4, install the newer one again and begin at step 1.
