# The mount folder in /Volumes

The volume appears at `/Volumes/<name>`. Only an administrator can make a folder there, so macOS asks for a password when
JuiceMount makes it. macOS also removes that folder at every unmount when it is empty.

## What JuiceMount keeps in it

JuiceMount puts one hidden, empty file into the folder, `.juicemount-mount-point`, and closes the folder to writing (mode
`0500`). So the folder stays, and the volume comes back after a quit, a crash, an update or a restart without a password. While
the volume is away, a program that writes to `/Volumes/<name>` gets "permission denied". It does not fill the Mac's own disk.

## Files that were put there while the volume was away

Finder can still copy into the folder after it asks for an administrator password. Such files are only on this Mac. The next
mount would hide them. So JuiceMount first moves them to `~/JuiceMount files kept from <name>/<date and time>/`, and the app
says so once. It deletes nothing and replaces nothing.

If a file cannot be moved, JuiceMount does not mount. The message names the file and the folder. Move the file in Finder, then
click **Mount Now**.

## Ejecting the volume

Eject the volume in Finder and it stays away. Uploads go on. It comes back with **Mount Now**, when you open JuiceMount the next
time, or at the next login.

JuiceMount mounts the volume again by itself only when nobody ejected it: after a crash of its service, when the volume had
stopped answering, or when macOS dropped it while the Mac slept. When JuiceMount cannot tell, it takes the volume for ejected.

## Two accounts on one Mac

The folder belongs to the account that mounted the volume first, and it stays when that account logs out. When another account
mounts a volume of the same name, JuiceMount says who owns the folder. Click **Mount Now** and type the password of an
administrator: macOS then gives the folder to this account. That happens only while nothing is mounted there and the folder is
empty but for the hidden file. JuiceMount never takes over a folder with other files in it. The first account gets the folder back
in the same way.

An administrator can also remove the folder in Terminal, while the volume is not mounted. The second command refuses a folder that
still holds files:

```sh
sudo rm /Volumes/<name>/.juicemount-mount-point
sudo rmdir /Volumes/<name>
```

## Going back to JuiceMount 0.5.2 or older

Older versions refuse a folder with a file in it. Click **Stop everything** before you install the older version: that takes the
hidden file out and opens the folder. If the older version is already installed, run these two commands while the volume is not
mounted:

```sh
chmod 700 /Volumes/<name>
rm /Volumes/<name>/.juicemount-mount-point
```
