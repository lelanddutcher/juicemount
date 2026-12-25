# Version history

The server keeps the old versions of project files. You can bring one back as a copy beside the file. This costs no upload
and no download, and the file itself never changes. **It is off until you switch it on**: Manager, **Version history**,
**Folders**.

## How it works

A program that saves a project usually writes a new file and puts it in the place of the old one. The old one goes to the
volume's trash. Every 5 minutes the Manager takes old versions of project files out of the trash and puts them in a folder
of their own, `/.juicemount/history`. It only gives them another name there: no data is copied. So the trash must be on
(**Trash**, 1 day or more). With the trash off the page says that the history cannot work.

A history belongs to a folder and a file name.

| What you do | The history |
|---|---|
| Rename or move the folder | goes with the folder |
| Rename the file, or move it to another folder | stays under the old name in the old folder, for 90 days; the new name starts a new one |
| Delete the file | keeps its last content too, for 90 days |
| Make a file with that name again within the 90 days | goes on |
| Delete the folder | stays for 90 days. The page lists it at the top under its last path. A version comes back in the folder "Restored versions" |

The last content of a **deleted** file first stays in the trash, so you can restore the file or its folder there as always. The
history takes it when a quarter of the time in the trash is left (after 5 days and 6 hours of 7 days). The list shows it from the
start. If the Manager does not run in that last quarter, the trash lets go of it: the card names the time until which nothing is
lost, and says it when something was. A folder that you restore from the trash in the last quarter comes back without its
project files. The answer says how many are in the history.

### Former saves count as the file

Most programs move the old file away before they put the new one in its place. The history knows these names and shows one list on
the page of the file. A version that had another name than the page says so:

| Name | Program |
|---|---|
| `NAME.blend1` to `NAME.blend32` | Blender |
| `NAME.sb-XXXXXXXX-YYYYYY` | programs that use Apple's document classes |
| `NAME.bak`, `NAME~` | several. A file `x.bak` without an `x` is a file of its own. |
| `.nfs.<number>` | macOS, when a program saves while it still has the old file open. JuiceMount on that Mac writes the real name down with the rename; without that it is lost. It counts only in the folder that the hidden file was deleted from. |

A former save that is beside the file now, such as `proj.blend1`, is an ordinary file. The page shows it as such.

A copy of a `.blend1` or `.sb-` version gets the name of the file, so that its program opens it. `NAME.bak` and `NAME~` can also be
files that you named so: a copy of them keeps that ending (`NAME (version ...).ext.bak`). They share the list with `NAME`, and
the rules about age and space count the whole list as one file: use other names for files whose versions must not make room for each
other.

## Which saves leave a version

| Program | How it saves | Version |
|---|---|---|
| Blender 4.3.2, 5.2.3, 5.3.0 | moves the old file to `NAME.blend1`, over the one before | yes; the newest former save is the file `NAME.blend1` itself |
| TextEdit 1.21 | moves the old file to `NAME.sb-...`, then deletes it | yes |
| Preview 11.0 | moves the old file to `.nfs.<number>`, deletes it 7 to 16 seconds later | yes; from a Mac with an older JuiceMount no, the page counts those |
| Any program that writes a new file and renames it over the old one | | yes |
| Any program that empties its file and writes it again, on a Mac with this version of JuiceMount | | yes |
| The same on a Mac with an older JuiceMount, or on a machine without JuiceMount | | **no** |
| Any program that changes a part of its file in place | | **no** |

The first three were measured on a Mac. Other programs are not measured yet. To test yours: save a file twice, press **Check
for new versions now**, and look at the file on the page.

## Which files have a history

- Files in the folders that you switched on. A switch is for a folder at the top of the volume and everything in it.
- Files of a kind on the list: projects of editing, sound, colour, graphics and 3D programs, subtitles, scripts and office
  documents. You can change the list. Under it the page names the kinds that were replaced and not kept.
- Files up to 1 GB. You can change the limit.

There is **no history** for:

- **A program that changes its file in place**, or that empties it and writes it again on a machine without this version of
  JuiceMount. The server gets the new bytes into the same file, so there is no old one.
  The page says so when it can see it: "Written over in place at ...".
  JuiceMount also writes into the same file when the file belongs to another user of the server, or has several names.
- **A save that hides the old file** (`.nfs.<number>`, see above) from a Mac with an older JuiceMount. The page says how many.
  It counts there too what was uploaded only after the program had hidden it: that is one of the saves in quick succession below.
- **Saves in quick succession.** JuiceMount uploads a save after some seconds of quiet. Of several saves before that, only the
  last one reaches the server.
- Projects that are folders, such as Final Cut Pro libraries, and projects in a database.
- Hidden files, lock files and temporary files, and folders where a program puts its own copies (autosave).
- Names so long that the trash cuts them (more than about 230 bytes), and files with several names (hard links).
- Files directly at the top of the volume.

## How long versions stay

Every version stays for 7 days, then the last one of each hour for 30 days, then the last one of each day. You can change this
or keep all of them. Hours and days are those of the server's clock (UTC, unless `TZ` is set in `.env`); the page names the zone.

- **A file that is gone.** When no file with that name is in the folder any more, all of its versions leave after 90 days, the last one
  too. You can change the number, or keep them for ever. The time counts from the first hourly check that misses the file, by the
  server's clock. As long as a former save is still beside it (`proj.blend1`), the file does not count as gone. When the file was back
  in between, and the trash still has it, the time counts from that later end.
- **Space limit** (200 GB). Above it, the versions of files that are gone leave first, then the oldest ones. The last version of a
  file that is there always stays. The page says when that happens.
- **A file that is replaced all the time.** When a file has more than 300 versions of one day, only the last one of each ten minutes
  stays after an hour. Some programs replace a small file every few seconds, and nobody can tell 17,000 versions a day apart.
- **By hand.** Open the file on the page and press **Remove the versions of this file**. The file itself does not change.

A version that leaves goes to the trash like every deleted file, and the history does not take it back. In the Trash tab you can put
it back into the history.

A save that replaces a file is a whole new file, so a version needs as much space as the file had. The page shows the sum.

## Bring a version back

Open **Version history**, choose the folder and the file, and press **Restore a copy**. The copy is
`NAME (version 2026-12-23 14.05).ext`, with the time of that save in your own time zone, beside the file. It has the bytes, the date, the owner and the Finder
tags of the version. It never replaces anything. It takes no space until you change it.

A version can still change in one case: a program that had the old file open when it was replaced, and writes into it later. Its
bytes then go to the version, as they went to the file in the trash before.

## When something is wrong

The page and **Overview**, **Data safety** say it:

| Message | What to do |
|---|---|
| The version history cannot work: the volume's trash is off | Set the trash to 1 day or more. |
| No versions were kept for ... | Read the reason. Until the time in the message nothing is lost: the versions wait in the trash. |
| The versions of files that were replaced between ... and ... are not in the history | The Manager was away for longer than the trash keeps. Nothing to do; the history goes on. The message ends after 30 days. |
| The last content of up to ... files that were deleted between ... is lost | The Manager was away in the last quarter of their time in the trash. Their older versions are still here. |
| The folder of the version history is not at /.juicemount/history any more | Somebody moved or deleted it. Press **Move the folder back** on the page, or restore it in the Trash tab. |
| The volume has reached its own limit | The history cannot make folders. Raise the limit of the volume, or empty the trash. |
| The version history holds ... versions | From 500,000 on. Each needs about 300 bytes in the metadata server's memory, so that is 150 MB. Keep fewer kinds of files, or a shorter time. |
| This volume has a version history, but the Manager has no settings for it | The Manager's state folder was lost. Choose the folders again. |

Emptying the trash, and making its time shorter, first take the versions out of it. If that fails, nothing is deleted. The message
says why, and how many versions would be lost. You can then go on without the history (**Empty the trash anyway**), so a full
disk never waits for it.

## For administrators

- The history is part of the volume: `df` counts it, a dump of the metadata has it, and a backup of the whole volume copies each version
  as a full file. To leave it out, exclude `.juicemount/history/`.
- It does not count in the size limit (quota) of a project folder. A restored copy does.
- Do not change anything in `/.juicemount/history`. The folder is closed for normal users of a Mac (owner root, mode 0700, and
  JuiceMount itself lets no program in). That is no
  protection against somebody who has the login of a Mac and means harm.
- **Do not switch it on for a volume where other people have Mac logins**, until the server keeps Macs out of the history folder.
- The settings are in `history.json` in the Manager's state folder.
- The history needs the standard install. A Manager with a mount of the volume (`--fuse-mount`) does not have it.
- `GET /api/history`, `/api/history/list?folder=`, `/api/history/versions?folder=&key=`, `PUT /api/history`, `POST /api/history/run`,
  `POST /api/history/restore {"id":"","zone":60}`, `POST /api/history/remove {"folder":"","key":"","count":0}`, `POST /api/history/back`,
  with the admin key. `key` is the file's name in base64url, as the list gives it. While a folder is switched off, these calls take
  nothing out of the trash for it, and with no folder switched on they do not make `/.juicemount/history`.
- A client that hides a file writes its name into the attribute `user.juicemount.former-name`, in the transaction of the rename
  (`internal/historypath`). It does so on every volume, also with the history off: it cannot know. That is about 100 bytes until the
  hidden file is gone. Programs on a Mac do not see the attribute: the volume that JuiceMount shows has no attributes of its own, macOS
  keeps them in `._` files. Only a direct mount of the volume with attributes on (`--enable-xattr`) shows it. Any login
  can write such an attribute. So it counts only when the folder in it is the one that the hidden file was deleted from: nobody can
  add versions to a file in a folder where they cannot save.

`test/history-lab` checks all of it on the real stack.
