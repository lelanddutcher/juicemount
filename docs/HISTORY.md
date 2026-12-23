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
| Rename the file, or move it to another folder | stays under the old name in the old folder; the new name starts a new one |
| Delete the file | keeps its last content too |
| Make a file with that name again | goes on |
| Delete the folder | stays. The page lists it at the top under its last path. A version comes back in the folder "Restored versions" |

The last content of a **deleted** file first stays in the trash, so you can restore the file or its folder there as always. The
history takes it when a quarter of the time in the trash is left. The list shows it from the start.

## Which files have a history

- Files in the folders that you switched on. A switch is for a folder at the top of the volume and everything in it.
- Files of a kind on the list: projects of editing, sound, colour, graphics and 3D programs, subtitles, scripts and office
  documents. You can change the list. Under it the page names the kinds that were replaced and not kept.
- Files up to 1 GB. You can change the limit.

There is **no history** for:

- **A program that writes over its file in place.** The server gets the new bytes into the same file, so there is no old one.
  The page says so when it can see it: "Written over in place at ...".
- **Saves in quick succession.** JuiceMount uploads a save after some seconds of quiet. Of several saves before that, only the
  last one reaches the server.
- Projects that are folders, such as Final Cut Pro libraries, and projects in a database.
- Hidden files, lock files and temporary files, and folders where a program puts its own copies (autosave).
- Names so long that the trash cuts them (more than about 230 bytes), and files with several names (hard links).
- Files directly at the top of the volume.

## How long versions stay

Every version stays for 7 days, then the last one of each hour for 30 days, then the last one of each day. You can change this
or keep all of them. Above the space limit (200 GB) the oldest versions leave first, but never the last one of a file; the page says
when that happens. A version that leaves goes to the trash like every deleted file.

A save that replaces a file is a whole new file, so a version needs as much space as the file had. The page shows the sum.

## Bring a version back

Open **Version history**, choose the folder and the file, and press **Restore a copy**. The copy is
`NAME (version 2026-12-23 14.05).ext`, with the time of that save, beside the file. It has the bytes, the date, the owner and the Finder
tags of the version. It never replaces anything. It takes no space until you change it.

## When something is wrong

The page and **Overview**, **Data safety** say it:

| Message | What to do |
|---|---|
| The version history cannot work: the volume's trash is off | Set the trash to 1 day or more. |
| No versions were kept for ... | Read the reason. Until the time in the message nothing is lost: the versions wait in the trash. |
| The versions of files that were replaced between ... and ... are not in the history | The Manager was away for longer than the trash keeps. Nothing to do; the history goes on. |
| The folder of the version history is not at /.juicemount/history any more | Somebody moved or deleted it. The message says where it is. Move it back, or restore it in the Trash tab. |
| This volume has a version history, but the Manager has no settings for it | The Manager's state folder was lost. Choose the folders again. |

Emptying the trash, and making its time shorter, first take the versions out of it. If that fails, nothing is deleted.

## For administrators

- The history is part of the volume: `df` counts it, a dump of the metadata has it, and a backup of the whole volume copies each version
  as a full file. To leave it out, exclude `.juicemount/history/`.
- It does not count in the size limit (quota) of a project folder. A restored copy does.
- Do not change anything in `/.juicemount/history`. The folder is closed for normal users of a Mac (owner root, mode 0700). That is no
  protection against somebody who has the login of a Mac and means harm.
- The settings are in `history.json` in the Manager's state folder.
- The history needs the standard install. A Manager with a mount of the volume (`--fuse-mount`) does not have it.
- `GET /api/history`, `/api/history/list?folder=`, `/api/history/versions?folder=&name=`, `PUT /api/history`, `POST /api/history/run`,
  `POST /api/history/restore {"id":""}`, with the admin key.

`test/history-lab` checks all of it on the real stack.
