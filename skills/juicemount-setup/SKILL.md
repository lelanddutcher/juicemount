---
name: juicemount-setup
description: Install, enroll, verify, back up, restore or troubleshoot JuiceMount for a human. Load it when asked to set up a JuiceMount server on a NAS (TrueNAS SCALE or a Linux Docker host), install the JuiceMount Mac app and connect a Mac to that server, check that a volume is healthy, plan an upgrade, restore Redis metadata, or diagnose a Mac that will not mount (eject helper, macFUSE, enrollment approval, stale background service).
---

# JuiceMount setup skill

JuiceMount is an open-source, self-hosted system that shows a JuiceFS volume in Finder on a Mac.
The server side is a Docker Compose stack on a NAS (Redis for metadata, an S3-compatible object
store for file data, an authenticated Redis proxy, and the Manager web UI). The Mac side is a
signed menu-bar app that serves a local NFS mount.

This file is the whole workflow. Follow it in order. Every command and flag below was checked
against the repository at `main` (`c3b42bab`, which includes `--upgrade`). If a command fails in a way this file does not
cover, stop and tell the human. Do not improvise around a safety check.

## Facts to keep straight

- **macFUSE is required on the Mac today.** The bundled JuiceFS engine still mounts through
  macFUSE. A macFUSE-free "direct" engine is in progress and off by default. Never tell the human
  macFUSE is optional.
- **The Mac app needs macOS 26 or later.** It is built and tested on Apple Silicon. Intel is
  unverified.
- **The release download is `JuiceMount.zip`** (plus `SHA256SUMS`) on GitHub Releases. It is not a DMG.
- **Beta.** Full Finder, offline, two-Mac and remote (Link) acceptance is still open. See
  `docs/release-0.5.md`, "Current limits". Say so to the human. Do not promise more.
- **`juicemount-setup.sh` installs the latest release's compose file, not `main`'s.** The
  release is 0.5.1. Server features that were merged after it are on `main` only and arrive with
  the next release. Where this file says "main only", the 0.5.1 install does not have it.
- **`<data>`** means the install folder on the server: `/mnt/<pool>/juicemount` on TrueNAS, `/srv/juicemount`
  on other hosts, or the `--dir` path.
- **`--upgrade` is on `main`, not in a release yet.** The newest published release is 0.5.1, which is what a
  plain install gets. `juicemount-setup.sh --upgrade` (0.5.0 Redis ACL guard, downgrade guard, automatic
  rollback) exists on `main` and has no newer release to upgrade to until the next one ships. It must run
  from a checkout, not through `curl | bash`. See step 3.1.

## Safety rules (read before running anything)

1. **Never print, log, paste or commit a secret.** That covers `<data>/compose/.env`, the Manager
   sign-in key, MinIO and proxy passwords, and anything in the macOS Keychain. Do not `cat` `.env`.
   To check that a key exists, test for the name only: `sudo grep -c '^JM_ADMIN_KEY=' <data>/compose/.env`.
2. **Never delete or overwrite data.** Do not `rm`, `mv` or re-create `<data>`, `<data>/redis`,
   `<data>/bucket`, `<data>/manager-state`, `<data>/respproxy`, `<data>/objkeys`, `<data>/compose/.env`
   or `redis.acl`. The setup script itself refuses to touch them. Do not work around that refusal.
3. **Ask the human before** running `sudo`, touching any container of an existing JuiceMount
   install, changing a firewall or port forward, or opening a port to the Internet. Show the exact
   command first.
4. **Backups come before changes.** Before any upgrade or restore, confirm a recent copy of
   `<data>/compose/.env`, `<data>/redis` and `<data>/manager-state` exists off the NAS. If it does
   not, say so and stop.
5. **Redis, the object store (30151, 30152) and the Manager (30190) stay on a trusted LAN or a
   private route** (Tailscale, WireGuard). Never publish them to the Internet.
6. **Approving a Mac is the human's decision.** Never approve an enrollment request yourself, and
   never use the Manager sign-in key to do it. The human compares the fingerprint on the Mac with the
   one in the Manager and clicks **Approve**.
7. **Do not end the Mac app's work half done.** Before replacing the app, check pending uploads
   (below). A finished Finder copy does not prove the background upload finished.
8. Never add a `Co-Authored-By` trailer or any AI attribution to a commit or PR in this repository.

## Step 0: Ask the human once

Ask these together, in one message. Use the answers for every later step.

| # | Question | Why it matters |
|---|---|---|
| 1 | What runs the server: TrueNAS SCALE 24.10+, or a Linux host with Docker Engine and Compose v2? Its LAN IP or host name? | Chooses `--pool` or `--dir`, and the address Macs use. |
| 2 | Where should data live? A ZFS pool name (TrueNAS), or a folder with enough free space (other hosts; default `/srv/juicemount`)? | The object store holds every byte of the media. |
| 3 | Should Macs work only on the LAN, or also from outside (Tailscale, WireGuard, or JuiceMount's optional embedded Link)? | Remote access needs a private route set up first. LAN-only needs nothing. |
| 4 | Is there existing media to import? Which folders? | Each becomes a read-only `--import <folder>`. |
| 5 | Per-Mac object keys and bucket versioning: setup turns both on for a new install. Is there free space for 8 days of deleted chunks, and is that acceptable? (Versioning is active only with `main`'s compose, see 1.3.) | Versioning cannot be switched off later, only suspended. |
| 6 | Mac: Apple Silicon or Intel, macOS version, is macFUSE installed? Which volume name (default `zpool`, mount `/Volumes/zpool`)? | Needs macOS 26+. Same name on every Mac if projects use absolute paths. |
| 7 | What time zone is the team in? | The Manager runs schedules in UTC. `TZ` in `.env` changes that only with `main`'s compose (see 1.3). |
| 8 | Do backups of the NAS exist? | Rule 4. |

On a Mac, also check, without asking: `sw_vers -productVersion`, `uname -m`,
`ls /Library/Filesystems/macfuse.fs 2>/dev/null`.

## Step 1: Server install and hardening

Run this on the NAS, as root (TrueNAS: **System > Shell**, through `sudo`). The agent usually has
no NAS shell. In that case give the human each command and ask for the output.

### 1.1 Check first, change nothing

```sh
curl -fsSL https://raw.githubusercontent.com/lelanddutcher/juicemount/main/server/scripts/juicemount-setup.sh \
  | sudo bash -s -- --dry-run
```

Add the options from step 0: `--pool NAME` (ZFS) or `--dir PATH` (folder), `--import PATH` (repeat),
`--host ADDR` (address shown in the Manager URL), `--project NAME` (default `juicemount`).
`--pool` and `--dir` are exclusive. `--dir` may not be a system folder or a pool root.

Expect: a plan listing storage, the release (`0.5.1`, with its commit), the generated secrets
location, ports `30151/tcp 30152/tcp 30179/tcp 127.0.0.1:30180/tcp 30190/tcp` (the script prints the
`/tcp` suffixes), and the last line
`Dry run: every check passed; nothing was changed.`

If it refuses, read the message. It says what to do. Typical causes: Docker not running, a port in
use, another JuiceMount install on the host, a locked or unmounted dataset, a pool dataset with
NFSv4 ACLs. Fix the cause with the human. Do not bypass the check.

### 1.2 Install

```sh
curl -fsSL https://raw.githubusercontent.com/lelanddutcher/juicemount/main/server/scripts/juicemount-setup.sh \
  | sudo bash -s -- --yes <same options as the dry run> >/dev/null
```

`--yes` is required without a terminal. Sending stdout to `/dev/null` keeps the Manager sign-in key
out of the agent's transcript (the script prints the URL and key only on stdout; progress and errors
go to stderr). The Manager URL is `http://<host>:30190`. Success is exit code `0`, with
`Waiting for the Manager...` on stderr. Keep the redirect on every run, including re-runs and `--upgrade`.

What the script does, in order:

1. Finds the storage. TrueNAS: creates the dataset `<pool>/juicemount` with one child dataset per
   data folder (POSIX ACLs, mode `0700`). Other hosts: the folder `/srv/juicemount` or `--dir`.
2. Downloads the latest release's `release-manifest.json` and `server-images.env`. Their hashes must
   match the release's `SHA256SUMS`. It takes the compose file and its helper files from the commit the
   manifest names, so files and images belong to one release. `SHA256SUMS` is unsigned, so this catches
   damage, not tampering.
3. Renders the compose file with the chosen host paths, checks it (every image pinned by `@sha256:`
   digest, mounts present, ports free), and shows the plan.
4. Generates every secret from `/dev/urandom` into `<data>/compose/.env` (mode `0600`, folder `0700`).
   A new install also gets `JM_OBJ_PER_MAC_SERVER=1`, `JM_OBJ_PER_MAC=1`, `COMPOSE_PROFILES=per-mac`
   and `JM_OBJ_VERSIONING=on` (per-Mac object keys on).
5. Pulls images, starts the stack, waits up to 300 s (`JM_SETUP_WAIT_SECONDS`) for the Manager to
   answer `200` on `/api/overview` with the new key, then prints the Manager URL and sign-in key.

Exit codes: `0` running, `1` refused or failed (message says why), `2` bad usage.

Re-running is safe: it never changes a secret or data, only starts what is stopped. It refuses when a
started install differs from its files or from the options it was installed with. A plain re-run never
upgrades; that takes `--upgrade` (step 3.1).

### 1.3 What a 0.5.1 install has, and what is main only

| Setting | Installed by the 0.5.1 release | On `main`, ships in the next release |
|---|---|---|
| Metadata dump job | `--backup-meta 3600` (hourly; JuiceFS skips it above 1,000,000 inodes) | `--backup-meta 6h` (never skipped) |
| MinIO console `:30152` | published on all addresses | loopback only (`127.0.0.1:30152`; `ssh -L 30152:127.0.0.1:30152 <nas>`, or `JM_MINIO_CONSOLE_BIND`) |
| Bucket versioning (`JM_OBJ_VERSIONING=on`, 8-day noncurrent expiry) | written to `.env`, no effect (compose does not read it) | active |
| Manager time zone (`TZ` in `.env`) | no effect (the 0.5.1 Manager compose has no `TZ`; schedules stay in UTC) | active (`TZ: "${TZ:-}"` on `juicemount-manager`) |
| Manager Overview "Data safety" card (age of the newest metadata dump) | absent | present (see `server/RESTORE.md`) |

The installer script itself always comes from `main`, so its `--upgrade` mode exists today (step 3.1) even though
the compose it installs is the release's.

Tell the human which column applies. Check what is actually running:

```sh
sudo grep -n 'backup-meta' <data>/compose/docker-compose.yml
sudo grep -n '30152' <data>/compose/docker-compose.yml
```

Do not tell the human they have 6-hour backups or versioning unless those greps and the compose show it.
The MinIO console is HTTP, root login only, and must never be exposed beyond a trusted network.
`--source <checkout>/server` can install `main`'s compose with a release's image digests. It is a
developer mode, not tested for this use, and needs the human's explicit approval.

### 1.4 Verify the server

```sh
sudo <data>/compose/jm-compose ps
```

`jm-compose` runs `docker compose` for this install with exactly its files. Expect `redis`,
`respproxy`, `minio`, `minio-keyd`, `juicefs`, `juicemount-manager` and `juicefarm` running or healthy
(`minio-keyd` starts because a new install sets `COMPOSE_PROFILES=per-mac`), and the one-shot
services `juicefs-init` and `minio-keys` exited with code 0. If `juicefs-init` failed, the script prints
its exit code and meaning.

Then:

- Ask the human to open `http://<host>:30190` and sign in with the key, which they can read from
  `<data>/compose/.env` (`JM_ADMIN_KEY`). Do not read it yourself.
- Backups: `.env` must be copied off the NAS with the data (`server/RESTORE.md`, "What else to back up").
- Time zone: only with `main`'s compose (1.3). A 0.5.1 install ignores `TZ`: tell the human its schedules
  (Backups, Maintenance, the weekly compact Sunday 03:00) run in UTC. With `main`'s compose, add
  `TZ=<IANA zone>` to `<data>/compose/.env` and recreate the Manager, if the human gave a zone in step 0.7.
- On TrueNAS, exclude `<pool>/juicemount/bucket` from recursive snapshot tasks.
- Optional (ask first): BBR, Link, migration. See `server/INSTALL-TrueNAS.md`.

## Step 2: Mac client install and enrollment

Do this on the Mac. Requires macOS 26+, an admin account, and the Manager reachable from the Mac.

### 2.1 macFUSE (required today)

```sh
brew install --cask macfuse
```

macOS may ask the human to approve the system extension in **System Settings > Privacy & Security**,
and may ask for a restart. The agent cannot click that. Ask the human to do it, then recheck:
`ls /Library/Filesystems/macfuse.fs`.

### 2.2 Install the signed app

Use an empty directory. Download from GitHub Releases, verify, then install:

```sh
mkdir -p "$HOME/jm-download" && cd "$HOME/jm-download"
curl -fsSLO https://github.com/lelanddutcher/juicemount/releases/latest/download/JuiceMount.zip
curl -fsSLO https://github.com/lelanddutcher/juicemount/releases/latest/download/SHA256SUMS
grep ' JuiceMount.zip$' SHA256SUMS | shasum -a 256 -c -      # expect: JuiceMount.zip: OK
ditto -x -k JuiceMount.zip .
codesign --verify --deep --strict --verbose=2 JuiceMount.app
spctl -a -vv -t install JuiceMount.app                      # expect: accepted, source=Notarized Developer ID
xcrun stapler validate JuiceMount.app                       # expect: The validate action worked!
```

Stop if any check fails. Then check for a running copy and pending uploads (rule 7):

```sh
pgrep -fil juicemount         # any hit (the app, juicemount-service, juicefs, probes): Stop and Quit through the app first
```

**Fresh install only** (nothing at `/Applications/JuiceMount.app`). The guard stops `mv` from nesting the new
app inside an existing bundle:

```sh
[ ! -e /Applications/JuiceMount.app ] && mv JuiceMount.app /Applications/ || echo "JuiceMount.app already exists: use the upgrade path below"
```

**Replacing an existing install:** do not `mv`. Check pending uploads first (the `/spool` command in 2.5; an app without that token file
answers it without `-H`),
Stop and Quit through the app, then from a repository checkout run
`scripts/install.sh --source "$HOME/jm-download/JuiceMount.app"`. It verifies a staged copy, keeps the previous
bundle, refuses while any JuiceMount process runs, and never quits or kills anything. Details:
`docs/release-0.5.md`, "Upgrading an existing install". Never delete the local spool, `~/.juicemount` or the
pending-upload records.

An app built from source with an ad-hoc signature cannot Start a mount: the eject helper accepts only a
JuiceMount Developer ID identity. Do not suggest a source build for setup.

### 2.3 Eject helper and background service

The helper must answer before the app can Start. Check it without changing anything:

```sh
/Applications/JuiceMount.app/Contents/MacOS/JuiceMount --eject-helper-status
```

It prints one JSON line `{"command","state","approval","trust","detail","action"}` and exits:

| Exit | `state` | Meaning and next action |
|---|---|---|
| 0 | `ready` | Enabled and answered an authenticated ping. Nothing to do. |
| 2 | `requires_approval` | Human: turn JuiceMount on in **System Settings > General > Login Items & Extensions**. |
| 2 | `unregistered` | Not registered yet. With the human's OK run `--prepare-eject-helper` (registers once), then the approval above. |
| 1 | `trust_refused`, `registration_failed`, `not_responding`, `isolation_refused`, `unknown_status` | Read `detail`. `trust_refused` means the app is not JuiceMount's Developer ID build: reinstall from the release. |

`--prepare-eject-helper` returns the same JSON shape. Neither command mounts anything or changes
saved preferences. "Start at login" is a separate setting and is not this approval.

### 2.4 Connect and enroll

1. Open JuiceMount. The **Setup Assistant** opens on first launch. It checks the bundled engine,
   macFUSE and backend reachability. Later: menu-bar icon > Setup Assistant, or **Preferences >
   Connection**.
2. Enter (use the server address from step 0):

   ```text
   Redis URL:            redis://<server>:30179/1
   S3 Endpoint Override: http://<server>:30151/zpool
   Volume name:          zpool            (the mount point derives from it: /Volumes/zpool)
   ```

   The Redis URL is only the proxy's address. It is not a login.
3. Click **Save**, then **Request access** in **Settings > Server access**. The app shows a short
   fingerprint, for example `A006-3BB2`. Show it to the human.
4. The human opens the Manager, **Principals** page (`http://<server>:30190/principals.html`), finds the
   request with the same fingerprint and clicks **Approve**. There is no code to type.
5. The app stores its proxy principal and per-Mac object key in the Keychain.
6. Click **Start**. macOS may ask an administrator to approve creating the mount folder. Finder shows
   `/Volumes/<name>`.

### 2.5 Verify the Mac

```sh
mount | grep ' /Volumes/zpool '        # an NFS mount from 127.0.0.1
ls /Volumes/zpool | head
curl -s -w '\n%{http_code}\n' http://127.0.0.1:11050/health   # JSON {healthy, reason, components}; HTTP 503 when unhealthy
curl -s -H "@$HOME/Library/Application Support/JuiceMount/service/control-11050.token" http://127.0.0.1:11050/spool   # pending / in-flight / stalled / failed uploads
```

`/spool` needs the user's token, which the service keeps in that private file (`docs/control-port.md`).

Replace `zpool` with the volume name. `127.0.0.1:11050` is the default control-plane address (changeable
under **Preferences > Connection > advanced**). The menu-bar icon shows healthy, uploading, degraded or
offline. The Finder volume name is the Connection volume name.

Done means: server `jm-compose ps` healthy, the Mac shows the volume in Finder, `/health` reports every
backend up, `--eject-helper-status` exits 0, and the human has the Manager key and a copy of `.env` off the NAS.

## Step 3: Upgrades and disaster recovery

### 3.1 Server upgrades

**Status.** `juicemount-setup.sh --upgrade` is merged on `main`. The newest published release is still 0.5.1,
so today there is no newer public release to upgrade a 0.5.1 install to. Use this section when the next
release is published (or when the human names a specific `--release`). Installs made before the setup script
existed, or by hand, are not covered: `server/INSTALL-TrueNAS.md`, "Upgrading installs made by hand".

What `--upgrade` does, as documented in `server/INSTALL-TrueNAS.md` and the script:

- Needs an existing `<data>/compose/.env` and `docker-compose.yml`. Finds the install through the running
  Compose project (or the TrueNAS `<pool>/juicemount` dataset).
- **0.5.0 Redis ACL guard.** Before changing any file or calling `up -d`, it refuses if `redis.acl`, the
  running Redis, or a stopped Redis still has the 0.5.0 default ACL. Follow `CHANGELOG.md`, 0.5.1,
  "Upgrading the Redis proxy and Manager" first, then run `--upgrade` again.
- **Downgrade guard.** It refuses a target older than the installed release unless `--allow-downgrade` is
  passed. Never pass that flag without the human's explicit yes.
- **Pulls images first**, then snapshots `.env`, `docker-compose.yml`, `jm-compose`, `minio/` and any override
  file under `<data>/compose/.upgrade-snap.*`, then writes the new files atomically. Secrets, `redis.acl`,
  `redis.conf`, `COMPOSE_PROFILES` and overlays are kept. The new `redis.acl` and `redis.conf` from the
  release are **not** applied.
- **Automatic rollback** of the compose files and image digests if startup or the Manager health check
  fails. It does **not** roll back volume data or Redis metadata. If rollback itself fails, it prints the
  snapshot directory: restore from it by hand before running `--upgrade` again.
- `--dry-run` runs every check and changes nothing. `--release vX.Y.Z` picks the target (default: latest).

It must run **from a checkout**, because it loads `server/scripts/lib/atomic_file.sh` from beside the script.
`curl | sudo bash` cannot do it. The script refuses a script folder or lib file that is group or world
writable, or owned by an untrusted user.

Procedure for an upgrade request:

1. Confirm backups (rule 4): `.env`, `<data>/redis`, `<data>/manager-state`, `<data>/respproxy`,
   `<data>/objkeys`, and a metadata dump copied off the NAS. Rollback does not cover data.
2. Read the target version's section in `CHANGELOG.md` and its release notes. Each of the farm, the Redis
   proxy and Manager, and Link has its own steps.
3. **Versioning warning.** Releases after 0.5.2: `--upgrade` turns bucket versions on when `.env` has no
   `JM_OBJ_VERSIONING` line, unless less than 15 % of the disk is free; the plan (`--dry-run`) says so. To keep them
   off, add `JM_OBJ_VERSIONING=off` to `.env` first. Older releases: an install made by `juicemount-setup.sh` has `JM_OBJ_VERSIONING=on` in `.env`
   (check by name only: `sudo grep -c '^JM_OBJ_VERSIONING=on' <data>/compose/.env`). A 0.5.1 compose ignores it.
   A newer compose reads it, so the upgrade turns bucket versioning on. It cannot be switched off later, only
   suspended, and deleted chunks then stay for 8 days. Ask the human about free space before upgrading.
4. Get a checkout of `main` (or the target release's tag) with sane permissions, and dry-run first:

   ```sh
   git clone https://github.com/lelanddutcher/juicemount && cd juicemount
   sudo bash server/scripts/juicemount-setup.sh --upgrade --dry-run          # add --release vX.Y.Z if named
   ```

   Expect `Dry run: every check passed; nothing was changed.` and a line `Release: <current> -> <target>`.
5. With the human's yes, run the same command without `--dry-run` (add `--yes` when there is no terminal, and
   keep stdout redirected to `/dev/null` as in 1.2: the `Manager URL:` and `Sign-in key:` lines go to stdout
   and must not appear in the transcript). Success is exit code `0`, with `Waiting for the Manager...` on
   stderr. Failure is a non-zero exit with `rolling back` messages on stderr. Report which, and the
   snapshot path if rollback failed.
6. Verify as in 1.4, then re-read 1.3: an upgrade to a release that includes the `main` changes is what moves
   an install from the left column to the right.

Do not run `server/scripts/rollout-compose.sh` or `update-server.sh` on a setup-made install: they expect a
git checkout of the server tree and would recreate services from the unrendered compose.

### 3.2 Mac app upgrades

Follow `docs/release-0.5.md`, "Upgrading an existing install": check **Pending uploads**, let the queue drain,
**Stop** then **Quit** in the app, keep the previous bundle, replace it. Updates are checked only when the
human chooses **Check for Updates...**.

### 3.3 Disaster recovery

`server/RESTORE.md` is the runbook. Read it fully before acting. In short:

- Redis holds metadata and is the single point of failure. The object store holds the chunks. Chunks alone
  are useless.
- A `juicefs` job dumps all metadata into the bucket under `zpool/zpool/meta/dump-<UTC time>.json.gz`.
  The restore is: stop writers, fetch the newest dump, start from an **empty** Redis (move the old data
  aside, never delete it), `juicefs load`, start the stack, check the Manager's Overview.
- Everything written after the newest dump is lost from the listing. With a 6-hour interval that is up to
  6 hours. A 0.5.1 install dumps hourly (see 1.3).
- Verify a restore before trusting it. `RESTORE.md` ("The drill") describes a cold-wipe drill on a scratch
  Redis that compared SHA-256 of 145 files before and after. Do not run it against the live NAS. Do not run
  garbage collection until the human has finished checking.

## Step 4: Verification checklist and troubleshooting

### Checklist (report each line pass or fail)

- [ ] Server: `jm-compose ps` shows the stack up; Manager signs in.
- [ ] `.env` and `manager-state` copies exist off the NAS.
- [ ] Mac: macOS 26+, macFUSE present, `JuiceMount.zip` checksum and `spctl` passed.
- [ ] `--eject-helper-status` exits 0 (`ready`).
- [ ] Mac is approved in Manager **Principals**.
- [ ] `/Volumes/<name>` mounted; `curl http://127.0.0.1:11050/health` shows backends up.
- [ ] Pending uploads: zero before any upgrade or uninstall.

### Symptoms

| Symptom | Likely cause and fix |
|---|---|
| App says the background service "belongs to another app build or is busy" | Another JuiceMount copy is running. Quit it, or toggle JuiceMount off and on in **Login Items & Extensions**. Existing storage is kept. |
| App says macOS reports the service enabled but it did not start, even after re-registering | Stale Background Task Management (BTM) entry. The app already re-registered once. Toggle JuiceMount off and on in **System Settings > General > Login Items & Extensions**, or reinstall the app. |
| `--eject-helper-status` exits 2 | Approval pending. Human approves in Login Items & Extensions. |
| Approve is refused with "proxy is not live", "stopped", "stalled" or "image is older" | The Redis proxy (`respproxy`) has not acknowledged the principals file. `sudo <data>/compose/jm-compose logs respproxy`; start it (`jm-compose up -d respproxy`) or restart it (`jm-compose restart respproxy`), wait a few seconds, approve again. "Image is older" means the proxy image predates this Manager: use matching digests from one release. |
| Approve refused with "storage key could not be created" | `minio-keyd` is not answering. Check `jm-compose ps` and logs, then approve again. The Mac stays pending. |
| Approved but the Mac still cannot connect | The app runs an `enroll-verify` login check after approval. Look for `enrollment login check` and `enrollment step` lines: `grep -E 'enrollment (login check\|step)' ~/Library/Logs/JuiceMount/juicemount.log`. A refused login usually means a wrong Redis URL port (use `30179`), or the Mac cannot reach the server. |
| Volume missing in Finder | Popover > **Mount Now**; check `mount \| grep <name>` for another owner of the path. |
| Icon amber or Finder hangs | A backend is unhealthy. `/health` names which. **Force Eject** in the popover is the last resort. |
| Uploads look stuck | Run the `/spool` command in 2.5. The popover's **Retry failed** and **Recover stalled** act on them. Never delete the spool. |
| Disk filling up | Cache size is set in **Preferences > Cache & Storage**. The app keeps at least 10 GiB free on the boot disk. The JuiceFS chunk cache `~/.juicefs/cache` can reach hundreds of GB. Use **Reclaim** for APFS purgeable space. |
| Setup "could not download an image" | Network or registry. Rerun the same command: it keeps its settings. |
| Setup says a started install differs from its files | Do not force it. See `server/INSTALL-TrueNAS.md`, "Running it again". |

Logs: `~/Library/Logs/JuiceMount/juicemount.log` (JSON, 16 MB x 5). For a bug report use **Export
Diagnostics...** in the popover or **Preferences > Maintenance**: a local zip, nothing is sent.

Uninstall the Mac app's state with `./scripts/uninstall.sh --dry-run` first. It leaves the app bundle, macFUSE
and the server alone, and asks before deleting a non-empty write spool.

## Reporting back to the human

End with: what you ran (commands, not secrets), what passed, what is still open (including anything from
"Current limits"), and the choices you made for them (for example, a default you accepted) with how to undo
each. Hand back the Manager URL. Tell them where the sign-in key is stored (`<data>/compose/.env`,
`JM_ADMIN_KEY`) without showing it.

## Related docs

- `README.md`: what JuiceMount is and its limits
- `docs/agent-setup.md`: how a human hands this skill to an agent
- `server/INSTALL-TrueNAS.md`, `server/README.md`: the server in depth
- `server/RESTORE.md`: metadata backups and restore
- `docs/release-0.5.md`: install, upgrade, current limits
- `docs/signing.md`: verifying a signed build, eject helper commands
- `docs/dev-setup.md`: contributors, hooks, `test/mac-isolated/run.sh`
- `docs/agent-mcp.md`: `juicemount-mcp`, letting an agent find files on the volume
