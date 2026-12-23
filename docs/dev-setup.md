# Dev setup

This guide is for people who build or test JuiceMount from source. It covers:

1. [Toolchain and git hooks](#toolchain-and-git-hooks)
2. [Testing on a Mac with no password and no side effects](#isolated-mac-testing-no-password-no-side-effects) (`test/mac-isolated/run.sh`)
3. [Passwordless mount/unmount for the real app](#passwordless-mountunmount-for-automated-testing)
4. [Build numbers and `release/builds.tsv`](#build-numbers-and-releasebuildstsv)
5. [Developer reference](#developer-reference): build, headless CLI, configuration, logs, layout

If you only want to install JuiceMount, use the [README](../README.md#quick-start). To have an AI agent do the
install for you, see [`agent-setup.md`](agent-setup.md).

## Toolchain and git hooks

- **Go 1.26.12.** This is the `go` line in `go.mod`. A different toolchain may build, but this is the one the
  repository pins.
- **macOS 26 or later with Xcode command-line tools** (Swift 5.9+) to build the app. Much of the server-side
  Go code (the Manager, the Redis proxy) also builds and tests on Linux.
- **macFUSE.** The bundled JuiceFS engine still mounts through macFUSE, so a Mac that runs the app needs it.
  A direct engine that does not is in progress and off by default.
- **gitleaks** (`brew install gitleaks`) for the pre-commit hook.

Enable the versioned hooks once per clone:

```sh
git config core.hooksPath .githooks
```

- `.githooks/pre-commit` runs `gitleaks protect --staged` on the staged changes only. It prints a hint and
  skips if `gitleaks` is not installed. Remove a real secret (and rotate it); allow a false positive in
  a `.gitleaksignore` file (the repository does not ship one yet).
- `.githooks/commit-msg` rejects `Co-Authored-By:` trailers and "Generated with ..." footers that name an AI tool.
  This repository does not carry AI attribution in commits or PRs.

See [`.githooks/README.md`](../.githooks/README.md). Beyond the hooks: one theme per PR, run `go vet ./...` and
`go test -race` on the packages you touched.

## Isolated Mac testing: no password, no side effects

`test/mac-isolated/run.sh` builds (optionally), mounts and exercises JuiceMount on a Mac without a password
prompt and without touching your real install. It uses a private scratch root, a scratch loopback Redis and a
scratch JuiceFS volume, runs the bundled service with `JM_APP_ISOLATION=1`, mounts at `$ISO/volume`, writes and
reads a random file with SHA-256 checks, then tears everything down and fails if any process or mount is left.

It never touches `/Applications/JuiceMount.app`, `/Volumes`, `launchctl`, `SMAppService`, the Keychain or `sudo`.
It needs macOS, `redis-server` and `python3`.

```sh
test/mac-isolated/run.sh --build                     # ad-hoc build, then run
test/mac-isolated/run.sh                             # reuse the bundle in --build-dir
test/mac-isolated/run.sh --volume-name "My Pool"
```

Options: `--build`, `--build-dir DIR` (default `$HOME/jm-test-build`), `--iso-root DIR` (default `$HOME/jm-iso`),
`--volume-name NAME`, `--no-isolation-negative-test`. Loopback ports `21379`, `21049`, `21050` and `21568`
(override with `JM_ISO_REDIS_PORT`, `JM_ISO_NFS_PORT`, `JM_ISO_METRICS_PORT`, `JM_ISO_FUSE_METRICS_PORT`).
Exit `0` is a pass, `3` means only teardown failed. Logs stay in `$ISO/logs`. The full check list and option
table are in [`test/mac-isolated/README.md`](../test/mac-isolated/README.md).

The harness is for engine and mount behavior. It does not register the production eject helper (the
isolated app refuses `--prepare-eject-helper`). Test the helper path with a Developer ID build, as described
in [`signing.md`](signing.md).

## Passwordless mount/unmount for automated testing

JuiceMount's mount and unmount paths require root privileges
because macOS's `mount_nfs(8)` and `umount(8)` are restricted system
commands. Out of the box, every restart pops a macOS admin password
prompt — fine for end-users (one prompt per session), painful for
the dev workflow where every test cycle restarts the app.

This document sets up **passwordless sudo for mount_nfs and umount**
on your local machine. With it configured:

- JuiceMount starts and mounts non-interactively
- Restarting for testing is free
- End-user behavior on machines WITHOUT this config is unchanged
  (the AppleScript admin prompt path still works as fallback)

## Why this is safe

The sudoers entry grants password-free execution of exactly three
binaries with restricted argument shapes:

- `/sbin/mount_nfs` — mount an NFS volume
- `/sbin/umount` — unmount a volume
- `/bin/mkdir` — create the mount point directory

These commands are individually used by the bridge with arguments
that are constructed in-process from typed config — not from
user-controllable strings. There's no shell expansion, no
indirection through `sh -c`, and no broad `ALL` rule.

A malicious local process could still call `sudo mount_nfs` on its
own — but if a malicious process is running locally, it already has
your user privileges and far worse options.

## One-time setup

Run this in a terminal — it will prompt for your admin password
**once** to create the sudoers file, then never again:

```bash
sudo tee /etc/sudoers.d/juicemount-mount >/dev/null <<EOF
# JuiceMount passwordless mount/unmount.
# See docs/dev-setup.md in the repo for rationale and scope.
%admin ALL=(ALL) NOPASSWD: /sbin/mount_nfs, /sbin/umount, /bin/mkdir
EOF
sudo chmod 0440 /etc/sudoers.d/juicemount-mount
sudo visudo -c -f /etc/sudoers.d/juicemount-mount
```

The final `visudo -c` verifies syntax and refuses to apply a broken
file. If it prints `parsed OK`, you're set.

To scope the rule to your specific user instead of all admins,
replace `%admin` with your username (the output of `whoami`).

## Verifying it works

```bash
# Probe sudo non-interactivity:
sudo -n /sbin/mount_nfs -h >/dev/null 2>&1 && echo "OK" || echo "FAIL"
```

If `OK`, restart JuiceMount and confirm in
`~/Library/Logs/JuiceMount/juicemount.log` that you see:

```
"nfs mounted via passwordless sudo"
```

instead of the previous AppleScript-with-admin prompt path.

## Undoing it

```bash
sudo rm /etc/sudoers.d/juicemount-mount
```

The bridge automatically reverts to the AppleScript admin-prompt
path when passwordless sudo is unavailable. No code change needed
to revert.

## Behavior on machines WITHOUT this config

The bridge probes `sudo -n` before trying. If passwordless sudo
isn't available, it falls through to the AppleScript admin-prompt
path that's been there since v1. End users on shipped JuiceMount
builds will see the password prompt exactly once per session, as
expected.

## What's covered, what's not

**Covered:** the in-app mount, the in-app unmount (clean shutdown),
and the privileged force-unmount escalations.

**Not covered:** anything else that escalates privileges. The
`Reclaim` button uses `tmutil` which doesn't need root. The
`Export Diagnostics` button runs entirely in user space. No other
paths use admin-elevation.

---

# Developer reference

Operational details that used to live in the top-level README and are
developer- rather than user-facing.

## Build & run from the repo

```bash
# Build (Go c-archive + Swift app + .app bundle + ad-hoc codesign)
./scripts/build-app.sh

# Install
./scripts/install.sh                  # to /Applications
./scripts/install.sh --launchd        # also enable login auto-start

# Or run from the build dir without installing
open ./build/JuiceMount.app
```

## Headless CLI (no menu-bar app)

For headless testing or non-app deployment, `cmd/jm5` runs the same NFS
server as a standalone process:

```bash
./scripts/build-cli.sh                # builds build/jm5, plus the juicefs and mount probe beside it
./build/jm5 --redis redis://127.0.0.1:6379/1 \
            --mount /Volumes/zpool \
            --listen 127.0.0.1:11049 \
            --db "$HOME/jm5.db" \
            --cache-size 100000
```

`jm5` runs only the pinned `juicefs` that `build-cli.sh` places beside it, never one found on `PATH`.

## Build numbers and `release/builds.tsv`

`release/builds.tsv` is the ledger of issued build numbers: tab-separated columns `build`, `version`,
`channel`, `commit`, `notes`. A distribution build (`./scripts/build-app.sh --distribution`) refuses unless its
`JM_BUILD_NUMBER` is greater than every row in the ledger and every `sparkle:version` in the published update
feed. Append a row after each build is issued. Rows marked `private-test` reserve their number: do not reuse it.
At the time of writing the public builds are 37 (0.5.0) and 38 (0.5.1), and the next public build must be 41
or higher. Check the file itself, not this paragraph, before you build. Signing, notarization and the other
`JM_*` variables are in [`signing.md`](signing.md).

## Configuration reference

End users configure everything through the app's Preferences window
(General / Connection / Cache & Storage / Maintenance). Defaults:

- **Redis URL:** `redis://127.0.0.1:6379/1`
- **Volume name:** `zpool` → mount point `/Volumes/zpool`
- **NFS listen:** `127.0.0.1:11049`
- **Metrics / control plane:** `127.0.0.1:11050` (`/metrics`, `/health`,
  `/pin`, `/offline`, `/spool`, `/spool-recover`, `/reclaim`, `/mount-now`).
  Most routes need the user's token: call them with `scripts/control-curl`
  ([control-port.md](control-port.md))
- **SSD cache:** the configured size is respected; it grows only as far
  as needed to keep the pinned set fully cached, and is clamped so the
  boot disk always keeps ≥10 GiB free. Normally `--free-space-ratio` keeps
  JuiceFS eviction 10 GiB above the write spool's preferred 20 GiB admission
  floor. When the host is already below that preferred floor, the spool exposes
  only a 512 MiB working window and never crosses its 10 GiB hard OS floor.
  On an already-constrained disk it may reduce only that extra cushion while
  preserving both a 512 MiB ordering margin and a 512 MiB usable cache window;
  if both cannot fit, caching suspends rather than starving writes. The effective
  floor is exposed as `capacity.cache_free_floor_bytes` in `/cache-status`.
- **Memory buffer:** 2 GiB budget, files <128 MiB (tunable in
  Preferences since Phase 3b).
- **Write spool:** on by default for safe contiguous-prefix reads; an explicit
  user choice is persisted and can disable it in Preferences → Cache & Storage.
  The `JM_SPOOL_ENABLE=1` env var works **only for the `jm5` CLI** — the
  embedded c-archive snapshots its environment before Swift could set
  it, so the app passes the flag through its config JSON instead.
  Spool knobs (CLI: env; app: Preferences/config): `JM_SPOOL_DIR`
  (default `~/Library/Application Support/JuiceMount/spool/`),
  `JM_SPOOL_SIZE_GB` (app default `0`, meaning automatic capacity with the
  safety floors above). Live status:
  `scripts/control-curl -s http://127.0.0.1:11050/spool`.
- **WAN tuning (env, read by the JuiceFS mount layer at start):**
  `JM_WAN_MODE=1` raises JuiceFS `--max-uploads` 20 → 64;
  `JM_MAX_UPLOADS=<n>` overrides directly.

## Logs

- App: `~/Library/Logs/JuiceMount/juicemount.log` (JSON, 16 MB × 5
  rotation)
- JuiceFS daemon: `~/.juicefs/juicefs.log` (auto-tailed into the above
  with WARN aggregation)

## Repo layout

```
juicemount/
├── README.md                  - public-facing overview
├── ARCHITECTURE_juicemount.md - system architecture, data flows
├── MENU_BAR_APP.md            - popover features, shortcuts, troubleshooting
├── CHANGELOG.md               - release notes
├── .githooks/                 - pre-commit (gitleaks) and commit-msg hooks
├── release/builds.tsv         - ledger of issued build numbers
├── skills/juicemount-setup/   - Agent Skill: install, enroll, verify, troubleshoot
│
├── app/JuiceMount/            - Swift Package: menu-bar app
│   └── Sources/
│       ├── JuiceMountCore/    - C interop layer over libnfsd.h
│       └── JuiceMount/        - App.swift, UI, ServerController, NFSBridge
│
├── bridge/cbridge.go          - Go c-archive exports (Start/Stop/Stats/Pin/...)
├── cmd/jm5/                   - headless server CLI
├── cmd/juicemount/            - control client CLI (talks to the app via HTTP)
├── cmd/juicemount-manager/    - server-side Manager web UI binary
│
├── nfs/                       - NFS handler, read/write paths, fd pool,
│                                readahead, membuf, write spool + drainer
├── metadata/                  - SQLite store + Redis sync + FTS5 search
├── cache/                     - direct SSD cache reader (Priority-2 reads)
├── health/                    - FUSEManager, monitor loop, network watcher
│
├── internal/
│   ├── cache/pin/             - pin store + prefetcher + verify-and-repair
│   ├── jmlog/                 - structured JSON logging with rotation
│   ├── manager/               - JuiceMount Manager server implementation
│   ├── metrics/               - RPC counters, /metrics HTTP endpoint
│   ├── nfs/                   - vendored go-nfs fork (see NOTICE)
│   └── nle/                   - Premiere/Resolve/FCPX project parsers
│
├── server/                    - docker-compose stack, juicemount-setup.sh, install and restore docs
├── scripts/                   - build, install, uninstall, QA suite
├── test/                      - integration / e2e / workflow / benchmarks
│   └── mac-isolated/          - zero-password isolated Mac harness (run.sh)
└── docs/                      - engineering docs, signing, agent setup
```

## How a read happens

```
Premiere / Resolve / Finder reads /Volumes/<name>/Project/clip.mov
        ↓
NFS RPC → 127.0.0.1:11049 → nfs/server.go → handler.OpenFile
        ↓
[offline mode + un-pinned?  → fail fast in ms]
        ↓
cachedFile.ReadAt(buf, off):
        ├─ Priority 1: memBuf (small files: prproj, LUTs)
        ├─ Priority 2: cache.Reader (direct pread on JuiceFS chunks/ — bypasses FUSE)
        └─ Priority 3: fuseFD.ReadAt (FUSE → JuiceFS LRU → S3 backend on miss)
```

## How a write happens (spool enabled)

```
Premiere / Finder writes /Volumes/<name>/Project/render.mov
        ↓
NFS WRITE RPC → handler.OpenFile(O_CREATE) → spool.OpenWrite
        ↓
write bytes to a file on local SSD  ← streaming SHA-256
        ↓
Close → fsync → mark "ready" → ACK to Finder   (durable + fast; no wait on MinIO)
        ↓
[background] drainer: copy spool file → JuiceFS FUSE → rawstaging → MinIO
             re-verify SHA-256 at the FUSE hop, then delete the spool file
```

Reads of a just-written file are served from the spool until the drainer
copies it through (3-tier read lookup: spool → cache/readahead/memBuf →
FUSE). With the spool disabled, writes use the direct-to-FUSE path
unchanged. Full detail: `ARCHITECTURE_juicemount.md` § 15.
