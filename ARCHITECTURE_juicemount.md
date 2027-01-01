# JuiceMount Architecture Document

**Last updated:** 2027-01-01 (`main` at `66746de7`)
**Repo:** `github.com/lelanddutcher/juicemount`
**Module:** `github.com/lelanddutcher/juicemount`
**Go version:** 1.26.12 (see `go.mod`)
**Current public release:** 0.5.2 (build 42, see `internal/version/version.go` and `release/builds.tsv`)
**Branch described:** `main` (development code after 0.5.2; features present here are not necessarily in the 0.5.2 release)

This document describes how JuiceMount is put together today. Where a feature is
present on `main` but not yet in the public application bundle, it says so. For
what is released and what is still under acceptance, read
[`docs/release-0.5.md`](docs/release-0.5.md) and `CHANGELOG.md`.

---

## 1. System Overview

JuiceMount is a self-hosted video-editing storage client built on JuiceFS. It
has two halves:

1. **The Mac client** — a menu-bar app and Go core that presents a JuiceFS
   volume to Finder and NLEs through a localhost NFS v3 server. A local SQLite
   metadata mirror, SSD block cache, pinning/offline controls, and a default-on
   write spool keep the hot path on the Mac. By default the bundled JuiceFS
   engine mounts through macFUSE; an optional direct engine removes macFUSE by
   talking to a JuiceFS engine helper over a private Unix socket.
2. **The server stack** — Docker Compose services on a NAS or Linux host:
   Redis for JuiceFS metadata, an authenticated RESP proxy in front of Redis,
   an S3-compatible object store for chunks, a Manager web UI/API, and an
   optional derivative farm and remote-access node.

### What it is

- A Go NFS v3 loopback server (`127.0.0.1:11049`) backed by a local metadata
  mirror and a JuiceFS engine (macFUSE by default, optional direct helper).
- A native macOS Swift app that runs and supervises the client stack, exposes
  health/upload/recovery state, pins files for offline use, and talks to the
  control plane on `127.0.0.1:11050`.
- A server-side gateway (`jm-respproxy`) that authenticates named principals and
  controls what each principal can read or write in Redis.
- A JuiceFS volume whose metadata is in Redis and whose file data is in an
  S3-compatible bucket in JuiceFS's documented chunk format.

### What it is not

- Not a full NFS server: no Kerberos/AUTH, and `locallocks` keeps locks between
  programs on one Mac only. Coordination between Macs comes from the metadata
  model, the responsive write engine, leases on the server, conflict copies,
  and version history — not from distributed NFS locking.
- Not a replacement for JuiceFS: JuiceFS owns chunk layout, Redis metadata, and
  object storage.
- Not a multi-tenant cloud service: one user/team owns the volume and the
  server; do not expose Redis, the object store, or the Manager to the public
  Internet.
- Not a backup: the Manager can copy data to backup destinations and restore
  metadata/objects, but keeping a real backup is the operator's job.

---

## 2. Repository and Package Map

```
app/JuiceMount/          Swift menu-bar app, Setup Assistant, search, preferences,
                         control-plane client, diagnostics exporter, helper UI
bridge/                  Go c-archive exposed to Swift (Start/Stop/Stats/Pin/...)
cmd/                     Built executables:
  jm5                      headless client stack (CLI)
  juicemount               control client talking to 127.0.0.1:11050
  juicemount-manager       server Manager web UI/API + trash helper + Link node
  juicemount-mcp           MCP server for agent access to a mounted volume
  juicemount-unmountd      privileged macOS unmount/eject helper
  juicemount-mount-probe   mount/liveness probe used by helpers and tests
  juicemount-watch         watch/control utility
  jm-respproxy             authenticated Linux RESP proxy
  jmfarm                   derivative worker (CPU)
  jmctl, jmcompare, jmstress, jm-linkbench, jm-linkprobe, jm-linkserve,
  jm-tier0proof            operational/lab/static-proof tools
nfs/                     NFS handler, read/write paths, spool + drainer,
                         replacement/custody, sidecars, leases, engine adapters
metadata/                SQLite mirror, Redis sync, keyspace push, identities,
                         own-marks, spool tables, FTS5 search
cache/                   JuiceFS block cache reader/session, mapping lifecycle
health/                  FUSE generation manager, health monitor, netwatch,
                         reachability, network profile, route ceilings
internal/nfs/            vendored fork of willscott/go-nfs with JM changes
internal/enginehost/     engine-direct helper supervisor, Unix door, levels
internal/respproxy/      authenticated Redis RESP proxy, guard, leases, grants
internal/voltrash/       trash view/mover and version-history mover (helper)
internal/manager/        Manager API/UI, enrollment, principals, backups,
                         maintenance, smart folders, continuity, farm control
internal/derivatives/    derivative blob paths and atomic writes
internal/farm/, farmqueue farm workers, Redis job queue, sidecar ingestion
internal/smartfolders/   Recents/Collections/Queries views
internal/continuity/     catalog, identities, collections, queries, assertions
internal/cache/pin/      pin store, prefetcher, block pins, path proofs
internal/                other support packages: agentmcp, appisolation,
                         auditlog, backendfixture, bundledjuicefs, cplane,
                         credstore, deviceid, enrollclient, fusecustody, gather,
                         historypath, jmlog, juicefsbin, keptfiles, linkconfig,
                         liveness, metrics, mountbroker, mounttable, netprofile,
                         nfscustody, nfsexport, nle, openfiles, privatefile,
                         redistestfixture, redisurl, serve, servicecontrol,
                         testguard, thumbcache, tier0proof, unmountd, version
contract/                consumer contract spec, schemas, fixtures
server/                  Docker Compose stack, server apps, setup/upgrade/restore
                         scripts and server documentation
third_party/juicefs/     pinned, patched JuiceFS source + SOURCE.json hashes
scripts/                 build, release, CI gates, QA suite, hygiene checks
test/                    integration/e2e/lab/benchmark harnesses
docs/                    engineering, release, signing, setup and incident docs
release/builds.tsv       ledger of issued build numbers
```

Notable command binaries (run any with `--help` for current flags):

- `cmd/jm5` — standalone Go client stack. Useful for headless/Linux labs and
  for running the same runtime as the app without Swift.
- `cmd/juicemount` — operator CLI over the local control HTTP API (`pin`,
  `unpin`, `status`, `offline`, `prefetch-project`).
- `cmd/juicemount-manager` — the server Manager (standalone or embedded), plus
  the internal trash helper mode and the optional `--link-node` mode.
- `cmd/jm-respproxy` — the server-side Redis proxy binary.
- `cmd/jmfarm` — derivative worker (CPU; GPU variant under `server/juicefarm-gpu`).
- `cmd/juicemount-mcp` — MCP tools server (`serve --mount ...`).
- `cmd/juicemount-unmountd` — root-owned macOS unmount/eject helper.

---

## 3. Client Runtime and Lifecycle

`internal/serve` assembles the canonical client stack (`serve.Runtime`). Both the
Swift app (through `bridge/cbridge.go`), `cmd/jm5`, and isolated Mac tests use
this same runtime so behavior cannot fork between entry points.

### Startup order

`serve.Start` normalizes configuration and then runs the ordered startup:

1. **Open the SQLite mirror** at `~/.juicemount/metadata.db` (or configured
   path), initialize the spool schema, and check for unresolved spool
   publication before any subsystem touches the volume. If unfinished spool
   rows exist, serving refuses to silently prune them; the spool is enabled for
   recovery even when the preference is off.
2. **Connect Redis and build the cache session.** The cache session resolves
   the volume identity and verifies that the local JuiceFS block cache belongs
   to this volume before serving cached bytes.
3. **Resolve the engine level** (`fuse` by default; `shadow`, `reads`,
   `control`, `meta`, `writes`, `direct` are opt-in; see §8).
   - In `fuse` mode, a generation-aware FUSE manager owns the hidden JuiceFS
     mount under `~/.juicemount/` (normally `fuse-internal.generations/...`). It
     binds each start to a never-reused mount namespace and verifies identity
     and ownership before mounting or retiring a generation.
   - In `direct` mode, no FUSE mount is created; a standalone `juicefs jm-engine`
     helper is started and supervised over a private Unix socket.
4. **Create the NFS server** with the selected engine. In hybrid modes a
   `HybridEngine` routes supported operations through the engine door and falls
   back to FUSE for the rest. In direct mode a `DirectEngine` serves every
   operation through the helper and fails closed while the helper is unavailable.
5. **Prepare the spool and drainer** if enabled (default in the app):
   open the spool root, run boot recovery, rebuild capacity accounting, attach
   the drainer, and (when enabled) attach the replacement-recovery lease client.
   Recovery runs before the NFS listener so a crash cannot expose half-uploaded
   names.
6. **Mount the FUSE engine** (unless `--no-fuse` or `direct`), run the initial
   Redis-to-SQLite sync, then **start the NFS listener**.
7. **Start background workers**: FUSE monitor, spool drainer, replacement
   lease client, reachability monitor, network watcher, metadata preparation
   workers, Redis reconciler/keyspace subscribers, and cache-session renewers.
   The metrics/control HTTP server is attached in the same lifecycle.
8. On any startup failure, the runtime unwinds in reverse order, quiesces NFS
   clients, stops handlers/drainer/leases/engines, and either completes cleanup
   or returns `ErrCleanupIncomplete` so the caller can retry `Stop` while
   keeping custody of live dependencies.

### Shutdown order

`Runtime.Stop` is ordered and resumable:

1. Disable automatic NFS remounts, retire the listener, quiesce active NFS
   clients, and stop the handler.
2. Stop replacement leases and helpers, call the host's pre-backend-stop hook.
3. Roll back the FUSE generation (or stop the direct helper), close the engine
   door, and close the engine.
4. Stop metrics, network watcher, health monitor, cache session, Redis client,
   reset process singletons, and close SQLite. Any step that cannot prove
   completion returns `ErrCleanupIncomplete` rather than pretending cleanup
   succeeded.

The Swift app's "Stop" is a lighter lifecycle distinction from full quit: a
normal Stop keeps the kernel mounts in place when possible so a Start is quick,
while shutdown/quit tears down everything. The app has a separate serving
process role and an unmount helper for privileged mount/eject operations.

---

## 4. NFS Server and Mount

### Protocol layer

`internal/nfs/` is a vendored fork of `willscott/go-nfs`, with JuiceMount-specific
changes kept under `[JM5]` comments. It implements NFSv3 over TCP with:

- Inode-based file handles (`ToHandle`/`FromHandle`) and deterministic
  READDIRPLUS verifiers.
- A response buffer pool, TCP_NODELAY, a 1 MiB buffered writer, and a
  batch-draining write serializer.
- Per-request admission classes (read, data read, write, mutation) so navigation
  and metadata calls cannot be stuck behind a full pool of slow mutations on the
  single connection macOS multiplexes.
- Handlers for GETATTR, SETATTR, LOOKUP, ACCESS, READLINK, READ, WRITE, CREATE,
  MKDIR, SYMLINK, MKNOD, REMOVE, RMDIR, RENAME, LINK, READDIR, READDIRPLUS,
  FSSTAT, FSINFO, PATHCONF, and COMMIT, with JuiceMount-specific optimizations
  (pre-serialized GETATTR bodies, no pre-op stat on WRITE, exclusive CREATE
  handling, pooled buffers).

`nfs/` is the JuiceMount handler: the metadata mirror path, read/write engines,
spool/drainer, conflict handling, sidecars, leases, offline gates, and
recovery logic all live here. `nfs/server.go` owns the listener, restart/quiesce
lifecycle, and listener retirement.

### Canonical macOS mount options

`internal/serve/mount_opts.go` builds one option string for the bridge, `jm5`,
and isolated harnesses. Defaults on current `main`:

```
port=11049,mountport=11049,hard,intr,timeo=400,retrans=2,mutejukebox,
nonegnamecache,nordirplus,locallocks,rsize=1048576,wsize=<computed>,
dsize=1048576,readahead=<netprofile floor, max 16>,
acregmin=1,acregmax=3,acdirmin=1,acdirmax=2,vers=3,tcp
```

Key points:

- `hard,intr` avoids silent data loss from a timed-out mmap read turning into a
  SIGBUS; `mutejukebox` suppresses user alerts for deliberate retryable NFS
  responses.
- Short attribute-cache windows keep peer edits and new files visible within a
  few seconds; `JM_NFS_LEGACY_ACTIMEO=1` restores the old one-hour `actimeo=3600`
  setting for comparison, and `JM_NFS_ACREG`/`JM_NFS_ACDIR` override the windows.
- `nonegnamecache` plus `nordirplus` is a workaround for a macOS NFS client
  behavior (issue #168): with READDIRPLUS enabled, macOS can answer a negative
  lookup for `._` sidecars from its own folder listing and block creates.
- `locallocks` lets macOS keep local locks between programs on one Mac.
- `readahead` is bounded by `internal/netprofile` so a fast-LAN setting does not
  turn into a huge burst after a handoff to a slow/cellular link.
- The export name is sanitized from the volume name (colons and unsafe path
  characters are replaced) and the NFS export source is validated before mount.

`internal/nfscustody`, `internal/mountbroker`, `internal/mounttable`, and
`cmd/juicemount-unmountd` manage mount ownership, verification, and privileged
unmount/eject paths.

---

## 5. Metadata Mirror and Redis Sync

### Local SQLite mirror

`metadata/` keeps a SQLite mirror (modernc SQLite, WAL mode) at
`~/.juicemount/metadata.db`. The `entries` table stores path, name, parent,
type, size, mtime, inode, mode, and `local_only`; `store_meta` stores durable
mirror metadata; `entries_fts` is an FTS5 trigram index for instant filename
search. Additional additive tables track spool state, replacement/custody,
file identities, pending folders/symlinks, and other recovery state.

The store keeps in-memory path, inode, and children maps so lookups, listings,
and GETATTR normally avoid SQLite queries. SQLite is the durable write-behind
and restart source; the mirror is a cache of the JuiceFS volume, not the
authority. `Store` methods used by the hot path include in-memory insert/delete,
batched `BulkInsert`, paginated `ListChildren`, and background FTS maintenance.

### Redis synchronization

`metadata/redis.go` maintains two complementary mechanisms:

1. **Real-time events** — clients publish `juicemount:metadata` pub/sub messages
   on create/update/rename/delete. Events carry an `origin` client ID. A client
   ignores an echo of its own operation when applying it (`applyOwnEcho`), and
   verifies/repairs the row if another client's older event disagrees.
2. **Keyspace push and batch reconciliation** — when Redis keyspace
   notifications are available, the client follows keyspace events; periodic
   full-tree reconciliation (default 30 seconds, backoff on failures) remains
   the safety net. Reconciliation reads JuiceFS directory/inode keys from Redis,
   resolves paths, and bulk-inserts them into SQLite. Pruning of absent entries
   is deliberately slow and bounded (multiple consecutive absences, per-path
   verification, probe/time budgets) and never prunes pinned or local-only work
   incorrectly.

The mirror also carries save/peer-edit state:

- **File identities** (`file_identities`) keep multi-hop save identity across
  restarts and renames.
- **Own marks / last-heard / own-date** state distinguishes this Mac's changes
  from teammates' changes when clocks or ctimes are close.
- **Sidecar snapshots and assertion merges** preserve `.juicemount`-sidecar and
  derivative/assertion edits across peer changes without clobbering unknown keys.
- **Scan filtering** excludes internal paths (`.trash`, `.juicemount`,
  AppleDouble/system sidecars) from user-facing listings while keeping their
  metadata available where needed.

Search uses the local FTS5 index. It is filename/path search over the mirror,
not content-aware media search; the released docs state the measured scale of
earlier tests rather than claiming a universal guarantee.

---

## 6. Read Path and Caching

The read path is selected by the engine abstraction (`nfs/engine*.go`):

1. **Offline / pin gate** — when offline mode is on, un-pinned reads fail fast
   with EIO/ENXIO before waiting on a dead link. Pin eligibility checks live in
   `internal/cache/pin` and are applied at open time and read time.
2. **Active spool read** — bytes of a file still waiting in the local write
   spool are served from the local spool file, so a just-saved file is readable
   before the drainer publishes it.
3. **Memory buffer** — small files (configurable threshold, default 128 MB,
   total budget 2 GB) can be held in Go heap for zero-syscall reads. Good for
   project files, LUTs, XML, and similar hot small files; avoided for large media.
4. **SSD cache reader** — `cache/` reads JuiceFS block-cache files directly from
   local SSD, using chunk/slice mappings from Redis and a local slice cache.
   The reader is owned by a cache session that verifies it belongs to the
   current volume before serving bytes. Mapping refresh/trim caps memory and
   serializes renewals.
5. **Engine read** — the configured engine:
   - `FUSEEngine`: pread through the hidden JuiceFS FUSE mount;
   - `HybridEngine`: reads/prefetch (and, at higher levels, control/meta/writes)
     through the engine door when the helper supports them, falling back to
     FUSE for unsupported or unavailable operations;
   - `DirectEngine`: reads through the standalone helper socket with no FUSE
     mount, failing closed when the helper is down.

Supporting read machinery:

- **FD pool** — reuses open file descriptors to avoid repeated FUSE opens;
  separate read/write pools with idle eviction and invalidation on path/content
  changes.
- **Readahead / demand-first** — sequential-read detection and bounded
  prefetch, with far-link demand logic and read-admission/QoS pools so a burst
  of sequential reads does not starve navigation.
- **Read handles / timeline tracing** — descriptor-bound cached info and handle
  affinity checks prevent a READ from pairing one file's bytes with another
  file's size/mtime after a replace or rename.
- **Cache-session qualification** — if the local block cache cannot be proven
  to match the volume, direct cache reads are disabled and reads fall back to
  the engine rather than serving stale blocks.

---

## 7. Write Path and Save Safety

JuiceFS/NFSv3 has no protocol close notification, but macOS applications save in
different ways: create + write + close, write in place, temp-file + rename over
the destination, and move-away + recreate. JuiceMount handles all of them with
one rule: **never acknowledge a save as durable until the bytes are on local
SSD or committed through the server path**, and never let an offline/local save
silently overwrite a teammate's newer version.

### Default app path: write spool

In the Mac app the write spool is **on by default** (Preferences → Cache &
Storage). `O_CREATE` writes are accepted into a local spool file on SSD with
streaming SHA-256; the NFS reply is sent after local durability. A background
drainer publishes the file to JuiceFS (through FUSE, or through the direct
helper when `engine=direct`), verifies integrity, and removes the spool copy.

Key behaviors layered on the spool (details in §15):

- **Save finalization** — quiet/small files finalize after a short idle window;
  rename-over-destination saves finalize on the rename signal instead of
  waiting seconds (the fast-rename path).
- **Rename/create/move safety** — a rename or delete that races with a peer or a
  waiting local save is checked against the server and the local waiting state;
  late renames retain observation state across restarts so they do not replace
  a teammate's version blindly.
- **Conflict copies** — when two clients change the same file, both versions
  survive: the local save is published as a conflict copy beside the file (for
  example `name (conflict <peer> <timestamp>).ext`) and the user is told in the
  menu bar.
- **Replacement custody** — atomic replacement writes (`tmp` + rename, in-place
  replacement) keep a witness/custody record so a crash or interrupted publish
  can be settled without losing the old or new bytes.
- **Spooled MKDIR and pending folders/symlinks** — with the spool on, folder
  creation can answer locally and the drainer creates the folder on the volume
  in parent order, reserving inode numbers; pending state survives restart.
- **Set-aside/failed saves** — a save that cannot be safely resumed is kept as a
  named local file under the app's "files kept" folder and surfaced in the menu,
  never silently deleted.
- **Open-file/late-writer protection** — handles, open-file guards, and sidecar
  checks keep a late program write from landing in a replaced file.

### Direct path when spool is off

With the spool disabled (or for operations the spool does not cover, such as
in-place appends to an existing server file), writes go through the engine and
the metadata mirror. Size tracking, write-turn serialization, open-file
identity checks, late-write rescue, and conflict rules still apply. Writes on
`direct` use the helper socket; writes on `fuse` use FUSE plus the same
metadata/guard layers.

---

## 8. Engine-Direct (Optional, No macFUSE)

`engine-direct` is the architecture that removes macFUSE from the Mac client by
speaking a private RPC protocol to a JuiceFS engine helper. It is **optional on
`main`** and **off by default**; the default engine remains `fuse`. Do not treat
direct mode as the released default or as fully accepted for all workflows.

### Levels

`internal/enginehost/level.go` defines the `JM_ENGINE` levels:

| Level | Meaning |
|---|---|
| `fuse` (default, empty) | Today's behavior: hidden JuiceFS FUSE mount only |
| `shadow` | Runs an idle, read-only helper beside FUSE; health only |
| `reads` | Reads and prefetch go through the engine socket inside `juicefs mount` (door), beside FUSE |
| `control` | Allowlisted control messages also route over the door |
| `meta` | Metadata RPCs (lookup, readdir, readlink, statfs) route over the door |
| `writes` | Write and namespace-mutation RPCs route over the door |
| `direct` | Standalone helper with no macFUSE mount; every operation goes through the helper socket |

The Swift app exposes a hidden `engineLevel` preference (and the Go config has
`engine_level`); an unknown level is a startup error, never a silent fallback.

### Components

- **Bundled JuiceFS helper** — the pinned, patched JuiceFS source under
  `third_party/juicefs` includes `pkg/jmengine` and `cmd/jm_engine.go`, exposing
  a versioned Unix-socket protocol for reads, metadata, writes, control, and
  stats. `internal/enginehost/version.go` checks the exact bundled version
  string before accepting a helper.
- **`internal/enginehost`** — starts, watches, restarts, and stops the helper
  (`Supervisor`), opens the private engine door (`Door`), handles readiness and
  predecessor cleanup, and exposes health/stats. The socket path respects
  `AppIsolation` and stays within Darwin's socket path limit; it is not created
  in a world-writable temp directory.
- **Engine adapters in `nfs/`** — `FUSEEngine` is the existing read/write engine
  over the FUSE mount; `HybridEngine` prefers the door where supported and
  falls back to FUSE; `DirectEngine` implements the full engine/meta/write
  surface over the standalone helper and fails closed while the helper is not
  ready. Epochs increment on helper/FUSE restarts so stale handles cannot be
  carried across a new engine generation.
- **Direct helper lifecycle** — `DirectHelperConfig` launches the helper with
  the same credential/settings path a FUSE mount would receive, supplies the
  metadata password over the private start channel, and pauses restarts while
  offline or unreachable. `serve.DirectHelperEvidence` and metrics adapters
  report the helper where a FUSE mount's health would normally appear.
- **Drainer support** — with `engine=direct`, the spool drainer publishes
  through the helper instead of a FUSE path.

### Status and safety boundaries

- Default remains `fuse`; direct mode is an opt-in switch for testing/evaluation.
- Direct mode has no macFUSE mount and no FUSE identity paths; operations fail
  closed if the helper is unavailable rather than returning stale data.
- The hybrid levels keep FUSE as the fallback for operations the helper does
  not support at that level, and requires matching protocol capabilities.
- Public acceptance for making direct the default is still open; see
  [`docs/release-0.5.md`](docs/release-0.5.md) and the current release notes for
  the honest state.

---

## 9. Cache Pinning, Offline Mode, and Prefetch

- **Pin store** (`internal/cache/pin/store.go`) is a SQLite registry in
  `pin.db` (separate from the metadata DB to avoid WAL contention). It records
  pinned files/folders, status (`Pending`, `Prefetching`, `Ready`, `Failed`,
  `Unpinned`), bytes cached, timestamps, and root paths.
- **Prefetcher** (`prefetcher.go`) is a bounded worker pool that reads pinned
  files through the engine/FUSE and guarantees JuiceFS caches the blocks. It
  runs queue-drain and periodic re-warm loops (`PullPending`, `ReWarmupLoop`)
  and `VerifyAndRepair` for transient failures or missing coverage.
- **Pinned block coverage / path proofs** (`internal/cache/pin/blockpin.go`,
  `pathproof.go`, plus `cache/mapping_renew.go` and `cache/mapping_trim.go`)
  renew slice mappings, bound mapping memory, and prove that a pinned path still
  names the same inode/content after renames or peer changes.
- **Offline gate** — `pin.IsOffline()` is a lock-free switch checked at open
  and read time. Un-pinned reads fail fast (milliseconds) instead of waiting
  for a dead NFS retry timeout; pinned files are served from local cache.
- **Auto-offline / reachability** — `health.Reachability` tracks backend
  protocol failures and live traffic; two consecutive failed probes (with a
  quick confirmation) engage automatic offline mode, and recovery lifts it.
  Cache-session qualification and route ceilings prevent a stale cache or
  faster link from being trusted blindly.
- **Pin-following** — pins track renamed folders where possible (path proofs
  and inode-aware follow), and the Manager/FUSE identity checks prevent a
  phantom purge from being confirmed by a wedged mount.

---

## 10. Health, Network, and Link

- **`health.FUSEManager` / generation manager** launches the bundled JuiceFS
  mount with `--no-usage-report`, writeback enabled, configured cache size and
  a dynamically derived `--free-space-ratio` (`health/cachesize.go`,
  `health/volume_settings.go`). The ratio keeps JuiceFS's eviction floor above
  the write spool's 20 GiB admission floor: preferred 30 GiB (20 GiB spool floor
  + 10 GiB headroom), adaptive fallback on constrained disks preserving a
  512 MiB gap and 512 MiB usable cache window, clamped to `[0.01, 0.25]`, with
  a 10 GiB hard free floor; `0.01` is only the lower bound on large disks, and
  an already-stricter configured ratio is never weakened. Mounts use a
  generation-owned path. It monitors the child, verifies mount identity,
  remounts after crashes when safe, and reports mount/FUSE health.
- **`health.HealthMonitor`** periodically checks Redis (PING), the object store
  health endpoint, the engine/FUSE mount, and the NFS mount point, with
  connection-state transitions and a grace period after network changes.
- **`health.NetWatcher`** polls active interfaces and backend route changes,
  firing callbacks for Redis reconnect/sync and updating `internal/netprofile`
  with link estimates. `RouteCeiling` keeps adaptive policies conservative
  after interface changes.
- **`internal/netprofile`** supplies link/throughput estimates used by mount
  options, readahead, mount behavior, and transfer scheduling.
- **`nfs/link.go` + `internal/linkconfig` + `cmd/juicemount-manager`** implement
  JuiceMount Link: an embedded Tailscale/tsnet node on the Mac with loopback
  TCP proxies to the NAS (Redis proxy, object store, Manager) and an optional
  NAS node container + embedded Headscale control server on the server
  (`server/docker-compose.link.yml`). Link is opt-in; LAN/private-route access
  remains the baseline. The Manager handles pairing, node identity, approvals,
  and route policy; Link never exposes Redis/object store to the public
  Internet by itself.
- **Enrollment and credentials** — `internal/enrollclient` + Manager enrollment
  gives a Mac a named Redis principal and (on current `main`) a per-Mac
  object-store key. The Swift app stores secrets in Keychain; they are never
  logged or persisted in plain config. Per-Mac object keys are provisioned by
  `server/minio/keyd.sh`/`minio-keyd` and limited by object-store policy.

---

## 11. Bridge, Control Plane, and Swift App

### C ABI bridge (`bridge/`)

`bridge/cbridge.go` builds the Go c-archive linked into the Swift app. Its
exports include lifecycle (`NFSServerStart`, `NFSServerStartAutomatic`,
`NFSServerStop`, `NFSServerStopMount`, `NFSServerShutdown`,
`NFSServerShutdownForced`), status/stats/metrics/search, pin/offline controls,
enrollment, and diagnostics. The bridge owns the process-wide lifecycle lock,
serving-desired state, background-service coordination, mount custody, and the
HTTP control server.

### Control HTTP API (`127.0.0.1:11050` by default)

Built-in metrics server routes include `/metrics` and `/health`; the bridge
registers control routes such as:

- Cache/pin/offline: `/pin`, `/unpin`, `/cache-status`, `/offline`, `/reclaim`,
  `/verify-pins`, `/cache-clear`, `/prewarm`, `/warmup`;
- Spool and recovery: `/spool`, `/spool-recover` (`retry-failed`,
  `save-kept`, `clear-stalled`, `clear-failed`), `/project-leases`,
  `/project-leases/release`, failed-save/kept-save routes;
- Volume/health/control: `/health`, `/diagnose`, `/self-test`, `/mount-now`,
  `/stop`, `/sync`, `/eject-now`, `/force-eject` (honest refusal; never
  detaches by path), `/whoami`, `/residency`, `/lookup`, `/du`, `/metadata`,
  `/presence`, `/activity`, `/thumbs`, `/thumb-local`, `/ql-preview`,
  `/deriv-reads`, and optional `/debug/pprof/*` routes;
- Consumer/continuity routes: `/derivatives`, `/derivatives/batch`,
  `/derivatives/changes`, `/derivatives/register`, `/blob`, `/assertions`.

The exact route set is defined in `bridge/` and the contract fixtures under
`contract/`. Mutating control requests use the control header/guard and local
loopback binding; the control listener is not a remote API.

### Swift app

`app/JuiceMount` is a SwiftUI/AppKit menu-bar app containing:

- Menu bar/popover UI, glance-state icon, Setup Assistant, Preferences
  (Connection, Cache & Storage, Maintenance), Search window (FTS5-backed),
  failed-saves/kept-saves UI, two-versions/conflict UI, diagnostics export,
  and volume-holder/stop/quit flows.
- `ServerController` and `NFSBridge` — process lifecycle, config persistence,
  credential hydration from Keychain, enrollment, health polling, recovery
  watchdogs, and calls into the Go bridge.
- `Package.swift` and Swift probes under `app/JuiceMount/Tests/`.
- Structured logs: `~/Library/Logs/JuiceMount/juicemount.log` (JSON, rotated)
  plus JuiceFS daemon WARN/ERROR aggregation via `internal/jmlog`.
- No telemetry. Automatic network activity is limited to the configured Redis
  and object-store endpoints, localhost control, and Link when enabled; the
  only update check is the explicit **Check for Updates…** action.

`internal/appisolation` provides the isolated test mode that keeps scratch
config/state/ports away from a real install; `bridge/*isolation*_test.go` and
`test/mac-isolated/run.sh` exercise it.

---

## 12. Server Stack and Volume Layout

### Compose services (`server/docker-compose.yml`)

| Service | Role | Published port |
|---|---|---|
| `redis` | JuiceFS metadata authority, AOF persistence | internal only |
| `respproxy` | Authenticated RESP gateway for named principals | 30179 |
| `minio` (S3-compatible) | Object store for JuiceFS chunks | 30151 (S3); 30152 console loopback-only by default (`JM_MINIO_CONSOLE_BIND`) |
| `minio-keys` / `minio-keyd` | Per-Mac object key provisioning and reconciliation (`minio-keyd` optional under the `per-mac` profile) | internal |
| `juicefs-init` | One-shot preflight and first-time volume format | — |
| `juicefs` | Server-side JuiceFS mount / maintenance / loopback WebDAV | 127.0.0.1:30180 (loopback) |
| `juicemount-manager` | Manager web UI/API, enrollment, principals, backup, maintenance, trash/history, smart folders/continuity, farm view | 30190 |
| `juicefarm` | CPU derivative worker | internal |
| optional `juicemount-link` + Headscale (`docker-compose.link.yml`) | Self-hosted Link control/relay node container | 30193 + WireGuard UDP |

A standalone GPU worker image lives in `server/juicefarm-gpu/`; it is not a
Compose service or profile in the base `server/docker-compose.yml`.

`server/scripts/juicemount-setup.sh` generates secrets into a mode-0600 `.env`,
starts the stack, and prints the Manager URL and sign-in key. Upgrades from
0.5.1+ use `--upgrade` with downgrade/Redis-ACL guards and automatic rollback of
config/images; data is never touched. `server/INSTALL-TrueNAS.md`,
`server/README.md`, and `server/RESTORE.md` are the operational references;
`server/release.env.example` is the settings template.

### Volume layout highlights

- JuiceFS metadata keys live in Redis (`d*` directories, `i*` inodes, `c*`
  chunks, slices, etc.); the proxy owns and wraps mutations.
- Trash: `.trash/<UTC hour>/<folder inode>-<inode>-<name>` (JuiceFS hourly
  buckets).
- Internal subtree: `/.juicemount/derivatives/<inode>/...` for generated
  derivative blobs and sidecars; `/.juicemount/history/...` for version history
  (§14). Clients omit `/.juicemount` from normal listings.
- JuiceFS metadata dumps: with `--backup-meta 6h`, JuiceFS writes
  `<volume>/meta/dump-YYYY-MM-DD-HHMMSS.json.gz` to the volume's own bucket.
  Manager whole-volume backups copy the newest readable dump to
  `<destination>/.juicemount-metadata/` on the backup destination (along with
  the object-store data).
- Derived sidecars (`ai.logger.json`, assertions, etc.) are handled with
  byte-preserving merges so unknown keys are not dropped.

---

## 13. RESP Proxy (`respproxy`)

`internal/respproxy` (binary `cmd/jm-respproxy`, container `server/respproxy`)
is the only network path to Redis. It expects Redis ACLs so its upstream login
cannot be used directly by clients and manages client authentication itself.

### Principals and authentication

- Principals are defined in a versioned `principals.json` file with argon2id
  password hashes (OWASP parameters; bounded parsing). Entries have a name,
  kind, optional host, and disabled flag.
- Principal kinds: `mac` (editor Mac), `farm` (derivative worker), `manager`
  (Manager service), `bg` (server background jobs: gc/trash/fsck), `webdav`
  (read-only), `admin` (operator; actions are audited).
- **There is no anonymous principal.** Unauthenticated commands are refused
  before a decision unit is built. The Manager can rotate/reload principals and
  deliverables; older proxies reject newer file versions rather than guessing.
- People/grants (file format version 2) map Mac devices to a person with
  `access` (`all` or `granted`) and folder grants. While grants are in force, a
  granted person can write only inside granted folders (with trash-dest and
  shared-derivative exceptions); an unassigned Mac cannot write. Grants are
  checked in every proxy mode.

### Modes and decision flow

The proxy supports `passthrough`, `observe`, and `enforce` modes (config or
`jmlease:v1:cfg` mode override). Each command (or `WATCH…MULTI…EXEC` unit) is
classified and evaluated:

1. Reads, metadata pub/sub, and allowed `JM.*` commands pass without a lease
   decision.
2. The guard (`guard.go`) checks command gates and key shapes: admin-only keys
   (settings, ACLs, quotas, `jmlease:*`), background-only keys (sessions,
   sliceRef/delSlices, trash cleanup), farm keys, counters, presence, link
   benchmark keys, project-scoped keys, and unknown shapes. Unknown or malformed
   shapes are refused, never forwarded blindly.
3. Project-scoped writes go to `Policy.Decide` (`decide.go`/`leases.go`), which
   checks lease ownership, grants, trash rules, allocation ownership, and
   accounting. In `observe`/`passthrough` lease denials are logged/allowed as
   configured; in `enforce` they return a proxy denial that JuiceFS surfaces as
   an error (often EROFS/EACCES).

The guard also enforces bounds and isolation: pre-auth connection queues per
IP and globally, connection/memory/transaction budgets, read limits inside
transactions, heavy-read concurrency limits, and reply/backpressure bounds. A
singleton lease (`jmlease:v1:proxy`, renewed) prevents two proxies from deciding
for one volume at once.

### Leases and fencing

The lease table (`jmlease:v1:p:<root>`) is backed by Redis and evaluated by the
proxy from stored timestamps (not Redis TTLs), so it survives proxy restarts:

- **Auto lease**: held while a Mac is online; released after idle time with no
  admitted writes/pending work or after an orphan window with no heartbeat.
- **Checkout lease**: explicit long-lived reservation (bounded from first
  grant; re-acquire cannot extend past the original cap) that survives offline
  periods.
- **Epochs** (`jmlease:v1:epoch:<root>`) increase on grant/end/expiry/break;
  lease log events go to `jmlease:v1:log` for audit/observability. Per-project
  RW locks fence decisions so a unit decided under an old holder cannot commit
  after a transfer.

Additional safety layers:

- **Crash fence**: compares Redis `run_id` across proxy restarts/restores and
  bumps JuiceFS ID allocator counters (`nextchunk`, `nextinode`, `nextsession`)
  by a margin so IDs lost from an AOF tail or metadata restore are never handed
  out again to a stale cache.
- **Allocation ownership**: session IDs, slice IDs, and inode batches are owned
  by the principal whose `INCR`/`INCRBY` reply the proxy observed; a client
  cannot claim IDs it was not allocated. Used slice bits are tracked in Redis.
- **Audit log**: per-person/write decisions and metadata can be appended to the
  audit log (`internal/auditlog`) with retention/tamper checks surfaced by the
  Manager.
- **Per-Mac object keys**: separate from Redis auth; `minio-keys`/`keyd` give a
  Mac an object-store key with a bucket policy that cannot overwrite/delete
  arbitrary blocks, and the Manager tracks key delivery/revocation.

---

## 14. Trash and Version History (`internal/voltrash`)

The server can list, restore, and move entries in the JuiceFS trash without a
FUSE mount. `internal/voltrash` has two halves for safety:

- **`View`** only reads. It scans `.trash/<hour>/` in bounded steps (HSCAN/MGET)
  so listing a large trash stays bounded in memory and does not hold Redis for
  long.
- **`Mover` / helper process** changes things only through the JuiceFS metadata
  client (rename with no-replace, remove) in a short helper process
  (`juicemount-manager trash-helper`). A JuiceFS call cannot be cancelled and
  may terminate its process, so it never runs inside the Manager HTTP process.

### Trash operations

- List entries and resolve the original path/folder state; decode the JuiceFS
  trash leaf naming (inode/folder/name) and tolerate version differences.
- Restore a file or folder at a chosen destination without overwriting an
  existing entry; restore a folder's contents with bounded progress/undo data;
  remove an entry or empty trash with explicit confirmation.
- Check out the destination project lease through the proxy before a restore,
  and keep audit state of restore/remove operations. A failed or interrupted
  restore is resumable and reports where anything still waits.
- Trash entries are UI/Manager operations in the Manager container; the
  standard install uses the metadata client login, not a local FUSE mount.

### Version history (design A, present on `main`, not in the 0.5.2 release)

A save that replaces a file leaves the old content in the trash for JuiceFS's
trash retention. The history mover takes versions of project files out of the
trash into a protected folder before the trash expires them:

```
/.juicemount/history/<containing folder inode>/<file name>/<timestamp>-<file inode>[-n]
```

- The storage directory is keyed by the file's parent/containing folder inode
  (`w.Folder`); the opt-in rules are configured per top-level folder.
- Moving into history is a metadata **rename**; no file bytes are copied.
- History rules are opt-in per top-level folder through the Manager
  (`GET/PUT /api/history`), off by default. Defaults keep project-style file
  kinds (editing projects, documents, audio/subtitle/project formats; media and
  caches are excluded), a max file size of 1 GiB, all versions for 7 days, then
  one per hour for 30 days, a space limit of 200 GiB, and gone-file retention of
  90 days. Busy files are thinned; retention is bounded.
- The mover runs periodically (and on demand) under the `bg` login with a Redis
  lock, uses the project lease checkout for restores, and writes a status file
  (`history.json` next to the Manager state). It reports missed/early/emptied
  notes when the trash or rules lost versions.
- The Manager lists versions and restores one as a copy (`/api/history/list`,
  `/versions`, `/restore`, `/remove`, `/back`); a restore never overwrites the
  live file. `internal/historypath` also records a `user.juicemount.former-name`
  xattr on hidden `.nfs.*` replacements so programs that keep a replaced file
  open (Preview, etc.) still map the hidden name back to its file.
- Only the server's `bg` login writes the history folder; Macs and agents see
  `/.juicemount` as hidden/read-only through the proxy rules.

---

## 15. Write Spool (Detailed)

The spool moves the durability checkpoint one step earlier: from JuiceFS's
uploader completing a write to JuiceMount's local spool file being flushed to
local SSD. The app enables it by default; the standalone `jm5` CLI keeps
`JM_SPOOL_ENABLE=1` opt-in so scripts/tests can choose either path.

### 15.1 Why

JuiceFS gates sustained writes on its RAM-tracked uploader budget (`--buffer-size`).
When the upload queue for a slow link fills, `WriteAt` blocks and Finder copies
drain at upload speed. The spool absorbs the burst on local SSD, acknowledges
durably, and lets the drainer publish to JuiceFS at JuiceFS's pace without
raising `--buffer-size` (which steals RAM from editors).

Durability boundary:

- **Spool off**: durable when JuiceFS accepts the write (subject to JuiceFS
  flow control).
- **Spool on**: durable when the local spool file's `fsync()` completes; the
  drainer later publishes to JuiceFS and verifies integrity.

### 15.2 Components

- **`SpoolStore`** (`nfs/spool.go`) — root layout, capacity accounting, in-memory
  index, SQLite-backed durable index, quota/reservation, and boot recovery.
- **`SpoolEntry`** — one in-flight/ready file: local fd, written end, streaming
  SHA-256, refcount, synthetic inode, replacement witness/flags, retry state.
- **`SpoolIndex`** (`nfs/spool_index.go`) — `map[path]*SpoolEntry` under RWMutex
  for O(1) read-path lookup.
- **`metadata.SpoolStore` + spool tables** — durable rows in the same SQLite DB
  as the metadata mirror: `spool_entries`, replacement publication/disposition
  tables, completion holds, bound effects, set-aside/replaced files, takeouts,
  stage dirs, fronts, custody, pending dirs/symlinks, folder conflicts, etc.
- **`Drainer`** (`nfs/drainer.go`) — dispatcher + bounded worker pool (normal
  lane plus a small-file lane), wake signal + poll fallback. Per row: claim
  (`draining`), copy/publish through FUSE or the direct engine, verify, mark
  done, release capacity, remove the local file, append manifest.
- **`manifestWriter`** — append-only JSONL audit trail at `<root>/manifest.log`
  for drain/quarantine events.
- **Replacement recovery** — optional lease-backed custody path for accepted
  atomic replacements; when enabled, a pending replacement is settled against
  server state and leases so an interrupted publish cannot lose either side.
- **Recovery/takeout/set-aside machinery** — creates a safe path for files that
  cannot be uploaded, keeps them in a user-accessible folder with names/sizes,
  and never deletes the only copy automatically.

### 15.3 Write flow

```
Finder/Premiere WRITE or CREATE
  -> handler.OpenFile
  -> spool.OpenWrite (or reuse existing entry)
     - capacity check/auto headroom -> NFS3ERR_NOSPC if truly full
     - SQL row state=writing; local file under <root>/files/
  -> per-RPC WriteAt:
     - reserve capacity incrementally
     - pwrite to local file
     - fold bytes into streaming SHA-256 (invalidated on out-of-order write)
  -> save finalization:
     - quiet small file: short idle sweep
     - rename/move override: finalize quickly on the rename hint
     - close/finalize -> fsync, finalize SHA/size, state=ready, signal drainer
  -> NFS reply OK (durable on local SSD)
```

The local basename is a hash prefix of the NFS path plus a timestamp/counter, so
characters such as slashes/spaces/unicode never become paths; out-of-order
writes invalidate the streaming hash and cause the drainer to re-hash from disk.

### 15.4 Read flow and metadata shadow

While an entry is active or ready in the spool, reads of that path are served
from the local spool file before the normal cache/memBuf/FUSE path. Stat/Lstat
shadow the spool entry's live `writtenEnd`, size, and local date so a file being
written reports its real growing size instead of 0 or epoch. Reads of a
just-written file therefore work immediately after close, before the drainer
publishes it. Once drained, normal read caching and metadata invalidation take
over.

### 15.5 Drainer dispositions and integrity

Each claimed row ends in one disposition:

- **Published**: bytes copied/verified in JuiceFS, SQL marked `done`, local file
  removed, capacity released, manifest appended. `MarkDrainComplete` orders SQL
  success before deleting the local file so a transient SQL error cannot cause
  data loss.
- **Transient failure**: retry with bounded attempts and backoff
  (`MarkDrainRetry`), reserving worker slots rather than sleeping in them;
  attempts exhausted -> `failed` and surfaced in the menu.
- **SHA mismatch / corruption**: quarantine the file under `<root>/quarantine/`
  (preserved for forensics, never deleted), mark failed, append manifest.
- **Set-aside/unreadable**: preserve the local bytes in a named user-facing
  "files kept" location and list them in the app; never silently discard.
- **Replacement/custody**: replacement publishes follow the accepted-replacement
  state machine, server checks, and lease/epoch guards; failures leave old/new
  evidence recoverable.

Integrity is checked at the hops: streaming SHA-256 on write, re-hash while
reading the spool file for drain, and an optional at-rest re-hash after the copy
through the engine/FUSE (`JM_DRAIN_ATREST_VERIFY=1`; **off by default for all
writes, including sequential writes**). Adaptive flush checkpoints
(`JM_DRAIN_SYNC_BYTES`, small-file lane) keep large uploads responsive without
flooding JuiceFS.

### 15.6 Crash recovery (`RecoverOnBoot`)

At startup, before the listener opens, the boot scrubber reconciles local spool
files against SQL rows:

| Situation | Action |
|---|---|
| File on disk, no row | delete or quarantine orphan according to recovery rules |
| Row `writing` (crash mid-write) | fail/mark set-aside; partial bytes are not resumed blindly |
| Row `ready`, file present | re-account capacity; drainer picks it up |
| Row `ready`/`draining`, file missing | mark failed (no bytes to retry) |
| Row `draining`, file present | reset to ready so drainer re-attempts |
| Row `done`/`failed`, stale file | remove stale file/record as appropriate |
| Pending dirs/symlinks, replacements, holds | reconcile with custody/completion state; never publish into an unsafe name |

Capacity is rebuilt from surviving rows so recovery is idempotent. Unfinished
rows force recovery mode on even if the spool preference was disabled.

### 15.7 Configuration and controls

App config comes from the Swift `ServerConfig` JSON; CLI env vars are read by
`cmd/jm5` and `internal/serve`. Key knobs on current `main`:

| Knob | Default | Effect |
|---|---|---|
| `spool_enable` / `JM_SPOOL_ENABLE` | app: true; CLI: false | Enable the local write spool |
| `JM_SPOOL_DIR` | `~/Library/Application Support/JuiceMount/spool` | Spool root (files/quarantine/manifest) |
| `JM_SPOOL_SIZE_GB` / `spool_size_gb` | 0/unset = Auto | Explicit value is a capacity ceiling; Auto tracks live free-space/reclaimable headroom with conservative floors (and fails open only to a bounded amount if disk cannot be read) |
| `JM_SPOOL_MKDIR` | on (`!=0`) | Answer MKDIR locally and let drainer create the folder on the volume; `0` uses synchronous FUSE mkdir |
| `JM_DRAIN_SYNC_BYTES` | adaptive/metered default | Bytes between durable flushes of a drained file |
| `JM_DRAIN_SMALL_WORKERS`, `JM_DRAIN_SMALL_BYTES` | 4 workers, 1 MiB | Small-file lane |
| `JM_WAN_MODE` / `JM_MAX_UPLOADS` | off / unset | Raise JuiceFS max-uploads for WAN drain |
| `JM_DRAIN_ATREST_VERIFY` | off (`1` enables) | Extra at-rest re-hash after the copy through the engine/FUSE; off by default for all writes, including sequential ones |
| `replacement_recovery` / `--replacement-recovery` | off | Opt-in lease-backed accepted replacement recovery (requires spool and enforcing proxy) |

HTTP control-plane surfaces: `GET /spool` reports enabled state, counts, bytes,
capacity, queue entries; `/spool-recover` exposes `retry-failed`, `save-kept`,
`clear-stalled`, `clear-failed` (with preview/confirmation); failed-save/kept-
save endpoints drive the menu-bar recovery UI. `/metrics` exposes queue/spool
counters and health.

Rollback: turning the spool off reverts writes to the direct/FUSE path while
leaving existing spool files on disk; they are drained on the next enabled
start. Never delete the spool directory or metadata DB while rows are pending.

---

## 16. Manager, Continuity, Farm, MCP, and Contract

### Manager (`internal/manager`)

The Manager is the server-side control plane and web UI (embedded on a client's
metrics server when configured, or a standalone container). Major areas:

- **Enrollment / principals / people** — one-time Mac enrollment, approve/revoke
  principals, per-Mac object key delivery/revocation, people/grants, access
  checks and audit.
- **Backups / restore / metadata** — destination configuration (S3/B2, SFTP,
  WebDAV, folders, second JuiceFS volume), metadata dump backups, restore
  safety checks, block-overwrite detection/restore CLI (`blocks check|restore`),
  restore drills and `server/RESTORE.md`.
- **Trash / version history** — §14; the Manager never mounts the volume for
  standard trash operations and uses the metadata client/helper.
- **Maintenance** — scheduled gc/compact-meta/fsck with conflict-safe ordering,
  status/warnings, and health cards.
- **Smart folders** (`internal/smartfolders`) — opt-in `Recents`,
  `Collections`, and `Queries` symlink views with ownership records and atomic
  replacement; they follow project leases and never modify user content they do
  not own.
- **Continuity** (`internal/continuity`) — catalog of assets/revisions,
  collections, saved queries, and assertion LWW merges; exposed to Manager UI,
  MCP, and contracts. Sidecars preserve unknown keys and fail closed on unsafe
  paths.
- **Farm control** — enroll workers, view queue/workers, enqueue/control
  derivative jobs, storage headroom/queue admission; `server/juicefarm` and
  `internal/farmqueue` implement the worker/queue side.
- **Audit and safety cards** — backup health, block overwrite checks, history
  warnings, object-key refusals, route/network state.

### Derivative farm (`internal/derivatives`, `internal/farm`, `internal/farmqueue`)

Workers process CPU/GPU derivative jobs (thumbnails, proxies, waveforms,
transcripts, etc.) into `/.juicemount/derivatives/<inode>/...` plus sidecar
metadata. Jobs use Redis control/claim scripts with leases, heartbeats, fencing
and admission; sidecar ingestion is atomic and preserves unknown/assertion
fields. The farm is optional; the Mac app can also read derivative rows through
the local control plane.

### MCP and agent access

`cmd/juicemount-mcp` runs a Model Context Protocol server over stdio for a
running volume (`serve --mount ...`). It uses agent tokens minted by the
Manager/person flow (`internal/agentmcp`, `internal/credstore`), scoped to the
person's grants, and exposes read/search/collection/derivative tools rather than
raw filesystem access. Agent tokens are delivered and stored like other
credentials and can be revoked.

### Consumer contract

`contract/` holds the versioned HTTP/control-plane and continuity schemas plus
fixtures (`contract/spec/...`, `contract/fixtures/...`). Contract tests verify
additive wire compatibility (new fields ignored/retained, error shapes stable).
The `internal/cplane` package reports capability/version metadata for `/whoami`
and consumers.

---

## 17. CI and Quality Gates

`.github/workflows/ci.yml` is the main quality workflow (other `*-lab.yml`
workflows run specialized labs; `docker-publish.yml` publishes images). Current
design on `main`:

### Jobs

| Job | Trigger/purpose |
|---|---|
| `hygiene` | Fast blocking Linux checks; also computes path-filter outputs for downstream jobs |
| `linux` | Unit/integration-safe Go packages, vendored JuiceFS tests, shell/compose/security regression checks |
| `linux-tagged` | Build-tagged acceptance/latency tests that start their own Redis/proxy/Manager/juicefs; enforces that tagged tests are wired |
| `linux-race` | `-race` matrix: 8 LPT-balanced shards of `./nfs` plus one `others` shard (`cache`, `metadata`, `enginehost`, `respproxy`, `unmountd`, `farmqueue`) |
| `linux-nfs` | `./nfs` without `-race`, split into 3 LPT shards |
| `mac-nfs` | `./nfs` on a macOS runner, split into 3 LPT shards |
| `mac-app` | macOS platform tests, Swift probes, vendored Darwin FUSE tests, app build/verification, security scans |
| `setup-e2e` | Real Docker install/upgrade/stack e2e for `juicemount-setup.sh` |
| `ci-gate` | Stable required check that fails on cancellation or any required job failure/skip mismatch |

### Path filtering and concurrency

- `scripts/ci-path-filter.py` classifies changed paths on pull requests.
  Doc/README/markdown-only PRs skip heavy jobs and still satisfy `hygiene` and
  `ci-gate`. App-UI-only, manager-static-only, and server-only changes skip
  Mac/NFS/race jobs that cannot be affected. Unknown paths, workflow/filter
  edits, `go.mod`/`go.sum`, and `third_party/` fail open to all jobs.
  Import-graph safety keeps `internal/respproxy` triggering Mac jobs because
  `nfs`/`bridge` import it.
- `concurrency` cancels an older pull-request run when a newer push arrives;
  pushes to `main` keep their own runs. `types` excludes `edited` so PR title/
  body edits never retrigger heavy CI.
- A nightly schedule runs the full matrix on `main`; pushes to `main` and
  manual dispatch run all gates.

### LPT test sharding

`scripts/shard_tests.py` implements deterministic Longest-Processing-Time-First
bin packing. `scripts/go-test-shard.sh` discovers tests with
`go test -list`, partitions them, runs exactly one shard with `-run`, and prints
slowest tests. `./nfs` uses `scripts/nfs-test-weights.json` (refreshed from
measured timings) so 3 or 8 shards balance; unknown tests get a uniform default.
`-json` output is parsed to report ran/slowest tests and failures. A new test
needs no shard list update.

### Tier-0 Go static proof

`scripts/tier0-proof.sh` / `cmd/jm-tier0proof` / `internal/tier0proof` run a
fast, blocking stdlib-only Go parser/proof pass in `hygiene` (when Go paths
changed). It checks baseline-ratcheted static rules (for example structural
invariants and proof rules tracked in `scripts/tier0-proof-baseline.json`).
New findings fail the job; justified exceptions use an inline
`//tier0:allow <rule>: <reason>`; baseline growth requires a PR/commit
`Tier0-Baseline-Override:` reason and cannot grow unnoticed. `--prune-baseline`
shrinks debt after fixes.

### Test budget and other hygiene gates

- `scripts/ci-test-budget.py` enforces a per-PR net test-line growth budget
  (+400 lines across test files outside `third_party/`). A PR can opt in with
  a single-line `Test-Budget-Override: <reason>` in the PR body or a commit
  message.
- `scripts/check-repo-hygiene.py` blocks private paths, internal hostnames/IP
  leaks, stray files, commit-message AI attribution, conflict markers, bad
  workflow pins, gofmt drift on PR diffs, and other public-repo hygiene rules.
  Tests for the checker live in `scripts/test_*.py`.
- `scripts/check-fork-tests-wired.py` ensures JuiceFS fork tests are run by CI;
  `scripts/tagged-tests.py check` ensures no test sits behind a tag no job sets;
  `scripts/verify-juicefs-sdk.py` verifies probe/SDK hashes; shell syntax and
  JS syntax checks run in `hygiene`; Go vet with JuiceFS build tags runs on
  affected PRs.
- `.githooks/pre-commit` runs `gitleaks protect --staged`; `.githooks/commit-msg`
  rejects forbidden attribution trailers. CI's `hygiene` job also runs
  repository hygiene and release/secret guards.
- `scripts/build-app.sh` + `scripts/verify-build.sh` verify the built app's
  version/commit, linked identity, plists, signatures/notarization (release
  mode), and optional running-process identity. `release/builds.tsv` is the
  ledger of issued build numbers and channels; `scripts/test_build_number_ledger.py`
  guards it.

---

## 18. Testing and Benchmarks

### Where tests live

- **Go unit/integration tests** beside packages (`*_test.go`) cover metadata,
  cache, health, NFS handler/spool/drainer/replacement, enginehost/engine
  direct, respproxy, voltrash, manager, derivatives/farm/farmqueue, continuity,
  MCP, and server services. Tests use real SQLite/Redis/JuiceFS fixtures where
  behavior depends on them; small fakes are kept at leaves.
- **Tagged acceptance/latency tests** use `//go:build <tag>` and are run by
  `linux-tagged` or Mac jobs via `scripts/tagged-tests.py`. Tags cover startup/
  service roles, ownerserving, serviceclient, proxies with real JuiceFS mounts,
  Redis options/latency acceptance, etc.
- **Vendored JuiceFS tests** run from `third_party/juicefs` in CI: object/sync/
  chunk packages, fork-owned packages (`replaceguard`, `slicegraph`, `jmengine`,
  `jmsignal`, `jmlink`), Go tests for the engine socket/door, Redis metadata
  tests, and Darwin FUSE tests on macOS.
- **Mac/Swift tests** — `app/JuiceMount/Tests/*Probe.swift` compiled and run by
  `mac-app`; `test/mac-isolated/run.sh` provides a passwordless isolated Mac
  harness (scratch root/ports, no changes to `/Applications`, `/Volumes`,
  Keychain, or launchd); `scripts/run-swift-probes.sh` runs the probe set.
- **Labs and acceptance harnesses** live under `test/`: `engine-direct-lab`,
  `link-lab`, `remote-lab`, `trash-lab`, `history-lab`, `backup-lab`,
  `restore-lab`, `client-keys-lab`, `enrollment-e2e`, `two-macs`, `perf`,
  `qa-battery`, `fault-lab`, `feed-lab`, `volume-wait`, etc. They exercise real
  Docker/Redis/JuiceFS or remote Mac setups and are not all run on every PR.
- **Contract tests** under `contract/` and `internal/manager`/`nfs` verify
  schemas and fixtures.

### Common commands

```bash
# Fast local Go checks
go vet ./...
go test ./metadata/ ./cache/ ./nfs/ ./health/ ./internal/respproxy
go test -race ./nfs ./metadata ./internal/enginehost ./internal/respproxy

# Sharded NFS test run (same helper CI uses)
scripts/go-test-shard.sh ./nfs 1/3 -timeout=25m

# Tagged tests
python3 scripts/tagged-tests.py check
python3 scripts/tagged-tests.py run --tags <tag> ./...

# Hygiene and CI gates locally
python3 scripts/check-repo-hygiene.py
bash scripts/tier0-proof.sh
python3 scripts/ci-path-filter.py --help
python3 scripts/ci-test-budget.py --help

# Isolated Mac harness (macOS only)
test/mac-isolated/run.sh --build
```

Performance harnesses (`test/perf/`, `docs/PERFORMANCE_METHODOLOGY.md`) store
measured baselines and methodology. Benchmarks in the repository are historical
measurements on the author's hardware; they are not a promise that every volume,
NFS client, or network shape gets the same number.

---

## 19. Build and Run

### Prerequisites

- **Go 1.26.12** (`go.mod` line).
- **macOS 26+** with Xcode command-line tools (Swift 5.9+) to build the app;
  many Go server packages build/test on Linux.
- **macFUSE** for the default `fuse` engine (the bundled JuiceFS engine mounts
  through it). The optional direct engine does not require macFUSE but is off by
  default.
- **Redis** and an **S3-compatible object store** (the server stack provides
  both), plus the Manager/proxy for a full server install.
- For source builds, the pinned, patched JuiceFS archive/binary is fetched or
  built by the repository scripts (`scripts/fetch-upstream-juicefs-archive.sh`,
  `scripts/build-bundled-juicefs.sh`); its hashes are recorded in
  `third_party/juicefs/SOURCE.json`.

### Build the Mac app and CLI

```bash
# Full macOS app bundle (Go c-archive + Swift + codesign)
./scripts/build-app.sh

# Standalone Go CLI
./scripts/build-cli.sh

# Run the Go client stack directly (headless, for tests/labs)
go run ./cmd/jm5 --redis redis://127.0.0.1:6379/1 \
  --mount /Volumes/zpool --listen 127.0.0.1:11049 \
  --db ~/.juicemount/metadata.db
```

Key `jm5` flags include `--redis`, `--fuse-path`, `--mount`, `--listen`,
`--db`, `--no-mount`, `--no-fuse`, `--cache-size`, `--bucket-override`,
`--metrics-addr`, `--log-file`, `--log-level`, `--manager-*`, and
`--replacement-recovery`. Run `jm5 --help` for the authoritative flag list.

### Install and verify

- Server: one-command `server/scripts/juicemount-setup.sh` (dry run first:
  `--dry-run`; upgrades: `--upgrade`). See `server/INSTALL-TrueNAS.md` and
  `server/README.md`.
- Mac: build with `scripts/build-app.sh`, install with `scripts/install.sh`
  (Developer ID-signed bundle; refuses running processes and verifies the
  staged copy), or use a signed release from GitHub Releases.
- Verification scripts: `scripts/verify-build.sh` (app identity/plists/
  signatures/release artifacts/running process), `scripts/verify-juicefs-sdk.py`
  (bundled engine/patches), `scripts/verify-macos26-artifact.py`,
  `scripts/verify-service-stamp.py`, and the test suites in `scripts/test_*`.

---

## 20. Known Limits and Design Boundaries

Read [`docs/release-0.5.md`](docs/release-0.5.md) for the release-specific
status. The architectural limits that remain true on current `main`:

- **Default requires macFUSE.** The optional direct engine is merged behind a
  switch but is not the default and not yet a general-release promise.
- **NFSv3 coordination is local-only.** `locallocks` does not coordinate locks
  between Macs. Concurrent edits are protected by conflict copies, replace/
  rename guards, server leases, and history where enabled; they are not a POSIX
  distributed lock manager.
- **Offline is pinned/cached read + spooled write, not full sync.** Un-pinned
  reads fail fast while offline; missing ranges need the server. Keep spool
  state until the queue is drained or preserved for recovery.
- **Full acceptance remains open** for broad Finder/workflow coverage, slow-link
  and remote Link behavior, two-physical-Mac concurrent editing, power-loss
  recovery, and fresh-server installation on every NAS. The release notes list
  the current limits rather than claiming they are solved.
- **Version history is opt-in and project-file focused.** It is present on
  `main` but not in 0.5.2; default rules exclude media and caches and bound
  retention/space. It is not a backup and does not cover files that a program
  overwrites in place without a replace/trash event.
- **The mirror is a cache.** If local metadata/cache state is lost or reset, it
  is rebuilt from Redis/JuiceFS; do not treat SQLite or the spool as the remote
  backup. Back up both the object store and Redis metadata; keep backups of any
  pending spool files before uninstalling.
- **Security boundary is the private network.** Keep Redis, the object store,
  and the Manager on the LAN or a trusted private route (or Link's encrypted
  route). The proxy authenticates principals and enforces grants/leases, but it
  is not a substitute for not exposing services to the public Internet.
- **Intel Macs are unverified.** Development/testing is on Apple Silicon.
- **No telemetry, no silent phone-home.** The only network destinations are the
  configured backend/Link and an explicit Check for Updates action.
