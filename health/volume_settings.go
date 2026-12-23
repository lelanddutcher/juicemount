package health

import (
	"fmt"
	"os"
	"runtime"
	"strconv"
	"strings"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/enginehost"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/internal/netprofile"
)

// The settings of the one JuiceFS process that serves the volume on this Mac:
// `juicefs mount` (the default), or the engine helper `juicefs jm-engine
// --jm-direct`, which has no macFUSE mount. Both get them from this file.
// juiceFSMountArgs builds the mount's arguments; DirectHelperLaunch gives the
// helper every one of them that is not in mountOnlySettings.

// volumeCachePolicy is what one start decided about the block cache. The size
// and the free-space ratio themselves go into the FUSEConfig.
type volumeCachePolicy struct {
	path       string // configured cache root
	device     uint64 // device of that location's existing ancestor
	floorBytes int64  // exact selected --free-space-ratio reserve
	measured   bool   // false when the volume or the selected reserve was unmeasurable
}

// publish makes the policy of an admitted process the one the pins, the
// capacity warning and the write spool use. cacheSize is its --cache-size in
// MiB. It reports whether the policy is known.
func (pol volumeCachePolicy) publish(cacheSize string) bool {
	var budget int64 // Unknown must not inherit a previous process's budget.
	if mb, err := strconv.ParseInt(cacheSize, 10, 64); err == nil && mb > 0 && mb <= (1<<63-1)>>20 {
		budget = mb << 20
	}
	known := pol.measured && budget > 0
	pin.SetCachePolicy(budget, pol.floorBytes, pol.path, pol.device, known)
	return known
}

// Variables for tests.
var diskTotalBytes, diskFreeBytes = volumeTotalBytes, volumeFreeBytes

// resolveVolumeCachePolicy sets cfg.CacheSize and cfg.FreeSpaceRatio for one
// start and withdraws the policy of the process before it.
//
// forHelper is false for a mount. It matters on a cache disk of about 10 GiB
// or less, where the ratio that keeps 10 GiB free is 1 or more: a mount runs
// there without a cache, but the helper takes no such ratio and gets
// smallDiskCache.
func resolveVolumeCachePolicy(cfg *FUSEConfig, forHelper bool) (pol volumeCachePolicy) {
	// Cache-size policy (2026-06-08). Replaces the prior "max(configured, 85%
	// of disk)" auto-expansion, which IGNORED the user's configured size — it
	// treated the app setting as a FLOOR and grew the cache to fill the disk
	// (observed: 90 GB configured → 787 GB), with --free-space-ratio as the
	// only real limit. New policy:
	//   1. RESPECT the user's configured cache-size.
	//   2. Grow it ONLY as far as needed to keep the pinned set fully cached
	//      (cfg.PinnedBytes) — so a 158 GB pinned project doesn't LRU-evict
	//      the blocks the user paid to download (the original concern), without
	//      blowing the cache past what's actually pinned.
	//   3. NEVER squeeze the cache/boot disk below a hard 10 GiB free floor — a
	//      near-full boot disk causes system-wide instability. The nominal
	//      cache-size is clamped to (total − 10 GiB), and --free-space-ratio is
	//      raised so JuiceFS dynamically keeps ≥10 GiB free at write time (the
	//      REAL guarantee: it also covers OTHER files filling the disk after
	//      mount, which a static cap cannot).
	const cacheFreeFloorBytes = cacheFreeFloorBytesConst
	cacheProbePath := ""
	pol.path, cacheProbePath, pol.device = cacheVolumeLocation(cfg.CacheDir)
	pin.SetCachePolicy(0, 0, pol.path, pol.device, false)
	if total, err := diskTotalBytes(cacheProbePath); err == nil && total > 0 && pol.device != 0 {
		free, freeErr := diskFreeBytes(cacheProbePath)
		if freeErr != nil {
			free = 0
		}
		var configuredMiB int64
		fmt.Sscanf(cfg.CacheSize, "%d", &configuredMiB)

		effectiveMiB, seededBytes := resolveCacheSizeMiB(configuredMiB, cfg.PinnedBytes, total)
		if effectiveMiB > 0 && effectiveMiB != configuredMiB {
			cfg.CacheSize = fmt.Sprintf("%d", effectiveMiB)
			jmlog.Info("cache-size resolved",
				"configured_gb", seededBytes>>30,
				"pinned_gb", cfg.PinnedBytes>>30,
				"effective_gb", (effectiveMiB<<20)>>30,
				"disk_total_gb", total>>30,
				"reason", "max(configured, pinned) clamped to keep >=10GiB free")
		}

		// R-1 startup diagnostic: if the pinned set is larger than the disk can
		// physically keep resident (free space + the floor it must preserve),
		// it will never fully cache no matter how high cache-size goes —
		// JuiceFS evicts to honor --free-space-ratio. The live verdict (pin.
		// CapacityLoop) surfaces this to the user; logging it here makes the
		// condition obvious at mount time. Compares against FREE disk, not
		// total — the prior policy's blind spot.
		if free > 0 {
			if sustainable := free - cacheFreeFloorBytes; sustainable > 0 && cfg.PinnedBytes > sustainable {
				jmlog.Warn("pinned set exceeds free disk — cannot stay fully cached offline",
					"pinned_gb", cfg.PinnedBytes>>30,
					"free_gb", free>>30,
					"sustainable_gb", sustainable>>30,
					"shortfall_gb", (cfg.PinnedBytes-sustainable)>>30,
					"action", "free disk space or unpin a folder")
			}
		}

		// Raise --free-space-ratio so JuiceFS's EVICTION floor sits ABOVE the
		// write spool's ADMISSION floor (B-2 — see resolveFreeSpaceRatio). The
		// old value was cacheFreeFloorBytes/total, i.e. JuiceFS only started
		// evicting below 10 GiB free while the spool already stopped admitting
		// at 20 GiB — so the spool blocked itself first and the cache never gave
		// the space back. resolveFreeSpaceRatio still guarantees the >= 10 GiB
		// free floor this line originally existed for. max() so we never weaken
		// an already-stricter configured ratio.
		derivedRatio := resolveFreeSpaceRatio(total, free)
		if ratioArg, replace := resolveFreeSpaceRatioArg(cfg.FreeSpaceRatio, total, free); replace {
			cfg.FreeSpaceRatio = ratioArg
		}
		if size, ratio, small := smallDiskCache(cfg.CacheSize, total); forHelper && small {
			jmlog.Warn("the cache disk is too small to keep 10 GiB free; the helper gets a small cache",
				"disk_total_mb", total>>20, "cache_size_mb", size, "free_space_ratio", ratio)
			cfg.CacheSize, cfg.FreeSpaceRatio = size, ratio
		}
		// PUBLISH the floor we are actually mounting with, including a stricter
		// configured value. The UI and pin-capacity guard must agree with the
		// exact JuiceFS argument rather than a historical constant or the raw
		// derived value before wire rounding.
		var effectiveRatio float64
		ratioCount, ratioErr := fmt.Sscanf(cfg.FreeSpaceRatio, "%f", &effectiveRatio)
		ratioKnown := ratioCount == 1 && ratioErr == nil && effectiveRatio > 0 && effectiveRatio < 1
		if effectiveRatio <= 0 {
			effectiveRatio = derivedRatio
		}
		effectiveFloor := int64(effectiveRatio * float64(total))
		if effectiveFloor > 0 {
			budgetMiB, budgetErr := strconv.ParseInt(cfg.CacheSize, 10, 64)
			pol.measured = freeErr == nil && ratioKnown && budgetErr == nil && budgetMiB > 0 && budgetMiB <= (1<<63-1)>>20
			if pol.measured {
				pol.floorBytes = effectiveFloor
			}
			preferredFloor := spoolFreeFloorBytesConst + cacheYieldHeadroomBytes
			jmlog.Info("free-space-ratio resolved to keep the JuiceFS eviction floor above the spool floor",
				"ratio", cfg.FreeSpaceRatio,
				"keeps_free_gb", effectiveFloor>>30,
				"current_free_gb", free>>30,
				"cache_window_mb", max(int64(0), free-effectiveFloor)>>20,
				"spool_floor_gb", spoolFreeFloorBytesConst>>30,
				"adaptive", free > 0 && effectiveFloor < preferredFloor,
				"disk_total_gb", total>>30)
		}
	}
	return pol
}

// juiceFSMountArgs is the argument list of `juicefs mount` for cfg on a link
// with the policy jfp, linkArgs and readClass (ReadPolicyClass).
//
// A new setting belongs here. The helper then gets it too, unless
// mountOnlySettings names it with a reason.
func juiceFSMountArgs(cfg FUSEConfig, jfp netprofile.JuiceFSPolicy, linkArgs []string, readClass netprofile.LinkClass, goos string) (args []string, metaPassword string) {
	// Build juicefs mount command
	// The FUSE mount is an internal implementation detail — users interact
	// only with the NFS volume at /Volumes/zpool. We hide the FUSE mount:
	//   - Mount point is ~/.juicemount/fuse-internal (hidden dotdir, not /Volumes)
	//   - nobrowse: tells macOS not to show the volume in Finder sidebar
	args = []string{}
	// QA-34 Slice 2 (2026-05-25): --verbose adds debug-level logging
	// to ~/.juicefs/juicefs.log. Useful for investigating write-path
	// wedges. Gated behind the JM_FUSE_VERBOSE env var so production
	// users don't pay the cost (per-FUSE-op log overhead + tens of MB
	// of log data per write burst). Set JM_FUSE_VERBOSE=1 for debug
	// sessions.
	if os.Getenv("JM_FUSE_VERBOSE") != "" {
		args = append(args, "--verbose")
	}
	// Link-aware prefetch (#16 phase 2): juicefs's own sequential readahead is
	// the dominant prefetcher; pick --buffer-size/--prefetch from the measured
	// link so a metered/cellular mount doesn't pull whole files for a 4 KB touch,
	// while a 10GbE mount keeps blocks in flight. Medium == historical defaults.
	// --buffer-size caps JuiceFS's in-memory DIRTY-data ceiling, which is
	// exactly what a shutdown/remount FlushAll must push to MinIO before the
	// mount worker exits (2026-07-10: a 1 GB slow-class buffer = a 4m17s flush
	// over a cellular tunnel = a ~3-min mount outage on any restart). The class
	// policy already shrinks it on slow/metered links; JM_JFS_BUFFER_MB is the
	// absolute field-override (32-8192; set it to the old per-class value to
	// revert). Writes land on the spool first, so a smaller buffer never risks
	// durability — it only backpressures the drainer to MinIO throughput.
	bufMB := jfp.BufferSizeMB
	if v := os.Getenv("JM_JFS_BUFFER_MB"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= 32 && n <= 8192 {
			bufMB = n
		}
	}
	mountArgs, metaPassword := desktopJuiceFSMountArgs(
		cfg.RedisURL, cfg.MountPoint, bufMB, jfp.Prefetch,
	)
	args = append(args, mountArgs...)
	// The benchmark that selected jfp also determines whether fixed-size object
	// blocks need cellular-safe deadlines. Append these before starting JuiceFS
	// so the very first spool drain cannot inherit a guaranteed 60-second PUT
	// timeout/retry loop.
	// ReadPolicyClass, like jfp: a far, thin link (slow class by the slow-RTT
	// floor) keeps the metered object deadlines a thin uplink needs.
	args = append(args, linkArgs...)
	// A JuiceFS session expires at five heartbeat intervals. The upstream
	// 12s default therefore lets another always-on client reap this Mac
	// after only 60s. A cold or cellular S3 PUT can legitimately consume
	// that entire window; the live RC test reproduced the GPU worker
	// deleting the Mac session during the first 10 MiB write. Five minutes
	// protects slow-but-progressing writes without enabling writeback or
	// weakening durability. Metadata liveness is still monitored by
	// JuiceMount's independent, seconds-scale reachability checks.
	// Twenty simultaneous uploads can monopolize a cellular uplink and inflate
	// latency for Redis/Finder control traffic. Four 4 MiB flows still provide
	// ample bandwidth-delay-product on LAN and WAN while bounding queueing
	// pressure across a Wi-Fi -> cellular handoff.
	args = append(args, desktopJuiceFSSessionArgs()...)
	args = append(args, desktopJuiceFSSmallUploadArgs(readClass)...)
	args = append(args, juiceFSMountPlatformOptions(goos)...)
	// Keep JuiceFS's mount-time-only prefetcher at its conservative floor on
	// every startup class.  The live, measured controller in nfs/readahead.go
	// supplies parallel depth on fast links and can actually react to a later
	// Wi-Fi <-> cellular handoff.  See desktopJuiceFSReadAheadArgs.
	args = append(args, desktopJuiceFSReadAheadArgs()...)
	// Bind the Prometheus metrics endpoint EXPLICITLY so the bridge can scrape
	// `juicefs_blockcache_bytes` (the true on-disk block-cache size) for the
	// cache_used_bytes field. We do NOT rely on JuiceFS's :9567 default — that
	// collides with the `juicefs sync`/manager metrics addr (the documented
	// loopback-port collision); DefaultFUSEMetricsAddr is :9568. See FUSEConfig.
	metricsAddr := cfg.FUSEMetricsAddr
	if metricsAddr == "" {
		metricsAddr = DefaultFUSEMetricsAddr
	}
	args = append(args, "--metrics", metricsAddr)
	// DATA-LOSS FIX (2026-06-13): --writeback is DISABLED by default.
	//
	// With --writeback, a close/fsync on a FUSE file returns once the bytes are
	// in JuiceFS's LOCAL writeback cache; the MinIO upload happens async and may
	// lag by seconds. The drainer fsyncs the FUSE dest and then deletes the
	// spool safety-copy + frees capacity (nfs/spool.go MarkDrainComplete),
	// trusting that fsync = durable. It is NOT: at that instant the only durable
	// copy is a dirty writeback-cache block. A crash / power-loss / cache
	// eviction / juicefs SIGKILL in that window destroys an already-"drained"
	// photo with no recovery source — the spool copy is gone. A kill-9 crash
	// test CONFIRMED this: 5 of 50 drained Canon CR3s came back corrupt in MinIO.
	//
	// The write SPOOL already provides the local write buffer + burst absorption
	// that --writeback was added for (writes land on the spool SSD at local
	// speed; the drainer uploads in the background). WITHOUT --writeback the
	// drainer's close waits for the real MinIO PUT, so the data is confirmed
	// durable before the spool copy is deleted. Drain is then honestly
	// upload-bound, which is correct — you cannot acknowledge a photo as stored
	// faster than you can durably store it; the spool + capacity backpressure
	// pace ingest to that rate. Re-enable only if you accept the crash window:
	if os.Getenv("JM_FUSE_WRITEBACK") == "1" {
		args = append(args, "--writeback")
	}

	// Slice H — WAN mode. JuiceFS default --max-uploads is 20; on a
	// high-RTT path (Tailscale, cellular, distant MinIO) 20 concurrent
	// PUTs is the throughput cap and the upload pipe stays
	// underutilized. JM_WAN_MODE=1 bumps it to 64 — bandwidth-delay-
	// product math: at 100 ms RTT, 20×4MB chunks = 80 MB in flight
	// (~6 Gbps if uplink could deliver); 64×4MB = 256 MB in flight,
	// enough headroom for typical home/cellular uplinks where the
	// pipe is the real cap, not concurrency.
	//
	// Off by default. On a LAN, 20 is already over-saturating, more
	// makes no difference and may worsen tail latency.
	if os.Getenv("JM_WAN_MODE") == "1" {
		args = append(args, "--max-uploads", "64")
	}
	// Metadata caching. JuiceFS defaults the attr/entry/dir-entry caches to 1s,
	// so any cold or 1s-expired FUSE metadata access re-validates against Redis
	// — a full RTT, and the dominant navigation cost (≈82% of FUSE op time was
	// `lookup` in profiling). A modest cache (default 5s on LAN, 60s on WAN)
	// cuts that round-trip chatter — which ALSO shrinks the window in which a
	// transient backend/link blip can wedge a FUSE op (the cause of the Finder
	// "not responding" reports). `--negative-entry-cache` caches NEGATIVE
	// lookups so the storm of `._*` AppleDouble probes (~18k ENOENT observed)
	// stops re-hitting Redis on every miss.
	//
	// SAFETY (audited 2026-06-08): JuiceMount serves Stat/ReadDir from its
	// SQLite mirror first — FUSE is fallback-only (ARCHITECTURE:152) — and the
	// kernel NFS client already serves attrs up to actimeo=3600s stale, so a
	// few-seconds FUSE cache changes nothing user-visible. The only consumer of
	// FUSE metadata freshness is the phantom-purge / reconcile-prune Lstat
	// (handler.go phantom-purge, redis.go prune): a longer cache only makes
	// those LAZIER, the strictly-safe direction — those were OVER-aggressive
	// bugs (QA-19/30/32/35), never under-aggressive. JuiceMount's own writes
	// update SQLite directly and don't depend on FUSE-cache freshness. 60s is
	// reserved for WAN to keep the worst-case phantom-linger ≤5s on LAN.
	// Tunable via JM_META_CACHE_SECS.
	// 2026-07-28 — THE NAVIGATION FIX, and why it is unconditional.
	//
	// The 60s branch below used to be gated on JM_WAN_MODE=1. That knob is read
	// in six production paths and SET IN NOTHING BUT TESTS — no Swift setenv, no
	// LSEnvironment entry, no shell wrapper. So every shipping build has run
	// with a 5s TTL on ALL FOUR caches, and the WAN fix written here has never
	// once been active for a user. On a LAN that is invisible (5s revalidation
	// costs ~0.4ms). On cellular each revalidation is a ~250ms round trip, which
	// is exactly the reported symptom: navigating a directory is instant while
	// OFFLINE (never touches the network) and terrible while ONLINE (re-validates
	// against Redis every 5 seconds per entry).
	//
	// It is unconditional rather than link-conditional because these flags are
	// fixed AT MOUNT TIME: juicefs cannot be re-tuned when the link changes, so
	// a class-gated value would just bake in whatever the link looked like at
	// startup and be wrong after the first WiFi<->cellular switch. Picking one
	// value that is correct everywhere beats picking the wrong one adaptively.
	//
	// SAFETY — unchanged from the 2026-06-08 audit above, which already cleared
	// the 60s value: JuiceMount serves Stat/ReadDir from its own mirror first and
	// FUSE is fallback-only, the kernel NFS client already serves attrs up to
	// actimeo=3600s stale, and the only consumer of FUSE metadata freshness is
	// the phantom-purge / reconcile-prune Lstat, which a longer cache makes
	// LAZIER — the strictly-safe direction, and those were over-aggressive bugs
	// (QA-19/30/32/35), never under-aggressive.
	//
	// SPLIT, rather than one scalar for all four (audit P4):
	//   entry / dir-entry 60s — the navigation win; these are what a directory
	//     listing revalidates, and staleness here only delays a NEWLY ADDED file
	//     becoming visible. Leland explicitly accepted that trade for throttled
	//     links ("compromise of delay before new files show up ... is fine").
	//   attr 10s — deliberately NOT 60s. attr-cache backs LiveSize(), the
	//     anti-staleness authority for #85 (OpenLoupe verified-offload reads a
	//     transient short size after a big write, hashes it, and discards a good
	//     file). A 60s attr cache widens that window by 6x; 10s still removes
	//     most revalidation chatter.
	//   negative 5s — unchanged. A stale NEGATIVE is the one users experience as
	//     "I just created this file and it isn't there", which is far more
	//     confusing than a stale positive, and the ._* ENOENT storm this was
	//     added for is already absorbed at 5s.
	//
	// JM_META_CACHE_SECS still overrides ALL FOUR together (documented escape
	// hatch); the per-cache vars below allow finer tuning without it.
	// --fast-statfs: answer statfs from juicefs's LOCAL counters instead of
	// querying the metadata service. Default in juicefs is false, and we have
	// never passed it, so EVERY free-space query has been a Redis round trip.
	//
	// That is not a rare call. Profiling one real cellular session measured
	// StatFS 1,727 times at 230ms average — 397 seconds, 6.6 minutes, spent
	// reporting how much space is free. Finder polls it while a window is open,
	// `df` hits it, and the app's own health surface reads it. On a LAN each
	// call is sub-millisecond and invisible; on cellular it is pure latency
	// tax on an operation nobody is waiting for the exact answer to.
	//
	// SAFETY: the cost is a slightly stale free-space figure. Nothing in
	// JuiceMount makes a correctness decision from statfs — the pin-store
	// capacity guard (R-1) measures the LOCAL cache volume with syscall.Statfs
	// on the Mac's own disk, not the JuiceFS mount, so it is unaffected. A
	// stale byte count in a Finder window is exactly the class of staleness
	// already accepted for throttled links. Kill switch JM_FAST_STATFS=0.
	if os.Getenv("JM_FAST_STATFS") != "0" {
		args = append(args, "--fast-statfs")
	}

	// --open-cache: reuse an open file WITHOUT re-checking for updates.
	//
	// THE PRIZE. Measured on a real cellular link 2026-07-29: the FIRST open of
	// a file costs 1,226-5,660ms while the SECOND costs 24-36ms — a ~66x gap,
	// and the cost is per-FILE, not per-byte (5.7 KB costs the same as 4.4 MB;
	// a directory is 26ms). juicefs defaults this to 0s and we have never
	// passed it, so every open re-validates against Redis. That re-validation
	// IS the gap, and it is redundant for us: we already run a coherence engine
	// (the SQLite/RAM mirror + the Redis keyspace push feed).
	//
	// DEFAULT OFF, DELIBERATELY. Two facts make this opt-in rather than on:
	//
	//  1. juicefs exposes NO external cache invalidation — checked the whole
	//     subcommand surface (format/config/quota/destroy/gc/fsck/restore/dump/
	//     load/status/stats/profile/info/debug/summary/mount/umount/gateway/
	//     webdav/bench/objbench/warmup/rmr/sync). Our push feed can drop OUR
	//     pooled fd (R1) but cannot make juicefs re-check inside its window. The
	//     TTL is therefore a HARD staleness bound with no escape hatch.
	//  2. The exposure is a stale SLICE MAP — wrong bytes from an existing file,
	//     not a stale listing. That is the family this codebase has been burned
	//     by three times (#18 torn reads, #104 zero-tailed black frames, the
	//     membuf stale-partial image). It is NOT covered by the "delay before
	//     new files appear" trade that was accepted for throttled links.
	//
	// So: build the lever, measure the win on the real link, THEN decide the
	// default with data — rather than defaulting it on from reasoning, which is
	// how the metadata-TTL change earned a measurement that showed it did
	// nothing.
	//
	// Sizing when enabled: SHORT. The measured repeat-opens were seconds apart
	// (a browse-and-preview burst), so 5-10s captures nearly all of the 66x
	// while keeping the window too short for a farm/ClipLogger write to land
	// inside it. Do not reach for 30s+ without a multi-writer test.
	//
	// JM_OPEN_CACHE="" (unset) = OFF, today's behavior byte-identically.
	// JM_OPEN_CACHE="5s"       = pass --open-cache 5s.
	if v := cfg.openCacheTTL(); v != "" {
		args = append(args, "--open-cache", v)
	}

	attrTTL, entryTTL, dirEntryTTL, negTTL := metaCacheTTLs()
	args = append(args,
		"--attr-cache", attrTTL,
		"--entry-cache", entryTTL,
		"--dir-entry-cache", dirEntryTTL,
		"--negative-entry-cache", negTTL,
	)
	if v := os.Getenv("JM_MAX_UPLOADS"); v != "" {
		// Direct override wins over WAN mode for operators that want
		// to tune themselves.
		args = append(args, "--max-uploads", v)
	}
	if cfg.CacheDir != "" {
		args = append(args, "--cache-dir", cfg.CacheDir)
	}
	if cfg.CacheSize != "" {
		args = append(args, "--cache-size", cfg.CacheSize)
	}
	if cfg.FreeSpaceRatio != "" {
		args = append(args, "--free-space-ratio", cfg.FreeSpaceRatio)
	}
	if cfg.BucketOverride != "" {
		// Override the Redis-stored bucket URL for this Mac client only.
		// See FUSEConfig.BucketOverride comment for rationale.
		//
		// Arg-ordering note (2026-05-26): `--bucket` lands after the
		// positional <meta-url> <mountpoint> args. JuiceFS 1.3.1 accepts
		// flags in this position (verified empirically via direct CLI
		// invocation — `juicefs mount redis://... /mnt/test --bucket
		// http://<server-ip>:30151/zpool` mounts cleanly). If a future
		// JuiceFS version tightens its parser, this is the line to move
		// — relocate the entire conditional-flag block to BEFORE the
		// `mount, cfg.RedisURL, cfg.MountPoint` append above.
		args = append(args, "--bucket", cfg.BucketOverride)
	}
	return args, metaPassword
}

// mountOnlySettings are the settings of `juicefs mount` that the engine helper
// does not get, each with its reason. Everything else in juiceFSMountArgs
// reaches the helper. TestDirectHelperGetsEveryMountSetting keeps the two equal.
var mountOnlySettings = map[string]string{
	"-o":                     "options of the kernel mount",
	"--enable-xattr":         "tells the kernel mount to pass extended attributes; the helper always can",
	"--attr-cache":           "how long the kernel may keep file attributes; the helper has no kernel cache",
	"--entry-cache":          "how long the kernel may keep file names",
	"--dir-entry-cache":      "how long the kernel may keep folder names",
	"--negative-entry-cache": "how long the kernel may keep missing names",
	"--metrics":              "opens a local port with counters; the app reads the helper's counters over its private socket",
	"--writeback":            "a debug switch (JM_FUSE_WRITEBACK) that counts a save as done before the server has it",
}

// juiceFSSetting is one "--name value" of an argument list; bare has no value.
type juiceFSSetting struct {
	name, value string
	bare        bool
}

// parseJuiceFSSettings reads the options of an argument list built here: each
// is "--name", or "--name" and its value as the next argument.
func parseJuiceFSSettings(args []string) (out []juiceFSSetting) {
	for i := 0; i < len(args); i++ {
		if !strings.HasPrefix(args[i], "-") {
			continue // the command and its positional arguments
		}
		s := juiceFSSetting{name: args[i], bare: true}
		if i+1 < len(args) && !strings.HasPrefix(args[i+1], "--") && args[i+1] != "-o" && args[i+1] != "mount" {
			i++
			s.value, s.bare = args[i], false
		}
		out = append(out, s)
	}
	return out
}

// DirectHelperLaunch returns the Prepare hook of the engine helper that serves
// the volume without a macFUSE mount. volume is read again before each start,
// so a restarted helper gets the settings of the link and of the pinned set of
// that moment. It takes the same FUSEConfig as a mount; MountPoint is unused.
func DirectHelperLaunch(volume func() FUSEConfig) func(*enginehost.Config) (func(), error) {
	return func(c *enginehost.Config) (func(), error) {
		cfg := volume()
		pol := resolveVolumeCachePolicy(&cfg, true)
		p := netprofile.Default()
		ObserveMountLinkSample(p, cfg.RedisURL, cfg.LinkRTT)
		jfp, linkArgs := MountLinkPolicy(p, DefaultRouteCeiling(), cfg.RouteTarget, ResolveRouteInterface)
		if err := applyDirectHelperSettings(c, cfg, jfp, linkArgs, p.ReadPolicyClass()); err != nil {
			return nil, err
		}
		jmlog.Info("starting the engine helper without a macFUSE mount", "bin", c.Bin,
			"cache_size_mb", cfg.CacheSize, "free_space_ratio", cfg.FreeSpaceRatio,
			"settings", strings.Join(c.ExtraFlags, " "))
		return func() {
			if !pol.publish(cfg.CacheSize) {
				jmlog.Warn("the size of the cache disk is unknown; pinned files wait", "cache_path", pol.path)
			}
			noteObjectKeyInUse(cfg.ObjectKey.accessKeyIfComplete())
		}, nil
	}
}

// applyDirectHelperSettings puts the settings of a mount of cfg into the
// helper's launch configuration, without those in mountOnlySettings.
func applyDirectHelperSettings(c *enginehost.Config, cfg FUSEConfig, jfp netprofile.JuiceFSPolicy, linkArgs []string, readClass netprofile.LinkClass) error {
	args, _ := juiceFSMountArgs(cfg, jfp, linkArgs, readClass, runtime.GOOS)
	c.ExtraFlags = nil
	for _, s := range parseJuiceFSSettings(args) {
		if why, skip := mountOnlySettings[s.name]; skip {
			if s.name == "--writeback" {
				jmlog.Warn("JM_FUSE_WRITEBACK ignored without a macFUSE mount", "reason", why)
			}
			continue
		}
		switch s.name {
		case "--no-usage-report": // every helper has it
		case "--cache-dir":
			c.CacheDir = s.value
		case "--cache-size":
			// Zero or less is juicefs's own default.
			mb, err := strconv.Atoi(s.value)
			if err != nil {
				return fmt.Errorf("cache size %q is not a number of MiB", s.value)
			}
			c.CacheSizeMB = max(mb, 0)
		case "--free-space-ratio":
			c.FreeSpaceRatio = s.value
		case "--bucket":
			c.BucketOverride = s.value
		default:
			flag := s.name
			if !s.bare {
				flag += "=" + s.value
			}
			c.ExtraFlags = append(c.ExtraFlags, flag)
		}
	}
	return nil
}
