package manager

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// juicefsMetricsFallbackAddr is used only when we cannot allocate a free
// port. See freeMetricsAddr.
//
// THIS WAS A FIXED 127.0.0.1:9567 AND IT NEVER WORKED IN PRODUCTION.
//
// The old comment justified the fixed port with "only one juicefs sync runs
// at a time (JobManager serializes), so a fixed port is safe". Serializing
// SYNCS was never the relevant question: the manager container also runs a
// long-lived `juicefs mount`, which takes 127.0.0.1:9567 as ITS default and
// had held it for 27 days by the time this was diagnosed. juicefs sync then
// asked for the same port and lost.
//
// The failure was silent in the worst way. Scraping 9567 succeeded — it just
// returned the MOUNT's metrics, which contain no juicefs_sync_* series at
// all, so parseJuicefsMetrics produced a zero event, the zero event matched
// the previous zero event, and the poller emitted nothing for the entire run.
// The UI showed 0 files / 0 bytes / 0% while a 210 GB copy ran at ~475 MB/s.
//
// PRECISELY WHAT BREAKS, since the distinction matters when reading a job
// record: the FINAL counts still land. parseSyncProgress picks juicefs's
// end-of-run summary off stderr, so a completed job ends up with a populated
// `last` and a non-zero updated_at, and looks fine in the API afterwards. It
// is the LIVE updates that never arrive. Observed directly mid-run on
// 2026-08-13: `last` was {files:0, bytes:0, updated_at:0} while 2.85 GB
// landed on disk in a 6-second sample. So a job history full of healthy-looking
// final counts is not evidence this ever worked — only a mid-run poll is.
// The old comment even predicted the symptom — "without it the UI shows
// '0 files' for the duration of any non-trivial copy" — without noticing it
// was describing the shipped behaviour.
//
// health/fuse.go already learned this and deliberately puts the client's own
// mount on :9568 "to dodge the sync-path collision". The manager did not get
// the memo. See [[project_loopback_port_collision]].
const juicefsMetricsFallbackAddr = "127.0.0.1:9567"

// freeMetricsAddr returns a loopback address with a kernel-chosen free port
// for juicefs sync to bind its Prometheus endpoint to.
//
// Asking the kernel is the only approach that cannot collide with whatever
// else happens to be in this network namespace — today a juicefs mount,
// tomorrow anything. We bind, read the assigned port, and close; juicefs
// binds it moments later. That leaves a small race window, which is exactly
// why pollJuicefsMetrics refuses to report from an endpoint that is not
// serving sync metrics rather than trusting the address blindly.
func freeMetricsAddr() string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return juicefsMetricsFallbackAddr
	}
	addr := l.Addr().String()
	_ = l.Close()
	return addr
}

// Direction is the migration direction selected in the UI's Migrations
// tab. SLICE 1 of the manager roadmap adds Out-of-JuiceFS and JuiceFS-
// to-JuiceFS migrations alongside the existing Into-JuiceFS behavior.
//
// Direction governs:
//   - which root the source browser starts in (/sources for In, /jfs
//     for Out and Between)
//   - whether the destination must be (DirectionIn) or must not be
//     (DirectionOut) inside the JuiceFS volume — see
//     validateDirectionPair
//   - whether the source URI is run through the file:// helper (In/Out)
//     or the JuiceFS-volume helper (Between, once slice-4 lands)
//
// DirectionIn is the default for backwards compatibility with clients
// that don't set the field on POST /api/migrate.
type Direction string

const (
	// DirectionIn — source is a host path under /sources/..., dest is
	// under /jfs/.... This is the pre-SLICE-1 behavior.
	DirectionIn Direction = "in"
	// DirectionOut — source is under /jfs/... (the FUSE mount tree),
	// dest is a host path outside /jfs. Used for exporting JuiceFS
	// contents to an external disk or share.
	DirectionOut Direction = "out"
	// DirectionBetween — both source and dest are JuiceFS volumes.
	// SLICE 1 stubs this with a "configure a second destination first"
	// message; lights up fully in SLICE 4 once the Destinations tab
	// can identify a second JuiceFS volume by profile name.
	DirectionBetween Direction = "between"
)

// SyncOptions controls per-job behavior. Tier-1/2/3 features in the
// foolproofing roadmap map directly onto these fields.
type SyncOptions struct {
	PreserveStructure bool     `json:"preserve_structure"` // kept for stored jobs and the UI; both values copy the source's contents into the destination
	PreserveTimes     bool     `json:"preserve_times"`     // --preserve mtime,uid,gid [tier-1]
	DryRun            bool     `json:"dry_run"`            // --dry [tier-1]
	SkipJunk          bool     `json:"skip_junk"`          // auto-exclude .DS_Store, Thumbs.db, ._* [tier-1]
	BWLimit           int      `json:"bw_limit"`           // --bwlimit MB/s (0 = unlimited) [tier-2]
	Threads           int      `json:"threads"`            // --threads N (default 10) [tier-2]
	Excludes          []string `json:"excludes"`           // user-provided --exclude patterns [tier-2]
	Includes          []string `json:"includes"`           // user-provided --include patterns [tier-2]
	Verify            bool     `json:"verify"`             // --check-all (byte-level post-sync verify, slow) [tier-3]

	// backup marks a copy to a saved destination (SubmitWithEnv callers set
	// it): RunSync then also copies a file whose size differs from the one at
	// the destination although it is older, and runJob adds the metadata dump.
	backup bool
	// only names the one file to copy, for the metadata dump.
	only string
}

// DefaultSyncOptions returns the safe defaults applied when the user
// hasn't customized via the UI.
func DefaultSyncOptions() SyncOptions {
	return SyncOptions{
		PreserveStructure: true,
		// PreserveTimes=false by default: source files often carry uids
		// and modes that don't map cleanly to the JuiceFS volume on a
		// Mac client (we hit mode 070 with uid 100 from the prior
		// dataset — Mac users couldn't open the resulting files). Users
		// who actually want fidelity can opt in via the UI toggle.
		PreserveTimes: false,
		DryRun:        false,
		SkipJunk:      true,
		BWLimit:       0,
		Threads:       10,
		Verify:        false,
	}
}

// Mode controls how destinations are written.
type Mode int

const (
	// ModeEmbedded writes via file:///<FUSEMount>/<path>. The container
	// must have the JuiceFS volume FUSE-mounted at FUSEMount before
	// RunSync is called.
	ModeEmbedded Mode = iota
	// ModeStandalone writes via jfs://<VolName>/<path> with the env
	// var named <VolName> set to MetaURL. No FUSE mount required;
	// juicefs sync connects to Redis + MinIO directly. Requires
	// network reachability to both from inside the container.
	ModeStandalone
)

// RunSyncSpec bundles destination-resolution config so RunSync can
// pick the right URL form without re-deriving it from a half-set
// JobManager.
type RunSyncSpec struct {
	Mode      Mode
	FUSEMount string // ModeEmbedded
	MetaURL   string // ModeStandalone
	VolName   string // ModeStandalone

	// OwnerUID/OwnerGID: after a successful embedded-mode sync, the
	// destination tree is chowned to this POSIX owner so the CLIENT that
	// mounts the volume (a different uid than the root the manager runs as
	// on the NAS) can WRITE the copied data — not just read it. This closes
	// the gap the mode-only post-sync chmod (d5f3568) left open: chmod can
	// never grant write to a client that is neither the owner nor in the
	// owning group, and `juicefs sync` running as root leaves every migrated
	// file root:wheel. Only applied when OwnerUID > 0 (a real, non-root
	// client uid); <= 0 skips the chown and preserves raw sync ownership
	// (the historical behavior). OwnerGID < 0 leaves the group unchanged.
	// A future per-user ACL policy supersedes this single-owner model.
	OwnerUID int
	OwnerGID int

	// Leases (H-8B): checkout leases on the target projects before any
	// write into the volume (see leases_admin.go). Nil = no lease client.
	Leases ProjectLeaser

	// SourceRoots are the configured host roots: the trusted anchors a
	// host-side sync root is opened beneath (sync_roots.go).
	SourceRoots []string
}

// RunSync invokes `juicefs sync` against the given source and
// destination, with the supplied options. The spec determines which
// destination-URL form is used. See Mode constants for details.
//
// Source is always given a trailing slash when PreserveStructure is
// true (rsync "copy contents" semantic).
//
// extraEnv carries SLICE-5 destination-profile credentials (and the
// SLICE-4 saved-destination resolution path) as KEY=VALUE pairs that
// merge into the subprocess environment. Caller is responsible for
// keeping the slice secret — RunSync never logs it. Pass nil when no
// extra env is needed (the typical ad-hoc UI path).
//
// Emits ProgressEvent on `progress` each time juicefs writes a
// recognized progress line. Blocks until juicefs exits or ctx cancels.
func RunSync(ctx context.Context, juicefsBin string, spec RunSyncSpec, source, destination string, opts SyncOptions, extraEnv []string, progress chan<- ProgressEvent) error {
	// Point-of-use volume boundary: a /jfs source or destination is
	// cleaned, and refused if it resolves outside the FUSE mount (a
	// symlink stored in the volume). The cleaned value is used from here
	// on. This also covers jobs that did not come through an API gate
	// (stored schedules, resumed jobs).
	//
	// Both preserve_structure settings copy the source folder's contents
	// into the destination itself. juicefs gets both roots with a trailing
	// slash: its slash-less form (what preserve_structure=false used to
	// send) treats each root as a name prefix, which also copied
	// same-prefix siblings (photosX/ next to photos/) into sibling
	// destinations.
	opts.PreserveStructure = true
	var err error
	if spec.Mode == ModeEmbedded {
		if source, err = confineSyncVolumePath(source, spec.FUSEMount); err != nil {
			return err
		}
		if destination, err = confineSyncVolumePath(destination, spec.FUSEMount); err != nil {
			return err
		}
	}
	// Never into a smart-folder root (sync_smartroots.go), also for
	// scheduled jobs that did not pass validateDirectionPair.
	if err := checkSyncSmartRoots(os.Getenv, os.ReadDir, source, destination, spec.FUSEMount); err != nil {
		return err
	}
	// H-8B: check out every target project before the first write. A
	// project another principal holds refuses the whole job here, instead
	// of the proxy refusing it file by file half way through.
	ctx, releaseLeases, err := checkoutForSync(ctx, spec, source, destination, opts)
	if err != nil {
		return err
	}
	defer releaseLeases()
	// SLICE 1: route the source through normalizeAnyURI so /jfs/...
	// sources (Out direction) get rewritten to file:///<FUSEMount>/...
	// — same kernel-mount path the destination side uses for In. For
	// the pre-SLICE-1 case (source under /sources/...) normalizeAnyURI
	// falls through to the file:// branch, identical to what
	// normalizeSourceURI returned.
	src := normalizeAnyURI(source, spec.FUSEMount, opts.PreserveStructure)

	var dst string
	// Start from a copy of the caller-supplied env so we don't mutate
	// the slice owned by the JobManager. The spec-derived env (the
	// ModeStandalone URL alias) appends to this.
	login := splitSyncEnv(extraEnv)
	modeEnv := append([]string(nil), login.child...)
	switch spec.Mode {
	case ModeStandalone:
		// SLICE 1: an Out-direction destination is a host path (e.g.
		// /external/backups/...), so route it through normalizeAnyURI
		// rather than the JuiceFS-specific helper. Standalone-mode
		// In destinations under /jfs/... still get the jfs:// scheme
		// because that branch of normalizeAnyURI passes them through
		// to the file:// rewrite path only when FUSEMount is set
		// (which standalone mode does not set) — so the helper falls
		// through to file:// for /external/... paths, and we keep
		// the explicit jfs:// helper for /jfs/... destinations.
		srcVol := isVolumeUserPath(strings.TrimSpace(source))
		dstVol := isVolumeUserPath(strings.TrimSpace(destination))
		if srcVol {
			// No FUSE mount here: a /jfs source is read through the
			// volume (jfs://), never as a host file:// path.
			src = normalizeDestURIJFS(source, spec.VolName, opts.PreserveStructure)
		}
		if dstVol {
			dst = normalizeDestURIJFS(destination, spec.VolName, opts.PreserveStructure)
		} else {
			dst = normalizeAnyURI(destination, "", opts.PreserveStructure)
		}
		if srcVol || dstVol {
			// juicefs sync's URL syntax: env var name = URL alias. So
			// for jfs://zpool/... we set zpool=redis://...
			modeEnv = append(modeEnv, spec.VolName+"="+spec.MetaURL)
			// H-8B: `setting` holds no object key; juicefs takes the
			// volume's key from MINIO_ACCESS_KEY/MINIO_SECRET_KEY. Only
			// set when the volume is an endpoint, so a user-configured
			// minio destination without its own key never sees it.
			modeEnv = append(modeEnv, objectStoreEnv()...)
		}
	default: // ModeEmbedded
		// SLICE 1 split: /jfs/... destinations go through the FUSE-
		// mount rewrite (normalizeDestURIEmbedded), Out-direction
		// host-path destinations go through normalizeAnyURI which
		// passes them through as file://<host-path>. Without this
		// split, normalizeDestURIEmbedded would prepend the FUSE
		// mount to an Out-direction destination like /external/foo
		// and silently write outside the intended target.
		trimmed := strings.TrimSpace(destination)
		if isVolumeUserPath(trimmed) {
			dst = normalizeDestURIEmbedded(destination, spec.FUSEMount, opts.PreserveStructure)
		} else {
			dst = normalizeAnyURI(destination, "", opts.PreserveStructure)
		}
	}

	// With a juicefs that confines file:// roots, open every local root
	// beneath its trusted anchor and hand juicefs the open folder
	// (sync_roots.go). Otherwise keep paths by name and no --links.
	confined, err := juicefsConfinesFileRoots(juicefsBin)
	if err != nil {
		return err
	}
	// Into the volume only with the project fence (leases are per
	// project): an older or stock juicefs would follow a symlink in one
	// project into another. Fail closed, also for a custom --juicefs.
	if !confined && isVolumeUserPath(strings.TrimSpace(destination)) {
		return fmt.Errorf("sync into the volume refused: %q is not the juicefs built from third_party/juicefs (version suffix -jm%d or later, on Linux), which keeps writes inside their project; point the Manager's juicefs setting (--juicefs, or JM_SYNC_JUICEFS for jm5) at that build", juicefsBin, confiningJuicefsMin)
	}
	if login.needsLogin {
		// An older build would log in without the password.
		if level, err := juicefsLevel(juicefsBin); err != nil {
			return err
		} else if level < loginJuicefsMin {
			return fmt.Errorf("sync refused: %q cannot take an SFTP or WebDAV password safely; use the juicefs built from third_party/juicefs (version suffix -jm%d or later)", juicefsBin, loginJuicefsMin)
		}
	}
	var extraFiles []*os.File
	fdLabels := map[string]string{}
	var sr, dr syncRoot
	if confined {
		var cleanup func()
		sr, dr, cleanup, err = openSyncRoots(spec, source, destination, src, dst, opts.DryRun)
		if err != nil {
			return err
		}
		defer cleanup()
		for _, r := range []*syncRoot{&sr, &dr} {
			if r.file == nil {
				continue
			}
			extraFiles = append(extraFiles, r.file)
			fdPath := "/proc/self/fd/" + strconv.Itoa(2+len(extraFiles))
			r.uri = "file://" + fdPath + "/"
			fdLabels[fdPath] = r.label
		}
		defer func() {
			for _, f := range extraFiles {
				f.Close()
			}
		}()
		src, dst = sr.uri, dr.uri
		// The patched juicefs then refuses any file:// root it would
		// have to open by path (third_party/juicefs patch 0016).
		modeEnv = append(modeEnv, "JM_FILE_ROOT_FD_ONLY=1")
		// Into the volume: keep every write, and every link stored, inside
		// its project folder (patch 0017; leases are per project). Only
		// for the primary volume's user path: a saved jfs:// destination
		// is another volume, with no projects or leases of ours.
		if dr.volume && isVolumeUserPath(strings.TrimSpace(destination)) {
			depth, fence, err := syncProjectDepth(spec, destination, dr.file, opts.DryRun)
			if err != nil {
				return err
			}
			if fence {
				modeEnv = append(modeEnv, "JM_SYNC_PROJECT_DEPTH="+strconv.Itoa(depth))
			}
		}
	}
	// --links only into the volume (In, Between): the destination is a
	// confined volume root or a jfs:// volume, so a stored link resolves
	// beneath it or in the volume's own namespace. Out to a host root
	// stays without --links: a link made on a Mac must not land verbatim
	// where other software (SMB, backup tools) may follow it. There the
	// confined source root refuses to follow a link that leaves it, and a
	// link inside it is copied as a file.
	links := confined && dr.volume && (sr.file != nil || strings.HasPrefix(src, "jfs://"))

	threads := opts.Threads
	if threads <= 0 {
		threads = 10
	}
	args := []string{
		"sync",
		"--list-threads", strconv.Itoa(threads),
		"--threads", strconv.Itoa(threads),
		"--check-change",
	}
	// Copy symlinks as links only when both ends keep them confined: a
	// file:// root opened by the Manager (the patched backend resolves
	// beneath it) or a jfs:// volume (links resolve in the volume's own
	// namespace). sftp:// and nfs:// are not confined, so a stored link
	// there could lead a later write on that server outside its folder;
	// those keep the previous behaviour. Without --links juicefs follows
	// source links, and the confined source root refuses any that leave
	// it.
	if links {
		args = append(args, "--links")
	}
	if opts.PreserveTimes {
		// juicefs sync 1.3.1 only exposes --perms (mode bits). mtime
		// is preserved by default for file:// → file:// transfers but
		// can't be carried through S3 cleanly. The UI labels this
		// "Preserve permissions" accordingly.
		args = append(args, "--perms")
	}
	if opts.DryRun {
		args = append(args, "--dry")
	}
	if opts.BWLimit > 0 {
		args = append(args, "--bwlimit", strconv.Itoa(opts.BWLimit))
	}
	if opts.SkipJunk {
		for _, p := range junkPatterns {
			args = append(args, "--exclude", p)
		}
	}
	if login.noHTTPS {
		args = append(args, "--no-https")
	}
	if opts.only != "" {
		args = append(args, "--include", opts.only, "--exclude", "*") // the first match wins
	}
	for _, p := range opts.Excludes {
		args = append(args, "--exclude", p)
	}
	for _, p := range opts.Includes {
		args = append(args, "--include", p)
	}
	run := syncRun{
		bin: juicefsBin, args: args, src: src, dst: dst, env: modeEnv, files: extraFiles, privateKey: login.privateKey,
		redact: func(text string) string {
			return redactSyncSecrets(text, append(append([]string(nil), extraEnv...), modeEnv...))
		},
	}
	for fdPath, label := range fdLabels {
		run.labels = append(run.labels, fdPath, label)
	}
	volURI := spec.Mode == ModeStandalone && (strings.HasPrefix(src, "jfs://"+spec.VolName+"/") || strings.HasPrefix(dst, "jfs://"+spec.VolName+"/"))
	run.rename = func(p string) string {
		for fdPath, label := range fdLabels {
			if p == fdPath || strings.HasPrefix(p, fdPath+"/") {
				return label + p[len(fdPath):]
			}
		}
		if volURI && strings.HasPrefix(p, "/") && !strings.HasPrefix(p, "/proc/self/fd/") {
			return volumeUserPrefix + p // a path inside the volume (jfs://)
		}
		return p
	}
	// --update copies a file that is missing at the destination or newer than
	// the copy there. It skips every older one, also when its size differs: a
	// clip replaced by another one with the camera's old date would never
	// reach the backup, and --check-all would not look at it. So a backup
	// first runs without --update, which copies what is missing or differs in
	// size, and then with it.
	passes := [][]string{{"--update"}}
	if opts.backup {
		passes = [][]string{nil, {"--update"}}
	}
	if opts.Verify {
		// --check-all re-reads every file in source AND destination and
		// compares byte-by-byte. Doubles the read I/O of the sync but
		// gives true byte-level confidence the copy succeeded. The
		// older --check-new only verified newly-copied files (~free)
		// which barely caught anything useful — bumped to --check-all
		// since "Verify after sync" implies real verification.
		passes[0] = append(passes[0], "--check-all")
	}
	var report ProgressEvent
	for _, flags := range passes {
		r, err := run.start(ctx, flags, progress)
		if err != nil {
			return err
		}
		if r.SkippedLinks > report.SkippedLinks {
			report = r
		}
	}
	if report.SkippedLinks > 0 {
		// The job's progress carries the count and the first names
		// (skipped_links, skipped_link_sample); the log names them too.
		log.Printf("manager: sync %s -> %s skipped %d symlink(s) that lead outside the sync root or their project, or cannot be followed (not copied); first: %s",
			source, destination, report.SkippedLinks, strings.Join(report.SkippedLinkSample, ", "))
	}

	// Post-sync writability fix. Source datasets sometimes carry odd
	// modes (we hit /sources/.../mode 070 with uid 100 — the prior
	// dataset's SMB share masked them via force-user). juicefs sync
	// faithfully replicates those bits when --perms is on, and even
	// without --perms the user's source-derived umask can produce
	// dest entries the Mac client can't write to over WebDAV/NFS.
	//
	// Rather than carry the "every migration eventually needs a chmod
	// run" footgun forward, we apply it unconditionally for embedded-
	// mode destinations on success. The flags (u+rwX,g+rwX,o+rX) add
	// read+write for owner/group and read for everyone, plus the
	// capital X only adds execute on directories (and on files that
	// were already executable). Idempotent — running it twice is a
	// no-op. This is metadata-only so even a 14k-file tree completes
	// in seconds.
	//
	// A future POSIX-ACL slice will replace this with a configurable
	// policy; for now, "every migrated file is read+write in the
	// mount" is the contract.
	//
	// Only a volume destination gets the fixup: its purpose is to let the
	// mount client write migrated data. A host destination (Out) is not
	// changed. A dry run changes nothing on disk, so it is skipped then.
	if !opts.DryRun && spec.Mode == ModeEmbedded && spec.FUSEMount != "" && isVolumeUserPath(strings.TrimSpace(destination)) {
		applyPostSyncPermissions(ctx, destination, spec.FUSEMount, spec.OwnerUID, spec.OwnerGID)
	}
	return nil
}

// syncRun is one prepared `juicefs sync` command.
type syncRun struct {
	bin        string
	args       []string // everything but the pass's own flags and the two ends
	src, dst   string
	env        []string
	files      []*os.File // open roots: fd 3 and up in juicefs
	privateKey string     // SSH key text, "" = none
	labels     []string   // fd path, user path, ... (strings.NewReplacer)
	rename     func(string) string
	redact     func(string) string
}

// start runs the command once and waits for it.
func (r syncRun) start(ctx context.Context, flags []string, progress chan<- ProgressEvent) (ProgressEvent, error) {
	// Metrics port, chosen free at spawn time — a FIXED port collided
	// with the container's own juicefs mount and silently produced a
	// permanently-zero progress bar. See freeMetricsAddr.
	// Pin metrics port so the parent can poll for accurate progress
	// counters (juicefs's stderr progress bar is TTY-only; non-TTY
	// stderr emits sparse logs that the regex parser barely catches).
	metricsAddr := freeMetricsAddr()
	args := append(append([]string(nil), r.args...), "--metrics", metricsAddr)
	args = append(append(args, flags...), r.src, r.dst)
	cmd := exec.CommandContext(ctx, r.bin, args...)
	// Inherit parent env (PATH, HOME, TMPDIR) then add ours. Replacing Env
	// outright would leave juicefs without PATH for its child processes
	// (e.g. the temp-dir resolution it does on macOS).
	cmd.Env = append(os.Environ(), r.env...)
	// Confined roots: ExtraFiles[i] is fd 3+i in juicefs, matching the
	// file:///proc/self/fd/N/ URIs RunSync built.
	cmd.ExtraFiles = append([]*os.File(nil), r.files...)
	if r.privateKey != "" {
		key, err := privateKeyPipe(r.privateKey)
		if err != nil {
			return ProgressEvent{}, err
		}
		defer key.Close()
		cmd.ExtraFiles = append(cmd.ExtraFiles, key)
		cmd.Env = append(cmd.Env, "SSH_PRIVATE_KEY_PATH=/dev/fd/"+strconv.Itoa(2+len(cmd.ExtraFiles)))
	}

	stderr, err := cmd.StderrPipe()
	if err != nil {
		return ProgressEvent{}, fmt.Errorf("pipe stderr: %w", err)
	}
	if err := cmd.Start(); err != nil {
		return ProgressEvent{}, fmt.Errorf("start juicefs sync: %w", err)
	}

	// Tee stderr into both the progress parser (extracts numeric
	// counters) and a tail-buffer that captures the most recent log
	// lines verbatim. On non-zero exit we surface those tail lines in
	// the returned error so the operator can see WHY juicefs failed
	// — exit-1-with-no-stderr-context was the original UX of this
	// path, and it was useless. The tail buffer keeps the last 32 KB
	// to bound memory; juicefs FATAL lines are usually one-shot near
	// the end of the run anyway.
	//
	// Two progress sources run concurrently:
	//   1. parseSyncProgress reads stderr line-by-line. juicefs's
	//      non-TTY logs are sparse (≈ one summary line at the end), so
	//      this mostly catches the final-flush counts and the
	//      "Copying <path>" current-file markers when present.
	//   2. pollJuicefsMetrics scrapes the juicefs Prometheus endpoint
	//      every 2s for the live `juicefs_sync_copied` /
	//      `..._copied_bytes` / `..._failed` counters. This is what
	//      drives the UI's live progress bar — without it the UI shows
	//      "0 files" for the duration of any non-trivial copy.
	stderrTail := newRingBuffer(32 * 1024)
	teed := io.TeeReader(stderr, stderrTail)

	metricsCtx, stopMetrics := context.WithCancel(ctx)
	metricsDone := make(chan struct{})
	go func() {
		defer close(metricsDone)
		pollJuicefsMetrics(metricsCtx, metricsAddr, progress)
	}()
	report := parseSyncProgressReport(teed, progress, r.rename)
	stopMetrics()
	<-metricsDone

	if err := cmd.Wait(); err != nil {
		if ctx.Err() == context.Canceled {
			return report, context.Canceled
		}
		// Name the user's paths instead of the fd paths juicefs saw, and
		// never a login.
		tail := r.redact(strings.NewReplacer(r.labels...).Replace(stderrTail.String()))
		if tail == "" {
			return report, fmt.Errorf("juicefs sync exited: %w (no stderr output)", err)
		}
		return report, fmt.Errorf("juicefs sync exited: %w — last stderr:\n%s", err, tail)
	}
	return report, nil
}

// applyPostSyncPermissions makes a freshly-migrated destination tree
// usable by the mounting client. It does two things, both metadata-only
// (so even a 14k-file tree completes in seconds):
//
//  1. chmod every entry to at least owner+group rw, world r, dirs +x (the
//     capital X only adds execute on directories / already-executable
//     files). Idempotent.
//  2. chown the tree to the client owner (ownerUID:ownerGID) — the piece
//     the old mode-only fix (d5f3568) was MISSING. `juicefs sync` runs as
//     root on the NAS, so migrated files land root:wheel; a Mac client at
//     uid 501 (gid staff) is neither the owner nor in group wheel, so no
//     chmod can make them writable. Handing the tree to the client owner
//     is the only thing that makes "migrate, then edit it from the mount"
//     actually work. Applied only when a real, non-root owner is set
//     (ownerUID > 0); otherwise skipped, preserving the raw sync ownership.
//
// Errors are logged but never propagated — the sync itself already
// succeeded, and a perms fixup on a single file shouldn't flip the job to
// failed in the UI.
func applyPostSyncPermissions(ctx context.Context, destination, fuseMount string, ownerUID, ownerGID int) {
	// destination is the user-facing volume path (/jfs/...). The sync may
	// have run for hours, so confine it again now: a folder swapped for a
	// symlink during the sync is refused here. applyPermsBeneath then
	// opens it component by component with O_NOFOLLOW from the mount, so
	// a swap after this check is refused too.
	vp, err := confineVolumePath(destination, volumeUserPrefix, fuseMount, true)
	if err != nil {
		fmt.Fprintf(os.Stderr, "manager: post-sync permissions on %q skipped (job stays successful): %v\n", destination, err)
		return
	}
	rel := strings.TrimPrefix(vp.Real, vp.MountReal)
	if err := applyPermsBeneath(ctx, vp.MountReal, rel, ownerUID, ownerGID, true); err != nil {
		fmt.Fprintf(os.Stderr, "manager: post-sync permissions (mode, owner %s) on %q incomplete (job stays successful): %v\n", chownSpec(ownerUID, ownerGID), destination, err)
	}
}

// chownSpec renders the "uid[:gid]" argument for chown; gid < 0 leaves the
// group unchanged.
func chownSpec(uid, gid int) string {
	if gid >= 0 {
		return strconv.Itoa(uid) + ":" + strconv.Itoa(gid)
	}
	return strconv.Itoa(uid)
}

// chownArgs builds the `chown -R -h <uid[:gid]> <target>` argument vector, or
// nil when no chown should run — uid <= 0 (unset / root: never a valid
// client owner, and root-owned is exactly the bug we're fixing) or an empty
// target. Split out for testability so we can assert the exact argv without
// spawning chown.
func chownArgs(uid, gid int, target string) []string {
	if uid <= 0 || target == "" {
		return nil
	}
	// -h: change a symlink itself, never its target, so a symlink in the
	// tree cannot lead the chown outside it. GNU chown -R already does
	// this by default (-P); -h makes it explicit.
	return []string{"-R", "-h", chownSpec(uid, gid), target}
}

// pollJuicefsMetrics scrapes the juicefs sync Prometheus endpoint every
// 2s and translates the relevant counters into ProgressEvents. Returns
// when ctx is canceled — typically as soon as parseSyncProgress sees
// the stderr EOF that signals juicefs has exited.
//
// We only emit when counters change so the SSE consumer doesn't get a
// flood of identical heartbeats during long no-op stretches (e.g. a
// 30-second stat-pass that finds nothing to copy).
func pollJuicefsMetrics(ctx context.Context, addr string, progress chan<- ProgressEvent) {
	client := &http.Client{Timeout: 3 * time.Second}
	url := "http://" + addr + "/metrics"

	tick := time.NewTicker(2 * time.Second)
	defer tick.Stop()
	// First scrape after a short delay so juicefs has time to bind
	// the metrics port (it logs "Prometheus metrics listening on ..."
	// during startup but the listener appears within ~50ms; the 200ms
	// initial delay is generous and keeps the first scrape from
	// racing the bind).
	firstScrape := time.NewTimer(200 * time.Millisecond)
	defer firstScrape.Stop()

	var last ProgressEvent
	// Validity accounting. A scrape that SUCCEEDS but carries no sync series
	// is not progress information — it is proof we are pointed at the wrong
	// process — and it must be said out loud exactly once rather than
	// swallowed into a permanently-zero progress bar.
	scrapesOK := 0
	sawAnySync := false
	warned := false
	// Throughput has to be DERIVED. juicefs's sync metrics expose cumulative
	// counters (copied, copied_bytes, failed) and no rate, so without this the
	// UI's rate and ETA sit at zero even once the counters are flowing — which
	// is the state this file shipped in: the metrics path set Files, Bytes and
	// Errors and never touched BPS or ETASec at all.
	var prevBytes int64
	var prevAt time.Time
	scrape := func() {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return
		}
		resp, err := client.Do(req)
		if err != nil {
			return
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return
		}
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			return
		}
		scrapesOK++
		ev, sawSync := parseJuicefsMetrics(body)
		if sawSync {
			sawAnySync = true
		} else if !sawAnySync && !warned && scrapesOK >= 3 {
			warned = true
			fmt.Fprintf(os.Stderr, "manager: %s answered %d scrapes with NO juicefs_sync_* series. "+
				"Progress will read zero for this job. Something else owns that port — the "+
				"container's own `juicefs mount` defaults to 127.0.0.1:9567 and will win it. "+
				"This is a wiring fault, not a stalled copy.\n", url, scrapesOK)
		}
		// Only emit on change so we don't spam the SSE stream during
		// long idle periods.
		if ev.Files == last.Files && ev.Bytes == last.Bytes && ev.Errors == last.Errors {
			return
		}
		now := time.Now()
		// Rate over the interval between scrapes. Guarded three ways: a first
		// sample has nothing to difference against, a non-positive interval
		// would divide by zero, and a NEGATIVE byte delta means the counter
		// reset under us (juicefs restarted) rather than that the copy ran
		// backwards — in all three cases report no rate rather than a wrong one.
		if !prevAt.IsZero() {
			ev.BPS = deriveBPS(prevBytes, ev.Bytes, now.Sub(prevAt))
		}
		prevBytes, prevAt = ev.Bytes, now
		ev.UpdatedAt = now.UnixMilli()
		select {
		case progress <- ev:
			last = ev
		default:
			// Channel full — caller is behind. Skip this update; the
			// counters are cumulative so the next scrape will carry
			// the latest values anyway.
		}
	}

	for {
		select {
		case <-ctx.Done():
			return
		case <-firstScrape.C:
			scrape()
		case <-tick.C:
			scrape()
		}
	}
}

// metricNameRegex captures any line of the form
//
//	juicefs_sync_<name>{...} <number>
//
// and pulls out the counter name + value. We don't strip labels — the
// juicefs sync metrics have only {cmd="sync",pid="..."} so the simplest
// thing is to scan for known counter names by prefix.
var metricLineRegex = regexp.MustCompile(`^(juicefs_sync_[a-z_]+)\{[^}]*\}\s+([0-9.eE+-]+)`)

// parseJuicefsMetrics extracts the counters we surface to the UI from a
// /metrics scrape body. Unrecognized counters are ignored. Bytes are
// rounded down (juicefs reports bytes as float64; we keep int64 for the
// SSE wire format consistency with the regex-parser path).
// deriveBPS is the rate between two cumulative byte readings, or 0 when the
// pair cannot yield an honest one: a non-positive interval (divide by zero) or
// a counter that moved BACKWARDS, which means juicefs restarted and reset it
// rather than that the copy ran in reverse. Reporting no rate beats reporting
// a wrong or negative one.
func deriveBPS(prevBytes, curBytes int64, elapsed time.Duration) float64 {
	if elapsed <= 0 || curBytes < prevBytes {
		return 0
	}
	return float64(curBytes-prevBytes) / elapsed.Seconds()
}

// parseJuicefsMetrics extracts sync counters from a Prometheus scrape and
// reports whether the body contained ANY juicefs_sync_* series at all.
//
// That second return is the difference between "the sync has copied nothing
// yet" and "we are scraping the wrong process". They are indistinguishable in
// the counters — both yield zeros — and conflating them is what let a metrics
// port collision masquerade as a stalled copy for the entire life of this
// feature.
func parseJuicefsMetrics(body []byte) (ProgressEvent, bool) {
	var ev ProgressEvent
	sawSync := false
	scanner := bufio.NewScanner(strings.NewReader(string(body)))
	scanner.Buffer(make([]byte, 64*1024), 1024*1024)
	for scanner.Scan() {
		line := scanner.Text()
		if !strings.HasPrefix(line, "juicefs_sync_") {
			continue
		}
		sawSync = true
		m := metricLineRegex.FindStringSubmatch(line)
		if m == nil {
			continue
		}
		val, err := strconv.ParseFloat(m[2], 64)
		if err != nil {
			continue
		}
		switch m[1] {
		case "juicefs_sync_copied":
			ev.Files = int64(val)
		case "juicefs_sync_copied_bytes":
			ev.Bytes = int64(val)
		case "juicefs_sync_failed":
			ev.Errors = int64(val)
		}
	}
	return ev, sawSync
}

// ringBuffer is a tiny io.Writer that keeps only the last N bytes.
// Used to capture the tail of juicefs sync's stderr for inclusion in
// error messages without unbounded memory growth.
type ringBuffer struct {
	buf  []byte
	max  int
	full bool
	pos  int
}

func newRingBuffer(max int) *ringBuffer {
	return &ringBuffer{buf: make([]byte, 0, max), max: max}
}

func (r *ringBuffer) Write(p []byte) (int, error) {
	n := len(p)
	if n >= r.max {
		// Source line bigger than buffer: keep just the tail.
		copy(r.buf[:cap(r.buf)], p[n-r.max:])
		r.buf = r.buf[:r.max]
		r.full = true
		r.pos = 0
		return n, nil
	}
	if !r.full && len(r.buf)+n <= r.max {
		r.buf = append(r.buf, p...)
		return n, nil
	}
	// Wrap-around: extend or evict from the front.
	r.full = true
	if len(r.buf) < r.max {
		r.buf = r.buf[:r.max]
	}
	for _, b := range p {
		r.buf[r.pos] = b
		r.pos = (r.pos + 1) % r.max
	}
	return n, nil
}

func (r *ringBuffer) String() string {
	if !r.full {
		return string(r.buf)
	}
	// Reorder ring → linear, starting at the oldest byte.
	out := make([]byte, r.max)
	copy(out, r.buf[r.pos:])
	copy(out[r.max-r.pos:], r.buf[:r.pos])
	return string(out)
}

// progressRegex matches a juicefs sync progress line. Example formats
// the parser handles (juicefs's output has evolved across versions):
//
//	Scanned: 1234, copied: 567 (12.3 MiB/s), skipped: 0, failed: 0, eta: 12s
//	2026/05/26 14:33:21 <INFO> Scanned 100 entries, copied 50 (1.5 GiB), failed 0
//
// Any unmatched line is ignored. Robust to format drift — emits a
// partial event with whatever fields parsed.
var progressRegex = regexp.MustCompile(
	`(?i)\b(?:scanned|copied|skipped|failed|bytes|eta)[:\s]+([0-9]+(?:\.[0-9]+)?)\s*([KMGTPE]i?B)?(/s)?`,
)

// parseSyncProgress reads stderr line-by-line, extracts progress
// counters, and emits ProgressEvent. Closes nothing — caller owns
// the `progress` channel lifecycle.
func parseSyncProgress(r io.Reader, progress chan<- ProgressEvent) {
	parseSyncProgressReport(r, progress, func(p string) string { return p })
}

// skippedLinkLine matches juicefs's warning for a symlink it skipped while
// listing with links followed (third_party/juicefs patch 0016): the
// confined file backend skips one that would leave the root, and the jfs://
// backend one that cannot be followed in the volume (dangling). With
// --links into the volume, a link whose target leaves the project it would
// be stored in is skipped too (patch 0017).
var skippedLinkLine = regexp.MustCompile(`skipped symlink "((?:[^"\\]|\\.)*)" that (?:leads outside the file storage root|cannot be followed in the volume|leads outside its project)`)

// maxSkippedLinkSample bounds the skipped-link names kept in a job.
const maxSkippedLinkSample = 5

// parseSyncProgressReport is parseSyncProgress that also counts skipped
// symlinks (naming the first few, through rename, which maps fd paths
// back to the user's paths) and returns the final state.
func parseSyncProgressReport(r io.Reader, progress chan<- ProgressEvent, rename func(string) string) ProgressEvent {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 64*1024), 1024*1024) // 1 MiB max line
	lastEmit := time.Now()
	var current ProgressEvent
	for scanner.Scan() {
		line := scanner.Text()
		updated := false
		if m := skippedLinkLine.FindStringSubmatch(line); m != nil {
			p := m[1]
			if u, err := strconv.Unquote(`"` + m[1] + `"`); err == nil {
				p = u
			}
			current.SkippedLinks++
			if len(current.SkippedLinkSample) < maxSkippedLinkSample {
				current.SkippedLinkSample = append(current.SkippedLinkSample, rename(p))
			}
			updated = true
		}
		matches := progressRegex.FindAllStringSubmatch(line, -1)
		for _, m := range matches {
			label := strings.ToLower(extractLabel(m[0]))
			valStr := m[1]
			val, err := strconv.ParseFloat(valStr, 64)
			if err != nil {
				continue
			}
			unit := strings.ToUpper(m[2])
			// Convert to bytes if a size unit was present.
			if unit != "" {
				val = applyUnit(val, unit)
			}
			switch label {
			case "scanned":
				// scanned ≠ copied; we don't surface scanned count
				// directly but it could be useful for progress %.
				updated = true
			case "copied":
				if unit == "" {
					current.Files = int64(val)
				} else {
					current.Bytes = int64(val)
				}
				updated = true
			case "skipped":
				// not currently surfaced
				updated = true
			case "failed":
				current.Errors = int64(val)
				updated = true
			case "bytes":
				current.Bytes = int64(val)
				updated = true
			case "eta":
				current.ETASec = int64(val)
				updated = true
			}
		}
		// Look for a "current file" marker — juicefs prints
		// "Copying <path>" or "Processed <path>" lines.
		if strings.Contains(line, "Copying ") {
			if idx := strings.Index(line, "Copying "); idx >= 0 {
				current.Current = strings.TrimSpace(line[idx+len("Copying "):])
				updated = true
			}
		}

		if updated {
			now := time.Now()
			// Throttle event emission to ~5 Hz so a flood of
			// progress lines doesn't overwhelm SSE consumers.
			if now.Sub(lastEmit) >= 200*time.Millisecond {
				current.UpdatedAt = now.UnixMilli()
				ev := current
				ev.SkippedLinkSample = append([]string(nil), current.SkippedLinkSample...)
				// Best-effort send; drop if buffer is full.
				select {
				case progress <- ev:
				default:
				}
				lastEmit = now
			}
		}
	}
	// Final flush — emit only if we actually parsed something. juicefs
	// non-TTY stderr is sparse, so `current` is often all-zero here.
	// pollJuicefsMetrics is the authoritative source for counters; if
	// we emit a zeroed event after it stopped, last-write-wins in jobs.go
	// would clobber the accurate metrics-derived final state and the UI
	// would show 0 files / 0 bytes for a successful copy.
	if current.Files == 0 && current.Bytes == 0 && current.Errors == 0 && current.Current == "" && current.SkippedLinks == 0 {
		return current
	}
	current.UpdatedAt = time.Now().UnixMilli()
	ev := current
	ev.SkippedLinkSample = append([]string(nil), current.SkippedLinkSample...)
	select {
	case progress <- ev:
	default:
	}
	return current
}

// extractLabel returns the label part of a match like "copied: 50"
// → "copied". The regex captures the value separately so we re-parse
// the first word here.
func extractLabel(match string) string {
	for i, r := range match {
		if r == ':' || r == ' ' || r == '\t' {
			return match[:i]
		}
	}
	return match
}

// applyUnit converts a value + IEC/SI unit string to bytes.
// Examples: ("12.3", "MIB") → 12.3 * 1024 * 1024.
func applyUnit(v float64, unit string) float64 {
	switch unit {
	case "KB", "KIB":
		return v * 1024
	case "MB", "MIB":
		return v * 1024 * 1024
	case "GB", "GIB":
		return v * 1024 * 1024 * 1024
	case "TB", "TIB":
		return v * 1024 * 1024 * 1024 * 1024
	case "PB", "PIB":
		return v * 1024 * 1024 * 1024 * 1024 * 1024
	case "EB", "EIB":
		return v * 1024 * 1024 * 1024 * 1024 * 1024 * 1024
	}
	return v
}

// junkPatterns are the common OS-metadata files we auto-exclude when
// SyncOptions.SkipJunk is true. Saves users from polluting the
// destination with .DS_Store / Thumbs.db / AppleDouble sidecar litter.
var junkPatterns = []string{
	".DS_Store",
	"._*",
	".Spotlight-V100",
	".Trashes",
	".fseventsd",
	".TemporaryItems",
	"Thumbs.db",
	"desktop.ini",
	".sync.ffs_db", // FreeFileSync database sidecar
}

// normalizeSourceURI converts a user-provided source string into the
// form juicefs sync expects. Routes through matchSlash so src and dst
// agree on the rsync trailing-slash convention.
//
// NOTE: this helper only knows the In-direction shape (any absolute
// path → file://). SLICE 1 adds normalizeAnyURI as the higher-level
// dispatcher that picks the right helper based on the path's scheme
// or prefix; normalizeSourceURI is kept as the In-direction back-end
// (and the SLICE-0 callers that didn't yet need direction awareness).
func normalizeSourceURI(s string, preserveStructure bool) string {
	s = strings.TrimSpace(s)
	if strings.HasPrefix(s, "/") {
		s = "file://" + s
	}
	return matchSlash(s, preserveStructure)
}

// normalizeAnyURI dispatches a user-supplied URI to the correct
// scheme-specific helper. SLICE 1 needs this because the migration
// source can now be:
//
//   - a host path under /sources/... (In or Between's host-stub side)
//     → file:///sources/...
//   - a path under /jfs/... (Out / Between)
//     → file:///<FUSEMount>/... when running in embedded mode
//   - a raw URL with a scheme (file://, s3://, jfs://, ...)
//     → passed through verbatim, only trailing-slash adjusted
//
// The /jfs branch is intentionally rewritten to file:///<FUSEMount>/...
// rather than jfs://<vol>/... so juicefs sync sees the in-process FUSE
// mount the manager already has open. This matches what
// normalizeDestURIEmbedded does on the destination side — both ends
// of a same-volume sync therefore go through the same kernel mount,
// which is the cheapest path (no Redis round-trip per file lookup).
//
// fuseMount is the in-process FUSE mount path; pass "" if the manager
// is running in standalone mode (in which case /jfs/... is treated as
// an unrecognized path and falls back to the file:// helper). Callers
// in embedded mode should always pass cfg.FUSEMount.
//
// preserveStructure controls trailing slash, same semantics as
// normalizeSourceURI and the destination helpers.
func normalizeAnyURI(s string, fuseMount string, preserveStructure bool) string {
	s = strings.TrimSpace(s)
	// Scheme passthrough — any "<word>://..." string is treated as an
	// already-formed URL. matchSlash still applies so src/dst agree.
	if i := strings.Index(s, "://"); i > 0 && i < 10 {
		return matchSlash(s, preserveStructure)
	}
	// /jfs/... is the user-facing prefix for the JuiceFS volume tree.
	// Rewrite to file:///<FUSEMount>/... so the existing embedded-mode
	// machinery (no Redis round-trip) handles the read. Falls back to
	// the file:// helper if fuseMount is empty (standalone mode) — in
	// which case the caller likely shouldn't be giving us a /jfs path
	// in the first place; the destination helpers already document
	// this asymmetry.
	if fuseMount != "" {
		fuse := strings.TrimSuffix(fuseMount, "/")
		if strings.HasPrefix(s, "/jfs/") {
			rel := s[len("/jfs"):]
			return matchSlash("file://"+fuse+rel, preserveStructure)
		}
		if s == "/jfs" {
			return matchSlash("file://"+fuse, preserveStructure)
		}
	}
	// Everything else with a leading slash → file:// host path.
	if strings.HasPrefix(s, "/") {
		return matchSlash("file://"+s, preserveStructure)
	}
	// Bare relative paths get passed through; juicefs sync will reject
	// them with a clear error. Defensive — handleMigrate already
	// requires absolute paths so this branch is unreachable in normal
	// flow.
	return matchSlash(s, preserveStructure)
}

// validateDirectionPair enforces the source/destination shape rules
// for each Direction. Called by handleMigrate before submission so
// the user gets a clear 4xx rather than discovering the bad combo
// when juicefs sync FATALs.
//
// Rules:
//
//   - DirectionIn: source is a host path (already validated by
//     pathAllowed against sourceRoots), destination MUST be inside
//     the JuiceFS volume (/jfs/...). Rejecting external destinations
//     keeps the In semantics ("import" — data lands in JuiceFS).
//
//   - DirectionOut: source is /jfs/..., destination MUST NOT be
//     inside /jfs. A dest under /jfs would actually be a same-volume
//     copy (logically an In or Between, depending on second-volume
//     setup) and is rejected with a clear message rather than
//     silently doing the wrong thing.
//
//   - DirectionBetween: both sides must be /jfs/... paths. SLICE 1
//     surfaces a stub error pointing the user at the Destinations
//     tab; SLICE 4 wires this through to a named second-volume
//     profile.
//
// Path-traversal guards (filepath.Clean check against `..` segments)
// are applied by the caller via the same logic that already protects
// /api/migrate's destination — that's not in scope for this helper,
// which enforces *direction* shape, and for DirectionIn that nothing is
// copied directly into a smart-folder root (checkSyncSmartRoots).
func validateDirectionPair(dir Direction, src, dst string) error {
	src = strings.TrimSpace(src)
	dst = strings.TrimSpace(dst)
	// pathUnderJFS returns true if p starts with /jfs (treating "/jfs"
	// alone and "/jfs/..." as both "inside the volume").
	pathUnderJFS := func(p string) bool {
		return p == "/jfs" || strings.HasPrefix(p, "/jfs/")
	}
	switch dir {
	case DirectionIn, "":
		// Empty Direction defaults to In for backwards compat with
		// pre-SLICE-1 clients (the JS field is new).
		if !pathUnderJFS(dst) {
			return fmt.Errorf("direction=in requires destination under /jfs (got %q)", dst)
		}
		if pathUnderJFS(src) {
			return fmt.Errorf("direction=in source must be a host path, not /jfs/... (got %q) — use direction=between for JuiceFS-to-JuiceFS", src)
		}
		if err := checkSyncSmartRoots(os.Getenv, os.ReadDir, src, dst, ""); err != nil {
			return err
		}
	case DirectionOut:
		if !pathUnderJFS(src) {
			return fmt.Errorf("direction=out requires source under /jfs (got %q)", src)
		}
		if pathUnderJFS(dst) {
			return fmt.Errorf("direction=out destination cannot be under /jfs (got %q) — that's an Into-JuiceFS copy, switch to direction=in", dst)
		}
	case DirectionBetween:
		if !pathUnderJFS(src) || !pathUnderJFS(dst) {
			return fmt.Errorf("direction=between requires both source and destination under /jfs (got src=%q dst=%q)", src, dst)
		}
		// SLICE-1 stub: a single-volume JuiceFS install can't
		// distinguish two distinct /jfs roots. This message lights
		// the user at the right path forward — SLICE 4 turns the
		// Destinations tab into the place to register the second
		// volume by name.
		return fmt.Errorf("Configure a second JuiceFS destination first (Destinations tab)")
	default:
		return fmt.Errorf("unknown direction %q (expected in|out|between)", dir)
	}
	return nil
}

// normalizeDestURIJFS translates a UI-supplied destination into a
// jfs://<volName>/<path> URL. Used by ModeStandalone.
//
// preserveStructure controls the trailing slash: juicefs sync REQUIRES
// src and dst to agree on the trailing-slash convention (else FATAL:
// "SRC and DST should both end with path separator or not!"). Caller
// must pass the SAME value used for normalizeSourceURI.
func normalizeDestURIJFS(dest, volName string, preserveStructure bool) string {
	dest = strings.TrimSpace(dest)
	if i := strings.Index(dest, "://"); i > 0 && i < 10 {
		return matchSlash(dest, preserveStructure)
	}
	rel := dest
	if strings.HasPrefix(rel, "/jfs/") {
		rel = rel[len("/jfs"):]
	} else if rel == "/jfs" {
		rel = ""
	}
	if !strings.HasPrefix(rel, "/") && rel != "" {
		rel = "/" + rel
	}
	return matchSlash("jfs://"+volName+escapeURIPath(rel), preserveStructure)
}

// matchSlash applies the rsync trailing-slash convention based on the
// preserveStructure flag. Caller-managed slash discipline; both
// normalizeSourceURI and the dest helpers route through this so src
// and dst can never disagree.
func matchSlash(s string, preserveStructure bool) string {
	if preserveStructure {
		if !strings.HasSuffix(s, "/") {
			s = s + "/"
		}
	} else {
		s = strings.TrimSuffix(s, "/")
	}
	return s
}

// normalizeDestURIEmbedded translates a UI-supplied destination into
// a juicefs-sync-compatible URL using the in-process FUSE mount.
//
// preserveStructure controls the trailing slash so src and dst agree
// — see matchSlash + normalizeDestURIJFS for why.
func normalizeDestURIEmbedded(dest, fuseMount string, preserveStructure bool) string {
	dest = strings.TrimSpace(dest)
	if i := strings.Index(dest, "://"); i > 0 && i < 10 {
		return matchSlash(dest, preserveStructure)
	}
	fuse := strings.TrimSuffix(fuseMount, "/")
	rel := dest
	if strings.HasPrefix(rel, "/jfs/") {
		rel = rel[len("/jfs"):]
	} else if rel == "/jfs" {
		rel = ""
	}
	if !strings.HasPrefix(rel, "/") && rel != "" {
		rel = "/" + rel
	}
	return matchSlash("file://"+fuse+rel, preserveStructure)
}

// randHex returns n random bytes as a hex string. Used for job IDs.
func randHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
