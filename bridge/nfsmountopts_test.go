package main

import (
	"strings"
	"testing"
)

// mutejukebox must be present in the mount options.
//
// We return NFS3ERR_JUKEBOX deliberately on several paths — the FUSE stat
// budget (errFUSETimeout), the FUSE data ceiling shedding at its ceiling, and
// the spool in-flight hole hold. Retrying is the correct client behaviour there
// and failing is not. But JUKEBOX is also the documented macOS trigger for the
// "server is not responding" alert (`man mount_nfs`), so without mutejukebox
// every deliberate hold ALSO pops "connection interrupted" at the user — the
// symptom chased twice already.
func TestNFSMountOptsMutesJukeboxAlert(t *testing.T) {
	opts := nfsMountOpts("12049")
	if !hasOpt(opts, "mutejukebox") {
		t.Errorf("mount options lack mutejukebox — every deliberate JUKEBOX hold "+
			"will surface as a Finder 'connection interrupted' alert.\ngot: %s", opts)
	}
}

// The options that carry a documented incident behind them must not be dropped
// by a careless edit to the format string. Each of these was set in response to
// a specific failure; a regression here is silent until a user hits it again.
func TestNFSMountOptsKeepsIncidentDrivenOptions(t *testing.T) {
	opts := nfsMountOpts("12049")
	required := map[string]string{
		"hard":           "a soft mount turns a timed-out mmap PAGEIN into SIGBUS, crashing NLEs (2026-06-15)",
		"intr":           "interruptible, so a wedged RPC does not make the process unkillable",
		"timeo=400":      "QA-36: a CREATE stall past the ~60s budget aborted Finder copies with error 100060",
		"retrans=2":      "bounds dead-server detection; inert under hard but load-bearing if hard is ever revisited",
		"nonegnamecache": "a pre-push ENOENT must not mask a child already delivered into the local mirror",
		"nordirplus":     "with READDIRPLUS macOS refuses to create ._name in a listed folder, so cp fails (issue #168)",
		"locallocks":     "locks between the programs of one Mac; the server has none",
		"rsize=1048576":  "the loopback server and connection buffers support 1 MiB data replies",
		"dsize=1048576":  "large Finder directories must not be fragmented into dozens of 32 KiB READDIRPLUS round trips",
		"vers=3":         "the server speaks NFSv3",
		"tcp":            "UDP is not supported by this server",
	}
	for opt, why := range required {
		if !hasOpt(opts, opt) {
			t.Errorf("mount options lost %q\n  why it exists: %s\n  got: %s", opt, why, opts)
		}
	}
	for _, opt := range []string{"nolocks", "nolock", "nolockd", "nonlm", "nolocallocks"} {
		if hasOpt(opts, opt) {
			t.Errorf("%s cancels locallocks: mount_nfs applies it last, and every lock is refused\n  got: %s", opt, opts)
		}
	}
}

// The comment block above nfsMountOpts drifted from the code (it described
// timeo=200 long after QA-36 moved it to 400) and cost a re-read. This pins the
// value the format string actually carries, so the next change to it is
// deliberate rather than accidental.
func TestNFSMountOptsTimeoIsTheDocumentedValue(t *testing.T) {
	opts := nfsMountOpts("12049")
	if !hasOpt(opts, "timeo=400") {
		t.Errorf("timeo changed; update the policy comment above nfsMountOpts in the "+
			"SAME commit, and say what incident moved it.\ngot: %s", opts)
	}
}

// hasOpt matches a whole comma-separated option, so "timeo=400" cannot be
// satisfied by "timeo=4000" and "hard" cannot be satisfied by "hardlinks".
func hasOpt(opts, want string) bool {
	for _, o := range strings.Split(opts, ",") {
		if o == want {
			return true
		}
	}
	return false
}

// The file attribute window is 1..3 s by default (peer edits, laptop run
// 2026-11-14: the macOS client sends no GETATTR on open, so 3600 hid a
// teammate's append for up to an hour). JM_NFS_ACREG overrides only the file
// window and keeps the folder window.
func TestNFSMountOptsFileAttrWindow(t *testing.T) {
	t.Setenv("JM_NFS_ACREG", "")
	t.Setenv("JM_NFS_ACDIR", "")
	t.Setenv("JM_NFS_LEGACY_ACTIMEO", "")
	if opts := nfsMountOpts("12049"); !hasOpt(opts, "acregmin=1") || !hasOpt(opts, "acregmax=3") ||
		!hasOpt(opts, "acdirmin=1") || !hasOpt(opts, "acdirmax=2") {
		t.Fatalf("default attribute windows changed: %s", opts)
	}
	t.Setenv("JM_NFS_ACREG", "3600,3600")
	if opts := nfsMountOpts("12049"); !hasOpt(opts, "acregmin=3600") || !hasOpt(opts, "acregmax=3600") {
		t.Fatalf("the old window cannot be restored: %s", opts)
	}
	t.Setenv("JM_NFS_ACREG", "1,3")
	t.Setenv("JM_NFS_ACDIR", "2,4")
	opts := nfsMountOpts("12049")
	for _, o := range []string{"acregmin=1", "acregmax=3", "acdirmin=2", "acdirmax=4"} {
		if !hasOpt(opts, o) {
			t.Errorf("missing %s: %s", o, opts)
		}
	}
}

// Review LOW-6: JM_NFS_ACREG takes two whole seconds only. Anything else is
// ignored (the default stays), so it can never smuggle in another option.
func TestNFSMountOptsRejectsBadFileAttrWindow(t *testing.T) {
	t.Setenv("JM_NFS_ACDIR", "")
	for _, bad := range []string{"1", "1,2,3", "a,b", "1,x", "-1,2", "5,1", "1,2,soft", "1.5,3", " , "} {
		t.Setenv("JM_NFS_ACREG", bad)
		opts := nfsMountOpts("12049")
		if !hasOpt(opts, "acregmin=1") || !hasOpt(opts, "acregmax=3") || strings.Count(opts, "acreg") != 2 || hasOpt(opts, "soft") {
			t.Errorf("JM_NFS_ACREG=%q changed the options: %s", bad, opts)
		}
	}
	t.Setenv("JM_NFS_ACREG", " 2 , 5 ")
	if opts := nfsMountOpts("12049"); !hasOpt(opts, "acregmin=2") || !hasOpt(opts, "acregmax=5") {
		t.Errorf("valid window with spaces refused: %s", opts)
	}
}
