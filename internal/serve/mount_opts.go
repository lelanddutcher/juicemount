package serve

import (
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/internal/netprofile"
)

// NFSMountOpts returns the canonical macOS mount_nfs option string shared by
// bridge, cmd/jm5, and isolated Mac harnesses.
//
// Short attribute caches (acregmin=1,acregmax=3,acdirmin=1,acdirmax=2) bound
// peer-edit and new-entry visibility to a few seconds while costing almost
// nothing against the loopback RAM mirror. Kernel readahead is fixed at
// netprofile's metered-safe floor (2) so a Wi-Fi->cellular handoff never
// retains a large burst. mutejukebox suppresses alerts on deliberate
// NFS3ERR_JUKEBOX retries, and hard avoids ETIMEDOUT->SIGBUS on mmap reads.
// locallocks: macOS keeps the locks itself, between the programs of this Mac.
// Never add nolocks beside it: mount_nfs applies the "no" words last, so every
// lock is refused, and macOS's own SQLite then cannot make a database here.
//
// nordirplus is required for as long as nonegnamecache is set. With READDIRPLUS
// on, macOS answers "not found" for a "._name" by itself once it holds the whole
// folder listing. It returns that answer for a create too, so the create never
// reaches this server and cp of a file with extended attributes fails with
// "Operation not permitted" (issue #168; nfs_vnop_lookup in Apple's NFS client).
// Dropping nonegnamecache instead only hides the fault, and lets an old "not
// found" mask a file that a teammate has just delivered.
//
// These target Apple /sbin/mount_nfs (used by internal/nfscustody); Linux
// remote labs run jm5 with --no-mount and talk to the NFS TCP port directly.
// JM_NFS_ACREG="min,max", JM_NFS_ACDIR="min,max", JM_NFS_LEGACY_ACTIMEO=1, and
// opt-in JM_NFS_READAHEAD="0..16" preserve/extend field overrides.
const maxNFSReadahead = 16

// deadTimeout is how many seconds a volume may get no answer at all before macOS
// gives it up and unmounts it by force. The eject helper removes a dead volume long
// before that; this is for the case that the helper hangs too. Without it every
// program that touches the volume, Finder too, waits until the Mac restarts.
//
// Only silence counts. "Try later" is an answer, so a server that is away does not
// end the volume. A service that macOS suspends, or that gets no processor time,
// is silent: 45 s took the volume of one that was suspended for two minutes
// (macOS 27, 2026-12-24), so this is much longer. JM_NFS_DEADTIMEOUT="60..3600"
// changes it, "0" leaves the option out.
const deadTimeout = 300

func deadTimeoutOpt() string {
	v := strings.TrimSpace(os.Getenv("JM_NFS_DEADTIMEOUT"))
	if v == "0" {
		return ""
	}
	n := deadTimeout
	if v != "" {
		if own, err := strconv.Atoi(v); err == nil && own >= 60 && own <= 3600 {
			n = own
		} else {
			jmlog.Warn("JM_NFS_DEADTIMEOUT ignored: want 0, or whole seconds from 60 to 3600", "value", v)
		}
	}
	return ",deadtimeout=" + strconv.Itoa(n)
}

func NFSMountOpts(port string) string {
	ra := netprofile.Default().NFSReadahead()
	if v := strings.TrimSpace(os.Getenv("JM_NFS_READAHEAD")); v != "" {
		n, err := strconv.Atoi(v)
		switch {
		case err != nil || n < 0:
			jmlog.Warn("JM_NFS_READAHEAD ignored: want whole integer 0..16", "value", v)
		case n > maxNFSReadahead:
			jmlog.Warn("JM_NFS_READAHEAD clamped to 16", "value", v)
			ra = maxNFSReadahead
		default:
			ra = n
		}
	}
	return NFSMountOptsWithReadahead(port, ra)
}

// NFSMountOptsWithReadahead builds the canonical macOS mount_nfs option string
// with an explicit kernel readahead block count clamped safely to [0, 16].
func NFSMountOptsWithReadahead(port string, readahead int) string {
	if readahead < 0 {
		readahead = 0
	} else if readahead > maxNFSReadahead {
		readahead = maxNFSReadahead
	}
	acreg := "acregmin=1,acregmax=3"
	if v := os.Getenv("JM_NFS_ACREG"); v != "" {
		if lo, hi, ok := parseACRegWindow(v); ok {
			acreg = "acregmin=" + strconv.Itoa(lo) + ",acregmax=" + strconv.Itoa(hi)
		} else {
			jmlog.Warn("JM_NFS_ACREG ignored: want two whole seconds \"min,max\" with min <= max", "value", v)
		}
	}
	ac := acreg + ",acdirmin=1,acdirmax=2"
	if v := os.Getenv("JM_NFS_ACDIR"); v != "" {
		if lo, hi, ok := parseACRegWindow(v); ok {
			ac = acreg + ",acdirmin=" + strconv.Itoa(lo) + ",acdirmax=" + strconv.Itoa(hi)
		} else {
			jmlog.Warn("JM_NFS_ACDIR ignored: want two whole seconds \"min,max\" with min <= max", "value", v)
		}
	}
	if os.Getenv("JM_NFS_LEGACY_ACTIMEO") == "1" {
		ac = "actimeo=3600"
	}
	pool, inUse := networkBuffers()
	wsize := writeSizeFor(pool, inUse)
	jmlog.Info("the size of one write (write_size.go)", "bytes", wsize,
		"network_buffers", pool, "large_clusters", pool/3/clusterSize, "in_use", inUse/clusterSize)
	return fmt.Sprintf(
		"port=%s,mountport=%s,hard,intr,timeo=400,retrans=2,mutejukebox,nonegnamecache,nordirplus,locallocks,rsize=1048576,wsize=%d,dsize=1048576,readahead=%d,%s,vers=3,tcp%s",
		port, port, wsize, readahead, ac, deadTimeoutOpt())
}

func parseACRegWindow(v string) (lo, hi int, ok bool) {
	parts := strings.Split(v, ",")
	if len(parts) != 2 {
		return 0, 0, false
	}
	var err error
	if lo, err = strconv.Atoi(strings.TrimSpace(parts[0])); err != nil || lo < 0 {
		return 0, 0, false
	}
	if hi, err = strconv.Atoi(strings.TrimSpace(parts[1])); err != nil || hi < lo {
		return 0, 0, false
	}
	return lo, hi, true
}
