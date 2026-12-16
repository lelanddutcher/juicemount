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
//
// These target Apple /sbin/mount_nfs (used by internal/nfscustody); Linux
// remote labs run jm5 with --no-mount and talk to the NFS TCP port directly.
// JM_NFS_ACREG="min,max", JM_NFS_ACDIR="min,max", and JM_NFS_LEGACY_ACTIMEO=1
// preserve bridge's field overrides.
func NFSMountOpts(port string, _ netprofile.LinkClass, _ bool) string {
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
	return fmt.Sprintf(
		"port=%s,mountport=%s,hard,intr,timeo=400,retrans=2,mutejukebox,nonegnamecache,nolocks,locallocks,rsize=1048576,wsize=1048576,dsize=1048576,readahead=%d,%s,vers=3,tcp",
		port, port, netprofile.Default().NFSReadahead(), ac)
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
