package health

import (
	"context"
	"time"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
)

// macOS can give the volume up and leave it in the mount table: after its
// deadtimeout (internal/serve/mount_opts.go) the kernel marks the mount dead for
// good, every call on it ends with ENXIO, and nothing takes it away. Seen on
// macOS 27 after the service had been suspended for more than 5 minutes. The
// storage engine is healthy then, so the paths for a stale mount wait for a
// recovery that cannot come, and the path for a mount that is gone never starts.
//
// Only the kernel's own word counts here. An error from the volume is no proof:
// the NFS server itself answers "no such device" for a file that is not on this
// Mac while the server is away, and a healthy volume must never be taken down.

// DeadNFSMount is how the monitor asks about the mount that this process made,
// and replaces it. The bridge owns it.
type DeadNFSMount interface {
	// Dead reports whether the kernel has given the mount up for good. id names
	// this one mount; the next mount of the volume has another. An error means
	// that it is not known.
	Dead(ctx context.Context) (id string, dead bool, err error)
	// Replace takes exactly the mount with this id away and mounts the volume
	// again. It asks the kernel once more before it touches anything.
	Replace(ctx context.Context, id string) error
}

// deadLooks is how many looks in a row must find the same mount dead.
const deadLooks = 2

// deadAskTimeout bounds one question to the kernel.
const deadAskTimeout = 3 * time.Second

// deadWatch is what the last looks found. Guarded by the monitor's mu.
type deadWatch struct {
	id      string
	looks   int
	tried   time.Time // the last attempt to replace this mount
	replace DeadNFSMount
}

// SetDeadNFSMount wires the recovery of a volume that macOS has given up.
func (m *HealthMonitor) SetDeadNFSMount(d DeadNFSMount) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.dead = deadWatch{replace: d}
}

// handleDeadNFS runs at every look. claimed: macOS has given the mount up, so no
// other recovery may act on it at this look. back: the volume is on again, and
// the look is old.
func (m *HealthMonitor) handleDeadNFS(st ComponentStatus) (claimed, back bool) {
	m.mu.Lock()
	d := m.dead.replace
	on := d != nil && m.remountFn != nil // off while a Stop or Quit runs
	present := !st.Healthy && st.Message != nfsMsgNotMounted && !st.nfsObserverUnavailable
	if !on || !present {
		if !st.nfsObserverUnavailable {
			m.dead.id, m.dead.looks = "", 0
		}
		m.mu.Unlock()
		return false, false
	}
	m.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), deadAskTimeout)
	id, dead, err := d.Dead(ctx)
	cancel()
	if err != nil {
		jmlog.Debug("could not ask macOS about the volume", "error", err.Error())
	}
	m.mu.Lock()
	if err != nil || !dead || id == "" {
		m.dead.id, m.dead.looks = "", 0
		if err == nil && m.nfsRecovery == NFSRecoveryGivenUp {
			m.nfsRecovery = NFSRecoveryNone
		}
		m.mu.Unlock()
		return false, false
	}
	if m.dead.id != id {
		m.dead.id, m.dead.looks, m.dead.tried = id, 0, time.Time{}
	}
	m.dead.looks++
	if m.dead.looks < deadLooks || !m.dead.tried.IsZero() && time.Since(m.dead.tried) < NFSRemountCooldown {
		m.nfsRecovery = NFSRecoveryGivenUp
		m.mu.Unlock()
		return true, false
	}
	m.dead.tried = time.Now()
	m.nfsRecovery = NFSRecoveryGivenUp
	m.presence.ownDetach = true // until the next look that finds a mount
	m.mu.Unlock()

	jmlog.Warn("macOS has given the volume up, but it is still in the list of mounts; replacing it", "mount_point", m.cfg.NFSMountPoint, "mount", id)
	ctx, cancel = context.WithTimeout(context.Background(), NFSStaleRetireTimeout)
	err = d.Replace(ctx, id)
	cancel()
	if err != nil {
		jmlog.Warn("the volume that macOS has given up was not replaced; trying again", "mount_point", m.cfg.NFSMountPoint, "error", err.Error())
		return true, false
	}
	m.mu.Lock()
	m.nfsRecovery = NFSRecoveryNone
	m.dead.id, m.dead.looks = "", 0
	m.mu.Unlock()
	jmlog.Info("the volume is back after macOS had given it up", "mount_point", m.cfg.NFSMountPoint)
	return true, true
}
