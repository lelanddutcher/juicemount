package main

import (
	"github.com/lelanddutcher/juicemount/cache"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/enginehost"
)

// A read-only admission for the automatic NFS sentinel. It is not authority
// for ordinary user writes or for creating a mount. The only globalMu section
// copies pointers; Session and FUSE observations run after releasing it.
type nfsWriteProbeSource struct {
	owner    *bridgeCacheOwner
	session  *cache.Session
	fusePath string
	// direct is the standalone engine helper (LevelDirect): with no FUSE mount,
	// its readiness stands where the mount's identity proof stands.
	direct *enginehost.Supervisor
}

type nfsWriteProbeAdmission struct {
	nfsWriteProbeSource
	epoch uint64
}

type nfsWriteProbeAdmissionDeps struct {
	current func() nfsWriteProbeSource
	offline func() bool
	remote  func(*cache.Session) (uint64, bool)
	fuse    func(string) bool
	direct  func(*enginehost.Supervisor) bool
}

func productionNFSWriteProbeAdmissionDeps() nfsWriteProbeAdmissionDeps {
	return nfsWriteProbeAdmissionDeps{
		current: func() nfsWriteProbeSource {
			globalMu.Lock()
			defer globalMu.Unlock()
			o := globalCacheOwner
			var s *cache.Session
			if o != nil {
				s = o.session
			}
			return nfsWriteProbeSource{owner: o, session: s, fusePath: globalFUSEPath, direct: globalDirectEngine}
		},
		offline: pin.IsOffline,
		remote:  (*cache.Session).RemoteObservation,
		direct: func(sup *enginehost.Supervisor) bool { return sup.Status().State == enginehost.StateReady },
		fuse: func(path string) bool {
			if path == "" {
				return false
			}
			// Fresh avoids a prior-generation two-second cached success. Inert
			// and disabled gates are not positive mount-identity evidence.
			ok, reason := pin.FUSEIdentityFresh()
			return ok && reason == "ok"
		},
	}
}

func (d nfsWriteProbeAdmissionDeps) capture(generation uint64) (nfsWriteProbeAdmission, bool) {
	if !nfsWriteVerifierCurrent(generation) || d.offline() {
		return nfsWriteProbeAdmission{}, false
	}
	source := d.current()
	if source.owner == nil || source.session == nil || (source.fusePath == "" && source.direct == nil) || source.owner.session != source.session {
		return nfsWriteProbeAdmission{}, false
	}
	epoch, ready := d.remote(source.session)
	backed := false
	if source.direct != nil {
		backed = d.direct(source.direct)
	} else {
		backed = d.fuse(source.fusePath)
	}
	if !ready || !backed || !nfsWriteVerifierCurrent(generation) || d.offline() {
		return nfsWriteProbeAdmission{}, false
	}
	current := d.current()
	if current != source {
		return nfsWriteProbeAdmission{}, false
	}
	currentEpoch, ready := d.remote(source.session)
	if !ready || currentEpoch != epoch || !nfsWriteVerifierCurrent(generation) || d.offline() {
		return nfsWriteProbeAdmission{}, false
	}
	return nfsWriteProbeAdmission{nfsWriteProbeSource: source, epoch: epoch}, true
}

func (d nfsWriteProbeAdmissionDeps) stillCurrent(generation uint64, original nfsWriteProbeAdmission) bool {
	current, ok := d.capture(generation)
	return ok && current.nfsWriteProbeSource == original.nfsWriteProbeSource && current.epoch == original.epoch
}
