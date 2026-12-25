package health

import (
	"context"
	"time"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
)

// The volume can go away while the service is healthy. Then either somebody
// ejected it in Finder (or with umount) and wants it gone, or macOS dropped the
// mount and the person wants it back. Only the second case may mount again by
// itself. The two are told apart by what the service itself saw:
//
//   - JuiceMount unmounted it (to replace a dead mount): mount again.
//   - The NFS client said goodbye (the UMNT request): an ordinary unmount, which
//     somebody asked for. macOS does not send it for a mount that it drops or
//     that is force-ejected.
//   - macOS asked before the unmount (internal/ejectwatch): Finder and diskutil do
//     that, also for a volume that no longer answers. Somebody asked for it.
//   - The volume did not answer at the last look before it went away (a dead or
//     stuck server, "Disconnect" in the macOS dialog): macOS dropped it.
//   - The Mac slept since the last look: macOS dropped it at the wake-up.
//   - This service stood still since the last look (it was suspended, or the Mac
//     had no time for it), so that look proves nothing. macOS drops a volume that
//     got no answer for some minutes (deadTimeout in internal/serve). The goodbye
//     of an ordinary unmount has a connection of its own and waits in the socket
//     until the service goes on, so that eject still counts. A forced eject in
//     that time cannot be told from a drop: the volume comes back once.
//   - Everything else is an eject, also when it is not certain (a forced eject of
//     a volume that answered).
//
// A crash of the service is not here: a new service has seen no mount, and its
// start-up recovery brings the volume back (bridge/serving_recovery.go).

// NFSEjection holds the person's wish. The bridge owns it, because it also
// lives in a file and ends with the next mount.
type NFSEjection interface {
	// Held: JuiceMount still counts on the mount. It is false while one of our
	// own steps ends the volume, and when no mount was made.
	Held() bool
	Ejected() bool
	Eject(why string)
	// Listed: whether the mount is in the kernel's list. macOS takes it out when an
	// unmount begins, and the unmount may still wait for an answer of ours.
	Listed(bool)
	// Kernel is the kernel's own word about our mount. known: it has the mount and
	// has not given it up. For a mount that has left the list this means that its
	// unmount still runs; macOS can refuse it at the end, and then the mount is back.
	// silent: the server has stopped answering.
	Kernel() (known, silent bool)
	// Waits: a WRITE waits for room in the local buffer. An unmount waits for it.
	Waits() bool
}

// ejectNoticeAge: the UMNT request comes before the mount leaves the kernel's
// list, so a look between the two still finds the volume.
const ejectNoticeAge = 15 * time.Second

// unmountLooks lie between two looks at the kernel's list while a WRITE waits.
// umount(8) does not ask anybody before it begins.
var unmountLooks = 2 * time.Second

// sleptEnough is the shortest sleep that counts.
const sleptEnough = time.Second

// stoodStillAfter is the time without a look after which the last look proves
// nothing. Looks begin every 10 s, and the time that the Mac slept does not count.
const stoodStillAfter = 30 * time.Second

// goodbyeWait: a service that goes on again may look at the volume before it has
// read the goodbye that waits in its socket.
var goodbyeWait = time.Second

// nfsPresence is what the last look at the mounted volume found. Guarded by the
// monitor's mu.
type nfsPresence struct {
	answered  bool // a mount was there and answered at the last look
	slept     time.Duration
	goodbye   time.Time     // the last UMNT request
	asked     time.Time     // macOS asked whether somebody may eject the volume
	ownDetach bool          // JuiceMount retired a dead mount
	stood     time.Duration // no look for this long since; 0: the looks went on
	told      bool          // the log says how it went away
}

// wakeWatch remembers the last wake-up that a look noticed, for the log only. A
// mount that macOS drops some time after the wake-up looks like an eject here;
// the log line must tell the two apart afterwards. Guarded by the monitor's mu.
type wakeWatch struct {
	known  bool
	slept  time.Duration // at the last look
	noted  time.Time
	length time.Duration
}

func (w *wakeWatch) look(now time.Time, slept time.Duration) {
	if w.known && slept-w.slept >= sleptEnough {
		w.noted, w.length = now, slept-w.slept
	}
	w.known, w.slept = true, slept
}

// traces is what the log says beside the reason. The Mac woke up at most one
// look (10 s) before since_wake.
func (w wakeWatch) traces(now time.Time, p nfsPresence) []any {
	wake, slept, goodbye := "no sleep seen", "0s", "no"
	if !w.noted.IsZero() {
		wake, slept = now.Sub(w.noted).Round(time.Second).String(), w.length.Round(time.Second).String()
	}
	if !p.goodbye.IsZero() {
		goodbye = now.Sub(p.goodbye).Round(time.Second).String() + " ago"
	}
	return []any{"stood_still", p.stood.Round(time.Second).String(), "goodbye", goodbye, "since_wake", wake, "last_sleep", slept, "answered_before", p.answered}
}

type absenceEvidence struct {
	answered, goodbye, asked, slept, ownDetach, stoodStill bool
}

func (p nfsPresence) evidence(slept time.Duration) absenceEvidence {
	return absenceEvidence{answered: p.answered, ownDetach: p.ownDetach, stoodStill: p.stood > 0,
		goodbye: !p.goodbye.IsZero(), asked: !p.asked.IsZero(), slept: slept-p.slept >= sleptEnough}
}

// ejected decides about a volume that is gone, and why.
func (e absenceEvidence) ejected() (bool, string) {
	switch {
	case e.ownDetach:
		return false, "JuiceMount ended a dead mount"
	case e.goodbye:
		return true, "somebody unmounted it"
	case e.asked:
		return true, "somebody ejected it"
	case !e.answered: // or it was not mounted yet
		return false, "it had stopped answering"
	case e.stoodStill:
		return false, "JuiceMount's service stood still"
	case e.slept:
		return false, "the Mac slept"
	}
	return true, "it went away while it answered"
}

// SetNFSEjection wires the person's wish. Without it nothing counts as ejected.
func (m *HealthMonitor) SetNFSEjection(e NFSEjection) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.ejection = e
}

// NoteNFSMounted: a mount has just succeeded. It is there before the next look.
func (m *HealthMonitor) NoteNFSMounted() {
	slept := sleptSoFar()
	m.mu.Lock()
	defer m.mu.Unlock()
	m.presence = nfsPresence{answered: true, slept: slept}
	m.lookedAt = awakeSoFar()
}

// NoteNFSGoodbye: the NFS client sent the UMNT request.
func (m *HealthMonitor) NoteNFSGoodbye() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.presence.goodbye = time.Now()
}

// NFSSaidGoodbye reports that the NFS client sent the UMNT request for the mount that is
// there, or was last. Only an ordinary unmount does, and macOS refuses that one while a
// file is open.
func (m *HealthMonitor) NFSSaidGoodbye() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return !m.presence.goodbye.IsZero()
}

// ForgetNFSGoodbye: a goodbye that was heard by the time `heard` was not of our mount. A
// second mount of the same export (made by hand) sends one too when it is unmounted.
func (m *HealthMonitor) ForgetNFSGoodbye(heard time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.presence.goodbye.After(heard) {
		m.presence.goodbye = time.Time{}
	}
}

// NoteNFSEjectAsked: somebody ejects the volume, and macOS is about to unmount it.
func (m *HealthMonitor) NoteNFSEjectAsked() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.presence.asked = time.Now()
}

// watchForUnmount ends the wait of a WRITE for an unmount that asked nobody. The
// ordinary look comes every 10 s, and later when the servers are silent.
func (m *HealthMonitor) watchForUnmount(ctx context.Context) {
	ticker := time.NewTicker(unmountLooks)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		m.mu.Lock()
		e, point := m.ejection, m.cfg.NFSMountPoint
		m.mu.Unlock()
		if e == nil || point == "" || !e.Waits() || !e.Held() {
			continue
		}
		if mounted, err := nfsListed(point, NFSStatTimeout); err == nil && !mounted && e.Held() {
			e.Listed(false)
		}
	}
}

// nfsListed is mountTableHas (a test seam).
var nfsListed = mountTableHas

// noteNFSLook sees when this process stood still, between two looks or inside
// one. It runs for every look, also while the remounts are paused.
func (m *HealthMonitor) noteNFSLook(st ComponentStatus) {
	now := awakeSoFar()
	began := st.began
	if began == 0 {
		began = now
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	gap := now - began
	if m.lookedAt > 0 {
		gap = max(gap, began-m.lookedAt)
	}
	if gap > stoodStillAfter {
		m.presence.stood = gap
	}
	m.lookedAt = began // so a verdict from before a stop counts as old at the next look
}

// nfsStaysEjected folds one look into the evidence. True: the volume is gone
// because somebody wants it so, and nothing may mount it.
func (m *HealthMonitor) nfsStaysEjected(st ComponentStatus) bool {
	now, slept := time.Now(), sleptSoFar()
	absent := !st.Healthy && st.Message == nfsMsgNotMounted
	m.mu.Lock()
	e := m.ejection
	m.mu.Unlock()
	answered := st.Healthy
	if answered && e != nil && e.Held() {
		// macOS answers a stat of the mount point from its cache while the server is
		// silent. The kernel knows better.
		_, silent := e.Kernel()
		answered = !silent
	}
	m.mu.Lock()
	m.wake.look(now, slept)
	if !absent {
		soon := false                   // the unmount can still begin
		if !st.nfsObserverUnavailable { // else: not known whether it is there
			p := nfsPresence{answered: answered, slept: slept}
			if now.Sub(m.presence.goodbye) < ejectNoticeAge {
				p.goodbye = m.presence.goodbye
			}
			// Other programs are asked too, and an unmount can begin only then.
			if soon = now.Sub(m.presence.asked) < ejectNoticeAge; soon {
				p.asked = m.presence.asked
			}
			m.presence = p
		}
		m.mu.Unlock()
		if e != nil && !st.nfsObserverUnavailable && !soon {
			e.Listed(true)
		}
		return false
	}
	evidence, traces, told := m.presence.evidence(slept), m.wake.traces(now, m.presence), m.presence.told
	m.mu.Unlock()
	if e == nil {
		return false
	}
	if e.Ejected() {
		return true
	}
	if !e.Held() {
		return false
	}
	e.Listed(false)
	if known, _ := e.Kernel(); known {
		return true // no decision yet, and no mount over it
	}
	if st.nfsWentSilent {
		m.mu.Lock()
		m.presence.answered = false
		evidence, traces = m.presence.evidence(slept), m.wake.traces(now, m.presence)
		m.mu.Unlock()
	}
	ejected, why := evidence.ejected()
	if !ejected && evidence.stoodStill && !told {
		time.Sleep(goodbyeWait)
		m.mu.Lock()
		evidence, traces = m.presence.evidence(slept), m.wake.traces(time.Now(), m.presence)
		m.mu.Unlock()
		ejected, why = evidence.ejected()
	}
	if !ejected {
		if !told {
			jmlog.Info("the volume is gone, but nobody ejected it", append([]any{"why", why}, traces...)...)
			m.mu.Lock()
			m.presence.told = true
			m.mu.Unlock()
		}
		return false
	}
	jmlog.Info("the volume was ejected; it stays away until Mount Now, the next start of the app or a login", append([]any{"why", why}, traces...)...)
	e.Eject(why)
	return true
}
