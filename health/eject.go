package health

import (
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
//   - The volume did not answer at the last look before it went away (a dead or
//     stuck server, "Disconnect" in the macOS dialog): macOS dropped it.
//   - The Mac slept since the last look: macOS dropped it at the wake-up.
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
}

// ejectNoticeAge: the UMNT request comes before the mount leaves the kernel's
// list, so a look between the two still finds the volume.
const ejectNoticeAge = 15 * time.Second

// sleptEnough is the shortest sleep that counts.
const sleptEnough = time.Second

// nfsPresence is what the last look at the mounted volume found. Guarded by the
// monitor's mu.
type nfsPresence struct {
	answered  bool // a mount was there and answered at the last look
	slept     time.Duration
	goodbye   time.Time // the last UMNT request
	ownDetach bool      // JuiceMount retired a dead mount
	told      bool      // the log says how it went away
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
	return []any{"goodbye", goodbye, "since_wake", wake, "last_sleep", slept, "answered_before", p.answered}
}

type absenceEvidence struct {
	answered, goodbye, slept, ownDetach bool
}

func (p nfsPresence) evidence(slept time.Duration) absenceEvidence {
	return absenceEvidence{answered: p.answered, ownDetach: p.ownDetach,
		goodbye: !p.goodbye.IsZero(), slept: slept-p.slept >= sleptEnough}
}

// ejected decides about a volume that is gone, and why.
func (e absenceEvidence) ejected() (bool, string) {
	switch {
	case e.ownDetach:
		return false, "JuiceMount ended a dead mount"
	case e.goodbye:
		return true, "somebody unmounted it"
	case !e.answered: // or it was not mounted yet
		return false, "it had stopped answering"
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
}

// NoteNFSGoodbye: the NFS client sent the UMNT request.
func (m *HealthMonitor) NoteNFSGoodbye() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.presence.goodbye = time.Now()
}

// nfsStaysEjected folds one look into the evidence. True: the volume is gone
// because somebody wants it so, and nothing may mount it.
func (m *HealthMonitor) nfsStaysEjected(st ComponentStatus) bool {
	now, slept := time.Now(), sleptSoFar()
	absent := !st.Healthy && st.Message == nfsMsgNotMounted
	m.mu.Lock()
	m.wake.look(now, slept)
	e := m.ejection
	if !absent {
		if !st.nfsObserverUnavailable { // else: not known whether it is there
			p := nfsPresence{answered: st.Healthy, slept: slept}
			if now.Sub(m.presence.goodbye) < ejectNoticeAge {
				p.goodbye = m.presence.goodbye
			}
			m.presence = p
		}
		m.mu.Unlock()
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
	ejected, why := evidence.ejected()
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
