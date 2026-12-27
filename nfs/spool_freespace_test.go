package nfs

import (
	"testing"
	"time"
)

// seedDiskAvail pins the sampled ceiling as if free disk were `avail` at this
// instant. avail < 0 means "Statfs failed".
//
// It CALLS refreshCeiling's own headroom function rather than restating the
// arithmetic (which is how a helper silently stops matching the code it stands
// in for). The zero-valued cacheReclaimInputs means "nothing known about the
// JuiceFS cache", which is precisely the historical `avail - floor` — so these
// tests stay deterministic and independent of the host's real block cache.
func seedDiskAvail(s *SpoolStore, avail int64) {
	if avail < 0 {
		s.capCeiling.Store(-1)
		s.diskAvailAt.Store(time.Now().UnixNano())
		return
	}
	ceiling := s.used.Load() + spoolHeadroomBytes(avail, cacheReclaimInputs{})
	if ceiling < minClampedCeiling {
		ceiling = minClampedCeiling
	}
	s.capCeiling.Store(ceiling)
	s.diskAvailAt.Store(time.Now().UnixNano())
}

const gib = int64(1) << 30

// newFixedCapSpool builds a store whose CONFIGURED capacity is exactly `cap`,
// independent of the machine's real free disk.
//
// NewSpoolStore clamps the requested capacity against a live statfs at
// construction, so a test that passes `200*gib` gets whatever the host happens
// to have free minus the 20 GiB floor. That made these tests
// environment-dependent: they passed on a roomy machine and FAILED on a
// nearly-full one — i.e. on exactly the machine the feature exists for. Pin the
// field directly so the arithmetic under test is the only variable.
func newFixedCapSpool(t *testing.T, capacity int64) *SpoolStore {
	t.Helper()
	s := newTestSpoolStore(t, capacity)
	s.capacity = capacity
	return s
}

// The founder's incident (2026-08-03): copying to the volume while local disk is
// low stalls instead of failing. Root cause — NewSpoolStore clamps capacity to
// free disk ONCE, so the budget goes stale as the disk fills underneath it, and
// admission keeps saying yes until the DISK (not the budget) runs out. Because a
// full spool is designed to stall for backpressure, that produced an unbounded
// hang rather than an ENOSPC.
func TestEffectiveCapacity_TracksFreeDiskAfterConstruction(t *testing.T) {
	// NewSpoolStore applies its OWN construction-time clamp against the real
	// disk, so read back what it actually stored rather than assuming our
	// literal survived — the whole point of this fix is that the stored value
	// is a snapshot.
	const want200 = 200 * gib
	s := newFixedCapSpool(t, want200)
	configured := s.ConfiguredCapacity()
	if configured != want200 {
		t.Fatalf("configured cap = %d, want the pinned %d", configured, want200)
	}

	t.Run("plenty of disk keeps the configured cap", func(t *testing.T) {
		seedDiskAvail(s, 900*gib)
		if got := s.effectiveCapacity(); got != configured {
			t.Errorf("got %d GiB, want the configured %d GiB", got>>30, configured>>30)
		}
	})

	t.Run("shrinking disk clamps below the configured cap", func(t *testing.T) {
		// 50 GiB free, 20 GiB floor -> only 30 GiB may still be consumed.
		s.used.Store(5 * gib)
		seedDiskAvail(s, 50*gib)
		want := 5*gib + (50*gib - SpoolFreeFloorBytes)
		if got := s.effectiveCapacity(); got != want {
			t.Errorf("got %d GiB, want %d GiB (used + headroom above the floor)", got>>30, want>>30)
		}
		if s.effectiveCapacity() >= configured {
			t.Error("a nearly-full disk must NOT still report the configured capacity — that is the bug")
		}
	})

	t.Run("at the preferred floor a bounded working window remains", func(t *testing.T) {
		s.used.Store(12 * gib)
		seedDiskAvail(s, SpoolFreeFloorBytes)
		if got, want := s.effectiveCapacity(), 12*gib+spoolLowDiskWorkingSetBytes; got != want {
			t.Errorf("got %d, want %d (used + bounded low-disk working window)", got, want)
		}
	})

	t.Run("at the hard floor there is zero headroom, so admission stops", func(t *testing.T) {
		s.used.Store(12 * gib)
		seedDiskAvail(s, SpoolHardFreeFloorBytes)
		if got, want := s.effectiveCapacity(), 12*gib; got != want {
			t.Errorf("got %d, want %d (== used: hard OS floor forbids new bytes)", got, want)
		}
	})

	t.Run("below the floor never goes negative", func(t *testing.T) {
		s.used.Store(3 * gib)
		seedDiskAvail(s, 1*gib) // already past the floor
		if got, want := s.effectiveCapacity(), 3*gib; got != want {
			t.Errorf("got %d, want %d — headroom must clamp at zero, not go negative", got, want)
		}
	})

	t.Run("unreadable statfs fails OPEN, not closed", func(t *testing.T) {
		s.used.Store(1 * gib)
		seedDiskAvail(s, -1) // Statfs never succeeded
		if got := s.effectiveCapacity(); got != configured {
			t.Errorf("got %d, want the configured cap — an unreadable statfs is not a full disk", got)
		}
	})
}

// The exact shape measured during the incident: a configured capacity that,
// added to the free-disk floor, already exceeded the disk.
func TestEffectiveCapacity_IncidentShape(t *testing.T) {
	s := newFixedCapSpool(t, 37*gib) // what /spool actually reported
	configured := s.ConfiguredCapacity()
	s.used.Store(0)
	seedDiskAvail(s, 50*gib) // what the volume actually had free

	got := s.effectiveCapacity()
	if got >= configured {
		t.Fatalf("effective %d GiB >= configured %d GiB: the budget still over-commits the disk", got>>30, configured>>30)
	}
	if want := 50*gib - SpoolFreeFloorBytes; got != want {
		t.Errorf("effective = %d GiB, want %d GiB (free minus the floor)", got>>30, want>>30)
	}
}

// Unlimited (capacity 0) stays truly unlimited — a deliberate scope limit.
// "total=0 means unlimited" is the documented /spool contract that consumers
// branch on, and production never runs unlimited (AutoSpoolCapacity always
// yields a positive cap), so the incident cannot occur there. Disk-clamping it
// would change a public contract to fix a case that does not arise.
func TestEffectiveCapacity_UnlimitedStaysUnlimited(t *testing.T) {
	s := newTestSpoolStore(t, 0)

	seedDiskAvail(s, -1)
	if got := s.effectiveCapacity(); got != 0 {
		t.Errorf("unknown disk: got %d, want 0 (unlimited)", got)
	}

	// Even with a nearly-full disk, unlimited stays unlimited.
	s.used.Store(2 * gib)
	seedDiskAvail(s, 1*gib)
	if got := s.effectiveCapacity(); got != 0 {
		t.Errorf("low disk: got %d, want 0 — see the SCOPE LIMIT note in effectiveCapacity", got)
	}
}

// Capacity() must report the enforced budget, not the startup snapshot, so the
// UI and /spool don't advertise headroom that admission will refuse.
func TestCapacityReportsEffectiveNotConfigured(t *testing.T) {
	s := newFixedCapSpool(t, 400*gib)
	configured := s.ConfiguredCapacity()
	s.used.Store(1 * gib)
	seedDiskAvail(s, 30*gib)

	used, total := s.Capacity()
	if used != 1*gib {
		t.Errorf("used = %d, want %d", used, 1*gib)
	}
	if total >= configured {
		t.Errorf("Capacity total = %d GiB, still the configured snapshot", total>>30)
	}
	if s.ConfiguredCapacity() != configured {
		t.Errorf("ConfiguredCapacity must be stable, got %d want %d", s.ConfiguredCapacity(), configured)
	}
}

// The sample must be cached: admission runs per write, and Statfs-per-write on a
// large copy is exactly the kind of syscall amplification this codebase bans on
// hot paths.
func TestCachedCeiling_IsCachedWithinTTL(t *testing.T) {
	s := newTestSpoolStore(t, 100*gib)

	seedDiskAvail(s, 42*gib)
	at := s.diskAvailAt.Load()
	want := s.capCeiling.Load()
	for i := 0; i < 50; i++ {
		if v, ok := s.cachedCeiling(); !ok || v != want {
			t.Fatalf("call %d: got (%d,%v), want the cached ceiling %d", i, v, ok, want)
		}
	}
	if s.diskAvailAt.Load() != at {
		t.Error("cache was re-sampled inside the TTL — admission would Statfs per write")
	}

	// Expiring the stamp must allow a real resample (value will be the real
	// disk, so only assert that the timestamp moved).
	s.diskAvailAt.Store(time.Now().Add(-2 * diskAvailTTL).UnixNano())
	if _, ok := s.cachedCeiling(); !ok {
		t.Skip("Statfs unavailable in this environment")
	}
	if s.diskAvailAt.Load() == at {
		t.Error("cache did not resample after the TTL expired")
	}
}

// CRITICAL regression (2026-08-03 review, defect 1). The first version derived
// the ceiling from the LIVE `used` on every check, so `cur+delta > used+headroom`
// reduced to `delta > headroom` per call and cumulative admission inside one
// sample window was unbounded. The reviewer's reproduction: six 9 GiB
// reservations all cleared a 10 GiB headroom, driving used to 54 GiB.
//
// The ceiling must be pinned to a `used` snapshot taken with the disk reading,
// so a window admits at most `headroom` in TOTAL.
func TestTryReserveCapacity_CumulativeAdmissionIsBoundedWithinOneSample(t *testing.T) {
	s := newFixedCapSpool(t, 200*gib)
	s.used.Store(0)
	seedDiskAvail(s, 30*gib) // headroom = 10 GiB, pinned for this window

	var admitted int64
	for i := 0; i < 6; i++ {
		if s.tryReserveCapacity(9 * gib) {
			admitted += 9 * gib
		}
	}
	if headroom := 30*gib - SpoolFreeFloorBytes; admitted > headroom {
		t.Errorf("admitted %d GiB against %d GiB of headroom — the ceiling is chasing `used` again",
			admitted>>30, headroom>>30)
	}
	if admitted == 0 {
		t.Error("admitted nothing; the clamp is now too strict to accept a fitting write")
	}
}

// CRITICAL regression (2026-08-03 review, defect 2). Every admission gate spells
// "unlimited" as `ec <= 0`. A legitimately-computed ceiling of exactly zero —
// spool EMPTY and disk at/under the floor, the resting state of a chronically
// low-disk machine — collided with that sentinel and re-opened admission with no
// cap at all, at the worst possible moment.
func TestEffectiveCapacity_ZeroCeilingDoesNotReadAsUnlimited(t *testing.T) {
	s := newFixedCapSpool(t, 100*gib)
	s.used.Store(0)                           // empty spool
	seedDiskAvail(s, SpoolHardFreeFloorBytes) // exactly at hard floor -> headroom 0

	ec := s.effectiveCapacity()
	if ec <= 0 {
		t.Fatalf("effectiveCapacity()=%d reads as the 'unlimited' sentinel at the hard floor", ec)
	}
	if s.tryReserveCapacity(50 * gib) {
		t.Error("admitted 50 GiB with an empty spool on a floor-constrained disk — sentinel collision is back")
	}
}
