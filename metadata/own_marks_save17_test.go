package metadata

import (
	"testing"
	"time"
)

// SAVE-17 unit proof: a metadata-only mtime mark (noteMtime / noteMtimeDone)
// uses the pre-seeded slice signature and NEVER lazily latches an unknown
// incoming slice signature as our own echo, while content upload marks
// (noteContent) keep latching the uploaded file's slice signature.
func TestOwnMarksUnitFixedSigNeverLatchesUnknown(t *testing.T) {
	var o ownMarks
	date := time.Unix(1700000000, 123)
	ours, theirs := sliceSig{1, 11}, sliceSig{2, 22}

	// Seeded with known prior slices: only ours matches.
	o.noteMtime(7, 100, date, ours)
	if !o.exact(7, 100, date, unknownSig) {
		t.Error("seeded mtime mark rejected unknownSig")
	}
	if o.exact(7, 100, date, theirs) {
		t.Error("seeded mtime mark accepted teammate slices")
	}
	if !o.exact(7, 100, date, ours) {
		t.Error("seeded mtime mark rejected our own slices")
	}
	// noteMtimeDone must not overwrite the pre-syscall seeded signature.
	o.noteMtimeDone(7, 100, date, time.Time{}, theirs)
	if o.exact(7, 100, date, theirs) {
		t.Error("noteMtimeDone overwrote pre-syscall signature with teammate slices")
	}
	if !o.exact(7, 100, date, ours) {
		t.Error("noteMtimeDone lost pre-syscall signature")
	}

	// Seeded with unknown prior slices: must NOT blindly latch incoming known slices.
	o.noteMtime(8, 100, date, unknownSig)
	if !o.exact(8, 100, date, unknownSig) {
		t.Error("unseeded mtime mark rejected unknownSig")
	}
	if o.exact(8, 100, date, theirs) {
		t.Error("unseeded mtime mark lazily latched teammate slices as own echo")
	}
	if o.exact(8, 100, date, theirs) {
		t.Error("unseeded mtime mark matched teammate slices on second call")
	}

	// Content upload mark (bytes changed): still latches our upload's slices and
	// rejects a subsequent teammate edit.
	o.noteContent(9, 100, date, date)
	if !o.exact(9, 100, date, ours) {
		t.Error("content mark rejected our upload slices")
	}
	if o.exact(9, 100, date, theirs) {
		t.Error("content mark accepted teammate slices after latching ours")
	}
}

// SAVE-17 probe: this Mac sets a file's mtime while a teammate makes a
// same-length edit with different slices under that mtime.
//   - When prior slice sig was known: 0 refreshes for our own echo, 1 refresh
//     for the teammate's change (even when the teammate's event arrives first).
//   - When prior slice sig was unknown: teammate's change still triggers 1
//     refresh (never swallowed by lazy latching), while slice-less reconcile
//     echoes and subsequent same-slice events cause 0 spurious refreshes.
func TestOwnMtimeDoesNotSwallowTeammateSameLengthEdit(t *testing.T) {
	date := time.Unix(1700000300, 456789)

	t.Run("prior_sig_known/own_echo_zero_refreshes", func(t *testing.T) {
		l := newSpanLab(t)
		l.push() // mirror now knows media.mov (4096 bytes) has slices=1
		*l.fired = nil
		lateBefore := attrPushLateCommits.Load()

		l.store.NoteOwnMtime("media.mov", 4096, date)
		if err := l.store.SetOwnMtime("media.mov", 42, date); err != nil {
			t.Fatal(err)
		}

		// Our own Setattr echo arrives with unchanged slices=1.
		l.set(date, date.Add(time.Second), 4096, 1)
		l.push()
		if got := l.reported(); !got.Equal(date) || l.hooks() != 0 || attrPushLateCommits.Load() != lateBefore {
			t.Fatalf("own Setattr echo caused spurious refresh: reported=%v (want %v) hooks=%d late=+%d",
				got, date, l.hooks(), attrPushLateCommits.Load()-lateBefore)
		}
	})

	t.Run("prior_sig_known/teammate_same_length_edit_first_triggers_refresh", func(t *testing.T) {
		l := newSpanLab(t)
		l.push() // mirror knows media.mov (4096 bytes) has slices=1
		*l.fired = nil
		lateBefore := attrPushLateCommits.Load()

		l.store.NoteOwnMtime("media.mov", 4096, date)
		if err := l.store.SetOwnMtime("media.mov", 42, date); err != nil {
			t.Fatal(err)
		}

		// First event under date carries teammate's same-length edit (slices=2).
		l.set(date, date.Add(2*time.Second), 4096, 2)
		l.push()
		if got := l.reported(); !got.After(date) || l.hooks() != 1 || attrPushLateCommits.Load() != lateBefore+1 {
			t.Fatalf("teammate same-length edit was swallowed: reported=%v (want > %v) hooks=%d late=+%d",
				got, date, l.hooks(), attrPushLateCommits.Load()-lateBefore)
		}
	})

	t.Run("prior_sig_known/teammate_edit_between_note_and_set", func(t *testing.T) {
		l := newSpanLab(t)
		l.push() // slices=1
		*l.fired = nil

		// Pre-syscall mark before Chtimes.
		l.store.NoteOwnMtime("media.mov", 4096, date)
		// Teammate edits with same length (slices=2) and our Chtimes stamps date;
		// push arrives before SetOwnMtime completes.
		l.set(date, date.Add(2*time.Second), 4096, 2)
		l.push()
		if l.hooks() != 1 {
			t.Fatalf("teammate edit before SetOwnMtime: hooks=%d, want 1", l.hooks())
		}
		// SetOwnMtime finishes after the push; must not latch slices=2 as ours.
		if err := l.store.SetOwnMtime("media.mov", 42, date); err != nil {
			t.Fatal(err)
		}
		l.set(date, date.Add(3*time.Second), 4096, 3)
		l.push()
		if l.hooks() != 2 {
			t.Fatalf("subsequent teammate edit after SetOwnMtime: hooks=%d, want 2", l.hooks())
		}
	})

	t.Run("prior_sig_unknown/teammate_same_length_edit_not_swallowed", func(t *testing.T) {
		l := newSpanLab(t) // reconcile only: attrObs has unknownSig
		*l.fired = nil
		lateBefore := attrPushLateCommits.Load()

		l.store.NoteOwnMtime("media.mov", 4096, date)
		if err := l.store.SetOwnMtime("media.mov", 42, date); err != nil {
			t.Fatal(err)
		}

		// Reconcile echo (unknownSig) causes 0 spurious refreshes.
		l.set(date, date.Add(time.Second), 4096, 1)
		l.reconcile()
		if got := l.reported(); !got.Equal(date) || l.hooks() != 0 {
			t.Fatalf("reconcile echo caused spurious refresh: reported=%v hooks=%d", got, l.hooks())
		}

		// Teammate's same-length edit arrives on attr push with slices=2:
		// must NOT be latched as our own echo -> triggers 1 refresh.
		l.set(date, date.Add(2*time.Second), 4096, 2)
		l.push()
		if got := l.reported(); !got.After(date) || l.hooks() != 1 || attrPushLateCommits.Load() != lateBefore+1 {
			t.Fatalf("teammate same-length edit (unknown prior sig) was swallowed: reported=%v (want > %v) hooks=%d late=+%d",
				got, date, l.hooks(), attrPushLateCommits.Load()-lateBefore)
		}

		// Follow-up chmod/ctime-only event with same slices=2 causes 0 spurious refreshes.
		reportedAfterTeammate := l.reported()
		l.set(date, date.Add(3*time.Second), 4096, 2)
		l.push()
		if got := l.reported(); !got.Equal(reportedAfterTeammate) || l.hooks() != 1 {
			t.Fatalf("same-slice ctime-only event caused spurious refresh: reported=%v hooks=%d", got, l.hooks())
		}
	})
}

// SAVE-17 review finding 1: cold files, freshly uploaded files, and files right
// after NoteOwnState (which clears attrObs.sig) must suppress our own Setattr
// echo when asKnown verified the file and SetOwnMtimeObserved recorded the
// post-Chtimes ctime, while still detecting teammate edits after Chtimes or
// between asKnown and Chtimes.
func TestOwnMtimeColdFileAndPostNoteOwnStateWithVerifiedCtime(t *testing.T) {
	date := time.Date(2019, 3, 4, 5, 6, 7, 89012345, time.UTC)

	t.Run("cold_file_verified_ctime", func(t *testing.T) {
		l := newSpanLab(t) // cold: attrObs.sig == unknownSig
		*l.fired = nil
		lateBefore := attrPushLateCommits.Load()
		ctime1 := time.Unix(1700000500, 111)

		pre := l.store.NoteOwnMtime("media.mov", 4096, date)
		if err := l.store.SetOwnMtimeObserved("media.mov", 42, date, ctime1, pre); err != nil {
			t.Fatal(err)
		}

		// Our own Setattr echo arrives on attr push with verified ctime1: 0 refreshes, date stays 2019.
		l.set(date, ctime1, 4096, 1)
		l.push()
		if got := l.reported(); !got.Equal(date) || l.hooks() != 0 || attrPushLateCommits.Load() != lateBefore {
			t.Fatalf("cold-file own Setattr echo caused spurious refresh: reported=%v (want %v) hooks=%d late=+%d",
				got, date, l.hooks(), attrPushLateCommits.Load()-lateBefore)
		}

		// Teammate edits same length after our Chtimes (new ctime2, slices=2): 1 refresh.
		l.set(date, ctime1.Add(time.Second), 4096, 2)
		l.push()
		if got := l.reported(); !got.After(date) || l.hooks() != 1 || attrPushLateCommits.Load() != lateBefore+1 {
			t.Fatalf("teammate edit after cold-file Chtimes was swallowed: reported=%v hooks=%d late=+%d",
				got, l.hooks(), attrPushLateCommits.Load()-lateBefore)
		}
	})

	t.Run("post_note_own_state_verified_ctime", func(t *testing.T) {
		l := newSpanLab(t)
		l.push() // warm: slices=1
		*l.fired = nil
		writeMtime := time.Unix(1700000100, 0)
		writeCtime := time.Unix(1700000100, 500)
		l.store.NoteOwnState("media.mov", 4096, OwnRun{
			Process: 1, ID: 7,
			Start: FileDates{writeMtime.UnixNano(), writeCtime.UnixNano()},
			End:   FileDates{writeMtime.UnixNano(), writeCtime.UnixNano()},
		})
		lateBefore := attrPushLateCommits.Load()
		chtimesCtime := time.Unix(1700000200, 777)

		pre := l.store.NoteOwnMtime("media.mov", 4096, date)
		if err := l.store.SetOwnMtimeObserved("media.mov", 42, date, chtimesCtime, pre); err != nil {
			t.Fatal(err)
		}
		l.set(date, chtimesCtime, 4096, 2)
		l.push()
		if got := l.reported(); !got.Equal(date) || l.hooks() != 0 || attrPushLateCommits.Load() != lateBefore {
			t.Fatalf("post-NoteOwnState own Setattr echo caused spurious refresh: reported=%v (want %v) hooks=%d late=+%d",
				got, date, l.hooks(), attrPushLateCommits.Load()-lateBefore)
		}
		// Teammate edit afterward still refreshes.
		l.set(date, chtimesCtime.Add(time.Second), 4096, 3)
		l.push()
		if l.hooks() != 1 || attrPushLateCommits.Load() != lateBefore+1 {
			t.Fatalf("teammate edit after post-NoteOwnState Chtimes was swallowed: hooks=%d late=+%d",
				l.hooks(), attrPushLateCommits.Load()-lateBefore)
		}
	})

	t.Run("warm_file_teammate_edit_between_asknown_and_chtimes", func(t *testing.T) {
		l := newSpanLab(t)
		l.push() // warm: slices=1
		*l.fired = nil
		lateBefore := attrPushLateCommits.Load()
		chtimesCtime := time.Unix(1700000300, 999)

		pre := l.store.NoteOwnMtime("media.mov", 4096, date)
		// Teammate edited between asKnown and Chtimes (slices changed 1 -> 2),
		// then our Chtimes stamped (date, chtimesCtime) on their bytes.
		if err := l.store.SetOwnMtimeObserved("media.mov", 42, date, chtimesCtime, pre); err != nil {
			t.Fatal(err)
		}
		l.set(date, chtimesCtime, 4096, 2)
		l.push()
		if got := l.reported(); !got.After(date) || l.hooks() != 1 || attrPushLateCommits.Load() != lateBefore+1 {
			t.Fatalf("teammate edit between asKnown and Chtimes was swallowed: reported=%v hooks=%d late=+%d",
				got, l.hooks(), attrPushLateCommits.Load()-lateBefore)
		}
	})
}

// SAVE-17 review finding 2: NoteOwnMtime must not clobber an in-flight content
// mark (NoteOwnContent) or NoteOwnState on the same (size, date).
func TestOwnMtimeDoesNotClobberInFlightContentOrStateMark(t *testing.T) {
	date := time.Unix(1700000400, 123456)

	t.Run("content_mark_preserved", func(t *testing.T) {
		l := newSpanLab(t)
		l.push() // pre-upload attrObs has slices=1
		*l.fired = nil
		lateBefore := attrPushLateCommits.Load()

		// Upload marks (4096, date) with NoteOwnContent (new bytes will have slices=2).
		l.store.NoteOwnContent("media.mov", 4096, date)
		// Concurrent NoteOwnMtime on same (4096, date) sees stale pre-upload slices=1.
		l.store.NoteOwnMtime("media.mov", 4096, date)
		if err := l.store.SetOwnMtime("media.mov", 42, date); err != nil {
			t.Fatal(err)
		}

		// Upload's own echo arrives with slices=2: must NOT be rejected by stale slices=1.
		l.set(date, date.Add(time.Second), 4096, 2)
		l.push()
		if got := l.reported(); !got.Equal(date) || l.hooks() != 0 || attrPushLateCommits.Load() != lateBefore {
			t.Fatalf("in-flight content mark was clobbered by NoteOwnMtime: reported=%v (want %v) hooks=%d late=+%d",
				got, date, l.hooks(), attrPushLateCommits.Load()-lateBefore)
		}
	})

	t.Run("state_mark_ctime_and_run_preserved", func(t *testing.T) {
		l := newSpanLab(t)
		ctime := date.Add(500 * time.Millisecond)
		run := OwnRun{
			Process: 2, ID: 9,
			Start: FileDates{date.UnixNano(), ctime.UnixNano()},
			End:   FileDates{date.UnixNano(), ctime.UnixNano()},
		}
		l.store.NoteOwnState("media.mov", 4096, run)
		l.store.NoteOwnMtime("media.mov", 4096, date)

		if !l.store.ownBytes(42, 4096, date, ctime, sliceSig{5, 5}) {
			t.Fatal("NoteOwnMtime clobbered NoteOwnState ctimeNS")
		}
		if w, ok := l.store.own.stateOf(42, 4096, date); !ok || w.run != run || w.ctimeNS != ctime.UnixNano() {
			t.Fatalf("NoteOwnMtime clobbered NoteOwnState run: got %+v (%v)", w, ok)
		}
	})
}

// SAVE-17 review finding 3: when macFUSE truncates got != requested mtime,
// SetOwnMtimeObserved must seed the new got slot from the pre-syscall snapshot
// (pre) rather than re-reading a post-race attrObs carrying teammate slices.
func TestOwnMtimeTruncatedGotUsesPreSyscallSig(t *testing.T) {
	l := newSpanLab(t)
	l.push() // pre-syscall attrObs has slices=1
	sig1 := l.store.attrObs.obs[42].sig
	if !sig1.known() {
		t.Fatal("expected known pre-syscall sig1")
	}

	requested := time.Unix(1700000500, 123456789)
	got := requested.Truncate(time.Microsecond) // simulates macFUSE sub-microsecond truncation
	pre := l.store.NoteOwnMtime("media.mov", 4096, requested)

	// Teammate edits same-length file (slices=2) and updates attrObs before
	// SetOwnMtimeObserved completes.
	l.set(time.Unix(1700000501, 0), time.Unix(1700000501, 500), 4096, 2)
	l.push()
	sig2 := l.store.attrObs.obs[42].sig
	if !sig2.known() || sig2 == sig1 {
		t.Fatalf("expected distinct sig2, got %+v vs %+v", sig2, sig1)
	}

	if err := l.store.SetOwnMtimeObserved("media.mov", 42, got, time.Time{}, pre); err != nil {
		t.Fatal(err)
	}

	// The new mark for truncated got MUST match pre-syscall sig1 and MUST NOT
	// adopt post-race teammate sig2.
	if l.store.ownBytes(42, 4096, got, got.Add(2*time.Second), sig2) {
		t.Fatal("truncated got mark adopted post-race teammate slices (sig2)")
	}
	if !l.store.ownBytes(42, 4096, got, got.Add(2*time.Second), sig1) {
		t.Fatal("truncated got mark rejected pre-syscall slices (sig1)")
	}
}
