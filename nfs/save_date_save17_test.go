package nfs

import (
	"bytes"
	"errors"
	"os"
	"sync/atomic"
	"testing"
	"time"
)

// TestSave17ColdFileOwnMtimeVsTeammateSameSizeSameMtime verifies that when a
// cold uploaded file (no prior slice signature observed yet) receives a local
// SETATTR mtime:
//   - if a teammate edited the file in-place with the exact same size and
//     nanosecond mtime before our Chtimes (advancing ctime past HeardUntil so
//     asKnown is false), setServerDate must NOT mark gotCtime as verified own
//     ctime, so the attr push detects the teammate's change and moves NFSMtime;
//   - if the file was genuinely unchanged before our Chtimes (asKnown is true),
//     setServerDate records the verified post-Chtimes ctime so our own echo
//     causes zero spurious refreshes.
func TestSave17ColdFileOwnMtimeVsTeammateSameSizeSameMtime(t *testing.T) {
	chosen := time.Date(2019, 3, 4, 5, 6, 7, 89012345, time.UTC)

	t.Run("teammate_same_size_same_mtime_before_chtimes", func(t *testing.T) {
		p := startPeerApp(t)
		defer p.stop()
		p.redis.mu.Lock()
		p.redis.slices = true
		p.redis.mu.Unlock()
		c := p.dial()
		c.t = t
		const name = "/clip.mov"
		(&oldHandleCase{T: t, p: p, c: c, name: name}).uploadedFile()

		h := p.srv.Handler()
		row := p.store.LookupByPath(name[1:])
		if row == nil {
			t.Fatalf("expected mirror row for %s", name)
		}
		if !h.asKnown(name[1:], row) {
			t.Fatalf("precondition: expected asKnown=true for freshly uploaded cold file %s", name)
		}

		origMtime := dateOnDisk(t, p.volume(name))
		// Advance clock past HeardUntil so the teammate's edit moves st.Ctim > HeardUntil.
		heard := h.store.HeardUntil(h.numberOnServer(row), time.Now())
		for time.Now().UnixNano() <= heard.UnixNano() {
			time.Sleep(time.Millisecond)
		}
		time.Sleep(5 * time.Millisecond)

		// Teammate edits the file in-place with different bytes, identical size,
		// and identical nanosecond mtime (e.g., rsync -t / cp -p / late commit).
		wantBytes := []byte{0xDE, 0xAD, 0xBE, 0xEF}
		f, err := os.OpenFile(p.volume(name), os.O_WRONLY, 0)
		if err != nil {
			t.Fatal(err)
		}
		_, werr := f.WriteAt(wantBytes, 16)
		if err := errors.Join(werr, f.Close(), os.Chtimes(p.volume(name), origMtime, origMtime)); err != nil {
			t.Fatal(err)
		}

		if h.asKnown(name[1:], row) {
			t.Fatalf("precondition: expected asKnown=false after teammate same-size same-mtime edit")
		}

		// Local Mac sets mtime on the file without knowing about the teammate's edit.
		fh := c.handleOf(t, name)
		if err := c.setAttr(fh, dateAttr(chosen.UnixNano())); err != nil {
			t.Fatal(err)
		}

		// Deliver attr push; the teammate's bytes must NOT be swallowed as our own echo.
		var reads atomic.Int32
		p.redis.mu.Lock()
		p.redis.late = func(cmd, _ string) {
			if cmd == "LINDEX" {
				reads.Add(1)
			}
		}
		p.redis.mu.Unlock()
		untilTrue(t, "attr push processes teammate edit", func() bool {
			p.redis.changed("i", name)
			time.Sleep(50 * time.Millisecond)
			return reads.Load() >= 2
		})

		gotDate, err := c.date(name)
		if err != nil {
			t.Fatal(err)
		}
		if gotDate == chosen.UnixNano() {
			t.Fatalf("teammate's same-size same-mtime edit before Chtimes was swallowed: NFSMtime stayed at chosen (%d)", gotDate)
		}
		gotBytes, err := c.readAt(c.handleOf(t, name), 16, uint32(len(wantBytes)))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(gotBytes, wantBytes) {
			t.Fatalf("READ after refresh returned %x, want teammate bytes %x", gotBytes, wantBytes)
		}
	})

	t.Run("clean_cold_file_own_chtimes_not_spurious", func(t *testing.T) {
		p := startPeerApp(t)
		defer p.stop()
		p.redis.mu.Lock()
		p.redis.slices = true
		p.redis.mu.Unlock()
		c := p.dial()
		c.t = t
		const name = "/clean.mov"
		(&oldHandleCase{T: t, p: p, c: c, name: name}).uploadedFile()

		h := p.srv.Handler()
		row := p.store.LookupByPath(name[1:])
		if row == nil {
			t.Fatalf("expected mirror row for %s", name)
		}
		if !h.asKnown(name[1:], row) {
			t.Fatalf("precondition: expected asKnown=true for freshly uploaded cold file %s", name)
		}

		fh := c.handleOf(t, name)
		if err := c.setAttr(fh, dateAttr(chosen.UnixNano())); err != nil {
			t.Fatal(err)
		}

		var reads atomic.Int32
		p.redis.mu.Lock()
		p.redis.late = func(cmd, _ string) {
			if cmd == "LINDEX" {
				reads.Add(1)
			}
		}
		p.redis.mu.Unlock()
		untilTrue(t, "own chtimes attr push processed", func() bool {
			p.redis.changed("i", name)
			time.Sleep(50 * time.Millisecond)
			return reads.Load() >= 2
		})

		gotDate, err := c.date(name)
		if err != nil {
			t.Fatal(err)
		}
		if gotDate != chosen.UnixNano() {
			t.Fatalf("own Chtimes echo on clean cold file caused spurious refresh: date moved by %d ns", gotDate-chosen.UnixNano())
		}
	})
}
