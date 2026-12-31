package nfs

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
	"github.com/lelanddutcher/juicemount/metadata"
)

func writeAnswer(err error) string {
	var status *nfslib.NFSStatusError
	switch {
	case err == nil:
		return "written"
	case errors.As(err, &status) && status.NFSStatus == nfslib.NFSStatusStale:
		return "stale"
	case errors.Is(err, errBackendBlip) || errors.Is(err, errFUSETimeout):
		return "try later"
	}
	return err.Error()
}

// This Mac took the name of a file away itself, while an application holds the
// file open. A write of that application is refused at once with "stale", also
// while Redis does not answer. When Redis answers that the file is elsewhere, a
// teammate had renamed it before, and the write follows it.
func TestWriteOfAFileThisMacReplaced(t *testing.T) {
	const theirs = "our new save"
	for _, how := range []string{"rename over it", "remove, and another file"} {
		for _, link := range []string{"silent", "offline", "no answer at all", "offline, no answer at all", "the file is elsewhere"} {
			t.Run(how+", "+link, func(t *testing.T) {
				v := newPeerVolume(t)
				shortWait(t, 300*time.Millisecond)
				old := v.write("a.mov", []byte("first version"))
				v.write("b.mov", []byte(theirs))
				v.mirror("a.mov")
				v.mirror("b.mov")
				r := v.redis()
				handle := v.h.ToHandle(v.fs, []string{"a.mov"})
				if link == "the file is elsewhere" {
					if err := os.Link(filepath.Join(v.root, "a.mov"), filepath.Join(v.root, "c.mov")); err != nil {
						t.Fatal(err)
					}
					r.file(old, 1)
				}
				if how == "rename over it" {
					if err := v.fs.Rename("b.mov", "a.mov"); err != nil {
						t.Fatal(err)
					}
				} else {
					if err := v.fs.Remove("a.mov"); err != nil {
						t.Fatal(err)
					}
					// Not a new file: the test's folder can use the number again.
					if err := v.fs.Rename("b.mov", "a.mov"); err != nil {
						t.Fatal(err)
					}
				}
				want := "stale"
				switch link {
				case "the file is elsewhere":
					want = "try later" // the mirror has not heard of the other name
				case "offline", "offline, no answer at all":
					pin.SetOffline(true)
					defer pin.SetOffline(false)
				}
				if link != "the file is elsewhere" {
					r.mu.Lock()
					r.silent = true
					if strings.HasSuffix(link, "no answer at all") {
						r.slow = 2 * time.Second // past the limit of the write
					}
					r.mu.Unlock()
				}
				start := time.Now()
				if _, err := v.writeThrough(handle, "OLD!"); writeAnswer(err) != want {
					t.Errorf("the write got %q after %v, want %q", writeAnswer(err), time.Since(start), want)
				}
				if body, _ := os.ReadFile(filepath.Join(v.root, "a.mov")); string(body) != theirs {
					t.Errorf("the new file holds %q", body)
				}
			})
		}
	}
}

// Nobody can tell where the file of a handle is: Redis does not answer. The
// writes get "try later" for a minute and then an end, also when an application
// reads through the handle in between.
func TestWriteOfAnUnknownFileEnds(t *testing.T) {
	v := newPeerVolume(t)
	shortWait(t, 100*time.Millisecond)
	v.write("a.mov", []byte("first version"))
	v.mirror("a.mov")
	r := v.redis()
	handle := v.h.ToHandle(v.fs, []string{"a.mov"})
	v.replace("a.mov", []byte("TEAMMATE DATA"))
	v.mirror("a.mov")
	r.mu.Lock()
	r.silent = true
	r.mu.Unlock()
	if _, err := v.writeThrough(handle, "OLD!"); writeAnswer(err) != "try later" {
		t.Fatalf("the first write got %q", writeAnswer(err))
	}
	if _, _, err := v.h.fromHandle(handle, metadata.WaitRead); !errors.Is(err, errBackendBlip) {
		t.Errorf("a read got %v, want the retryable status", err)
	}
	v.h.settling.mu.Lock()
	for _, f := range v.h.settling.files {
		f.started = f.started.Add(-2 * settleGiveUp)
	}
	v.h.settling.mu.Unlock()
	if _, err := v.writeThrough(handle, "OLD!"); writeAnswer(err) != "stale" {
		t.Errorf("after the limit the write got %q, want an end", writeAnswer(err))
	}
	if body, _ := os.ReadFile(filepath.Join(v.root, "a.mov")); string(body) != "TEAMMATE DATA" {
		t.Errorf("the teammate's file holds %q", body)
	}
}

// What says that a file is gone is remembered while Redis does not answer. And
// it is remembered only of a file that is gone.
func TestWhichFilesAreKnownToBeGone(t *testing.T) {
	setup := func(t *testing.T) (v *peerVolume, r *dirRedis, inode uint64, handle []byte) {
		v = newPeerVolume(t)
		shortWait(t, 100*time.Millisecond)
		inode = v.write("a.mov", []byte("first version"))
		v.mirror("a.mov")
		return v, v.redis(), inode, v.h.ToHandle(v.fs, []string{"a.mov"})
	}
	t.Run("Redis said it", func(t *testing.T) {
		v, r, _, handle := setup(t)
		v.replace("a.mov", []byte("TEAMMATE DATA"))
		v.mirror("a.mov")
		for _, silent := range []bool{false, true} {
			r.mu.Lock()
			r.silent = silent
			r.mu.Unlock()
			if _, err := v.writeThrough(handle, "OLD!"); writeAnswer(err) != "stale" {
				t.Errorf("Redis silent %v: the write got %q, want stale", silent, writeAnswer(err))
			}
		}
	})
	t.Run("another name of the file", func(t *testing.T) {
		v, r, inode, _ := setup(t)
		r.set(1, map[string]uint64{"a.mov": inode, "b.mov": inode})
		if err := os.Link(filepath.Join(v.root, "a.mov"), filepath.Join(v.root, "b.mov")); err != nil {
			t.Fatal(err)
		}
		if v.h.ToHandle(v.fs, []string{"b.mov"}) == nil {
			t.Fatal("precondition: the second name is listed")
		}
		if err := v.fs.Rename("b.mov", "a.mov"); err != nil {
			t.Fatal(err)
		}
		if v.h.endedInodes.has(inode) {
			t.Error("a rename over another name of the same file ended the file")
		}
	})
	t.Run("the former version has another name", func(t *testing.T) {
		v, r, inode, _ := setup(t)
		r.set(1, map[string]uint64{"a_v1.mov": inode})
		mine := metadata.MakeEntry("a.mov", false, 10, time.Now(), inode)
		mine.LocalOnly = true
		if err := v.h.store.Insert(mine); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(filepath.Join(v.root, "a.mov"), filepath.Join(v.root, "a_v1.mov")); err != nil {
			t.Fatal(err)
		}
		if v.h.ToHandle(v.fs, []string{"a_v1.mov"}) == nil {
			t.Fatal("precondition: the former version is listed")
		}
		v.write("b.mov", []byte("our next save"))
		v.mirror("b.mov")
		if err := v.fs.Rename("b.mov", "a.mov"); err != nil {
			t.Fatal(err)
		}
		if v.h.endedInodes.has(inode) {
			t.Error("our rename over our own save ended the version that a teammate renamed")
		}
	})
}

// Redis is far away: one answer takes longer than what is left of the wait. The
// try gets the time for one round trip, so the write learns that its file is gone.
func TestWriteLearnsFromAFarRedis(t *testing.T) {
	v := newPeerVolume(t)
	shortWait(t, 50*time.Millisecond)
	v.write("a.mov", []byte("first version"))
	v.mirror("a.mov")
	r := v.redis()
	handle := v.h.ToHandle(v.fs, []string{"a.mov"})
	v.replace("a.mov", []byte("TEAMMATE DATA"))
	v.mirror("a.mov")
	r.mu.Lock()
	r.slow = 250 * time.Millisecond
	r.mu.Unlock()
	if _, err := v.writeThrough(handle, "OLD!"); writeAnswer(err) != "stale" {
		t.Errorf("the write got %q, want stale", writeAnswer(err))
	}
}
