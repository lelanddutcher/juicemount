package nfs

import (
	"errors"
	"os"
	"path/filepath"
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
		for _, link := range []string{"silent", "offline", "the file is elsewhere"} {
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
				case "offline":
					pin.SetOffline(true)
					defer pin.SetOffline(false)
					fallthrough
				case "silent":
					r.mu.Lock()
					r.silent = true
					r.mu.Unlock()
				}
				if _, err := v.writeThrough(handle, "OLD!"); writeAnswer(err) != want {
					t.Errorf("the write got %q, want %q", writeAnswer(err), want)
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
	if _, _, err := v.h.fromHandle(handle, metadata.WaitRead); err != nil {
		t.Errorf("a read got %v, want the file that has the name", err)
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
