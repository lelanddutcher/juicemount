package nfs

import (
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/metadata"
)

// FILES-7 end-to-end: a file saved on this Mac finishes uploading, and a peer
// deletes it right after it lands on the server (before any folder listing has
// seen the file on Redis, so its mirror row still carries LocalOnly=true). The
// peer delete must win and leave no ghost file in the mirror or NFS listings.
func TestPeerDeleteRightAfterUploadLeavesNoGhost(t *testing.T) {
	for _, timing := range []string{"during_bookkeeping", "after_completion_before_listing"} {
		t.Run(timing, func(t *testing.T) {
			p := startPeerApp(t)
			defer p.stop()
			c := p.dial()

			// Seed folder "in" on the volume and wait for the mirror to learn it.
			if err := os.MkdirAll(p.volume("in"), 0o755); err != nil {
				t.Fatal(err)
			}
			p.redis.changed("d", "/")
			if !pollUntil(t, 10*time.Second, func() bool { return p.store.LookupByPath("in") != nil }) {
				t.Fatal("setup: folder /in was not mirrored")
			}

			var gateMu sync.Mutex
			gateClosed := false
			holdListing := make(chan struct{})
			releaseListing := func() {
				gateMu.Lock()
				if !gateClosed {
					gateClosed = true
					close(holdListing)
				}
				gateMu.Unlock()
			}
			defer releaseListing()

			if timing == "after_completion_before_listing" {
				// Hold folder listings of /in while the upload completes so the peer
				// deletes /in/f0020 before any reconcileDir can clear LocalOnly.
				inEntry := p.store.LookupByPath("in")
				inKey := "d" + formatUint(inEntry.Inode)
				p.redis.late = func(cmd, key string) {
					if cmd == "HGETALL" && key == inKey {
						<-holdListing
					}
				}
			} else {
				releaseListing()
			}

			deleted := make(chan struct{})
			var deleteOnce sync.Once
			if timing == "during_bookkeeping" {
				// Peer deletes in/f0020 right after the upload puts it on the volume,
				// before completeDrains/CompleteAcknowledgedDrain finishes.
				prev := testUploadStep
				testUploadStep = func(step string, row *metadata.SpoolRow) {
					if prev != nil {
						prev(step, row)
					}
					if step == "named" && row.NFSPath == "in/f0020" {
						deleteOnce.Do(func() {
							_ = os.Remove(p.volume("in/f0020"))
							p.rc.ApplyEvent(metadata.MetadataEvent{Op: "delete", Path: "in/f0020"})
							p.redis.changed("d", "/in")
							close(deleted)
						})
					}
				}
				defer func() { testUploadStep = prev }()
			}

			if err := c.save("/in/f0020", patternedPayload(16384, 20)); err != nil {
				t.Fatalf("save failed: %v", err)
			}
			p.uploaded("/in/f0020")

			if timing == "after_completion_before_listing" {
				// Verify LocalOnly is still set when the peer deletes the file before
				// any reconcileDir saw it on the server.
				if row := p.store.LookupByPath("in/f0020"); row == nil || !row.LocalOnly {
					t.Fatalf("precondition: expected LocalOnly row after upload, got %+v", row)
				}
				if err := os.Remove(p.volume("in/f0020")); err != nil {
					t.Fatal(err)
				}
				close(deleted)
				releaseListing()
			}
			<-deleted

			// Trigger a fresh directory reconcile (what Redis keyspace push does).
			p.redis.changed("d", "/in")
			if !pollUntil(t, 10*time.Second, func() bool { return p.store.LookupByPath("in/f0020") == nil }) {
				row := p.store.LookupByPath("in/f0020")
				_, onVolErr := os.Stat(filepath.Join(p.volume("in"), "f0020"))
				t.Fatalf("FILES-7 ghost remained after peer delete: row=%+v (localOnly=%v, onVolume=%v)",
					row, row != nil && row.LocalOnly, onVolErr == nil)
			}

			// Verify NFS Lookup and ReadDir also agree the file is gone.
			if _, _, err := c.v.Lookup("/in/f0020"); !os.IsNotExist(err) {
				t.Fatalf("NFS Lookup(/in/f0020) = %v, want ENOENT", err)
			}
			entries, err := c.v.ReadDirPlus("/in")
			if err != nil {
				t.Fatalf("ReadDirPlus(/in): %v", err)
			}
			for _, e := range entries {
				if e.FileName == "f0020" {
					t.Fatalf("FILES-7 ghost f0020 still listed in ReadDirPlus(/in)")
				}
			}
		})
	}
}

func formatUint(v uint64) string {
	if v == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	return string(buf[i:])
}
