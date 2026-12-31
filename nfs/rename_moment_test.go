package nfs

import (
	"bytes"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

// A rename moves the save first and the mirror's row last. In between a program that reads the
// file must find its bytes: by the handle of the file that moves, and by the name that
// the new file gets. An empty file there is no harmless moment: a program that reads its
// notes, changes them and saves them would save the notes of nobody.
func TestNoEmptyFileInTheMiddleOfARename(t *testing.T) {
	for _, uploaded := range []bool{false, true} {
		t.Run(fmt.Sprintf("the new file is uploaded before %v", uploaded), func(t *testing.T) {
			eachEngine(t, func(t *testing.T, a *offlineApp) {
				mine, next := patternedPayload(3000, 1), patternedPayload(4000, 2)
				a.uploads(uploaded)
				if !a.c.save("/x.tmp", next) {
					t.Fatal(a.c.log)
				}
				if uploaded {
					untilTrue(t, "the new file is on the server", func() bool { a.send(); return a.waiting() == 0 })
					a.uploads(false)
				}
				if !a.c.save("/x", mine) { // it waits for its upload, and the rename ends it
					t.Fatal(a.c.log)
				}
				_, fh := a.c.lookup("/x.tmp")
				reader, looked := a.dial(), false
				reader.end = time.Now() // it asks once
				h := a.srv.Handler()
				h.namespace.phase = func(phase, name string) {
					if phase != "publish" || name != "x.tmp" || looked {
						return
					}
					looked = true
					// The handle first: a LOOKUP of the new name puts the row there.
					check := func(what string, fh []byte) {
						if n := reader.size(fh); n != uint64(len(mine)) && n != uint64(len(next)) {
							t.Errorf("by %s the size is %d", what, n)
						}
						st, body := reader.readBy(fh)
						// "Try later" is right, too: the rename is not over (SAVE-89: never ENOENT).
						if st != stJukebox && (st != stOK || (!bytes.Equal(body, mine) && !bytes.Equal(body, next))) {
							t.Errorf("by %s the answer is %d with %d bytes", what, st, len(body))
						}
					}
					check("the handle of the file that moves", fh)
					if st, now := reader.lookup("/x"); st == stOK {
						check("the name", now)
					} else if st != stJukebox {
						t.Errorf("LOOKUP of the new name: %d", st)
					}
				}
				if !a.c.rename("/x.tmp", "/x") {
					t.Fatal(a.c.log)
				}
				h.namespace.phase = nil
				if _, body, err := a.c.read("/x"); err != nil || !bytes.Equal(body, next) || !looked {
					t.Errorf("after the rename: %d bytes, %v, looked %v", len(body), err, looked)
				}
				if n := len(a.spool.index.former); n != 0 {
					t.Errorf("%d saves are kept after the rename", n)
				}
			})
		})
	}
}

// SAVE-89: a READ by an open file handle racing with a peer rename while this
// Mac's mirror still points at the old name must answer JUKEBOX ("try later")
// or the file's bytes — never ENOENT — on both engines, for both volume-inode
// rows and recently-uploaded synthetic-inode rows. A genuine peer delete must
// return ENOENT/STALE immediately with zero JUKEBOX replies.
func TestReadByOpenHandleRacingPeerRenameReturnsJukeboxNotNoEnt(t *testing.T) {
	oldWait, oldPoll := replacedWait, replacedPoll
	replacedWait, replacedPoll = 150*time.Millisecond, 25*time.Millisecond
	defer func() { replacedWait, replacedPoll = oldWait, oldPoll }()

	overBothEngines(t, func(t *testing.T) {
		for _, syntheticRow := range []bool{false, true} {
			for _, peerDelete := range []bool{false, true} {
				name := "volume_inode"
				if syntheticRow {
					name = "synthetic_inode_after_upload"
				}
				if peerDelete {
					name += "_deleted"
				} else {
					name += "_renamed"
				}
				t.Run(name, func(t *testing.T) {
					p := startPeerApp(t)
					defer p.stop()
					c := p.dial()
					want := patternedPayload(4096, 89)

					var mu sync.Mutex
					holdListing := make(chan struct{})
					released := false
					releaseListing := func() {
						mu.Lock()
						if !released {
							released = true
							close(holdListing)
						}
						mu.Unlock()
					}
					defer releaseListing()

					setHoldRoot := func() {
						p.redis.mu.Lock()
						p.redis.late = func(cmd, key string) {
							if cmd == "HGETALL" && strings.TrimSpace(key) == "d1" {
								<-holdListing
							}
						}
						p.redis.mu.Unlock()
					}

					if syntheticRow {
						// Hold root HGETALL so the uploaded file keeps its synthetic inode in the mirror.
						setHoldRoot()
						if err := c.save("/old.mov", want); err != nil {
							t.Fatalf("save /old.mov: %v", err)
						}
						p.uploaded("/old.mov")
						row := p.store.LookupByPath("old.mov")
						if row == nil || !syntheticInode(row.Inode) {
							t.Fatalf("precondition: expected synthetic inode row, got %+v", row)
						}
					} else {
						if err := os.WriteFile(p.volume("old.mov"), want, 0o644); err != nil {
							t.Fatal(err)
						}
						p.redis.changed("d", "/")
						if !pollUntil(t, 10*time.Second, func() bool { return p.store.LookupByPath("old.mov") != nil }) {
							t.Fatal("setup: /old.mov not mirrored")
						}
						// Hold root HGETALL so the mirror lags behind the peer mutation below.
						setHoldRoot()
					}

					fh := c.handleOf(t, "/old.mov")

					if peerDelete {
						if err := os.Remove(p.volume("old.mov")); err != nil {
							t.Fatal(err)
						}
						st, err := c.readOnce(fh, 0, uint32(len(want)))
						if err != nil {
							t.Fatalf("READ transport error: %v", err)
						}
						if st == stJukebox {
							t.Fatalf("READ on genuinely deleted file returned JUKEBOX (%d), want ENOENT/STALE immediately", st)
						}
						if st != stNoEnt && st != stStale {
							t.Fatalf("READ on genuinely deleted file returned status %d, want ENOENT (%d) or STALE (%d)", st, stNoEnt, stStale)
						}
						return
					}

					// Peer renames /old.mov -> /new.mov on the server while this Mac's mirror still says /old.mov.
					if err := os.Rename(p.volume("old.mov"), p.volume("new.mov")); err != nil {
						t.Fatal(err)
					}

					st, err := c.readOnce(fh, 0, uint32(len(want)))
					if err != nil {
						t.Fatalf("READ transport error: %v", err)
					}
					if st == stNoEnt {
						t.Fatalf("READ racing peer rename returned ENOENT (%d), want JUKEBOX (%d) or OK", st, stJukebox)
					}
					if st != stJukebox && st != stOK {
						t.Fatalf("READ racing peer rename returned status %d, want JUKEBOX (%d) or OK", st, stJukebox)
					}
					// Row must not have been phantom-purged during the rename race.
					if p.store.LookupByPath("old.mov") == nil {
						t.Fatal("open handle READ purged /old.mov from mirror during peer rename race")
					}

					// Once the mirror catches up to the peer rename, reading by the same open handle succeeds.
					releaseListing()
					p.redis.changed("d", "/")
					if !pollUntil(t, 10*time.Second, func() bool { return p.store.LookupByPath("new.mov") != nil }) {
						t.Fatal("mirror did not learn /new.mov after releasing listing")
					}
					got, err := c.readAt(fh, 0, uint32(len(want)))
					if err != nil {
						t.Fatalf("READ after mirror caught up failed: %v", err)
					}
					if !bytes.Equal(got, want) {
						t.Fatalf("READ after mirror caught up: got %d bytes, want %d matching bytes", len(got), len(want))
					}
				})
			}
		}
	})
}

// SAVE-89 review regression: an apart synthetic inode (e.g., a former version
// renamed by a peer to clip_v1.mov while this Mac has a SavedOver waiting save
// at clip.mov holding the volume inode) must NEVER resolve via rowOf to the
// unrelated waiting save at clip.mov, and a READ on the deleted former-version
// handle must return ENOENT/STALE immediately — never the waiting save's bytes
// and never spurious JUKEBOX.
func TestReadByOpenHandleDeletedFormerVersionNeverHijacksWaitingSave(t *testing.T) {
	oldWait, oldPoll := replacedWait, replacedPoll
	replacedWait, replacedPoll = 150*time.Millisecond, 25*time.Millisecond
	defer func() { replacedWait, replacedPoll = oldWait, oldPoll }()

	overBothEngines(t, func(t *testing.T) {
		for _, peerRecreatedClip := range []bool{false, true} {
			name := "no_volume_file_at_clip"
			if peerRecreatedClip {
				name = "volume_file_exists_at_clip"
			}
			t.Run(name, func(t *testing.T) {
				p, x := formerVersionApp(t)
				defer p.stop()
				_ = x.uploadedFile()             // 150,000 bytes on volume and in mirror
				p.drainer.Stop(10 * time.Second) // keep our waiting save in the spool
				mine := x.c.handleOf(t, x.name)
				ours := patternedPayload(150000, 7)
				x.saveOver(mine, ours) // clip.mov now holds volume inode V with SavedOver=true

				// Peer renames former version to clip_v1.mov -> gets apart synthetic inode A.
				if err := os.Rename(p.volume("/p1/clip.mov"), p.volume("/p1/clip_v1.mov")); err != nil {
					t.Fatal(err)
				}
				p.heardOf(t, "/p1", "p1/clip_v1.mov")

				v1Row := p.store.LookupByPath("p1/clip_v1.mov")
				if v1Row == nil || !syntheticInode(v1Row.Inode) {
					t.Fatalf("setup: expected apart synthetic inode for p1/clip_v1.mov, got %+v", v1Row)
				}
				fh := x.c.handleOf(t, "/p1/clip_v1.mov")

				// Direct unit check on rowOf: must never return p1/clip.mov for v1's apart inode.
				if gotRow := p.srv.Handler().rowOf(v1Row.Inode, "p1/clip_v1.mov"); gotRow != nil && gotRow.Path == "p1/clip.mov" {
					t.Fatalf("rowOf(%x, p1/clip_v1.mov) hijacked unrelated SavedOver save at p1/clip.mov", v1Row.Inode)
				}

				// Peer deletes clip_v1.mov (and optionally creates an unrelated volume file at clip.mov).
				if err := os.Remove(p.volume("/p1/clip_v1.mov")); err != nil {
					t.Fatal(err)
				}
				if peerRecreatedClip {
					if err := os.WriteFile(p.volume("/p1/clip.mov"), patternedPayload(4096, 99), 0o644); err != nil {
						t.Fatal(err)
					}
				}

				// READ on the deleted clip_v1.mov handle must return ENOENT/STALE immediately,
				// never OK with our waiting save's bytes, and never spurious JUKEBOX.
				st, err := x.c.readOnce(fh, 0, 4096)
				if err != nil {
					t.Fatalf("READ transport error: %v", err)
				}
				if st == stOK {
					t.Fatalf("DATA CORRUPTION: READ on deleted p1/clip_v1.mov returned NFS3_OK instead of ENOENT/STALE")
				}
				if st == stJukebox {
					t.Fatalf("READ on deleted p1/clip_v1.mov returned spurious JUKEBOX (%d), want ENOENT/STALE", st)
				}
				if st != stNoEnt && st != stStale {
					t.Fatalf("READ on deleted p1/clip_v1.mov returned status %d, want ENOENT (%d) or STALE (%d)", st, stNoEnt, stStale)
				}

				// Also confirm rowOf returns nil (never p1/clip.mov) once mirror drops clip_v1.mov.
				if err := p.store.Delete("p1/clip_v1.mov"); err != nil {
					t.Fatal(err)
				}
				if gotRow := p.srv.Handler().rowOf(v1Row.Inode, "p1/clip_v1.mov"); gotRow != nil {
					t.Fatalf("after deletion, rowOf(%x, p1/clip_v1.mov) = %+v, want nil (must not hijack p1/clip.mov)", v1Row.Inode, gotRow)
				}
			})
		}
	})
}
