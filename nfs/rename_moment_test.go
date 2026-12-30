package nfs

import (
	"bytes"
	"fmt"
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
						if st == stNoEnt && uploaded {
							return // as before: the server has it under the new name already (SAVE-89)
						}
						// "Try later" is right, too: the rename is not over.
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
