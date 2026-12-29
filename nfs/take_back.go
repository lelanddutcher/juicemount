package nfs

import (
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/metadata"
)

// A WRITE STOPS THE UPLOAD OF ITS OWN FILE.
//
// NFS has no "close", so the end of a save is a guess: a COMMIT, and then no WRITE for
// some seconds. macOS also sends a COMMIT in the middle of a large copy, and a copy can
// pause. The guess is then wrong, and the upload begins with a part of the file. The
// next WRITE waited for the end of that upload, on a slow link for many minutes, and so
// did the program, and with it more and more of the Mac.
//
// Now a WRITE never waits for an upload of its own file. It takes the save back:
//
//	closed, its checksum is made    the end is called off
//	ready, no upload yet            as before (ReopenReady)
//	an upload runs                  the save gets a new number (TakeBackDraining). The
//	                                upload has the old one, finds that it has lost the
//	                                save, and ends without giving the file a name
//	the upload has its name         the same. The server has a whole older version, and
//	                                the next upload puts the whole new one in its place
//
// The local copy has every byte until the upload has ended for good, so nothing is read
// from the server.
//
// Between "it still has the save" and the new name on the server no WRITE may come. Both
// happen while the upload owns the name (installNewName, drainDirect), and the caller
// here owns it too. So a WRITE waits for that one step, which is short, and for no other.
//
// The upload gives way at its next step when a WRITE waits (writeComes): the end of the
// upload would take the save from the local copy, and the rest of the copy would go over
// the link, one WRITE after the other.
//
// Every wrong guess costs what the upload has sent. So the next one takes longer
// (quietTime).

// takenBack are the numbers of the saves that a WRITE took from their upload. A number is
// never given again, so none has to leave the list.
func (s *SpoolStore) isTakenBack(row int64) bool {
	_, taken := s.takenBack.Load(row)
	return taken
}

// nameCounts counts something by name: the WRITEs that wait for a closed save, or the
// uploads that read a local copy.
type nameCounts struct {
	mu    sync.Mutex
	names map[string]int
}

// add counts one more for name, until gone is called.
func (c *nameCounts) add(name string) (gone func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.names == nil {
		c.names = make(map[string]int)
	}
	c.names[name]++
	var once sync.Once
	return func() {
		once.Do(func() {
			c.mu.Lock()
			defer c.mu.Unlock()
			if c.names[name]--; c.names[name] == 0 {
				delete(c.names, name)
			}
		})
	}
}

func (c *nameCounts) any(name string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.names[name] != 0
}

// writeComes reports that a WRITE waits for the closed save at name.
func (s *SpoolStore) writeComes(name string) bool {
	return s.coming.any(cleanNamespaceName(name))
}

// admit gives an upload its name for one step. nil: something else uses it, or a WRITE
// waits for the save.
func (d *Drainer) admit(name string) *namespaceOperation {
	if d.spool.writeComes(name) {
		return nil
	}
	return d.onDrainAdmission(name)
}

// endRun is the end of a save, from the moment that it is closed until its row says so.
type endRun struct{ off atomic.Bool }

// goesOnLocked opens the closed save e again for a WRITE, wherever its upload is. false:
// not now. The caller owns the name and holds the name's shard and e.mu. The save has no
// binding (metadata.SpoolContinuationSnapshot.Legacy).
func (s *SpoolStore) goesOnLocked(e *SpoolEntry) (bool, error) {
	if e.shutdownSealed || e.front != nil && e.front.placed {
		return false, nil // the local copy must not change, or its other part has the name already
	}
	f, err := os.OpenFile(e.spoolFile, os.O_RDWR, 0)
	if err != nil {
		return false, nil //nolint:nilerr // as for a save that is gone: the caller waits for its end
	}
	step, id := "its end was called off", e.id
	if e.ending != nil {
		if err := s.meta.ClearAssertionMerge(id); err != nil {
			_ = f.Close()
			return false, err
		}
		e.ending.off.Store(true)
		e.ending = nil
	} else if reopened, err := s.meta.ReopenReady(id); err != nil {
		_ = f.Close()
		return false, err
	} else if reopened {
		step = "no upload had begun"
	} else {
		newID, err := s.meta.TakeBackDraining(id)
		if err != nil || newID == 0 {
			_ = f.Close()
			return false, err
		}
		s.takenBack.Store(id, struct{}{})
		e.id = newID
		e.cohortID.Store(newID)
		s.conflicts.follow(id, newID)
		step = "its upload was stopped"
	}
	e.resumeReadyLocked(f)
	e.wrongEnds++
	jmlog.Info("spool: a write came for a save that seemed to have ended; the save goes on",
		"path", e.nfsPath, "step", step, "row", id, "row_now", e.id, "bytes", e.writtenEnd, "wrong_ends", e.wrongEnds)
	return true, nil
}

// quietTime is how long nothing may come for a save, before it has ended. first is that
// time for a save that was never taken back, all the longest. A program that pauses once
// pauses again, and each wrong end sends bytes for nothing.
func quietTime(first, all time.Duration, wrongEnds int) time.Duration {
	for ; wrongEnds > 0 && first < all; wrongEnds-- {
		first *= 2
	}
	return min(first, all)
}

// takenBackInPlace records what a stopped upload has left, when it wrote into the
// server's own file: n bytes of a version that the local copy does not have any more. The
// next upload of the save may write over exactly that file. It waits until this one has
// ended (fileWriters). Without the record it compares the bytes, and the save becomes a
// conflict copy when the program has changed the beginning.
func (d *Drainer) takenBackInPlace(rt drainRoute, row *metadata.SpoolRow, tgt *drainTarget, dest string, ino uint64, n int64) {
	if tgt.stage != nil || tgt.f == nil || !d.spool.isTakenBack(row.ID) {
		return
	}
	st, err := d.lookNow(rt, dest)
	if err == nil && (st.Mode&unix.S_IFMT != unix.S_IFREG || uint64(st.Ino) != ino || st.Size != n) { //nolint:unconvert // int types differ on Darwin
		err = fmt.Errorf("it has %d bytes, and this upload sent %d", st.Size, n)
	}
	if err == nil {
		err = d.spool.Meta().LeftInPlace(row.SpoolFile, ino, st.Mtim.Nano(), st.Ctim.Nano(), st.Size)
	}
	if err != nil {
		jmlog.Info("drain: the next upload of this save has to compare the server's file first", "path", row.NFSPath, "error", err.Error())
	}
}

// replacesOwn decides, for a save that was written again after an upload of it, whether
// the whole new version takes the place of the server's file. That file is the whole
// older version. Written over in place it would be half a file for the time of the
// upload.
func replacesOwn(row *metadata.SpoolRow, base metadata.SpoolBase, st *unix.Stat_t, own *ownBytes) bool {
	return (own.whole || base.Finished && claimedOriginal(base, st)) && ordinaryFile(st) && !isAppleDoubleNFSPath(row.NFSPath)
}

// testUploadStep runs before each step of an upload that another request can come between.
var testUploadStep func(step string, row *metadata.SpoolRow)

func uploadStep(step string, row *metadata.SpoolRow) {
	if testUploadStep != nil {
		testUploadStep(step, row)
	}
}
