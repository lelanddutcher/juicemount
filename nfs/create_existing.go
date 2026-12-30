package nfs

import (
	"fmt"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/go-git/go-billy/v5"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
)

// AN UNCHECKED CREATE OF A FILE THAT EXISTS.
//
// RFC 1813 section 3.3.8: the file stays as it is, and only a size in the
// request changes it. A request with a size is served that way.
//
// Without a size, the answer is NFS3ERR_EXIST instead of the success the RFC
// describes. macOS sends such a request for open(O_CREAT) when its own cache
// does not know the name, whether the app appends or rewrites, and after a
// success it drops the app's O_TRUNC (xnu vn_open_auth: did_create). The server
// cannot tell the two apart: emptying the file destroys an append, and a
// success with the bytes kept leaves an old tail behind a shorter rewrite. On
// EXIST without O_EXCL, macOS looks the name up again, finds the file, and then
// appends or truncates it itself.
//
// Two things make that second look end. macOS answers it from its own "not
// found" cache until the folder's time moves, so the time is moved first. And a
// client that repeats the request while no LOOKUP finds the name gets an I/O
// error in the end; the file is untouched in every case.
//
// Many programs that open one file at once are healthy: each gets one EXIST, and
// the first LOOKUP that finds the name ends the count. So the end needs both,
// more than createExistingMax answers and createExistingLeast of time.

const (
	createExistingMax   = 16
	createExistingLeast = 2 * time.Second
	createExistingIdle  = 10 * time.Second // a count that nothing adds to ends
)

// existingCreates counts the EXIST answers to UNCHECKED creates per name.
type existingCreates struct {
	mu   sync.Mutex
	seen map[string]existingCreate
	n    atomic.Int64 // len(seen), so that a LOOKUP normally takes no lock
}

type existingCreate struct {
	since, last time.Time
	n           int
}

// note counts one answer for name and reports whether it may be given.
func (c *existingCreates) note(name string, now time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.seen) >= 1024 {
		for k, v := range c.seen {
			if now.Sub(v.last) >= createExistingIdle {
				delete(c.seen, k)
			}
		}
	}
	if c.seen == nil {
		c.seen = make(map[string]existingCreate)
	}
	v := c.seen[name]
	if now.Sub(v.last) >= createExistingIdle {
		v = existingCreate{since: now}
	}
	v.n++
	v.last = now
	c.seen[name] = v
	c.n.Store(int64(len(c.seen)))
	return v.n <= createExistingMax || now.Sub(v.since) < createExistingLeast
}

// found forgets the count of name: a client was just told that it is there.
func (c *existingCreates) found(name string) {
	if c.n.Load() == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.seen, name)
	c.n.Store(int64(len(c.seen)))
}

// LookupFound implements internal/nfs.LookupObserver.
func (jfs *juiceFS) LookupFound(filename string) {
	jfs.handler.freshFolder(path.Dir(strings.Trim(filename, "/")), false) // the name can have another file by now
	jfs.handler.existingCreates.found(filename)
	jfs.handler.lookForGhosts(filename)
}

// nameTaken reports whether this Mac knows a file, folder or link at filename.
// ask: a mirror row alone is not enough when the volume surely has no such file
// (another client deleted it, and the news is not here yet). A create is then
// right, and "exists" would send the client in a circle.
func (jfs *juiceFS) nameTaken(filename string, ask bool) (bool, error) {
	h := jfs.handler
	if spool := h.spool.Load(); spool != nil {
		if _, ok := spool.LookupActive(filename); ok {
			return true, nil
		}
	}
	row := h.store.LookupByPath(filename)
	if row == nil {
		return jfs.nameOnlyInDatabase(filename)
	}
	if !ask || h.waitsHere(filename) {
		return true, nil
	}
	fi, err := h.volumeLstat(filename)
	return err != nil || fi != nil, nil
}

// nameOnlyInDatabase reports whether a name that memory does not have is taken
// all the same. LOOKUP answers from memory and said "not found", so the row goes
// back there: corrected when the volume answers, else as the database has it.
func (jfs *juiceFS) nameOnlyInDatabase(filename string) (bool, error) {
	h := jfs.handler
	row, err := h.store.LookupDurable(filename)
	if err != nil || row == nil {
		return false, err
	}
	if h.settleName(filename) != nil {
		if err := h.keepRow(row); err != nil {
			return false, err
		}
	}
	return h.store.LookupByPath(filename) != nil, nil
}

// createOfExisting answers an UNCHECKED create of a name that is taken.
func (jfs *juiceFS) createOfExisting(filename string, how nfslib.CreateHow) (billy.File, error) {
	if spool := jfs.handler.spool.Load(); spool != nil {
		// The file is found under the inode of its waiting save. Without a row the
		// upload of that save could never be recorded.
		if save, ok := spool.LookupActive(filename); ok {
			if row := jfs.handler.store.LookupByPath(filename); row == nil || (save.Inode() != 0 && row.Inode != save.Inode()) {
				if err := jfs.handler.settleName(filename); err != nil {
					return nil, err
				}
			}
		}
	}
	if how.Size != nil {
		if row := jfs.handler.store.LookupByPath(filename); row != nil && !row.Mode.IsRegular() {
			return nil, syscall.EEXIST
		}
		return existingFile{replayedCreate{name: filename}}, nil // onCreate applies the size
	}
	if !jfs.handler.existingCreates.note(filename, time.Now()) {
		jmlog.Warn("a client repeats the create of an existing file; answering with an error", "path", filename)
		return nil, fmt.Errorf("create of existing %q is repeated: %w", filename, syscall.EIO)
	}
	jfs.handler.store.NoteDirectoryChanged(path.Dir(filename))
	return nil, syscall.EEXIST
}

// existingFile is the answer to an UNCHECKED create with a size.
type existingFile struct{ replayedCreate }

func (existingFile) Existing() bool { return true }
