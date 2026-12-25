package nfs

import (
	"context"
	"errors"
	"maps"
	"os"
	"sync"
	"syscall"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/jmlog"
)

// DATES THAT WAIT.
//
// A SETATTR of a date never waits for an upload or for a folder that is made on
// the volume just then: macOS sends a refused one again only after 4 s, and the
// save of the application stands still that long. So such a date is taken, and
// set once the folder or the file is on the volume. They are kept in memory: a
// stop of the app before that loses them.

// laterDatesMax bounds the dates that wait. laterDateTries bounds the attempts
// that fail, some seconds apart.
const (
	laterDatesMax  = 1 << 16
	laterDateTries = 120
)

type laterDate struct {
	at    time.Time
	was   time.Time // the date before (a file): another one is of a later write
	file  uint64    // the number of the file or folder that is meant
	dir   bool
	tries int
}

type laterDates struct {
	mu   sync.Mutex
	m    map[string]*laterDate
	done chan struct{} // of the running worker; nil: none
	wake chan struct{}
}

// dateLater has d set at rel when that is possible.
func (h *JuiceMountHandler) dateLater(rel string, d laterDate) {
	l := &h.laterDates
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.m == nil {
		l.m, l.wake = make(map[string]*laterDate), make(chan struct{}, 1)
	}
	if len(l.m) >= laterDatesMax {
		jmlog.Warn("too many dates wait; this one is not set", "path", rel)
		return
	}
	l.m[rel] = &d
	if l.done == nil {
		l.done = make(chan struct{})
		go h.giveLaterDates(l.done)
	}
	select {
	case l.wake <- struct{}{}:
	default:
	}
}

// drop ends the wait of d, or of any date at rel (nil).
func (l *laterDates) drop(rel string, d *laterDate) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if d == nil || l.m[rel] == d {
		delete(l.m, rel)
	}
}

func (l *laterDates) waits(rel string, d *laterDate) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.m[rel] == d
}

// ended is closed when no worker runs. The caller stopped the namespace.
func (l *laterDates) ended() <-chan struct{} {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.done != nil {
		return l.done
	}
	none := make(chan struct{})
	close(none)
	return none
}

func (h *JuiceMountHandler) giveLaterDates(done chan struct{}) {
	defer close(done)
	l := &h.laterDates
	for {
		changed, quit := h.namespace.changes() // a folder was made, an upload ended
		l.mu.Lock()
		if len(l.m) == 0 {
			l.done = nil
			l.mu.Unlock()
			return
		}
		now := maps.Clone(l.m)
		l.mu.Unlock()
		var wg sync.WaitGroup
		slots := make(chan struct{}, 4)
		for rel, d := range now {
			name := h.laterName(rel, d)
			if h.laterMustWait(name, d) {
				continue
			}
			slots <- struct{}{}
			wg.Go(func() {
				defer func() { <-slots }()
				if h.giveLaterDate(rel, name, d) {
					l.drop(rel, d)
				}
			})
		}
		wg.Wait()
		l.mu.Lock()
		none := len(l.m) == 0
		l.mu.Unlock()
		if none {
			continue
		}
		select {
		case <-quit:
			return
		case <-l.wake:
			continue
		case <-changed:
			time.Sleep(20 * time.Millisecond) // changes come in bursts
		case <-time.After(5 * time.Second):
		}
	}
}

// laterName follows the file or folder to the name that it has now.
func (h *JuiceMountHandler) laterName(rel string, d *laterDate) string {
	if e := h.store.LookupByInode(d.file); e != nil && e.IsDir == d.dir {
		return e.Path
	}
	return rel
}

// laterMustWait looks at memory only.
func (h *JuiceMountHandler) laterMustWait(name string, d *laterDate) bool {
	if pin.IsOffline() {
		return true
	}
	if !d.dir {
		return h.namespace.ownsForBackground(name)
	}
	if _, waits := h.spool.Load().pendingDir(name); waits {
		return true
	}
	row := h.store.LookupByPath(name)
	return row != nil && syntheticInode(row.Inode) // made offline
}

// giveLaterDate reports whether d is dealt with.
func (h *JuiceMountHandler) giveLaterDate(rel, name string, d *laterDate) bool {
	var err error
	if d.dir {
		err = h.dateFolder(name, d)
	} else {
		_, err = runNamespaceOperation(h, []string{name}, func(op *namespaceOperation) (struct{}, error) {
			op.what = "set a date that waited"
			if !h.laterDates.waits(rel, d) || h.laterWrite(name, d) {
				return struct{}{}, nil
			}
			if err := (&juiceFS{handler: h, file: d.file}).checkHandleName(name); err != nil {
				return struct{}{}, err
			}
			return struct{}{}, h.setDate(op, name, d.at, d.file)
		}, nil)
	}
	if err == nil {
		return true
	}
	d.tries++
	if d.tries < laterDateTries && (errors.Is(err, errFUSETimeout) || errors.Is(err, errBackendBlip) || errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, errFileReplaced) || errors.Is(err, os.ErrNotExist) && h.store.LookupByPath(name) != nil) {
		return false
	}
	jmlog.Info("a date that waited was not set", "path", name, "error", err.Error())
	return true
}

// laterWrite reports that the file at name got its date after d came.
func (h *JuiceMountHandler) laterWrite(name string, d *laterDate) bool {
	var shown time.Time
	if save, ok := h.spool.Load().LookupActive(name); ok {
		shown = save.ModTime()
	} else if row := h.store.LookupByPath(name); row != nil {
		shown = row.NFSMtime()
	}
	return !shown.Equal(d.at) && !shown.Equal(d.was)
}

// dateFolder dates the server's folder at name if it is the one that is meant. It
// holds no name, so nothing that a client does in the folder waits. The feed
// brings the date into the mirror, as any other client's.
func (h *JuiceMountHandler) dateFolder(name string, d *laterDate) error {
	row := h.store.LookupByPath(name)
	if row == nil || !row.IsDir {
		return nil // removed meanwhile
	}
	me, we := h.writeRoute()
	if we == nil {
		if h.fusePath == "" {
			return nil
		}
		if !pin.FUSEIdentityOK() {
			return errFUSETimeout
		}
	}
	_, err := h.dateOnServer(me, we, name, d.at, true, func(inode uint64) error {
		if inode == d.file || syntheticInode(d.file) && inode == row.Inode {
			return nil
		}
		return syscall.EEXIST // another client's folder
	})
	return h.classifyBlipError(err)
}
