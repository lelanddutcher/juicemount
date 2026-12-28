//go:build !noredis
// +build !noredis

package meta

import (
	"sync"
	"syscall"
	"time"
)

// A delete that removes only the file that its caller showed (JuiceMount patch
// 0058).
//
// unlink(2) takes a name. The app shows a version of a file; a teammate can save
// a newer one under the same name a moment before the person deletes it, and the
// delete then removed a version that nobody here had seen.
//
// Two modes share control message 1112:
//   - JMUnlinkExpect / JMUnlinkForget (what=1, 2): registers an expectation for
//     the next unlink of (parent, name) on this process. Kept for compatibility.
//   - JMUnlinkIf (what=3): executes the WATCH-checked unlink directly by
//     (parent, name, expectation) in one call, without process-local state, so a
//     helper restart, expiry, or concurrent folder rename cannot drop the check.
//
// Inside the transaction, the entry and inode attributes are WATCHed. Another
// file, or the same file with another length or date, fails with EBUSY and
// leaves everything unchanged.

// jmUnlinkKey is the name that an unlink removes.
type jmUnlinkKey struct {
	parent Ino
	name   string
}

type jmUnlinkExpects struct {
	sync.Mutex
	byName map[jmUnlinkKey]jmExpected
}

// jmBeforeUnlinkExec runs in an unlink between the reads and the change. Tests only.
var jmBeforeUnlinkExec func()

// jmUnlinkExpectAge: the unlink follows its message at once. One that the app said for
// a name in a folder that it took for another one is not met by an unlink, and must not
// stop a later unlink of that name for long.
const jmUnlinkExpectAge = time.Minute

func (e *jmUnlinkExpects) forget(parent Ino, name string) {
	e.Lock()
	delete(e.byName, jmUnlinkKey{parent, name})
	e.Unlock()
}

// JMUnlinkExpect says what the next unlink of name in parent may remove. The
// fields are those of a rename (JMRenameExpectation).
func (m *redisMeta) JMUnlinkExpect(parent Ino, name string, want JMRenameExpectation) {
	e := &m.jmUnlink
	e.Lock()
	defer e.Unlock()
	if e.byName == nil {
		e.byName = make(map[jmUnlinkKey]jmExpected)
	}
	now := time.Now()
	if len(e.byName) >= jmExpectsMax {
		for k, was := range e.byName {
			if now.Sub(was.at) > jmExpectAge {
				delete(e.byName, k)
			}
		}
	}
	e.byName[jmUnlinkKey{parent, name}] = jmExpected{want, now}
}

// JMUnlinkForget takes back what was said for name in parent.
func (m *redisMeta) JMUnlinkForget(parent Ino, name string) { m.jmUnlink.forget(parent, name) }

// JMUnlinkIf atomically unlinks name in parent only if the entry still refers to
// the exact regular file described by want. It fails closed with EBUSY on any
// mismatch and does not use process-local expectation state.
func (m *redisMeta) JMUnlinkIf(ctx Context, parent Ino, name string, want JMRenameExpectation) syscall.Errno {
	if parent == RootInode && name == TrashName || isTrash(parent) && ctx.Uid() != 0 {
		return syscall.EPERM
	}
	if m.conf.ReadOnly {
		return syscall.EROFS
	}
	defer m.timeit("Unlink", time.Now())
	parent = m.checkRoot(parent)
	var attr Attr
	err := m.doUnlinkWant(ctx, parent, name, &attr, &want)
	if err == 0 {
		var diffLength uint64
		if attr.Typ == TypeFile {
			diffLength = attr.Length
		}
		m.updateDirStat(ctx, parent, -int64(diffLength), -align4K(diffLength), -1)
		if !parent.IsTrash() {
			m.updateDirQuota(ctx, parent, -align4K(diffLength), -1)
		}
	}
	return err
}

// jmMayUnlink decides inside the transaction whether the file ino, which has the
// name now, may go. attr is what the transaction read of it, nil for nothing.
// When direct is non-nil (JMUnlinkIf), it checks *direct directly and fails closed.
func (m *redisMeta) jmMayUnlink(parent Ino, name string, ino Ino, attr *Attr, direct *JMRenameExpectation) bool {
	var want JMRenameExpectation
	if direct != nil {
		want = *direct
	} else {
		m.jmUnlink.Lock()
		rec, known := m.jmUnlink.byName[jmUnlinkKey{parent, name}]
		m.jmUnlink.Unlock()
		if !known || time.Since(rec.at) > jmUnlinkExpectAge {
			return true
		}
		want = rec.JMRenameExpectation
	}
	if ino != want.Inode || attr == nil {
		return false
	}
	return attr.Typ == TypeFile && attr.Length == want.Length &&
		attr.Mtime*1e9+int64(attr.Mtimensec) == want.MtimeNs &&
		(want.CtimeNs == 0 || attr.Ctime*1e9+int64(attr.Ctimensec) == want.CtimeNs)
}
