//go:build !noredis
// +build !noredis

package meta

import (
	"strings"
	"sync"
	"time"
)

// A rename that replaces only the file that its caller looked at (JuiceMount
// patch 0048).
//
// The app looks at the server's file before an upload takes its name. Another
// client could replace or change that file between the look and the rename, and
// the rename then removed a version that nobody had seen. rename(2) cannot say
// what it expects at the new name. So the app says it before, for the inode
// that it renames, and the transaction of the rename compares: it has WATCHed
// the name and read the attributes of the file there. Another file, another
// state of it or no file at all makes the rename fail with EBUSY, and nothing
// has changed.
//
// An expectation is for one rename. It ends with it, however that ends.

// JMRenameExpectation is the state of the file that a rename may replace.
type JMRenameExpectation struct {
	Inode   Ino
	MtimeNs int64
	CtimeNs int64 // 0: not known, not compared
	Length  uint64
}

// jmStagePrefix starts the names under which the app uploads a file before it
// gives it its real name. The app says what each of them may replace. When this
// process does not know (it started after the app said it), it replaces nothing.
const jmStagePrefix = "._.juicemount-streaming-drain-"

type jmRenameExpects struct {
	sync.Mutex
	bySrc map[Ino]jmExpected
}

type jmExpected struct {
	JMRenameExpectation
	at time.Time
}

// jmBeforeExec runs in a rename between the reads and the change. Tests only.
var jmBeforeExec func()

// The app takes back what it said when a rename does not come this far. One that
// it could not take back must not stay for good.
const (
	jmExpectsMax = 1024
	jmExpectAge  = time.Hour
)

func (e *jmRenameExpects) forget(src Ino) {
	e.Lock()
	delete(e.bySrc, src)
	e.Unlock()
}

// JMRenameExpect says what the next rename of src may replace.
func (m *redisMeta) JMRenameExpect(src Ino, want JMRenameExpectation) {
	e := &m.jmExpect
	e.Lock()
	defer e.Unlock()
	if e.bySrc == nil {
		e.bySrc = make(map[Ino]jmExpected)
	}
	now := time.Now()
	if len(e.bySrc) >= jmExpectsMax {
		for ino, was := range e.bySrc {
			if now.Sub(was.at) > jmExpectAge {
				delete(e.bySrc, ino)
			}
		}
	}
	e.bySrc[src] = jmExpected{want, now}
}

// JMRenameForget takes back what was said for src.
func (m *redisMeta) JMRenameForget(src Ino) { m.jmExpect.forget(src) }

// jmMayReplace decides inside the transaction whether src may take the name.
// dino is the file that has it, 0 for none, and there its attributes.
func (m *redisMeta) jmMayReplace(src Ino, nameSrc string, dino Ino, there interface{}) bool {
	m.jmExpect.Lock()
	want, known := m.jmExpect.bySrc[src]
	m.jmExpect.Unlock()
	if !known {
		return dino == 0 || !strings.HasPrefix(nameSrc, jmStagePrefix)
	}
	buf, ok := there.(string)
	if !ok || dino != want.Inode {
		return false
	}
	var a Attr
	m.parseAttr([]byte(buf), &a)
	return a.Typ == TypeFile && a.Length == want.Length &&
		a.Mtime*1e9+int64(a.Mtimensec) == want.MtimeNs &&
		(want.CtimeNs == 0 || a.Ctime*1e9+int64(a.Ctimensec) == want.CtimeNs)
}
