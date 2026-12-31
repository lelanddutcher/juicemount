package nfs

import (
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path"
	"regexp"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sys/unix"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/metadata"
)

// THE NAME IN BETWEEN.
//
// A file has it for a moment while the server follows what this Mac did offline
// (waiting_moves_settle.go). There are two forms:
//
//	.juicemount-moving-<this Mac's spool>-<number of the file>-<time>-<its name>
//	.nfs.<number of the file, 16 digits>.<time><this Mac's spool><its name>
//
// The first is for a file that gets another name. The second is for one that goes away,
// and all of it is hexadecimal: an NFS client hides a file that way before it deletes
// it, so the version history of the server knows that the file had another name before,
// in the same folder. No client makes this form: macOS has 8 and 4 digits, and Linux no
// dots.
//
// It is no stage of an upload: a sweep of those removes them, and this is a file that
// somebody needs. The record of this Mac brings it to its place. When the record is
// lost (a new local database, an older app, a Mac that never comes back, a teammate who
// renamed the folder in that moment), the name itself says which one the file had.

const (
	asidePrefix = ".juicemount-moving-"
	gonePrefix  = ".nfs."
)

var (
	asideNameRe = regexp.MustCompile(`^` + regexp.QuoteMeta(asidePrefix) + `([0-9a-f]{16})-([0-9]+)-[0-9a-f]+-(.+)$`)
	goneNameRe  = regexp.MustCompile(`^\.nfs\.([0-9a-f]{16})\.[0-9a-f]{16}([0-9a-f]{16})((?:[0-9a-f]{2})+)$`)
)

// inBetween is what a name in between says.
type inBetween struct {
	spool string // of the Mac that gave it
	file  uint64
	was   string // the last part of the former name
	cut   bool   // the end of was can be missing
	gone  bool   // the file goes away
}

func readInBetween(name string) (b inBetween, ok bool) {
	name = path.Base(name)
	b.cut = len(name) >= maxNameBytes-1
	var err error
	if m := asideNameRe.FindStringSubmatch(name); m != nil {
		b.spool, b.was = m[1], m[3]
		b.file, err = strconv.ParseUint(m[2], 10, 64)
		return b, err == nil
	}
	m := goneNameRe.FindStringSubmatch(name)
	if m == nil {
		return b, false
	}
	was, _ := hex.DecodeString(m[3]) // digits in pairs
	b.spool, b.was, b.gone = m[2], string(was), true
	b.file, err = strconv.ParseUint(m[1], 16, 64)
	return b, err == nil && !strings.ContainsAny(b.was, "/\x00")
}

func isAside(name string) bool { _, ok := readInBetween(name); return ok }

// asideName is a new name in between for the file at. gone: it goes away.
func (d *Drainer) asideName(at string, ino uint64, gone bool) string {
	spool, _ := d.instanceID()
	was, now := path.Base(at), time.Now().UnixNano()
	for {
		name := fmt.Sprintf("%s%s-%d-%x-%s", asidePrefix, spool, ino, now, was)
		if gone {
			name = fmt.Sprintf("%s%016x.%016x%s%x", gonePrefix, ino, now, spool, was)
		}
		if len(name) <= maxNameBytes {
			return path.Join(path.Dir(at), name)
		}
		was = truncateUTF8(was, len(was)-1)
	}
}

// namesLookedEvery is how often this Mac looks for lost names in its list of files.
const namesLookedEvery = time.Minute

// otherMacReturns is how long a name of another Mac waits for that Mac.
var otherMacReturns = 24 * time.Hour

// restoreNames gives the files whose record is lost their names again.
func (d *Drainer) restoreNames(rt drainRoute) {
	if time.Since(time.Unix(0, d.namesLooked.Load())) < namesLookedEvery {
		return
	}
	d.namesLooked.Store(time.Now().UnixNano())
	names, err := d.ns.store.NamesWithPrefix(asidePrefix)
	if err == nil {
		var more []string
		more, err = d.ns.store.NamesWithPrefix(gonePrefix)
		names = append(names, more...)
	}
	if err != nil {
		jmlog.Warn("cannot look for files with a name in between", "error", err.Error())
		return
	}
	for _, name := range names {
		if err := d.restoreName(rt, name); err != nil && !errors.Is(err, os.ErrNotExist) {
			jmlog.Warn("a file has a name in between, and does not get its own back yet", "path", name, "error", err.Error())
		}
	}
}

func (d *Drainer) restoreName(rt drainRoute, name string) error {
	b, ok := readInBetween(name)
	known := false
	d.spool.look(func(moves *waitingMoves) { known = len(moves.byAt[name]) > 0 })
	if !ok || known {
		return nil
	}
	st, err := settleLook(d, rt, name)
	if err != nil || (st.Mode&unix.S_IFMT != unix.S_IFREG && st.Mode&unix.S_IFMT != unix.S_IFDIR) {
		return err // the list follows by itself
	}
	if spool, _ := d.instanceID(); b.spool != spool &&
		(uint64(st.Ino) != b.file || time.Since(time.Unix(0, st.Ctim.Nano())) < otherMacReturns) { //nolint:unconvert // int types differ on Darwin
		return nil
	}
	to := path.Join(path.Dir(name), b.was)
	op := d.ns.namespace.beginDrain([]string{name, to})
	if op == nil {
		return errSentBusy
	}
	defer op.finish(nil)
	if b.cut {
		to, err = d.renameBeside(rt, name, to, "teammate")
	} else {
		to, err = d.renameOrBeside(rt, name, to, "teammate")
	}
	if err != nil {
		return err
	}
	jmlog.Warn("a file had a name in between, and nothing here knew why; it has its name again", "path", to)
	d.showServer(metadata.WaitingMove{Places: []string{name, to}})
	return nil
}
