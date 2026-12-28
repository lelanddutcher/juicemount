package nfs

import (
	"crypto/sha256"
	"errors"
	"io"
	"os"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/liveness"
	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
	"github.com/lelanddutcher/juicemount/metadata"
)

// A RENAME THAT HEARD "TRY LATER".
//
// While the upload of a program's new file is under way, its name is taken, and a rename
// of it over the document is told to try later. On a slow link that goes on for minutes:
// macOS sends the same request again every 4 to 30 seconds. The program decided when it
// asked first. What a teammate puts at the name after that, it has never seen.
//
// Each try reads the file list again. By then the list can show the teammate's version,
// and a rename replaces what the list shows (rename_known.go): the version was gone, with
// no conflict copy. So the first try writes down what this Mac showed at both names, and
// a later one goes by that:
//
//	the new name has a teammate's version   it stays, and the program's file goes to a
//	                                        conflict copy beside it
//	the old name has one                    it moves, as asked. The program deletes it
//	                                        next, and then it is kept (moved_away.go)
//
// A change that this Mac made itself is no teammate's: what was written down follows it.
// "Itself" needs a proof, and the same length and date are none:
//
//	a save that waits at the name       the row is this Mac's alone, or the queue has it
//	an upload that arrived              the number, the length and the exact date of the
//	                                    file as that upload left it (metadata/uploaded_as.go),
//	                                    and waiting renames advance on verified completion
//	a rename                            told when it is done (moved)
//	a write, a cut, a date              told when it is done (changedHere / changedHereVerified),
//	                                    with exact confirmed server metadata and post-op proof,
//	                                    and only for a version that has not diverged
//
// Once any retry observes divergence on a side, that divergence stays latched until a
// verified whole-file replacement by this Mac replaces it. Without a proof the version at
// the name keeps it, and the save goes beside it.
//
// Not solved here. The memory does not outlive the app: after a restart the next try is a
// first one. Its key is the two names: after a rename of their folder the next try is a
// first one too.

const (
	// firstTryKept is longer than macOS waits between two tries (30 s). A program that
	// gave up, and asks for the same rename again in that time, gets a conflict copy at
	// worst.
	firstTryKept = 2 * time.Minute
	firstTryMax  = 4096
	// lateRenameProbeTimeout bounds opportunistic server stats in captureTracked and
	// contentChangedOnServer so a dead or stalled link never holds an NFS RENAME RPC.
	lateRenameProbeTimeout = 200 * time.Millisecond
)

// trackedInfo holds divergence and server-side content evidence for one side of a
// remembered rename, independent of displayed modification time.
type trackedInfo struct {
	theirs  bool     // latched once a retry observes a teammate's version
	ctimeNs int64    // server ctime of the tracked version (0: unknown)
	sha256  [32]byte // content digest of the tracked version
	hasHash bool
	probed  bool // server evidence was captured for this tracked version
}

// firstTry is what this Mac showed at the names of a rename when a program first asked
// for it. nil: nothing.
type firstTry struct {
	source, dest *metadata.Entry
	sourceInfo   trackedInfo
	destInfo     trackedInfo
	at           time.Time // of the last answer
}

type firstTries struct {
	mu  sync.Mutex
	all map[completedMutationKey]firstTry
	// told counts the words about this Mac's own changes (moved, follow, uploaded). A try
	// that read the rows before such a word must not write them down after it.
	told uint64
	now  func() time.Time // tests only
}

func (f *firstTries) clock() time.Time {
	if f.now != nil {
		return f.now()
	}
	return time.Now()
}

func (f *firstTries) of(key completedMutationKey) (firstTry, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	was, ok := f.all[key]
	return was, ok && f.clock().Sub(was.at) < firstTryKept
}

func (f *firstTries) words() uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.told
}

// put writes was down. false: this Mac told of a change of its own since told was read
// (words), and was can be from before it. always: it is written down all the same.
func (f *firstTries) put(key completedMutationKey, was firstTry, told uint64, always bool) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.told != told && !always {
		return false
	}
	was.at = f.clock()
	if f.all == nil {
		f.all = make(map[completedMutationKey]firstTry)
	}
	if _, ok := f.all[key]; !ok && len(f.all) >= firstTryMax {
		for k, old := range f.all {
			if was.at.Sub(old.at) >= firstTryKept {
				delete(f.all, k)
			}
		}
		if len(f.all) >= firstTryMax {
			return true
		}
	}
	f.all[key] = was
	return true
}

// answered ends the memory of a rename, unless the client was told to try later.
// It reports whether the rename remains remembered.
func (f *firstTries) answered(key completedMutationKey, err error) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	was, ok := f.all[key]
	if !ok {
		return false
	}
	if !errors.Is(err, errFUSETimeout) && !errors.Is(err, nfslib.ErrBackendBlip) && !errors.Is(err, syscall.EAGAIN) {
		delete(f.all, key)
		return false
	}
	was.at = f.clock()
	f.all[key] = was
	return true
}

// moved says that this Mac renamed from to to, which now shows row. nil: it shows another
// file than the one that was renamed.
func (f *firstTries) moved(from, to string, row *metadata.Entry) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.told++
	for key, was := range f.all {
		switch {
		case key.to == from:
			was.dest, was.destInfo = nil, trackedInfo{}
		case row == nil:
			continue
		case key.to == to:
			was.dest, was.destInfo = row, trackedInfo{}
		case key.from == to:
			was.source, was.sourceInfo = row, trackedInfo{}
		default:
			continue
		}
		f.all[key] = was
	}
}

// follow tells every remembered rename what this Mac did at name: next gets what is written
// down for name, and returns what to write down now.
func (f *firstTries) follow(name string, next func(was *metadata.Entry) *metadata.Entry) {
	f.followInfo(name, func(was *metadata.Entry, info trackedInfo) (*metadata.Entry, trackedInfo, bool) {
		after := next(was)
		if after == was {
			return was, info, false
		}
		return after, info, true
	})
}

func (f *firstTries) followInfo(name string, next func(was *metadata.Entry, info trackedInfo) (*metadata.Entry, trackedInfo, bool)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	now := f.clock()
	for key, was := range f.all {
		if now.Sub(was.at) >= firstTryKept {
			delete(f.all, key) // or one rename that a program gave up costs every WRITE a row
			continue
		}
		changed := false
		if key.to == name {
			row, info, ok := next(was.dest, was.destInfo)
			if ok {
				was.dest, was.destInfo = row, info
				changed = true
			}
		}
		if key.from == name {
			row, info, ok := next(was.source, was.sourceInfo)
			if ok {
				was.source, was.sourceInfo = row, info
				changed = true
			}
		}
		if changed {
			f.all[key] = was
			f.told++
		}
	}
}

func (f *firstTries) latchTheirs(key completedMutationKey, name string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	was, ok := f.all[key]
	if !ok {
		return
	}
	changed := false
	if key.from == name && !was.sourceInfo.theirs {
		was.sourceInfo.theirs = true
		changed = true
	}
	if key.to == name && !was.destInfo.theirs {
		was.destInfo.theirs = true
		changed = true
	}
	if changed {
		f.all[key] = was
		f.told++
	}
}

func (f *firstTries) latchTheirsAll(name string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	now := f.clock()
	for key, was := range f.all {
		if now.Sub(was.at) >= firstTryKept {
			delete(f.all, key)
			continue
		}
		changed := false
		if key.from == name && !was.sourceInfo.theirs {
			was.sourceInfo.theirs = true
			changed = true
		}
		if key.to == name && !was.destInfo.theirs {
			was.destInfo.theirs = true
			changed = true
		}
		if changed {
			f.all[key] = was
			f.told++
		}
	}
}

func (f *firstTries) attachEvidence(key completedMutationKey, srcRow *metadata.Entry, srcInfo trackedInfo, dstRow *metadata.Entry, dstInfo trackedInfo) {
	f.mu.Lock()
	defer f.mu.Unlock()
	was, ok := f.all[key]
	if !ok {
		return
	}
	changed := false
	if srcInfo.probed && was.source == srcRow && !was.sourceInfo.theirs && !was.sourceInfo.probed {
		was.sourceInfo = srcInfo
		changed = true
	}
	if dstInfo.probed && was.dest == dstRow && !was.destInfo.theirs && !was.destInfo.probed {
		was.destInfo = dstInfo
		changed = true
	}
	if changed {
		f.all[key] = was
	}
}

// none reports that no rename is remembered.
func (f *firstTries) none() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.all) == 0
}

// tracks reports whether any active remembered rename involves name.
func (f *firstTries) tracks(name string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.all) == 0 {
		return false
	}
	now := f.clock()
	for key, was := range f.all {
		if now.Sub(was.at) >= firstTryKept {
			delete(f.all, key)
			continue
		}
		if key.from == name || key.to == name {
			return true
		}
	}
	return false
}

// uploadedHere advances waiting remembered renames when a verified upload of name
// completes with an exact confirmed server date, before subsequent local edits can
// change the tuple.
func (h *JuiceMountHandler) uploadedHere(name string, row *metadata.Entry, sum []byte) {
	if row == nil || !row.MtimeNsecKnown || h.firstTries.none() {
		return
	}
	kept := *row
	var info trackedInfo
	if len(sum) == sha256.Size {
		copy(info.sha256[:], sum)
		info.hasHash = true
		info.probed = true
	}
	h.firstTries.followInfo(name, func(_ *metadata.Entry, _ trackedInfo) (*metadata.Entry, trackedInfo, bool) {
		return &kept, info, true
	})
}

// beforeChange is the row of name for changedHere, nil when no rename waits for it.
func (h *JuiceMountHandler) beforeChange(name string) *metadata.Entry {
	if !h.firstTries.tracks(name) {
		return nil
	}
	return h.shownRow(name)
}

// changedHere says that this Mac changed the file's metadata (e.g. its date) at name
// where it is: before is the row that it showed there (beforeChange), after the exact
// confirmed row that it shows now. A rename that wrote before down follows while
// keeping its content digest; one that already observed divergence stays diverged.
func (h *JuiceMountHandler) changedHere(name string, before, after *metadata.Entry) {
	if before == nil || after == nil || !after.MtimeNsecKnown {
		return
	}
	kept := *after
	h.firstTries.followInfo(name, func(was *metadata.Entry, info trackedInfo) (*metadata.Entry, trackedInfo, bool) {
		if info.theirs || was == nil || !h.sameVersion(was, before) {
			return was, info, false
		}
		// Setting mtime changes ctime without changing bytes: keep the recorded
		// content hash and clear ctime so any later content rewrite is caught.
		info.ctimeNs = 0
		return &kept, info, true
	})
}

// changedHereVerified says that this Mac completed a verified in-place write or cut at
// name whose post-op server state matches our expected bytes and exact server mtime.
func (h *JuiceMountHandler) changedHereVerified(name string, before, after *metadata.Entry, ctimeNs int64, sum [32]byte, hasHash bool) {
	if before == nil || after == nil || !after.MtimeNsecKnown {
		return
	}
	kept := *after
	h.firstTries.followInfo(name, func(was *metadata.Entry, info trackedInfo) (*metadata.Entry, trackedInfo, bool) {
		if info.theirs || was == nil || !h.sameVersion(was, before) {
			return was, info, false
		}
		next := trackedInfo{
			ctimeNs: ctimeNs,
			sha256:  sum,
			hasHash: hasHash,
			probed:  ctimeNs != 0 || hasHash,
		}
		return &kept, next, true
	})
}

// tries runs one try of the rename of from to to.
func (jfs *juiceFS) tries(from, to string, try func() error) error {
	h, key := jfs.handler, jfs.mutationKey("rename", from, to)
	firstTime := false
	for looks := 0; ; looks++ {
		told := h.firstTries.words()
		source, dest := h.shownRow(from), h.shownRow(to)
		var next firstTry
		if was, again := h.firstTries.of(key); again {
			firstTime = false
			next.source, next.sourceInfo = h.advanceTracked(from, was.source, was.sourceInfo, source)
			next.dest, next.destInfo = h.advanceTracked(to, was.dest, was.destInfo, dest)
		} else {
			firstTime = true
			next.source, next.dest = source, dest
		}
		// A file that this Mac writes into all the time must not hold the rename up.
		if h.firstTries.put(key, next, told, looks == 3) {
			break
		}
	}
	tryStart := time.Now()
	err := try()
	if h.firstTries.answered(key, err) && firstTime && time.Since(tryStart) < 500*time.Millisecond && !liveness.InDoubt() {
		h.captureTracked(key, from, to)
	}
	return err
}

func (h *JuiceMountHandler) captureTracked(key completedMutationKey, from, to string) {
	d := h.drainer.Load()
	if d == nil || pin.IsOffline() || liveness.InDoubt() {
		return
	}
	was, ok := h.firstTries.of(key)
	if !ok {
		return
	}
	srcInfo := h.probeServerFile(d, from, was.source)
	dstInfo := h.probeServerFile(d, to, was.dest)
	h.firstTries.attachEvidence(key, was.source, srcInfo, was.dest, dstInfo)
}

func (d *Drainer) lookNowBounded(rt drainRoute, name string, timeout time.Duration) (unix.Stat_t, error) {
	if rt.active() {
		return d.nsLstatUnixBounded(rt, name, timeout)
	}
	st, err, ok := lstatUnixWithTimeout(d.backendPath(name), timeout)
	if !ok {
		return st, errFUSETimeout
	}
	if err != nil || st.Mode&unix.S_IFMT != unix.S_IFREG {
		return st, err
	}
	return d.askServer(name, st)
}

func (h *JuiceMountHandler) probeServerFile(d *Drainer, name string, row *metadata.Entry) trackedInfo {
	if row == nil || !row.Mode.IsRegular() || row.LocalOnly {
		return trackedInfo{}
	}
	if spool := h.spool.Load(); spool != nil && spool.waitsForUpload(name) {
		return trackedInfo{}
	}
	rt := d.nsRoute()
	st, err := d.lookNowBounded(rt, d.backendPath(name), lateRenameProbeTimeout)
	if err != nil || st.Mode&unix.S_IFMT != unix.S_IFREG {
		return trackedInfo{}
	}
	if !h.store.SameFile(row.Inode, uint64(st.Ino)) || st.Size != row.Size { //nolint:unconvert // int types differ on Darwin
		return trackedInfo{}
	}
	if row.MtimeNsecKnown && st.Mtim.Nano() != row.Mtime.UnixNano() {
		return trackedInfo{}
	}
	info := trackedInfo{ctimeNs: st.Ctim.Nano(), probed: true}
	if sum, ok := d.hashServerFile(rt, d.backendPath(name), uint64(st.Ino), st.Size); ok { //nolint:unconvert // int types differ on Darwin
		info.sha256 = sum
		info.hasHash = true
	}
	return info
}

func (d *Drainer) hashServerFile(rt drainRoute, rel string, ino uint64, size int64) ([32]byte, bool) {
	var zero [32]byte
	if size < 0 || size > comparedInACall {
		return zero, false
	}
	f, err := d.nsOpenRead(rt, rel)
	if err != nil {
		return zero, false
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil || !fi.Mode().IsRegular() || statInode(fi) != ino || fi.Size() != size {
		return zero, false
	}
	hasher := sha256.New()
	if size > 0 {
		if n, err := io.Copy(hasher, io.NewSectionReader(f, 0, size+1)); err != nil || n != size {
			return zero, false
		}
	}
	fi2, err := f.Stat()
	if err != nil || statInode(fi2) != ino || fi2.Size() != size ||
		fileCtimeNs(fi2) != fileCtimeNs(fi) || !fi2.ModTime().Equal(fi.ModTime()) {
		return zero, false
	}
	var sum [32]byte
	copy(sum[:], hasher.Sum(nil))
	return sum, true
}

func fileCtimeNs(info os.FileInfo) int64 {
	if info == nil {
		return 0
	}
	if ei, ok := info.(engineFileInfo); ok {
		return ei.a.Ctime.UnixNano()
	}
	if st, ok := info.Sys().(*syscall.Stat_t); ok {
		return statCtimeNs(st)
	}
	return 0
}

func (h *JuiceMountHandler) shownRow(name string) *metadata.Entry {
	row := h.store.LookupByPath(name)
	if row == nil {
		return nil
	}
	kept := *row
	return &kept
}

// advanceTracked returns what to keep for name at a later try: the tracked row and
// its divergence/content info. Once divergence is observed, it stays latched until
// a verified whole-file replacement by this Mac clears it.
func (h *JuiceMountHandler) advanceTracked(name string, first *metadata.Entry, info trackedInfo, now *metadata.Entry) (*metadata.Entry, trackedInfo) {
	if now == nil {
		return first, info
	}
	if info.theirs {
		if h.madeHere(name, now) {
			return now, trackedInfo{}
		}
		return first, info
	}
	if h.byTeammate(name, first, now) {
		info.theirs = true
		return first, info
	}
	if first != nil && h.sameVersion(first, now) {
		if first.MtimeNsecKnown && !now.MtimeNsecKnown {
			return first, info
		}
		return now, info
	}
	return now, trackedInfo{}
}

// byTeammate reports that row now of name shows a file, or a version of one, that a
// teammate made after this Mac showed first there. A folder or a link at the name is
// none: the rename gets the answer that it always got.
func (h *JuiceMountHandler) byTeammate(name string, first, now *metadata.Entry) bool {
	if now == nil || !now.Mode.IsRegular() || first != nil && h.sameVersion(first, now) {
		return false
	}
	return !h.madeHere(name, now)
}

func (h *JuiceMountHandler) sameVersion(a, b *metadata.Entry) bool {
	if a.Size != b.Size || !h.store.SameFile(a.Inode, b.Inode) {
		return false
	}
	if a.MtimeNsecKnown && b.MtimeNsecKnown {
		return a.Mtime.UnixNano() == b.Mtime.UnixNano()
	}
	if !a.MtimeNsecKnown {
		// An uncertain/approximate remembered date cannot authorize replacing
		// a confirmed exact server version across a two-second window.
		return !b.MtimeNsecKnown && a.Mtime.Equal(b.Mtime)
	}
	return a.Mtime.Sub(b.Mtime).Abs() <= 2*time.Second // see sameDate
}

// madeHere reports that row shows a whole file of this Mac at name: a save that waits, or
// one that arrived and is as its upload left it. The mark of an own write or date
// (metadata/own_marks.go) is no proof: it says who changed the file last, and not whose
// version was changed.
func (h *JuiceMountHandler) madeHere(name string, row *metadata.Entry) bool {
	if row.LocalOnly {
		return true
	}
	if spool := h.spool.Load(); spool != nil && spool.waitsForUpload(name) {
		return true
	}
	return h.store.UploadedAs(name, h.fileOf(row.Inode), row.Size, row.Mtime, row.MtimeNsecKnown)
}

func (h *JuiceMountHandler) contentChangedOnServer(name string, first *metadata.Entry, info trackedInfo) bool {
	d := h.drainer.Load()
	if d == nil || pin.IsOffline() || liveness.InDoubt() || first.LocalOnly {
		return false
	}
	if spool := h.spool.Load(); spool != nil && spool.waitsForUpload(name) {
		return false
	}
	rt := d.nsRoute()
	st, err := d.lookNowBounded(rt, d.backendPath(name), lateRenameProbeTimeout)
	if err != nil || st.Mode&unix.S_IFMT != unix.S_IFREG {
		return false
	}
	if !h.store.SameFile(first.Inode, uint64(st.Ino)) || st.Size != first.Size { //nolint:unconvert // int types differ on Darwin
		return true
	}
	if first.MtimeNsecKnown && st.Mtim.Nano() != first.Mtime.UnixNano() {
		return true
	}
	if info.ctimeNs != 0 && st.Ctim.Nano() == info.ctimeNs {
		return false
	}
	if info.hasHash {
		sum, ok := d.hashServerFile(rt, d.backendPath(name), uint64(st.Ino), st.Size) //nolint:unconvert // int types differ on Darwin
		if !ok {
			return true
		}
		return sum != info.sha256
	}
	return info.ctimeNs != 0
}

// teammateSince reports that name shows a teammate's version that was not there when the
// program first asked for this rename. first is what was there then.
func (jfs *juiceFS) teammateSince(from, to, name string) (first *metadata.Entry, yes bool) {
	h, key := jfs.handler, jfs.mutationKey("rename", from, to)
	was, ok := h.firstTries.of(key)
	if !ok {
		return nil, false
	}
	info := was.destInfo
	if first = was.dest; name == from {
		first, info = was.source, was.sourceInfo
	}
	now := h.store.LookupByPath(name)
	if now == nil || !now.Mode.IsRegular() {
		return first, false
	}
	if info.theirs {
		if h.madeHere(name, now) {
			return first, false
		}
		return first, true
	}
	if h.byTeammate(name, first, now) {
		h.firstTries.latchTheirs(key, name)
		return first, true
	}
	if first != nil && (info.ctimeNs != 0 || info.hasHash) && h.contentChangedOnServer(name, first, info) {
		h.firstTries.latchTheirs(key, name)
		return first, true
	}
	return first, false
}
