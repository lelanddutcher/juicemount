package nfs

import (
	"context"
	"fmt"
	"github.com/lelanddutcher/juicemount/internal/metrics"
	"os"
	"path"
	"path/filepath"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/netprofile"
	"github.com/lelanddutcher/juicemount/metadata"
)

// aheadBin makes a folder "bin" of n clips on the stand-in volume and in the
// list, on a fast link. Clip i holds its own name.
func aheadBin(t *testing.T, n int) (*juiceFS, string) {
	t.Helper()
	jfs, _, _, root := newSpoolWiredHandlerNoDrain(t)
	overlapClass(t, netprofile.ClassFast)
	// The metadata server's word on a file is the stand-in volume's own.
	jfs.handler.testFileVersion = func(rel string, ino uint64) (string, error) {
		info, err := os.Lstat(filepath.Join(root, rel))
		if err != nil || inodeOf(info) != ino {
			return "", metadata.ErrOtherFile
		}
		return fmt.Sprint(info.ModTime().UnixNano(), info.Size()), nil
	}
	if err := os.Mkdir(filepath.Join(root, "bin"), 0o755); err != nil {
		t.Fatal(err)
	}
	info, _ := os.Stat(filepath.Join(root, "bin"))
	if err := jfs.handler.store.Insert(metadata.MakeEntry("bin", true, 0, info.ModTime(), inodeOf(info))); err != nil {
		t.Fatal(err)
	}
	for i := range n {
		aheadFile(t, jfs, root, aheadClip(i), aheadClip(i))
	}
	return jfs, root
}

func aheadClip(i int) string { return fmt.Sprintf("bin/c%04d.mov", i) }

// aheadFile writes a file on the stand-in volume and gives it a row.
func aheadFile(t *testing.T, jfs *juiceFS, root, rel, body string) uint64 {
	t.Helper()
	p := filepath.Join(root, rel)
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(p)
	if err != nil {
		t.Fatal(err)
	}
	row := metadata.MakeEntry(rel, false, info.Size(), info.ModTime(), inodeOf(info))
	row.Mode = 0o644
	if err := jfs.handler.store.Insert(row); err != nil {
		t.Fatal(err)
	}
	return row.Inode
}

// aheadRead is one READ of a file's start, as the NFS server does it.
func aheadRead(t *testing.T, jfs *juiceFS, rel string) string {
	t.Helper()
	f, err := jfs.OpenFile(rel, os.O_RDONLY, 0)
	if err != nil {
		t.Fatalf("open %s: %v", rel, err)
	}
	defer f.Close()
	buf := make([]byte, 64)
	n, _ := f.ReadAt(buf, 0)
	return string(buf[:n])
}

func aheadInode(t *testing.T, jfs *juiceFS, rel string) uint64 {
	t.Helper()
	e := jfs.handler.store.LookupByPath(rel)
	if e == nil {
		t.Fatalf("no row for %s", rel)
	}
	return e.Inode
}

func aheadWait(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(10 * time.Second); !ok(); time.Sleep(time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("timed out: %s", what)
		}
	}
}

// queued takes the opens that follow has queued, without running them.
func queued(a *openAhead) []string {
	var out []string
	for {
		select {
		case rel := <-a.jobs:
			out = append(out, rel)
		default:
			return out
		}
	}
}

// A client that reads the start of each file of a folder, in the folder's
// order, finds the next files open: its READ takes the handle from the pool.
func TestOpenAheadOpensTheNextFilesOfAWalk(t *testing.T) {
	jfs, _ := aheadBin(t, 200)
	h := jfs.handler
	before := openAheadOpens.Load()
	for i := range openAheadStart {
		if got := aheadRead(t, jfs, aheadClip(i)); got != aheadClip(i) {
			t.Fatalf("clip %d reads %q", i, got)
		}
	}
	next := aheadInode(t, jfs, aheadClip(openAheadStart))
	aheadWait(t, "the next clip is not opened ahead", func() bool { return h.reads.pooled(next) })
	for i := openAheadStart; i < 100; i++ {
		if got := aheadRead(t, jfs, aheadClip(i)); got != aheadClip(i) {
			t.Fatalf("clip %d reads %q", i, got)
		}
	}
	aheadWait(t, "no clip beyond the client's place is open",
		func() bool { return h.reads.pooled(aheadInode(t, jfs, aheadClip(100))) })
	opened := openAheadOpens.Load() - before
	if opened < 50 {
		t.Fatalf("%d clips opened ahead of a walk of 100, want most of them", opened)
	}
	// Never further than openAheadMost beyond the last clip the client read.
	time.Sleep(50 * time.Millisecond)
	for i := 100 + openAheadMost; i < 200; i++ {
		if h.reads.pooled(aheadInode(t, jfs, aheadClip(i))) {
			t.Fatalf("clip %d is open, %d beyond the client's place: the limit is %d", i, i-99, openAheadMost)
		}
	}
}

// One file read, two files read, or files read here and there are no walk.
func TestOpenAheadNeedsFilesInARow(t *testing.T) {
	jfs, _ := aheadBin(t, 200)
	a := newOpenAhead(jfs.handler) // not started: follow is called by hand
	now := time.Now()
	step := func(i int) { now = now.Add(time.Millisecond); a.follow(aheadClip(i), now) }
	for i := range openAheadStart - 1 {
		step(i)
	}
	if q := queued(a); len(q) != 0 {
		t.Fatalf("%d opens queued after %d files in a row, want none before %d", len(q), openAheadStart-1, openAheadStart)
	}
	for _, i := range []int{50, 120, 20, 180, 90} {
		step(i)
	}
	if q := queued(a); len(q) != 0 {
		t.Fatalf("%d opens queued for files read here and there: %v", len(q), q)
	}
	for i := 100; i < 100+openAheadStart; i++ {
		step(i)
	}
	q := queued(a)
	if len(q) != openAheadFirst || q[0] != aheadClip(100+openAheadStart) {
		t.Fatalf("after %d files in a row: %d opens queued, first %v; want the next %d", openAheadStart, len(q), q, openAheadFirst)
	}
}

// The lead grows with the walk and stops at openAheadMost.
func TestOpenAheadLeadIsBounded(t *testing.T) {
	jfs, _ := aheadBin(t, 400)
	a := newOpenAhead(jfs.handler)
	now := time.Now()
	most := 0
	for i := range 300 {
		now = now.Add(time.Millisecond)
		a.follow(aheadClip(i), now)
		queued(a)
		if a.upto-(i+1) > most {
			most = a.upto - (i + 1)
		}
	}
	if most != openAheadMost {
		t.Fatalf("the furthest open was %d files ahead of the client, want %d", most, openAheadMost)
	}
}

// A pause ends the walk: the next file starts the count again.
func TestOpenAheadPauseEndsTheWalk(t *testing.T) {
	jfs, _ := aheadBin(t, 50)
	a := newOpenAhead(jfs.handler)
	now := time.Now()
	for i := range openAheadStart - 1 {
		now = now.Add(time.Millisecond)
		a.follow(aheadClip(i), now)
	}
	now = now.Add(openAheadGap + time.Millisecond)
	a.follow(aheadClip(openAheadStart-1), now)
	if q := queued(a); len(q) != 0 {
		t.Fatalf("%d opens queued for a file read after a pause", len(q))
	}
}

// Finder asks for "._" files and .DS_Store between the clips. They are no
// step of the walk, do not end it, and are not opened ahead; nor is a folder.
func TestOpenAheadIgnoresFinderFiles(t *testing.T) {
	jfs, root := aheadBin(t, 50)
	// Names that sort before "._": the Finder files then come next in order.
	for i := range openAheadStart {
		aheadFile(t, jfs, root, fmt.Sprintf("bin/!%d.mov", i), "x")
	}
	aheadFile(t, jfs, root, "bin/._c0003.mov", "tag")
	aheadFile(t, jfs, root, "bin/.DS_Store", "view")
	if err := os.Mkdir(filepath.Join(root, "bin", "#sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	info, _ := os.Stat(filepath.Join(root, "bin", "#sub"))
	if err := jfs.handler.store.Insert(metadata.MakeEntry("bin/#sub", true, 0, info.ModTime(), inodeOf(info))); err != nil {
		t.Fatal(err)
	}
	a := newOpenAhead(jfs.handler)
	now := time.Now()
	for i := range openAheadStart {
		now = now.Add(time.Millisecond)
		a.follow(fmt.Sprintf("bin/!%d.mov", i), now)
		listed := a.listed
		a.follow(fmt.Sprintf("bin/._c%04d.mov", i), now.Add(time.Microsecond))
		a.follow("bin/.DS_Store", now.Add(time.Microsecond))
		if a.listed != listed {
			t.Fatal("a Finder file made the server read the folder's order again: that is the whole list of the folder, for every file of it")
		}
	}
	q := queued(a)
	if len(q) != openAheadFirst || q[0] != aheadClip(0) {
		t.Fatalf("%d opens queued, first %v; want the %d clips after the walk: the Finder files ended it or were counted", len(q), q, openAheadFirst)
	}
	for _, rel := range q {
		if cacheableMetaName(path.Base(rel)) || rel == "bin/#sub" {
			t.Fatalf("%s is queued to be opened ahead", rel)
		}
	}
}

// The first bytes are read ahead on a fast link only: on a medium link the
// volume would fetch a whole block for each file over a far connection.
func TestOpenAheadReadsFirstBytesOnAFastLinkOnly(t *testing.T) {
	jfs, _ := aheadBin(t, 4)
	a := newOpenAhead(jfs.handler)
	opens, reads := openAheadOpens.Load(), openAheadReads.Load()
	a.open(aheadClip(0))
	if openAheadOpens.Load() != opens+1 || openAheadReads.Load() != reads+1 {
		t.Fatal("on a fast link the clip was not opened and read ahead")
	}
	overlapClass(t, netprofile.ClassMedium)
	a.open(aheadClip(1))
	if openAheadOpens.Load() != opens+2 {
		t.Fatal("on a medium link the clip was not opened ahead")
	}
	if openAheadReads.Load() != reads+1 {
		t.Fatal("on a medium link the clip's first bytes were read ahead")
	}
}

// No speculative work offline, on a slow or metered link, or where a test
// forbids every read of the volume.
func TestOpenAheadOnlyOnAGoodLink(t *testing.T) {
	walk := func(a *openAhead) int {
		now := time.Now()
		for i := range openAheadStart + 3 {
			now = now.Add(time.Millisecond)
			a.follow(aheadClip(i), now)
		}
		return len(queued(a))
	}
	t.Run("offline", func(t *testing.T) {
		jfs, _ := aheadBin(t, 50)
		pin.SetOffline(true)
		defer pin.SetOffline(false)
		if n := walk(newOpenAhead(jfs.handler)); n != 0 {
			t.Fatalf("%d opens queued offline", n)
		}
	})
	for _, class := range []netprofile.LinkClass{netprofile.ClassSlow, netprofile.ClassMetered} {
		t.Run(class.String(), func(t *testing.T) {
			jfs, _ := aheadBin(t, 50)
			overlapClass(t, class)
			if n := walk(newOpenAhead(jfs.handler)); n != 0 {
				t.Fatalf("%d opens queued on a %s link", n, class)
			}
		})
	}
	t.Run("no read of the volume allowed", func(t *testing.T) {
		jfs, _ := aheadBin(t, 50)
		jfs.handler.testRefuseFUSEContentReads = true
		if n := walk(newOpenAhead(jfs.handler)); n != 0 {
			t.Fatalf("%d opens queued although reads of the volume are refused", n)
		}
	})
	t.Run("medium link", func(t *testing.T) {
		jfs, _ := aheadBin(t, 50)
		overlapClass(t, netprofile.ClassMedium)
		if n := walk(newOpenAhead(jfs.handler)); n == 0 {
			t.Fatal("nothing queued on a medium link")
		}
	})
}

// A file whose READ does not go to the volume is not opened there: a save
// that is written or waits for its upload, a file with a writer, a file that
// is only in the list.
func TestOpenAheadLeavesSavesAlone(t *testing.T) {
	jfs, _ := aheadBin(t, 10)
	h := jfs.handler
	a := newOpenAhead(h)
	opened := func(rel string) bool {
		before := openAheadOpens.Load()
		a.open(rel)
		return openAheadOpens.Load() != before
	}

	if !opened(aheadClip(0)) {
		t.Fatal("an ordinary clip was not opened: the checks below would prove nothing")
	}
	if opened(aheadClip(0)) {
		t.Fatal("a clip that is open already was opened again")
	}
	h.incActiveWriter(aheadClip(1))
	if opened(aheadClip(1)) {
		t.Fatal("a clip with a writer was opened ahead")
	}
	h.decActiveWriter(aheadClip(1))

	f, err := jfs.Create("bin/new.mov") // a save that waits: it is in the spool, not on the volume
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("new")); err != nil {
		t.Fatal(err)
	}
	if opened("bin/new.mov") {
		t.Fatal("a save that is being written was opened on the volume")
	}
	f.Close()
	if opened("bin/new.mov") {
		t.Fatal("a save that waits for its upload was opened on the volume")
	}

	// A save over a clip of the volume, made without the link: it waits in
	// the spool when the link is back. Its READ comes from the spool, and the
	// volume has the former version.
	wasOffline := pin.IsOffline()
	pin.SetOffline(true)
	t.Cleanup(func() { pin.SetOffline(wasOffline) })
	if cut, err := jfs.TruncateFile(aheadClip(3), 0); err != nil || !cut {
		t.Fatalf("the save over a clip did not start in the spool: %v, %v", cut, err)
	}
	over, err := jfs.OpenFile(aheadClip(3), os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := over.Write([]byte("a new version")); err != nil {
		t.Fatal(err)
	}
	over.Close()
	pin.SetOffline(wasOffline)
	if row := h.store.LookupByPath(aheadClip(3)); row == nil || row.LocalOnly || syntheticInode(row.Inode) {
		t.Fatalf("the saved-over clip has the row %+v: this case would prove nothing about the spool", row)
	}
	if opened(aheadClip(3)) {
		t.Fatal("a clip with a waiting save over it was opened on the volume")
	}

	row := *h.store.LookupByPath(aheadClip(2))
	row.LocalOnly = true
	if err := h.store.Insert(&row); err != nil {
		t.Fatal(err)
	}
	if opened(aheadClip(2)) {
		t.Fatal("a file that is only in the list was opened ahead")
	}
	if opened("bin") || opened("bin/none.mov") {
		t.Fatal("a folder or a missing name was opened ahead")
	}
}

// A handle opened ahead that the client does not use is closed again after
// openAheadKeep. One that the client used stays, as any read handle does.
func TestOpenAheadClosesWhatNobodyRead(t *testing.T) {
	jfs, _ := aheadBin(t, 10)
	h := jfs.handler
	a := newOpenAhead(h)
	a.open(aheadClip(0))
	a.open(aheadClip(1))
	unused, used := aheadInode(t, jfs, aheadClip(0)), aheadInode(t, jfs, aheadClip(1))
	if !h.reads.pooled(unused) || !h.reads.pooled(used) {
		t.Fatal("the clips were not opened ahead")
	}
	time.Sleep(2 * time.Millisecond)
	if got := aheadRead(t, jfs, aheadClip(1)); got != aheadClip(1) {
		t.Fatalf("read %q", got)
	}
	a.sweep(time.Now().Add(openAheadKeep - time.Second))
	if !h.reads.pooled(unused) {
		t.Fatalf("an unused handle was closed before %v", openAheadKeep)
	}
	a.sweep(time.Now().Add(openAheadKeep + time.Second))
	if h.reads.pooled(unused) {
		t.Fatalf("an unused handle opened ahead is still open after %v", openAheadKeep)
	}
	if !h.reads.pooled(used) {
		t.Fatal("the handle that the client used was closed")
	}
}

// A teammate replaces or changes a file that was opened ahead. Once the list
// knows, a READ gets the new bytes: the handle opened ahead is not used.
func TestOpenAheadDoesNotOutliveATeammatesChange(t *testing.T) {
	jfs, root := aheadBin(t, 10)
	h := jfs.handler
	a := newOpenAhead(h)

	// Replaced: another file at the name, as a save by rename makes.
	rel := aheadClip(3)
	a.open(rel)
	former := aheadInode(t, jfs, rel)
	if !h.reads.pooled(former) {
		t.Fatal("the clip was not opened ahead")
	}
	tmp := filepath.Join(root, "bin", "tmp")
	if err := os.WriteFile(tmp, []byte("the teammate's version"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, filepath.Join(root, rel)); err != nil {
		t.Fatal(err)
	}
	info, _ := os.Stat(filepath.Join(root, rel))
	h.onContentInvalidated(rel, false) // what the change feed calls before it changes the row
	row := metadata.MakeEntry(rel, false, info.Size(), info.ModTime(), inodeOf(info))
	row.Mode = 0o644
	if err := h.store.Insert(row); err != nil {
		t.Fatal(err)
	}
	if got := aheadRead(t, jfs, rel); got != "the teammate's version" {
		t.Fatalf("after a teammate replaced the clip, a READ gives %q", got)
	}

	// Changed in place: the same file, other bytes.
	rel = aheadClip(4)
	a.open(rel)
	ino := aheadInode(t, jfs, rel)
	if !h.reads.pooled(ino) {
		t.Fatal("the clip was not opened ahead")
	}
	if err := os.WriteFile(filepath.Join(root, rel), []byte("edited in place"), 0o644); err != nil {
		t.Fatal(err)
	}
	h.onContentInvalidated(rel, false)
	aheadWait(t, "the handle opened ahead outlived the teammate's edit", func() bool { return !h.reads.pooled(ino) })
}

// The pool tells its listener of every lease but the open-ahead's own, and
// the listener's cost for a READ of the same file is one compare.
func TestOpenAheadHearsOnlyTheClient(t *testing.T) {
	eng := newPoolMockEngine()
	reads := newReadHandlePool(eng, 0, 0)
	defer reads.Stop()
	var heard []string
	reads.used = func(rel string) { heard = append(heard, rel) }
	for _, ctx := range []context.Context{context.Background(), context.WithValue(context.Background(), aheadOpenKey{}, true)} {
		l, err := reads.acquireCtx(ctx, NodeRef{Ino: 7, RelPath: "bin/a.mov"})
		if err != nil {
			t.Fatal(err)
		}
		l.Release()
	}
	if len(heard) != 1 || heard[0] != "bin/a.mov" {
		t.Fatalf("the listener heard %v, want the client's lease only", heard)
	}
}

// JM_OPEN_AHEAD=0 turns it off.
func TestOpenAheadCanBeTurnedOff(t *testing.T) {
	jfs, _ := aheadBin(t, 20)
	prev := openAheadOff
	openAheadOff = true
	defer func() { openAheadOff = prev }()
	before := openAheadOpens.Load()
	for i := range 10 {
		aheadRead(t, jfs, aheadClip(i))
	}
	time.Sleep(50 * time.Millisecond)
	if n := openAheadOpens.Load() - before; n != 0 {
		t.Fatalf("%d clips opened ahead although it is turned off", n)
	}
}

// poolHandle is the pooled read handle of ino, or nil.
func poolHandle(p *readHandlePool, ino uint64) ReadHandle {
	p.mu.Lock()
	defer p.mu.Unlock()
	if e := p.entries[ino]; e != nil {
		return e.h
	}
	return nil
}

// A READ is not older for a handle opened ahead. The teammate changes or
// replaces the file after it was opened ahead, and this Mac's list has not
// heard of it: the first READ still gets the teammate's bytes, as a READ that
// opens the file itself does.
func TestOpenAheadReadIsAsFreshAsItsOwnOpen(t *testing.T) {
	jfs, root := aheadBin(t, 10)
	h := jfs.handler
	a := newOpenAhead(h)
	refused := openAheadRefused.Load()

	// Unchanged: the READ uses the handle that was opened ahead.
	a.open(aheadClip(0))
	ino := aheadInode(t, jfs, aheadClip(0))
	ahead := poolHandle(h.reads, ino)
	if ahead == nil {
		t.Fatal("the clip was not opened ahead")
	}
	if got := aheadRead(t, jfs, aheadClip(0)); got != aheadClip(0) {
		t.Fatalf("read %q", got)
	}
	if poolHandle(h.reads, ino) != ahead || openAheadRefused.Load() != refused {
		t.Fatal("the READ of an unchanged file did not use the handle opened ahead")
	}

	// Changed in place, with other dates.
	rel := aheadClip(1)
	a.open(rel)
	if poolHandle(h.reads, aheadInode(t, jfs, rel)) == nil {
		t.Fatal("the clip was not opened ahead")
	}
	p := filepath.Join(root, rel)
	if err := os.WriteFile(p, []byte("bin/EDIT.mov"), 0o644); err != nil { // the same length
		t.Fatal(err)
	}
	later := time.Now().Add(time.Second)
	if err := os.Chtimes(p, later, later); err != nil {
		t.Fatal(err)
	}
	if got := aheadRead(t, jfs, rel); got != "bin/EDIT.mov" {
		t.Fatalf("a READ after a teammate's edit gives %q", got)
	}
	if openAheadRefused.Load() != refused+1 {
		t.Fatal("the handle opened ahead was used although the file's dates had changed")
	}

	// Replaced by another file of the same name.
	rel = aheadClip(2)
	a.open(rel)
	former := aheadInode(t, jfs, rel)
	if poolHandle(h.reads, former) == nil {
		t.Fatal("the clip was not opened ahead")
	}
	tmp := filepath.Join(root, "bin", "tmp")
	if err := os.WriteFile(tmp, []byte("a teammate's save"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, filepath.Join(root, rel)); err != nil {
		t.Fatal(err)
	}
	f, err := jfs.OpenFile(rel, os.O_RDONLY, 0)
	if err == nil {
		f.Close()
	}
	if openAheadRefused.Load() != refused+2 || poolHandle(h.reads, former) != nil {
		t.Fatal("the handle of the former file was used after a teammate replaced the file")
	}
}

// Two READs come at once for a file opened ahead: the second one waits for
// the first one's look, and does not use the handle before it is checked.
func TestOpenAheadSecondReadWaitsForTheLook(t *testing.T) {
	jfs, _ := aheadBin(t, 4)
	h := jfs.handler
	a := newOpenAhead(h)
	a.open(aheadClip(0))
	ino := aheadInode(t, jfs, aheadClip(0))
	if poolHandle(h.reads, ino) == nil {
		t.Fatal("the clip was not opened ahead")
	}
	looking, answer := make(chan struct{}), make(chan struct{})
	h.testFileVersion = func(string, uint64) (string, error) {
		close(looking)
		<-answer
		return "", metadata.ErrOtherFile // changed
	}
	ref := readRefOf(ino, aheadClip(0))
	first := make(chan *readHandleLease, 1)
	go func() { l, _ := h.reads.acquire(ref); first <- l }()
	<-looking
	second := make(chan *readHandleLease, 1)
	go func() { l, _ := h.reads.acquire(ref); second <- l }()
	select {
	case l := <-second:
		l.Release()
		t.Fatal("a second READ got the handle while the first one's look was still out")
	case <-time.After(100 * time.Millisecond):
	}
	h.testFileVersion = func(string, uint64) (string, error) { return "", metadata.ErrOtherFile }
	close(answer)
	for _, c := range []chan *readHandleLease{first, second} {
		if l := <-c; l != nil {
			l.Release()
		}
	}
	if openAheadRefused.Load() == 0 {
		t.Fatal("the look was not counted")
	}
}

// Without a metadata server to ask, nothing is opened ahead.
func TestOpenAheadNeedsTheSecondLook(t *testing.T) {
	jfs, _ := aheadBin(t, 20)
	jfs.handler.testFileVersion = nil
	a := newOpenAhead(jfs.handler)
	now := time.Now()
	for i := range openAheadStart + 2 {
		now = now.Add(time.Millisecond)
		a.follow(aheadClip(i), now)
	}
	if q := queued(a); len(q) != 0 {
		t.Fatalf("%d opens queued although nobody can be asked about a file", len(q))
	}

	// Somebody can be asked, and gives no answer for this file, or says that
	// the name leads to another file: the list is behind the volume, and an
	// open by the name would open something else than the list has.
	for _, look := range []error{os.ErrDeadlineExceeded, metadata.ErrOtherFile} {
		jfs.handler.testFileVersion = func(string, uint64) (string, error) { return "", look }
		before := openAheadOpens.Load()
		a.open(aheadClip(1))
		if openAheadOpens.Load() != before || jfs.handler.reads.pooled(aheadInode(t, jfs, aheadClip(1))) {
			t.Fatalf("the look before the open said %v, and the file was opened", look)
		}
	}
}

// /metrics must show what the open-ahead did: without the three counts, a run
// on a Mac cannot tell "it did not run" from "it ran and did not help".
func TestOpenAheadIsReportedInMetrics(t *testing.T) {
	jfs, _ := aheadBin(t, 10)
	h := jfs.handler
	saved := currentFDStats.Load()
	t.Cleanup(func() { currentFDStats.Store(saved) })
	publishFDStatsSource(NewFDPool(), nil, nil)
	before := metrics.Default().Snapshot().FDPool
	if before == nil {
		t.Fatal("the metrics have no fd_pool section")
	}
	a := newOpenAhead(h)
	a.open(aheadClip(1))
	a.open(aheadClip(2))
	h.testFileVersion = func(string, uint64) (string, error) { return "another version", nil }
	aheadRead(t, jfs, aheadClip(1)) // the file "changed": the handle is refused
	ino := aheadInode(t, jfs, aheadClip(2))
	a.kept = []aheadHandle{{ino, time.Now()}}
	a.sweep(time.Now().Add(openAheadKeep)) // nobody read clip 2
	after := metrics.Default().Snapshot().FDPool
	if got := [3]int64{after.AheadOpens - before.AheadOpens, after.AheadChanged - before.AheadChanged, after.AheadUnused - before.AheadUnused}; got != [3]int64{2, 1, 1} {
		t.Fatalf("opened, changed, unused = %v, want [2 1 1]", got)
	}
}
