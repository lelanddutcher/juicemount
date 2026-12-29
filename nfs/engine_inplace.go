package nfs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"github.com/lelanddutcher/juicemount/internal/enginehost"
	"github.com/lelanddutcher/juicemount/metadata"
)

// WRITING INSIDE A FILE OF THE SERVER WITHOUT A MOUNT.
//
// A line added to a file, a change in its middle and a new length go to the
// server's file itself, and not through the local copy (save_in_place.go). With the
// mount that is a descriptor of the pool. Here it is a handle of the helper. The turn
// of a WRITE, the journal, the checks of the handle and the dates are the same for
// both (writeFile).
//
//   - The file is named by its inode, so the bytes never reach another file that got
//     its name. One look at the name, in the folder where the file was found, proves
//     before a change and after it that the file still has the name.
//   - A WRITE is answered when the server has it, as with the mount. So a COMMIT has
//     nothing to do, and a helper that dies takes no answered byte with it.
//   - A helper that died is started again within seconds. The request waits for it and
//     sends its change again: the same bytes to the same place. An error would make
//     macOS throw the bytes away, and `echo >>` does not even tell the person.
//   - The handle is opened for each request, beside the look at the name, and never
//     kept: an old handle would keep the length that the file had before a teammate's
//     change (juicefs patch 0045).

const (
	// inPlaceLooks is how long one look at the name counts within a request: as long as
	// the mount keeps the attributes of a file.
	inPlaceLooks = time.Second
	// inPlacePause is between two tries at a helper that is busy or starts again.
	inPlacePause = 25 * time.Millisecond
	// dropWait is how long the close of a handle after a failure is waited for.
	dropWait = 500 * time.Millisecond
	// inPlaceAtOnce leaves half of the lanes for writing (enginehost) to the uploads: a
	// change holds its lane until the server has the bytes. The WRITEs of one file take
	// turns, so this many files.
	inPlaceAtOnce = 8
)

// helperPatience is how long one step waits for a helper that is not there. It is more
// than a start takes, and less than the other requests for the file wait (lookPatience).
// A helper that dies again and again is started after 30 s at last. A WRITE that lost its
// helper waits for that: one step for its bytes, one to see what the server has
// (settleFailedMutation). Then it and the WRITEs behind it get "try later" until the next
// helper is there (graceLeftLocked).
var helperPatience = 12 * time.Second

// inPlaceTimeout bounds one change, from the first byte to the server's answer. The mount
// has no limit. Past it nobody knows whether the server has the change, so a slow link
// must not reach it: 1 MB beside a big copy took 12 s at 10 Mbit/s.
var inPlaceTimeout = 2 * time.Minute

// inPlaceFile is a file of the server that is open for one request.
type inPlaceFile struct {
	eng    *DirectEngine
	lanes  chan struct{}
	waits  *atomic.Int32 // the changes that wait for a lane
	parent NodeRef       // the folder where the file was found
	name   string        // its name there
	ino    uint64
	h      WriteHandle // nil after a failure: the next try opens the file again
	seen   *engineFileInfo
	seenAt time.Time
	pos    int64 // of Read, Write and Seek; NFS uses none of them
}

// openInPlace opens the file that filename leads to on the server.
func (jfs *juiceFS) openInPlace(filename string) (*inPlaceFile, error) {
	h := jfs.handler
	f := &inPlaceFile{eng: h.engine.(*DirectEngine), lanes: h.inPlaceLanes, waits: &h.inPlaceWaits}
	ctx, cancel := foregroundCtx() // the caller answers before that (turnOpenWait)
	defer cancel()
	err := f.steady(ctx, func() error {
		// The list of the app knows the file. To open it while the look at its name is
		// under way saves a round trip. Another file there is closed again, unchanged.
		ahead := make(chan WriteHandle, 1)
		var guess uint64
		if row := h.store.LookupByPath(strings.TrimPrefix(path.Clean("/"+filename), "/")); row != nil && !h.store.SavedOver(row.Inode, row.Path) {
			if on, known := h.store.FileOnVolume(row.Inode); known {
				guess = on
			}
		}
		go func() {
			var w WriteHandle
			if guess != 0 {
				w, _ = f.openInode(ctx, guess)
			}
			ahead <- w
		}()
		parent, name, a, err := jfs.findInPlace(ctx, f.eng, filename)
		if err == nil && !a.Mode.IsRegular() {
			err = notRegular(a.Mode)
		}
		if err != nil || a.Ino != guess {
			go func() {
				if w := <-ahead; w != nil {
					w.Close()
				}
			}()
		}
		if err != nil {
			return err
		}
		f.parent, f.name, f.ino = parent, name, a.Ino
		f.see(a)
		if a.Ino == guess {
			if f.h = <-ahead; f.h != nil {
				return nil
			}
		}
		return f.open(ctx)
	})
	if err != nil {
		return nil, err
	}
	return f, nil
}

// findInPlace looks filename up. The mirror knows the inode of the folder, which saves
// a round trip for each folder above it. That inode can be of a folder that a teammate
// moved away, so it counts only when the file of the request's handle is there.
func (jfs *juiceFS) findInPlace(ctx context.Context, eng *DirectEngine, filename string) (NodeRef, string, EngineMetaAttr, error) {
	h := jfs.handler
	rel, err := writeRel(filename, false)
	if err != nil {
		return NodeRef{}, "", EngineMetaAttr{}, err
	}
	dir, name := path.Split(path.Clean("/" + rel))
	parent := NodeRef{Ino: directRootInode}
	if dir != "/" {
		row := h.store.LookupByPath(dir[1 : len(dir)-1])
		if jfs.file != 0 && row != nil && row.IsDir && row.Inode != 0 && !syntheticInode(row.Inode) {
			parent = NodeRef{Ino: row.Inode, RelPath: row.Path}
			a, err := onLane(ctx, func() (EngineMetaAttr, error) { return eng.Lookup(ctx, parent, name) })
			if err == nil && h.store.SameFile(jfs.file, a.Ino) {
				return parent, name, a, nil
			}
		}
		if _, err = onLane(ctx, func() (struct{}, error) {
			parent, name, err = h.writeParent(ctx, eng, rel)
			return struct{}{}, err
		}); err != nil {
			return NodeRef{}, "", EngineMetaAttr{}, err
		}
	}
	a, err := onLane(ctx, func() (EngineMetaAttr, error) { return eng.Lookup(ctx, parent, name) })
	return parent, name, a, err
}

// onLane makes one call to the helper. When all lanes of its kind are taken, the client
// says so and has sent nothing.
func onLane[T any](ctx context.Context, call func() (T, error)) (T, error) {
	for {
		v, err := call()
		if !errors.Is(err, enginehost.ErrNoPlace) || !pauseInPlace(ctx) {
			return v, err
		}
	}
}

// pauseInPlace reports false when ctx ended.
func pauseInPlace(ctx context.Context) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(inPlacePause):
		return true
	}
}

// lost reports that err is not an answer of the helper: there is none, or it died before
// it answered.
func (e *DirectEngine) lost(err error) bool {
	if e.closed.Load() {
		return false
	}
	var refused *enginehost.StatusError
	if errors.Is(err, errNoHelper) || errors.As(err, &refused) && refused.Op == wire.OpHello {
		return true
	}
	if _, answered := hybridErr(err); answered || errors.Is(err, context.DeadlineExceeded) { // which is a net.Error too
		return false
	}
	var socket net.Error
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, enginehost.ErrClosed) ||
		errors.Is(err, net.ErrClosed) || errors.As(err, &socket)
}

// steady runs step, again if the helper was lost in it, until helperPatience is over.
// step can have done its work without an answer, so it must be one that can run twice.
// A call that ran out of time ends it: the helper can still work on the same bytes.
// What is not known in the end is "try later".
func (f *inPlaceFile) steady(ctx context.Context, step func() error) error {
	var since time.Time
	for {
		err := step()
		if err == nil {
			return nil
		}
		f.seen = nil
		if ctxEnd(ctx) == nil && f.eng.lost(err) {
			if since.IsZero() {
				since = time.Now()
			}
			f.drop()
			if time.Since(since) < helperPatience && pauseInPlace(ctx) {
				continue
			}
			return fmt.Errorf("%w: the engine helper is not there: %v", errFUSETimeout, err)
		}
		if ctxEnd(ctx) != nil || errors.Is(err, context.DeadlineExceeded) {
			return fmt.Errorf("%w: %v", errFUSETimeout, err)
		}
		return err
	}
}

func (f *inPlaceFile) see(a EngineMetaAttr) {
	f.seen, f.seenAt = &engineFileInfo{name: f.name, a: a}, time.Now()
}

func (f *inPlaceFile) openInode(ctx context.Context, ino uint64) (WriteHandle, error) {
	return onLane(ctx, func() (WriteHandle, error) {
		h, _, err := f.eng.OpenWrite(ctx, NodeRef{Ino: ino}, wire.OpenFlagWrite)
		if err != nil {
			return nil, err
		}
		return h, nil
	})
}

func (f *inPlaceFile) open(ctx context.Context) error {
	h, err := f.openInode(ctx, f.ino)
	if err == nil {
		f.h = h
	}
	return err
}

// drop gives up a handle after a failure. JuiceFS keeps the error of a write until the
// file is closed, so the close comes before the next look at the file and before the next
// open. It also sends what the helper still has, which can take as long as the change
// that failed, so the caller waits for it only dropWait.
func (f *inPlaceFile) drop() {
	h := f.h
	if h == nil {
		return
	}
	f.h = nil
	closed := make(chan struct{})
	go func() {
		defer close(closed)
		h.Close()
	}()
	select {
	case <-closed:
	case <-time.After(dropWait):
	}
}

// look is the file, if it still has its name. A name that is gone or has another file
// is a conflict, as with a descriptor of the mount (descriptorInfo).
func (f *inPlaceFile) look(ctx context.Context) (os.FileInfo, error) {
	if f.seen != nil && time.Since(f.seenAt) < inPlaceLooks {
		return *f.seen, nil
	}
	a, err := onLane(ctx, func() (EngineMetaAttr, error) { return f.eng.Lookup(ctx, f.parent, f.name) })
	switch {
	case errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ENOTDIR) || errors.Is(err, syscall.ESTALE):
		return nil, fmt.Errorf("%w: the open file is gone: %v", metadata.ErrMirrorConflict, err)
	case err != nil:
		return nil, err
	case a.Ino != f.ino:
		return nil, fmt.Errorf("%w: the name has another file", metadata.ErrMirrorConflict)
	}
	f.see(a)
	return *f.seen, nil
}

// Stat is look for a caller without a context.
func (f *inPlaceFile) Stat() (info os.FileInfo, err error) {
	ctx, cancel := foregroundCtx()
	defer cancel()
	err = f.steady(ctx, func() error { info, err = f.look(ctx); return err })
	return info, err
}

// hold takes a lane to the server for one change, for inPlaceTimeout at most.
func (f *inPlaceFile) hold() (ctx context.Context, release func(), err error) {
	ctx, cancel := context.WithTimeout(context.Background(), inPlaceTimeout)
	release = func() { <-f.lanes; cancel() }
	select {
	case f.lanes <- struct{}{}:
		return ctx, release, nil
	default:
	}
	f.waits.Add(1) // an operation of several rounds ends for it (write_rounds.go)
	defer f.waits.Add(-1)
	select {
	case f.lanes <- struct{}{}:
		return ctx, release, nil
	case <-ctx.Done():
		cancel()
		return nil, nil, errFUSETimeout
	}
}

// change runs one change until the server has it. After a helper was lost, the file is
// looked up and opened again first: a teammate can have put another one at the name.
func (f *inPlaceFile) change(step func(ctx context.Context) error) error {
	ctx, release, err := f.hold()
	if err != nil {
		return err
	}
	defer release()
	return f.changeOn(ctx, step)
}

// changeOn is change for a caller that has a lane.
func (f *inPlaceFile) changeOn(ctx context.Context, step func(ctx context.Context) error) error {
	err := f.steady(ctx, func() error {
		if f.h == nil {
			if _, err := f.look(ctx); err != nil {
				return err
			}
			if err := f.open(ctx); err != nil {
				return err
			}
		}
		return step(ctx)
	})
	f.seen = nil
	if err != nil {
		f.drop()
	}
	if errors.Is(err, syscall.ENOENT) || errors.Is(err, syscall.EBADF) || errors.Is(err, syscall.ESTALE) {
		// The file went away under the open handle: JuiceFS says EBADF then.
		err = fmt.Errorf("%w: the open file is gone: %v", metadata.ErrMirrorConflict, err)
	}
	return err
}

// WriteAt writes p at off, and returns when the server has it.
func (f *inPlaceFile) WriteAt(p []byte, off int64) (n int, err error) {
	wrote, err := f.WriteAll([]*gatherPart{{off: off, data: p}})
	return wrote[0], err
}

// WriteAll writes the parts in the order of the list, and returns when the server has
// all of them: one flush for all. It reports how many bytes of each the helper took.
// After a helper was lost all of them go to the next one again.
func (f *inPlaceFile) WriteAll(parts []*gatherPart) (wrote []int, err error) {
	wrote, _, err = f.WriteAllAttr(parts, nil)
	return wrote, err
}

// WriteAllAttr is WriteAll, optionally capturing the handle's post-sync server
// attributes before releasing the lane when wantAttr reports true.
func (f *inPlaceFile) WriteAllAttr(parts []*gatherPart, wantAttr func() bool) (wrote []int, attr *EngineMetaAttr, err error) {
	wrote = make([]int, len(parts))
	err = f.change(func(ctx context.Context) error {
		if err := putOn(ctx, f.h, parts, wrote); err != nil {
			return err
		}
		if _, err := onLane(ctx, func() (struct{}, error) { return struct{}{}, f.h.Sync(ctx, true) }); err != nil {
			return err
		}
		if wantAttr != nil && wantAttr() {
			if a, statErr := onLane(ctx, func() (EngineMetaAttr, error) { return f.h.Stat(ctx) }); statErr == nil {
				attr = &a
			}
		}
		return nil
	})
	return wrote, attr, err
}

// putOn gives the helper the parts, in the order of the list, through h. It reports in
// wrote how many bytes of each the helper took. The server does not have them yet.
func putOn(ctx context.Context, h WriteHandle, parts []*gatherPart, wrote []int) error {
	for i, part := range parts {
		n, err := onLane(ctx, func() (int, error) { return h.WriteAt(ctx, part.data, part.off) })
		if wrote[i] = n; err != nil {
			return err
		}
		if n != len(part.data) && len(parts) > 1 {
			return io.ErrShortWrite // the flush is of all or of none
		}
	}
	return nil
}

// THE STEPS OF AN OPERATION OF SEVERAL ROUNDS (write_rounds.go). The first round is
// written as WriteAll writes, with a mark for the flush (putFirst). Later rounds go
// through the same handle and are not tried again: their WRITEs still wait in the line
// (putMore). A mark starts the upload of what the helper has; sent waits until the
// blocks up to a mark are uploaded, and kept until the server has all of it.

// marks is the handle that f has open, when its helper can flush what is written so far
// while more is written (juicefs patch 0055).
func (f *inPlaceFile) marks() (soFarHandle, bool) {
	h, ok := f.h.(soFarHandle)
	return h, ok && h.CanMark()
}

// putFirst writes the parts of the first round and marks them. After a helper was lost
// all of them go to the next one again, as in WriteAll. flushed: this helper has no
// marks, and the server has the bytes already.
func (f *inPlaceFile) putFirst(ctx context.Context, parts []*gatherPart) (wrote []int, h soFarHandle, mark uint64, flushed bool, err error) {
	wrote = make([]int, len(parts))
	err = f.changeOn(ctx, func(ctx context.Context) error {
		if err := putOn(ctx, f.h, parts, wrote); err != nil {
			return err
		}
		var can bool
		if h, can = f.marks(); can {
			mark, err = onLane(ctx, func() (uint64, error) { return h.MarkSoFar(ctx) })
			return err
		}
		flushed = true
		_, err := onLane(ctx, func() (struct{}, error) { return struct{}{}, f.h.Sync(ctx, true) })
		return err
	})
	return wrote, h, mark, flushed, err
}

// putMore gives the helper the parts of a later round through h. Their upload does not
// begin before mark.
func (f *inPlaceFile) putMore(ctx context.Context, h soFarHandle, parts []*gatherPart) (wrote []int, err error) {
	wrote = make([]int, len(parts))
	return wrote, f.once(ctx, putOn(ctx, h, parts, wrote))
}

// mark starts the upload of what the helper got through h so far.
func (f *inPlaceFile) mark(ctx context.Context, h soFarHandle) (uint64, error) {
	mark, err := onLane(ctx, func() (uint64, error) { return h.MarkSoFar(ctx) })
	return mark, f.once(ctx, err)
}

// sent waits until the blocks of what went through h up to mark are uploaded. An error
// of the bytes is for kept to tell.
func (f *inPlaceFile) sent(ctx context.Context, h soFarHandle, mark uint64) error {
	_, err := onLane(ctx, func() (struct{}, error) { return struct{}{}, h.SentSoFar(ctx, mark) })
	return f.once(ctx, err)
}

// kept waits until the server has what went through h up to mark, and then looks at the
// name: the file must still have it, with the length size. Nothing in f changes, so the
// rounds can wait side by side.
func (f *inPlaceFile) kept(ctx context.Context, h soFarHandle, mark uint64, size int64) (EngineMetaAttr, error) {
	if _, err := onLane(ctx, func() (struct{}, error) { return struct{}{}, h.KeptSoFar(ctx, mark) }); err != nil {
		return EngineMetaAttr{}, f.once(ctx, err)
	}
	a, err := onLane(ctx, func() (EngineMetaAttr, error) { return f.eng.Lookup(ctx, f.parent, f.name) })
	switch {
	case errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ENOTDIR) || errors.Is(err, syscall.ESTALE):
		return a, fmt.Errorf("%w: the open file is gone: %v", metadata.ErrMirrorConflict, err)
	case err != nil:
		return a, f.once(ctx, err)
	case a.Ino != f.ino:
		return a, fmt.Errorf("%w: the name has another file", metadata.ErrMirrorConflict)
	case a.Size != size:
		return a, fmt.Errorf("%w: the file has another length", metadata.ErrMirrorConflict)
	}
	return a, nil
}

// once is the answer of a step that is not tried again, as steady and change name it.
func (f *inPlaceFile) once(ctx context.Context, err error) error {
	switch {
	case err == nil:
		return nil
	case ctxEnd(ctx) == nil && f.eng.lost(err):
		return fmt.Errorf("%w: the engine helper is not there: %v", errFUSETimeout, err)
	case ctxEnd(ctx) != nil || errors.Is(err, syscall.ETIMEDOUT) || errors.Is(err, context.DeadlineExceeded):
		return fmt.Errorf("%w: %v", errFUSETimeout, err)
	case errors.Is(err, syscall.ENOENT) || errors.Is(err, syscall.EBADF) || errors.Is(err, syscall.ESTALE):
		return fmt.Errorf("%w: the open file is gone: %v", metadata.ErrMirrorConflict, err)
	}
	return err
}

// Truncate gives the file a new length.
func (f *inPlaceFile) Truncate(size int64) error {
	_, err := f.TruncateAttr(size)
	return err
}

// TruncateAttr gives the file a new length and returns the server's post-op attributes.
func (f *inPlaceFile) TruncateAttr(size int64) (EngineMetaAttr, error) {
	var attr EngineMetaAttr
	err := f.change(func(ctx context.Context) error {
		var err error
		attr, err = onLane(ctx, func() (EngineMetaAttr, error) {
			return f.eng.SetAttr(ctx, NodeRef{Ino: f.ino}, EngineSetAttr{Set: wire.SetAttrSize, Size: uint64(size)})
		})
		return err
	})
	return attr, err
}

func (f *inPlaceFile) ReadAt(p []byte, off int64) (n int, err error) {
	ctx, cancel := foregroundCtx()
	defer cancel()
	err = f.steady(ctx, func() error {
		r, _, err := f.eng.OpenRead(ctx, NodeRef{Ino: f.ino})
		if err != nil {
			return err
		}
		defer r.Close()
		if n, err = r.ReadAt(ctx, p, off); errors.Is(err, io.EOF) {
			return nil
		}
		return err
	})
	if err == nil && n < len(p) {
		err = io.EOF
	}
	return n, err
}

func (f *inPlaceFile) Seek(offset int64, whence int) (int64, error) {
	switch whence {
	case io.SeekCurrent:
		offset += f.pos
	case io.SeekEnd:
		info, err := f.Stat()
		if err != nil {
			return 0, err
		}
		offset += info.Size()
	}
	if offset < 0 {
		return 0, syscall.EINVAL
	}
	f.pos = offset
	return offset, nil
}

// close ends the handle of a request that is done. All its bytes are on the server.
func (f *inPlaceFile) close() {
	if h := f.h; h != nil {
		f.h = nil
		_ = h.Close()
	}
}
