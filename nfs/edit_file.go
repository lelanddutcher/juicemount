package nfs

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"os"
	"path"
	"strings"
	"sync"
	"syscall"
	"time"

	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
)

const (
	editFor   = 10 * time.Second // the longest that an edit takes
	editTries = 5                // looks at a file that other programs keep changing
)

// ErrEditChanged: other programs changed the file during each try.
var ErrEditChanged = errors.New("the file changed during each try to edit it")

// fileEdits lets one edit of a file end before the next one of the same file looks
// at it.
type fileEdits [64]sync.Mutex

func (e *fileEdits) of(name string) *sync.Mutex {
	h := fnv.New32a()
	_, _ = h.Write([]byte(name))
	return &e[h.Sum32()%uint32(len(e))]
}

// beforeEditRename is a test hook: the new text is on the disk and the last look at
// the file has not happened yet.
var beforeEditRename = func(name, tmp string) {}

// EditFile changes a small file on the volume for JuiceMount itself. It takes the way
// of a save by any program on this Mac: a temporary file beside it, then a rename.
// So the edit starts from the newest save here, also one that is not uploaded, it
// works without a link and without a FUSE mount, and the rules for a teammate's
// version hold for it.
//
// Do not write to the FUSE path instead: that goes behind the back of this server.
// The volume then has a version that the mount does not show for some seconds, and
// a save in that time meets it as if a teammate had made it. And do not go through the
// mount: a call of this process on its own mount can hang in the kernel.
//
// names are the names that the file can have; the first one that is there counts, and
// a new file gets the first. edit gets the text (nil: no file) and gives the new one
// (nil: nothing to do). It runs again when the file changed meanwhile.
func (h *JuiceMountHandler) EditFile(names []string, limit int64, edit func(old []byte) ([]byte, error)) error {
	names = append([]string(nil), names...)
	for i, n := range names {
		names[i] = strings.TrimPrefix(path.Clean("/"+n), "/")
	}
	lock := h.edits.of(names[0])
	lock.Lock()
	defer lock.Unlock()
	e := fileEdit{jfs: &juiceFS{handler: h}, until: time.Now().Add(editFor), limit: limit}

	if fi, err := e.stat(path.Dir("/" + names[0])); err != nil {
		return fmt.Errorf("its folder: %w", err)
	} else if !fi.IsDir() {
		return syscall.ENOTDIR
	}
	for try := 0; try < editTries; try++ {
		name, old, mode, err := e.read(names)
		if err != nil {
			return err
		}
		text, err := edit(old)
		if err != nil || text == nil {
			return err
		}
		switch err := e.replace(names, name, old, text, mode); {
		case err == nil:
			return nil
		case !errors.Is(err, ErrEditChanged):
			return err
		}
	}
	return ErrEditChanged
}

type fileEdit struct {
	jfs   *juiceFS
	until time.Time
	limit int64
}

// again repeats do while its answer is what a client gets as "come again".
func (e fileEdit) again(do func() error) error {
	for wait := 20 * time.Millisecond; ; wait = min(2*wait, time.Second) {
		err := do()
		if !(errors.Is(err, syscall.EAGAIN) || errors.Is(err, errFUSETimeout) || pin.IsSpoolBusy(err)) || time.Now().Add(wait).After(e.until) {
			return err
		}
		time.Sleep(wait)
	}
}

func (e fileEdit) stat(name string) (fi os.FileInfo, err error) {
	err = e.again(func() error { fi, err = e.jfs.Stat(name); return err })
	return fi, err
}

// read gives the text of the first of names that is there. old is nil when none is,
// and name is the first one then.
func (e fileEdit) read(names []string) (name string, old []byte, mode os.FileMode, err error) {
	for _, name := range names {
		fi, err := e.stat(name)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return "", nil, 0, err
		}
		if !fi.Mode().IsRegular() {
			return "", nil, 0, fmt.Errorf("%s is not a file", name)
		}
		if fi.Size() > e.limit {
			return "", nil, 0, fmt.Errorf("%s has %d bytes, too large to edit", name, fi.Size())
		}
		err = e.again(func() error {
			f, err := e.jfs.OpenFile(name, os.O_RDONLY, 0)
			if err != nil {
				return err
			}
			defer f.Close()
			old, err = io.ReadAll(io.LimitReader(f, e.limit+1))
			return err
		})
		if err != nil {
			return "", nil, 0, err
		}
		if int64(len(old)) > e.limit {
			return "", nil, 0, fmt.Errorf("%s is too large to edit", name)
		}
		if old == nil {
			old = []byte{}
		}
		mode = fi.Mode().Perm()
		if row := e.jfs.handler.store.LookupByPath(name); row != nil && row.Mode.Perm() != 0 {
			mode = row.Mode.Perm() // a save that waits always says 0644
		}
		return name, old, mode, nil
	}
	return names[0], nil, 0o644, nil
}

// replace puts text in the place of name, when the file is still as old.
func (e fileEdit) replace(names []string, name string, old, text []byte, mode os.FileMode) (err error) {
	var id [8]byte
	if _, err := rand.Read(id[:]); err != nil {
		return err
	}
	tmp := path.Join(path.Dir(name), ".jm-"+hex.EncodeToString(id[:])+".tmp")
	if err := e.again(func() error {
		f, err := e.jfs.CreateMode(tmp, nfslib.CreateHow{Mode: nfslib.CreateGuarded})
		if err != nil {
			return err
		}
		return f.Close()
	}); err != nil {
		return err
	}
	defer func() {
		if err != nil {
			_ = e.again(func() error { return e.jfs.Remove(tmp) })
		}
	}()
	if err := e.again(func() error {
		f, err := e.jfs.OpenFile(tmp, os.O_RDWR, mode)
		if err != nil {
			return err
		}
		_, err = f.Write(text)
		return errors.Join(err, f.Close())
	}); err != nil {
		return err
	}
	if err := e.again(func() error { return e.jfs.handler.Change(e.jfs).Chmod(tmp, mode) }); err != nil {
		return err
	}
	if err := e.again(func() error { return e.jfs.CommitFile(tmp) }); err != nil {
		return err
	}

	beforeEditRename(name, tmp)
	nowName, now, _, err := e.read(names)
	if err != nil {
		return err
	}
	if nowName != name || (now == nil) != (old == nil) || !bytes.Equal(now, old) {
		return ErrEditChanged
	}
	// A rename that goes on after "come again" is known to the next call
	// (mutation_retry.go).
	return e.again(func() error { return e.jfs.Rename(tmp, name) })
}
