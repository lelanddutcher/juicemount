package nfs

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/lelanddutcher/juicemount/metadata"
)

type drainReadFile interface {
	ReadAt([]byte, int64) (int, error)
	Stat() (os.FileInfo, error)
	Close() error
}

type engineDrainReadFile struct{ h ReadHandle }

func (f *engineDrainReadFile) ReadAt(p []byte, off int64) (int, error) {
	ctx, cancel := context.WithTimeout(context.Background(), max(doorWriteCloseTimeout, mutationOpTimeout()))
	defer cancel()
	return f.h.ReadAt(ctx, p, off)
}
func (f *engineDrainReadFile) Stat() (os.FileInfo, error) {
	ctx, cancel := writeCtx()
	defer cancel()
	a, err := f.h.Stat(ctx)
	if err != nil {
		return nil, err
	}
	return engineFileInfo{name: "", a: EngineMetaAttr{EngineAttr: a}}, nil
}
func (f *engineDrainReadFile) Close() error { return f.h.Close() }

func (d *Drainer) nsOpenRead(r drainRoute, rel string) (drainReadFile, error) {
	if !r.active() {
		return os.OpenFile(d.backendPath(rel), os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	}
	clean, err := d.engineRel(rel)
	if err != nil {
		return nil, err
	}
	clean, err = writeRel(clean, false)
	if err != nil {
		return nil, err
	}
	ctx, cancel := writeCtx()
	defer cancel()
	a, ref, err := d.ns.metaResolve(ctx, r.me, clean, false)
	if err != nil {
		return nil, err
	}
	if a.Mode&fs.ModeSymlink != 0 {
		return nil, syscall.ELOOP
	}
	if ref.Ino == 0 {
		return nil, syscall.EIO
	}
	h, _, err := r.eng.OpenRead(ctx, ref)
	if err != nil {
		return nil, err
	}
	return &engineDrainReadFile{h: h}, nil
}

// nsStat returns mount metadata through the route captured by the caller.
func (d *Drainer) nsStat(r drainRoute, rel string, follow bool) (os.FileInfo, error) {
	if !r.active() {
		name := d.backendPath(rel)
		if follow {
			return os.Stat(name)
		}
		return os.Lstat(name)
	}
	rel, err := d.engineRel(rel)
	if err != nil {
		return nil, syscall.EINVAL
	}
	ctx, cancel := writeCtx()
	defer cancel()
	a, _, err := d.ns.metaResolve(ctx, r.me, rel, follow)
	if err != nil {
		return nil, err
	}
	return engineFileInfo{name: filepath.Base(rel), a: a}, nil
}

// nsChtimes dates the file inode, if it still has the name.
func (d *Drainer) nsChtimes(r drainRoute, rel string, inode uint64, at time.Time) error {
	before := func(got uint64) error {
		if got != inode {
			return fmt.Errorf("the name has another file: %w", metadata.ErrMirrorConflict)
		}
		return nil
	}
	if !r.active() {
		_, err := dateOpenedFile(d.backendPath(rel), at, false, before)
		return err
	}
	rel, err := d.engineRel(rel)
	if err != nil {
		return syscall.EINVAL
	}
	ctx, cancel := writeCtx()
	defer cancel()
	_, err = d.ns.engineChtimes(ctx, r.me, r.we, rel, at, false, before)
	return err
}

func (d *Drainer) nsUnlink(r drainRoute, rel string) error {
	if !r.active() {
		if d != nil && d.fuseRoot != "" {
			cleanRel, err := d.engineRel(rel)
			if err != nil {
				return &os.PathError{Op: "remove", Path: d.backendPath(rel), Err: err}
			}
			ensurePinnedRoot(d.fuseRoot)
			return mountRemove(filepath.Join(d.fuseRoot, cleanRel))
		}
		return mountRemove(d.backendPath(rel))
	}
	ctx, cancel := writeCtx()
	defer cancel()
	rel, err := d.engineRel(rel)
	if err != nil {
		return syscall.EINVAL
	}
	parent, base, err := d.ns.writeParent(ctx, r.me, rel)
	if err != nil {
		return err
	}
	return r.we.Unlink(ctx, parent, base)
}

func (d *Drainer) nsRmdir(r drainRoute, rel string) error {
	if !r.active() {
		if d != nil && d.fuseRoot != "" {
			cleanRel, err := d.engineRel(rel)
			if err != nil {
				return &os.PathError{Op: "rmdir", Path: d.backendPath(rel), Err: err}
			}
			ensurePinnedRoot(d.fuseRoot)
			return mountRmdir(filepath.Join(d.fuseRoot, cleanRel))
		}
		return mountRmdir(d.backendPath(rel))
	}
	ctx, cancel := writeCtx()
	defer cancel()
	rel, err := d.engineRel(rel)
	if err != nil {
		return syscall.EINVAL
	}
	parent, base, err := d.ns.writeParent(ctx, r.me, rel)
	if err != nil {
		return err
	}
	return r.we.Rmdir(ctx, parent, base)
}

// underRoot reports whether name already starts with the mount root, by a
// raw prefix test: filepath.Rel/Clean would hide a ".." or a trailing "/".
func (d *Drainer) underRoot(name string) (string, bool) {
	return strings.CutPrefix(name, strings.TrimRight(d.fuseRoot, "/")+"/")
}

func (d *Drainer) backendPath(name string) string {
	if d == nil {
		return name
	}
	if _, under := d.underRoot(name); d.fuseRoot == "" || filepath.IsAbs(name) || under {
		return name
	}
	return filepath.Join(d.fuseRoot, name)
}

// engineRel is the volume-relative form of name (relative to the mount, or
// under the mount root). Anything writeRel refuses (".", "..", a trailing "/",
// NUL) or an absolute name outside the root is EINVAL.
func (d *Drainer) engineRel(name string) (string, error) {
	if name == "" {
		return "", nil
	}
	if d.fuseRoot == "" {
		name = strings.TrimLeft(name, "/")
	} else if rest, under := d.underRoot(name); under {
		name = rest
	} else if filepath.IsAbs(name) {
		return "", syscall.EINVAL
	}
	return writeRel(name, false)
}

func (d *Drainer) nsRootStat(r drainRoute) (os.FileInfo, error) {
	if !r.active() {
		return os.Stat(d.fuseRoot)
	}
	return d.nsStat(r, "", true)
}
