package nfs

import (
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
)

type drainReadFile interface {
	ReadAt([]byte, int64) (int, error)
	Stat() (os.FileInfo, error)
	Close() error
}

type engineDrainReadFile struct{ h ReadHandle }

func (f *engineDrainReadFile) ReadAt(p []byte, off int64) (int, error) {
	ctx, cancel := writeCtx()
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

func (d *Drainer) nsChtimes(r drainRoute, rel string, atime, mtime time.Time) error {
	if !r.active() {
		return os.Chtimes(d.backendPath(rel), atime, mtime)
	}
	rel, err := d.engineRel(rel)
	if err != nil {
		return syscall.EINVAL
	}
	ctx, cancel := writeCtx()
	defer cancel()
	_, ref, err := d.ns.metaResolve(ctx, r.me, rel, true)
	if err != nil {
		return err
	}
	_, err = r.we.SetAttr(ctx, ref, EngineSetAttr{Set: wire.SetAttrAtime | wire.SetAttrMtime, Atime: atime, Mtime: mtime})
	return err
}

func (d *Drainer) nsUnlink(r drainRoute, rel string) error {
	if !r.active() {
		return os.Remove(d.backendPath(rel))
	}
	ctx, cancel := writeCtx()
	defer cancel()
	parent, base, err := d.ns.writeParent(ctx, r.me, rel)
	if err != nil {
		return err
	}
	return r.we.Unlink(ctx, parent, base)
}

func (d *Drainer) backendPath(name string) string {
	if filepath.IsAbs(name) || d.fuseRoot == "" {
		return name
	}
	return filepath.Join(d.fuseRoot, name)
}

func (d *Drainer) engineRel(name string) (string, error) {
	if name == "" || name == "." {
		return "", nil
	}
	if !filepath.IsAbs(name) {
		return writeRel(name, false)
	}
	if d.fuseRoot == "" {
		name = filepath.Clean(name)
		if filepath.IsAbs(name) {
			return "", syscall.EINVAL
		}
		return name, nil
	}
	rel, err := filepath.Rel(d.fuseRoot, name)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", syscall.EINVAL
	}
	return rel, nil
}

func (d *Drainer) nsRootStat(r drainRoute) (os.FileInfo, error) {
	if !r.active() {
		return os.Stat(d.fuseRoot)
	}
	return d.nsStat(r, "", true)
}
