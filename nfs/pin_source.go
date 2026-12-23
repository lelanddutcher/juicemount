package nfs

import (
	"context"
	"io"
	"syscall"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
)

// EnginePinSource reads pinned files through an engine, for a volume that has
// no FUSE mount (engine level direct).
type EnginePinSource struct{ e pinEngine }

type pinEngine interface {
	Engine
	MetaEngine
}

// NewEnginePinSource returns nil when e cannot look up names itself.
func NewEnginePinSource(e Engine) *EnginePinSource {
	pe, ok := e.(pinEngine)
	if !ok {
		return nil
	}
	return &EnginePinSource{pe}
}

type enginePinFile struct {
	ctx context.Context
	e   pinEngine
	h   ReadHandle
	rel string
	off int64
}

// OpenPin looks up each folder of the path by inode, so a symlink in it is
// refused, as on the mount.
func (s *EnginePinSource) OpenPin(ctx context.Context, rel string) (pin.PinFile, error) {
	a, err := s.e.Stat(ctx, NodeRef{RelPath: rel})
	if err != nil {
		return nil, err
	}
	if !a.Mode.IsRegular() || a.Ino == 0 {
		return nil, syscall.EINVAL
	}
	h, _, err := s.e.OpenRead(ctx, NodeRef{Ino: a.Ino, RelPath: rel})
	if err != nil {
		return nil, err
	}
	return &enginePinFile{ctx: ctx, e: s.e, h: h, rel: rel}, nil
}

func (f *enginePinFile) Read(p []byte) (int, error) {
	n, err := f.h.ReadAt(f.ctx, p, f.off)
	f.off += int64(n)
	if err == io.EOF && n > 0 {
		err = nil // the next call answers EOF, as a file does
	}
	return n, err
}

func (f *enginePinFile) Matches(want pin.ExpectedFile) bool {
	a, err := f.h.Stat(f.ctx)
	return err == nil && a.Mode.IsRegular() && f.h.Ino() == want.Inode &&
		a.Size == want.Size && a.Mtime.UnixNano() == want.MtimeNS
}

func (f *enginePinFile) NameCurrent() bool {
	a, err := f.e.Stat(f.ctx, NodeRef{RelPath: f.rel})
	return err == nil && a.Mode.IsRegular() && a.Ino == f.h.Ino()
}

func (f *enginePinFile) Close() error { return f.h.Close() }
