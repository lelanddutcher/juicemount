package pin

import (
	"context"
	"io"
	"os"
	"path/filepath"

	"github.com/lelanddutcher/juicemount/internal/derivatives"
)

// PinSource opens the files that the prefetcher reads. The default reads
// through the FUSE mount. A volume without a mount (engine level direct) sets
// one that reads through the engine.
type PinSource interface {
	// OpenPin opens the regular file rel (relative to the volume's root). It
	// follows no symlink. The reads of the file end when ctx ends.
	OpenPin(ctx context.Context, rel string) (PinFile, error)
}

// PinFile is one open file of a PinSource.
type PinFile interface {
	io.ReadCloser
	// Matches reports that the file, as the server has it now, is a regular
	// file with this inode, size and modification time.
	Matches(want ExpectedFile) bool
	// NameCurrent reports that the path still leads to this file.
	NameCurrent() bool
}

// SetSource replaces the FUSE mount as the source. Call it before the first
// job, as SetBlockPinner.
func (p *Prefetcher) SetSource(s PinSource) {
	p.pinMu.Lock()
	p.source = s
	p.pinMu.Unlock()
}

// SourceForTest is what SetSource set, or nil for the FUSE mount.
func (p *Prefetcher) SourceForTest() PinSource {
	p.pinMu.Lock()
	defer p.pinMu.Unlock()
	return p.source
}

func (p *Prefetcher) openPin(rel string) (PinFile, error) {
	p.pinMu.Lock()
	s := p.source
	p.pinMu.Unlock()
	if s == nil {
		s = mountSource{p.fusePath}
	}
	return s.OpenPin(p.ctx, rel)
}

// mountSource reads through the FUSE mount at root.
type mountSource struct{ root string }

type mountFile struct {
	*os.File
	path  string
	first os.FileInfo
}

func (m mountSource) OpenPin(_ context.Context, rel string) (PinFile, error) {
	f, err := derivatives.OpenRegularUnder(m.root, rel)
	if err != nil {
		return nil, err
	}
	first, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, ErrAuthorityUnavailable
	}
	return &mountFile{File: f, path: filepath.Join(m.root, rel), first: first}, nil
}

func (f *mountFile) Matches(want ExpectedFile) bool {
	now, err := f.Stat()
	return err == nil && pinFileMatches(now, want) && os.SameFile(f.first, now)
}

func (f *mountFile) NameCurrent() bool {
	named, err := os.Lstat(f.path)
	return err == nil && os.SameFile(f.first, named)
}
