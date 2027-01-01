//go:build linux || darwin || windows

package voltrash

// branch.go: a branch is the engine's clone of a folder (what `juicefs clone`
// asks a mount to do): new names and attributes that point at the same blocks,
// so no file data is read or written. Diff compares two folders by their
// metadata alone.

import (
	"cmp"
	"context"
	"errors"
	"maps"
	"path"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/redis/go-redis/v9"
)

// folderAt finds the folder at names, without following links.
func (v *View) folderAt(ctx context.Context, names []string) (uint64, error) {
	ino := rootIno
	for i, name := range names {
		typ, next, ok, err := v.look(ctx, ino, name)
		at := "/" + strings.Join(names[:i+1], "/")
		switch {
		case err != nil:
			return 0, err
		case !ok:
			return 0, &Error{Code: CodeGone, Msg: "There is no folder " + at + "."}
		case typ != meta.TypeDirectory:
			return 0, &Error{Code: CodeNotDir, Msg: at + " is not a folder."}
		}
		ino = next
	}
	return ino, nil
}

// Branch clones the folder from as the new folder to. Owners, rights and dates
// stay, so that whoever can work in the original can work in the branch. The
// engine attaches the branch in one step, and never over a name that is there.
func (v *Mover) Branch(ctx context.Context, from, to string) (*Branched, error) {
	src, err := FolderPath(from)
	if err != nil {
		return nil, err
	}
	dst, err := FolderPath(to)
	if err != nil {
		return nil, err
	}
	if len(dst) >= len(src) && slices.Equal(dst[:len(src)], src) {
		return nil, &Error{Code: CodeDenied, Msg: "A branch cannot be inside the folder it is made from."}
	}
	if v.Allowed != nil && !v.Allowed("/"+strings.Join(dst, "/")) {
		return nil, &Error{Code: CodeProject, Msg: "The new branch would be in a project that is not checked out."}
	}
	srcParent, err := v.folderAt(ctx, src[:len(src)-1])
	if err != nil {
		return nil, err
	}
	srcIno, err := v.folderAt(ctx, src)
	if err != nil {
		return nil, err
	}
	parent, err := v.folderAt(ctx, dst[:len(dst)-1])
	if err != nil {
		return nil, err
	}
	name := dst[len(dst)-1]
	exists := &Error{Code: CodeExists, Msg: "There is already something at /" + strings.Join(dst, "/") + "."}
	if _, _, ok, err := v.look(ctx, parent, name); err != nil {
		return nil, err
	} else if ok {
		return nil, exists
	}
	var count, total uint64
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() { // the Runner ends a helper that makes no progress
		defer close(done)
		t := time.NewTicker(time.Second)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-t.C:
				v.did(int(atomic.LoadUint64(&count)))
			}
		}
	}()
	st := v.m.Clone(meta.WrapContext(ctx), meta.Ino(srcParent), meta.Ino(srcIno), meta.Ino(parent), name, meta.CLONE_MODE_PRESERVE_ATTR, 0, &count, &total)
	close(stop)
	<-done
	switch {
	case ctx.Err() != nil && st != 0:
		return nil, context.Canceled
	case st == syscall.EEXIST:
		return nil, exists
	case st != 0:
		return nil, opError(st)
	}
	v.did(int(count))
	return &Branched{Entries: count}, nil
}

type diffNode struct {
	ino  uint64
	typ  uint8
	attr *meta.Attr
}

// diffDir is a folder that waits to be compared; 0 on a side that does not
// have it.
type diffDir struct {
	path     string
	from, to uint64
}

var errDiffBound = errors.New("bound")

// diffPathBytes bounds the text of the rows that are kept.
const diffPathBytes = 2 << 20

// children reads the names of a folder, at most room of them.
func (v *View) children(ctx context.Context, dir uint64, room int) (map[string]diffNode, error) {
	out := map[string]diffNode{}
	if dir == 0 {
		return out, nil
	}
	for cur := uint64(0); ; {
		kv, next, err := v.rdb.HScan(ctx, dirKey(dir), cur, "*", scanStep).Result()
		if err != nil {
			return nil, err
		}
		for i := 0; i+1 < len(kv); i += 2 {
			if typ, ino, ok := parseDirent(kv[i+1]); ok {
				out[kv[i]] = diffNode{ino: ino, typ: typ}
			}
		}
		if len(out) > room {
			return nil, errDiffBound
		}
		if cur = next; cur == 0 {
			break
		}
	}
	names := slices.Collect(maps.Keys(out))
	inos := make([]uint64, len(names))
	for i, n := range names {
		inos[i] = out[n].ino
	}
	as, err := v.attrs(ctx, inos)
	if err != nil {
		return nil, err
	}
	for i, n := range names {
		if as[i] == nil { // deleted while this read
			delete(out, n)
			continue
		}
		c := out[n]
		c.attr = as[i]
		out[n] = c
	}
	return out, nil
}

func (v *View) linkTarget(ctx context.Context, ino uint64) (string, error) {
	s, err := v.rdb.Get(ctx, "s"+strconv.FormatUint(ino, 10)).Result()
	if err == redis.Nil {
		err = nil
	}
	return s, err
}

// Diff lists what is different in the folder to, seen from the folder from:
// added and removed names, and files whose size or date of change differ. It
// does not read file data, so a change that keeps both is not seen. It reads
// one folder after the other while people work: it is no snapshot. It ends at
// the limits, or at the end of ctx, and says so in Partial.
func (v *View) Diff(ctx context.Context, from, to string, lim DiffLimits) (*Diff, error) {
	var roots [2]uint64
	for i, p := range []string{from, to} {
		names, err := FolderPath(p)
		if err != nil {
			return nil, err
		}
		if roots[i], err = v.folderAt(ctx, names); err != nil {
			return nil, err
		}
	}
	d := &Diff{Changes: []Change{}}
	pathBytes := 0
	row := func(kind, p string, a, b diffNode) {
		switch kind {
		case "added":
			d.Added++
		case "removed":
			d.Removed++
		default:
			d.Changed++
		}
		if len(d.Changes) >= lim.Changes || pathBytes > diffPathBytes {
			d.More = true
			return
		}
		pathBytes += len(p)
		c := Change{Path: p, Change: kind, Kind: kindOf(cmp.Or(b.typ, a.typ))}
		if a.attr != nil {
			c.FromMTime = time.Unix(a.attr.Mtime, int64(a.attr.Mtimensec)).UnixMilli()
			if a.typ == meta.TypeFile {
				c.FromSize = int64(a.attr.Length)
			}
		}
		if b.attr != nil {
			c.ToMTime = time.Unix(b.attr.Mtime, int64(b.attr.Mtimensec)).UnixMilli()
			if b.typ == meta.TypeFile {
				c.ToSize = int64(b.attr.Length)
			}
		}
		d.Changes = append(d.Changes, c)
	}
	queue := []diffDir{{from: roots[0], to: roots[1]}}
	// compare reads one pair of folders.
	compare := func(dir diffDir) error {
		a, err := v.children(ctx, dir.from, lim.Entries-d.Scanned)
		if err != nil {
			return err
		}
		b, err := v.children(ctx, dir.to, lim.Entries-d.Scanned-len(a))
		if err != nil {
			return err
		}
		d.Scanned += len(a) + len(b)
		both := maps.Clone(a)
		maps.Copy(both, b)
		for _, name := range slices.Sorted(maps.Keys(both)) {
			x, inA := a[name]
			y, inB := b[name]
			p := path.Join(dir.path, name)
			var below diffDir
			if x.typ == meta.TypeDirectory {
				below.from = x.ino
			}
			if y.typ == meta.TypeDirectory {
				below.to = y.ino
			}
			switch {
			case !inA:
				row("added", p, x, y)
			case !inB:
				row("removed", p, x, y)
			case x.typ != y.typ:
				row("changed", p, x, y)
			case x.typ == meta.TypeDirectory: // its contents say it
			case x.typ == meta.TypeSymlink:
				s, err := v.linkTarget(ctx, x.ino)
				if err != nil {
					return err
				}
				t, err := v.linkTarget(ctx, y.ino)
				if err != nil {
					return err
				}
				if s != t {
					row("changed", p, x, y)
				}
			case x.attr.Length != y.attr.Length || x.attr.Mtime != y.attr.Mtime || x.attr.Mtimensec != y.attr.Mtimensec:
				row("changed", p, x, y)
			}
			if below.from != 0 || below.to != 0 {
				below.path = p
				queue = append(queue, below)
			}
		}
		return nil
	}
	for i := 0; i < len(queue); i++ {
		// Each folder that was read counts at least once, so a loop of
		// damaged entries ends too.
		err := errDiffBound
		if i <= lim.Entries {
			err = compare(queue[i])
		}
		queue[i] = diffDir{}
		switch {
		case errors.Is(err, errDiffBound):
			d.Partial = "The folders hold more than " + strconv.Itoa(lim.Entries) + " files and folders together. Compare a folder inside them."
		case err != nil && errors.Is(ctx.Err(), context.DeadlineExceeded):
			d.Partial = "The comparison took too long. Compare a folder inside them."
		case err != nil:
			return nil, err
		default:
			continue
		}
		break
	}
	return d, nil
}
