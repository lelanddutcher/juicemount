//go:build linux || darwin || windows

package voltrash

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/juicedata/juicefs/pkg/meta"
)

// Mover changes the trash, only through the JuiceFS metadata client. Use it in
// a process of its own (Serve): the client may exit the process, and a call
// that hangs can only be ended with it.
type Mover struct {
	*View
	m   meta.Meta
	ctx meta.Context
	// Allowed reports whether a volume path may be written: the caller holds
	// the lease of its project. nil allows every path.
	Allowed func(volumePath string) bool
	// Progress is told of every entry done. It may be nil.
	Progress func(done int)
	Now      func() time.Time
	// step, for tests, runs before each change.
	step func()
}

// withPassword puts the password in a URL that names a user without one.
// JuiceFS does this itself; the reading half of the Mover needs it too.
func withPassword(metaURL, password string) string {
	u, err := url.Parse(metaURL)
	if err != nil || password == "" {
		return metaURL
	}
	name := ""
	if u.User != nil {
		if _, has := u.User.Password(); has {
			return metaURL
		}
		name = u.User.Username()
	}
	u.User = url.UserPassword(name, password)
	return u.String()
}

func moverConf() *meta.Config {
	conf := meta.DefaultConf()
	conf.NoBGJob, conf.MaxDeletes, conf.Retries = true, 0, 3
	return conf
}

// OpenMover opens a JuiceFS client session at metaURL. The session is not
// registered (like `juicefs restore`): it holds no files and no locks. It
// loads the folder quotas, so what comes back is counted, and it never deletes
// file data: that stays with the volume's own background client.
func OpenMover(metaURL string) (*Mover, error) {
	metaURL = withPassword(metaURL, os.Getenv("META_PASSWORD"))
	v, err := OpenView(metaURL) // also checks the URL: NewClient exits on a bad one
	if err != nil {
		return nil, err
	}
	m := meta.NewClient(metaURL, moverConf())
	if _, err := m.Load(true); err != nil {
		return nil, fmt.Errorf("load the volume settings: %w", err)
	}
	if err := m.NewSession(false); err != nil {
		return nil, fmt.Errorf("open a client session: %w", err)
	}
	return &Mover{View: v, m: m, ctx: meta.Background(), Now: time.Now}, nil
}

// Close writes the usage counters and disconnects.
func (v *Mover) Close() error {
	err := v.m.CloseSession()
	_ = v.m.Shutdown()
	_ = v.View.Close()
	return err
}

func (v *Mover) before() {
	if v.step != nil {
		v.step()
	}
}

func (v *Mover) did(n int) {
	if v.Progress != nil {
		v.Progress(n)
	}
}

// errTaken: the entry left its place while this restore ran.
var errTaken = errors.New("taken")

func opError(st syscall.Errno) error {
	switch st {
	case syscall.EROFS, syscall.EPERM, syscall.EACCES:
		return &Error{Code: CodeDenied, Msg: "The server did not allow this change (" + st.Error() + ")."}
	case syscall.EDQUOT:
		return &Error{Code: CodeDenied, Msg: "The folder has a size limit and this does not fit in it."}
	case syscall.ENOSPC:
		return &Error{Code: CodeFull, Msg: "The volume has reached its own limit for space or for the number of files. Raise that limit, or make room: delete files and empty the trash."}
	}
	return &Error{Code: CodeIO, Msg: "The metadata server returned an error: " + st.Error()}
}

func (v *Mover) child(ctx context.Context, dir uint64, name string) (typ uint8, ino uint64, ok bool, err error) {
	return v.look(ctx, dir, name)
}

// rename moves one name, never over another. exists reports a taken target;
// errTaken a source that is gone.
func (v *Mover) rename(ctx context.Context, src uint64, from string, ino, dst uint64, to string, flags uint32) (exists bool, err error) {
	for try := 0; ; try++ {
		if err := ctx.Err(); err != nil {
			return false, &Error{Code: CodeInterrupt, Msg: "The work was stopped before the end."}
		}
		v.before()
		st := v.m.Rename(v.ctx, meta.Ino(src), from, meta.Ino(dst), to, meta.RenameNoReplace|flags, nil, nil)
		switch st {
		case 0:
			return false, nil
		case syscall.EEXIST:
			return true, nil
		case syscall.EROFS, syscall.EPERM, syscall.EACCES, syscall.EDQUOT, syscall.ENOSPC, syscall.ENAMETOOLONG:
			return false, opError(st)
		}
		// Not there, or an answer that did not arrive: look at both ends
		// before saying anything, because the move may have been done.
		_, got, ok, err := v.child(ctx, src, from)
		if err == nil && (!ok || got != ino) {
			// "Not found" at the first try is a plain answer: another one moved
			// it. After an unclear answer, finding it at its goal means that
			// this move did it.
			if st != syscall.ENOENT || try > 0 {
				if _, now, ok, err := v.child(ctx, dst, to); err == nil && ok && now == ino {
					return false, nil
				}
			}
			return false, errTaken
		}
		if try == 3 {
			return false, opError(st)
		}
		time.Sleep(time.Duration(200<<try) * time.Millisecond)
	}
}

// MoveOut moves an entry to dir (a folder inode) under name, or under a new
// name when that one is taken. It never replaces anything.
func (v *Mover) MoveOut(ctx context.Context, e *Entry, dir uint64, name string) (final string, err error) {
	at := v.Now()
	for n := 0; n < 100; n++ {
		final = name
		if n > 0 {
			final = newName(name, at, n)
		}
		exists, err := v.rename(ctx, e.hourIno, e.ID.Leaf, e.Ino, dir, final, 0)
		if err != nil || !exists {
			return final, err
		}
	}
	return "", &Error{Code: CodeIO, Msg: "100 other names for " + name + " are taken too."}
}

// newName is "clip (restored 2026-12-23 14-05-06).mov": Finder shows a colon
// as a slash, so the time has none.
func newName(name string, at time.Time, n int) string {
	ext := path.Ext(name)
	if ext == name || len(ext) > 32 {
		ext = "" // ".profile", or a dot in a sentence
	}
	add := " (restored " + at.Format("2006-01-02 15-04-05")
	if n > 1 {
		add += " " + strconv.Itoa(n)
	}
	add += ")" + ext
	base := strings.TrimSuffix(name, ext)
	for len(base)+len(add) > meta.MaxName {
		_, size := utf8.DecodeLastRuneInString(base)
		base = base[:len(base)-size]
	}
	return base + add
}

func (v *Mover) allow(p string) error {
	if v.Allowed != nil && !v.Allowed(p) {
		return &Error{Code: CodeProject, Msg: "The folder moved while the restore was prepared. Try again."}
	}
	return nil
}

// open makes the home ready: it puts trashed folders back, or makes the
// folder for entries that have none.
func (v *Mover) open(ctx context.Context, h Home, leaf string) (dir uint64, dirPath string, err error) {
	if err := v.allow(join(h.Dir, leaf)); err != nil {
		return 0, "", err
	}
	if h.State == FolderGone {
		ino, err := v.topDir(ctx, RecoveredDir)
		return ino, h.Dir, err
	}
	dir, dirPath = h.ino, h.Dir
	if len(h.shells) == 0 {
		return dir, dirPath, nil
	}
	// The part of the path above the first folder that has to come back.
	parts := strings.Split(strings.TrimPrefix(h.Dir, "/"), "/")
	up := parts[:len(parts)-len(h.shells)]
	dirPath = "/" + strings.Join(up, "/")
	for i := range h.shells {
		s := &h.shells[i]
		name, err := v.MoveOut(ctx, s, dir, s.Name)
		if err == errTaken {
			// Another restore put it back at this moment.
			typ, now, ok, cerr := v.child(ctx, dir, s.Name)
			if cerr != nil || !ok || typ != meta.TypeDirectory {
				return 0, "", &Error{Code: CodeGone, Msg: "The folder " + s.Name + " changed while the restore ran. Try again."}
			}
			dir, dirPath = now, join(dirPath, s.Name)
			continue
		}
		if err != nil {
			return 0, "", err
		}
		v.times(s)
		dir, dirPath = s.Ino, join(dirPath, name)
	}
	return dir, dirPath, nil
}

// topDir finds or makes a folder at the top of the volume for things that have
// no folder of their own any more.
func (v *Mover) topDir(ctx context.Context, name string) (uint64, error) {
	for try := 0; try < 3; try++ {
		typ, ino, ok, err := v.child(ctx, rootIno, name)
		if err != nil {
			return 0, err
		}
		if ok {
			if typ != meta.TypeDirectory {
				return 0, &Error{Code: CodeIO, Msg: "The folder of this item is gone, and " + name + " at the top of the volume is not a folder. Rename it and try again."}
			}
			return ino, nil
		}
		var made meta.Ino
		// Open to everybody, like the shared folders the server creates.
		if st := v.m.Mkdir(v.ctx, meta.RootInode, name, 0o777, 0, 0, &made, nil); st == 0 {
			return uint64(made), nil
		} else if st != syscall.EEXIST {
			return 0, opError(st)
		}
	}
	return 0, &Error{Code: CodeIO, Msg: "The folder " + name + " could not be made."}
}

// times puts a folder's own times back after things moved into it. A failure
// only costs the date: the contents are there.
func (v *Mover) times(e *Entry) {
	v.m.SetAttr(v.ctx, meta.Ino(e.Ino), meta.SetAttrMtime|meta.SetAttrAtime, 0, &meta.Attr{
		Mtime: e.mtime.Unix(), Mtimensec: uint32(e.mtime.Nanosecond()),
		Atime: e.atime.Unix(), Atimensec: uint32(e.atime.Nanosecond()),
	})
}

// Restore puts an entry back where it was: a file together with its "._"
// file, a folder with everything the trash holds from it. stamp, when not 0,
// is Entry.Stamp of the entry the user saw.
func (v *Mover) Restore(ctx context.Context, id ID, stamp int64) (*Restored, error) {
	e, err := v.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if stamp != 0 && stamp != e.Stamp() {
		return nil, &Error{Code: CodeChanged, Msg: "This item was restored and deleted again since the list was read. Reload the list."}
	}
	r := &Restored{ID: id.String(), NameCut: e.Cut}
	home, err := v.Home(ctx, e.Folder)
	if err != nil {
		return nil, err
	}
	if err := v.allow(join(home.Dir, e.Name)); err != nil {
		return nil, err
	}
	var tree []Entry
	if e.Kind == KindFolder {
		// First fill the folder while it is still in the trash, then move
		// it: everybody sees it appear complete, or not at all.
		if tree, err = v.fill(ctx, e, r); err != nil {
			return nil, err
		}
	}
	dir, dirPath, err := v.open(ctx, home, e.Name)
	if err != nil {
		return nil, err
	}
	final, err := v.MoveOut(ctx, &e, dir, e.Name)
	if err == errTaken {
		return nil, v.gone(ctx, id)
	}
	if err != nil {
		return nil, err
	}
	r.Items++
	r.Path = join(dirPath, final)
	r.Renamed = final != e.Name
	r.FolderGone = home.State == FolderGone
	for i := range tree {
		v.times(&tree[i])
	}
	if e.Kind != KindFolder {
		v.sidecar(ctx, &e, dir, final)
	}
	if e.Kind == KindFolder {
		r.InHistory = v.onlyInHistory(ctx, tree)
	}
	v.did(r.Items)
	return r, nil
}

// sidecar moves the "._name" file that belongs to a restored file: the one
// deleted closest in time. Without it the file is whole, but its Finder tags
// and other macOS attributes stay in the trash.
func (v *Mover) sidecar(ctx context.Context, e *Entry, dir uint64, final string) {
	if e.Folder == 0 || strings.HasPrefix(e.Name, "._") || len(final)+2 > meta.MaxName {
		return
	}
	var best *Entry
	gap := func(s *Entry) time.Duration { return s.Deleted.Sub(e.Deleted).Abs() }
	match := fmt.Sprintf("%d-*-%s", e.Folder, globEscape("._"+e.Name))
	_ = v.scanAll(ctx, match, func(es []Entry) error {
		es, err := v.fillAll(ctx, es)
		for i := range es {
			s := &es[i]
			if s.Folder == e.Folder && s.Name == "._"+e.Name && (best == nil || gap(s) < gap(best)) {
				best = s
			}
		}
		return err
	})
	if best != nil {
		// A taken name means the volume has a sidecar already: keep that.
		_, _ = v.rename(ctx, best.hourIno, best.ID.Leaf, best.Ino, dir, "._"+final, 0)
	}
}

func globEscape(s string) string {
	return strings.NewReplacer(`\`, `\\`, `*`, `\*`, `?`, `\?`, `[`, `\[`, `]`, `\]`).Replace(s)
}

// RestoreFrom puts back everything the trash holds from a folder that is in
// the volume, folders with their contents. A name that is there now is left
// alone: its older versions stay in the trash.
func (v *Mover) RestoreFrom(ctx context.Context, folder uint64) (*Restored, error) {
	p, state, err := v.Where(ctx, folder)
	if err != nil {
		return nil, err
	}
	if state != FolderLive {
		return nil, &Error{Code: CodeGone, Msg: "This folder is no longer in the volume."}
	}
	if err := v.allow(join(p, "x")); err != nil {
		return nil, err
	}
	r := &Restored{Path: p}
	as, err := v.attrs(ctx, []uint64{folder})
	if err != nil {
		return nil, err
	}
	self := Entry{Ino: folder, Kind: KindFolder}
	if as[0] != nil {
		self.fill(as[0])
	}
	tree, err := v.fill(ctx, self, r)
	if err != nil {
		return nil, err
	}
	for i := range tree {
		if tree[i].Ino != folder { // new files did change the live folder
			v.times(&tree[i])
		}
	}
	r.InHistory = v.onlyInHistory(ctx, tree)
	return r, nil
}

type nameIn struct {
	folder uint64
	name   string
	ino    uint64 // only for a shortened name: two of them can look the same
}

func (e *Entry) key() nameIn {
	k := nameIn{folder: e.Folder, name: e.Name}
	if e.Cut {
		k.ino = e.Ino
	}
	return k
}

// partSize bounds how many files fill holds in memory at once.
const partSize = 200000

// fill moves what the trash holds from root's tree back into root's own
// folders: the newest entry for each name, files first, then the folders from
// the bottom up. Folders keep their inode, so this rebuilds the real tree. It
// returns the folders whose times have to be put back.
func (v *Mover) fill(ctx context.Context, root Entry, r *Restored) ([]Entry, error) {
	all, err := v.trashedDirs(ctx)
	if err != nil {
		return nil, err
	}
	delete(all, root.Ino)
	// One folder for each name: the newest. A folder that is in the volume
	// again wins over all of them.
	newest := map[nameIn]uint64{}
	for ino, e := range all {
		if old, ok := newest[e.key()]; !ok || all[old].Deleted.Before(e.Deleted) {
			newest[e.key()] = ino
		}
	}
	older := 0
	for ino, e := range all {
		if newest[e.key()] != ino {
			delete(all, ino)
			if e.Folder == root.Ino {
				older++
			}
		}
	}
	for ino, e := range all {
		if e.Folder == root.Ino {
			_, _, taken, err := v.child(ctx, root.Ino, e.Name)
			if err != nil {
				return nil, err
			}
			if taken {
				delete(all, ino)
				older++
			}
		}
	}
	depth := below(kidsOf(all), []uint64{root.Ino})
	in := func(ino uint64) bool { return ino == root.Ino || depth[ino] > 0 }

	hs, err := v.hours(ctx)
	if err != nil {
		return nil, err
	}
	total, err := v.count(ctx, hs)
	if err != nil {
		return nil, err
	}
	r.Left += older
	parts := uint64(total/partSize) + 1
	for part := uint64(0); part < parts; part++ {
		best := map[nameIn]Entry{}
		err := v.scanAll(ctx, "*", func(es []Entry) error {
			es = slices.DeleteFunc(es, func(e Entry) bool {
				return e.Kind == KindFolder || e.Ino%parts != part && e.Cut || !e.Cut && e.Folder%parts != part || !in(e.Folder)
			})
			es, err := v.fillAll(ctx, es)
			for _, e := range es {
				old, ok := best[e.key()]
				if ok && old.ID == e.ID {
					continue
				}
				if ok {
					r.Left++
				}
				if !ok || old.Deleted.Before(e.Deleted) {
					best[e.key()] = e
				}
			}
			return err
		})
		if err != nil {
			return nil, err
		}
		for _, e := range best {
			if err := v.into(ctx, &e, r); err != nil {
				return nil, err
			}
		}
	}
	tree := []Entry{root}
	for ino := range depth {
		tree = append(tree, all[ino])
	}
	slices.SortFunc(tree, func(a, b Entry) int { return cmp.Compare(depth[b.Ino], depth[a.Ino]) })
	for i := range tree {
		if tree[i].Ino != root.Ino {
			if err := v.into(ctx, &tree[i], r); err != nil {
				return nil, err
			}
		}
	}
	slices.Reverse(tree)
	return tree, nil
}

// into moves one entry into its own folder, which may still be in the trash.
func (v *Mover) into(ctx context.Context, e *Entry, r *Restored) error {
	exists, err := v.rename(ctx, e.hourIno, e.ID.Leaf, e.Ino, e.Folder, e.Name, meta.RenameRestore)
	switch {
	case err == errTaken:
		r.Lost++
	case err != nil:
		return err
	case exists:
		r.Left++
	default:
		r.Items++
		v.did(r.Items)
	}
	return nil
}

// Remove deletes the marked entries for good. An entry that is not marked, or
// that changed since, is left alone. Folders go last, so an interrupted
// removal leaves nothing without the folder that stands for it.
//
// Every single thing that goes is a marked one: this never uses JuiceFS's
// recursive remove. A folder goes only when it is empty, which JuiceFS checks
// in the same transaction. What an interrupted restore left inside it is
// removed first, thing by thing, and what came after the count stays.
//
// JuiceFS frees the space: this drops the metadata and lowers the use counts
// at once, and the volume's background client deletes the objects within its
// next hourly pass.
func (v *Mover) Remove(ctx context.Context, marks []uint64) (*Removed, error) {
	x := &removal{Mover: v, stop: ctx, marks: marks, done: &Removed{}, links: map[uint64]link{}}
	hs, err := v.hours(ctx)
	if err != nil {
		return nil, err
	}
	for _, folders := range []bool{false, true} {
		for _, h := range hs {
			err := v.scanHour(ctx, h, "*", func(es []Entry) error {
				es = slices.DeleteFunc(es, func(e Entry) bool { return (e.Kind == KindFolder) != folders })
				es, err := v.fillAll(ctx, es)
				if err != nil {
					return err
				}
				for i := range es {
					if x.confirmed(&es[i]) {
						if err := x.entry(&es[i]); err != nil {
							return err
						}
					}
				}
				return nil
			})
			if err != nil {
				return x.done, err
			}
		}
	}
	return x.done, nil
}

type removal struct {
	*Mover
	stop  context.Context
	marks []uint64
	done  *Removed
	links map[uint64]link
}

// link remembers a file with several names after one of them was removed. The
// names share one time, which that removal moved: seen is the time that was
// confirmed, now the one after it.
type link struct{ seen, now time.Time }

// confirmed reports whether e is one of the marked entries, unchanged.
func (x *removal) confirmed(e *Entry) bool {
	if l, ok := x.links[e.Ino]; ok && e.Deleted.Equal(l.now) {
		e.Deleted = l.seen
	}
	_, ok := slices.BinarySearch(x.marks, e.mark())
	return ok
}

// entry removes a confirmed entry of the trash.
func (x *removal) entry(e *Entry) error {
	full, err := x.drop(e, true)
	if !full || err != nil {
		return err
	}
	// Things that an interrupted restore left inside.
	err = x.walk(x.stop, e.Ino, func(in *Entry) error {
		if !x.confirmed(in) {
			return nil
		}
		// A restore can bring the folder back at this moment.
		if _, now, ok, err := x.child(x.stop, e.hourIno, e.ID.Leaf); err != nil {
			return err
		} else if !ok || now != e.Ino {
			return errTaken
		}
		_, err := x.drop(in, in.Kind != KindFolder)
		return err
	})
	if err == errTaken {
		return nil
	}
	if err != nil {
		return err
	}
	if full, err = x.drop(e, false); full {
		x.fail("The folder " + e.Name + " holds something that came into it after the count. It stays in the trash.")
	}
	return err
}

func (x *removal) fail(why string) {
	x.done.Failed++
	if x.done.Error == "" {
		x.done.Error = why
	}
}

// drop removes one name for good and counts it. full: it is a folder with
// something in it, and nothing was done. check looks at the entry once more
// before, because the batch it came in can be seconds old; not for a folder
// whose contents were removed here, which moved its time.
func (x *removal) drop(e *Entry, check bool) (full bool, err error) {
	if x.stop.Err() != nil {
		return false, &Error{Code: CodeInterrupt, Msg: "The work was stopped before the end."}
	}
	if check {
		now, err := x.fillAll(x.stop, []Entry{*e})
		if err != nil {
			return false, err
		}
		if len(now) == 0 || !x.confirmed(&now[0]) {
			return false, nil
		}
		e = &now[0]
	}
	remove := x.m.Unlink
	if e.Kind == KindFolder {
		remove = x.m.Rmdir
	}
	x.before()
	switch st := remove(x.ctx, meta.Ino(e.hourIno), e.ID.Leaf, true); st {
	case 0:
		x.done.Count++
		if e.Nlink <= 1 {
			x.done.Bytes += e.Size
		}
		x.did(x.done.Count)
		if e.linked && e.Nlink > 1 {
			as, err := x.attrs(x.stop, []uint64{e.Ino})
			if err != nil {
				return false, err
			}
			if a := as[0]; a != nil && a.Nlink == e.Nlink-1 {
				x.links[e.Ino] = link{seen: e.Deleted, now: time.Unix(a.Ctime, int64(a.Ctimensec))}
			}
		}
	case syscall.ENOENT: // the clean-up or a restore was first
	case syscall.ENOTEMPTY:
		return true, nil
	default:
		x.fail(opError(st).Error())
	}
	return false, nil
}
