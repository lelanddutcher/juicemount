//go:build linux || darwin || windows

package voltrash

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"path"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/lelanddutcher/juicemount/internal/historypath"
	"github.com/redis/go-redis/v9"
)

// historyBatch bounds how many versions one pass moves, and how many it holds
// in memory. The oldest go first, because they leave the trash first.
var historyBatch = 100000

// historyFiles is how many files with history the clean-up reads at once.
const historyFiles = 100

// folderPathAttr is an attribute of a folder of the history: the last path of
// the folder it belongs to, for the day that one is gone.
const folderPathAttr = "user.jm.folder"

// goneAttr is an attribute of the folder of one file's history: since when
// nothing of the file is there (unix ms, the server's clock).
const goneAttr = "user.jm.gone"

// waiting is a file in the trash that can be a version. main is the name of
// the file it belongs to: another one than its own for a "._" file.
type waiting struct {
	Entry
	main string
	live bool // that file is there now
}

func (w *waiting) side() bool { return w.main != w.Name }

type historian struct {
	*Mover
	stop   context.Context
	req    *HistoryRequest
	rep    *HistoryReport
	done   int
	parent map[uint64]uint64 // folder -> folder it is in, or was in before it was deleted
	names  map[uint64]string // folder -> its name
	listed map[uint64]bool   // folders whose subfolders are all in names
	places map[uint64]place
	dirs   map[string]uint64 // folders of the history that exist
}

// place says whether the files of a folder are versions.
type place struct {
	skip string // a reason, or ""
	path string
}

// History is one pass: it moves the versions out of the trash, and with Thin
// it lets go of old ones. It only takes names out of the trash and out of the
// history folder, and never puts one over another. Each step is one
// transaction and nothing else keeps a record, so a pass can end anywhere, and
// two at the same time share the work.
func (v *Mover) History(ctx context.Context, req *HistoryRequest) (*HistoryReport, error) {
	h := v.historian(ctx, req, v.m.GetFormat().TrashDays)
	if err := h.root(); err != nil {
		return h.rep, err
	}
	if len(req.Rules.Folders) > 0 {
		if err := h.take(); err != nil {
			return h.rep, err
		}
	}
	if h.rep.TrashDays == 0 {
		// What was in the trash before is taken above. Nothing is thinned:
		// without a trash it would be gone at once.
		return h.rep, &Error{Code: CodeTrashOff, Msg: "The volume's trash is off, so a file that is replaced is gone at once and cannot be kept. Set the trash to 1 day or more."}
	}
	if req.Thin {
		return h.rep, h.thin()
	}
	return h.rep, nil
}

func (v *Mover) historian(ctx context.Context, req *HistoryRequest, trashDays int) *historian {
	return &historian{Mover: v, stop: ctx, req: req, parent: map[uint64]uint64{}, names: map[uint64]string{},
		listed: map[uint64]bool{}, places: map[uint64]place{}, dirs: map[string]uint64{},
		rep: &HistoryReport{Skipped: map[string]int{}, Kinds: map[string]int{}, TrashDays: trashDays}}
}

// worked tells the Manager that the pass goes on.
func (h *historian) worked(n int) {
	h.done += n
	h.did(h.done)
}

// rest leaves the metadata server at least as long idle as it was busy.
func (h *historian) rest(since time.Time) error {
	h.worked(1)
	select {
	case <-h.stop.Done():
		return h.stop.Err()
	case <-time.After(time.Since(since)):
		return nil
	}
}

// root finds or makes the history folder.
func (h *historian) root() error {
	at, ok, err := h.find(h.stop, historypath.Dir)
	if err != nil {
		return err
	}
	if was := h.req.Root; was != 0 && was != at {
		as, err := h.attrs(h.stop, []uint64{was})
		if err != nil {
			return err
		}
		if as[0] != nil {
			p, state, err := h.Where(h.stop, was)
			if err != nil {
				return err
			}
			where, live := "It is at "+p+" now. The page Version history can move it back.", p
			if state == FolderTrashed {
				live, where = "", "It was deleted. Restore it in the Trash tab before the trash lets it go."
			} else if state == FolderGone {
				live, where = "", "Its folder is gone."
			}
			return &Error{Code: CodeMovedAway, Msg: "The folder of the version history is not at " + historypath.Dir + " any more. " + where, Where: live}
		}
	}
	if !ok {
		if len(h.req.Rules.Folders) == 0 {
			return nil
		}
		if at, err = h.makeRoot(h.stop); err != nil {
			return err
		}
	}
	h.rep.Root = at
	return nil
}

// makeRoot finds or makes the history folder.
func (v *Mover) makeRoot(ctx context.Context) (dir uint64, err error) {
	dir = rootIno
	parts := strings.Split(historypath.Dir[1:], "/")
	for i, name := range parts {
		mode := uint16(0o700)
		if i < len(parts)-1 {
			mode = 0 // like the folder it is in: the farm and the Macs write there too
		}
		if dir, err = v.folder(ctx, dir, name, mode); err != nil {
			return 0, err
		}
	}
	return dir, nil
}

// find walks a path from the top of the volume.
func (v *View) find(ctx context.Context, p string) (uint64, bool, error) {
	dir := rootIno
	for _, name := range strings.Split(strings.TrimPrefix(p, "/"), "/") {
		val, err := v.rdb.HGet(ctx, dirKey(dir), name).Result()
		if err != nil && err != redis.Nil {
			return 0, false, err
		}
		typ, ino, ok := parseDirent(val)
		if !ok || typ != meta.TypeDirectory {
			return 0, false, nil
		}
		dir = ino
	}
	return dir, true, nil
}

// folder finds or makes a folder. Mode 0 takes mode and owner of dir.
func (v *Mover) folder(ctx context.Context, dir uint64, name string, mode uint16) (uint64, error) {
	for try := 0; try < 3; try++ {
		typ, ino, ok, err := v.child(ctx, dir, name)
		if err != nil {
			return 0, err
		}
		if ok && typ != meta.TypeDirectory {
			return 0, &Error{Code: CodeIO, Msg: "Something that is no folder has the name " + name + " in the version history."}
		}
		if ok {
			return ino, nil
		}
		v.before()
		var made meta.Ino
		set := meta.Attr{}
		perm := mode
		if mode == 0 {
			as, err := v.attrs(ctx, []uint64{dir})
			if err != nil {
				return 0, err
			}
			if as[0] != nil {
				set, perm = *as[0], as[0].Mode
			}
		}
		st := v.m.Mkdir(v.ctx, meta.Ino(dir), name, perm, 0, 0, &made, nil)
		if st == 0 {
			if mode == 0 && (set.Uid != 0 || set.Gid != 0) {
				v.m.SetAttr(v.ctx, made, meta.SetAttrUID|meta.SetAttrGID, 0, &set)
			}
			return uint64(made), nil
		}
		if st != syscall.EEXIST {
			return 0, opError(st)
		}
	}
	return 0, &Error{Code: CodeIO, Msg: "A folder of the version history could not be made."}
}

// errEnough ends the search of a pass that moved as much as it may.
var errEnough = errors.New("enough")

// take moves what is a version from the trash into the history.
func (h *historian) take() error {
	life := h.rep.TrashDays
	if h.req.TrashDays > 0 {
		life = h.req.TrashDays
	}
	now := h.Now()
	// The last content of a deleted file stays, so that the Trash tab can
	// bring the file or its folder back. last has the newest one of each name.
	type key struct {
		folder uint64
		name   string
	}
	last := map[key]waiting{}
	stay := func(w *waiting) {
		if !w.side() {
			h.rep.Waiting++
			h.rep.WaitHours[w.ID.Hour]++
		}
	}
	h.rep.WaitHours = map[string]int{}
	var sides []waiting
	err := h.candidates(func(part []waiting) error {
		for _, w := range part {
			if !w.live && !h.req.TakeWaiting && !leavesSoon(w.ID.Hour, life, now) {
				k := key{w.Folder, w.Name}
				old, ok := last[k]
				switch {
				case ok && old.ID == w.ID:
					continue // a scan may return an entry twice
				case !ok && len(last) >= historyBatch:
					stay(&w)
					continue
				case !ok:
					last[k] = w
					continue
				case !w.Deleted.Before(old.Deleted):
					last[k], w = w, old
				}
			}
			switch {
			case !w.side() && h.rep.Moved >= historyBatch:
				h.rep.More = true
				h.left(w.ID.Hour)
				return errEnough
			case !w.side():
				if err := h.keep(&w); err != nil {
					return err
				}
			case len(sides) < historyBatch:
				sides = append(sides, w)
			default:
				h.rep.More = true
			}
		}
		return nil
	})
	if err != nil && err != errEnough {
		return err
	}
	for _, w := range last {
		stay(&w)
	}
	// The "._" files at the end: they only go where a version is.
	for i := range sides {
		if err := h.keep(&sides[i]); err != nil {
			return err
		}
	}
	return nil
}

// left notes a version that this pass did not take although it wanted to.
func (h *historian) left(hour string) {
	if h.rep.LeftHour == "" || hour < h.rep.LeftHour {
		h.rep.LeftHour = hour
	}
}

// scan reads one hour of the trash in steps, with a rest after each.
func (h *historian) scan(hour hourDir, match string, fn func([]Entry) error) error {
	since := time.Now()
	return h.scanHour(h.stop, hour, match, func(es []Entry) error {
		if err := h.realNames(h.stop, es); err != nil {
			return err
		}
		// fn rests for its own questions. Moves need no rest: they go one
		// by one, and most of their time is not Redis's.
		err := h.rest(since)
		if err == nil {
			err = fn(es)
		}
		since = time.Now()
		return err
	})
}

// candidates calls fn for the files in the trash that are versions, in steps
// and the oldest hours first, and counts what is not kept. fn may move them.
func (h *historian) candidates(fn func([]waiting) error) error {
	hs, err := h.hours(h.stop)
	if err != nil {
		return err
	}
	// The folders in the trash first: a file's place is looked up through them.
	other := map[uint64]map[string]int{} // folder -> kind -> files of a kind that is not kept
	for _, hour := range hs {
		err := h.scan(hour, "*", func(es []Entry) error {
			for i := range es {
				e := &es[i]
				switch {
				case e.Folder == 0:
				case e.Kind == KindFolder:
					h.parent[e.Ino], h.names[e.Ino] = e.Folder, e.Name
				case e.Kind == KindFile:
					if main, kind, ok := h.sort(e); ok && main == "" {
						if other[e.Folder] == nil {
							other[e.Folder] = map[string]int{}
						}
						other[e.Folder][kind]++
					}
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	if err := h.locate(slices.Collect(maps.Keys(other))); err != nil {
		return err
	}
	for f, kinds := range other {
		if h.places[f].skip == "" {
			for k, n := range kinds {
				if k == SkipHidden {
					h.rep.Skipped[SkipHidden] += n
					continue
				}
				h.rep.Kinds[k] += n
				h.rep.Skipped[SkipKind] += n
			}
		}
	}
	for _, hour := range slices.Backward(hs) {
		err := h.scan(hour, "*", func(es []Entry) error {
			var part []waiting
			var folders []uint64
			for i := range es {
				if es[i].Folder == 0 || es[i].Kind != KindFile {
					continue
				}
				if main, _, ok := h.sort(&es[i]); ok && main != "" {
					part, folders = append(part, waiting{Entry: es[i], main: main}), append(folders, es[i].Folder)
				}
			}
			part, err := h.choose(part, folders)
			if err != nil {
				return err
			}
			return fn(part)
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// choose drops the files that are no versions because of their place, name,
// size or links, and looks whether the others are there now.
func (h *historian) choose(part []waiting, folders []uint64) ([]waiting, error) {
	if len(part) == 0 {
		return nil, nil
	}
	if err := h.locate(folders); err != nil {
		return nil, err
	}
	part = slices.DeleteFunc(part, func(w waiting) bool {
		skip := h.places[w.Folder].skip
		if skip == "" && w.Cut {
			skip = SkipName
		}
		if skip != "" && skip != SkipOff && !w.side() {
			h.rep.Skipped[skip]++
		}
		return skip != ""
	})
	part, err := h.measure(part)
	if err != nil {
		return nil, err
	}
	return part, h.alive(part)
}

// LostVersions counts the versions that go when the entries of the trash that
// go reports are removed. With taken they are only those that the mover leaves
// in the trash: the last contents of deleted files.
func (v *View) LostVersions(ctx context.Context, rules HistoryRules, trashDays int, taken bool, going func(*Entry) bool) (n int, err error) {
	h := (&Mover{View: v, Now: time.Now}).historian(ctx, &HistoryRequest{Rules: rules}, trashDays)
	now := time.Now()
	err = h.candidates(func(part []waiting) error {
		for i := range part {
			w := &part[i]
			if !w.side() && going(&w.Entry) && !(taken && (w.live || leavesSoon(w.ID.Hour, trashDays, now))) {
				n++
			}
		}
		return nil
	})
	return n, err
}

// In reports whether an entry is one of the set.
func (s *Selection) In(e *Entry) bool {
	_, ok := slices.BinarySearch(s.Marks, e.mark())
	return ok
}

// leavesSoon: a quarter of the time in the trash is left, or less. JuiceFS
// removes a whole hour at once, counted from its start.
func leavesSoon(hour string, days int, now time.Time) bool {
	t, err := time.Parse(hourLayout, hour)
	life := time.Duration(days) * 24 * time.Hour
	return err != nil || t.Add(life).Sub(now) <= life/4
}

// sort looks at the name of a file in the trash. main is the name of the file
// it belongs to, "" when its kind is not kept. ok is false for what is never a
// version.
func (h *historian) sort(e *Entry) (main, kind string, ok bool) {
	name := e.Name
	if isSidecar(name) {
		name = name[2:]
	}
	if e.nameless {
		return "", SkipHidden, true
	}
	kind, ok = kindOfName(name)
	if !ok {
		return "", "", false
	}
	if e.Cut || h.req.Rules.keepsKind(kind) {
		return name, kind, true
	}
	if name != e.Name {
		return "", "", false
	}
	if kind == "" || len(kind) > 12 || kind == SkipHidden || !utf8.ValidString(kind) {
		kind = "?"
	}
	return "", kind, true
}

// locate fills places for the given folders.
func (h *historian) locate(folders []uint64) error {
	slices.Sort(folders)
	folders = slices.DeleteFunc(slices.Compact(folders), func(f uint64) bool { _, ok := h.places[f]; return ok })
	// First by number only, which needs no search: is the top-level folder
	// switched on?
	for {
		var ask []uint64
		for _, f := range folders {
			for n := 0; f != rootIno && f != 0 && n < maxDepth; n++ {
				up, ok := h.parent[f]
				if !ok {
					ask = append(ask, f)
					break
				}
				f = up
			}
		}
		if len(ask) == 0 {
			break
		}
		slices.Sort(ask)
		ask = slices.Compact(ask)
		since := time.Now()
		as, err := h.attrs(h.stop, ask)
		if err != nil {
			return err
		}
		for i, a := range as {
			h.parent[ask[i]] = 0
			// A folder that went into the trash after the scan is not known
			// for this pass.
			if a != nil && !a.Parent.IsTrash() {
				h.parent[ask[i]] = uint64(a.Parent)
			}
		}
		if err := h.rest(since); err != nil {
			return err
		}
	}
	for _, f := range folders {
		pl, err := h.locateOne(f)
		if err != nil {
			return err
		}
		h.places[f] = pl
	}
	return nil
}

func (h *historian) locateOne(f uint64) (place, error) {
	var chain []uint64
	for at := f; at != rootIno; at = h.parent[at] {
		if at == 0 || len(chain) == maxDepth {
			return place{skip: SkipGone}, nil
		}
		chain = append(chain, at)
	}
	if len(chain) == 0 || !slices.Contains(h.req.Rules.Folders, chain[len(chain)-1]) {
		return place{skip: SkipOff}, nil
	}
	p := ""
	for _, at := range slices.Backward(chain) {
		name, err := h.nameOf(at)
		if err != nil {
			return place{}, err
		}
		if name == "" {
			return place{skip: SkipGone}, nil
		}
		if skipFolder(name) {
			return place{skip: SkipFolder}, nil
		}
		p += "/" + name
	}
	return place{path: p}, nil
}

// nameOf returns a folder's name. It reads the folder above once for all of
// its subfolders.
func (h *historian) nameOf(f uint64) (string, error) {
	up := h.parent[f]
	if name, ok := h.names[f]; ok || h.listed[up] {
		return name, nil
	}
	h.listed[up] = true
	for cur := uint64(0); ; {
		since := time.Now()
		kv, next, err := h.rdb.HScan(h.stop, dirKey(up), cur, "*", scanStep).Result()
		if err != nil {
			return "", err
		}
		for i := 0; i+1 < len(kv); i += 2 {
			if typ, ino, ok := parseDirent(kv[i+1]); ok && typ == meta.TypeDirectory {
				h.names[ino] = kv[i]
			}
		}
		if err := h.rest(since); err != nil {
			return "", err
		}
		if cur = next; cur == 0 {
			return h.names[f], nil
		}
	}
}

// measure reads the attributes and drops what is too large or has other names.
func (h *historian) measure(found []waiting) ([]waiting, error) {
	out := found[:0]
	for part := range slices.Chunk(found, scanStep) {
		since := time.Now()
		inos := make([]uint64, len(part))
		for i := range part {
			inos[i] = part[i].Ino
		}
		as, err := h.attrs(h.stop, inos)
		if err != nil {
			return nil, err
		}
		for i, a := range as {
			if a == nil {
				continue // removed since
			}
			w := part[i]
			w.fill(a)
			skip := ""
			switch {
			case w.Nlink > 1:
				skip = SkipLinked
			case h.req.Rules.MaxSize > 0 && w.Size > h.req.Rules.MaxSize:
				skip = SkipSize
			}
			if skip == "" {
				out = append(out, w)
			} else if !w.side() {
				h.rep.Skipped[skip]++
			}
		}
		if err := h.rest(since); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// alive fills waiting.live.
func (h *historian) alive(found []waiting) error {
	since := time.Now()
	cmds, err := h.rdb.Pipelined(h.stop, func(p redis.Pipeliner) error {
		for i := range found {
			p.HExists(h.stop, dirKey(found[i].Folder), found[i].main)
		}
		return nil
	})
	if err != nil {
		return err
	}
	for i, c := range cmds {
		// JuiceFS deletes only empty folders, so a file in a deleted folder
		// is not there.
		found[i].live = c.(*redis.BoolCmd).Val()
	}
	return h.rest(since)
}

// keep moves one file into the history.
func (h *historian) keep(w *waiting) error {
	side := w.side()
	fail := func(err error) error {
		if h.stop.Err() != nil {
			return &Error{Code: CodeInterrupt, Msg: "The work was stopped before the end."}
		}
		e := asError(err)
		h.left(w.ID.Hour)
		if h.rep.Failed++; h.rep.Error == "" {
			h.rep.Error = e.Msg
		}
		if h.rep.Failed >= 100 && h.rep.Moved == 0 {
			return e // nothing works; the next pass tries again
		}
		return nil
	}
	for try := 0; ; try++ {
		dir, err := h.home(w, !side)
		if err != nil {
			return fail(err)
		}
		if dir == 0 {
			return nil // a "._" file without a version
		}
		for n := 1; n < 100; n++ {
			leaf := versionLeaf(w.Deleted, w.Ino, n)
			if side {
				leaf = "._" + leaf
			}
			exists, err := h.rename(h.stop, w.hourIno, w.ID.Leaf, w.Ino, dir, leaf, 0)
			switch {
			case err == errTaken:
				return nil // restored, or another pass was first
			case err != nil && try == 0:
				// The folder can be gone: an emptied one is removed.
				clear(h.dirs)
			case err != nil:
				return fail(err)
			case exists:
				continue
			default:
				if !side {
					h.rep.Moved++
					if at, ok := TrashLeaves(w.ID.Hour, h.rep.TrashDays); ok && !w.live && at.Before(h.Now()) {
						h.rep.Late++
					}
				}
				h.rep.MovedBytes += w.Size
				h.worked(1)
				return nil
			}
			break
		}
		if try > 0 {
			return fail(&Error{Code: CodeIO, Msg: "A version could not get a name in the history."})
		}
	}
}

// home is the folder of a file's history. Without add it is 0 when the file
// has none.
func (h *historian) home(w *waiting, add bool) (uint64, error) {
	num := strconv.FormatUint(w.Folder, 10)
	k := num + "/" + w.main
	if at, ok := h.dirs[k]; ok {
		return at, nil
	}
	if !add {
		_, at, ok, err := h.child(h.stop, h.rep.Root, num)
		if err == nil && ok {
			_, at, ok, err = h.child(h.stop, at, w.main)
		}
		if err != nil || !ok {
			return 0, err
		}
		h.dirs[k] = at
		return at, nil
	}
	at, ok := h.dirs[num]
	if !ok {
		var err error
		if at, err = h.folder(h.stop, h.rep.Root, num, 0o700); err != nil {
			return 0, err
		}
		h.dirs[num] = at
		p := h.places[w.Folder].path
		if old, err := h.folderPath(h.stop, at); err == nil && old != p {
			h.m.SetXattr(h.ctx, meta.Ino(at), folderPathAttr, []byte(p), 0)
		}
	}
	at, err := h.folder(h.stop, at, w.main, 0o700)
	if err == nil {
		h.dirs[k] = at
	}
	return at, err
}

// folderPath is the last known path of the folder that a folder of the
// history belongs to.
func (v *View) folderPath(ctx context.Context, at uint64) (string, error) {
	p, err := v.rdb.HGet(ctx, "x"+strconv.FormatUint(at, 10), folderPathAttr).Result()
	if err == redis.Nil {
		err = nil
	}
	return p, err
}

// historyDir is the folder of one file's history, and what is in it.
type historyDir struct {
	name string // the file's name
	ino  uint64
}

type keptFile struct {
	versions []Version
	sides    []sidecar
}

// keptAll reads the versions of files of one folder from their folders in the
// history, and their "._" files, with two questions to Redis.
func (v *View) keptAll(ctx context.Context, folder uint64, dirs []historyDir) ([]keptFile, error) {
	lists, err := v.rdb.Pipelined(ctx, func(p redis.Pipeliner) error {
		for _, d := range dirs {
			p.HGetAll(ctx, dirKey(d.ino))
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	type item struct {
		file int
		leaf string
	}
	var items []item
	var inos []uint64
	for i := range lists {
		for leaf, val := range lists[i].(*redis.MapStringStringCmd).Val() {
			if typ, ino, ok := parseDirent(val); ok && typ == meta.TypeFile {
				if _, ok := parseVersionLeaf(strings.TrimPrefix(leaf, "._")); ok {
					items, inos = append(items, item{i, leaf}), append(inos, ino)
				}
			}
		}
	}
	as, err := v.attrs(ctx, inos)
	if err != nil {
		return nil, err
	}
	out := make([]keptFile, len(dirs))
	for i, a := range as {
		if a == nil {
			continue
		}
		leaf, f := items[i].leaf, &out[items[i].file]
		bare, side := strings.CutPrefix(leaf, "._")
		until, _ := parseVersionLeaf(bare)
		saved, taken := time.Unix(a.Mtime, int64(a.Mtimensec)), time.Unix(a.Ctime, int64(a.Ctimensec))
		if side {
			f.sides = append(f.sides, sidecar{ino: inos[i], home: dirs[items[i].file].ino, leaf: leaf, written: saved, until: until, taken: taken})
			continue
		}
		f.versions = append(f.versions, Version{ID: VersionID{Folder: folder, Name: []byte(dirs[items[i].file].name), Leaf: []byte(leaf)}, Ino: inos[i],
			Size: int64(a.Length), Saved: saved, Replaced: until, Taken: taken, home: dirs[items[i].file].ino})
	}
	return out, nil
}

// each calls fn for the subfolders of dir.
func (v *View) each(ctx context.Context, dir uint64, fn func(name string, ino uint64) error) error {
	for cur := uint64(0); ; {
		kv, next, err := v.rdb.HScan(ctx, dirKey(dir), cur, "*", scanStep).Result()
		if err != nil {
			return err
		}
		for i := 0; i+1 < len(kv); i += 2 {
			if typ, ino, ok := parseDirent(kv[i+1]); ok && typ == meta.TypeDirectory {
				if err := fn(kv[i], ino); err != nil {
					return err
				}
			}
		}
		if cur = next; cur == 0 {
			return nil
		}
	}
}

// extra is a version that the space limit may remove.
type extra struct {
	dir   uint64
	leaf  string
	size  int64
	taken time.Time
	gone  bool // its file is gone
	left  *int // the versions of its file
}

// family is a file with its former saves in the history.
type family struct {
	name  string
	dirs  []historyDir
	live  bool      // something of it is in the folder
	ended time.Time // when one of its names last went to the trash; only look sets it
}

// drop lets one version or "._" file go to the trash, like everything that is
// deleted.
func (h *historian) drop(dir uint64, leaf string) error {
	if h.stop.Err() != nil {
		return &Error{Code: CodeInterrupt, Msg: "The work was stopped before the end."}
	}
	h.before()
	if st := h.m.Unlink(h.ctx, meta.Ino(dir), leaf); st != 0 && st != syscall.ENOENT {
		return opError(st)
	}
	h.worked(1)
	return nil
}

// there returns which of the names are in a folder and no folders themselves.
func (v *View) there(ctx context.Context, folder uint64, names []string) (map[string]uint64, error) {
	out := map[string]uint64{}
	for part := range slices.Chunk(names, scanStep) {
		vals, err := v.rdb.HMGet(ctx, dirKey(folder), part...).Result()
		if err != nil {
			return nil, err
		}
		for i, val := range vals {
			s, _ := val.(string)
			if typ, ino, ok := parseDirent(s); ok && typ != meta.TypeDirectory {
				out[part[i]] = ino
			}
		}
	}
	return out, nil
}

// families sorts the folders of files into files with their former saves. live
// is set for those of which one of these names is there. To know that nothing
// is there takes a look at all names: see look.
func (v *View) families(ctx context.Context, folder uint64, dirs []historyDir) ([]family, error) {
	known := map[string]bool{}
	var ask []string
	for _, d := range dirs {
		known[d.name], ask = true, append(ask, d.name)
		for b, _ := backupOf(d.name); b != ""; b, _ = backupOf(b) {
			ask = append(ask, b)
		}
	}
	live, err := v.there(ctx, folder, ask)
	if err != nil {
		return nil, err
	}
	has := func(n string) bool { return known[n] || live[n] != 0 }
	at := map[string]int{}
	var out []family
	for _, d := range dirs {
		name := fileOf(d.name, has)
		i, ok := at[name]
		if !ok {
			i = len(out)
			at[name], out = i, append(out, family{name: name})
		}
		out[i].dirs = append(out[i].dirs, d)
	}
	for n := range live {
		if i, ok := at[fileOf(n, has)]; ok {
			out[i].live = true
		}
	}
	return out, nil
}

// look reads all names of a folder and says for each of its files whether
// something of it is there, by the rule of the file's page. With ends it also
// looks in the trash for the last time that one of its names went there.
func (h *historian) look(folder uint64, files []*family, ends bool) error {
	stems, known := map[string]bool{}, map[string]bool{}
	for _, f := range files {
		stems[stemOf(f.name)] = true
		for _, d := range f.dirs {
			known[d.name] = true
		}
	}
	live, _, err := h.stemNames(h.stop, folder, "*", stems, h.rest)
	if err != nil {
		return err
	}
	ended := map[string]time.Time{}
	if ends {
		hs, err := h.hours(h.stop)
		if err != nil {
			return err
		}
		for _, hour := range hs {
			err := h.scan(hour, strconv.FormatUint(folder, 10)+"-*", func(es []Entry) error {
				es = slices.DeleteFunc(es, func(e Entry) bool {
					return e.Folder != folder || e.Kind != KindFile || e.Cut || !stems[stemOf(e.Name)]
				})
				es, err := h.fillAll(h.stop, es)
				for i := range es {
					ended[es[i].Name] = later(ended[es[i].Name], es[i].Deleted)
				}
				return err
			})
			if err != nil {
				return err
			}
		}
	}
	has := func(n string) bool { return known[n] || live[n] != 0 || !ended[n].IsZero() }
	at := map[string][]*family{}
	for _, f := range files {
		f.live = false
		at[fileOf(f.name, has)] = append(at[fileOf(f.name, has)], f)
	}
	for n := range live {
		for _, f := range at[fileOf(n, has)] {
			f.live = true
		}
	}
	for n, t := range ended {
		for _, f := range at[fileOf(n, has)] {
			f.ended = later(f.ended, t)
		}
	}
	return nil
}

// gone says since when nothing of a file is there; zero while something is.
// The time is kept as an attribute, because no clock but the server's can be
// trusted. The file was there again in between when a version came after that
// time, or when look found one of its names in the trash that went there later.
func (h *historian) gone(f *family, vs []Version, now time.Time) (since time.Time, err error) {
	marks, err := h.goneMarks(h.stop, f.dirs)
	if err != nil {
		return since, err
	}
	for i, t := range marks {
		switch {
		case t.IsZero():
		case f.live || t.After(now):
			h.before()
			if st := h.m.RemoveXattr(h.ctx, meta.Ino(f.dirs[i].ino), goneAttr); st != 0 && st != meta.ENOATTR {
				return since, opError(st)
			}
		case since.IsZero() || t.Before(since):
			since = t
		}
	}
	if f.live {
		return time.Time{}, nil
	}
	note := func(dirs []historyDir) error {
		for _, d := range dirs {
			h.before()
			if st := h.m.SetXattr(h.ctx, meta.Ino(d.ino), goneAttr, []byte(strconv.FormatInt(since.UnixMilli(), 10)), 0); st != 0 && st != syscall.ENOENT {
				return opError(st)
			}
			h.worked(1)
		}
		return nil
	}
	if since.IsZero() {
		since = now
		err = note(f.dirs[:1])
	} else if f.ended.After(since) {
		since = f.ended
		if since.After(now) { // the clock of another computer
			since = now
		}
		err = note(f.dirs) // the trash forgets it: the earliest note counts
	}
	return newest(since, vs), err
}

func later(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}

func newest(t time.Time, vs []Version) time.Time {
	for i := range vs {
		if vs[i].Taken.After(t) {
			t = vs[i].Taken
		}
	}
	return t
}

// goneMarks reads goneAttr; zero for a folder without it.
func (v *View) goneMarks(ctx context.Context, dirs []historyDir) ([]time.Time, error) {
	cmds, err := v.rdb.Pipelined(ctx, func(p redis.Pipeliner) error {
		for _, d := range dirs {
			p.HGet(ctx, "x"+strconv.FormatUint(d.ino, 10), goneAttr)
		}
		return nil
	})
	if err != nil && err != redis.Nil {
		return nil, err
	}
	out := make([]time.Time, len(dirs))
	for i, c := range cmds {
		val, err := c.(*redis.StringCmd).Result()
		if err != nil && err != redis.Nil {
			return nil, err
		}
		if ms, err := strconv.ParseInt(val, 10, 64); err == nil && ms > 0 {
			out[i] = time.UnixMilli(ms)
		}
	}
	return out, nil
}

// thin lets go of the versions that the rules do not keep.
func (h *historian) thin() error {
	use := &HistoryUsage{}
	h.rep.Usage = use
	if h.rep.Root == 0 {
		return nil
	}
	rules, now := &h.req.Rules, h.Now()
	var extras []extra
	// one is a file with its versions, newest first. expired: all of them leave.
	one := func(folder uint64, f *family, vs []Version, expired bool, kept []keptFile) error {
		drops := rules.thin(vs, now)
		left := new(int)
		need := map[uint64][]time.Time{} // folder -> when its versions were replaced
		for i := range vs {
			if expired || drops[i] {
				if err := h.drop(vs[i].home, string(vs[i].ID.Leaf)); err != nil {
					return err
				}
				if expired {
					h.rep.Gone++
				} else {
					h.rep.Thinned++
				}
				continue
			}
			need[vs[i].home] = append(need[vs[i].home], vs[i].Replaced)
			use.Versions++
			use.Bytes += vs[i].Size
			if *left++; rules.SpaceLimit > 0 && (*left > 1 || !f.live) {
				extras = append(extras, extra{vs[i].home, string(vs[i].ID.Leaf), vs[i].Size, vs[i].Taken, !f.live, left})
			}
		}
		if *left > 0 {
			use.Files++
		}
		for k, d := range f.dirs {
			used := map[int]bool{}
			for _, t := range need[d.ino] {
				used[sidecarOf(t, kept[k].sides)] = true
			}
			for i, s := range kept[k].sides {
				// A new one can be here before its version.
				if !used[i] && (expired || now.Sub(s.taken) > 24*time.Hour) {
					if err := h.drop(d.ino, s.leaf); err != nil {
						return err
					}
				}
			}
			if len(need[d.ino]) == 0 {
				if err := h.tidy(folder, d.name); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if err := h.dropStages(now); err != nil {
		return err
	}
	seen := map[uint64]bool{}
	err := h.each(h.stop, h.rep.Root, func(num string, folder uint64) error {
		number, err := strconv.ParseUint(num, 10, 64)
		if err != nil || seen[folder] {
			return nil
		}
		seen[folder] = true
		var dirs []historyDir
		err = h.each(h.stop, folder, func(name string, dir uint64) error {
			if !seen[dir] {
				seen[dir] = true
				dirs = append(dirs, historyDir{name, dir})
			}
			return nil
		})
		if err != nil {
			return err
		}
		if len(dirs) == 0 {
			return h.forget(num, folder, now)
		}
		since := time.Now()
		files, err := h.families(h.stop, number, dirs)
		if err != nil {
			return err
		}
		if err := h.rest(since); err != nil {
			return err
		}
		var missing []*family
		for i := range files {
			if !files[i].live {
				missing = append(missing, &files[i])
			}
		}
		if len(missing) > 0 {
			if err := h.look(number, missing, false); err != nil {
				return err
			}
		}
		for part := range slices.Chunk(files, historyFiles) {
			since := time.Now()
			var dirs []historyDir
			for _, f := range part {
				dirs = append(dirs, f.dirs...)
			}
			all, err := h.keptAll(h.stop, number, dirs)
			if err != nil {
				return err
			}
			if err := h.rest(since); err != nil {
				return err
			}
			vs, kept := make([][]Version, len(part)), make([][]keptFile, len(part))
			for i := range part {
				n := len(part[i].dirs)
				kept[i], all = all[:n], all[n:]
				for _, k := range kept[i] {
					vs[i] = append(vs[i], k.versions...)
				}
				sortVersions(vs[i])
			}
			// expired returns the files whose versions all leave now.
			expired := func() (out map[*family]bool, old []*family, err error) {
				out = map[*family]bool{}
				for i := range part {
					f := &part[i]
					since, err := h.gone(f, vs[i], now)
					if err != nil {
						return nil, nil, err
					}
					if !f.live && rules.expired(since, now) {
						out[f], old = true, append(old, f)
					}
				}
				return out, old, nil
			}
			leave, old, err := expired()
			if err == nil && len(old) > 0 {
				// The last content goes too. So look once more, also in the trash.
				if err = h.look(number, old, true); err == nil {
					leave, _, err = expired()
				}
			}
			if err != nil {
				return err
			}
			for i := range part {
				if err := one(folder, &part[i], vs[i], leave[&part[i]], kept[i]); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	if rules.SpaceLimit <= 0 || use.Bytes <= rules.SpaceLimit {
		return nil
	}
	slices.SortFunc(extras, func(a, b extra) int {
		if a.gone != b.gone {
			if a.gone {
				return -1
			}
			return 1
		}
		return a.taken.Compare(b.taken)
	})
	for _, x := range extras {
		if use.Bytes <= rules.SpaceLimit {
			return nil
		}
		if err := h.drop(x.dir, x.leaf); err != nil {
			return err
		}
		h.rep.OverSpace++
		use.Versions--
		use.Bytes -= x.size
		if *x.left--; *x.left == 0 {
			use.Files--
		}
	}
	h.rep.StillOver = use.Bytes > rules.SpaceLimit
	return nil
}

// dropStages removes copies whose restore was killed before they had a name.
// The time in the name is the time of the restore.
func (h *historian) dropStages(now time.Time) error {
	names, err := h.rdb.HKeys(h.stop, dirKey(h.rep.Root)).Result()
	for _, name := range names {
		rest, ok := strings.CutPrefix(name, restoringPrefix)
		_, at, _ := strings.Cut(rest, "-")
		ns, perr := strconv.ParseInt(at, 10, 64)
		if ok && perr == nil && now.Sub(time.Unix(0, ns)) > time.Hour {
			h.before()
			h.m.Unlink(h.ctx, meta.Ino(h.rep.Root), name, true)
		}
	}
	return err
}

// tidy moves the folder of one file's history to the trash when it is empty.
// There it stands for the versions that went before it: a restore in the Trash
// tab brings all of them back to the history.
func (h *historian) tidy(dir uint64, name string) error {
	h.before()
	switch st := h.m.Rmdir(h.ctx, meta.Ino(dir), name); st {
	case 0, syscall.ENOENT, syscall.ENOTEMPTY:
		return nil
	default:
		return opError(st)
	}
}

// forget removes the empty folder that stands for a folder of the volume. It
// stays as long as the trash can hold something of it.
func (h *historian) forget(num string, dir uint64, now time.Time) error {
	as, err := h.attrs(h.stop, []uint64{dir})
	if err != nil || as[0] == nil || now.Sub(time.Unix(as[0].Mtime, 0)) <= time.Duration(h.rep.TrashDays+1)*24*time.Hour {
		return err
	}
	h.before()
	switch st := h.m.Rmdir(h.ctx, meta.Ino(h.rep.Root), num, true); st {
	case 0, syscall.ENOENT, syscall.ENOTEMPTY:
		return nil
	default:
		return opError(st)
	}
}

// RemoveVersions lets all versions of a file and of its former saves go to the
// trash. What still waits there goes through the history first: the mover does
// not take back what it once had. count is what the user saw.
func (v *Mover) RemoveVersions(ctx context.Context, folder uint64, name string, count int, req *HistoryRequest) (*Removed, error) {
	h, rules := v.historian(ctx, req, 0), &req.Rules
	done := &Removed{}
	fam, err := v.family(ctx, folder, name, rules)
	if err != nil {
		return done, err
	}
	if len(fam.versions) != count {
		return done, &Error{Code: CodeChanged, Msg: fmt.Sprintf("The file has %d versions now, not %d. Look at the list again.", len(fam.versions), count)}
	}
	if err := h.root(); err != nil {
		return done, err
	}
	if h.rep.Root == 0 { // nothing is switched on, and nothing was kept
		return done, nil
	}
	p, _, err := v.Where(ctx, folder)
	if err != nil {
		return done, err
	}
	h.places[folder] = place{path: p}
	for _, x := range fam.versions {
		if x.ID.Hour == "" {
			continue
		}
		e, err := v.Get(ctx, ID{x.ID.Hour, string(x.ID.Leaf)})
		var gone *Error
		if errors.As(err, &gone) {
			continue // the mover took it meanwhile, or somebody restored it
		} else if err != nil {
			return done, err
		}
		e.Folder, e.Name = folder, string(x.ID.Name)
		if err := h.keep(&waiting{Entry: e, main: e.Name}); err != nil {
			return done, err
		}
		if h.rep.Failed > 0 {
			return done, &Error{Code: CodeIO, Msg: h.rep.Error}
		}
	}
	if fam, err = v.family(ctx, folder, name, rules); err != nil {
		return done, err
	}
	home, ok, err := v.find(ctx, historypath.Dir+"/"+strconv.FormatUint(folder, 10))
	if err != nil || !ok {
		return done, err
	}
	for _, x := range fam.versions {
		if x.home == 0 {
			continue
		}
		if err := h.drop(x.home, string(x.ID.Leaf)); err != nil {
			return done, err
		}
		done.Count++
		done.Bytes += x.Size
	}
	for _, d := range fam.dirs {
		for _, s := range fam.sides[d.name] {
			if s.home != 0 {
				if err := h.drop(s.home, s.leaf); err != nil {
					return done, err
				}
			}
		}
		if err := h.tidy(home, d.name); err != nil {
			return done, err
		}
	}
	return done, nil
}

// HistoryBack puts the history folder back that somebody moved.
func (v *Mover) HistoryBack(ctx context.Context, was uint64) error {
	as, err := v.attrs(ctx, []uint64{was})
	if err != nil {
		return err
	}
	p, state, err := v.Where(ctx, was)
	if err != nil {
		return err
	}
	if state == FolderLive && p == historypath.Dir {
		return nil
	}
	if was == 0 || as[0] == nil || state != FolderLive {
		return &Error{Code: CodeGone, Msg: "The folder is not in the volume, so it cannot be moved back."}
	}
	up, _ := path.Split(historypath.Dir)
	to, err := v.folder(ctx, rootIno, strings.Trim(up, "/"), 0)
	if err != nil {
		return err
	}
	name := path.Base(historypath.Dir)
	exists, err := v.rename(ctx, uint64(as[0].Parent), path.Base(p), was, to, name, 0)
	if err == nil && exists {
		// A restore makes the folder when it needs it. Nothing is in it then,
		// and JuiceFS checks that.
		v.before()
		if st := v.m.Rmdir(v.ctx, meta.Ino(to), name, true); st == 0 {
			exists, err = v.rename(ctx, uint64(as[0].Parent), path.Base(p), was, to, name, 0)
		}
	}
	if err == nil && exists {
		err = &Error{Code: CodeChanged, Msg: "There is another folder at " + historypath.Dir + " now. Move or rename that one first."}
	}
	return err
}

// onlyInHistory counts the files that have versions, belong to one of the
// folders and are not in it.
func (v *View) onlyInHistory(ctx context.Context, folders []Entry) (n int) {
	root, ok, err := v.find(ctx, historypath.Dir)
	if err != nil || !ok {
		return 0
	}
	for i := range folders {
		_, home, ok, err := v.look(ctx, root, strconv.FormatUint(folders[i].Ino, 10))
		if err != nil || !ok {
			continue
		}
		var dirs []historyDir
		_ = v.each(ctx, home, func(name string, ino uint64) error { dirs = append(dirs, historyDir{name, ino}); return nil })
		files, err := v.families(ctx, folders[i].Ino, dirs)
		if err != nil {
			continue
		}
		var names []string
		for _, f := range files {
			names = append(names, f.name)
		}
		if live, err := v.there(ctx, folders[i].Ino, names); err == nil {
			n += len(names) - len(live)
		}
	}
	return n
}

// RestoreVersion puts a copy of a version beside its file, or in
// RestoredVersionsDir when its folder is not in the volume. The copy shares
// the data, so it costs no space until one of the two changes.
// The time in its name is that of zone. A version that still waits in the
// trash comes back this way only from a folder that is switched on.
func (v *Mover) RestoreVersion(ctx context.Context, id VersionID, zone *time.Location, rules *HistoryRules) (*Restored, error) {
	gone := &Error{Code: CodeGone, Msg: "This version is no longer there: the rules of the history or the trash let it go. Reload the list."}
	fam, err := v.family(ctx, id.Folder, string(id.Name), nil)
	if err != nil {
		return nil, err
	}
	ver := fam.version(id)
	if ver == nil {
		return nil, gone
	}
	if ver.home == 0 {
		if on, err := v.switchedOn(ctx, id.Folder, rules); err != nil {
			return nil, err
		} else if !on {
			return nil, &Error{Code: CodeGone, Msg: "The version history is off for this folder, and it does not have this version. Restore the file in the Trash tab."}
		}
	}
	// It comes back under the name that it had. Only what has a name that no
	// person gives, like .blend1, gets the name of its file, so that its program
	// opens it.
	name, sides := savedAs(string(id.Name)), fam.sides[string(id.Name)]
	r := &Restored{ID: id.String(), Renamed: true}
	dir := id.Folder
	p, state, err := v.Where(ctx, dir)
	if err != nil {
		return nil, err
	}
	if state != FolderLive {
		r.FolderGone, p = true, "/"+RestoredVersionsDir
	}
	if err := v.allow(join(p, name)); err != nil {
		return nil, err
	}
	if r.FolderGone {
		if dir, err = v.topDir(ctx, RestoredVersionsDir); err != nil {
			return nil, err
		}
	}
	stage, err := v.makeRoot(ctx)
	if err != nil {
		return nil, err
	}
	// JuiceFS's clone looks whether a name is free, but does not notice when
	// it is taken at the same moment. So the copy is made in the history
	// folder and gets its name with a rename, which does.
	place := func(ino uint64, names func(n int) string) (string, error) {
		tmp := fmt.Sprintf("%s%d-%d", restoringPrefix, ino, time.Now().UnixNano())
		if st := v.clone(ctx, ino, stage, tmp); st == syscall.ENOENT {
			return "", gone
		} else if st != 0 {
			return "", opError(st)
		}
		_, made, ok, err := v.child(ctx, stage, tmp)
		if err == nil && !ok {
			err = gone
		}
		if err == nil {
			// The copy has a name of its own.
			v.before()
			if st := v.m.RemoveXattr(v.ctx, meta.Ino(made), historypath.FormerNameAttr); st != 0 && st != meta.ENOATTR {
				err = opError(st)
			}
		}
		for n := 1; err == nil && n < 100; n++ {
			name := names(n)
			if name == "" {
				break
			}
			var exists bool
			if exists, err = v.rename(ctx, stage, tmp, made, dir, name, 0); err == nil && !exists {
				return name, nil
			}
		}
		v.m.Unlink(v.ctx, meta.Ino(stage), tmp, true)
		return "", err
	}
	final, err := place(ver.Ino, func(n int) string { return versionName(name, ver.Saved.In(zone), n) })
	if err != nil {
		return nil, err
	}
	if final == "" {
		return nil, &Error{Code: CodeIO, Msg: "100 copies of this version are there already."}
	}
	r.Items, r.Path = 1, join(p, final)
	if i := sidecarOf(ver.Replaced, sides); i >= 0 && len(final)+2 <= meta.MaxName {
		// Without it the copy is whole, but has no Finder tags.
		_, _ = place(sides[i].ino, func(n int) string {
			if n > 1 {
				return ""
			}
			return "._" + final
		})
	}
	v.did(1)
	return r, nil
}

// restoringPrefix names a copy that has no name in the volume yet.
const restoringPrefix = ".restoring-"

// clone makes a new file with the data, the date and the attributes of ino.
func (v *Mover) clone(ctx context.Context, ino, dir uint64, name string) syscall.Errno {
	if ctx.Err() != nil {
		return syscall.EINTR
	}
	v.before()
	var count, total uint64
	return v.m.Clone(v.ctx, meta.Ino(dir), meta.Ino(ino), meta.Ino(dir), name, meta.CLONE_MODE_PRESERVE_ATTR, 0, &count, &total)
}

// version finds one version, or nil.
func (f *familyView) version(id VersionID) *Version {
	for i := range f.versions {
		x := &f.versions[i]
		if x.ID.String() == id.String() {
			return x
		}
		// The mover may have taken it since the list was read.
		if id.Hour != "" && x.ID.Hour == "" {
			if p := strings.SplitN(string(id.Leaf), "-", 3); len(p) == 3 && p[1] == strconv.FormatUint(x.Ino, 10) {
				return x
			}
		}
	}
	return nil
}

// versionName is "Cut (version 2026-12-23 14.05).prproj", with the time the
// version was saved, in its own zone. The endings of a former save stay behind
// that of the file: "Cut (version 2026-12-23 14.05).prproj.bak".
func versionName(name string, saved time.Time, n int) string {
	stem := stemOf(name)
	ext := path.Ext(stem) + name[len(stem):]
	if ext == name || len(ext) > 32 {
		ext = ""
	}
	add := " (version " + saved.Format("2006-01-02 15.04")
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
