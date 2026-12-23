//go:build linux || darwin || windows

package voltrash

import (
	"cmp"
	"context"
	"fmt"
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

// historyBatch bounds how many versions one pass holds in memory and moves.
// The oldest go first, because they leave the trash first.
var historyBatch = 100000

// historyFiles is how many files with history the clean-up reads at once.
const historyFiles = 100

// folderPathAttr is an attribute of a folder of the history: the last path of
// the folder it belongs to, for the day that one is gone.
const folderPathAttr = "user.jm.folder"

// waiting is a file in the trash that can be a version. main is the name of
// the file it belongs to: another one than its own for a "._" file.
type waiting struct {
	Entry
	main string
}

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
	h := &historian{Mover: v, stop: ctx, req: req, parent: map[uint64]uint64{}, names: map[uint64]string{},
		listed: map[uint64]bool{}, places: map[uint64]place{}, dirs: map[string]uint64{},
		rep: &HistoryReport{Skipped: map[string]int{}, Kinds: map[string]int{}, TrashDays: v.m.GetFormat().TrashDays}}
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
			where := "It is at " + p + " now. Move it back."
			if state == FolderTrashed {
				where = "It was deleted. Restore it in the Trash tab before the trash lets it go."
			} else if state == FolderGone {
				where = "Its folder is gone."
			}
			return &Error{Code: CodeMovedAway, Msg: "The folder of the version history is not at " + historypath.Dir + " any more. " + where, Where: p}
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

// take moves what is a version from the trash into the history.
func (h *historian) take() error {
	hs, err := h.hours(h.stop)
	if err != nil {
		return err
	}
	// The folders in the trash first: a file's place is looked up through them.
	var found []waiting
	other := map[uint64]map[string]int{} // folder -> kind -> files of a kind that is not kept
	for _, hour := range hs {
		since := time.Now()
		err := h.scanHour(h.stop, hour, "*", func(es []Entry) error {
			for i := range es {
				e := &es[i]
				switch {
				case e.Folder == 0:
				case e.Kind == KindFolder:
					h.parent[e.Ino], h.names[e.Ino] = e.Folder, e.Name
				case e.Kind == KindFile:
					h.sort(e, &found, other)
				}
			}
			err := h.rest(since)
			since = time.Now()
			return err
		})
		if err != nil {
			return err
		}
	}
	// The oldest first. A scan may return an entry twice.
	slices.SortFunc(found, func(a, b waiting) int {
		return cmp.Or(cmp.Compare(a.ID.Hour, b.ID.Hour), cmp.Compare(a.ID.Leaf, b.ID.Leaf))
	})
	found = slices.CompactFunc(found, func(a, b waiting) bool { return a.ID == b.ID })

	var folders []uint64
	for f := range other {
		folders = append(folders, f)
	}
	for i := range found {
		folders = append(folders, found[i].Folder)
	}
	if err := h.locate(folders); err != nil {
		return err
	}
	for f, kinds := range other {
		if h.places[f].skip == "" {
			for k, n := range kinds {
				h.rep.Kinds[k] += n
				h.rep.Skipped[SkipKind] += n
			}
		}
	}
	found = slices.DeleteFunc(found, func(w waiting) bool {
		skip := h.places[w.Folder].skip
		if skip == "" && w.Cut {
			skip = SkipName
		}
		if skip != "" && skip != SkipOff && w.main == w.Name {
			h.rep.Skipped[skip]++
		}
		return skip != ""
	})
	if len(found) > historyBatch {
		found, h.rep.More = found[:historyBatch], true
	}
	if found, err = h.measure(found); err != nil {
		return err
	}
	now := h.Now()
	life := h.rep.TrashDays
	if h.req.TrashDays > 0 {
		life = h.req.TrashDays
	}
	// The last content of a deleted file stays, so that the Trash tab can
	// bring the file or its folder back.
	live, err := h.alive(found)
	if err != nil {
		return err
	}
	type key struct {
		folder uint64
		name   string
	}
	last := map[key]int{}
	for i := range found {
		k := key{found[i].Folder, found[i].Name}
		if j, ok := last[k]; !ok || !found[i].Deleted.Before(found[j].Deleted) {
			last[k] = i
		}
	}
	hold := func(i int) bool {
		w := &found[i]
		return !live[i] && last[key{w.Folder, w.Name}] == i && !h.req.TakeWaiting && !leavesSoon(w.ID.Hour, life, now)
	}
	// The files before the "._" files: those only go where a version is.
	for _, side := range []bool{false, true} {
		for i := range found {
			w := &found[i]
			if side != (w.main != w.Name) {
				continue
			}
			if hold(i) {
				if !side {
					h.rep.Waiting++
				}
				continue
			}
			if err := h.keep(w); err != nil {
				return err
			}
		}
	}
	return nil
}

// leavesSoon: a quarter of the time in the trash is left, or less. JuiceFS
// removes a whole hour at once, counted from its start.
func leavesSoon(hour string, days int, now time.Time) bool {
	t, err := time.Parse(hourLayout, hour)
	life := time.Duration(days) * 24 * time.Hour
	return err != nil || t.Add(life).Sub(now) <= life/4
}

// sort looks at the name of a file in the trash.
func (h *historian) sort(e *Entry, found *[]waiting, other map[uint64]map[string]int) {
	name := e.Name
	if isSidecar(name) {
		name = name[2:]
	}
	kind, ok := kindOfName(name)
	if !ok {
		return
	}
	if e.Cut || h.req.Rules.keepsKind(kind) {
		*found = append(*found, waiting{Entry: *e, main: name})
		return
	}
	if name != e.Name {
		return
	}
	if kind == "" || len(kind) > 12 || !utf8.ValidString(kind) {
		kind = "?"
	}
	if other[e.Folder] == nil {
		other[e.Folder] = map[string]int{}
	}
	other[e.Folder][kind]++
}

// locate fills places for the given folders.
func (h *historian) locate(folders []uint64) error {
	slices.Sort(folders)
	folders = slices.Compact(folders)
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
		if _, ok := h.places[f]; ok {
			continue
		}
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
		if at == 0 || at >= trashIno || len(chain) == maxDepth {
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
			} else if w.main == w.Name {
				h.rep.Skipped[skip]++
			}
		}
		if err := h.rest(since); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// alive reports for each entry whether the file it belongs to is there now.
func (h *historian) alive(found []waiting) ([]bool, error) {
	out := make([]bool, 0, len(found))
	for part := range slices.Chunk(found, scanStep) {
		since := time.Now()
		cmds, err := h.rdb.Pipelined(h.stop, func(p redis.Pipeliner) error {
			for i := range part {
				p.HExists(h.stop, dirKey(part[i].Folder), part[i].main)
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
		for _, c := range cmds {
			// JuiceFS deletes only empty folders, so a file in a deleted
			// folder is not there.
			out = append(out, c.(*redis.BoolCmd).Val())
		}
		if err := h.rest(since); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// keep moves one file into the history.
func (h *historian) keep(w *waiting) error {
	side := w.main != w.Name
	fail := func(err error) error {
		if h.stop.Err() != nil {
			return &Error{Code: CodeInterrupt, Msg: "The work was stopped before the end."}
		}
		e := asError(err)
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

// kept reads the versions of one file from its folder in the history, newest
// first, and its "._" files.
func (v *View) kept(ctx context.Context, folder uint64, name string, dir uint64) ([]Version, []sidecar, error) {
	all, err := v.keptAll(ctx, folder, []historyDir{{name, dir}})
	if err != nil {
		return nil, nil, err
	}
	return all[0].versions, all[0].sides, nil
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

// keptAll is kept for many files of one folder, with two questions to Redis.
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
			f.sides = append(f.sides, sidecar{ino: inos[i], leaf: leaf, written: saved, until: until, taken: taken})
			continue
		}
		f.versions = append(f.versions, Version{ID: VersionID{Folder: folder, Name: []byte(dirs[items[i].file].name), Leaf: []byte(leaf)}, Ino: inos[i],
			Size: int64(a.Length), Saved: saved, Replaced: until, Taken: taken})
	}
	for i := range out {
		sortVersions(out[i].versions)
	}
	return out, nil
}

func sortVersions(vs []Version) {
	slices.SortFunc(vs, func(a, b Version) int {
		return cmp.Or(b.Replaced.Compare(a.Replaced), cmp.Compare(b.Ino, a.Ino))
	})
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
}

// thin lets go of the versions that the rules do not keep. They go to the
// trash, like everything that is deleted.
func (h *historian) thin() error {
	use := &HistoryUsage{}
	h.rep.Usage = use
	if h.rep.Root == 0 {
		return nil
	}
	rules, now := &h.req.Rules, h.Now()
	var extras []extra
	drop := func(dir uint64, leaf string) error {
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
	// one is a file with its versions.
	one := func(folder uint64, d historyDir, vs []Version, sides []sidecar) error {
		used := map[int]bool{}
		left := 0
		for i, gone := range rules.thin(vs, now) {
			if gone {
				if err := drop(d.ino, string(vs[i].ID.Leaf)); err != nil {
					return err
				}
				h.rep.Thinned++
				continue
			}
			used[sidecarOf(vs[i].Replaced, sides)] = true
			use.Versions++
			use.Bytes += vs[i].Size
			if left++; left > 1 && rules.SpaceLimit > 0 {
				extras = append(extras, extra{d.ino, string(vs[i].ID.Leaf), vs[i].Size, vs[i].Taken})
			}
		}
		for i, s := range sides {
			// A new one can be here before its version.
			if !used[i] && now.Sub(s.taken) > 24*time.Hour {
				if err := drop(d.ino, s.leaf); err != nil {
					return err
				}
			}
		}
		if left > 0 {
			use.Files++
			return nil
		}
		return h.tidy(folder, d.name)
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
		var files []historyDir
		err = h.each(h.stop, folder, func(name string, dir uint64) error {
			if !seen[dir] {
				seen[dir] = true
				files = append(files, historyDir{name, dir})
			}
			return nil
		})
		if err != nil {
			return err
		}
		for part := range slices.Chunk(files, historyFiles) {
			since := time.Now()
			all, err := h.keptAll(h.stop, number, part)
			if err != nil {
				return err
			}
			if err := h.rest(since); err != nil {
				return err
			}
			for i, f := range all {
				if err := one(folder, part[i], f.versions, f.sides); err != nil {
					return err
				}
			}
		}
		return h.tidy(h.rep.Root, num)
	})
	if err != nil {
		return err
	}
	if rules.SpaceLimit <= 0 || use.Bytes <= rules.SpaceLimit {
		return nil
	}
	slices.SortFunc(extras, func(a, b extra) int { return a.taken.Compare(b.taken) })
	for _, x := range extras {
		if use.Bytes <= rules.SpaceLimit {
			return nil
		}
		if err := drop(x.dir, x.leaf); err != nil {
			return err
		}
		h.rep.OverSpace++
		use.Versions--
		use.Bytes -= x.size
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

// tidy removes a folder of the history when it is empty, without the trash.
func (h *historian) tidy(dir uint64, name string) error {
	h.before()
	switch st := h.m.Rmdir(h.ctx, meta.Ino(dir), name, true); st {
	case 0, syscall.ENOENT, syscall.ENOTEMPTY:
		return nil
	default:
		return opError(st)
	}
}

// RestoreVersion puts a copy of a version beside its file, or in
// RestoredVersionsDir when its folder is not in the volume. The copy shares
// the data, so it costs no space until one of the two changes.
func (v *Mover) RestoreVersion(ctx context.Context, id VersionID) (*Restored, error) {
	gone := &Error{Code: CodeGone, Msg: "This version is no longer there: the rules of the history or the trash let it go. Reload the list."}
	name := string(id.Name)
	ver, sides, err := v.version(ctx, id)
	if err != nil {
		return nil, err
	}
	if ver == nil {
		return nil, gone
	}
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
	final, err := place(ver.Ino, func(n int) string { return versionName(name, ver.Saved, n) })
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

// version finds one version and the "._" files that can belong to it. It is
// nil when the version is not there.
func (v *View) version(ctx context.Context, id VersionID) (*Version, []sidecar, error) {
	name := string(id.Name)
	vs, sides, err := v.versions(ctx, id.Folder, name)
	if err != nil {
		return nil, nil, err
	}
	for i := range vs {
		if vs[i].ID.String() == id.String() {
			return &vs[i], sides, nil
		}
		// The mover may have taken it since the list was read.
		if id.Hour != "" && vs[i].ID.Hour == "" {
			if p := strings.SplitN(string(id.Leaf), "-", 3); len(p) == 3 && p[1] == strconv.FormatUint(vs[i].Ino, 10) {
				return &vs[i], sides, nil
			}
		}
	}
	return nil, nil, nil
}

// versionName is "Cut (version 2026-12-23 14.05).prproj", with the time the
// version was saved.
func versionName(name string, saved time.Time, n int) string {
	ext := path.Ext(name)
	if ext == name || len(ext) > 32 {
		ext = ""
	}
	add := " (version " + saved.Local().Format("2006-01-02 15.04")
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
