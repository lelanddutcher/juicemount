//go:build linux || darwin || windows

package voltrash

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/lelanddutcher/juicemount/internal/historypath"
	"github.com/redis/go-redis/v9"
)

// historyRows bounds the rows of one list.
const historyRows = 2000

// HasHistory reports whether the volume has a history folder.
func (v *View) HasHistory(ctx context.Context) (bool, error) {
	_, ok, err := v.find(ctx, historypath.Dir)
	return ok, err
}

// HistoryTop lists the folders at the top of the volume, without hidden ones.
func (v *View) HistoryTop(ctx context.Context) ([]HistoryDir, error) {
	out := []HistoryDir{}
	err := v.each(ctx, rootIno, func(name string, ino uint64) error {
		if !strings.HasPrefix(name, ".") {
			out = append(out, HistoryDir{Ino: ino, Name: name})
		}
		return nil
	})
	return sortDirs(out), err
}

func sortDirs(ds []HistoryDir) []HistoryDir {
	slices.SortFunc(ds, func(a, b HistoryDir) int {
		return cmp.Or(cmp.Compare(strings.ToLower(a.Name), strings.ToLower(b.Name)), cmp.Compare(a.Ino, b.Ino))
	})
	return slices.Compact(ds)
}

// HistoryGone lists the folders that have versions and are not in the volume
// any more, by their last known path.
func (v *View) HistoryGone(ctx context.Context) ([]HistoryDir, error) {
	out := []HistoryDir{}
	root, ok, err := v.find(ctx, historypath.Dir)
	if err != nil || !ok {
		return out, err
	}
	at := map[uint64]uint64{}
	var nums []uint64
	err = v.each(ctx, root, func(name string, ino uint64) error {
		if n, err := strconv.ParseUint(name, 10, 64); err == nil {
			nums, at[n] = append(nums, n), ino
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	for part := range slices.Chunk(nums, scanStep) {
		as, err := v.attrs(ctx, part)
		if err != nil {
			return nil, err
		}
		for i, a := range as {
			// A folder inside a deleted one is in the trash by itself.
			if a != nil && !a.Parent.IsTrash() || len(out) == historyRows {
				continue
			}
			p, err := v.folderPath(ctx, at[part[i]])
			if err != nil {
				return nil, err
			}
			// Nothing is in it any more, or only in the trash.
			if ns, err := v.sizes(ctx, []uint64{at[part[i]]}); err != nil {
				return nil, err
			} else if ns[0] == 0 {
				continue
			}
			out = append(out, HistoryDir{Ino: part[i], Name: cmp.Or(p, fmt.Sprintf("folder %d", part[i]))})
		}
	}
	return sortDirs(out), nil
}

// HistoryFolder lists the subfolders of a folder and its files that have
// versions or could have some.
func (v *View) HistoryFolder(ctx context.Context, folder uint64, rules *HistoryRules) (*HistoryListing, error) {
	l := &HistoryListing{Folders: []HistoryDir{}, Files: []HistoryFile{}, Kinds: map[string]int{}}
	nodes, ok, err := v.newResolver().chain(ctx, folder)
	if err != nil {
		return nil, err
	}
	l.State = FolderGone
	on := false
	if ok {
		l.State = FolderLive
		for _, n := range nodes {
			l.Path = join(cmp.Or(l.Path, "/"), n.name)
			if n.trash != nil {
				l.State = FolderTrashed
			}
			if skipFolder(n.name) {
				l.Skip = SkipFolder
			}
		}
		if len(nodes) == 0 || !slices.Contains(rules.Folders, nodes[0].ino) {
			l.Skip = SkipOff
		}
		on = l.Skip == ""
	}
	files := map[string]*HistoryFile{}
	row := func(name string) *HistoryFile {
		f := files[name]
		if f == nil {
			f = &HistoryFile{Name: name}
			files[name] = f
		}
		return f
	}
	if l.State == FolderLive {
		for cur := uint64(0); ; {
			kv, next, err := v.rdb.HScan(ctx, dirKey(folder), cur, "*", scanStep).Result()
			if err != nil {
				return nil, err
			}
			for i := 0; i+1 < len(kv); i += 2 {
				typ, ino, ok := parseDirent(kv[i+1])
				if !ok || strings.HasPrefix(kv[i], ".") {
					continue
				}
				if typ == meta.TypeDirectory && !besideRe.MatchString(kv[i]) {
					l.Folders = append(l.Folders, HistoryDir{Ino: ino, Name: kv[i]})
				}
				if typ != meta.TypeFile {
					continue
				}
				f := row(kv[i])
				f.Live, f.ino = true, ino
			}
			if cur = next; cur == 0 {
				break
			}
		}
	}
	// What the history has.
	root, ok, err := v.find(ctx, historypath.Dir)
	if err != nil {
		return nil, err
	}
	if ok {
		_, home, ok, err := v.look(ctx, root, strconv.FormatUint(folder, 10))
		if err != nil {
			return nil, err
		}
		if ok {
			if l.State == FolderGone {
				if l.Path, err = v.folderPath(ctx, home); err != nil {
					return nil, err
				}
			}
			var names []string
			var dirs []uint64
			if err := v.each(ctx, home, func(name string, ino uint64) error {
				names, dirs = append(names, name), append(dirs, ino)
				return nil
			}); err != nil {
				return nil, err
			}
			for from := 0; from < len(names); from += scanStep {
				to := min(from+scanStep, len(names))
				cmds, err := v.rdb.Pipelined(ctx, func(p redis.Pipeliner) error {
					for _, d := range dirs[from:to] {
						p.HKeys(ctx, dirKey(d))
					}
					return nil
				})
				if err != nil {
					return nil, err
				}
				for i, c := range cmds {
					for _, leaf := range c.(*redis.StringSliceCmd).Val() {
						if t, ok := parseVersionLeaf(leaf); ok {
							row(names[from+i]).add(t)
						}
					}
				}
			}
		}
	}
	// What waits in the trash.
	if on {
		err = v.scanAll(ctx, strconv.FormatUint(folder, 10)+"-*", func(es []Entry) error {
			if err := v.realNames(ctx, es); err != nil {
				return err
			}
			es = slices.DeleteFunc(es, func(e Entry) bool { return e.Folder != folder || !rules.wants(&e) })
			es, err := v.fillAll(ctx, es)
			for i := range es {
				if rules.fits(&es[i]) {
					row(es[i].Name).add(es[i].Deleted)
				}
			}
			return err
		})
		if err != nil {
			return nil, err
		}
	}
	// Former saves belong to the row of their file.
	has := func(name string) bool { f := files[name]; return f != nil && (f.Live || f.Versions > 0) }
	kept := map[string]bool{}
	for name, f := range files {
		if f.Versions > 0 {
			kept[fileOf(name, has)] = true
		}
	}
	rows := map[string]*HistoryFile{}
	for name, f := range files {
		main := fileOf(name, has)
		if main != name && files[main] == nil && !kept[main] {
			main = name // a former save alone, without any history
		}
		to := rows[main]
		if to == nil {
			to = &HistoryFile{Name: main}
			if own := files[main]; own != nil {
				to.Live, to.ino = own.Live, own.ino
			}
			rows[main] = to
		}
		to.Versions += f.Versions
		if f.Last.After(to.Last) {
			to.Last = f.Last
		}
		if main != name && f.Live {
			to.Beside = append(to.Beside, BesideFile{Name: name})
		}
	}
	// A file of another kind without versions is only counted.
	var show []*HistoryFile
	var inos []uint64
	for name, f := range rows {
		kind, ok := kindOfName(name)
		if f.Versions == 0 && !(ok && rules.keepsKind(kind)) {
			l.Kinds[cmp.Or(kind, "?")] += 1 + len(f.Beside)
			continue
		}
		show, inos = append(show, f), append(inos, f.ino)
	}
	as, err := v.attrs(ctx, inos)
	if err != nil {
		return nil, err
	}
	for i, f := range show {
		if a := as[i]; f.Live && a != nil {
			f.Size, f.Saved = int64(a.Length), time.Unix(a.Mtime, int64(a.Mtimensec))
			// A file that took the place of another one was written before that.
			f.InPlace = f.Versions > 0 && f.Saved.Sub(f.Last) > inPlaceSlack
			kind, _ := kindOfName(f.Name)
			switch {
			case !rules.keepsKind(kind):
				f.Skip = SkipKind
			case a.Nlink > 1:
				f.Skip = SkipLinked
			case rules.MaxSize > 0 && f.Size > rules.MaxSize:
				f.Skip = SkipSize
			case len(f.Name) > longestName:
				f.Skip = SkipName
			}
		}
		l.Files = append(l.Files, *f)
	}
	slices.SortFunc(l.Files, func(a, b HistoryFile) int {
		return cmp.Or(cmp.Compare(strings.ToLower(a.Name), strings.ToLower(b.Name)), cmp.Compare(a.Name, b.Name))
	})
	sortDirs(l.Folders)
	if len(l.Files) > historyRows {
		l.Files, l.More = l.Files[:historyRows], true
	}
	if len(l.Folders) > historyRows {
		l.Folders, l.More = l.Folders[:historyRows], true
	}
	return l, nil
}

// switchedOn: the mover takes versions out of the trash for this folder.
func (v *View) switchedOn(ctx context.Context, folder uint64, rules *HistoryRules) (bool, error) {
	nodes, ok, err := v.newResolver().chain(ctx, folder)
	return ok && len(nodes) > 0 && slices.Contains(rules.Folders, nodes[0].ino) &&
		!slices.ContainsFunc(nodes, func(n *node) bool { return skipFolder(n.name) }), err
}

func (f *HistoryFile) add(replaced time.Time) {
	f.Versions++
	if replaced.After(f.Last) {
		f.Last = replaced
	}
}

func (v *View) look(ctx context.Context, dir uint64, name string) (typ uint8, ino uint64, ok bool, err error) {
	val, err := v.rdb.HGet(ctx, dirKey(dir), name).Result()
	if err != nil && err != redis.Nil {
		return 0, 0, false, err
	}
	typ, ino, ok = parseDirent(val)
	return typ, ino, ok, nil
}

// realNames gives files in the trash the name that they had before their
// program moved them away to save a new one. The folder is always the one that
// the file was deleted from: a login can write any number into the attribute,
// also that of a folder where it has no right to save.
func (v *View) realNames(ctx context.Context, es []Entry) error {
	var hidden []*Entry
	for i := range es {
		e := &es[i]
		if e.Kind == KindFile && !e.Cut && hiddenRe.MatchString(e.Name) {
			hidden = append(hidden, e)
		}
	}
	if len(hidden) > 0 {
		cmds, err := v.rdb.Pipelined(ctx, func(p redis.Pipeliner) error {
			for _, e := range hidden {
				p.HGet(ctx, "x"+strconv.FormatUint(e.Ino, 10), historypath.FormerNameAttr)
			}
			return nil
		})
		if err != nil && err != redis.Nil {
			return err
		}
		for i, c := range cmds {
			val, err := c.(*redis.StringCmd).Result()
			if err != nil && err != redis.Nil {
				return err
			}
			folder, name, ok := historypath.ParseFormerName([]byte(val))
			if ok = ok && folder == hidden[i].Folder; ok {
				hidden[i].Name = name
			}
			hidden[i].nameless = !ok
		}
	}
	for i := range es {
		e := &es[i]
		if e.Kind == KindFile && !e.Cut {
			if m := besideRe.FindStringSubmatch(e.Name); m != nil {
				e.Name = m[1]
			}
		}
	}
	return nil
}

// wants and fits: is an entry of the trash a version that the mover takes?
func (r *HistoryRules) wants(e *Entry) bool {
	kind, ok := kindOfName(e.Name)
	return e.Kind == KindFile && !e.Cut && ok && r.keepsKind(kind)
}

func (r *HistoryRules) fits(e *Entry) bool {
	return e.Nlink <= 1 && (r.MaxSize <= 0 || e.Size <= r.MaxSize)
}

// HistoryVersions is the page of one file: its versions in the history and
// those that wait in the trash, together with those of its former saves.
func (v *View) HistoryVersions(ctx context.Context, folder uint64, name string, rules *HistoryRules) (*FileHistory, error) {
	f, err := v.family(ctx, folder, name, rules)
	if err != nil {
		return nil, err
	}
	out := &FileHistory{Name: f.name, Live: f.live[f.name] != 0, Versions: f.versions}
	var names []string
	var inos []uint64
	for n, ino := range f.live {
		if n != f.name {
			names, inos = append(names, n), append(inos, ino)
		}
	}
	as, err := v.attrs(ctx, inos)
	if err != nil {
		return nil, err
	}
	for i, a := range as {
		if a != nil {
			out.Beside = append(out.Beside, BesideFile{Name: names[i], Size: int64(a.Length), Saved: time.Unix(a.Mtime, int64(a.Mtimensec))})
		}
	}
	slices.SortFunc(out.Beside, func(a, b BesideFile) int { return b.Saved.Compare(a.Saved) })
	if len(f.live) == 0 {
		marks, err := v.goneMarks(ctx, f.dirs)
		if err != nil {
			return nil, err
		}
		for _, t := range marks {
			if !t.IsZero() && (out.GoneSince.IsZero() || t.Before(out.GoneSince)) {
				out.GoneSince = t
			}
		}
		if !out.GoneSince.IsZero() {
			out.GoneSince = newest(later(out.GoneSince, f.ended), f.versions)
		}
	}
	return out, nil
}

// stemNames scans a folder for the names that come down to one of the stems:
// every name that fileOf can put into one list with a file of that stem. This
// is the one place that says what of a file is there, for its page and for the
// mover. rest, when not nil, is called after each step.
func (v *View) stemNames(ctx context.Context, dir uint64, match string, stems map[string]bool, rest func(time.Time) error) (files, dirs map[string]uint64, err error) {
	files, dirs = map[string]uint64{}, map[string]uint64{}
	for cur := uint64(0); ; {
		since := time.Now()
		kv, next, err := v.rdb.HScan(ctx, dirKey(dir), cur, match, scanStep).Result()
		if err != nil {
			return nil, nil, err
		}
		for i := 0; i+1 < len(kv); i += 2 {
			typ, ino, ok := parseDirent(kv[i+1])
			switch {
			case !ok || !stems[stemOf(kv[i])]:
			case typ == meta.TypeDirectory:
				dirs[kv[i]] = ino
			default:
				files[kv[i]] = ino
			}
		}
		if rest != nil {
			if err := rest(since); err != nil {
				return nil, nil, err
			}
		}
		if cur = next; cur == 0 {
			return files, dirs, nil
		}
	}
}

// familyView is a file with its former saves, as it is now.
type familyView struct {
	name     string
	versions []Version            // of all of them, newest first
	sides    map[string][]sidecar // name -> its "._" files
	dirs     []historyDir         // their folders in the history
	live     map[string]uint64    // those that are there now
	ended    time.Time            // when one of them last went to the trash
}

// family finds everything about a file and its former saves. name can be one
// of those. With rules, what waits in the trash must be a version by them, in
// a folder that is switched on.
func (v *View) family(ctx context.Context, folder uint64, name string, rules *HistoryRules) (*familyView, error) {
	f := &familyView{sides: map[string][]sidecar{}}
	stem := stemOf(name)
	stems, match := map[string]bool{stem: true}, globEscape(stem)+"*"
	on, err := true, error(nil)
	if rules != nil {
		if on, err = v.switchedOn(ctx, folder, rules); err != nil {
			return nil, err
		}
	}
	if f.live, _, err = v.stemNames(ctx, folder, match, stems, nil); err != nil {
		return nil, err
	}
	// The trash before the history: what the mover takes in between is then
	// seen twice, and not missed.
	seen := map[uint64]bool{}
	var waits []Version
	ends := map[string]time.Time{}
	err = v.scanAll(ctx, fmt.Sprintf("%d-*", folder), func(es []Entry) error {
		if err := v.realNames(ctx, es); err != nil {
			return err
		}
		es = slices.DeleteFunc(es, func(e Entry) bool {
			return e.Folder != folder || e.Kind != KindFile || e.Cut || stemOf(strings.TrimPrefix(e.Name, "._")) != stem || seen[e.Ino]
		})
		es, err := v.fillAll(ctx, es)
		for i := range es {
			e := &es[i]
			seen[e.Ino] = true
			main, side := strings.CutPrefix(e.Name, "._")
			if !side {
				ends[e.Name] = later(ends[e.Name], e.Deleted)
			}
			switch {
			case e.Nlink > 1:
			case side:
				f.sides[main] = append(f.sides[main], sidecar{ino: e.Ino, written: e.mtime, until: e.Deleted})
			case rules != nil && !(on && rules.wants(e) && rules.fits(e)):
			default:
				waits = append(waits, Version{ID: VersionID{Folder: folder, Name: []byte(e.Name), Leaf: []byte(e.ID.Leaf), Hour: e.ID.Hour},
					Ino: e.Ino, Size: e.Size, Saved: e.mtime, Replaced: e.Deleted})
			}
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	home, ok, err := v.find(ctx, historypath.Dir+"/"+strconv.FormatUint(folder, 10))
	if err != nil {
		return nil, err
	}
	if ok {
		_, dirs, err := v.stemNames(ctx, home, match, stems, nil)
		if err != nil {
			return nil, err
		}
		for n, ino := range dirs {
			f.dirs = append(f.dirs, historyDir{n, ino})
		}
	}
	kept, err := v.keptAll(ctx, folder, f.dirs)
	if err != nil {
		return nil, err
	}
	have := map[uint64]bool{}
	known := map[string]bool{}
	for i, k := range kept {
		f.versions = append(f.versions, k.versions...)
		f.sides[f.dirs[i].name] = append(f.sides[f.dirs[i].name], k.sides...)
		known[f.dirs[i].name] = len(k.versions) > 0
		for _, x := range k.versions {
			have[x.Ino] = true
		}
	}
	for _, w := range waits {
		if !have[w.Ino] {
			f.versions = append(f.versions, w)
			known[string(w.ID.Name)] = true
		}
	}
	// Which of these names are one file?
	has := func(n string) bool { return known[n] || f.live[n] != 0 }
	f.name = fileOf(name, has)
	other := func(n string) bool { return fileOf(n, has) != f.name }
	f.versions = slices.DeleteFunc(f.versions, func(x Version) bool { return other(string(x.ID.Name)) })
	f.dirs = slices.DeleteFunc(f.dirs, func(d historyDir) bool { return other(d.name) })
	maps.DeleteFunc(f.live, func(n string, _ uint64) bool { return other(n) })
	for n, t := range ends {
		if !other(n) {
			f.ended = later(f.ended, t)
		}
	}
	sortVersions(f.versions)
	// The "._" files that are there now can be older than a version.
	var names []string
	for n := range f.sides {
		names = append(names, "._"+n)
	}
	for _, x := range f.versions {
		names = append(names, "._"+string(x.ID.Name))
	}
	slices.Sort(names)
	names = slices.Compact(names)
	now, err := v.there(ctx, folder, names)
	if err != nil {
		return nil, err
	}
	for n, ino := range now {
		as, err := v.attrs(ctx, []uint64{ino})
		if err != nil {
			return nil, err
		}
		if as[0] != nil {
			f.sides[n[2:]] = append(f.sides[n[2:]], sidecar{ino: ino, written: time.Unix(as[0].Mtime, int64(as[0].Mtimensec))})
		}
	}
	return f, nil
}
