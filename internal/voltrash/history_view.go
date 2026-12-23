//go:build linux || darwin || windows

package voltrash

import (
	"cmp"
	"context"
	"fmt"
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
				if typ == meta.TypeDirectory {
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
	if l.Skip == "" {
		err = v.scanAll(ctx, strconv.FormatUint(folder, 10)+"-*", func(es []Entry) error {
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
	// A file of another kind without versions is only counted.
	var show []*HistoryFile
	var inos []uint64
	for name, f := range files {
		kind, ok := kindOfName(name)
		if f.Versions == 0 && !(ok && rules.keepsKind(kind)) {
			l.Kinds[cmp.Or(kind, "?")]++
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

// wants and fits: is an entry of the trash a version that the mover takes?
func (r *HistoryRules) wants(e *Entry) bool {
	kind, ok := kindOfName(e.Name)
	return e.Kind == KindFile && !e.Cut && ok && r.keepsKind(kind)
}

func (r *HistoryRules) fits(e *Entry) bool {
	return e.Nlink <= 1 && (r.MaxSize <= 0 || e.Size <= r.MaxSize)
}

// HistoryVersions lists the versions of one file, newest first: those in the
// history and those that wait in the trash.
func (v *View) HistoryVersions(ctx context.Context, folder uint64, name string, rules *HistoryRules) ([]Version, error) {
	vs, _, err := v.versions(ctx, folder, name)
	return slices.DeleteFunc(vs, func(x Version) bool {
		e := Entry{Name: name, Kind: KindFile, Size: x.Size, Nlink: 1}
		return x.ID.Hour != "" && !(rules.wants(&e) && rules.fits(&e))
	}), err
}

func (v *View) versions(ctx context.Context, folder uint64, name string) (vs []Version, sides []sidecar, err error) {
	// The trash first: what the mover takes in between is then seen twice,
	// and not missed.
	match := fmt.Sprintf("%d-*-*%s", folder, globEscape(name))
	seen := map[uint64]bool{}
	var waits []Version
	err = v.scanAll(ctx, match, func(es []Entry) error {
		es = slices.DeleteFunc(es, func(e Entry) bool {
			return e.Folder != folder || e.Kind != KindFile || e.Cut || e.Name != name && e.Name != "._"+name || seen[e.Ino]
		})
		es, err := v.fillAll(ctx, es)
		for i := range es {
			e := &es[i]
			seen[e.Ino] = true
			switch {
			case e.Nlink > 1:
			case e.Name != name:
				sides = append(sides, sidecar{ino: e.Ino, written: e.mtime, until: e.Deleted})
			default:
				waits = append(waits, Version{ID: VersionID{Folder: folder, Name: []byte(name), Leaf: []byte(e.ID.Leaf), Hour: e.ID.Hour},
					Ino: e.Ino, Size: e.Size, Saved: e.mtime, Replaced: e.Deleted})
			}
		}
		return err
	})
	if err != nil {
		return nil, nil, err
	}
	at, ok, err := v.find(ctx, historypath.Dir+"/"+strconv.FormatUint(folder, 10)+"/"+name)
	if err != nil {
		return nil, nil, err
	}
	if ok {
		var more []sidecar
		if vs, more, err = v.kept(ctx, folder, name, at); err != nil {
			return nil, nil, err
		}
		sides = append(sides, more...)
	}
	for _, w := range waits {
		if !slices.ContainsFunc(vs, func(x Version) bool { return x.Ino == w.Ino }) {
			vs = append(vs, w)
		}
	}
	sortVersions(vs)
	// The "._" file that is there now can be older than a version.
	if _, ino, ok, err := v.look(ctx, folder, "._"+name); err != nil {
		return nil, nil, err
	} else if ok {
		as, err := v.attrs(ctx, []uint64{ino})
		if err != nil {
			return nil, nil, err
		}
		if as[0] != nil {
			sides = append(sides, sidecar{ino: ino, written: time.Unix(as[0].Mtime, int64(as[0].Mtimensec))})
		}
	}
	return vs, sides, nil
}
