//go:build linux || darwin || windows

package voltrash

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/lelanddutcher/juicemount/internal/historypath"
	"github.com/lelanddutcher/juicemount/internal/redisurl"
	"github.com/redis/go-redis/v9"
)

const (
	rootIno  = uint64(meta.RootInode)
	trashIno = uint64(meta.TrashInode)
	// scanStep is how many entries one HSCAN or MGET asks for: a fraction of
	// a millisecond of Redis time.
	scanStep = 1000
	// maxDepth bounds a climb to the top of the volume (a damaged parent
	// chain could loop).
	maxDepth = 256
)

// View reads the trash. It never writes.
type View struct{ rdb *redis.Client }

// OpenView connects to the volume's metadata with a read-only use of metaURL.
func OpenView(metaURL string) (*View, error) {
	opts, err := redisurl.Parse(metaURL)
	if err != nil {
		return nil, errors.New("the metadata address is not a valid Redis URL")
	}
	opts.PoolSize = 4
	opts.DialTimeout, opts.ReadTimeout = 5*time.Second, 15*time.Second
	return &View{rdb: redis.NewClient(opts)}, nil
}

// Close disconnects.
func (v *View) Close() error { return v.rdb.Close() }

type hourDir struct {
	name string
	ino  uint64
}

func dirKey(ino uint64) string  { return "d" + strconv.FormatUint(ino, 10) }
func attrKey(ino uint64) string { return "i" + strconv.FormatUint(ino, 10) }

// parseDirent decodes a JuiceFS folder entry: one byte type, eight bytes inode.
func parseDirent(val string) (typ uint8, ino uint64, ok bool) {
	if len(val) != 9 {
		return 0, 0, false
	}
	return val[0], binary.BigEndian.Uint64([]byte(val[1:])), true
}

func kindOf(typ uint8) string {
	switch typ {
	case meta.TypeFile:
		return KindFile
	case meta.TypeDirectory:
		return KindFolder
	case meta.TypeSymlink:
		return KindLink
	}
	return KindOther
}

// hours lists the trash's hour folders, newest first.
func (v *View) hours(ctx context.Context) ([]hourDir, error) {
	all, err := v.rdb.HGetAll(ctx, dirKey(trashIno)).Result()
	if err != nil {
		return nil, err
	}
	out := make([]hourDir, 0, len(all))
	for name, val := range all {
		_, ino, ok := parseDirent(val)
		if _, perr := time.Parse(hourLayout, name); ok && perr == nil {
			out = append(out, hourDir{name, ino})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].name > out[j].name })
	return out, nil
}

// newEntry reads what the entry's name and type say; fill adds the rest.
func newEntry(h hourDir, leaf, val string) (Entry, bool) {
	typ, ino, ok := parseDirent(val)
	if !ok {
		return Entry{}, false
	}
	e := Entry{ID: ID{h.name, leaf}, Ino: ino, Name: leaf, Kind: kindOf(typ), hourIno: h.ino}
	if p := strings.SplitN(leaf, "-", 3); len(p) == 3 && p[2] != "" {
		folder, err1 := strconv.ParseUint(p[0], 10, 64)
		self, err2 := strconv.ParseUint(p[1], 10, 64)
		if err1 == nil && err2 == nil && self == ino {
			e.Folder, e.Name = folder, p[2]
		}
	}
	if len(leaf) >= meta.MaxName {
		e.Cut = true
		// The cut can fall inside a character.
		for i := 0; i < utf8.UTFMax && len(e.Name) > 1; i++ {
			if r, n := utf8.DecodeLastRuneInString(e.Name); r != utf8.RuneError || n != 1 {
				break
			}
			e.Name = e.Name[:len(e.Name)-1]
		}
	}
	return e, true
}

func (e *Entry) fill(a *meta.Attr) {
	e.Nlink = a.Nlink
	e.linked = a.Parent == 0 // JuiceFS keeps the parents of such a file elsewhere
	e.Deleted = time.Unix(a.Ctime, int64(a.Ctimensec))
	e.mtime = time.Unix(a.Mtime, int64(a.Mtimensec))
	e.atime = time.Unix(a.Atime, int64(a.Atimensec))
	if a.Typ == meta.TypeFile {
		e.Size = int64(a.Length)
	}
}

// mark is the fingerprint of an entry as it was seen. For something inside a
// trashed folder, hourIno is that folder.
func (e *Entry) mark() uint64 {
	h := fnv.New64a()
	var b [24]byte
	binary.BigEndian.PutUint64(b[:], e.hourIno)
	binary.BigEndian.PutUint64(b[8:], e.Ino)
	binary.BigEndian.PutUint64(b[16:], uint64(e.Deleted.UnixNano()))
	_, _ = h.Write(b[:])
	_, _ = h.Write([]byte(e.ID.Leaf))
	return h.Sum64()
}

// scanHour calls fn with the entries of one hour, in steps and in no order.
// An entry that is there for the whole scan is seen at least once.
func (v *View) scanHour(ctx context.Context, h hourDir, match string, fn func([]Entry) error) error {
	var cursor uint64
	for {
		kv, next, err := v.rdb.HScan(ctx, dirKey(h.ino), cursor, match, scanStep).Result()
		if err != nil {
			return err
		}
		batch := make([]Entry, 0, len(kv)/2)
		for i := 0; i+1 < len(kv); i += 2 {
			if e, ok := newEntry(h, kv[i], kv[i+1]); ok {
				batch = append(batch, e)
			}
		}
		if len(batch) > 0 {
			if err := fn(batch); err != nil {
				return err
			}
		}
		if next == 0 {
			return nil
		}
		cursor = next
	}
}

// sizes returns how many names each folder has in it.
func (v *View) sizes(ctx context.Context, dirs []uint64) ([]int64, error) {
	out := make([]int64, 0, len(dirs))
	for part := range slices.Chunk(dirs, scanStep) {
		cmds, err := v.rdb.Pipelined(ctx, func(p redis.Pipeliner) error {
			for _, ino := range part {
				p.HLen(ctx, dirKey(ino))
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
		for _, c := range cmds {
			out = append(out, c.(*redis.IntCmd).Val())
		}
	}
	return out, nil
}

// walk calls fn with everything inside the folder ino, a folder after its own
// contents. A trashed folder has contents only when a restore of it stopped
// before the end: these are no entries of the trash any more.
func (v *View) walk(ctx context.Context, ino uint64, fn func(*Entry) error) error {
	return v.walkDeep(ctx, ino, 0, fn)
}

func (v *View) walkDeep(ctx context.Context, ino uint64, depth int, fn func(*Entry) error) error {
	if depth == maxDepth {
		return errors.New("folders are nested too deep")
	}
	var cur uint64
	for {
		kv, next, err := v.rdb.HScan(ctx, dirKey(ino), cur, "*", scanStep).Result()
		if err != nil {
			return err
		}
		batch := make([]Entry, 0, len(kv)/2)
		for i := 0; i+1 < len(kv); i += 2 {
			if typ, child, ok := parseDirent(kv[i+1]); ok {
				batch = append(batch, Entry{ID: ID{Leaf: kv[i]}, Ino: child, Folder: ino, Name: kv[i], Kind: kindOf(typ), hourIno: ino})
			}
		}
		if batch, err = v.fillAll(ctx, batch); err != nil {
			return err
		}
		for i := range batch {
			if batch[i].Kind == KindFolder {
				if err := v.walkDeep(ctx, batch[i].Ino, depth+1, fn); err != nil {
					return err
				}
			}
			if err := fn(&batch[i]); err != nil {
				return err
			}
		}
		if next == 0 {
			return nil
		}
		cur = next
	}
}

func (v *View) scanAll(ctx context.Context, match string, fn func([]Entry) error) error {
	hs, err := v.hours(ctx)
	if err != nil {
		return err
	}
	for _, h := range hs {
		if err := v.scanHour(ctx, h, match, fn); err != nil {
			return err
		}
	}
	return nil
}

// attrs reads inode attributes; a missing inode is nil.
func (v *View) attrs(ctx context.Context, inos []uint64) ([]*meta.Attr, error) {
	out := make([]*meta.Attr, 0, len(inos))
	for part := range slices.Chunk(inos, scanStep) {
		keys := make([]string, len(part))
		for i, n := range part {
			keys[i] = attrKey(n)
		}
		vals, err := v.rdb.MGet(ctx, keys...).Result()
		if err != nil {
			return nil, err
		}
		for _, val := range vals {
			var a *meta.Attr
			if s, ok := val.(string); ok && len(s) >= 72 {
				a = new(meta.Attr)
				a.Unmarshal([]byte(s))
			}
			out = append(out, a)
		}
	}
	return out, nil
}

// fillAll adds the attributes and drops entries whose inode is gone.
func (v *View) fillAll(ctx context.Context, es []Entry) ([]Entry, error) {
	if len(es) == 0 {
		return es, nil
	}
	inos := make([]uint64, len(es))
	for i := range es {
		inos[i] = es[i].Ino
	}
	as, err := v.attrs(ctx, inos)
	if err != nil {
		return nil, err
	}
	kept := es[:0]
	for i, a := range as {
		if a != nil {
			es[i].fill(a)
			kept = append(kept, es[i])
		}
	}
	return kept, nil
}

// Get reads one entry. A missing one is an *Error with CodeGone that says
// where the file is now, if it is back in the volume.
func (v *View) Get(ctx context.Context, id ID) (Entry, error) {
	val, err := v.rdb.HGet(ctx, dirKey(trashIno), id.Hour).Result()
	if err != nil && err != redis.Nil {
		return Entry{}, err
	}
	if _, hour, ok := parseDirent(val); ok {
		h := hourDir{id.Hour, hour}
		val, err = v.rdb.HGet(ctx, dirKey(hour), id.Leaf).Result()
		if err != nil && err != redis.Nil {
			return Entry{}, err
		}
		if e, ok := newEntry(h, id.Leaf, val); ok {
			es, err := v.fillAll(ctx, []Entry{e})
			if err != nil {
				return Entry{}, err
			}
			if len(es) == 1 {
				// Its time was read after its name. If a restore moved it in
				// between, the time is that of the file in the volume.
				still, err := v.rdb.HGet(ctx, dirKey(hour), id.Leaf).Result()
				if err != nil && err != redis.Nil {
					return Entry{}, err
				}
				if still == val {
					return es[0], nil
				}
			}
		}
	}
	return Entry{}, v.gone(ctx, id)
}

func (v *View) gone(ctx context.Context, id ID) error {
	e := &Error{Code: CodeGone, Msg: "This item is no longer in the trash: it was restored or removed in the meantime."}
	if p := strings.SplitN(id.Leaf, "-", 3); len(p) == 3 {
		if ino, err := strconv.ParseUint(p[1], 10, 64); err == nil {
			if where, state, err := v.newResolver().path(ctx, ino); err == nil && state == FolderLive {
				e.Where = where
				e.Msg = "This item is already back in the volume, at " + where + "."
				if rest, ok := strings.CutPrefix(where, historypath.Dir+"/"); ok {
					e.Msg = "This item is a version in the version history now. Open Version history to restore a copy of it."
					if p := strings.Split(rest, "/"); len(p) == 3 {
						num, _ := strconv.ParseUint(p[0], 10, 64)
						if dir, _, err := v.Where(ctx, num); err == nil && dir != "" {
							e.Msg = "This item is a version of " + join(dir, p[1]) + " in the version history now. Open Version history to restore a copy of it."
						}
					}
				}
			}
		}
	}
	return e
}

type cursor struct {
	Hour string `json:"h"`
	Time int64  `json:"t"`
	Leaf []byte `json:"n"`
}

func (c cursor) String() string {
	b, _ := json.Marshal(c)
	return base64.RawURLEncoding.EncodeToString(b)
}

func parseCursor(s string) (*cursor, error) {
	if s == "" {
		return nil, nil
	}
	b, err := base64.RawURLEncoding.DecodeString(s)
	c := new(cursor)
	if err == nil {
		err = json.Unmarshal(b, c)
	}
	if err != nil || c.Hour == "" {
		return nil, ErrCursor
	}
	return c, nil
}

// before: newest first, then by name, so a page boundary is exact.
func before(a, b *Entry) bool {
	if !a.Deleted.Equal(b.Deleted) {
		return a.Deleted.After(b.Deleted)
	}
	return a.ID.Leaf < b.ID.Leaf
}

// isSidecar: macOS keeps a file's Finder data in a hidden "._name" file next
// to it on a network volume. A list does not show it; it goes back together
// with its file.
func isSidecar(name string) bool { return strings.HasPrefix(name, "._") && len(name) > 2 }

// List returns one page. It keeps no more than a page of entries (plus one
// flag for each folder it meets), whatever the size of the trash.
func (v *View) List(ctx context.Context, q Query) (*Page, error) {
	if q.Limit <= 0 {
		q.Limit = 100
	}
	from, err := parseCursor(q.Cursor)
	if err != nil {
		return nil, err
	}
	hs, err := v.hours(ctx)
	if err != nil {
		return nil, err
	}
	page := &Page{Rows: []Row{}}
	if page.Total, err = v.count(ctx, hs); err != nil {
		return nil, err
	}
	match := "*"
	if q.Folder != 0 {
		match = strconv.FormatUint(q.Folder, 10) + "-*"
	}
	want := strings.ToLower(q.Match)
	res := v.newResolver()
	trashed := map[uint64]bool{} // folder inode -> the folder is in the trash
	var got []Entry
	for _, h := range hs {
		if from != nil && h.name > from.Hour {
			continue
		}
		top := make([]Entry, 0, 2*q.Limit+1)
		err := v.scanHour(ctx, h, match, func(batch []Entry) error {
			keep := batch[:0]
			for _, e := range batch {
				if e.Kind == KindFolder {
					res.seen(&e)
				}
				switch {
				case q.Folder != 0 && e.Folder != q.Folder,
					want != "" && !strings.Contains(strings.ToLower(e.Name), want),
					isSidecar(e.Name) && !strings.HasPrefix(want, "._"):
				default:
					keep = append(keep, e)
				}
			}
			if q.Folder == 0 && want == "" {
				if keep, err = v.dropInside(ctx, keep, trashed); err != nil {
					return err
				}
			}
			if keep, err = v.fillAll(ctx, keep); err != nil {
				return err
			}
			for i := range keep {
				if from != nil && h.name == from.Hour {
					last := Entry{ID: ID{from.Hour, string(from.Leaf)}, Deleted: time.Unix(0, from.Time)}
					if !before(&last, &keep[i]) {
						continue
					}
				}
				top = append(top, keep[i])
			}
			if len(top) > 2*q.Limit {
				top = firstOf(top, q.Limit+1)
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
		got = append(got, firstOf(top, q.Limit+1)...)
		if len(got) > q.Limit {
			got = got[:q.Limit]
			last := got[q.Limit-1]
			page.Next = cursor{last.ID.Hour, last.Deleted.UnixNano(), []byte(last.ID.Leaf)}.String()
			break
		}
	}
	return page, v.rows(ctx, res, got, page)
}

func (v *View) count(ctx context.Context, hs []hourDir) (int64, error) {
	inos := make([]uint64, len(hs))
	for i, h := range hs {
		inos[i] = h.ino
	}
	ns, err := v.sizes(ctx, inos)
	var sum int64
	for _, n := range ns {
		sum += n
	}
	return sum, err
}

// firstOf sorts, removes what a scan returned twice, and keeps the first n.
func firstOf(es []Entry, n int) []Entry {
	sort.Slice(es, func(i, j int) bool { return before(&es[i], &es[j]) })
	es = slices.CompactFunc(es, func(a, b Entry) bool { return a.ID == b.ID })
	if len(es) > n {
		es = es[:n]
	}
	return es
}

// dropInside removes entries whose folder is in the trash too.
func (v *View) dropInside(ctx context.Context, es []Entry, trashed map[uint64]bool) ([]Entry, error) {
	var ask []uint64
	for i := range es {
		if _, ok := trashed[es[i].Folder]; !ok && es[i].Folder != 0 {
			trashed[es[i].Folder] = false
			ask = append(ask, es[i].Folder)
		}
	}
	as, err := v.attrs(ctx, ask)
	if err != nil {
		return nil, err
	}
	for i, a := range as {
		trashed[ask[i]] = a != nil && a.Parent.IsTrash()
	}
	return slices.DeleteFunc(es, func(e Entry) bool { return trashed[e.Folder] }), nil
}

const (
	// pathBudget bounds the time a page spends on finding original paths: a
	// folder name is only stored in its parent, so each one is a search.
	pathBudget = 1200 * time.Millisecond
	// insideBudget bounds the time for counting what interrupted restores
	// left inside the folders of a page.
	insideBudget = 600 * time.Millisecond
)

func (v *View) rows(ctx context.Context, res *resolver, es []Entry, page *Page) error {
	pctx, cancel := context.WithTimeout(ctx, pathBudget)
	defer cancel()
	for _, e := range es {
		row := Row{Entry: e, FolderState: FolderGone}
		if e.Folder != 0 {
			dir, state, err := res.path(pctx, e.Folder)
			row.FolderState = state
			switch {
			case err != nil && ctx.Err() != nil:
				return err
			case err != nil:
				row.FolderState = "" // not known; the row still works
			case state != FolderGone:
				row.OriginalPath = join(dir, e.Name)
			}
		}
		page.Rows = append(page.Rows, row)
	}
	ictx, stop := context.WithTimeout(ctx, insideBudget)
	defer stop()
	if err := v.countInside(ictx, res, page.Rows); err != nil && ictx.Err() == nil {
		return err
	}
	return ctx.Err()
}

// countInside fills Row.Inside. The trashed subfolders are the ones the page's
// scan met: a tree that is deleted in one go is in one hour or two.
func (v *View) countInside(ctx context.Context, res *resolver, rows []Row) error {
	kids := map[uint64][]uint64{}
	for ino, n := range res.nodes {
		if n != nil && n.trash != nil {
			kids[n.parent] = append(kids[n.parent], ino)
		}
	}
	var dirs []uint64
	var owner []int // the row of each folder
	for i := range rows {
		if rows[i].Kind == KindFolder {
			dirs, owner = append(dirs, rows[i].Ino), append(owner, i)
			for ino := range below(kids, []uint64{rows[i].Ino}) {
				dirs, owner = append(dirs, ino), append(owner, i)
			}
		}
	}
	ns, err := v.sizes(ctx, dirs)
	if err != nil {
		return err
	}
	for i, n := range ns {
		if n > 0 {
			if err := v.walk(ctx, dirs[i], func(*Entry) error { rows[owner[i]].Inside++; return nil }); err != nil {
				return err
			}
		}
	}
	return nil
}

func join(dir, name string) string {
	if dir == "/" {
		return "/" + name
	}
	return dir + "/" + name
}

// Where resolves a folder inode to its path and state.
func (v *View) Where(ctx context.Context, folder uint64) (string, string, error) {
	return v.newResolver().path(ctx, folder)
}

// resolver turns folder inodes into names. JuiceFS keeps a folder's parent
// but not its name, so a name is found by scanning the parent once.
type resolver struct {
	v     *View
	nodes map[uint64]*node
}

type node struct {
	ino, parent uint64
	name        string
	trash       *Entry // set when the folder itself is in the trash
}

func (v *View) newResolver() *resolver { return &resolver{v: v, nodes: map[uint64]*node{}} }

// seen remembers a trashed folder met during a scan, so that finding its name
// later needs no second scan. The number is bounded; a miss only costs time.
func (r *resolver) seen(e *Entry) {
	if len(r.nodes) < 50000 && e.Folder != 0 {
		c := *e
		r.nodes[e.Ino] = &node{ino: e.Ino, parent: e.Folder, name: e.Name, trash: &c}
	}
}

// get returns the folder ino, or nil when it no longer exists.
func (r *resolver) get(ctx context.Context, ino uint64) (*node, error) {
	if n, ok := r.nodes[ino]; ok {
		return n, nil
	}
	as, err := r.v.attrs(ctx, []uint64{ino})
	if err != nil {
		return nil, err
	}
	var n *node
	if a := as[0]; a != nil {
		if n, err = r.find(ctx, ino, uint64(a.Parent)); err != nil {
			return nil, err
		}
	}
	r.nodes[ino] = n
	return n, nil
}

var errFound = errors.New("found")

func (r *resolver) find(ctx context.Context, ino, parent uint64) (*node, error) {
	var n *node
	if parent >= trashIno {
		hs, err := r.v.hours(ctx)
		if err != nil {
			return nil, err
		}
		i := slices.IndexFunc(hs, func(h hourDir) bool { return h.ino == parent })
		if i < 0 {
			return nil, nil
		}
		err = r.v.scanHour(ctx, hs[i], fmt.Sprintf("*-%d-*", ino), func(es []Entry) error {
			for _, e := range es {
				if e.Ino == ino && e.Folder != 0 {
					n = &node{ino: ino, parent: e.Folder, name: e.Name, trash: &e}
					return errFound
				}
			}
			return nil
		})
		if err != nil && err != errFound {
			return nil, err
		}
		return n, nil
	}
	if parent == 0 {
		return nil, nil // a file with several names; only folders are asked for
	}
	var cur uint64
	for {
		kv, next, err := r.v.rdb.HScan(ctx, dirKey(parent), cur, "*", scanStep).Result()
		if err != nil {
			return nil, err
		}
		for i := 0; i+1 < len(kv); i += 2 {
			if _, got, ok := parseDirent(kv[i+1]); ok && got == ino {
				return &node{ino: ino, parent: parent, name: kv[i]}, nil
			}
		}
		if next == 0 {
			return nil, nil
		}
		cur = next
	}
}

// chain lists the folders from the top of the volume down to ino, without the
// top itself. ok is false when one of them no longer exists.
func (r *resolver) chain(ctx context.Context, ino uint64) (nodes []*node, ok bool, err error) {
	for ; ino != rootIno; ino = nodes[len(nodes)-1].parent {
		if len(nodes) == maxDepth || ino == 0 || ino >= trashIno {
			return nil, false, nil
		}
		n, err := r.get(ctx, ino)
		if err != nil || n == nil {
			return nil, false, err
		}
		nodes = append(nodes, n)
	}
	slices.Reverse(nodes)
	return nodes, true, nil
}

func (r *resolver) path(ctx context.Context, ino uint64) (string, string, error) {
	nodes, ok, err := r.chain(ctx, ino)
	if err != nil || !ok {
		return "", FolderGone, err
	}
	p, state := "/", FolderLive
	for _, n := range nodes {
		p = join(p, n.name)
		if n.trash != nil {
			state = FolderTrashed
		}
	}
	return p, state, nil
}

// FilesOf names the files that use any of the given slices (a slice is what one
// upload wrote; its number is the first part of a block's name). It returns at
// most limit names, and how many files there are. JuiceFS keeps no way from a
// slice to its file, so this reads the slice list of every file once, and
// leaves the metadata server at least half of the time for others.
func (v *View) FilesOf(ctx context.Context, ids map[uint64]bool, limit int) (names []string, total int, err error) {
	const record = 24 // position 4, slice 8, size 4, offset 4, length 4
	inos := map[uint64]bool{}
	for cur := uint64(0); ; {
		start := time.Now()
		keys, next, err := v.rdb.Scan(ctx, cur, "c[0-9]*_*", scanStep).Result()
		if err != nil {
			return nil, 0, err
		}
		lists := make([]*redis.StringSliceCmd, len(keys))
		if len(keys) > 0 {
			// A file can be deleted meanwhile; its list is then empty.
			if _, err := v.rdb.Pipelined(ctx, func(p redis.Pipeliner) error {
				for i, k := range keys {
					lists[i] = p.LRange(ctx, k, 0, -1)
				}
				return nil
			}); err != nil {
				return nil, 0, err
			}
		}
		for i, l := range lists {
			if !slices.ContainsFunc(l.Val(), func(r string) bool {
				return len(r) == record && ids[binary.BigEndian.Uint64([]byte(r[4:12]))]
			}) {
				continue
			}
			num, _, _ := strings.Cut(keys[i][1:], "_")
			if ino, err := strconv.ParseUint(num, 10, 64); err == nil {
				inos[ino] = true
			}
		}
		if cur = next; cur == 0 {
			break
		}
		select {
		case <-time.After(time.Since(start)):
		case <-ctx.Done():
			return nil, 0, ctx.Err()
		}
	}
	sorted := make([]uint64, 0, len(inos))
	for ino := range inos {
		sorted = append(sorted, ino)
	}
	slices.Sort(sorted)
	r := v.newResolver()
	for _, ino := range sorted[:min(limit, len(sorted))] {
		name, err := r.file(ctx, ino)
		if err != nil {
			return nil, 0, err
		}
		names = append(names, name)
	}
	return names, len(inos), nil
}

// file returns one path of the file ino, for people to read.
func (r *resolver) file(ctx context.Context, ino uint64) (string, error) {
	n, err := r.get(ctx, ino)
	if err != nil {
		return "", err
	}
	if n == nil { // it has several names, or its last one was just removed
		dirs, err := r.v.rdb.HKeys(ctx, "p"+strconv.FormatUint(ino, 10)).Result()
		if err != nil {
			return "", err
		}
		slices.Sort(dirs)
		for _, d := range dirs {
			dir, _ := strconv.ParseUint(d, 10, 64)
			if n, err = r.find(ctx, ino, dir); err != nil {
				return "", err
			} else if n != nil {
				break
			}
		}
	}
	if n == nil {
		return fmt.Sprintf("a file without a name (inode %d)", ino), nil
	}
	dir, state, err := r.path(ctx, n.parent)
	switch {
	case err != nil:
		return "", err
	case state == FolderGone:
		return n.name + " (its folder is gone)", nil
	case n.trash != nil || state == FolderTrashed:
		return join(dir, n.name) + " (in the trash)", nil
	}
	return join(dir, n.name), nil
}

// Home finds where something deleted from folder goes back to. A folder that
// is in the trash is put back too, unless a folder with its path exists again:
// then that one is used.
func (v *View) Home(ctx context.Context, folder uint64) (Home, error) {
	lost := Home{Dir: "/" + RecoveredDir, State: FolderGone, ino: rootIno}
	if folder == 0 {
		return lost, nil
	}
	nodes, ok, err := v.newResolver().chain(ctx, folder)
	if err != nil || !ok {
		return lost, err
	}
	h := Home{Dir: "/", State: FolderLive, ino: rootIno}
	cur := rootIno     // the folder the next one is looked up in
	swapped := false   // cur is not the folder its children were in
	shellOpen := false // from here on nothing exists in the volume
	for _, n := range nodes {
		h.Dir = join(h.Dir, n.name)
		if n.trash == nil {
			if swapped {
				return lost, nil // it sits in a trashed folder that is not going back
			}
			cur = n.ino
			if !shellOpen {
				h.ino = cur
			}
			continue
		}
		h.State = FolderTrashed
		if !shellOpen {
			val, err := v.rdb.HGet(ctx, dirKey(cur), n.name).Result()
			if err != nil && err != redis.Nil {
				return lost, err
			}
			if typ, now, ok := parseDirent(val); ok && typ == meta.TypeDirectory {
				cur, h.ino, swapped = now, now, true
				continue
			}
		}
		e := *n.trash
		h.shells = append(h.shells, e)
		cur, shellOpen, swapped = n.ino, true, false
	}
	return h, nil
}

// Select reads what the user is about to confirm: the given entries, each
// folder with everything the trash holds from it, or the whole trash. What an
// interrupted restore left inside a folder counts too, each thing by itself.
func (v *View) Select(ctx context.Context, ids []ID) (*Selection, error) {
	s := &Selection{Marks: []uint64{}}
	want := map[ID]bool{}
	folders := map[uint64]bool{}
	for _, id := range ids {
		e, err := v.Get(ctx, id)
		if err != nil {
			return nil, err
		}
		want[id] = true
		if e.Kind == KindFolder {
			folders[e.Ino] = true
		}
	}
	if len(folders) > 0 {
		dirs, err := v.trashedDirs(ctx)
		if err != nil {
			return nil, err
		}
		var roots []uint64
		for ino := range folders {
			roots = append(roots, ino)
		}
		for ino := range below(kidsOf(dirs), roots) {
			folders[ino] = true
		}
	}
	bytes := map[uint64]int64{}
	add := func(to *[]uint64, e *Entry) {
		m := e.mark()
		*to = append(*to, m)
		if e.Nlink <= 1 && e.Size > 0 { // other names keep the bytes
			bytes[m] = e.Size
		}
	}
	var inside []uint64
	err := v.scanAll(ctx, "*", func(es []Entry) error {
		if ids != nil {
			es = slices.DeleteFunc(es, func(e Entry) bool { return !want[e.ID] && !folders[e.Folder] })
		}
		es, err := v.fillAll(ctx, es)
		if err != nil {
			return err
		}
		var dirs []uint64
		for i := range es {
			add(&s.Marks, &es[i])
			if es[i].Kind == KindFolder {
				dirs = append(dirs, es[i].Ino)
			}
		}
		ns, err := v.sizes(ctx, dirs)
		for i, n := range ns {
			if n > 0 {
				if err := v.walk(ctx, dirs[i], func(e *Entry) error { add(&inside, e); return nil }); err != nil {
					return err
				}
			}
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	// A scan may return an entry twice.
	slices.Sort(inside)
	inside = slices.Compact(inside)
	s.Inside = len(inside)
	s.Marks = append(s.Marks, inside...)
	slices.Sort(s.Marks)
	s.Marks = slices.Compact(s.Marks)
	s.Count = len(s.Marks)
	for _, n := range bytes {
		s.Bytes += n
	}
	return s, nil
}

// trashedDirs maps the inode of every folder in the trash to its entry.
func (v *View) trashedDirs(ctx context.Context) (map[uint64]Entry, error) {
	dirs := map[uint64]Entry{}
	err := v.scanAll(ctx, "*", func(es []Entry) error {
		es = slices.DeleteFunc(es, func(e Entry) bool { return e.Kind != KindFolder })
		es, err := v.fillAll(ctx, es)
		for _, e := range es {
			dirs[e.Ino] = e
		}
		return err
	})
	return dirs, err
}

// kidsOf maps a folder to the trashed folders that were in it.
func kidsOf(dirs map[uint64]Entry) map[uint64][]uint64 {
	kids := map[uint64][]uint64{}
	for ino, e := range dirs {
		kids[e.Folder] = append(kids[e.Folder], ino)
	}
	return kids
}

// below returns the trashed folders under roots, each with its depth.
func below(kids map[uint64][]uint64, roots []uint64) map[uint64]int {
	out := map[uint64]int{}
	for depth := 1; len(roots) > 0; depth++ {
		var next []uint64
		for _, r := range roots {
			for _, k := range kids[r] {
				if _, ok := out[k]; !ok {
					out[k] = depth
					next = append(next, k)
				}
			}
		}
		roots = next
	}
	return out
}
