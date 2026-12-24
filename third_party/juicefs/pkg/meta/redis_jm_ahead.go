//go:build !noredis

package meta

// JuiceMount-owned (patch 0046). A rename on a distant link.
//
// One rename through the FUSE mount cost up to 16 metadata round trips, each
// waiting for the one before: the kernel asks for the attributes of every
// folder on the path (GETATTR), for the old name and the new name (LOOKUP),
// and then the rename's transaction reads what it needs in two steps before it
// writes. On a 200 ms link that is 3 s for a change that Redis does in one
// step. Two things here bring it to 3 round trips.
//
// 1. ASK AHEAD (JMAskAhead). The app knows which questions the kernel is about
// to ask: it has the path and, from its own list of the volume, the number of
// every folder and file on it. It sends them, JuiceFS asks Redis for all of
// them in ONE round trip, and gives the answers to the kernel's questions that
// follow.
//
// The rules that keep this from being a cache of old answers:
//
//   - An answer is kept only when Redis said what the app expected: the name
//     has that inode (or does not exist), and the inode has attributes. Else
//     the kernel's question goes to Redis as before.
//   - It lives jmAheadLife (2 s) and is given out at most jmAheadUses times.
//   - A write of this client drops the answers that it makes old, before it
//     is sent (jmDropsOf, writing): the name that it sets or deletes in a
//     folder, and everything about an inode whose attributes it writes. A
//     question that was on its way during the write stores nothing that the
//     write made old (ask). So none outlives a change that this client makes
//     itself. JuiceFS changes an inode or a folder's entries only inside a
//     transaction, and every command of a transaction passes the hook. An
//     upload that runs beside the rename, also in the same folder, leaves the
//     other answers alone; without that a rename during an upload lost them
//     and took 7 s again.
//   - Attributes are given out for folders only, and only to GETATTR. The
//     attributes of a file leave only as the answer to a LOOKUP of exactly the
//     asked name. So no read or open of a file ever sees an attribute from here.
//   - The rename itself does not trust them: its transaction reads every key
//     again, after a WATCH (below).
//
// The kernel keeps an answer for 10 s (attributes), 60 s (names) and 5 s
// (missing names) anyway. An answer from here can add its own 2 s to that.
//
// The engine helper without a mount (jm-engine --jm-direct) does not take the
// message: there no kernel is in between, and every answer goes to the app.
//
// 2. THE RENAME'S READS IN ONE ROUND TRIP (jmRenamePrefetch). doRename read
// the source entry first, because the keys of the next reads depend on its
// inode, then the destination entry, and then the destination's attribute.
// With a guess of both inodes it sends every WATCH and every read together.
// The guess comes from the caller (JMRenameGuess), or from what Redis said
// about the two names in JMAskAhead: also where that was not what the app
// expected, and however many of the kernel's questions the answer has served.
// What Redis answered decides, exactly as before: where the answer is not the
// guessed inode, doRename goes on with its own sequence, in the same
// transaction. A guess can only cost round trips, never change the outcome.
// Each key is still WATCHed before it is read: Redis runs a pipeline in order.
// The commands between MULTI and EXEC are untouched.

import (
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/juicedata/juicefs/pkg/replaceguard"
	"github.com/redis/go-redis/v9"
)

const (
	jmAheadLife     = 2 * time.Second
	jmAheadUses     = 8
	jmAheadMaxLinks = 64
	// jmGuessLife bounds a guess that no rename came for.
	jmGuessLife = 5 * time.Second
)

// JMAheadLink is one name that the caller is about to use: Expect is the inode
// that it has for the name, and 0 when it has none.
type JMAheadLink struct {
	Parent Ino
	Name   string
	Expect Ino
}

type jmAheadName struct {
	parent Ino
	name   string
}

type jmAheadEntry struct {
	ino  Ino // 0: Redis has no such name
	typ  uint8
	attr []byte
	// uses counts the answers given. An entry that has given jmAheadUses
	// answers, or that Redis did not answer as the caller expected, answers no
	// LOOKUP. It still says which file the rename that follows will find.
	uses int
}

type jmAheadAttr struct {
	attr []byte
	uses int
}

type jmRenameKey struct {
	parentSrc, parentDst Ino
	nameSrc, nameDst     string
}

// jmRenameGuess is which files a rename expects at its two names.
type jmRenameGuess struct {
	src, dst Ino // dst 0: no file at the new name
	dstDir   bool
	until    time.Time
}

type jmAhead struct {
	n       atomic.Int32 // answers and guesses held; 0: nothing to look at
	mu      sync.Mutex
	until   time.Time
	names   map[jmAheadName]*jmAheadEntry
	folders map[Ino]*jmAheadAttr
	guesses map[jmRenameKey]jmRenameGuess

	// A question that is on its way to Redis while this client writes can
	// come back with the state before the write. So the writes that are on
	// their way are known (open), and those that ended while a question was
	// out are kept (missed). JMAskAhead takes both out of what it stores.
	asking int
	seq    uint64
	open   map[uint64][]jmAheadDrop
	missed []jmAheadDrop
	flood  bool // too many writes during one question: it stores nothing
}

// jmAheadDrop is what one write of this client makes old.
type jmAheadDrop struct {
	what byte
	ino  Ino
	name string
}

const (
	jmDropInode  = 'i' // the attributes of ino, and every name that leads to it
	jmDropFolder = 'd' // every name in folder ino
	jmDropName   = 'n' // one name in folder ino
	jmDropAll    = '*'

	jmAheadMaxMissed = 4096
)

var jmNothing = func() {}

// jmAheadNow is the clock of the answers. Tests set it.
var jmAheadNow = time.Now

// jmRenamePrefetched runs after a rename read everything in one round trip
// and before it writes. Tests set it.
var jmRenamePrefetched func()

func (a *jmAhead) countLocked() {
	a.n.Store(int32(len(a.names) + len(a.folders) + len(a.guesses)))
}

// jmDropsOf says what the commands in cmds make old. A command on the entries
// of a folder (d<inode>) takes the names that it sets or deletes, and every
// name in the folder when it is another command. A command on an inode
// (i<inode>) takes the folder's attributes and every name that leads to that
// inode, because the answer to a LOOKUP carries the attributes. Other keys
// concern no answer, and neither does a command that only reads.
//
// It was the keys of the WATCHes first. An upload that renames its file into a
// folder watches that folder, and so every upload beside a rename in the same
// folder took the rename's answers away: the rename asked the server again,
// one question at a time, and passed the 2 s that the app allows.
func jmDropsOf(prefix string, cmds []redis.Cmder) (drops []jmAheadDrop) {
	key := func(arg interface{}) (kind byte, ino Ino, ok bool) {
		k, isString := arg.(string)
		k = strings.TrimPrefix(k, prefix)
		if !isString || len(k) < 2 || (k[0] != 'i' && k[0] != 'd') {
			return 0, 0, false
		}
		n, err := strconv.ParseUint(k[1:], 10, 64)
		return k[0], Ino(n), err == nil
	}
	whole := func(kind byte, ino Ino) {
		if kind == 'i' {
			drops = append(drops, jmAheadDrop{what: jmDropInode, ino: ino})
		} else {
			drops = append(drops, jmAheadDrop{what: jmDropFolder, ino: ino})
		}
	}
	name := func(ino Ino, field interface{}) {
		switch f := field.(type) {
		case string:
			drops = append(drops, jmAheadDrop{what: jmDropName, ino: ino, name: f})
		case []byte:
			drops = append(drops, jmAheadDrop{what: jmDropName, ino: ino, name: string(f)})
		default:
			whole('d', ino)
		}
	}
	for _, cmd := range cmds {
		args := cmd.Args()
		if len(args) < 2 || readOnly(cmd) {
			continue
		}
		switch cmd.Name() {
		case "multi", "exec", "discard", "watch", "unwatch":
			continue
		case "del", "unlink":
			for _, arg := range args[1:] {
				if kind, ino, ok := key(arg); ok {
					whole(kind, ino)
				}
			}
			continue
		}
		kind, ino, ok := key(args[1])
		switch {
		case !ok:
		case kind == 'i':
			whole(kind, ino)
		case cmd.Name() == "hdel":
			for _, f := range args[2:] {
				name(ino, f)
			}
		case (cmd.Name() == "hset" || cmd.Name() == "hsetnx") && len(args)%2 == 0:
			for i := 2; i < len(args); i += 2 {
				name(ino, args[i])
			}
		default:
			whole(kind, ino)
		}
	}
	return drops
}

// jmApplyDrops takes what drops make old out of names and folders.
func jmApplyDrops(names map[jmAheadName]*jmAheadEntry, folders map[Ino]*jmAheadAttr, drops []jmAheadDrop) (map[jmAheadName]*jmAheadEntry, map[Ino]*jmAheadAttr) {
	for _, d := range drops {
		switch d.what {
		case jmDropAll:
			return nil, nil
		case jmDropName:
			delete(names, jmAheadName{d.ino, d.name})
		case jmDropFolder:
			for k := range names {
				if k.parent == d.ino {
					delete(names, k)
				}
			}
		case jmDropInode:
			delete(folders, d.ino)
			for k, e := range names {
				if e.ino == d.ino {
					delete(names, k)
				}
			}
		}
	}
	return names, folders
}

// writing forgets the answers that a write of this client makes old, before
// the write is sent. The caller runs the returned function when the reply is
// in, or the send failed. Guesses stay; they are not answers.
func (a *jmAhead) writing(drops []jmAheadDrop) (done func()) {
	if len(drops) == 0 {
		return jmNothing
	}
	a.mu.Lock()
	a.names, a.folders = jmApplyDrops(a.names, a.folders, drops)
	a.countLocked()
	a.seq++
	id := a.seq
	if a.open == nil {
		a.open = make(map[uint64][]jmAheadDrop)
	}
	a.open[id] = drops
	a.mu.Unlock()
	return func() {
		a.mu.Lock()
		delete(a.open, id)
		switch {
		case a.asking == 0:
		case len(a.missed)+len(drops) > jmAheadMaxMissed:
			a.flood = true
		default:
			a.missed = append(a.missed, drops...)
		}
		a.mu.Unlock()
	}
}

// jmForgetAhead forgets the answers about ino: another client changed it. The
// caller runs the returned function when it has the new attributes. Until then
// a question that is on its way stores nothing about ino either.
func (m *redisMeta) jmForgetAhead(ino Ino) (done func()) {
	return m.jmAhead.writing([]jmAheadDrop{{what: jmDropInode, ino: ino}})
}

// ask notes that a question leaves for Redis. The caller gives what the
// question brought to the returned function, which stores it without what a
// write of this client made old in the meantime; nil, nil stores nothing.
func (a *jmAhead) ask() (store func(names map[jmAheadName]*jmAheadEntry, folders map[Ino]*jmAheadAttr)) {
	a.mu.Lock()
	a.asking++
	from := len(a.missed)
	a.mu.Unlock()
	return func(names map[jmAheadName]*jmAheadEntry, folders map[Ino]*jmAheadAttr) {
		a.mu.Lock()
		defer a.mu.Unlock()
		if a.flood {
			names, folders = nil, nil
		}
		if names != nil || folders != nil {
			names, folders = jmApplyDrops(names, folders, a.missed[from:])
			for _, drops := range a.open {
				names, folders = jmApplyDrops(names, folders, drops)
			}
			a.names, a.folders, a.until = names, folders, jmAheadNow().Add(jmAheadLife)
			a.countLocked()
		}
		if a.asking--; a.asking == 0 {
			a.missed, a.flood = nil, false
		}
	}
}

// JMAskAhead asks Redis for the names in links and for the attributes of
// their folders, in one round trip, and keeps the answers that are what the
// caller expected. It returns how many it kept. It replaces what an earlier
// call kept.
func (m *redisMeta) JMAskAhead(ctx Context, links []JMAheadLink) (int, syscall.Errno) {
	if len(links) == 0 || len(links) > jmAheadMaxLinks || m.conf.CaseInsensi {
		return 0, syscall.EINVAL
	}
	store := m.jmAhead.ask()
	stored := false
	defer func() {
		if !stored {
			store(nil, nil)
		}
	}()
	var inodes []Ino
	seen := map[Ino]int{}
	want := func(ino Ino) {
		if _, ok := seen[ino]; !ok && ino != 0 {
			seen[ino] = len(inodes)
			inodes = append(inodes, ino)
		}
	}
	for i := range links {
		links[i].Parent = m.checkRoot(links[i].Parent)
		want(links[i].Parent)
		want(links[i].Expect)
	}
	keys := make([]string, len(inodes))
	for i, ino := range inodes {
		keys[i] = m.inodeKey(ino)
	}
	entries := make([]*redis.StringCmd, len(links))
	var attrs *redis.SliceCmd
	if _, err := m.rdb.Pipelined(ctx, func(p redis.Pipeliner) error {
		for i, l := range links {
			entries[i] = p.HGet(ctx, m.entryKey(l.Parent), l.Name)
		}
		attrs = p.MGet(ctx, keys...)
		return nil
	}); err != nil && !isReplyError(err) {
		return 0, errno(err)
	}
	raw, err := attrs.Result()
	if err != nil {
		return 0, errno(err)
	}
	attrOf := func(ino Ino) []byte {
		if i, ok := seen[ino]; ok && i < len(raw) {
			if s, ok := raw[i].(string); ok && len(s) > 0 {
				return []byte(s)
			}
		}
		return nil
	}
	names := make(map[jmAheadName]*jmAheadEntry, len(links))
	folders := make(map[Ino]*jmAheadAttr)
	kept := 0 // names that answer a LOOKUP
	folder := func(ino Ino) {
		if b := attrOf(ino); b != nil && folders[ino] == nil {
			var a Attr
			m.parseAttr(b, &a)
			if a.Typ == TypeDirectory {
				folders[ino] = &jmAheadAttr{attr: b}
			}
		}
	}
	for i, l := range links {
		folder(l.Parent)
		key := jmAheadName{l.Parent, l.Name}
		buf, err := entries[i].Bytes()
		switch {
		case err == redis.Nil:
			names[key] = &jmAheadEntry{}
			if l.Expect == 0 {
				kept++
			} else {
				names[key].uses = jmAheadUses // not as expected: for the rename only
			}
		case err != nil || len(buf) != 9:
		default:
			typ, ino := m.parseEntry(buf)
			if b := attrOf(ino); ino == l.Expect && b != nil {
				names[key] = &jmAheadEntry{ino: ino, typ: typ, attr: b}
				folder(ino)
				kept++
			} else {
				names[key] = &jmAheadEntry{ino: ino, typ: typ, uses: jmAheadUses}
			}
		}
	}
	answers := kept + len(folders)
	stored = true
	store(names, folders)
	return answers, 0
}

// expireLocked forgets everything once the answers are too old.
func (a *jmAhead) expireLocked() bool {
	if jmAheadNow().Before(a.until) {
		return false
	}
	if a.names != nil || a.folders != nil {
		a.names, a.folders = nil, nil
		a.countLocked()
	}
	return true
}

// jmAheadAttr answers a GETATTR of a folder from an answer asked ahead.
func (m *redisMeta) jmAheadAttr(inode Ino, attr *Attr) bool {
	a := &m.jmAhead
	if a.n.Load() == 0 {
		return false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.expireLocked() {
		return false
	}
	f := a.folders[inode]
	if f == nil || f.uses >= jmAheadUses {
		return false
	}
	f.uses++
	m.parseAttr(f.attr, attr)
	return true
}

// jmAheadLookup answers a LOOKUP from an answer asked ahead.
func (m *redisMeta) jmAheadLookup(parent Ino, name string, inode *Ino, attr *Attr) (syscall.Errno, bool) {
	a := &m.jmAhead
	if a.n.Load() == 0 {
		return 0, false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.expireLocked() {
		return 0, false
	}
	e := a.names[jmAheadName{parent, name}]
	if e == nil || e.uses >= jmAheadUses {
		return 0, false
	}
	e.uses++
	if e.ino == 0 {
		return syscall.ENOENT, true
	}
	m.parseAttr(e.attr, attr)
	*inode = e.ino
	return 0, true
}

// JMRenameGuess tells the next rename of exactly these two names which files
// the caller expects there: src at the old name, dst at the new one (0: none).
func (m *redisMeta) JMRenameGuess(parentSrc Ino, nameSrc string, src Ino, parentDst Ino, nameDst string, dst Ino, dstDir bool) {
	if src == 0 {
		return
	}
	a := &m.jmAhead
	now := jmAheadNow()
	a.mu.Lock()
	defer a.mu.Unlock()
	for k, g := range a.guesses {
		if !now.Before(g.until) {
			delete(a.guesses, k)
		}
	}
	if a.guesses == nil {
		a.guesses = make(map[jmRenameKey]jmRenameGuess)
	}
	a.guesses[jmRenameKey{m.checkRoot(parentSrc), m.checkRoot(parentDst), nameSrc, nameDst}] = jmRenameGuess{src: src, dst: dst, dstDir: dstDir, until: now.Add(jmGuessLife)}
	a.countLocked()
}

// jmTakeRenameGuess returns the guess for a rename: the caller's, or what the
// answers asked ahead say about both names.
func (m *redisMeta) jmTakeRenameGuess(parentSrc Ino, nameSrc string, parentDst Ino, nameDst string) (jmRenameGuess, bool) {
	a := &m.jmAhead
	if a.n.Load() == 0 || m.conf.CaseInsensi {
		return jmRenameGuess{}, false
	}
	now := jmAheadNow()
	a.mu.Lock()
	defer a.mu.Unlock()
	key := jmRenameKey{parentSrc, parentDst, nameSrc, nameDst}
	if g, ok := a.guesses[key]; ok {
		delete(a.guesses, key)
		a.countLocked()
		if now.Before(g.until) {
			return g, true
		}
	}
	if a.expireLocked() {
		return jmRenameGuess{}, false
	}
	// What Redis said about the two names, whether it was what the caller of
	// JMAskAhead expected or not, and however often the kernel asked.
	src, dst := a.names[jmAheadName{parentSrc, nameSrc}], a.names[jmAheadName{parentDst, nameDst}]
	if src == nil || dst == nil || src.ino == 0 {
		return jmRenameGuess{}, false
	}
	return jmRenameGuess{src: src.ino, dst: dst.ino, dstDir: dst.typ == TypeDirectory}, true
}

// jmRenamePre is what one round trip read for a rename with a guess.
type jmRenamePre struct {
	g     jmRenameGuess
	src   *redis.StringCmd // the source entry
	guard *redis.StringCmd // nil without a guard key
	dst   *redis.StringCmd // the destination entry
	attrs *redis.SliceCmd  // both folders, g.src and, with g.dst, that one
	dlen  *redis.IntCmd    // entries of the folder g.dst; nil without g.dstDir
}

// jmRenamePrefetch WATCHes every key that doRename reads for the guessed
// inodes and reads them, in one round trip with the WATCH of the transaction's
// own keys (both folders and their entries). guardKey is "" without one.
func (m *redisMeta) jmRenamePrefetch(ctx Context, tx *redis.Tx, g jmRenameGuess, parentSrc Ino, nameSrc string, parentDst Ino, nameDst string) (*jmRenamePre, error) {
	guardKey := ""
	watch := []string{m.inodeKey(g.src)}
	if m.prefix == "" {
		guardKey = replaceguard.Key(uint64(g.src))
		watch = append(watch, guardKey)
	}
	if g.dst != 0 {
		watch = append(watch, m.inodeKey(g.dst))
		if g.dstDir {
			watch = append(watch, m.entryKey(g.dst))
		}
	}
	if err := tx.Watch(ctx, watch...).Err(); err != nil {
		return nil, err
	}
	pre := &jmRenamePre{g: g}
	if _, err := tx.Pipelined(ctx, func(p redis.Pipeliner) error {
		pre.src = p.HGet(ctx, m.entryKey(parentSrc), nameSrc)
		if guardKey != "" {
			pre.guard = p.Get(ctx, guardKey)
		}
		pre.dst = p.HGet(ctx, m.entryKey(parentDst), nameDst)
		keys := []string{m.inodeKey(parentSrc), m.inodeKey(parentDst), m.inodeKey(g.src)}
		if g.dst != 0 {
			keys = append(keys, m.inodeKey(g.dst))
		}
		pre.attrs = p.MGet(ctx, keys...)
		if g.dst != 0 && g.dstDir {
			pre.dlen = p.HLen(ctx, m.entryKey(g.dst))
		}
		return nil
	}); err != nil && !isReplyError(err) {
		return nil, err
	}
	if jmRenamePrefetched != nil {
		jmRenamePrefetched()
	}
	return pre, nil
}
