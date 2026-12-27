package cache

import (
	"context"
	"encoding/binary"
	"errors"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// listHook answers LRANGE from lists.
type listHook struct {
	lists map[string][]string
	err   error
}

func (h *listHook) DialHook(next redis.DialHook) redis.DialHook          { return next }
func (h *listHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook { return next }
func (h *listHook) ProcessPipelineHook(redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(_ context.Context, cmds []redis.Cmder) error {
		for _, cmd := range cmds {
			cmd.(*redis.StringSliceCmd).SetVal(h.lists[cmd.Args()[1].(string)])
		}
		return h.err
	}
}

func attrChangedAt(raw string, seconds uint64) string {
	b := []byte(raw)
	binary.BigEndian.PutUint64(b[35:], seconds)
	return string(b)
}

// The version that this Mac knows is its block lists, and the change time that every
// answer of the server gave.
func TestKnownVersion(t *testing.T) {
	const inode = 77
	raw, attr := fileAttr(1700000000, 4096)
	at := func(seconds uint64) string { return attrChangedAt(raw, seconds) }
	otherRaw, other := fileAttr(1700000500, 4096)
	for name, tc := range map[string]struct {
		answers  []string // the records that came before the question
		ask      ResidentAttr
		noList   bool
		fromDisk bool
		ok       bool
		ctime    int64
	}{
		"one answer":                 {answers: []string{at(5)}, ask: attr, ok: true, ctime: 5e9},
		"the same answer twice":      {answers: []string{at(5), at(5)}, ask: attr, ok: true, ctime: 5e9},
		"it changed in between":      {answers: []string{at(5), at(6)}, ask: attr, ok: true},
		"it changed, and once more":  {answers: []string{at(5), at(6), at(6)}, ask: attr, ok: true},
		"another date, then this":    {answers: []string{attrChangedAt(otherRaw, 5), at(6)}, ask: attr, ok: true, ctime: 6e9},
		"no change time":             {answers: []string{raw}, ask: attr, ok: true},
		"the list is from the disk":  {answers: []string{at(5)}, ask: attr, fromDisk: true, ok: true},
		"no list":                    {answers: []string{at(5)}, ask: attr, noList: true},
		"the list is of another one": {answers: []string{at(5)}, ask: other},
	} {
		t.Run(name, func(t *testing.T) {
			r := boundReader(t, &answerHook{})
			for _, a := range tc.answers {
				r.noteCtime(inode, a)
			}
			r.testFetchMapping = func(string, uint64) ([]string, ResidentAttr, error) { return []string{listOf(9)}, attr, nil }
			if !tc.noList {
				if _, err := r.getSlices(t.Context(), inode, 0); err != nil {
					t.Fatal(err)
				}
			}
			if tc.fromDisk {
				delete(r.sliceFetched, "77_0")
			}
			digest, ctime, ok := r.KnownVersion(inode, tc.ask)
			if ok != tc.ok || ctime != tc.ctime {
				t.Fatalf("ctime %d, known %v; want %d, %v", ctime, ok, tc.ctime, tc.ok)
			}
			if !ok {
				return
			}
			server := func(slices ...uint64) bool {
				h := &listHook{lists: map[string][]string{}}
				for _, s := range slices {
					h.lists["c77_0"] = append(h.lists["c77_0"], listOf(s))
				}
				rdb := redis.NewClient(&redis.Options{Addr: "127.0.0.1:0"})
				defer rdb.Close()
				rdb.AddHook(h)
				now, err := VersionOnServer(t.Context(), rdb, inode, 4096)
				if err != nil {
					t.Fatal(err)
				}
				return now == digest
			}
			if !server(9) || server(10) || server(9, 10) || server() {
				t.Fatal("the server's lists were compared in another way")
			}
		})
	}
}

// Only an answer that cannot be read says "another version". No answer says nothing.
func TestVersionOnServerWithoutAnAnswer(t *testing.T) {
	rdb := redis.NewClient(&redis.Options{Addr: "127.0.0.1:0"})
	defer rdb.Close()
	h := &listHook{lists: map[string][]string{"c77_0": {"short"}}}
	rdb.AddHook(h)
	if _, err := VersionOnServer(t.Context(), rdb, 77, 4096); !errors.Is(err, ErrNoBlockList) {
		t.Fatalf("a damaged list: %v", err)
	}
	h.err = errors.New("i/o timeout")
	if _, err := VersionOnServer(t.Context(), rdb, 77, 4096); err == nil || errors.Is(err, ErrNoBlockList) {
		t.Fatalf("no answer: %v", err)
	}
	if _, err := VersionOnServer(t.Context(), nil, 77, 4096); !errors.Is(err, ErrNoBlockList) {
		t.Fatalf("no server: %v", err)
	}
}

// The change time also comes with the answer that renews a list, and goes with the list.
func TestKnownVersionAfterARenewalAndADrop(t *testing.T) {
	raw, attr := fileAttr(1700000000, 4096)
	r, _, server := dueReader(t, 1)
	server["100_0"] = attrChangedAt(raw, 5)
	if err := r.RenewMappings(100, 0, 0, time.Second); err != nil {
		t.Fatal(err)
	}
	if _, ctime, ok := r.KnownVersion(100, attr); !ok || ctime != 5e9 {
		t.Fatalf("after the renewal: %d, %v", ctime, ok)
	}
	r.InvalidateSliceCache(100) // the file changed; what comes now is one version again
	r.noteCtime(100, attrChangedAt(raw, 6))
	r.testFetchMapping = func(string, uint64) ([]string, ResidentAttr, error) { return []string{listOf(9)}, attr, nil }
	if _, err := r.getSlices(t.Context(), 100, 0); err != nil {
		t.Fatal(err)
	}
	if _, ctime, ok := r.KnownVersion(100, attr); !ok || ctime != 6e9 {
		t.Fatalf("after the drop: %d, %v", ctime, ok)
	}
}
