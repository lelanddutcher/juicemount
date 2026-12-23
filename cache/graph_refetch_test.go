package cache

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// Only the lists of files that are not pinned are dropped, the oldest first,
// with the promises that rest on them. Not knowing the pins drops nothing.
func TestTrimMappingsKeepsPinnedAndRecentFiles(t *testing.T) {
	r := NewReader(t.TempDir(), DefaultBlockSize, nil)
	defer r.Stop()
	now := time.Now()
	for i := range 40 { // file i: two lists, read i seconds after the start
		for c := range 2 {
			key := fmt.Sprintf("%d_%d", 100+i, c)
			r.sliceCache[key] = []SliceInfo{{SliceID: 1, Size: 1, Len: 1}}
			r.sliceFetched[key] = now.Add(time.Duration(i) * time.Second)
		}
	}
	delete(r.sliceFetched, "100_0") // restored from the snapshot: no time at all
	delete(r.sliceFetched, "100_1")
	token := func(inode uint64) ResidentToken {
		return ResidentToken{reader: r, inode: inode, generation: r.generationLocked(inode)}
	}
	pinned, old, recent := token(100), token(103), token(139)
	r.trimMappings(20)
	if len(r.sliceCache) != 80 {
		t.Fatal("dropped without knowing the pins")
	}
	fail := errors.New("pin list")
	r.SetPinnedInodes(func() (map[uint64]struct{}, error) { return nil, fail })
	r.trimMappings(20)
	if len(r.sliceCache) != 80 {
		t.Fatal("dropped although the pins could not be read")
	}
	fail = nil
	r.SetPinnedInodes(func() (map[uint64]struct{}, error) { return map[uint64]struct{}{100: {}, 101: {}, 102: {}}, nil })
	r.trimMappings(74)
	if len(r.sliceCache) != 80 {
		t.Fatal("dropped below the limit")
	}
	r.trimMappings(20)
	for i := range 40 {
		_, first := r.sliceCache[fmt.Sprintf("%d_0", 100+i)]
		_, second := r.sliceCache[fmt.Sprintf("%d_1", 100+i)]
		if want := i < 3 || i >= 33; first != want || second != want {
			t.Fatalf("file %d: lists %v %v, want %v", i, first, second, want)
		}
	}
	if !pinned.Valid() || old.Valid() || !recent.Valid() {
		t.Fatalf("promises: pinned %v, old %v, recent %v", pinned.Valid(), old.Valid(), recent.Valid())
	}
}

// tripHook answers each mapping request of a round trip with one slice, and runs
// during after the server has read its answer and before the app has it.
type tripHook struct {
	attr, record string
	during       func()
}

func (h *tripHook) DialHook(next redis.DialHook) redis.DialHook          { return next }
func (h *tripHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook { return next }
func (h *tripHook) ProcessPipelineHook(redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(_ context.Context, cmds []redis.Cmder) error {
		for _, cmd := range cmds {
			cmd.(*redis.Cmd).SetVal([]any{h.attr, h.record})
		}
		h.during()
		return nil
	}
}

// What happens to the file, or to the link, while the answer is under way: the
// list may be old by now, so it is not published and gives no promise.
func TestRefetchGraphsDropsAnAnswerThatWasOvertaken(t *testing.T) {
	const inode = 77
	raw := make([]byte, 72) // a regular file of 4096 bytes
	binary.BigEndian.PutUint16(raw[1:], 1<<12)
	binary.BigEndian.PutUint64(raw[23:], 1700000000)
	binary.BigEndian.PutUint64(raw[51:], 4096)
	attr := decodeResidentAttr(string(raw))
	if !attr.Valid || attr.Size != 4096 {
		t.Fatalf("test attribute: %+v", attr)
	}
	for name, tc := range map[string]struct {
		during func(*Reader)
		want   bool
	}{
		"nothing":                {func(*Reader) {}, true},
		"the file changed":       {func(r *Reader) { r.InvalidateSliceCache(inode) }, false},
		"another file changed":   {func(r *Reader) { r.InvalidateSliceCache(inode + 1) }, true},
		"all lists were dropped": {func(r *Reader) { r.InvalidateAll() }, false},
		"the link was lost":      {func(r *Reader) { r.SetRemoteAvailable(false) }, false},
		"the link came back":     {func(r *Reader) { r.SetRemoteAvailable(false); r.SetRemoteAvailable(true) }, false},
	} {
		t.Run(name, func(t *testing.T) {
			rdb := redis.NewClient(&redis.Options{Addr: "127.0.0.1:0"})
			defer rdb.Close()
			r := NewReader(t.TempDir(), DefaultBlockSize, rdb)
			defer r.Stop()
			r.binding = VolumeBinding{Version: 1, Backend: strings.Repeat("a", 64), UUID: "refetch", BlockSize: DefaultBlockSize}
			rdb.AddHook(&tripHook{string(raw), encodeSliceRecord(SliceInfo{SliceID: 9, Size: 4096, Len: 4096}), func() { tc.during(r) }})
			got, err := r.RefetchGraphs(context.Background(), []GraphRequest{{Inode: inode, Attr: attr}})
			if err != nil {
				t.Fatal(err)
			}
			if (got[0].Digest != "") != tc.want || r.HasChunkMapping(inode, 0) != tc.want {
				t.Fatalf("digest %q, list published %v, want %v", got[0].Digest, r.HasChunkMapping(inode, 0), tc.want)
			}
		})
	}
}
