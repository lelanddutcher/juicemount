package cache

import (
	"context"
	"encoding/binary"
	"strings"
	"testing"

	"github.com/redis/go-redis/v9"
)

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

func fileAttr(seconds, size uint64) (raw string, attr ResidentAttr) {
	b := make([]byte, 72)
	binary.BigEndian.PutUint16(b[1:], 1<<12)
	binary.BigEndian.PutUint64(b[23:], seconds)
	binary.BigEndian.PutUint64(b[51:], size)
	return string(b), decodeResidentAttr(string(b))
}

func listOf(slice uint64) string {
	return encodeSliceRecord(SliceInfo{SliceID: slice, Size: 4096, Len: 4096})
}

// boundReader is a reader of a volume whose server answers through hook.
func boundReader(t *testing.T, hook redis.Hook) *Reader {
	t.Helper()
	rdb := redis.NewClient(&redis.Options{Addr: "127.0.0.1:0"})
	t.Cleanup(func() { rdb.Close() })
	rdb.AddHook(hook)
	r := NewReader(t.TempDir(), DefaultBlockSize, rdb)
	t.Cleanup(r.Stop)
	r.binding = VolumeBinding{Version: 1, Backend: strings.Repeat("a", 64), UUID: "refetch", BlockSize: DefaultBlockSize}
	return r
}

// answerHook answers command n of a round trip with answer(key, n).
type answerHook struct {
	answer func(key string, n int) (attr, record string)
	during func()
	trips  int
	asked  []string
}

func (h *answerHook) DialHook(next redis.DialHook) redis.DialHook          { return next }
func (h *answerHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook { return next }
func (h *answerHook) ProcessPipelineHook(redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(_ context.Context, cmds []redis.Cmder) error {
		h.trips++
		for n, cmd := range cmds {
			key := strings.TrimPrefix(cmd.Args()[4].(string), "c")
			h.asked = append(h.asked, key)
			attr, record := h.answer(key, n)
			cmd.(*redis.Cmd).SetVal([]any{attr, record})
		}
		if h.during != nil {
			h.during()
		}
		return nil
	}
}

// The guard asks for a list that was dropped. While its answer is under way, an
// ordinary read fetches the newer list of the same file. Nothing had a date to
// compare with, so the older answer used to win.
func TestRefetchGraphsKeepsANewerList(t *testing.T) {
	const inode = 77
	rawOld, old := fileAttr(1700000000, 4096)
	_, newer := fileAttr(1700000500, 4096)
	for name, tc := range map[string]struct {
		attr ResidentAttr // of the newer list
		want bool         // the guard gets a digest
	}{
		"another version":                 {newer, false},
		"the same version, a list of now": {old, true},
	} {
		t.Run(name, func(t *testing.T) {
			h := &answerHook{answer: func(string, int) (string, string) { return rawOld, listOf(9) }}
			r := boundReader(t, h)
			r.testFetchMapping = func(string, uint64) ([]string, ResidentAttr, error) {
				return []string{listOf(10)}, tc.attr, nil
			}
			h.during = func() {
				if got, err := r.getSlices(context.Background(), inode, 0); err != nil || got[0].SliceID != 10 {
					t.Fatalf("the ordinary read: %v %v", got, err)
				}
			}
			got, err := r.RefetchGraphs(context.Background(), []GraphRequest{{Inode: inode, Attr: old}})
			if err != nil || (got[0].Digest != "") != tc.want {
				t.Fatalf("digest %q, want one: %v (%v)", got[0].Digest, tc.want, err)
			}
			if tc.want && got[0].Graph().Chunks[0].Extents[0].SliceID != 10 {
				t.Fatal("the digest is of the older list")
			}
			if list, _ := r.getSlices(context.Background(), inode, 0); list[0].SliceID != 10 {
				t.Fatalf("slice %d replaced the newer list", list[0].SliceID)
			}
		})
	}
}

// The same for a file of two chunks: the newer list can be of any of them.
func TestRefetchGraphsKeepsANewerListOfAnyChunk(t *testing.T) {
	const inode = 77
	raw, attr := fileAttr(1700000000, ChunkSize+4096)
	for chunk := range int64(2) {
		h := &answerHook{answer: func(string, int) (string, string) { return raw, listOf(9) }}
		r := boundReader(t, h)
		r.testFetchMapping = func(string, uint64) ([]string, ResidentAttr, error) { return []string{listOf(10)}, attr, nil }
		h.during = func() {
			if _, err := r.getSlices(context.Background(), inode, chunk); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := r.RefetchGraphs(context.Background(), []GraphRequest{{Inode: inode, Attr: attr}}); err != nil {
			t.Fatal(err)
		}
		if list, _ := r.getSlices(context.Background(), inode, chunk); list[0].SliceID != 10 {
			t.Fatalf("chunk %d: slice %d replaced the newer list", chunk, list[0].SliceID)
		}
	}
}

// One chunk's answer is from before a change of the file, the other's from after
// it. No list of such a mixture is published.
func TestRefetchGraphsRefusesChunksOfTwoVersions(t *testing.T) {
	size := uint64(ChunkSize + 4096)
	rawOld, old := fileAttr(1700000000, size)
	rawNew, _ := fileAttr(1700000500, size)
	for name, tc := range map[string]struct {
		attrs []string
		want  bool
	}{
		"first chunk after the change": {[]string{rawNew, rawOld}, false},
		"last chunk after the change":  {[]string{rawOld, rawNew}, false},
		"no change":                    {[]string{rawOld, rawOld}, true},
	} {
		t.Run(name, func(t *testing.T) {
			r := boundReader(t, &answerHook{answer: func(_ string, n int) (string, string) { return tc.attrs[n], listOf(9) }})
			got, err := r.RefetchGraphs(context.Background(), []GraphRequest{{Inode: 77, Attr: old}})
			if err != nil || (got[0].Digest != "") != tc.want || r.HasChunkMapping(77, 0) != tc.want || r.HasChunkMapping(77, 1) != tc.want {
				t.Fatalf("digest %q, lists %v %v: %v", got[0].Digest, r.HasChunkMapping(77, 0), r.HasChunkMapping(77, 1), err)
			}
		})
	}
}
