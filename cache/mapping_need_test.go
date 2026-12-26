package cache

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// slowServer answers each round trip after a time.
type slowServer struct {
	redis.Hook
	mu     sync.Mutex
	after  time.Duration
	trips  int
	atOnce int
	most   int
	asked  []string
	during func()
	reply  func(key string) (attr, record string)
}

func (h *slowServer) DialHook(next redis.DialHook) redis.DialHook          { return next }
func (h *slowServer) ProcessHook(next redis.ProcessHook) redis.ProcessHook { return next }
func (h *slowServer) ProcessPipelineHook(redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(_ context.Context, cmds []redis.Cmder) error {
		h.mu.Lock()
		h.trips++
		h.atOnce++
		h.most = max(h.most, h.atOnce)
		for _, cmd := range cmds {
			key := strings.TrimPrefix(cmd.Args()[4].(string), "c")
			h.asked = append(h.asked, key)
			attr, record := h.reply(key)
			cmd.(*redis.Cmd).SetVal([]any{attr, record})
		}
		during := h.during
		h.mu.Unlock()
		time.Sleep(h.after)
		if during != nil {
			during()
		}
		h.mu.Lock()
		h.atOnce--
		h.mu.Unlock()
		return nil
	}
}

// Hundreds of files whose lists are missing, or old, or both, are opened at the
// same moment: a few round trips, each list asked for once.
func TestListsOfManyFilesShareRoundTrips(t *testing.T) {
	const n = 500
	raw, attr := fileAttr(1700000000, 4096)
	for name, old := range map[string]func(int) bool{
		"all missing": func(int) bool { return false },
		"all old":     func(int) bool { return true },
		"mixed":       func(i int) bool { return i%3 == 0 },
	} {
		t.Run(name, func(t *testing.T) {
			h := &slowServer{after: 50 * time.Millisecond, reply: func(key string) (string, string) {
				var inode uint64
				fmt.Sscanf(key, "%d_", &inode)
				return raw, listOf(inode)
			}}
			r := boundReader(t, h)
			for i := range n {
				if old(i) {
					key := fmt.Sprintf("%d_0", 100+i)
					r.sliceCache[key] = []SliceInfo{{SliceID: uint64(100 + i), Size: 4096, Len: 4096}}
					r.sliceFetched[key] = time.Now().Add(-time.Hour + time.Duration(i)*time.Second)
					r.attrWitness[key], r.inodeAttr[uint64(100+i)] = attr, attr
				}
			}
			var wg sync.WaitGroup
			for i := range n {
				wg.Add(1)
				go func() {
					defer wg.Done()
					if err := r.NeedMappings(uint64(100+i), 0, 0, 5*time.Second); err != nil {
						t.Errorf("%d: %v", i, err)
					}
				}()
			}
			wg.Wait()
			for i := range n {
				if got := r.sliceCache[fmt.Sprintf("%d_0", 100+i)]; len(got) != 1 || got[0].SliceID != uint64(100+i) {
					t.Fatalf("file %d has the list %v", i, got)
				}
			}
			slices.Sort(h.asked)
			if len(h.asked) != n || len(slices.Compact(h.asked)) != n || h.trips > n/10 || h.most > mappingTrips {
				t.Fatalf("%d lists asked for in %d round trips, %d at once", len(h.asked), h.trips, h.most)
			}
		})
	}
}

// A list that this reader heard was changed while the question was on the way is
// not taken, and the reader that waits for it asks again.
func TestAListThatChangesOnTheWayIsAskedForAgain(t *testing.T) {
	raw, _ := fileAttr(1700000000, 4096)
	h := &slowServer{reply: func(string) (string, string) { return raw, listOf(9) }}
	r := boundReader(t, h)
	h.during = func() {
		h.mu.Lock()
		h.during, h.reply = nil, func(string) (string, string) { return raw, listOf(10) }
		h.mu.Unlock()
		r.InvalidateSliceCache(100)
	}
	if err := r.NeedMappings(100, 0, 0, time.Second); err != nil {
		t.Fatal(err)
	}
	if got := r.sliceCache["100_0"][0].SliceID; got != 10 || h.trips != 2 {
		t.Fatalf("slice %d after %d round trips", got, h.trips)
	}
}

// A list that another read published while the question was on the way can be
// newer than the answer: it stays.
func TestAnAnswerDoesNotReplaceAListThatCameMeanwhile(t *testing.T) {
	raw, attr := fileAttr(1700000000, 4096)
	for name, before := range map[string]bool{"missing before": false, "old before": true} {
		t.Run(name, func(t *testing.T) {
			h := &slowServer{reply: func(string) (string, string) { return raw, listOf(9) }}
			r := boundReader(t, h)
			put := func(slice uint64, fetched time.Time) {
				r.sliceMu.Lock()
				defer r.sliceMu.Unlock()
				r.sliceCache["100_0"], r.sliceFetched["100_0"] = []SliceInfo{{SliceID: slice, Size: 4096, Len: 4096}}, fetched
				r.attrWitness["100_0"], r.inodeAttr[100] = attr, attr
			}
			if before {
				put(8, time.Now().Add(-time.Hour))
			}
			h.during = func() { put(11, time.Now()) }
			if err := r.NeedMappings(100, 0, 0, time.Second); err != nil {
				t.Fatal(err)
			}
			if got := r.sliceCache["100_0"][0].SliceID; got != 11 || h.trips != 1 {
				t.Fatalf("slice %d after %d round trips", got, h.trips)
			}
		})
	}
}

// A list that came between the look of a reader and its turn is not asked for.
func TestAListThatIsThereIsNotAskedFor(t *testing.T) {
	raw, attr := fileAttr(1700000000, 4096)
	h := &slowServer{reply: func(string) (string, string) { return raw, listOf(9) }}
	r := boundReader(t, h)
	r.sliceCache["100_0"], r.sliceFetched["100_0"] = []SliceInfo{{SliceID: 11, Size: 4096, Len: 4096}}, time.Now()
	r.attrWitness["100_0"], r.inodeAttr[100] = attr, attr
	q := &mappingQuestion{Key: mappingKey{100, 0}}
	r.askMappings([]*mappingQuestion{q})
	if q.Err != nil || h.trips != 0 {
		t.Fatalf("%d round trips, error %v", h.trips, q.Err)
	}
}

// Another caller who comes after the change does not take the answer either.
func TestAQuestionFromBeforeAChangeServesNobodyAfterIt(t *testing.T) {
	r := boundReader(t, &slowServer{})
	q := &mappingQuestion{Key: mappingKey{100, 0}}
	r.sliceMu.RLock()
	q.State.before.Store(&mappingBefore{generation: r.generationLocked(100), remoteEpoch: r.remoteEpoch})
	r.sliceMu.RUnlock()
	if r.reuseMappingQuestion(q) != 1 {
		t.Fatal("nothing changed, and the question is not shared")
	}
	r.InvalidateSliceCache(100)
	if r.reuseMappingQuestion(q) != 0 {
		t.Fatal("shared an answer from before the change")
	}
}

func TestNeedMappingsWithoutAServer(t *testing.T) {
	r := boundReader(t, &slowServer{})
	r.SetRemoteAvailable(false)
	if r.MappingsNeeded(100, 0, 0) {
		t.Fatal("asks a server that is away")
	}
	r = boundReader(t, &slowServer{})
	r.Stop()
	if err := r.NeedMappings(100, 0, 0, time.Second); err != nil && !errors.Is(err, ErrCacheMiss) {
		t.Fatal(err)
	}
}
