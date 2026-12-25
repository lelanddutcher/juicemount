package cache

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// failingHook lets the first trips through and then fails, as a link does whose
// round trips take too long.
type failingHook struct {
	answerHook
	good int
}

func (h *failingHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	answer := h.answerHook.ProcessPipelineHook(next)
	return func(ctx context.Context, cmds []redis.Cmder) error {
		if h.good == 0 {
			return errors.New("i/o timeout")
		}
		h.good--
		return answer(ctx, cmds)
	}
}

// compareReader has one list for each of n files; the server has the same ones.
func compareReader(t *testing.T, n int) (*Reader, *failingHook) {
	t.Helper()
	raw, attr := fileAttr(1700000000, 4096)
	h := &failingHook{answerHook: answerHook{answer: func(string, int) (string, string) { return raw, listOf(9) }}}
	r := boundReader(t, h)
	for i := range n {
		key := fmt.Sprintf("%d_0", 10000+i)
		r.sliceCache[key] = []SliceInfo{{SliceID: 9, Size: 4096, Len: 4096}}
		r.sliceFetched[key] = time.Now().Add(-time.Minute)
		r.attrWitness[key] = attr
	}
	return r, h
}

// compare is what a try of the session does after it has checked the volume.
func compare(t *testing.T, r *Reader, epoch uint64) error {
	t.Helper()
	_, _, err := r.revalidateMappingsInEpoch(t.Context(), func(context.Context) error { return nil }, epoch)
	return err
}

// A reconnect with more lists than one try can compare on a thin link ends all
// the same: each try goes on where the last one stopped.
func TestReconnectGoesOnWhereTheLastTryStopped(t *testing.T) {
	const files, trips = 10 * mappingPipeline, 3
	r, h := compareReader(t, files)
	tries := 0
	for err := errors.New("first"); err != nil; tries++ {
		if tries > 5 {
			t.Fatalf("no end after %d tries, %d lists asked for", tries, len(h.asked))
		}
		h.good = trips
		err = compare(t, r, 7)
	}
	if tries != 4 || len(h.asked) != files {
		t.Fatalf("%d tries, %d questions for %d lists", tries, len(h.asked), files)
	}
	// It is done: the next reconnect compares all of them again.
	h.good, h.asked = 99, nil
	time.Sleep(time.Millisecond)
	if err := compare(t, r, 7); err != nil || len(h.asked) != files {
		t.Fatalf("%d questions at the next reconnect: %v", len(h.asked), err)
	}
}

// Another epoch is another link: what was compared before it counts no more.
func TestReconnectComparesAllAgainAfterAnotherLoss(t *testing.T) {
	r, h := compareReader(t, 2*mappingPipeline)
	h.good = 1
	if err := compare(t, r, 7); err == nil {
		t.Fatal("no error")
	}
	h.good, h.asked = 9, nil
	time.Sleep(time.Millisecond)
	if err := compare(t, r, 8); err != nil || len(h.asked) != 2*mappingPipeline {
		t.Fatalf("%d questions: %v", len(h.asked), err)
	}
}

// The chunks of one file are in two groups, and the file has changed. Finding
// that in the first group must not let the old list of the second one stay.
func TestReconnectFindsAChangeInEveryGroup(t *testing.T) {
	const chunks = 2 * mappingPipeline
	size := uint64(chunks * ChunkSize)
	_, old := fileAttr(1700000000, size)
	raw, _ := fileAttr(1700000500, size)
	h := &answerHook{answer: func(string, int) (string, string) { return raw, listOf(10) }}
	r := boundReader(t, h)
	r.inodeAttr[77] = old
	for c := range chunks {
		key := fmt.Sprintf("77_%d", c)
		r.sliceCache[key] = []SliceInfo{{SliceID: 9, Size: 4096, Len: 4096}}
		r.attrWitness[key] = old
	}
	if err := compare(t, r, 1); err != nil {
		t.Fatal(err)
	}
	if n := r.mappingCount(); n != 0 {
		t.Fatalf("%d old lists stayed", n)
	}
}
