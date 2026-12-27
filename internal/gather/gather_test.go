package gather

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

type asker = Asker[int, struct{}]

// answering is an asker whose server answers after a time.
func answering(after time.Duration, trips *[]int) *asker {
	var mu sync.Mutex
	a := &asker{Trips: 4, Batch: 64, Callers: 2048, Pause: func(first bool) time.Duration {
		if first {
			return 0
		}
		return 2 * time.Millisecond
	}}
	a.Ask = func(batch []*Question[int, struct{}]) {
		mu.Lock()
		*trips = append(*trips, len(batch))
		mu.Unlock()
		time.Sleep(after)
		a.Answered()
		for _, q := range batch {
			if q.Key%7 == 3 {
				q.Err = errOdd
			}
		}
	}
	return a
}

var errOdd = errors.New("odd")

func TestManyCallersShareFewTrips(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var trips []int
		a := answering(200*time.Millisecond, &trips)
		began := time.Now()
		var wg sync.WaitGroup
		for i := range 500 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, err := a.Wait(t.Context(), i, 0)
				if want := i%7 == 3; want != errors.Is(err, errOdd) || !want && err != nil {
					t.Errorf("%d got the answer of another question: %v", i, err)
				}
			}()
		}
		wg.Wait()
		took := time.Since(began)
		synctest.Wait()
		if took > 610*time.Millisecond || len(trips) > 12 {
			t.Fatalf("%v in %d trips %v", took, len(trips), trips)
		}
		if a.callers != 0 || a.trips != 0 || len(a.asked)+len(a.waiting)+len(a.queue) != 0 {
			t.Fatalf("left behind: %+v", a)
		}
	})
}

// One question alone never waits for company.
func TestOneQuestionGoesAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var trips []int
		a := answering(time.Millisecond, &trips)
		began := time.Now()
		for i := range 10 {
			_, _ = a.Wait(t.Context(), i, 0)
		}
		if took := time.Since(began); took != 10*time.Millisecond {
			t.Fatal(took)
		}
	})
}

func TestTheBoundsHold(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var now, most atomic.Int64
		a := &asker{Trips: 4, Batch: 3, Callers: 20}
		release := make(chan struct{})
		a.Ask = func(batch []*Question[int, struct{}]) {
			if n := now.Add(1); n > most.Load() {
				most.Store(n)
			}
			if len(batch) > 3 {
				t.Errorf("%d questions in one trip", len(batch))
			}
			<-release
			now.Add(-1)
		}
		var full, ok atomic.Int64
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		var wg sync.WaitGroup
		for i := range 30 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				switch _, err := a.Wait(ctx, i, 0); {
				case errors.Is(err, ErrFull):
					full.Add(1)
				case errors.Is(err, context.DeadlineExceeded):
					ok.Add(1)
				default:
					t.Errorf("%v", err)
				}
			}()
		}
		wg.Wait()
		// All callers have given up; the trips have not ended, and still count.
		if full.Load() != 10 || ok.Load() != 20 || now.Load() != 4 || most.Load() != 4 {
			t.Fatalf("full %d, waited %d, on the way %d, most %d", full.Load(), ok.Load(), now.Load(), most.Load())
		}
		close(release)
		synctest.Wait()
		if now.Load() != 0 || a.trips != 0 || len(a.queue) != 0 {
			t.Fatal("a question was asked for nobody")
		}
	})
}

func TestSilence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := &asker{Trips: 1, Batch: 1, Callers: 9}
		var dead atomic.Bool
		stop := make(chan struct{})
		a.Ask = func([]*Question[int, struct{}]) {
			if dead.Load() {
				<-stop
				return
			}
			time.Sleep(400 * time.Millisecond)
			a.Answered()
		}
		// The server answers others: the third waits its turn, longer than the silence.
		var wg sync.WaitGroup
		for i := range 3 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if _, err := a.Wait(t.Context(), i, 500*time.Millisecond); err != nil {
					t.Errorf("%d: %v", i, err)
				}
			}()
		}
		wg.Wait()
		time.Sleep(time.Second)
		dead.Store(true)
		began := time.Now()
		if _, err := a.Wait(t.Context(), 9, 500*time.Millisecond); !errors.Is(err, ErrSilent) || time.Since(began) != 500*time.Millisecond {
			t.Fatalf("%v after %v", err, time.Since(began))
		}
		close(stop)
	})
}

// A caller joins the same question that waits; one on the way only if its
// answer is good for the caller.
func TestTheSameQuestion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var trips []int
		a := answering(100*time.Millisecond, &trips)
		var use atomic.Int64
		a.Reuse = func(*Question[int, struct{}]) Use { return Use(use.Load()) }
		var wg sync.WaitGroup
		ask := func(want error) {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if _, err := a.Wait(t.Context(), 1, 0); !errors.Is(err, want) {
					t.Errorf("%v, want %v", err, want)
				}
			}()
			time.Sleep(10 * time.Millisecond)
		}
		ask(nil)
		use.Store(int64(Join))
		ask(nil)
		use.Store(int64(Refuse))
		ask(ErrSilent)
		use.Store(int64(AskAnew))
		ask(nil)
		wg.Wait()
		if len(trips) != 2 {
			t.Fatalf("trips %v", trips)
		}
	})
}

func TestNothingBeginsAfterAStop(t *testing.T) {
	a := &asker{Trips: 1, Batch: 1, Callers: 1, Begin: func() bool { return false }, Ask: func([]*Question[int, struct{}]) { t.Error("asked") }}
	if _, err := a.Wait(t.Context(), 1, 0); !errors.Is(err, ErrStopped) || len(a.queue)+len(a.waiting) != 0 {
		t.Fatal(err)
	}
}
