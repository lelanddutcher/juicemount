// Package gather lets many callers with a question each share few round trips.
//
// The first question goes out at once (or after Pause). While trips are on the way, new questions
// gather, and the next free trip takes many of them. A caller waits for the
// answer to its own question as long as it has time; when nobody waits for a
// question any more, it is not asked. A trip that is on the way ends by itself
// and stays counted until then, also when all its callers have given up.
package gather

import (
	"context"
	"errors"
	"sync"
	"time"
)

var (
	// ErrFull: so many callers wait that one more is not let in.
	ErrFull = errors.New("too many callers wait for the server")
	// ErrSilent: the server has not answered anybody for as long as the caller
	// is willing to wait for an answer.
	ErrSilent = errors.New("the server does not answer")
	// ErrStopped: Begin let no trip start.
	ErrStopped = errors.New("no more questions")
)

// Use says what a new caller does with the same question that is on the way.
type Use int

const (
	AskAnew Use = iota // the answer could be older than what the caller knows
	Join               // the answer serves the caller too
	Refuse             // it is lost, and must not be asked twice: ErrSilent
)

// Asker is ready for use once Trips, Batch, Callers and Ask are set.
type Asker[K comparable, S any] struct {
	Trips   int // trips at the same moment
	Batch   int // questions in one trip
	Callers int // callers that wait
	// Pause is how long a trip gathers before it takes its questions; first: no
	// other one is on the way. nil: not at all.
	Pause func(first bool) time.Duration
	// Ask asks the questions of one trip and sets the Err of each. It runs in a
	// goroutine of its own, never for more than Trips at the same moment.
	Ask func([]*Question[K, S])
	// Reuse: nil is AskAnew.
	Reuse func(*Question[K, S]) Use
	// Begin and End enclose each trip, for an owner that waits for all work.
	Begin func() bool
	End   func()

	mu       sync.Mutex
	queue    []*Question[K, S]
	waiting  map[K]*Question[K, S] // in queue
	asked    map[K]*Question[K, S] // on the way, the newest for each key
	trips    int
	arriving int // trips that have not taken their questions yet
	callers  int
	answered time.Time
}

// Question is one key and the answer to it. State is the owner's: Ask may write
// it while Reuse reads it.
type Question[K comparable, S any] struct {
	Key   K
	State S
	Err   error

	callers int
	done    chan struct{}
}

// Answered notes that the server has just answered something.
func (a *Asker[K, S]) Answered() {
	a.mu.Lock()
	a.answered = time.Now()
	a.mu.Unlock()
}

// Add puts a question that nobody waits for into the trip that is being
// prepared, so that later callers find it. It reports false when the same
// question waits or is on the way already. Only Ask calls it.
func (a *Asker[K, S]) Add(key K) (*Question[K, S], bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.waiting[key] != nil || a.asked[key] != nil {
		return nil, false
	}
	q := &Question[K, S]{Key: key, done: make(chan struct{})}
	a.note(q)
	return q, true
}

// Wanted reports whether somebody waits for the answer.
func (a *Asker[K, S]) Wanted(q *Question[K, S]) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return q.callers > 0
}

// OnTheWay returns a question that was asked and not settled, for tests.
func (a *Asker[K, S]) OnTheWay(is func(K) bool) *Question[K, S] {
	a.mu.Lock()
	defer a.mu.Unlock()
	for k, q := range a.asked {
		if is(k) {
			return q
		}
	}
	return nil
}

func (a *Asker[K, S]) note(q *Question[K, S]) {
	if a.asked == nil {
		a.asked = map[K]*Question[K, S]{}
	}
	a.asked[q.Key] = q
}

// Settle ends questions: their callers go on. Ask may call it for some of its
// questions early; the rest are settled when Ask returns.
func (a *Asker[K, S]) Settle(questions ...*Question[K, S]) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, q := range questions {
		if a.asked[q.Key] == q {
			delete(a.asked, q.Key)
		}
		select {
		case <-q.done:
		default:
			close(q.done)
		}
	}
}

// Wait asks and waits for the answer: until ctx ends, or until the server has
// answered nobody for the time silence (0: no such limit). The error is the
// question's own, ctx's, or one of this package.
func (a *Asker[K, S]) Wait(ctx context.Context, key K, silence time.Duration) (*Question[K, S], error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	a.mu.Lock()
	if a.callers >= a.Callers {
		a.mu.Unlock()
		return nil, ErrFull
	}
	q := a.waiting[key]
	if old := a.asked[key]; q == nil && old != nil && a.Reuse != nil {
		switch a.Reuse(old) {
		case Join:
			q = old
		case Refuse:
			a.mu.Unlock()
			return nil, ErrSilent
		}
	}
	if q == nil {
		q = &Question[K, S]{Key: key, done: make(chan struct{})}
		if a.waiting == nil {
			a.waiting = map[K]*Question[K, S]{}
		}
		a.waiting[key] = q
		a.queue = append(a.queue, q)
		if a.trips < a.Trips && len(a.queue) > a.arriving*a.Batch {
			if a.Begin != nil && !a.Begin() {
				delete(a.waiting, key)
				a.queue = a.queue[:len(a.queue)-1]
				a.mu.Unlock()
				return nil, ErrStopped
			}
			a.trips++
			a.arriving++
			go a.trip(a.trips == 1)
		}
	}
	q.callers++
	a.callers++
	a.mu.Unlock()
	defer func() {
		a.mu.Lock()
		q.callers--
		a.callers--
		a.mu.Unlock()
	}()

	var quiet <-chan time.Time
	began := time.Now()
	if silence > 0 {
		timer := time.NewTimer(silence)
		defer timer.Stop()
		quiet = timer.C
		for {
			select {
			case <-q.done:
				return q, q.Err
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-quiet:
				a.mu.Lock()
				last := a.answered
				a.mu.Unlock()
				if last.Before(began) || time.Since(last) >= silence {
					return nil, ErrSilent
				}
				timer.Reset(silence - time.Since(last))
			}
		}
	}
	select {
	case <-q.done:
		return q, q.Err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// trip takes questions until none waits.
func (a *Asker[K, S]) trip(first bool) {
	if a.End != nil {
		defer a.End()
	}
	if a.Pause != nil {
		if d := a.Pause(first); d > 0 {
			time.Sleep(d)
		}
	}
	a.mu.Lock()
	a.arriving--
	for {
		var batch []*Question[K, S]
		for len(a.queue) > 0 && len(batch) < a.Batch {
			q := a.queue[0]
			a.queue[0] = nil
			a.queue = a.queue[1:]
			delete(a.waiting, q.Key)
			if q.callers == 0 { // all gave up
				close(q.done)
				continue
			}
			a.note(q)
			batch = append(batch, q)
		}
		if len(batch) == 0 {
			a.trips--
			a.mu.Unlock()
			return
		}
		a.mu.Unlock()
		a.Ask(batch)
		a.Settle(batch...)
		a.mu.Lock()
	}
}
