package procid

import (
	"errors"
	"testing"
)

func TestOnlyAProvenEndCounts(t *testing.T) {
	alive := state{found: true, start: 7}
	id := of(4711, func(int) (state, error) { return alive, nil })
	if id != (ID{PID: 4711, Start: 7}) {
		t.Fatalf("%+v", id)
	}
	for _, tc := range []struct {
		name string
		id   ID
		now  state
		err  error
		gone bool
	}{
		{"it runs", id, alive, nil, false},
		{"no such process", id, state{}, nil, true},
		{"it is ending and hangs", id, state{found: true, start: 7, exiting: true}, nil, true},
		{"another process has its number", id, state{found: true, start: 8}, nil, true},
		{"no answer", id, state{}, errors.New("no"), false},
		{"an unknown process", ID{}, state{}, nil, false},
		{"a number without a start", ID{PID: 4711}, state{}, nil, false},
		{"launchd", ID{PID: 1, Start: 7}, state{}, nil, false},
	} {
		if got := tc.id.gone(func(int) (state, error) { return tc.now, tc.err }); got != tc.gone {
			t.Errorf("%s: gone=%v", tc.name, got)
		}
	}
	for name, s := range map[string]state{"gone": {}, "ending": {found: true, start: 7, exiting: true}, "no start": {found: true}} {
		if got := of(4711, func(int) (state, error) { return s, nil }); got != (ID{}) {
			t.Errorf("%s: %+v", name, got)
		}
	}
	if of(1, func(int) (state, error) { return alive, nil }) != (ID{}) || of(4711, func(int) (state, error) { return alive, errors.New("no") }) != (ID{}) {
		t.Error("launchd or no answer is a known process")
	}
}
