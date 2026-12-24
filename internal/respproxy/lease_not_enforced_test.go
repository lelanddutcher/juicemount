package respproxy

import (
	"strings"
	"testing"
	"time"
)

// A Mac keeps its uploads back for as long as ACQUIRE answers HELD. Outside
// enforce the proxy admits those uploads, so HELD kept a second person's saves
// on their Mac for nothing, for hours. The answer must be the one each app
// reads as "no leases here", and only for that question.
func TestLeaseHeldIsOnlySaidWhereItIsEnforced(t *testing.T) {
	for _, mode := range []Mode{ModePassthrough, ModeObserve, ModeEnforce} {
		t.Run(string(mode), func(t *testing.T) {
			r := startLeaseRig(t, mode)
			mac1, mac2, admin := r.conn(t, "mac1"), r.conn(t, "mac2"), r.conn(t, "admin1")
			status := func(rc *rawConn, args ...string) string {
				t.Helper()
				v := rc.do(append([]string{"JM.LEASE", "ACQUIRE"}, args...)...)
				if v.Type == '-' {
					return "-" + string(v.Str)
				}
				if v.Type != '*' || len(v.Elems) != 5 {
					t.Fatalf("ACQUIRE %v: %c %q", args, v.Type, v.Str)
				}
				return string(v.Elems[0].Str)
			}
			if s := status(mac1, "ino:3", "auto"); s != "GRANTED" {
				t.Fatalf("first Mac: %s", s)
			}
			s := status(mac2, "ino:3", "auto")
			if mode == ModeEnforce {
				if s != "HELD" {
					t.Fatalf("second Mac: %s, want HELD", s)
				}
			} else {
				// The words the released apps look for (nfs/project_lease.go).
				if !strings.HasPrefix(s, "-") || !strings.Contains(strings.ToLower(s), "unknown command") {
					t.Fatalf("second Mac: %q, want an unknown command", s)
				}
				if !strings.Contains(s, "mac1@mac1-host") || !strings.Contains(s, string(mode)) {
					t.Fatalf("the answer does not say who holds the project and why it is no obstacle: %q", s)
				}
			}
			// What the answer promises: the write is admitted, or not.
			w := mac2.do("HSET", "x10", "k", "v")
			if denied := w.Type == '-'; denied != (mode == ModeEnforce) {
				t.Fatalf("write of the second Mac: %c %q", w.Type, w.Str)
			}
			// Who holds the project stays true and stays readable.
			if h := r.eng.holderOf(3); h != "mac1" {
				t.Fatalf("holder is %q, want mac1", h)
			}
			if s := status(mac1, "ino:3", "auto"); s != "RENEWED" {
				t.Fatalf("holder asks again: %s", s)
			}
			// A checkout asks for the project itself, and a server job must know
			// that somebody works there. Both hear the truth in each mode.
			if s := status(mac2, "ino:3", "checkout", "60"); s != "HELD" {
				t.Fatalf("checkout of a held project: %s", s)
			}
			if s := status(admin, "ino:3", "auto"); s != "HELD" {
				t.Fatalf("server principal: %s", s)
			}
			// A free project is granted as before.
			if s := status(mac2, "ino:4", "auto"); s != "GRANTED" {
				t.Fatalf("free project: %s", s)
			}
		})
	}
}

// The mode is changed while the proxy runs; the answer follows it.
func TestLeaseHeldFollowsTheModeAtRunTime(t *testing.T) {
	r := startLeaseRig(t, ModePassthrough)
	mac1, mac2 := r.conn(t, "mac1"), r.conn(t, "mac2")
	mac1.do("JM.LEASE", "ACQUIRE", "ino:3", "auto")
	for _, c := range []struct {
		mode Mode
		held bool
	}{{ModePassthrough, false}, {ModeEnforce, true}, {ModeObserve, false}} {
		r.tp.setMode(c.mode, "test")
		if v := mac2.do("JM.LEASE", "ACQUIRE", "ino:3", "auto"); (v.Type == '*') != c.held {
			t.Fatalf("%s: %c %q", c.mode, v.Type, v.Str)
		}
	}
}

// Apps up to 0.5.2 send no heartbeat for five minutes after that answer. Their
// next save into the project of somebody else asks again, and that must keep
// the projects they hold themselves.
func TestLeaseQuestionKeepsTheOwnProjects(t *testing.T) {
	r := startLeaseRig(t, ModePassthrough)
	mac1, mac2 := r.conn(t, "mac1"), r.conn(t, "mac2")
	mac1.do("JM.LEASE", "ACQUIRE", "ino:3", "auto")
	mac2.do("JM.LEASE", "ACQUIRE", "ino:4", "auto")
	for minute := 1; minute <= 60; minute++ {
		r.clk.Add(time.Minute)
		mac1.do("JM.LEASE", "HEARTBEAT")
		if minute%6 == 0 {
			mac2.do("JM.LEASE", "ACQUIRE", "ino:3", "auto")
		}
		r.eng.sweep()
	}
	if h := r.eng.holderOf(4); h != "mac2" {
		t.Fatalf("after an hour of saves next door, the own project is held by %q, want mac2", h)
	}
	for range 11 { // and a Mac that is really gone still loses it
		r.clk.Add(time.Minute)
		mac1.do("JM.LEASE", "HEARTBEAT")
		r.eng.sweep()
	}
	if h := r.eng.holderOf(4); h != "" {
		t.Fatalf("a Mac that says nothing for 11 minutes still holds the project (%q)", h)
	}
	if h := r.eng.holderOf(3); h != "mac1" {
		t.Fatalf("the project of the Mac that is there is held by %q", h)
	}
}
