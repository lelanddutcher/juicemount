package nfs

import (
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
)

// kill ends the app as a crash does, and starts it again on the same state.
func (a *offlineApp) kill() {
	a.t.Helper()
	_ = a.srv.Stop() // only the listener
	a.srv.Handler().spoolSweeperStop()
	a.drainer.Stop(5 * time.Second)
	a.spool.ended.die()
	if err := a.store.Close(); err != nil {
		a.t.Fatal(err)
	}
	cut := a.cut.Load()
	a.link(true) // startTimeoutApp makes the folder
	a.run()
	if cut {
		a.link(false)
	}
}

// Somebody works offline for hours, and the app dies. While it is offline it
// closes no save, so at the next start each of them counted as "not finished": a
// READ gave an error and nothing was ever uploaded.
func TestFinishedOfflineSavesSurviveAKill(t *testing.T) {
	for what, start := range map[string]func(*testing.T) *offlineApp{"mount": startOfflineApp, "engine": startOfflineDirectApp} {
		t.Run(what, func(t *testing.T) { offlineKill(t, start(t)) })
	}
}

func offlineKill(t *testing.T, a *offlineApp) {
	want := map[string][]byte{}
	put := func(name string, body []byte) { want[name] = body }
	for i := range 10 {
		name := fmt.Sprintf("project%d.prproj", i)
		a.onServer("/"+name, patternedPayload(5000+i, 1))
	}
	a.offline()
	for i := range 20 { // over a file of the server, and to a new name
		name, size := fmt.Sprintf("project%d.prproj", i), 4000+i*517
		if i%7 == 3 {
			size = 1 << 20 // whole blocks: a COMMIT alone does not say that it is all of it
		}
		body := patternedPayload(size, byte(2+i))
		a.quick("save "+name, func() bool { return a.c.save("/"+name+".tmp", body) && a.c.rename("/"+name+".tmp", "/"+name) })
		put(name, body)
	}
	for i, size := range []int{0, 17, 1 << 20, 3 << 20, 300_001} {
		name, body := fmt.Sprintf("copy%d.mov", i), patternedPayload(size, byte(40+i))
		a.quick("copy "+name, func() bool { return a.c.save("/"+name, body) })
		put(name, body)
	}
	// The usual pass over the saves, after the time in which they must be idle.
	hoursAgo := time.Now().Add(-5 * time.Hour)
	for i, e := range a.spool.index.Snapshot() {
		e.lastWrite.Store(hoursAgo.UnixNano())
		if i%2 == 0 { // some of them are hours old by the clock
			if done, err := e.setDate(hoursAgo.Add(time.Duration(i)*time.Second), true); !done || err != nil {
				t.Fatal(done, err)
			}
		}
	}
	if n := a.spool.sweepOnce(time.Second); n != 0 {
		t.Fatalf("%d saves closed offline: a copy that goes on would wait for an upload that cannot come", n)
	}

	reads := func(when string) {
		t.Helper()
		for name, body := range want {
			if _, ok := a.spool.LookupActive(name); !ok {
				t.Errorf("%s: %s does not wait on this Mac: %s", when, name, a.rows())
				continue
			}
			a.holds(a.c, when, "/"+name, body, false)
		}
	}
	reads("offline")
	a.kill()
	reads("after a kill, still offline")
	a.kill()
	reads("after a second kill")
	if n := spoolStatus(t, a.spool).FailedFiles; n != 0 {
		t.Errorf("%d saves set aside: %s", n, a.rows())
	}
	a.online()
	a.ends(want)
	if n := spoolStatus(t, a.spool).FailedFiles; n != 0 {
		t.Errorf("online: %d saves set aside: %s", n, a.rows())
	}
	names, _ := a.server()
	if all := strings.Join(names, " "); strings.Contains(all, "conflict") {
		t.Errorf("a conflict copy: %s", all)
	}
}

// A copy that stands still offline for longer than the idle time goes on, and a
// kill in its middle leaves no half file that counts as finished.
func TestCopyThatGoesOnOffline(t *testing.T) {
	r := newCrashRig(t)
	body := randomBytes(96, 3<<20)
	was := pin.IsUserOffline()
	pin.SetOffline(true)
	defer pin.SetOffline(was)
	e := r.create("copy.mov")
	r.write(e, 0, body[:1<<20])
	r.commit(e)
	e.lastWrite.Store(time.Now().Add(-time.Hour).UnixNano())
	commits := countSyncs(t, &testCommitSync)
	r.spool.sweepOnce(time.Second)
	r.spool.sweepOnce(time.Second)
	if *commits != 1 {
		t.Fatalf("%d flushes for the end of one save", *commits)
	}
	marks := countSyncs(t, &testMarkSync)
	r.write(e, 1<<20, body[1<<20:2<<20]) // it goes on: the same open save, at once
	if *marks != 1 {
		t.Fatalf("%d flushes for the mark after the end", *marks)
	}
	r.commit(e)
	if report := r.start(false); report.SetAside != 1 {
		t.Fatalf("a third of a copy is missing, and it counts as finished: %+v", report)
	}
	r.wantAside("a copy in the middle", "copy.mov", 2<<20)
	if _, err := os.Stat(r.row("copy.mov").SpoolFile); err != nil {
		t.Fatal(err)
	}
}
