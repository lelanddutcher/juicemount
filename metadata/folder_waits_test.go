package metadata

import (
	"errors"
	"testing"
	"time"
)

// waitsRig is a folderWaits whose clock the test moves.
type waitsRig struct {
	folderWaits
	at time.Time
}

func newWaitsRig() *waitsRig {
	r := &waitsRig{at: time.Unix(1_700_000_000, 0)}
	r.now = func() time.Time { return r.at }
	return r
}

// stand lets one request wait for folder inode whose read takes need, and
// returns how long the program stood still.
func (r *waitsRig) stand(inode uint64, need time.Duration) time.Duration {
	limit, end := r.begin(inode)
	if end == nil {
		return 0
	}
	stood := need
	if limit < need {
		stood = limit
	}
	r.at = r.at.Add(stood)
	end(stood < need)
	if stood == need {
		r.read(inode, need, nil)
	}
	return stood
}

// A teammate copies into a folder for 40 seconds: it changes every 0.1 s. A
// program looks at a file in it all the time. It stands still for at most 1.5 s
// in 20 s, however long one read takes. (195b3e66: up to 35 s.)
func TestAProgramStandsStillForAShareOfTheTime(t *testing.T) {
	for _, read := range []time.Duration{50 * time.Millisecond, 100 * time.Millisecond, 800 * time.Millisecond, 3 * time.Second, time.Minute} {
		r := newWaitsRig()
		began, done := r.at, r.at // done: the end of the read that runs
		var stood, longest time.Duration
		for r.at.Sub(began) < 40*time.Second {
			r.changed(7)
			if !r.at.Before(done) { // the feed reads it again and again
				r.read(7, read, nil)
				done = r.at.Add(read)
			}
			one := r.stand(7, done.Sub(r.at))
			stood, longest = stood+one, max(longest, one)
			r.at = r.at.Add(50 * time.Millisecond)
		}
		if stood > 2*FolderWaitOne || longest > FolderWaitOne {
			t.Errorf("a read takes %v: stood still for %v in 40 s, longest %v", read, stood, longest)
		}
		if read < time.Second && stood == 0 {
			t.Errorf("a read takes %v: nobody waited at all", read)
		}
	}
}

// A teammate saves every 8 seconds, and somebody opens each file at once. The
// folder was quiet before each save, so each open has its wait.
func TestAFolderThatWasQuietIsWaitedForAgain(t *testing.T) {
	r := newWaitsRig()
	for save := range 10 {
		r.changed(7)
		if stood := r.stand(7, time.Second); stood != time.Second {
			t.Fatalf("save %d: the open waited %v for a read of 1 s", save, stood)
		}
		r.at = r.at.Add(7 * time.Second)
	}
}

// Many changed folders: a program that opens 500 files in 50 of them, or eight
// Finder windows. For all folders together programs stand still for at most 4 s
// in 20 s.
func TestManyFoldersShareOneLimit(t *testing.T) {
	r := newWaitsRig()
	var stood time.Duration
	began := r.at
	for i := 0; r.at.Sub(began) < 20*time.Second; i++ {
		inode := uint64(1 + i%50)
		r.changed(inode)
		stood += r.stand(inode, 200*time.Millisecond)
		r.at = r.at.Add(10 * time.Millisecond)
	}
	if stood < 3*time.Second || stood > 4*time.Second {
		t.Fatalf("stood still for %v in 20 s, want about 4 s and no more", stood)
	}
	r.at = r.at.Add(time.Second)
	if r.stand(60, 200*time.Millisecond) == 0 {
		t.Fatal("after 20 s nobody waits any more")
	}
}

// Requests that wait together stand still once, not once for each.
func TestRequestsThatWaitTogetherCountOnce(t *testing.T) {
	r := newWaitsRig()
	var ends []func(bool)
	for range 8 {
		limit, end := r.begin(7)
		if end == nil || limit != FolderWaitOne {
			t.Fatalf("a request may wait for %v, want %v", limit, FolderWaitOne)
		}
		ends = append(ends, end)
	}
	r.at = r.at.Add(time.Second)
	if limit, end := r.begin(7); end == nil || limit != FolderWaitOne-time.Second {
		t.Fatalf("one that comes a second later may wait for %v, want the rest", limit)
	} else {
		end(false)
	}
	for _, end := range ends {
		end(false)
	}
	if limit, end := r.begin(7); end == nil || limit != FolderWaitOne-time.Second {
		t.Fatalf("after eight waits of the same second %v is left", limit)
	}
}

// When one request waited in vain, nobody waits for any folder until a read
// ends well, or for 10 s. A read that failed does not count.
func TestAfterAWaitInVainNobodyWaits(t *testing.T) {
	r := newWaitsRig()
	if stood := r.stand(1, time.Hour); stood != FolderWaitOne {
		t.Fatalf("the first request stood still for %v", stood)
	}
	var stood time.Duration
	for inode := uint64(2); inode <= 9; inode++ {
		stood += r.stand(inode, time.Hour)
	}
	r.read(3, time.Second, errors.New("no answer"))
	if stood += r.stand(2, time.Hour); stood != 0 {
		t.Fatalf("Redis is silent, and the next requests stood still for %v", stood)
	}
	r.read(3, 10*time.Millisecond, nil)
	if r.stand(2, 10*time.Millisecond) == 0 {
		t.Fatal("a read ended, and still nobody waits")
	}
	r.stand(4, time.Hour)
	r.at = r.at.Add(folderWaitVain)
	if r.stand(5, 10*time.Millisecond) == 0 {
		t.Fatal("nobody waits 10 s after a wait in vain")
	}
}

// Nobody waits for a folder whose last read took longer than the time left.
func TestNobodyWaitsForASlowFolder(t *testing.T) {
	r := newWaitsRig()
	r.read(7, FolderWaitOne+1, nil)
	if r.stand(7, time.Second) != 0 {
		t.Fatal("waited")
	}
	r.read(7, time.Second, nil) // it is faster now
	if r.stand(7, time.Second) != time.Second {
		t.Fatal("did not wait")
	}
	if r.stand(7, time.Second) != 0 { // 0.5 s is left
		t.Fatal("waited for a read of 1 s with 0.5 s left")
	}
}

// At most 32 requests wait, so that a place is left for the others.
func TestAtMostSoManyRequestsWait(t *testing.T) {
	r := newWaitsRig()
	var first func(bool)
	for i := range folderWaiters {
		_, end := r.begin(uint64(i + 1))
		if end == nil {
			t.Fatalf("request %d may not wait", i+1)
		}
		if first == nil {
			first = end
		}
	}
	if _, end := r.begin(100); end != nil {
		t.Fatalf("more than %d requests wait", folderWaiters)
	}
	first(false)
	if _, end := r.begin(100); end == nil {
		t.Fatal("one went on, and its place stays taken")
	}
}

// The notes about folders do not grow for ever, and none that counts is lost.
func TestTheNotesOfFoldersAreBounded(t *testing.T) {
	r := newWaitsRig()
	r.stand(7, FolderWaitOne)
	_, end := r.begin(8)
	for inode := uint64(100); inode < 100+3*freshFolderKept; inode++ {
		r.changed(inode)
	}
	if len(r.folders) > freshFolderKept {
		t.Fatalf("%d folders are remembered", len(r.folders))
	}
	if r.stand(7, time.Second) != 0 {
		t.Fatal("the time that folder 7 took is forgotten")
	}
	end(false)
	if r.folders[8] == nil || r.folders[8].waiting != 0 {
		t.Fatal("the folder of a request that waits is forgotten")
	}
}

// The feed tells folderWaits of each change and of each read. A request that
// waits asks for its folder once, however many other folders are read meanwhile.
func TestTheFeedTellsOfChangesAndReads(t *testing.T) {
	rc, co, _ := slowFeed(t, coalescerTuning{debounce: time.Hour, maxWait: time.Hour, burstCeiling: 200},
		func(uint64) time.Duration { return 20 * time.Millisecond })
	for inode := uint64(1); inode <= 5; inode++ {
		co.event(inode)
		rc.HurryFolder(inode, 0)
	}
	if !rc.HurryFolder(5, 5*time.Second) {
		t.Fatal("a folder that a request asked for was not read")
	}
	eventually(t, "not all folders are read", func() bool { return !rc.AnyFolderUnread() })
	if rc.folderWaits.took(5) < 20*time.Millisecond {
		t.Fatal("the time of the read is not noted")
	}
	co.mu.Lock()
	first := co.hurried[5][0]
	co.mu.Unlock()
	if !first.IsZero() {
		t.Fatal("one change of folder 5 was asked for twice")
	}
	rc.folderWaits.mu.Lock()
	f := rc.folderWaits.folders[5]
	f.used, f.changed = time.Second, time.Now().Add(-folderWaitQuiet)
	rc.folderWaits.mu.Unlock()
	co.event(5)
	if f.used != 0 {
		t.Fatal("a change after a quiet time does not give the folder its time again")
	}
}
