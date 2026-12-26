package nfs

import (
	"errors"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
)

// While the WRITEs of a large save come, its date stands still: macOS would write out all
// that it holds of the file before it answers `ls`. The end shows the real one, once.
func TestTheDateOfALargeSaveStandsStillWhileItIsWritten(t *testing.T) {
	const mb = 1 << 20
	pin.SetOffline(true)
	was := roomPatience
	roomPatience = 0
	t.Cleanup(func() { pin.SetOffline(false); roomPatience = was })
	s := newTestSpoolStore(t, 64*mb)
	e, err := s.OpenWrite("/export.mov")
	if err != nil {
		t.Fatal(err)
	}
	end := int64(0)
	write := func(n int) error {
		time.Sleep(12 * time.Millisecond) // a tick of the disk's clock
		got, err := e.WriteAt(make([]byte, n), end)
		end += int64(got)
		return err
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	shown := func() time.Time { return spoolFileInfoForEntry("export.mov", e).ModTime() }
	real := func(when string) time.Time {
		t.Helper()
		if !shown().Equal(e.ModTime()) {
			t.Errorf("%s: the client hears %v, the save has %v", when, shown(), e.ModTime())
		}
		return shown()
	}
	stays := func(when string, at time.Time) {
		t.Helper()
		if !shown().Equal(at) || e.ModTime().Equal(at) {
			t.Errorf("%s: the client hears %v, want %v and not the real %v", when, shown(), at, e.ModTime())
		}
	}
	must(write(16 * mb))
	first := real("a small save")
	for range 5 {
		must(write(mb))
		stays("a large save grows", first)
	}
	must(e.Sync())
	second := real("after its COMMIT")
	must(write(mb))
	stays("it grows again", second)

	s.used.Add(64 * mb)
	if err := write(mb); !errors.Is(err, errRoomLater) {
		t.Fatalf("a WRITE without room: %v", err)
	}
	must(e.Sync())
	stays("a COMMIT while a WRITE sleeps", second)
	past := time.Now().Add(-time.Minute)
	e.lastWrite.Store(past)
	e.date.Store(&past)
	stays("a WRITE sleeps for a long time", second)
	s.releaseCapacity(64 * mb)
	must(write(mb))
	stays("it came", second)

	e.lastWrite.Store(past)
	e.date.Store(&past)
	paused := real("nothing came for a while")
	must(write(mb))
	stays("it goes on", paused)

	chosen := time.Date(2019, 3, 4, 5, 6, 7, 89012345, time.UTC)
	if done, err := e.setDate(chosen, true); !done || err != nil {
		t.Fatal(done, err)
	}
	if !real("a program sets the date").Equal(chosen) {
		t.Errorf("the date is %v, not the one that the program set", shown())
	}
	must(write(mb))
	stays("a WRITE after that", chosen)
	must(e.Truncate(end - 5))
	real("cut")
	must(write(mb))
	must(e.Close())
	real("the save has ended")
}
