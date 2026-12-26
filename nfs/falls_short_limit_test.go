package nfs

import (
	"bytes"
	"testing"
	"time"
)

// A person empties a log of 3 MB under a job that writes a line every 6 s. Each line
// starts the silence anew, so the longer wait of a much shorter save must have an end:
// else the server keeps the old log for as long as the job runs.
func TestAnEmptiedFileThatIsWrittenAgainAndAgainGoesUp(t *testing.T) {
	was := fallsShortLimit
	fallsShortLimit = 8 * time.Second
	t.Cleanup(func() { fallsShortLimit = was })
	a := startVolumeApp(t)
	a.mac(VolumeThere)
	a.onServer("/log", a.old)
	t.Setenv("JM_SPOOL_SWEEP_IDLE_SEC", "30") // the product's own time
	a.restart()
	a.answers()
	fh := a.emptied("log")
	line := bytes.Repeat([]byte("one more line of the job\n"), 40)
	began, off, first := time.Now(), 0, time.Duration(0)
	for i := 0; i < 4 && first == 0; i++ {
		a.write(fh, off, line, stOK)
		off += len(line)
		for end := time.Now().Add(6 * time.Second); time.Now().Before(end) && first == 0; time.Sleep(100 * time.Millisecond) {
			if got := a.volume("log"); !bytes.Equal(got, a.old) {
				first = time.Since(began)
				if !bytes.HasPrefix(bytes.Repeat(line, 4), got) || len(got) == 0 {
					t.Errorf("the server has %d bytes that are not lines of the job", len(got))
				}
			}
		}
	}
	if first == 0 {
		t.Fatalf("after %v and 4 lines the server still has the old log", time.Since(began).Round(time.Second))
	}
	if first < smallSpoolFinalizeIdle+fallsShortLimit-6*time.Second {
		t.Errorf("the server had the new log after %v: the longer wait did not hold", first.Round(100*time.Millisecond))
	}
	t.Logf("the server had the new log after %v", first.Round(100*time.Millisecond))
}

// A save that waits for its upload has its date. A program opens it again and cuts it
// shorter: that date says nothing about the new save.
func TestACutOfAFinishedSaveWaitsLongerToo(t *testing.T) {
	a := startVolumeApp(t)
	a.mac(VolumeThere)
	a.onServer("/x", a.old)
	a.uploads(false)
	fh := a.emptied("x")
	a.write(fh, 0, a.part, stOK)
	e := a.spool.index.Snapshot()[0]
	quiet := func() time.Duration { e.mu.Lock(); defer e.mu.Unlock(); return e.quietLocked(30 * time.Second) }
	if done, err := e.setDate(time.Unix(1700000000, 0), true); !done || err != nil {
		t.Fatal(done, err)
	}
	if got := quiet(); got != smallSpoolFinalizeIdle {
		t.Fatalf("with its date it has to be quiet for %v", got)
	}
	a.idle()
	untilTrue(t, "it waits for its upload", func() bool { e.mu.Lock(); defer e.mu.Unlock(); return e.closed })
	if !a.c.cutAt(fh, uint64(len(a.part)/2)) {
		t.Fatal(a.c.log)
	}
	if got := quiet(); got != 30*time.Second {
		t.Errorf("after the cut it has to be quiet for %v, want 30s", got)
	}
}
