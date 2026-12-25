package main

import (
	"slices"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/metadata"
	jmnfs "github.com/lelanddutcher/juicemount/nfs"
)

// All steps of a stop share one limit: here the look at the parts of earlier uploads
// uses most of it, and then an upload hangs.
func TestTheStepsOfAStopShareOneLimit(t *testing.T) {
	const limit, first = 2 * time.Second, 1500 * time.Millisecond
	j := newHangingJuiceFS(t, false, limit)
	swept := make(chan struct{})
	globalMu.Lock()
	globalSpoolSweepDone = swept
	globalMu.Unlock()
	t.Cleanup(func() {
		globalMu.Lock()
		globalSpoolSweepDone = nil
		globalMu.Unlock()
	})
	start := time.Now()
	time.AfterFunc(first, func() { close(swept) })
	if !j.joined() || !slices.Equal(j.stops, []bool{true}) {
		t.Fatalf("stops of JuiceFS %v", j.stops)
	}
	if took := time.Since(start); took < limit || took > limit+first-300*time.Millisecond {
		t.Fatalf("together they have %v, and the stop took %v", limit, took)
	}
}

// The limits of a Quit are its limits also when a server holds the uploads: in the
// app they are joined inside the server's handler.
func TestTheUploadsLimitCountsWithAServer(t *testing.T) {
	var srv *jmnfs.Server
	j := newHangingJuiceFS(t, false, 300*time.Millisecond, func(spool *jmnfs.SpoolStore, drainer *jmnfs.Drainer, store *metadata.Store) {
		srv = jmnfs.NewServer(jmnfs.Config{ListenAddr: "127.0.0.1:0", FUSEPath: t.TempDir()}, store)
		srv.Handler().SetSpool(spool, drainer)
	})
	globalMu.Lock()
	globalServer = srv
	globalMu.Unlock()
	t.Cleanup(func() {
		globalMu.Lock()
		globalServer = nil
		globalMu.Unlock()
	})
	start := time.Now()
	if !j.joined() || !slices.Equal(j.stops, []bool{true}) || j.uploads != 1 {
		t.Fatalf("stops of JuiceFS %v, uploads %d", j.stops, j.uploads)
	}
	if took := time.Since(start); took < 300*time.Millisecond || took > 5*time.Second {
		t.Fatalf("the uploads have 300 ms, and the stop took %v", took)
	}
}
