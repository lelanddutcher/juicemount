package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/servicecontrol"
)

// A stale registration may be re-registered only when nothing owns control.sock.
// Every other outcome must classify as occupied so a live mount is never
// disturbed.
func TestClassifyServiceProbe(t *testing.T) {
	dir, err := os.MkdirTemp("", "jmsock")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	missing := filepath.Join(dir, "absent.sock")
	_, absentErr := servicecontrol.Call(ctx, missing, servicecontrol.Request{Version: 1, Method: "ready", Strings: []string{}, Ints: []int{}})

	// A socket file with no listener behind it: connection refused.
	stale := filepath.Join(dir, "stale.sock")
	l, err := net.Listen("unix", stale)
	if err != nil {
		t.Fatal(err)
	}
	l.(*net.UnixListener).SetUnlinkOnClose(false)
	l.Close()
	_, refusedErr := servicecontrol.Call(ctx, stale, servicecontrol.Request{Version: 1, Method: "ready", Strings: []string{}, Ints: []int{}})

	cases := []struct {
		name string
		resp servicecontrol.Response
		err  error
		want int
	}{
		{"socket absent", servicecontrol.Response{}, absentErr, serviceProbeUnreachable},
		{"stale socket file, no listener", servicecontrol.Response{}, refusedErr, serviceProbeUnreachable},
		{"ready", servicecontrol.Response{Version: 1, Int: 1}, nil, serviceProbeReady},
		{"other build answers", servicecontrol.Response{Version: 1, Error: servingErrBuildDiffers}, nil, serviceProbeOccupied},
		{"answers but not ready", servicecontrol.Response{Version: 1}, nil, serviceProbeOccupied},
		{"timeout after send", servicecontrol.Response{}, fmt.Errorf("read: %w", context.DeadlineExceeded), serviceProbeOccupied},
		{"pre-send failure that is not a missing listener", servicecontrol.Response{}, errors.Join(servicecontrol.ErrNotSent, errors.New("peer uid mismatch")), serviceProbeOccupied},
	}
	for _, c := range cases {
		if got := classifyServiceProbe(c.resp, c.err); got != c.want {
			t.Errorf("%s: got %d, want %d (err=%v)", c.name, got, c.want, c.err)
		}
	}
	if absentErr == nil || refusedErr == nil {
		t.Fatal("expected dial errors")
	}
}
