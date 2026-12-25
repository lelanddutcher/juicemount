package health

import (
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// A held dependency must still be physically running at the outer timeout.
// Each case releases and joins its original worker before asserting.
func TestNFSProbeTimeoutNamesLastObservedPhaseAndJoinsWorker(t *testing.T) {
	for _, tc := range []struct {
		name, want string
		holdStat   bool
	}{
		{name: "stat", want: "unresponsive (stat timeout)", holdStat: true},
		{name: "mount_table", want: "unresponsive (mount table timeout)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := New(Config{NFSMountPoint: "/owned/probe"})
			entered := make(chan struct{})
			release := make(chan struct{})
			enter := sync.OnceFunc(func() { close(entered) })
			var tableCalls atomic.Int32
			deps := nfsProbeDeps{
				stat: func(string) (os.FileInfo, error) {
					if tc.holdStat {
						enter()
						<-release
					}
					return nil, nil
				},
				mountTable: func(string, time.Duration) (bool, error) {
					tableCalls.Add(1)
					if !tc.holdStat {
						enter()
						<-release
					}
					return true, nil
				},
			}
			status, workerDone := m.checkNFSWithProbe(deps, 200*time.Millisecond)
			select {
			case <-entered:
			default:
				close(release)
				<-workerDone
				t.Fatal("original probe did not reach the held dependency")
			}
			select {
			case <-workerDone:
				close(release)
				t.Fatal("worker exited before held dependency was released")
			default:
			}
			close(release)
			<-workerDone
			if status.Healthy || status.Message != tc.want {
				t.Fatalf("timeout status = %#v, want unhealthy %q", status, tc.want)
			}
			// After a stat that hung, the list is asked once more: an unmount may have
			// begun in between.
			if want := map[bool]int32{true: 2, false: 1}[tc.holdStat]; tableCalls.Load() != want {
				t.Fatalf("table calls after joined worker = %d, want %d", tableCalls.Load(), want)
			}
		})
	}
}

func TestNFSProbeResolvedOutcomesRemainAuthoritative(t *testing.T) {
	tests := []struct {
		name        string
		statErr     error
		mounted     bool
		tableErr    error
		want        string
		wantHealthy bool
		wantTable   bool
	}{
		{name: "missing stat", mounted: true, statErr: os.ErrNotExist, want: nfsMsgNotMounted, wantTable: true},
		{name: "stat error", mounted: true, statErr: errors.New("io"), want: "stale: io", wantTable: true},
		{name: "table error", tableErr: errors.New("query"), want: "stale: mount table unreadable: query", wantTable: true},
		{name: "table error, no mount point", tableErr: errors.New("query"), statErr: os.ErrNotExist, want: nfsMsgNotMounted, wantTable: true},
		{name: "absent mount", want: nfsMsgNotMounted, wantTable: true},
		{name: "healthy", mounted: true, want: "ok", wantHealthy: true, wantTable: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			m := New(Config{NFSMountPoint: "/owned/probe"})
			var called atomic.Bool
			status, workerDone := m.checkNFSWithProbe(nfsProbeDeps{
				stat: func(string) (os.FileInfo, error) { return nil, tc.statErr },
				mountTable: func(string, time.Duration) (bool, error) {
					called.Store(true)
					return tc.mounted, tc.tableErr
				},
			}, time.Second)
			<-workerDone
			if status.Healthy != tc.wantHealthy || status.Message != tc.want || called.Load() != tc.wantTable {
				t.Fatalf("resolved status = %#v, table called=%v; want healthy=%v message=%q table=%v",
					status, called.Load(), tc.wantHealthy, tc.want, tc.wantTable)
			}
		})
	}
}

func TestNFSProbeBusySuppressionStillCoversTableTimeout(t *testing.T) {
	m := New(Config{NFSMountPoint: "/owned/probe"})
	m.SetDrainProbe(func() (int64, time.Duration) { return 1, 0 })
	entered, release := make(chan struct{}), make(chan struct{})
	status, workerDone := m.checkNFSWithProbe(nfsProbeDeps{
		stat: func(string) (os.FileInfo, error) { return nil, nil },
		mountTable: func(string, time.Duration) (bool, error) {
			close(entered)
			<-release
			return false, errors.New("resolved table error after timeout")
		},
	}, 200*time.Millisecond)
	select {
	case <-entered:
	default:
		close(release)
		<-workerDone
		t.Fatal("table phase not entered")
	}
	close(release)
	<-workerDone
	if !status.Healthy || status.Message != "busy (heavy ingest)" {
		t.Fatalf("busy timeout status changed: %#v", status)
	}
}

// An unmount that waits for a WRITE: the mount has left the list, and a stat of the
// mount point hangs until the unmount ends. The list decides, before and after.
func TestAnUnmountUnderWayIsNotAVolumeThatDoesNotAnswer(t *testing.T) {
	for name, listed := range map[string][]bool{
		"it began before the look":   {false},
		"it began during the stat":   {true, false},
		"during the stat of a drain": {true, false},
	} {
		t.Run(name, func(t *testing.T) {
			m := New(Config{NFSMountPoint: "/owned/probe"})
			if name == "during the stat of a drain" {
				m.SetDrainProbe(func() (int64, time.Duration) { return 1, 0 })
			}
			release := make(chan struct{})
			var looks atomic.Int32
			st, done := m.checkNFSWithProbe(nfsProbeDeps{
				stat:       func(string) (os.FileInfo, error) { <-release; return nil, nil },
				mountTable: func(string, time.Duration) (bool, error) { return listed[looks.Add(1)-1], nil },
			}, 50*time.Millisecond)
			close(release)
			<-done
			if st.Healthy || st.Message != nfsMsgNotMounted || st.nfsWentSilent != (len(listed) == 2) {
				t.Fatalf("%+v", st)
			}
		})
	}
}
