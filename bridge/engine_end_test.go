//go:build !serviceclient

package main

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/health"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/servicecontrol"
	"github.com/lelanddutcher/juicemount/internal/version"
	"github.com/lelanddutcher/juicemount/metadata"
	jmnfs "github.com/lelanddutcher/juicemount/nfs"
)

// hangingJuiceFS is a volume at the level fuse with one upload that hangs in
// JuiceFS until JuiceFS ends. macOS has let the volume go.
type hangingJuiceFS struct {
	stops   []bool // each stop of JuiceFS, and whether it was one without waiting
	ended   chan struct{}
	uploads int
	left    func() []*metadata.SpoolRow
	result  func(try int) health.FUSEStopResult
}

func newHangingJuiceFS(t *testing.T, away bool, uploadTime time.Duration, attach ...func(*jmnfs.SpoolStore, *jmnfs.Drainer, *metadata.Store)) *hangingJuiceFS {
	t.Helper()
	j := &hangingJuiceFS{ended: make(chan struct{})}
	oldStop, oldAway, oldTime, oldEnd := stopManagedFUSE, serverAway, engineUploadTime, engineAfterEnd
	spool, drainer, store := shutdownTestDrainerAndStore(t)
	save := func(name string) {
		entry, err := spool.OpenWrite(name)
		if err == nil {
			_, err = entry.WriteAt([]byte("frames"), 0)
		}
		if err == nil {
			err = entry.Close()
		}
		if err != nil {
			t.Error(err)
		}
	}
	save("/big.mov")
	for _, f := range attach {
		f(spool, drainer, store)
	}
	began := make(chan struct{})
	drainer.SetOnDrainCommit(func(item metadata.DrainCommitItem) (metadata.DrainCommitResult, error) {
		if j.uploads++; j.uploads == 1 {
			close(began)
			<-j.ended
		}
		return metadata.DrainCommitResult{SpoolID: item.SpoolID, Done: false}, nil
	})
	manager := health.NewFUSEManager(health.FUSEConfig{MountPoint: t.TempDir(), JuiceFSBin: "/unused-fixture-binary"})
	publishShutdownTestDrainer(t, spool, drainer, nil)
	globalMu.Lock()
	oldFUSE, oldPath := globalFUSE, globalFUSEPath
	globalFUSE = manager
	globalMu.Unlock()
	serverAway = func() bool { return away }
	engineUploadTime, engineAfterEnd = uploadTime, 2*time.Second
	stopManagedFUSE = func(m *health.FUSEManager) health.FUSEStopResult {
		if m.EndNow() != pin.FUSEIdentityEnding() {
			t.Errorf("without waiting=%v, but the gate of the mount is closed=%v", m.EndNow(), pin.FUSEIdentityEnding())
		}
		j.stops = append(j.stops, m.EndNow())
		if len(j.stops) == 1 {
			save("/late.mov") // no upload may begin with a JuiceFS that ends
			time.Sleep(100 * time.Millisecond)
		}
		if j.result != nil {
			if r := j.result(len(j.stops)); !r.Complete() {
				return r
			}
		}
		close(j.ended)
		return health.FUSEStopResult{State: health.FUSEStopped}
	}
	j.left = func() []*metadata.SpoolRow {
		rows, err := spool.Meta().ListAll()
		if err != nil {
			t.Fatal(err)
		}
		return rows
	}
	t.Cleanup(func() {
		select {
		case <-j.ended:
		default:
			close(j.ended)
		}
		stopManagedFUSE, serverAway, engineUploadTime, engineAfterEnd = oldStop, oldAway, oldTime, oldEnd
		globalMu.Lock()
		globalFUSE, globalFUSEPath = oldFUSE, oldPath
		globalMu.Unlock()
	})
	drainer.Start()
	select {
	case <-began:
	case <-time.After(5 * time.Second):
		t.Fatal("no upload began")
	}
	return j
}

// joined is the part of a Quit after macOS has let the volume go.
func (j *hangingJuiceFS) joined() bool {
	globalMu.Lock()
	e := &engineEnd{fuse: globalFUSE, owner: globalOwner}
	globalMu.Unlock()
	return e.joinServer(quiesceServerThen) && e.end()
}

// A big file is being uploaded, and the link is cut. The first Quit ends
// everything, and the save stays for the next start.
func TestQuitDuringAnUploadThatHangsInJuiceFS(t *testing.T) {
	j := newHangingJuiceFS(t, true, 30*time.Second)
	start := time.Now()
	if !j.joined() || time.Since(start) > 3*time.Second {
		t.Fatalf("refused, or late: %v", time.Since(start))
	}
	if !slices.Equal(j.stops, []bool{true}) || j.uploads != 1 {
		t.Fatalf("stops of JuiceFS %v, uploads %d", j.stops, j.uploads)
	}
	if rows := j.left(); len(rows) != 2 || rows[0].DrainState == metadata.DrainDone || rows[0].DrainAttempts != 0 {
		t.Fatalf("the save must wait for the next start: %+v", rows)
	}
	globalMu.Lock()
	left := globalFUSE != nil
	globalMu.Unlock()
	if left {
		t.Fatal("a later try would end JuiceFS again")
	}
}

// With the server there the upload keeps its time. JuiceFS ends after it.
func TestQuitGivesAnUploadItsTime(t *testing.T) {
	j := newHangingJuiceFS(t, false, 30*time.Second)
	go func() {
		time.Sleep(300 * time.Millisecond)
		if len(j.stops) != 0 {
			t.Error("JuiceFS was ended under an upload that goes on")
		}
		j.ended <- struct{}{} // the upload ends by itself
	}()
	if !j.joined() || !slices.Equal(j.stops, []bool{false}) {
		t.Fatalf("stops of JuiceFS %v", j.stops)
	}
}

// Its time is over: the volume is off, so JuiceFS must not stay behind.
func TestQuitEndsJuiceFSWhenTheUploadsHadTheirTime(t *testing.T) {
	j := newHangingJuiceFS(t, false, 200*time.Millisecond)
	if !j.joined() || !slices.Equal(j.stops, []bool{true}) || j.uploads != 1 {
		t.Fatalf("stops of JuiceFS %v, uploads %d", j.stops, j.uploads)
	}
}

// JuiceFS itself does not end. The stop goes on without waiting, but only when it
// is clear that JuiceFS is still at work.
func TestQuitDoesNotLeaveJuiceFSBehind(t *testing.T) {
	for state, want := range map[health.FUSEStopState][]bool{
		health.FUSEInFlight:         {false, true},
		health.FUSEPresent:          {false},
		health.FUSEUnknown:          {false},
		health.FUSEPermissionDenied: {false},
	} {
		t.Run(string(state), func(t *testing.T) {
			j := newHangingJuiceFS(t, false, 30*time.Second)
			j.ended <- struct{}{}
			j.result = func(try int) health.FUSEStopResult {
				if try == 1 {
					return health.FUSEStopResult{State: state, Detail: "test"}
				}
				return health.FUSEStopResult{State: health.FUSEStopped}
			}
			if ok := j.joined(); ok != (len(want) == 2) || !slices.Equal(j.stops, want) {
				t.Fatalf("complete=%v, stops of JuiceFS %v, want %v", ok, j.stops, want)
			}
		})
	}
}

// A call of the volume hangs in JuiceFS when macOS has let the volume go.
func TestQuitDoesNotWaitForACallThatHangs(t *testing.T) {
	oldLook, oldTime := engineCallsLook, engineCallsTime
	t.Cleanup(func() { engineCallsLook, engineCallsTime = oldLook, oldTime })
	engineCallsLook, engineCallsTime = 50*time.Millisecond, 1500*time.Millisecond
	for name, tc := range map[string]struct {
		away        bool
		least, most time.Duration
	}{"away": {true, 0, 1200 * time.Millisecond}, "answers": {false, 1500 * time.Millisecond, 5 * time.Second}} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("JM_FUSE_IDENTITY_GATE", "0") // the level direct does not ask that gate either
			j := newHangingJuiceFS(t, tc.away, 30*time.Second)
			e := &engineEnd{fuse: globalFUSE}
			start := time.Now()
			ok := e.joinCalls(func(wait time.Duration) bool {
				select {
				case <-j.ended:
					return true
				case <-time.After(wait):
					return false
				}
			})
			if took := time.Since(start); !ok || took < tc.least || took > tc.most || !slices.Equal(j.stops, []bool{true}) || j.uploads != 1 {
				t.Fatalf("%v after %v, stops of JuiceFS %v, uploads %d", ok, took, j.stops, j.uploads)
			}
		})
	}
}

// Nothing ends while a mount of the volume is there or on its way.
func TestQuitEndsNothingBelowAMount(t *testing.T) {
	j := newHangingJuiceFS(t, false, 30*time.Second)
	e := &engineEnd{fuse: globalFUSE}
	if e.joinServer(func(time.Duration, func()) bool { return false }) || len(j.stops) != 0 {
		t.Fatalf("stops of JuiceFS %v", j.stops)
	}
}

type toldOwnerManager struct {
	deniedOwnerManager
	told []bool
}

func (m *toldOwnerManager) SetEndNow(on bool) { m.told = append(m.told, on) }

// The volume owner holds JuiceFS. It hears whether the stop waits.
func TestTheOwnerIsToldNotToWaitForJuiceFS(t *testing.T) {
	o, err := newVolumeOwner(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	o.config = "selected-config"
	m := &toldOwnerManager{deniedOwnerManager: deniedOwnerManager{state: health.FUSEInFlight}}
	o.manager, o.status = m, m
	directory, err := os.MkdirTemp("", "vo-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(directory) })
	path := filepath.Join(directory, "o.sock")
	server, err := servicecontrol.Listen(path)
	if err != nil {
		t.Fatal(err)
	}
	served := make(chan error, 1)
	go func() { served <- server.Serve(o.dispatch) }()
	defer func() { _ = server.Close(); <-served }()
	f := &ownerFacade{client: &volumeOwnerClient{path: path},
		intent: volumeOwnerIntent{Instance: o.instance, Root: o.root, ConfigDigest: o.config}}
	for _, now := range []bool{false, true, false} {
		f.endNow.Store(now)
		id, _ := randomOwnerID()
		if r, err := f.stop(id); err == nil || r.OperationState != "error" {
			t.Fatalf("%+v %v", r, err)
		}
	}
	if !slices.Equal(m.told, []bool{false, true, false}) {
		t.Fatalf("the owner heard %v", m.told)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, ints := range [][]int{{0}, {2}, {1, 1}} {
		id, _ := randomOwnerID()
		r, err := servicecontrol.Call(ctx, path, servicecontrol.Request{Version: servicecontrol.ProtocolVersion,
			Build: version.Commit, Method: "stop", Strings: []string{o.instance, id, o.config}, Ints: ints})
		if err != nil || r.Error == "" {
			t.Fatalf("%v accepted: %+v %v", ints, r, err)
		}
	}
}

// The engine helper of the level direct hears it as well.
func TestTheHelperIsToldThatItsTimeIsOver(t *testing.T) {
	old := serverAway
	t.Cleanup(func() { serverAway = old; engineEndNow.Store(false) })
	serverAway = func() bool { return false }
	conf := directHelperConfig(func() health.FUSEConfig { return health.FUSEConfig{} }, t.TempDir(), "")
	engineEndNow.Store(true)
	if !conf.Away() {
		t.Fatal("the helper keeps its full time")
	}
}
