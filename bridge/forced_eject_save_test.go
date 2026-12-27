//go:build !serviceclient

package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	nfsc "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"

	"github.com/lelanddutcher/juicemount/health"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/mounttable"
	"github.com/lelanddutcher/juicemount/internal/unmountd/client"
	"github.com/lelanddutcher/juicemount/metadata"
	jmnfs "github.com/lelanddutcher/juicemount/nfs"
)

// saveMac is a simulated Mac whose programs save files on the volume, through the real
// NFS server, the real local copies and the real uploads into a folder (the server).
type saveMac struct {
	*deadMac
	nas     string
	spool   *jmnfs.SpoolStore
	v       *nfsc.Target
	auth    rpc.Auth
	mu      sync.Mutex  // macOS: the question comes from the file service's own goroutine
	goodbye atomic.Bool // the client has sent it
	waiting atomic.Bool // the kernel: the server does not answer
	leaving atomic.Bool // the kernel: the unmount runs
	asked   atomic.Int32
	gone    []mounttable.MountEntry
	mounted nfsMountController // the real one, while a test puts another in its place
	ended   bool
}

// macOS runs a step of the simulated Mac.
func (m *saveMac) macOS(step func()) {
	m.mu.Lock()
	defer m.mu.Unlock()
	step()
}

// byForce is Force Eject in Finder, or umount -f: no goodbye.
func (m *saveMac) byForce() { m.macOS(m.unmount) }

// wholeOld is the file that the server has.
var wholeOld, halfNew = bytes.Repeat([]byte("old take "), 300_000), bytes.Repeat([]byte("new take "), 100_000)

func newSaveMac(t *testing.T) *saveMac { t.Helper(); return newSaveMacIdle(t, "1") }

// idle: the seconds of silence that end a save.
func newSaveMacIdle(t *testing.T, idle string) *saveMac {
	t.Helper()
	t.Setenv("JM_SPOOL_SWEEP_IDLE_SEC", idle)
	// A test before this one can leave the app offline, and then nothing is uploaded.
	user, auto := pin.IsUserOffline(), pin.IsAutoOffline()
	pin.SetOffline(false)
	pin.SetAutoOffline(false, "test")
	t.Cleanup(func() { pin.SetOffline(user); pin.SetAutoOffline(auto, "test") })
	m := &saveMac{deadMac: newDeadMac(t)}
	bye, grace, look := volumeSaidGoodbye, goodbyeGrace, goodbyeLook
	volumeSaidGoodbye, goodbyeGrace, goodbyeLook = m.goodbye.Load, 300*time.Millisecond, 20*time.Millisecond
	t.Cleanup(func() { volumeSaidGoodbye, goodbyeGrace, goodbyeLook = bye, grace, look })
	// The kernel knows a mount by its number until the unmount has ended.
	askNFSState = func(_ context.Context, fsid [2]int32) (mounttable.NFSState, error) {
		list, _ := observeOwnedNFS(context.Background())
		for _, e := range list.Entries {
			if e.FSID == fsid {
				return mounttable.NFSState{Version: 1, BootID: list.BootID, FSID: fsid, Dead: m.dead[fsid], Waiting: m.waiting.Load()}, nil
			}
		}
		if m.leaving.Load() {
			return mounttable.NFSState{Version: 1, BootID: list.BootID, FSID: fsid}, nil
		}
		return mounttable.NFSState{}, errors.New("no such file or directory")
	}
	m.nas = filepath.Join(m.base, "unused")
	if err := os.MkdirAll(m.nas, 0o755); err != nil {
		t.Fatal(err)
	}
	globalMu.Lock()
	srv, store := globalServer, globalStore
	globalMu.Unlock()
	meta := metadata.NewSpoolStore(store.DB())
	store.SetSpoolStore(meta)
	spool, err := jmnfs.NewSpoolStore(filepath.Join(m.base, "spool"), 1<<30, meta)
	if err != nil {
		t.Fatal(err)
	}
	drainer, err := jmnfs.NewDrainer(spool, jmnfs.DrainerConfig{FuseRoot: m.nas, BackoffBase: 20 * time.Millisecond, PollFallback: 100 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	srv.Handler().SetVolumeAsk(func() jmnfs.VolumeState { // as Start does
		m.asked.Add(1)
		m.mu.Lock()
		defer m.mu.Unlock()
		if m.ended {
			return jmnfs.VolumeUnknown
		}
		return volumeState()
	})
	srv.Handler().SetSpool(spool, drainer)
	drainer.Start()
	m.spool = spool
	globalMu.Lock()
	globalSpool = spool
	globalMu.Unlock()
	t.Cleanup(func() {
		_ = srv.Stop()
		drainer.Stop(10 * time.Second)
		m.macOS(func() { m.ended = true }) // a question can still be on its way
		globalMu.Lock()
		globalSpool = nil
		globalMu.Unlock()
	})
	m.dial()
	return m
}

// dial is the client of a new mount.
func (m *saveMac) dial() {
	m.t.Helper()
	globalMu.Lock()
	srv := globalServer
	globalMu.Unlock()
	c, err := rpc.DialTCP("tcp", srv.Addr(), false)
	for n := 0; err != nil && n < 50; n++ { // it picks a random port, maybe one in use
		c, err = rpc.DialTCP("tcp", srv.Addr(), false)
	}
	if err != nil {
		m.t.Fatal(err)
	}
	m.t.Cleanup(c.Close)
	m.auth = rpc.NewAuthUnix("t", 0, 0).Auth()
	if m.v, err = (&nfsc.Mount{Client: c}).Mount(srv.ExportPath(), m.auth); err != nil {
		m.t.Fatal(err)
	}
}

func (m *saveMac) send(proc uint32, args func(rpc.Header) any) uint32 {
	m.t.Helper()
	h := rpc.Header{Rpcvers: 2, Prog: nfsc.Nfs3Prog, Vers: nfsc.Nfs3Vers, Proc: proc, Cred: m.auth, Verf: rpc.AuthNull}
	for end := time.Now().Add(20 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		r, err := m.v.Call(args(h))
		if err != nil {
			m.t.Fatal(err)
		}
		var status uint32
		if err := binary.Read(r.(io.Reader), binary.BigEndian, &status); err != nil {
			m.t.Fatal(err)
		}
		if status != 10008 || time.Now().After(end) { // "try later"
			return status
		}
	}
}

func (m *saveMac) write(fh, body []byte, off int) uint32 {
	m.t.Helper()
	return m.send(nfsc.NFSProc3Write, func(h rpc.Header) any {
		return &struct {
			rpc.Header
			FH            []byte
			Offset        uint64
			Count, Stable uint32
			Data          []byte
		}{h, fh, uint64(off), uint32(len(body)), 0, body}
	})
}

func (m *saveMac) commit(fh []byte) {
	m.t.Helper()
	if st := m.send(nfsc.NFSProc3Commit, func(h rpc.Header) any {
		return &struct {
			rpc.Header
			FH     []byte
			Offset uint64
			Count  uint32
		}{h, fh, 0, 0}
	}); st != 0 {
		m.t.Fatalf("COMMIT: %d", st)
	}
}

// tryLater sends a call again while the server answers "try later", as macOS does. This
// client reports that answer as os.ErrInvalid.
func (m *saveMac) tryLater(call func() error) {
	m.t.Helper()
	for end := time.Now().Add(20 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		err := call()
		if err == nil {
			return
		}
		if !errors.Is(err, os.ErrInvalid) || time.Now().After(end) {
			m.t.Fatal(err)
		}
	}
}

// file makes a new file with body. sent: it is on the server.
func (m *saveMac) file(name string, body []byte, sent bool) []byte {
	m.t.Helper()
	m.tryLater(func() error { _, err := m.v.OpenFile("/"+name, 0o644); return err })
	_, fh, err := m.v.Lookup("/" + name)
	if err != nil {
		m.t.Fatal(err)
	}
	for off := 0; off < len(body); off += 256 << 10 {
		if st := m.write(fh, body[off:min(off+256<<10, len(body))], off); st != 0 {
			m.t.Fatalf("WRITE: %d", st)
		}
	}
	if sent {
		m.until("the file is on the server", func() bool { return bytes.Equal(m.server(name), body) && m.open() == 0 })
	}
	return fh
}

// over starts to write the file of the server again, and stops in the middle.
func (m *saveMac) over(name string) []byte {
	m.t.Helper()
	m.file(name, wholeOld, true)
	return m.again(name, halfNew)
}

func (m *saveMac) again(name string, body []byte) []byte {
	m.t.Helper()
	_, fh, err := m.v.Lookup("/" + name)
	if err != nil {
		m.t.Fatal(err)
	}
	m.tryLater(func() error {
		_, err := m.v.SetAttr(fh, nfsc.Sattr3{Size: nfsc.SetSize{SetIt: true}})
		return err
	})
	if st := m.write(fh, body, 0); st != 0 {
		m.t.Fatalf("WRITE: %d", st)
	}
	return fh
}

func (m *saveMac) server(name string) []byte {
	body, _ := os.ReadFile(filepath.Join(m.nas, name))
	return body
}

// open counts the saves that are open or wait for their upload.
func (m *saveMac) open() (n int) {
	m.t.Helper()
	if err := globalStore.DB().QueryRow(`SELECT count(*) FROM spool_entries WHERE drain_state NOT IN ('done', 'failed')`).Scan(&n); err != nil {
		m.t.Fatal(err)
	}
	return n
}

func (m *saveMac) until(what string, ok func() bool) {
	m.t.Helper()
	for end := time.Now().Add(15 * time.Second); !ok(); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(end) {
			m.t.Fatalf("not in time: %s", what)
		}
	}
}

// oldStays: the server keeps the whole old file, and the half save is in the list.
func (m *saveMac) oldStays(name string) {
	m.t.Helper()
	m.until("the save is over", func() bool { return m.open() == 0 })
	if got := m.server(name); !bytes.Equal(got, wholeOld) {
		m.t.Errorf("the server's %s has %d bytes, want the old %d", name, len(got), len(wholeOld))
	}
	saves, err := m.spool.FailedSaves()
	if err != nil || len(saves) != 1 || saves[0].Kind != jmnfs.FailedKept || saves[0].Path != name || saves[0].Size != int64(len(halfNew)) {
		m.t.Errorf("the list has %+v, %v", saves, err)
	}
}

// Force Eject in Finder and `umount -f`: nobody tells the service.
func TestAForcedEjectLeavesNoHalfFile(t *testing.T) {
	m := newSaveMac(t)
	m.over("clip.mov")
	m.byForce()
	m.oldStays("clip.mov")
}

// The service stood still until macOS gave the mount up. The monitor replaces it.
func TestADeadVolumeLeavesNoHalfFile(t *testing.T) {
	m := newSaveMac(t)
	m.over("clip.mov")
	m.macOS(func() {
		if err := m.recover.Replace(context.Background(), m.giveUp()); err != nil {
			t.Error(err)
		}
	})
	m.oldStays("clip.mov")
}

func (m *saveMac) stop() {
	m.t.Helper()
	if !stopOwnedNFSMount(m.cfg.MountPoint) {
		m.t.Error("not stopped")
	}
}

// ejectNow is the eject of the Quit panel.
func (m *saveMac) ejectNow() {
	m.t.Helper()
	if code, body := doEjectNowPhase(m.t, "start"); code != http.StatusOK {
		m.t.Errorf("eject-now: %d %v", code, body)
	}
}

// It is dead, and nobody has replaced it yet: the silence of five minutes is older than
// anything the service has seen since. Its file is closed by now, with an error, so an
// ordinary unmount of our own finds nothing open, and proves nothing.
func TestAStopOfADeadVolumeLeavesNoHalfFile(t *testing.T) {
	for name, leave := range map[string]func(*saveMac){
		"the silence":         func(*saveMac) {},
		"a Stop":              (*saveMac).stop,
		"the app's own eject": (*saveMac).ejectNow,
		"a Stop while macOS does not answer": func(m *saveMac) {
			ask := askNFSState
			defer func() { askNFSState = ask }()
			askNFSState = func(context.Context, [2]int32) (mounttable.NFSState, error) {
				return mounttable.NFSState{}, context.DeadlineExceeded
			}
			m.stop()
		},
	} {
		t.Run(name, func(t *testing.T) {
			useFakeServiceHelper(t, &fakeServiceHelper{})
			m := newSaveMac(t)
			m.over("clip.mov")
			m.macOS(func() { m.giveUp(); leave(m) })
			m.oldStays("clip.mov")
		})
	}
}

// Each way in which a volume leaves in the middle of a save, or right after one, and what
// follows before the silence has lasted long enough.
func TestHowTheVolumeLeftDecidesAboutASave(t *testing.T) {
	mountAgain := func(m *saveMac) {
		m.macOS(func() {
			if err := m.mountNow(); err != nil {
				m.t.Error(err)
			}
		})
	}
	for name, c := range map[string]struct {
		after func(*saveMac)
		whole bool // the save goes up
	}{
		"an ordinary eject": {func(m *saveMac) { m.macOS(func() { m.unmount(); m.goodbye.Store(true) }) }, true},
		"its goodbye comes late": {func(m *saveMac) {
			before := m.asked.Load()
			m.byForce()
			m.until("the question", func() bool { return m.asked.Load() > before })
			time.Sleep(60 * time.Millisecond)
			m.goodbye.Store(true)
		}, true},
		"an ordinary eject, then Mount Now": {func(m *saveMac) {
			m.macOS(func() { m.unmount(); m.goodbye.Store(true) })
			mountAgain(m)
		}, true},
		"an ordinary eject, then Stop": {func(m *saveMac) {
			m.macOS(func() { m.unmount(); m.goodbye.Store(true); stopOwnedNFSMount(m.cfg.MountPoint) })
		}, true},
		"an ordinary eject, then Stop before the goodbye is read": {func(m *saveMac) {
			time.AfterFunc(100*time.Millisecond, func() { m.goodbye.Store(true) })
			m.macOS(func() { m.unmount(); stopOwnedNFSMount(m.cfg.MountPoint) })
		}, true},
		"the volume stays":      {func(*saveMac) {}, true},
		"Stop":                  {func(m *saveMac) { m.macOS(m.stop) }, true},
		"the app's own eject":   {func(m *saveMac) { m.macOS(m.ejectNow) }, true},
		"force, then Stop":      {func(m *saveMac) { m.byForce(); m.macOS(m.stop) }, false},
		"force, then Mount Now": {func(m *saveMac) { m.byForce(); mountAgain(m) }, false},
	} {
		t.Run(name, func(t *testing.T) {
			useFakeServiceHelper(t, &fakeServiceHelper{})
			m := newSaveMac(t)
			m.over("clip.mov")
			c.after(m)
			if !c.whole {
				m.oldStays("clip.mov")
				return
			}
			m.until("the save is on the server", func() bool { return m.open() == 0 && bytes.Equal(m.server("clip.mov"), halfNew) })
			if saves, err := m.spool.FailedSaves(); err != nil || len(saves) != 0 {
				t.Errorf("the list has %+v, %v", saves, err)
			}
		})
	}
}

// A second mount of the export, made by hand, is unmounted, and its goodbye looks like ours.
// Then ours goes away, by force or by an ordinary eject.
func TestTheGoodbyeOfAnotherMountIsNotOurs(t *testing.T) {
	for name, force := range map[string]bool{"force": true, "an ordinary eject": false} {
		t.Run(name, func(t *testing.T) {
			m := newSaveMac(t)
			mon := health.New(health.Config{})
			globalMu.Lock()
			was := globalMonitor
			globalMonitor = mon
			globalMu.Unlock()
			check := goodbyeCheck
			volumeSaidGoodbye, goodbyeCheck = mon.NFSSaidGoodbye, 50*time.Millisecond
			t.Cleanup(func() {
				time.Sleep(4 * goodbyeCheck) // a look can still be on its way
				goodbyeCheck = check
				globalMu.Lock()
				globalMonitor = was
				globalMu.Unlock()
			})
			mon.NoteNFSMounted()
			m.over("clip.mov")
			noteNFSGoodbye()
			m.until("it is forgotten", func() bool { return !mon.NFSSaidGoodbye() })
			m.macOS(func() {
				m.unmount()
				if !force {
					noteNFSGoodbye()
				}
			})
			if force {
				m.oldStays("clip.mov")
				return
			}
			m.until("the save is on the server", func() bool { return m.open() == 0 && bytes.Equal(m.server("clip.mov"), halfNew) })
		})
	}
}

// Mount Now while the volume is there does not disturb a save.
func TestMountNowInTheMiddleOfASave(t *testing.T) {
	m := newSaveMac(t)
	fh := m.over("clip.mov")
	m.macOS(func() {
		if err := m.mountNow(); err == nil {
			t.Error("a second mount over a living one")
		}
	})
	if st := m.write(fh, halfNew, len(halfNew)); st != 0 {
		t.Fatalf("the save cannot go on: %d", st)
	}
	whole := append(bytes.Clone(halfNew), halfNew...)
	m.until("the whole save is on the server", func() bool { return m.open() == 0 && bytes.Equal(m.server("clip.mov"), whole) })
}

// While nobody can say it, the save waits, and it goes on when somebody can.
func TestASaveWaitsUntilMacOSSays(t *testing.T) {
	for name, c := range map[string]struct{ from, to func(*saveMac) }{
		"the server seems silent": {func(m *saveMac) { m.waiting.Store(true) }, func(m *saveMac) { m.waiting.Store(false) }},
		"the list cannot be read": {func(m *saveMac) { m.macOS(func() { m.boot++ }) }, func(m *saveMac) { m.macOS(func() { m.boot-- }) }},
		"an unmount that macOS refuses at last": {
			func(m *saveMac) { m.leaving.Store(true); m.macOS(func() { m.gone, m.mounts = m.mounts, nil }) },
			func(m *saveMac) { m.macOS(func() { m.mounts = m.gone }); m.leaving.Store(false) }},
	} {
		t.Run(name, func(t *testing.T) {
			m := newSaveMac(t)
			m.over("clip.mov")
			c.from(m)
			before := m.asked.Load()
			m.until("it is asked twice", func() bool { return m.asked.Load() >= before+2 })
			if m.open() != 1 || !bytes.Equal(m.server("clip.mov"), wholeOld) {
				t.Fatal("the save did not wait")
			}
			c.to(m)
			m.until("the save is on the server", func() bool { return m.open() == 0 && bytes.Equal(m.server("clip.mov"), halfNew) })
		})
	}
}

// A small new file that its program closed goes up, and costs no question: there can be
// thousands. macOS sends a COMMIT at the close.
func TestANewFileGoesUpWithoutAQuestion(t *testing.T) {
	m := newSaveMac(t)
	m.commit(m.file("new.mov", halfNew, false))
	m.byForce()
	m.until("it is on the server", func() bool { return m.open() == 0 && bytes.Equal(m.server("new.mov"), halfNew) })
	if n := m.asked.Load(); n != 0 {
		t.Errorf("%d questions", n)
	}
}

// One that its program had open is a part: it is in the list, and nobody else sees it.
func TestANewFileThatWasOpenIsSetAside(t *testing.T) {
	m := newSaveMac(t)
	m.file("new.mov", halfNew, false)
	m.byForce()
	m.until("the save is over", func() bool { return m.open() == 0 })
	if got := m.server("new.mov"); got != nil {
		t.Errorf("the server has %d bytes", len(got))
	}
	if saves, err := m.spool.FailedSaves(); err != nil || len(saves) != 1 || saves[0].Kind != jmnfs.FailedKept || saves[0].Path != "new.mov" || saves[0].Size != int64(len(halfNew)) {
		t.Errorf("the list has %+v, %v", saves, err)
	}
}

// macOS asks each program before it ejects the volume, and one that does not answer takes ten
// seconds. All that time the volume is there and the save is silent. Then the unmount writes
// out what macOS still held of the open file, and the volume is gone.
func TestAnAnnouncedEjectDoesNotEndASave(t *testing.T) {
	first, all := halfNew[:len(halfNew)/2], halfNew
	begin := func(t *testing.T) (*saveMac, []byte) {
		m := newSaveMac(t)
		fh := m.file("new.mov", first, false)
		ejectAsked(m.cfg.MountPoint)
		before := m.asked.Load()
		m.until("it is asked twice", func() bool { return m.asked.Load() >= before+2 || m.open() == 0 })
		if m.open() != 1 || m.server("new.mov") != nil {
			t.Fatal("the save did not wait")
		}
		return m, fh
	}
	t.Run("by force", func(t *testing.T) {
		m, fh := begin(t)
		if st := m.write(fh, all[len(first):], len(first)); st != 0 {
			t.Fatalf("WRITE: %d", st)
		}
		m.byForce()
		m.until("the save is over", func() bool { return m.open() == 0 })
		if got := m.server("new.mov"); got != nil {
			t.Errorf("the server has %d bytes", len(got))
		}
		if saves, err := m.spool.FailedSaves(); err != nil || len(saves) != 1 || saves[0].Path != "new.mov" || saves[0].Size != int64(len(all)) {
			t.Errorf("the list has %+v, %v", saves, err)
		}
	})
	t.Run("macOS refuses it, because the file is open", func(t *testing.T) {
		m := newSaveMac(t)
		fh := m.file("new.mov", first, false)
		ejectAsked(m.cfg.MountPoint)
		m.commit(fh) // macOS writes all out before it refuses
		before := m.asked.Load()
		m.until("it is asked twice", func() bool { return m.asked.Load() >= before+2 || m.open() == 0 })
		if m.open() != 1 || m.server("new.mov") != nil {
			t.Fatal("a part of the file is on the server")
		}
		if st := m.write(fh, all[len(first):], len(first)); st != 0 {
			t.Fatalf("WRITE: %d", st)
		}
		m.commit(fh)
		m.spool.EjectOver(0)
		m.until("the whole save is on the server", func() bool { return m.open() == 0 && bytes.Equal(m.server("new.mov"), all) })
	})
	t.Run("another program objects", func(t *testing.T) {
		m, _ := begin(t)
		m.spool.EjectOver(0)
		m.until("the save is on the server", func() bool { return m.open() == 0 && bytes.Equal(m.server("new.mov"), first) })
	})
	t.Run("the volume was mounted again", func(t *testing.T) {
		m, _ := begin(t)
		tellVolumeMounted()
		m.until("the save is on the server", func() bool { return m.open() == 0 && bytes.Equal(m.server("new.mov"), first) })
	})
}

// WRITEs of the mount before can still wait in the socket when its save is set aside. They
// must not go into the server's file. On the next mount the file is free again.
func TestALateWriteOfACutSaveGoesNowhere(t *testing.T) {
	m := newSaveMac(t)
	fh := m.over("clip.mov")
	m.byForce()
	m.oldStays("clip.mov")
	if st := m.write(fh, []byte("late"), len(halfNew)); st != 70 { // NFS3ERR_STALE
		t.Errorf("the late WRITE: %d", st)
	}
	time.Sleep(300 * time.Millisecond)
	m.oldStays("clip.mov")
	m.macOS(func() {
		if err := m.mountNow(); err != nil {
			t.Fatal(err)
		}
	})
	m.dial()
	_, fh, err := m.v.Lookup("/clip.mov")
	if err != nil {
		t.Fatal(err)
	}
	if st := m.write(fh, []byte("OLD"), 0); st != 0 {
		t.Errorf("a change of a part of the file after Mount Now: %d", st)
	}
	m.again("clip.mov", wholeOld[:len(halfNew)])
	m.until("the next save is on the server", func() bool { return m.open() == 0 && bytes.Equal(m.server("clip.mov"), wholeOld[:len(halfNew)]) })
}

// The monitor has seen that the volume is gone. A save is judged then, also one that the
// silence would end later, or never.
func TestTheMonitorsEjectJudgesTheSaves(t *testing.T) {
	m := newSaveMacIdle(t, "5")
	m.over("clip.mov")
	began := time.Now()
	m.byForce()
	volumeEjection{globalMountFlights}.Eject("")
	m.oldStays("clip.mov")
	if took := time.Since(began); took > 4*time.Second {
		t.Errorf("after %v", took)
	}
}

// What one look says.
func TestOneLookAtTheVolume(t *testing.T) {
	m := newSaveMac(t)
	there := m.mounts
	set := func(change func()) { globalMu.Lock(); defer globalMu.Unlock(); change() }
	c, flights := globalNFSController, globalMountFlights
	for _, tc := range []struct {
		name string
		do   func()
		want jmnfs.VolumeState
		gone bool
	}{
		{"mounted", func() {}, jmnfs.VolumeThere, false},
		{"gone", func() { m.mounts = nil }, jmnfs.VolumeUnknown, true},
		{"gone in a Stop", func() { m.mounts = nil; set(func() { globalStopPending = true }) }, jmnfs.VolumeUnknown, false},
		{"gone in a mount attempt", func() { m.mounts = nil; flights.begin() }, jmnfs.VolumeUnknown, false},
		{"another boot", func() { m.boot++ }, jmnfs.VolumeUnknown, false},
		{"mounted by hand", func() { set(func() { globalNFSController = nil }) }, jmnfs.VolumeThere, false},
		{"by hand, and gone", func() { m.mounts = nil; set(func() { globalNFSController = nil }) }, jmnfs.VolumeUnknown, true},
	} {
		tc.do()
		if state, gone := lookAtVolume(); state != tc.want || gone != tc.gone {
			t.Errorf("%s: %v, gone %v", tc.name, state, gone)
		}
		m.mounts, m.boot = there, 1
		set(func() { globalStopPending, globalNFSController = false, c })
		if flights.busy() {
			flights.end()
		}
	}
}

func nfsController() nfsMountController {
	globalMu.Lock()
	defer globalMu.Unlock()
	return globalNFSController
}

// quiet waits three times the silence that ends a save here, and reports what the server has
// of new.mov then, and how many saves are open.
func (m *saveMac) quiet() ([]byte, int) {
	for end := time.Now().Add(3 * time.Second); time.Now().Before(end) && m.open() == 1; {
		time.Sleep(20 * time.Millisecond)
	}
	if m.open() == 0 {
		time.Sleep(200 * time.Millisecond)
	}
	return m.server("new.mov"), m.open()
}

// Eject and Quit in the app's menu, and Stop, unmount through the helper. macOS announces
// nothing then, but does the same as for Finder at each try: it writes out each open file and
// sends its COMMIT before it says that the volume is busy.
func TestTheAppsOwnEjectOfAnOpenNewFile(t *testing.T) {
	first := halfNew[:len(halfNew)/2]
	begin := func(t *testing.T, idle string) (*saveMac, *time.Time) {
		m := newSaveMacIdle(t, idle)
		fh := m.file("new.mov", first, false) // its program has it open, and pauses
		m.mounted = nfsController()
		useFakeServiceHelper(t, &fakeServiceHelper{})
		now := fakeEjectClock(t)
		ctl := &helperNFSCustody{fakeNFSCustody: fakeNFSCustody{path: m.cfg.MountPoint}, ordinaryErr: client.ErrPending, out: client.Outcome{State: "BACKOFF"}}
		ctl.onOrdinary = func() { m.commit(fh) } // the kernel, inside each ordinary unmount that it refuses
		publishNFSController(t, ctl)
		if code, body := doEjectNowPhase(t, "start"); code != http.StatusAccepted {
			t.Fatalf("start: %d %v", code, body)
		}
		return m, now
	}
	t.Run("while the panel counts its 30 s", func(t *testing.T) {
		m, _ := begin(t, "1")
		if got, open := m.quiet(); open != 1 || got != nil {
			t.Fatalf("the volume is still there, the program has the file open, and the server has %d of %d bytes as a finished file; %d saves are open", len(got), len(halfNew), open)
		}
	})
	t.Run("the user takes it back", func(t *testing.T) {
		m, _ := begin(t, "1")
		if code, body := doEjectNow(t, http.MethodDelete, true); code != http.StatusOK {
			t.Fatalf("withdraw: %d %v", code, body)
		}
		publishNFSController(t, m.mounted) // the volume is there
		if got, open := m.quiet(); open != 1 || got != nil {
			t.Fatalf("the last try was a moment ago, and the server has %d of %d bytes; %d saves are open", len(got), len(halfNew), open)
		}
		m.spool.EjectOver(0)
		m.until("the save is on the server", func() bool { return m.open() == 0 && bytes.Equal(m.server("new.mov"), first) })
	})
	t.Run("then by force", func(t *testing.T) {
		m, now := begin(t, "30")
		*now = now.Add(31 * time.Second)
		if code, body := doEjectNowPhase(t, "escalate"); code != http.StatusOK {
			t.Fatalf("escalate: %d %v", code, body)
		}
		m.until("the save is over", func() bool { return m.open() == 0 })
		saves, err := m.spool.FailedSaves()
		if got := m.server("new.mov"); got != nil || err != nil || len(saves) != 1 {
			t.Fatalf("after the forced eject the server has %d of %d bytes as a finished file, and the list has %d saves (%v)", len(got), len(halfNew), len(saves), err)
		}
	})
}

// The panel asks for its eject again, or takes it back. An app that died does neither, and
// the helper would try the unmount every 30 s for ever.
func TestAnEjectThatNobodyAsksForIsTakenBack(t *testing.T) {
	f, o, w := ejectNowFloor, ejectNowOrdinaryWait, ejectNowWait
	ejectNowFloor, ejectNowOrdinaryWait, ejectNowWait = 200*time.Millisecond, 200*time.Millisecond, 200*time.Millisecond
	t.Cleanup(func() { ejectNowFloor, ejectNowOrdinaryWait, ejectNowWait = f, o, w })
	for what, tc := range map[string]struct {
		next func(*testing.T, *helperNFSCustody) // what comes after the first request, some moments later
		back int                                 // how often the service itself takes the eject back
	}{
		"the app died": {next: func(*testing.T, *helperNFSCustody) {}, back: 1},
		"the user cancels": {next: func(t *testing.T, _ *helperNFSCustody) {
			if code, body := doEjectNow(t, http.MethodDelete, true); code != http.StatusOK {
				t.Errorf("withdraw: %d %v", code, body)
			}
		}},
		"the cancel did not get through": {next: func(t *testing.T, c *helperNFSCustody) {
			c.withdrawErr = errors.New("no answer from the helper")
			if code, body := doEjectNow(t, http.MethodDelete, true); code != http.StatusBadGateway {
				t.Errorf("withdraw: %d %v", code, body)
			}
		}, back: 1},
		"the programs close their files": {next: func(t *testing.T, c *helperNFSCustody) {
			c.ordinaryErr = nil
			if code, body := doEjectNowPhase(t, "escalate"); code != http.StatusOK {
				t.Errorf("escalate: %d %v", code, body)
			}
		}},
	} {
		t.Run(what, func(t *testing.T) {
			m := newSaveMacIdle(t, "30")
			m.mounted = nfsController()
			useFakeServiceHelper(t, &fakeServiceHelper{})
			fakeEjectClock(t)
			ctl := &helperNFSCustody{fakeNFSCustody: fakeNFSCustody{path: m.cfg.MountPoint}, ordinaryErr: client.ErrPending, out: client.Outcome{State: "BACKOFF"}}
			publishNFSController(t, ctl)
			begun := time.Now()
			for range 2 { // the second request gives the eject its whole time again
				if code, body := doEjectNowPhase(t, "start"); code != http.StatusAccepted {
					t.Fatalf("start: %d %v", code, body)
				}
				time.Sleep(400 * time.Millisecond)
			}
			back := func() int { ctl.mu.Lock(); defer ctl.mu.Unlock(); return ctl.cancels }
			if n, after := back(), time.Since(begun); n != 0 && after < 900*time.Millisecond {
				t.Errorf("taken back %d times after %v, before its time", n, after)
			}
			tc.next(t, ctl)
			time.Sleep(700 * time.Millisecond)
			if n := back(); n != tc.back {
				t.Errorf("the service took the eject back %d times, want %d", n, tc.back)
			}
			ejectNowLeft.mu.Lock()
			if ejectNowLeft.timer != nil {
				t.Error("the service still waits for the panel")
			}
			ejectNowLeft.mu.Unlock()
			if tc.back > 0 && !m.spool.EjectUnderWay() {
				t.Error("the last try was a moment ago, and its COMMITs count already")
			}
		})
	}
}

// A Stop that the volume refuses.
func TestARefusedStopLeavesNoHalfFile(t *testing.T) {
	m := newSaveMac(t)
	fh := m.file("new.mov", halfNew[:len(halfNew)/2], false)
	m.mounted = nfsController()
	publishNFSController(t, &fakeNFSCustody{path: m.cfg.MountPoint, stop: func() error {
		m.commit(fh) // the kernel, before it refuses
		return errors.New("the volume is busy")
	}})
	if stopOwnedNFSMount(m.cfg.MountPoint) {
		t.Fatal("stopped")
	}
	publishNFSController(t, m.mounted) // the volume is there
	if got, open := m.quiet(); open != 1 || got != nil {
		t.Fatalf("the server has %d of %d bytes as a finished file; %d saves are open", len(got), len(halfNew), open)
	}
}
