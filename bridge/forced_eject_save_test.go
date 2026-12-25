//go:build !serviceclient

package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	nfsc "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"

	"github.com/lelanddutcher/juicemount/metadata"
	jmnfs "github.com/lelanddutcher/juicemount/nfs"
)

// saveMac is a simulated Mac whose programs save files on the volume, through the real
// NFS server, the real local copies and the real uploads into a folder (the server).
type saveMac struct {
	*deadMac
	nas   string
	spool *jmnfs.SpoolStore
	v     *nfsc.Target
	auth  rpc.Auth
}

// wholeOld is the file that the server has.
var wholeOld, halfNew = bytes.Repeat([]byte("old take "), 300_000), bytes.Repeat([]byte("new take "), 100_000)

func newSaveMac(t *testing.T) *saveMac {
	t.Helper()
	t.Setenv("JM_SPOOL_SWEEP_IDLE_SEC", "1")
	m := &saveMac{deadMac: newDeadMac(t)}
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
	srv.Handler().SetSpool(spool, drainer)
	drainer.Start()
	m.spool = spool
	globalMu.Lock()
	globalSpool = spool
	globalMu.Unlock()
	t.Cleanup(func() {
		_ = srv.Stop()
		drainer.Stop(10 * time.Second)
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

// file makes a new file with body. sent: it is on the server.
func (m *saveMac) file(name string, body []byte, sent bool) []byte {
	m.t.Helper()
	f, err := m.v.OpenFile("/"+name, 0o644)
	if err != nil {
		m.t.Fatal(err)
	}
	_ = f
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
	if _, err := m.v.SetAttr(fh, nfsc.Sattr3{Size: nfsc.SetSize{SetIt: true}}); err != nil {
		m.t.Fatal(err)
	}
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
	m.unmount()
	m.oldStays("clip.mov")
}

// The service stood still until macOS gave the mount up. The monitor replaces it.
func TestADeadVolumeLeavesNoHalfFile(t *testing.T) {
	m := newSaveMac(t)
	m.over("clip.mov")
	if err := m.recover.Replace(context.Background(), m.giveUp()); err != nil {
		t.Fatal(err)
	}
	m.oldStays("clip.mov")
}
