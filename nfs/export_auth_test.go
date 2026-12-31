//go:build linux || darwin

package nfs

import (
	"bytes"
	"context"
	"slices"
	"strings"
	"testing"

	nfsc "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"

	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
)

// The export offers AUTH_SYS first, so that a client which chooses by the list names the
// user of each request. JM_NFS_AUTH=null gives the list of before.
func TestExportOffersAuthSysFirst(t *testing.T) {
	a := pauseApp(t, true)
	h := a.srv.Handler()
	offer := func() []nfslib.AuthFlavor {
		st, _, auths := h.Mount(context.Background(), nil, nfslib.MountRequest{Dirpath: []byte(h.ExportPath())})
		if st != nfslib.MountStatusOk {
			t.Fatalf("MOUNT: %v", st)
		}
		return auths
	}
	if got := offer(); !slices.Equal(got, []nfslib.AuthFlavor{nfslib.AuthFlavorUnix, nfslib.AuthFlavorNull}) {
		t.Errorf("the export offers %v, want AUTH_SYS and then AUTH_NULL", got)
	}
	t.Setenv("JM_NFS_AUTH", "null")
	if got := offer(); !slices.Equal(got, []nfslib.AuthFlavor{nfslib.AuthFlavorNull}) {
		t.Errorf("with JM_NFS_AUTH=null the export offers %v, want AUTH_NULL alone", got)
	}
}

// A client without a credential and one with AUTH_SYS mount the same export and do the
// same work: make a file, write it, read it, set its rights, rename it, remove it. The
// server answers both alike, also for another user and for root.
func TestBothKindsOfCredentialDoTheSameWork(t *testing.T) {
	defer func() { testCred = rpc.NewAuthUnix("t", 0, 0).Auth() }()
	a := pauseApp(t, true)
	body := patternedPayload(300<<10, 3)
	for what, cred := range map[string]rpc.Auth{
		"none":           rpc.AuthNull,
		"the person":     rpc.NewAuthUnix("", 501, 20).Auth(),
		"root":           rpc.NewAuthUnix("", 0, 0).Auth(),
		"another person": rpc.NewAuthUnix("", 502, 20).Auth(),
	} {
		t.Run(what, func(t *testing.T) {
			c, err := rpc.DialTCP("tcp", a.srv.Addr(), false)
			for n := 0; err != nil && n < 50; n++ {
				c, err = rpc.DialTCP("tcp", a.srv.Addr(), false)
			}
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(c.Close)
			v, err := (&nfsc.Mount{Client: c}).Mount(a.srv.Handler().ExportPath(), cred)
			if err != nil {
				t.Fatalf("MOUNT: %v", err)
			}
			testCred = cred
			m := &macClient{t: t, v: v, dirs: map[string][]byte{}}
			if !m.save("/a.txt", body) {
				t.Fatal(m.log)
			}
			st, fh := m.lookup("/a.txt")
			if st != stOK {
				t.Fatal(m.log)
			}
			if st, _ := m.call("ACCESS", &struct {
				rpc.Header
				FH     []byte
				Access uint32
			}{hdr(nfsc.NFSProc3Access), fh, 0x3f}); st != stOK {
				t.Fatalf("ACCESS: %d", st)
			}
			if _, err := v.SetAttr(fh, nfsc.Sattr3{Mode: nfsc.SetMode{SetIt: true, Mode: 0o600}}); err != nil {
				t.Fatalf("SETATTR of the rights: %v", err)
			}
			if !m.rename("/a.txt", "/b.txt") {
				t.Fatal(m.log)
			}
			a.holds(m, what, "/b.txt", body, false)
			for _, e := range a.spool.index.Snapshot() {
				silentFor(e, early)
			}
			a.allSent(map[string][]byte{"b.txt": body})
			if got, _ := a.serverFile("b.txt"); !bytes.Equal(got, body) {
				t.Errorf("the server has %d bytes of the file", len(got))
			}
			// Retry NFS3ERR_JUKEBOX via m.remove in case settleAttr from the
			// SETATTR above still holds b.txt in h.namespace right after drain.
			if st := m.remove("/b.txt"); st != stOK {
				t.Fatalf("REMOVE: %d\n%s", st, strings.Join(m.log, "\n"))
			}
			a.allSent(map[string][]byte{})
		})
	}
}
