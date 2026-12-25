package nfs

import (
	"net"
	"sync/atomic"
	"testing"
	"time"

	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
)

// The macOS NFS client sends UMNT when somebody unmounts the volume in the
// ordinary way. The server passes it on, and answers without a listener too.
func TestTheClientsGoodbyeIsPassedOn(t *testing.T) {
	h := NewHandler(nil, "")
	defer h.StopHandler()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	server := nfslib.NewManagedServer(h)
	go func() { _ = server.Serve(listener) }()
	conn, err := net.DialTimeout("tcp", listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	const mountProgram, mnt, umnt = 100005, 1, 3
	var heard atomic.Int32
	exportRPC(t, conn, mountProgram, umnt, []byte(h.ExportPath()))
	h.SetOnUnmounted(func() { heard.Add(1) })
	exportRPC(t, conn, mountProgram, mnt, []byte(h.ExportPath()))
	if heard.Load() != 0 {
		t.Fatal("a mount counts as an unmount")
	}
	exportRPC(t, conn, mountProgram, umnt, []byte(h.ExportPath()))
	if heard.Load() != 1 {
		t.Fatalf("heard %d of 1", heard.Load())
	}
}
