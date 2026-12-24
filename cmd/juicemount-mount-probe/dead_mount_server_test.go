package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path"
	"testing"

	"github.com/go-git/go-billy/v5"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/nfs"
	"github.com/lelanddutcher/juicemount/internal/nfs/helpers"
	"github.com/lelanddutcher/juicemount/internal/nfs/helpers/memfs"
	nfsc "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"
)

// The NFS server of the test on the real kernel: this test program, started
// again with deadServerEnv.
const deadServerEnv = "JM_DEAD_MOUNT_SERVER"

// notHere is a file that is not on this Mac while the server is away.
const notHere = "not-here"

type offlineFS struct{ billy.Filesystem }

func (f offlineFS) Lstat(name string) (os.FileInfo, error) {
	if path.Base(name) == notHere {
		return nil, pin.ErrOfflineNotAvailable
	}
	return f.Filesystem.Lstat(name)
}

func init() {
	if os.Getenv(deadServerEnv) == "" {
		return
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err == nil {
		fmt.Println(listener.Addr().(*net.TCPAddr).Port)
		err = serveDeadVolume(listener)
	}
	fmt.Println("error", err)
	os.Exit(1)
}

func serveDeadVolume(l net.Listener) error {
	volume := memfs.New() // it has no top folder before its first file
	f, err := volume.Create("before")
	if err == nil {
		err = f.Close()
	}
	if err != nil {
		return err
	}
	handler := helpers.NewCachingHandler(helpers.NewNullAuthHandler(offlineFS{volume}), 1024)
	return (&nfs.Server{Handler: handler, Context: context.Background()}).Serve(l)
}

// The answers that the test on the real kernel (dead_mount_darwin_test.go) needs.
func TestTheServerOfTheDeadVolume(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	go serveDeadVolume(l)
	c, err := rpc.DialTCP("tcp", l.Addr().String(), false)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	volume, err := (&nfsc.Mount{Client: c}).Mount("/", rpc.AuthNull)
	if err != nil {
		t.Fatal(err)
	}
	if top, err := volume.Getattr("/"); err != nil || !top.IsDir() {
		t.Fatalf("the top folder: %+v %v", top, err)
	}
	if _, _, err := volume.Lookup("/before"); err != nil {
		t.Fatal(err)
	}
	var answer *nfsc.Error
	if _, _, err := volume.Lookup("/" + notHere); !errors.As(err, &answer) || answer.ErrorNum != uint32(nfs.NFSStatusNXIO) {
		t.Fatalf("a file that is not here: %v, want NFS3ERR_NXIO", err)
	}
	if _, _, err := volume.Lookup("/late"); !os.IsNotExist(err) {
		t.Fatalf("a file that does not exist: %v", err)
	}
}
