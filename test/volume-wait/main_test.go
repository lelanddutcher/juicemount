package main

import (
	"bytes"
	"io"
	"net"
	"testing"

	nfsc "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"

	nfs "github.com/lelanddutcher/juicemount/internal/nfs"
)

func dialRPC(t *testing.T, addr string) *rpc.Client {
	t.Helper()
	c, err := rpc.DialTCP("tcp", addr, false)
	for n := 0; err != nil && n < 50; n++ { // it picks a random port, maybe one in use
		c, err = rpc.DialTCP("tcp", addr, false)
	}
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// What a mount asks first, and a file: a Mac in CI is too slow a place to find out that the
// server has no root folder.
func TestTheServerCanBeMounted(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	go func() { _ = nfs.Serve(l, newHandler("none", 0, "second")) }()
	c := dialRPC(t, l.Addr().String())
	defer c.Close()
	v, err := (&nfsc.Mount{Client: c}).Mount("/mount", rpc.AuthNull)
	if err != nil {
		t.Fatal(err)
	}
	if fi, _, err := v.Lookup("/"); err != nil || !fi.IsDir() {
		t.Fatalf("the root folder: %v, %v", fi, err)
	}
	if _, err := v.FSInfo(); err != nil {
		t.Fatal(err)
	}
	w, err := v.OpenFile("held.bin", 0o644)
	if err != nil {
		t.Fatal(err)
	}
	made, _, err := v.Lookup("held.bin")
	if err != nil {
		t.Fatal(err)
	}
	body := bytes.Repeat([]byte("held"), 1000)
	if _, err := w.Write(body); err != nil {
		t.Fatal(err)
	}
	if now, _, err := v.Lookup("held.bin"); err != nil || !now.ModTime().Equal(made.ModTime()) {
		t.Fatalf("the first WRITE moved the date from %v: %v, %v", made.ModTime(), now, err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	r, err := v.Open("held.bin")
	if err != nil {
		t.Fatal(err)
	}
	if got, err := io.ReadAll(r); err != nil || !bytes.Equal(got, body) {
		t.Fatalf("%d bytes, %v", len(got), err)
	}
	if list, err := v.ReadDirPlus("/"); err != nil || len(list) == 0 {
		t.Fatalf("%d names, %v", len(list), err)
	}
}

// The CREATE of the file that waits has its answer at once, and its WRITEs do not. A CREATE
// that is told to come later holds the whole folder on macOS, and that is another question.
func TestOnlyTheWritesOfAFileWait(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	go func() { _ = nfs.Serve(l, newHandler("later", 0, "second")) }()
	c := dialRPC(t, l.Addr().String())
	defer c.Close()
	v, err := (&nfsc.Mount{Client: c}).Mount("/mount", rpc.AuthNull)
	if err != nil {
		t.Fatal(err)
	}
	w, err := v.OpenFile("held.bin", 0o644)
	if err != nil {
		t.Fatalf("the CREATE: %v", err)
	}
	if _, err := w.Write([]byte("held")); err == nil {
		t.Error("the WRITE did not have to wait")
	}
}
