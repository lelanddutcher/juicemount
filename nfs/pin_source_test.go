package nfs

import (
	"context"
	"io"
	"testing"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/enginehost"
)

// At level direct there is no mount to read a pinned file through. The engine's
// source must give its bytes, and see every change that the mount would show.
func TestEnginePinSource(t *testing.T) {
	ctx := context.Background()
	cl := newDClient()
	a := cl.attrs[20]
	a.Mtime = 1_700_000_000_123_456_789
	cl.attrs[20] = a
	src := NewEnginePinSource(newDirectEngine(newDSource(cl, enginehost.Status{State: enginehost.StateReady})))
	want := pin.ExpectedFile{Inode: 20, Size: 18, MtimeNS: a.Mtime}

	f, err := src.OpenPin(ctx, "a/b/c")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if !f.Matches(want) || !f.NameCurrent() {
		t.Fatal("an unchanged file does not match")
	}
	buf := make([]byte, 7) // reads end inside the file, then at its end
	var got []byte
	for {
		n, err := f.Read(buf)
		got = append(got, buf[:n]...)
		if err == io.EOF && n == 0 {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if string(got) != "hello direct world" {
		t.Fatalf("read %q", got)
	}

	for name, change := range map[string]func(*wire.Attr){
		"size":  func(a *wire.Attr) { a.Size++ },
		"mtime": func(a *wire.Attr) { a.Mtime++ },
		"type":  func(a *wire.Attr) { a.Type = 3 },
	} {
		changed := a
		change(&changed)
		cl.attrs[20] = changed
		if f.Matches(want) {
			t.Errorf("a changed %s still matches", name)
		}
	}
	cl.attrs[20] = a
	cl.attrs[21] = wire.Attr{Inode: 21, Type: 1, Mode: 0o644, Nlink: 1, Size: 18, Mtime: a.Mtime}
	cl.children[11]["c"] = 21 // a teammate replaced the file
	if f.NameCurrent() {
		t.Error("the name of a replaced file still counts as current")
	}
	for _, bad := range []string{"sym", "a", "a/b/none", "sym/x", "../file", ""} {
		if g, err := src.OpenPin(ctx, bad); err == nil {
			g.Close()
			t.Errorf("%q opened", bad)
		}
	}
}
