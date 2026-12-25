/*
 * JuiceMount local source (not upstream JuiceFS). Apache-2.0.
 */

package jmlink

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// gone is a file that the app keeps, and a gate that looks at it.
func gone(t *testing.T) (file string, say func(bool)) {
	t.Helper()
	file = filepath.Join(t.TempDir(), "server-gone")
	Prepare(file)
	t.Cleanup(Start())
	return file, func(down bool) {
		t.Helper()
		if !down {
			_ = os.Remove(file)
			return
		}
		if err := os.WriteFile(file, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		for end := time.Now().Add(5 * time.Second); !current.Load().down.Load(); time.Sleep(5 * time.Millisecond) {
			if time.Now().After(end) {
				t.Fatal("the file was never believed")
			}
		}
	}
}

// server takes connections. got is what one of them received until its end, and how it
// ended.
func server(t *testing.T, serve func(net.Conn)) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go serve(c)
		}
	}()
	return l.Addr().String()
}

func TestAWaitingCallEnds(t *testing.T) {
	_, say := gone(t)
	addr := server(t, func(c net.Conn) { _, _ = io.Copy(io.Discard, c) })
	open := func(cut bool) net.Conn {
		c, err := net.Dial("tcp", addr)
		if err != nil {
			t.Fatal(err)
		}
		return Conn(c, cut)
	}
	cut, waits, idle := open(true), open(false), open(true)
	ends := func(c net.Conn) chan error {
		ch := make(chan error, 1)
		go func() { _, err := c.Read(make([]byte, 1)); ch <- err }()
		return ch
	}
	cutEnds, waitsEnds := ends(cut), ends(waits)
	ctx, done := Context(context.Background())
	defer done()
	deadline, cancel := context.WithTimeout(context.Background(), time.Hour)
	defer cancel()
	ctx2, done2 := Context(deadline)
	defer done2()
	time.Sleep(50 * time.Millisecond)
	say(true)
	select {
	case err := <-cutEnds:
		if !errors.Is(err, ErrDown) {
			t.Fatalf("a waiting call ended with %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("a waiting call did not end")
	}
	for _, c := range []context.Context{ctx, ctx2} {
		select {
		case <-c.Done():
			if err := Ended(c, c.Err()); err != ErrDown {
				t.Errorf("the context ended with %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Error("a context did not end")
		}
	}
	if _, err := idle.Read(make([]byte, 1)); !errors.Is(err, ErrDown) {
		t.Errorf("a call that began after that: %v", err)
	}
	select {
	case err := <-waitsEnds:
		t.Errorf("a connection that waits for the link ended: %v", err)
	case <-time.After(300 * time.Millisecond):
	}

	say(false)
	if Down() {
		t.Error("the file is gone, and a new call is refused")
	}
	ctx, done = Context(context.Background())
	defer done()
	if ctx.Err() != nil {
		t.Error("a new call has an ended context")
	}
}

// What the kernel has not sent yet must not reach the server later.
func TestUnsentBytesAreThrownAway(t *testing.T) {
	_, say := gone(t)
	type end struct {
		n   int64
		err error
	}
	ended, read := make(chan end, 1), make(chan struct{})
	addr := server(t, func(c net.Conn) {
		_ = c.(*net.TCPConn).SetReadBuffer(4096)
		<-read // it takes nothing until the call has ended
		n, err := io.Copy(io.Discard, c)
		ended <- end{n, err}
	})
	raw, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	c := Conn(raw, true)
	const size = 32 << 20 // more than the buffers of both sides
	wrote := make(chan error, 1)
	go func() { _, err := c.Write(bytes.Repeat([]byte("x"), size)); wrote <- err }()
	time.Sleep(200 * time.Millisecond)
	say(true)
	if err := <-wrote; !errors.Is(err, ErrDown) {
		t.Fatalf("the write ended with %v", err)
	}
	close(read)
	select {
	case e := <-ended:
		if e.err == nil {
			t.Fatalf("the server got %d bytes and an orderly end: what was left would have come too", e.n)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the bytes are still on their way")
	}
}

func TestWhenTheFileCounts(t *testing.T) {
	t.Run("an old file of an app that crashed", func(t *testing.T) {
		file, _ := gone(t)
		if err := os.WriteFile(file, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		old := time.Now().Add(-2 * Fresh)
		if err := os.Chtimes(file, old, old); err != nil {
			t.Fatal(err)
		}
		time.Sleep(3 * lookEvery)
		if current.Load().down.Load() {
			t.Error("an old file ended calls")
		}
	})
	t.Run("a file from before the clock was set back", func(t *testing.T) {
		file, _ := gone(t)
		if err := os.WriteFile(file, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		later := time.Now().Add(time.Hour)
		if err := os.Chtimes(file, later, later); err != nil {
			t.Fatal(err)
		}
		time.Sleep(3 * lookEvery)
		if current.Load().down.Load() {
			t.Error("a file with a date in the future ended calls")
		}
	})
	t.Run("the server still answers", func(t *testing.T) {
		file, _ := gone(t)
		addr := server(t, func(c net.Conn) {
			for {
				if _, err := c.Write([]byte("+")); err != nil {
					return
				}
				time.Sleep(100 * time.Millisecond)
			}
		})
		raw, err := net.Dial("tcp", addr)
		if err != nil {
			t.Fatal(err)
		}
		c := Conn(raw, true)
		defer raw.Close()
		if _, err := c.Read(make([]byte, 1)); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(file, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		for end := time.Now().Add(4 * lookEvery); time.Now().Before(end); {
			if _, err := c.Read(make([]byte, 1)); err != nil {
				t.Fatalf("a call ended while the server answers: %v", err)
			}
		}
	})
	t.Run("nobody named a file", func(t *testing.T) {
		Prepare("")
		stop := Start()
		defer stop()
		if Down() {
			t.Error("down without a file")
		}
		ctx, done := Context(context.Background())
		defer done()
		if ctx != context.Background() {
			t.Error("a context was changed")
		}
	})
}
