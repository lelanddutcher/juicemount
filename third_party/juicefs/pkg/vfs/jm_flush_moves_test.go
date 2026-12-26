package vfs

// JuiceMount: a slow link is no error (patch 0053, jm_flush_moves.go).

import (
	"os"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/chunk"
	"github.com/juicedata/juicefs/pkg/jmlink"
	"github.com/juicedata/juicefs/pkg/meta"
)

// slowUploads holds each finished slice for some time. sent says when bytes left.
type slowUploads struct {
	chunk.ChunkStore
	hold time.Duration
	sent func() time.Time
}

func (s slowUploads) JMLastSent() time.Time { return s.sent() }

func (s slowUploads) NewWriter(id uint64) chunk.Writer {
	return slowSlice{s.ChunkStore.NewWriter(id), s.hold}
}

type slowSlice struct {
	chunk.Writer
	hold time.Duration
}

func (s slowSlice) Finish(n int) error {
	time.Sleep(s.hold)
	return s.Writer.Finish(n)
}

func TestJMFlushWaitsWhileBytesLeave(t *testing.T) {
	was := jmFlushWait
	defer func() { jmFlushWait = was }()
	jmFlushWait = 2 * time.Second
	for name, tc := range map[string]struct {
		sent func() time.Time
		want syscall.Errno
	}{
		"the link moves":     {time.Now, 0},
		"nothing moves":      {func() time.Time { return time.Time{} }, syscall.EIO},
		"it moved long ago":  {func() time.Time { return time.Now().Add(-time.Minute) }, syscall.EIO},
		"an upstream object": {nil, syscall.EIO},
	} {
		t.Run(name, func(t *testing.T) {
			v := pinVFS(t)
			ctx := NewLogContext(meta.NewContext(10, 1, []uint32{2, 3}))
			w := v.writer.(*dataWriter)
			w.maxRetries = 0
			if tc.sent == nil {
				w.store = struct{ chunk.ChunkStore }{slowUploads{w.store, 7 * time.Second, nil}}
			} else {
				w.store = slowUploads{w.store, 7 * time.Second, tc.sent}
			}
			fe, fh, e := v.Create(ctx, 1, "slow", 0644, 0, syscall.O_RDWR)
			if e != 0 {
				t.Fatal(e)
			}
			jmMustWrite(t, v, ctx, fe.Inode, fh, []byte("bytes"), 0)
			start := time.Now()
			if e := v.Flush(ctx, fe.Inode, fh, 0); e != tc.want {
				t.Fatalf("flush: %v after %v, want %v", e, time.Since(start), tc.want)
			}
		})
	}
}

// Patch 0051 ends calls when the app says that the server is gone, and patch 0053 lets
// them go on while bytes leave. The app's word wins, and only a fresh one. After it a
// flush has its whole time again.
func TestJMFlushThatMovesAndTheLink(t *testing.T) {
	was := jmFlushWait
	defer func() { jmFlushWait = was }()
	jmFlushWait = 2 * time.Second
	moving := func() time.Time { return time.Now() }
	silent := func() time.Time { return time.Time{} }
	ends := func(t *testing.T, ended chan syscall.Errno, want syscall.Errno, in time.Duration) {
		t.Helper()
		start := time.Now()
		select {
		case st := <-ended:
			if st != want {
				t.Fatalf("the flush ended with %v, want %v", st, want)
			}
		case <-time.After(in):
			t.Fatalf("the flush still waits after %v", time.Since(start))
		}
	}
	t.Run("gone while bytes leave", func(t *testing.T) {
		f, say := jmLinkWriter(t), jmLinkSay(t)
		w := f.v.writer.(*dataWriter)
		w.store = slowUploads{w.store, 5 * time.Second, moving}
		jmMustWrite(t, f.v, f.ctx, f.ino, f.fh, fill('a', 100), 0)
		ended := f.flush()
		time.Sleep(300 * time.Millisecond)
		say(true)
		ends(t, ended, syscall.EIO, 1500*time.Millisecond)
		say(false)
		// The next save takes longer than the wait of a flush, and bytes leave.
		fe, fh, st := f.v.Create(f.ctx, 1, "next", 0644, 0, syscall.O_RDWR)
		if st != 0 {
			t.Fatal(st)
		}
		jmMustWrite(t, f.v, f.ctx, fe.Inode, fh, fill('a', 100), 0)
		jmMustFlush(t, f.v, f.ctx, fe.Inode, fh)
	})
	t.Run("an old word does not count", func(t *testing.T) {
		f := jmLinkWriter(t)
		file := t.TempDir() + "/server-gone"
		if err := os.WriteFile(file, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		old := time.Now().Add(-time.Minute)
		if err := os.Chtimes(file, old, old); err != nil {
			t.Fatal(err)
		}
		jmlink.Prepare(file)
		defer jmlink.Start()()
		w := f.v.writer.(*dataWriter)
		w.store = slowUploads{w.store, 5 * time.Second, moving}
		jmMustWrite(t, f.v, f.ctx, f.ino, f.fh, fill('a', 100), 0)
		jmMustFlush(t, f.v, f.ctx, f.ino, f.fh)
	})
	t.Run("a large upload has its time again", func(t *testing.T) {
		f, say := jmLinkWriter(t), jmLinkSay(t)
		const part = 16 << 20
		for off := uint64(0); off < jmWorthKeeping; off += part {
			jmMustWrite(t, f.v, f.ctx, f.ino, f.fh, fill('a', part), off)
		}
		jmMustFlush(t, f.v, f.ctx, f.ino, f.fh)
		w := f.v.writer.(*dataWriter)
		w.maxRetries, w.store = 0, slowUploads{w.store, 0, silent}
		jmMustWrite(t, f.v, f.ctx, f.ino, f.fh, fill('b', 5<<20), jmWorthKeeping)
		say(true)
		for end := time.Now().Add(5 * time.Second); !jmlink.Down(); time.Sleep(10 * time.Millisecond) {
			if time.Now().After(end) {
				t.Fatal("nobody said that the server is gone")
			}
		}
		ended := f.flush()
		select {
		case st := <-ended:
			t.Fatalf("the upload ended without a link: %v", st)
		case <-time.After(jmFlushWait + 2*time.Second):
		}
		say(false)
		time.Sleep(jmFlushWait / 2)
		close(f.blob.gate)
		ends(t, ended, 0, 5*time.Second)
	})
	t.Run("the time ends again", func(t *testing.T) {
		f, say := jmLinkWriter(t), jmLinkSay(t)
		w := f.v.writer.(*dataWriter)
		w.maxRetries, w.store = 0, slowUploads{w.store, 0, silent}
		say(true)
		time.Sleep(500 * time.Millisecond)
		say(false)
		jmMustWrite(t, f.v, f.ctx, f.ino, f.fh, fill('b', 5<<20), 0)
		start := time.Now()
		ends(t, f.flush(), syscall.EIO, jmFlushWait+2*time.Second)
		if took := time.Since(start); took < jmFlushWait {
			t.Fatalf("the flush gave up after %v", took)
		}
		close(f.blob.gate)
	})
}
