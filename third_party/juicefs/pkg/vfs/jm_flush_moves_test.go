package vfs

// JuiceMount: a slow link is no error (patch 0051, jm_flush_moves.go).

import (
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/chunk"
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
