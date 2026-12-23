/*
 * JuiceMount-owned test (patch 0044). Not part of upstream JuiceFS.
 *
 * macOS gives every descriptor of a control file one FUSE handle, sends one
 * FLUSH at the last close, and puts the closing process's number on it. A
 * child that shares the descriptor for a moment makes that the child's. The
 * tests make this VFS choose handles as on macOS and send that FLUSH.
 */

package vfs

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/meta"
)

func jmLikeMac(t *testing.T) {
	// The table of handles is the process's, and each test has its own VFS.
	forget := func() {
		controlMutex.Lock()
		defer controlMutex.Unlock()
		clear(controlHandlers)
	}
	was := jmControlPerProcess
	jmControlPerProcess = true
	forget()
	t.Cleanup(func() { jmControlPerProcess = was; forget() })
}

func jmCtlMsg(cmd uint32, body []byte) []byte {
	b := binary.BigEndian.AppendUint32(nil, cmd)
	b = binary.BigEndian.AppendUint32(b, uint32(len(body)))
	return append(b, body...)
}

type jmCtlClient struct {
	t    *testing.T
	v    *VFS
	ino  Ino
	pid  uint32
	late uint32 // the process whose close is the last one; 0: pid
}

// exchange is one exchange as every client of a control file does it: open,
// write the message at offset 0, read behind it, close.
func (c *jmCtlClient) exchange(msg []byte, want int) []byte {
	ctx := NewLogContext(meta.NewContext(c.pid, 0, []uint32{0}))
	_, fh, eno := c.v.Open(ctx, c.ino, syscall.O_RDWR)
	if eno != 0 {
		c.t.Errorf("open: %v", eno)
		return nil
	}
	if eno := c.v.Write(ctx, c.ino, msg, 0, fh); eno != 0 {
		c.t.Errorf("write: %v", eno)
		return nil
	}
	var got []byte
	buf := make([]byte, 4096)
	for end := time.Now().Add(5 * time.Second); len(got) < want && time.Now().Before(end); {
		n, eno := c.v.Read(ctx, c.ino, buf[:want-len(got)], uint64(len(msg)+len(got)), fh)
		if eno != 0 {
			c.t.Errorf("read: %v", eno)
			break
		}
		if n == 0 {
			time.Sleep(20 * time.Microsecond)
		}
		got = append(got, buf[:n]...)
	}
	last := ctx
	if c.late != 0 {
		last = NewLogContext(meta.NewContext(c.late, 0, []uint32{0}))
	}
	_ = c.v.Flush(last, c.ino, fh, 0)
	c.v.Release(last, c.ino, fh)
	return got
}

// jmCtlKind is one of the app's messages. Two calls of ask in a row must have
// different right answers, so an old answer shows.
type jmCtlKind struct {
	name string
	ask  func(i int) (body []byte, want int, right func([]byte) bool)
	cmd  uint32
}

func jmCtlKinds(t *testing.T, v *VFS) []jmCtlKind {
	t.Helper()
	ctx := NewLogContext(meta.NewContext(10, 0, []uint32{0}))
	var files [2]Ino
	for i := range files {
		e, fh, st := v.Create(ctx, 1, fmt.Sprintf("file%d", i), 0644, 0, syscall.O_RDWR)
		if st != 0 {
			t.Fatal(st)
		}
		if st := v.Write(ctx, e.Inode, bytes.Repeat([]byte{'a'}, 100+i), 0, fh); st != 0 {
			t.Fatal(st)
		}
		_ = v.Flush(ctx, e.Inode, fh, 0)
		v.Release(ctx, e.Inode, fh)
		files[i] = e.Inode
	}
	if _, st := v.Mkdir(ctx, 1, "taken", 0755, 0); st != 0 {
		t.Fatal(st)
	}
	jm := v.Meta.(jmFolderInodes)
	reserve := func(n uint32) Ino {
		first, got, st := jm.JMReserveInodes(n)
		if st != 0 || got != n {
			t.Fatalf("reserve: %v", st)
		}
		return first
	}
	dirs := 0
	reserve(2) // a brand-new volume gives fewer the first time
	is := func(b ...byte) func([]byte) bool { return func(r []byte) bool { return bytes.Equal(r, b) } }
	return []jmCtlKind{
		{"reserve", func(i int) ([]byte, int, func([]byte) bool) {
			// Not exactly the next one: a Mkdir refills its own numbers in
			// the background.
			after := reserve(1)
			n := uint32(1 + i%2)
			return binary.BigEndian.AppendUint32(nil, n), 13, func(r []byte) bool {
				return len(r) == 13 && r[0] == 0 && Ino(binary.BigEndian.Uint64(r[1:])) > after && binary.BigEndian.Uint32(r[9:]) == n
			}
		}, meta.JMReserveInodes},
		{"mkdir", func(i int) ([]byte, int, func([]byte) bool) {
			dirs++
			name, right := fmt.Sprintf("dir%d", dirs), is(0)
			if i%2 == 1 {
				name, right = "taken", is(byte(syscall.EEXIST))
			}
			b := binary.BigEndian.AppendUint64(nil, 1)
			b = binary.BigEndian.AppendUint64(b, uint64(reserve(1)))
			b = binary.BigEndian.AppendUint32(b, 0755<<16)
			return append(append(b, byte(len(name))), name...), 1, right
		}, meta.JMMkdirInode},
		{"release", func(i int) ([]byte, int, func([]byte) bool) {
			n := uint32(1 + i%2)
			b := binary.BigEndian.AppendUint64(nil, uint64(reserve(n)))
			return binary.BigEndian.AppendUint32(b, n), 5, is(0, 0, 0, 0, byte(n))
		}, meta.JMReleaseInodes},
		{"create files", func(i int) ([]byte, int, func([]byte) bool) {
			// This metadata engine has no such transaction and says so, for
			// one file or two.
			n := 1 + i%2
			f := []jmTestFile{{parent: 1, name: "x", mtime: time.Unix(1, 0)}, {parent: 1, name: "y", mtime: time.Unix(1, 0)}}
			return jmCreateFilesBody(f[:n]), 4 + 9*n, func(r []byte) bool {
				return len(r) == 4+9*n && r[0] == jmCreateFilesReplyMarker && r[1] == byte(syscall.ENOTSUP) && r[3] == byte(n)
			}
		}, meta.JMCreateFiles},
		{"pin", func(i int) ([]byte, int, func([]byte) bool) {
			if i%2 == 0 {
				return binary.BigEndian.AppendUint64([]byte{meta.JMPinOpStatus}, 999999), 1, is(byte(syscall.ENOENT))
			}
			return []byte{99}, 1, is(byte(syscall.EINVAL))
		}, meta.JMPinCache},
		{"link policy", func(i int) ([]byte, int, func([]byte) bool) {
			if i%2 == 0 {
				return []byte{jmLinkPolicyVersion}, 11, func(r []byte) bool { return len(r) == 11 && r[0] == 0 && r[1]&jmLinkFlagPrefetchWorkers == 0 }
			}
			return []byte{jmLinkPolicyVersion, jmLinkFlagPrefetchWorkers}, 13, func(r []byte) bool {
				return len(r) == 13 && r[0] == 0 && r[1]&jmLinkFlagPrefetchWorkers != 0
			}
		}, meta.JMLinkPolicy},
		{"refresh", func(i int) ([]byte, int, func([]byte) bool) {
			return refreshBody(files[i%2]), jmRefreshReplyOK, func(r []byte) bool {
				return len(r) == jmRefreshReplyOK && r[0] == 0 && binary.BigEndian.Uint64(r[2:]) == uint64(100+i%2)
			}
		}, meta.JMRefreshInode},
	}
}

// Every message kind, on both control files, with and without a child whose
// close is the last one: the answer is the one of this message.
func TestJMControlExchangeNeverReadsAnOlderAnswer(t *testing.T) {
	const rounds = 400
	for _, mac := range []bool{true, false} {
		t.Run(map[bool]string{true: "one handle per process", false: "one handle per open"}[mac], func(t *testing.T) {
			if mac {
				jmLikeMac(t)
			}
			v := pinVFS(t)
			for _, k := range jmCtlKinds(t, v) {
				for _, ino := range []Ino{controlInode, jmControlLaneInode} {
					for _, late := range []uint32{0, 77} {
						c := &jmCtlClient{t: t, v: v, ino: ino, pid: 4242, late: late}
						wrong := 0
						for i := 0; i < rounds; i++ {
							body, want, right := k.ask(i)
							if r := c.exchange(jmCtlMsg(k.cmd, body), want); !right(r) {
								if wrong++; wrong == 1 {
									t.Logf("%s, exchange %d: wrong answer %x", k.name, i, r)
								}
							}
						}
						// The parent's own close ends the row.
						(&jmCtlClient{t: t, v: v, ino: ino, pid: 4242}).exchange(jmCtlMsg(meta.JMPinCache, []byte{99}), 1)
						if wrong != 0 {
							t.Errorf("%s on %x, last close by a child %v: %d of %d answers wrong", k.name, uint64(ino), late != 0, wrong, rounds)
						}
					}
				}
			}
		})
	}
}

// jmTagged is msg with an id.
func jmTagged(id uint64, cmd uint32, body []byte) []byte {
	return jmCtlMsg(cmd|JMControlTagged, append(binary.BigEndian.AppendUint64(nil, id), body...))
}

// jmUntag returns the answer to the message with this id. ok is false for
// anything else.
func jmUntag(r []byte, id uint64) (answer []byte, ok bool) {
	if len(r) < JMControlTagHead || r[0] != JMControlTagMark || binary.BigEndian.Uint64(r[1:]) != id ||
		int(binary.BigEndian.Uint32(r[9:])) != len(r)-JMControlTagHead {
		return nil, false
	}
	return r[JMControlTagHead:], true
}

// An answer repeats the id of its message, and is else the answer that the
// message has without one.
func TestJMControlExchangeRepeatsTheID(t *testing.T) {
	v := pinVFS(t)
	kinds := jmCtlKinds(t, v)
	c := &jmCtlClient{t: t, v: v, ino: controlInode, pid: 4242}
	for n, k := range kinds {
		for i := 0; i < 4; i++ {
			id := uint64(n)<<32 | uint64(i) | 1<<63
			body, want, right := k.ask(i)
			r := c.exchange(jmTagged(id, k.cmd, body), JMControlTagHead+want)
			if a, ok := jmUntag(r, id); !ok || !right(a) {
				t.Errorf("%s with id %x: %x", k.name, id, r)
			}
		}
	}
	// "Do you know ids?"
	if a, ok := jmUntag(c.exchange(jmTagged(7, 0, nil), JMControlTagHead), 7); !ok || len(a) != 0 {
		t.Errorf("message 0: %x, %v", a, ok)
	}
	// Only the app's own messages can carry one.
	if a, ok := jmUntag(c.exchange(jmTagged(8, meta.Rmr, make([]byte, 9)), JMControlTagHead+1), 8); !ok || !bytes.Equal(a, []byte{byte(syscall.EINVAL)}) {
		t.Errorf("rmr with an id: %x, %v", a, ok)
	}
	if r := c.exchange(jmCtlMsg(meta.JMReserveInodes|JMControlTagged, []byte{1, 2, 3}), 1); !bytes.Equal(r, []byte{byte(syscall.EINVAL)}) {
		t.Errorf("a message too short for its id: %x", r)
	}
}

// Eight threads of one process use both control files at once, with nothing
// between them. With a handle per open every exchange gets its own answer.
// With one per process (macOS) the answers can meet: a client then sees
// another id or nothing, and never takes another message's answer for its own.
func TestJMControlExchangeThreadsAtOnce(t *testing.T) {
	const threads, each = 8, 1250
	run := func(t *testing.T, mac bool) (good, unknown, wrong int64) {
		if mac {
			jmLikeMac(t)
		}
		patience := 20 * time.Second
		if mac {
			patience = 5 * time.Millisecond // another thread may have taken the answer away
		}
		v := pinVFS(t)
		ctx := NewLogContext(meta.NewContext(4242, 0, []uint32{0}))
		var g, u, w atomic.Int64
		var wg sync.WaitGroup
		for th := 0; th < threads; th++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				ino := []Ino{controlInode, jmControlLaneInode}[th%2]
				for i := 0; i < each; i++ {
					id := uint64(th)<<32 | uint64(i)
					n := uint32(th*each + i + 1)
					msg := jmTagged(id, meta.JMPinCache, append([]byte{meta.JMPinOpStatus}, binary.BigEndian.AppendUint64(nil, uint64(n)<<20)...))
					_, fh, _ := v.Open(ctx, ino, syscall.O_RDWR)
					if eno := v.Write(ctx, ino, msg, 0, fh); eno != 0 {
						u.Add(1) // another thread's close dropped the handle: nothing was sent
						continue
					}
					buf := make([]byte, 64)
					var r []byte
					for end := time.Now().Add(patience); len(r) == 0 && time.Now().Before(end); {
						m, _ := v.Read(ctx, ino, buf, uint64(len(msg)), fh)
						if r = buf[:m]; m == 0 {
							time.Sleep(20 * time.Microsecond)
						}
					}
					switch a, ok := jmUntag(r, id); {
					case !ok:
						u.Add(1)
					case bytes.Equal(a, []byte{byte(syscall.ENOENT)}):
						g.Add(1)
					default:
						w.Add(1)
					}
					_ = v.Flush(ctx, ino, fh, 0)
					v.Release(ctx, ino, fh)
				}
			}()
		}
		wg.Wait()
		return g.Load(), u.Load(), w.Load()
	}
	t.Run("one handle per open", func(t *testing.T) {
		good, unknown, wrong := run(t, false)
		t.Logf("own answer %d, unknown %d, wrong %d", good, unknown, wrong)
		if unknown != 0 || wrong != 0 {
			t.Fatal("an exchange did not get its own answer")
		}
	})
	t.Run("one handle per process", func(t *testing.T) {
		good, unknown, wrong := run(t, true)
		t.Logf("own answer %d, unknown %d, wrong %d", good, unknown, wrong)
		if wrong != 0 {
			t.Fatal("an exchange took another one's answer")
		}
	})
}

// A message that still runs when the next exchange starts (its client gave
// up) does not write its answer into that exchange.
func TestJMControlExchangeLateAnswerIsDropped(t *testing.T) {
	jmLikeMac(t)
	v := pinVFS(t)
	ctx := NewLogContext(meta.NewContext(10, 0, []uint32{0}))
	fe, fh, _ := v.Create(ctx, 1, "f", 0644, 0, syscall.O_RDWR)
	_ = v.Write(ctx, fe.Inode, []byte("x"), 0, fh)
	v.Release(ctx, fe.Inode, fh)
	started, release := make(chan struct{}, 1), make(chan struct{})
	JMSetInodeInvalidator(func(Ino, int64, int64) syscall.Errno { started <- struct{}{}; <-release; return 0 })
	defer JMSetInodeInvalidator(nil)
	if eno := v.Write(ctx, controlInode, jmCtlMsg(meta.JMRefreshInode, refreshBody(fe.Inode)), 0, 0); eno != 0 {
		t.Fatal(eno)
	}
	<-started
	msg := jmCtlMsg(meta.JMReserveInodes, []byte{0, 0, 0, 0}) // refused: 13 bytes that start with EINVAL
	if eno := v.Write(ctx, controlInode, msg, 0, 0); eno != 0 {
		t.Fatal(eno)
	}
	close(release)
	time.Sleep(200 * time.Millisecond)
	buf := make([]byte, 4096)
	n, eno := v.Read(ctx, controlInode, buf, uint64(len(msg)), 0)
	if want := append([]byte{byte(syscall.EINVAL)}, make([]byte, 12)...); eno != 0 || !bytes.Equal(buf[:n], want) {
		t.Fatalf("answer %x, %v; want %x", buf[:n], eno, want)
	}
}

// Parts of a message: they follow each other, and a part that lost its start
// (another descriptor of this process started an exchange) is refused, never
// read as a message of its own.
func TestJMControlExchangeParts(t *testing.T) {
	jmLikeMac(t)
	v := pinVFS(t)
	ctx := NewLogContext(meta.NewContext(10, 0, []uint32{0}))
	msg := jmCtlMsg(meta.JMReserveInodes, []byte{0, 0, 0, 2})
	read := func(off uint64) []byte {
		buf := make([]byte, 64)
		for i := 0; i < 1000; i++ {
			if n, _ := v.Read(ctx, controlInode, buf, off, 0); n > 0 {
				return buf[:n]
			}
			time.Sleep(time.Millisecond)
		}
		return nil
	}
	at := uint64(0)
	for i := range msg { // one byte at a time
		if eno := v.Write(ctx, controlInode, msg[i:i+1], at, 0); eno != 0 {
			t.Fatalf("part %d: %v", i, eno)
		}
		at++
	}
	r := read(at)
	if len(r) != 13 || r[0] != 0 {
		t.Fatalf("answer to a message in parts: %x", r)
	}
	// A second message on the same descriptor follows the first answer.
	at += uint64(len(r))
	if eno := v.Write(ctx, controlInode, msg, at, 0); eno != 0 {
		t.Fatal(eno)
	}
	if r = read(at + uint64(len(msg))); len(r) != 13 || r[0] != 0 {
		t.Fatalf("answer to the second message: %x", r)
	}
	// Two descriptors: the start of a long message, a short exchange, the rest
	// of the long one.
	mkdir := jmCtlMsg(meta.JMMkdirInode, append(make([]byte, 20), 3, 'a', 'b', 'c'))
	if eno := v.Write(ctx, controlInode, msg[:9], 0, 0); eno != 0 {
		t.Fatal(eno)
	}
	if eno := v.Write(ctx, controlInode, msg, 0, 0); eno != 0 {
		t.Fatal(eno)
	}
	if eno := v.Write(ctx, controlInode, mkdir, 1<<20, 0); eno != syscall.EIO {
		t.Fatalf("a part with no start: %v, want EIO", eno)
	}
	if eno := v.Write(ctx, controlInode, msg[:9], 0, 0); eno != 0 {
		t.Fatal(eno)
	}
	if eno := v.Write(ctx, controlInode, msg[9:], 10, 0); eno != syscall.EIO {
		t.Fatalf("a part that does not follow: %v, want EIO", eno)
	}
	v.releaseControlHandle(controlInode, 10)
	if eno := v.Write(ctx, controlInode, mkdir, uint64(len(msg)), 0); eno != syscall.EIO {
		t.Fatalf("a part after the handle went: %v, want EIO", eno)
	}
}

// A message owns its bytes while it runs: the parts of the next one, sent
// before the answer, do not change them.
func TestJMControlExchangeOwnsItsMessage(t *testing.T) {
	v := pinVFS(t)
	h := &handle{}
	ctx := NewLogContext(meta.NewContext(10, 0, []uint32{0}))
	msg := jmCtlMsg(meta.JMReserveInodes, []byte{0, 0, 0, 2})
	if eno := v.jmControlWrite(ctx, h, msg[:9], 0); eno != 0 {
		t.Fatal(eno)
	}
	if eno := v.jmControlWrite(ctx, h, msg[9:], 9); eno != 0 {
		t.Fatal(eno)
	}
	h.Lock()
	defer h.Unlock()
	if n := cap(h.pending); n > 0 {
		t.Fatalf("the next message is built in the %d bytes of the one that runs", n)
	}
}

// A child that the client starts while its message runs has a copy of the
// descriptor and closes it at its exec. Linux sends a FLUSH for that close,
// macOS sends none before the last one. The message must go on: only the last
// close ends it.
func TestJMControlExchangeSurvivesAChildsClose(t *testing.T) {
	for _, mac := range []bool{false, true} {
		t.Run(map[bool]string{true: "one handle per process", false: "one handle per open"}[mac], func(t *testing.T) {
			if mac {
				jmLikeMac(t)
			}
			v := pinVFS(t)
			ctx := NewLogContext(meta.NewContext(10, 0, []uint32{0}))
			child := NewLogContext(meta.NewContext(77, 0, []uint32{0}))
			const files = 2000
			d, st := v.Mkdir(ctx, 1, "tree", 0755, 0)
			for i := 0; i < files && st == 0; i++ {
				_, st = v.Mknod(ctx, d.Inode, fmt.Sprintf("f%d", i), syscall.S_IFREG|0644, 0, 0)
			}
			if st != 0 {
				t.Fatal(st)
			}
			_, fh, _ := v.Open(ctx, controlInode, syscall.O_RDWR)
			msg := jmCtlMsg(meta.Rmr, append(binary.BigEndian.AppendUint64(nil, 1), "\x04tree\x01"...)) // not into the trash
			if eno := v.Write(ctx, controlInode, msg, 0, fh); eno != 0 {
				t.Fatal(eno)
			}
			run := v.findHandle(controlInode, v.jmControlFH(ctx, controlInode, fh)).bctx
			if eno := v.Flush(child, controlInode, fh, 0); eno != 0 {
				t.Fatal(eno)
			}
			if run.Canceled() {
				t.Error("a child's close cancelled the message")
			}
			var got []byte
			buf := make([]byte, 4096)
			for end := time.Now().Add(20 * time.Second); len(got)%17 != 1 && time.Now().Before(end); {
				n, eno := v.Read(ctx, controlInode, buf, uint64(len(msg)+len(got)), fh)
				if eno != 0 {
					t.Fatal(eno)
				}
				if got = append(got, buf[:n]...); n == 0 {
					time.Sleep(time.Millisecond)
				}
			}
			if len(got) == 0 || got[len(got)-1] != 0 {
				t.Errorf("rmr answered %x, want an end with 0", got)
			}
			if _, st := v.Lookup(ctx, 1, "tree"); st != syscall.ENOENT {
				t.Errorf("the folder is still there: %v", st)
			}
			if _ = v.Flush(ctx, controlInode, fh, 0); mac != run.Canceled() {
				t.Errorf("cancelled after our FLUSH: %v", run.Canceled())
			}
			if v.Release(ctx, controlInode, fh); !run.Canceled() {
				t.Error("the last close does not end the message")
			}
		})
	}
}
