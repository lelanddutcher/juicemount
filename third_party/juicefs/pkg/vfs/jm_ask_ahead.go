/*
 * JuiceMount: the JMAskAhead control message (patch 0046).
 *
 * Before the app renames something through this mount it says which names
 * the kernel is about to ask for. JuiceFS asks the metadata engine for all of
 * them in one round trip and gives the answers to the kernel's GETATTR and
 * LOOKUP requests that follow (pkg/meta/redis_jm_ahead.go has the rules).
 * On a link with 200 ms a rename eight folders deep took 16 round trips;
 * with this message it takes 3.
 *
 * Body: version(1) = 1, count(2), then for each name: the folder's inode (8),
 * the inode that the app has for the name (8; 0: it has none), the length of
 * the name (2), the name.
 *
 * Reply: errno(1), and on errno 0 the number of answers kept (2). EINVAL: an
 * unknown version or a broken body. ENOTSUP: the metadata engine has no
 * answers ahead.
 *
 * Only a mount takes it, on .control or the lane. The engine helper without a
 * mount refuses it (IsAllowedJMControlCmd does not list it): nothing stands
 * between that helper and the app, so the app asks for what it needs itself.
 */

package vfs

import (
	"io"
	"syscall"

	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/utils"
)

const jmAskAheadVersion = 1

// jmAsksAhead is implemented by the Redis engine.
type jmAsksAhead interface {
	JMAskAhead(ctx meta.Context, links []meta.JMAheadLink) (int, syscall.Errno)
}

// jmIsMountControlCmd reports a JuiceMount message that only a mount takes.
func jmIsMountControlCmd(cmd uint32) bool { return cmd == meta.JMAskAhead }

func (v *VFS) jmAskAheadMsg(ctx meta.Context, r *utils.Buffer, out io.Writer) {
	fail := func(st syscall.Errno) { _, _ = out.Write([]byte{uint8(st)}) }
	if r.Left() < 3 || r.Get8() != jmAskAheadVersion {
		fail(syscall.EINVAL)
		return
	}
	n := int(r.Get16())
	links := make([]meta.JMAheadLink, 0, n)
	for i := 0; i < n; i++ {
		if r.Left() < 8+8+2 {
			fail(syscall.EINVAL)
			return
		}
		l := meta.JMAheadLink{Parent: Ino(r.Get64()), Expect: Ino(r.Get64())}
		nl := int(r.Get16())
		if nl == 0 || nl > maxName || r.Left() < nl {
			fail(syscall.EINVAL)
			return
		}
		l.Name = string(r.Get(nl))
		if IsSpecialNode(l.Parent) || IsSpecialNode(l.Expect) || (l.Parent == rootID && IsSpecialName(l.Name)) {
			fail(syscall.EINVAL)
			return
		}
		links = append(links, l)
	}
	if r.HasMore() {
		fail(syscall.EINVAL)
		return
	}
	asker, ok := v.Meta.(jmAsksAhead)
	if !ok {
		fail(syscall.ENOTSUP)
		return
	}
	kept, st := asker.JMAskAhead(ctx, links)
	if st != 0 {
		fail(st)
		return
	}
	w := utils.NewBuffer(1 + 2)
	w.Put8(0)
	w.Put16(uint16(kept))
	_, _ = out.Write(w.Bytes())
}
