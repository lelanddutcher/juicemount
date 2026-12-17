/*
 * JuiceMount: the JMLinkPolicy control message (patch 0027).
 *
 * The app sends it when the link class it measures changes (health/
 * jfs_link_follow.go), so a volume mounted on a fast link reads like a
 * volume mounted on a slow one once the link turns slow, and the reverse,
 * with no remount. pkg/chunk/jm_link_policy.go has the settings.
 *
 * Body: version(1) = 1, then either nothing (a legacy 1-byte query),
 * flags(1) = bit 4 (an extended 2-byte query returning prefetch_workers), or
 *
 *	flags(1)           bit 1: demand-first (patch 0020 and 0021 spans)
 *	                   bit 2: no read compaction (patch 0036,
 *	                   pkg/meta/jm_read_compaction.go)
 *	                   bit 4 (value 4): prefetch_workers present (patch 0039)
 *	get_timeout_ms(4)  --get-timeout
 *	put_timeout_ms(4)  --put-timeout
 *	io_retries(1)      --io-retries of a block upload
 *	[prefetch_workers(2)]  optional uint16 (0..32), iff flags bit 4 is set
 *
 * The vfs layer follows the set values too: the read retry budget before
 * EIO (reader.go) and the flush deadline and interrupt (writer.go) use the
 * live retries and PUT timeout once a message has set them, so a slow GET
 * timeout never multiplies with a lan mount's 10 retries. Not followed: the
 * metadata client's own Redis retries (meta redis.go), made once with the
 * client; each try is bounded by that client's own read timeout (30 s by
 * default), not by the object timeouts this message changes.
 *
 * Reply: errno(1), then on errno 0 the settings in force afterwards matching
 * the request layout: 11 bytes (flags, get, put, retries) for legacy queries/sets
 * without bit 4, or 13 bytes (adding prefetch_workers) when the request set
 * bit 4. A sender from before patch 0036 never sets bit 2, so its message turns
 * read compaction back on (the upstream behaviour); a juicefs from before it
 * ignores bit 2 and never reports it. EINVAL: an unknown version, wrong body
 * length or flag/length mismatch, or values outside 1 s..30 min, 0..50 retries,
 * and 0..32 prefetch workers (nothing changes). ENOTSUP: the store has no such
 * settings.
 */

package vfs

import (
	"io"
	"syscall"
	"time"

	"github.com/juicedata/juicefs/pkg/chunk"
	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/utils"
)

const (
	jmLinkPolicyVersion         = 1
	jmLinkPolicyBodyLen         = 1 + 4 + 4 + 1
	jmLinkPolicyPrefetchBodyLen = jmLinkPolicyBodyLen + 2
	jmLinkFlagDemandFirst       = 1
	jmLinkFlagNoReadComp        = 2 // patch 0036
	jmLinkFlagPrefetchWorkers   = 4 // patch 0039
)

// jmLinkOverrider: a store whose policy a message may have set.
type jmLinkOverrider interface {
	JMLinkOverride() (chunk.JMLinkPolicy, bool)
}

// jmLiveRetries is the vfs retry budget: the live --io-retries once a
// JMLinkPolicy message set it, else the mount value.
func jmLiveRetries(store chunk.ChunkStore, mount uint32) uint32 {
	if s, ok := store.(jmLinkOverrider); ok {
		if p, set := s.JMLinkOverride(); set {
			return uint32(p.MaxRetries)
		}
	}
	return mount
}

// jmLivePutTimeout is the live --put-timeout once a message set it, else the
// mount value.
func jmLivePutTimeout(store chunk.ChunkStore, mount time.Duration) time.Duration {
	if s, ok := store.(jmLinkOverrider); ok {
		if p, set := s.JMLinkOverride(); set {
			return p.PutTimeout
		}
	}
	return mount
}

type jmLinkStore interface {
	JMLinkPolicy() chunk.JMLinkPolicy
	JMSetLinkPolicy(p chunk.JMLinkPolicy) (chunk.JMLinkPolicy, bool)
	JMPrefetchWorkers() int
}

func (v *VFS) jmLinkPolicyMsg(r *utils.Buffer, out io.Writer) {
	fail := func(eno syscall.Errno) { _, _ = out.Write([]byte{uint8(eno)}) }
	store, ok := v.Store.(jmLinkStore)
	if !ok {
		fail(syscall.ENOTSUP)
		return
	}
	if r.Left() < 1 || r.Get8() != jmLinkPolicyVersion {
		fail(syscall.EINVAL)
		return
	}
	var now chunk.JMLinkPolicy
	var noReadComp, includePrefetch bool
	switch bodyLen := r.Left(); bodyLen {
	case 0:
		now = store.JMLinkPolicy()
	case 1:
		if r.Get8() != jmLinkFlagPrefetchWorkers {
			fail(syscall.EINVAL)
			return
		}
		now = store.JMLinkPolicy()
		includePrefetch = true
	case jmLinkPolicyBodyLen, jmLinkPolicyPrefetchBodyLen:
		flags := r.Get8()
		includePrefetch = flags&jmLinkFlagPrefetchWorkers != 0
		if includePrefetch != (bodyLen == jmLinkPolicyPrefetchBodyLen) {
			fail(syscall.EINVAL)
			return
		}
		p := chunk.JMLinkPolicy{DemandFirst: flags&jmLinkFlagDemandFirst != 0}
		noReadComp = flags&jmLinkFlagNoReadComp != 0
		p.GetTimeout = time.Duration(r.Get32()) * time.Millisecond
		p.PutTimeout = time.Duration(r.Get32()) * time.Millisecond
		p.MaxRetries = int(r.Get8())
		if includePrefetch {
			p.HasPrefetchWorkers = true
			p.PrefetchWorkers = int(r.Get16())
		}
		if now, ok = store.JMSetLinkPolicy(p); !ok {
			fail(syscall.EINVAL)
			return
		}
		if g, ok := v.Meta.(meta.JMReadCompactionGate); ok {
			if was := g.JMSetReadCompaction(!noReadComp); was == noReadComp {
				logger.Infof("read compaction %s by the link policy", map[bool]string{true: "off", false: "on"}[noReadComp])
			}
		}
	default:
		fail(syscall.EINVAL)
		return
	}
	replyLen := 1 + jmLinkPolicyBodyLen
	if includePrefetch {
		replyLen = 1 + jmLinkPolicyPrefetchBodyLen
	}
	w := utils.NewBuffer(uint32(replyLen))
	w.Put8(0)
	var flags uint8
	if now.DemandFirst {
		flags |= jmLinkFlagDemandFirst
	}
	if g, ok := v.Meta.(meta.JMReadCompactionGate); ok && !g.JMReadCompaction() {
		flags |= jmLinkFlagNoReadComp
	}
	if includePrefetch {
		flags |= jmLinkFlagPrefetchWorkers
	}
	w.Put8(flags)
	w.Put32(uint32(now.GetTimeout / time.Millisecond))
	w.Put32(uint32(now.PutTimeout / time.Millisecond))
	w.Put8(uint8(min(now.MaxRetries, 255)))
	if includePrefetch {
		w.Put16(uint16(store.JMPrefetchWorkers()))
	}
	_, _ = out.Write(w.Bytes())
}
