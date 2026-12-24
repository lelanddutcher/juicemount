//go:build !noredis

/*
 * JuiceMount local source (not upstream JuiceFS). Apache-2.0.
 */

package meta

import (
	"context"
	"net"

	"github.com/juicedata/juicefs/pkg/jmlink"
	"github.com/redis/go-redis/v9"
)

// Metadata calls end when the server is gone (patch 0051, pkg/jmlink).
//
// Some calls have a client of their own that is not cut (JMWaitsForLink): the commit
// of a slice of a big file, because an upload of 20 GB would begin again for a link
// that was gone for ten seconds (pkg/vfs/jm_link.go), and the numbers of new slices,
// which nobody waits for.

// jmWatchLink prepares the second client; newRedisMeta gives the first one its hook. A
// cluster or a sentinel has neither.
func (m *redisMeta) jmWatchLink(opt *redis.Options) {
	client, ok := m.rdb.(*redis.Client)
	if !ok || opt == nil || client.Options().Addr != opt.Addr {
		return
	}
	dataOpt := *opt
	m.jmWaiting = redis.NewClient(&dataOpt) // it connects at its first command
	m.jmWaiting.AddHook(jmLinkHook{})
}

// jmClient is the client for a call with ctx.
func (m *redisMeta) jmClient(ctx context.Context) redis.UniversalClient {
	if m.jmWaiting != nil && jmWaitsForLink(ctx) {
		return m.jmWaiting
	}
	return m.rdb
}

type jmLinkHook struct{ cut bool }

func (h jmLinkHook) DialHook(next redis.DialHook) redis.DialHook {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		if !h.cut {
			c, err := next(ctx, network, addr)
			return jmlink.Conn(c, false), err
		}
		if jmlink.Down() {
			return nil, jmlink.ErrDown
		}
		lctx, done := jmlink.Context(ctx)
		defer done()
		c, err := next(lctx, network, addr)
		if err != nil && lctx.Err() != nil { // the dialer has its own words for it
			err = jmlink.Ended(lctx, lctx.Err())
		}
		return jmlink.Conn(c, true), err
	}
}

func (h jmLinkHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	if !h.cut {
		return next
	}
	return func(ctx context.Context, cmd redis.Cmder) error {
		if jmlink.Down() {
			cmd.SetErr(jmlink.ErrDown)
			return jmlink.ErrDown
		}
		lctx, done := jmlink.Context(ctx)
		defer done()
		err := next(lctx, cmd)
		if e := jmlink.Ended(lctx, err); e != err {
			cmd.SetErr(e)
			return e
		}
		return err
	}
}

func (h jmLinkHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	if !h.cut {
		return next
	}
	return func(ctx context.Context, cmds []redis.Cmder) error {
		if jmlink.Down() {
			setErrs(cmds, jmlink.ErrDown)
			return jmlink.ErrDown
		}
		lctx, done := jmlink.Context(ctx)
		defer done()
		err := next(lctx, cmds)
		e := jmlink.Ended(lctx, err)
		if e != err {
			for _, c := range cmds {
				if c.Err() == err || c.Err() == nil {
					c.SetErr(e)
				}
			}
		}
		return e
	}
}
