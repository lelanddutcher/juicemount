//go:build linux || darwin || windows

package voltrash

import (
	"context"

	"github.com/juicedata/juicefs/pkg/utils"
)

func perform(ctx context.Context, req *Request, progress func(int)) *Reply {
	utils.SetLogLevel(3) // warnings
	m, err := OpenMover(req.MetaURL)
	if err != nil {
		return &Reply{Err: asError(err)}
	}
	defer m.Close()
	m.Allowed = req.allowed
	switch req.Op {
	case OpRestore:
		reply, base := &Reply{}, 0
		m.Progress = func(n int) { progress(base + n) }
		for _, it := range req.Items {
			var r *Restored
			id, err := ParseID(it.ID)
			if err == nil {
				r, err = m.Restore(ctx, id, it.Stamp)
			}
			if err != nil {
				r = &Restored{ID: it.ID, Err: asError(err)}
			}
			reply.Restored = append(reply.Restored, *r)
			base += r.Items
			if ctx.Err() != nil {
				reply.Err = asError(context.Canceled)
				break
			}
		}
		return reply
	case OpRestoreFrom:
		m.Progress = progress
		r, err := m.RestoreFrom(ctx, req.Folder)
		if err != nil {
			return &Reply{Err: asError(err)}
		}
		return &Reply{Restored: []Restored{*r}}
	case OpRemove:
		m.Progress = progress
		r, err := m.Remove(ctx, unpackMarks(req.Marks))
		return &Reply{Removed: r, Err: asError(err)}
	case OpHistory:
		if req.History == nil {
			break
		}
		m.Progress = progress
		r, err := m.History(ctx, req.History)
		return &Reply{History: r, Err: asError(err)}
	case OpHistoryRestore:
		if len(req.Items) != 1 {
			break
		}
		id, err := ParseVersionID(req.Items[0].ID)
		if err != nil {
			return &Reply{Err: asError(err)}
		}
		m.Progress = progress
		r, err := m.RestoreVersion(ctx, id)
		if err != nil {
			return &Reply{Err: asError(err)}
		}
		return &Reply{Restored: []Restored{*r}}
	}
	return &Reply{Err: &Error{Code: CodeIO, Msg: "unknown operation " + req.Op}}
}
