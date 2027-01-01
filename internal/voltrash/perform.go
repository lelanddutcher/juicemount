//go:build linux || darwin || windows

package voltrash

import (
	"context"
	"time"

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
	case OpBranch:
		m.Progress = progress
		r, err := m.Branch(ctx, req.From, req.To)
		return &Reply{Branch: r, Err: asError(err)}
	case OpHistory:
		if req.History == nil {
			break
		}
		m.Progress = progress
		r, err := m.History(ctx, req.History)
		return &Reply{History: r, Err: asError(err)}
	case OpHistoryRestore:
		if len(req.Items) != 1 || req.History == nil {
			break
		}
		id, err := ParseVersionID(req.Items[0].ID)
		if err != nil {
			return &Reply{Err: asError(err)}
		}
		m.Progress = progress
		zone := time.Local
		if req.Zone != nil {
			zone = time.FixedZone("", *req.Zone*60)
		}
		r, err := m.RestoreVersion(ctx, id, zone, &req.History.Rules)
		if err != nil {
			return &Reply{Err: asError(err)}
		}
		return &Reply{Restored: []Restored{*r}}
	case OpHistoryRemove:
		if req.History == nil {
			break
		}
		m.Progress = progress
		r, err := m.RemoveVersions(ctx, req.Folder, string(req.File), req.Count, req.History)
		return &Reply{Removed: r, Err: asError(err)}
	case OpHistoryBack:
		return &Reply{Err: asError(m.HistoryBack(ctx, req.Folder))}
	}
	return &Reply{Err: &Error{Code: CodeIO, Msg: "unknown operation " + req.Op}}
}
