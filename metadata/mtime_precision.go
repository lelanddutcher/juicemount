package metadata

import (
	"database/sql"
	"time"
)

// NULL preserves the distinction between a legacy coarse observation and an
// authoritative timestamp whose nanoseconds happen to be exactly zero.
func (e *Entry) mtimeNsecSQL() any {
	if !e.MtimeNsecKnown {
		return nil
	}
	return e.Mtime.Nanosecond()
}

func (e *Entry) restoreMtime(seconds int64, fraction sql.NullInt64) {
	e.MtimeNsecKnown = fraction.Valid && fraction.Int64 >= 0 && fraction.Int64 < 1e9
	var ns int64
	if e.MtimeNsecKnown {
		ns = fraction.Int64
	}
	e.Mtime = time.Unix(seconds, ns)
}

func (e *Entry) ctimeNsSQL() any {
	return ctimeValSQL(e.Ctime)
}

func ctimeValSQL(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return t.UnixNano()
}

func (e *Entry) restoreCtime(ns sql.NullInt64) {
	if !ns.Valid {
		e.Ctime = time.Time{}
		return
	}
	e.Ctime = time.Unix(0, ns.Int64)
}

// NFSCtime returns the status change time reported over NFS, falling back to
// NFSMtime when no separate ctime was recorded.
func (e *Entry) NFSCtime() time.Time {
	if !e.Ctime.IsZero() {
		return e.Ctime
	}
	return e.NFSMtime()
}
