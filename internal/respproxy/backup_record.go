package respproxy

// backup_record.go repairs the record of the last backup (server_rules.go). A
// juicefs backup job writes a dump only when the record is older than its
// interval, so a record dated in the future stops every dump until that date,
// and the job says nothing. A clock that was wrong once can leave one, or a
// client's own job from before the proxy kept clients away from the record.

import "time"

const (
	// recordAhead: how far the clock of the backup job may be ahead of ours.
	recordAhead = 10 * time.Minute
	// recordPause: when a new record is ahead again, the clock of the job
	// itself is ahead of ours. Removing each one would only add dumps.
	recordPause = 24 * time.Hour
)

// The field goes only while it still holds the value that was judged: the job
// can write a good one in between.
const dropRecordLua = `if redis.call('HGET', KEYS[1], ARGV[1]) == ARGV[2] then
  return redis.call('HDEL', KEYS[1], ARGV[1])
end
return 0`

// dropFutureRecord removes the record of the last backup when its date lies
// ahead. dropped is when it last did so. A record with no date in it stays: the
// backup job logs that one itself.
func (e *LeaseEngine) dropFutureRecord(dropped *time.Time) {
	key := "x" + inoStr(rootIno)
	v, err := e.side("HGET", key, lastBackupField)
	if err != nil {
		e.logf("respproxy: cannot read the record of the last backup: %v", err)
		return
	}
	now := e.now()
	at, err := time.Parse(time.RFC3339, string(v.Str))
	if err != nil || at.Sub(now) <= recordAhead {
		return
	}
	const compared = "the record of the last backup says %s, but it is %s by this proxy's clock"
	if !dropped.IsZero() && now.Sub(*dropped) < recordPause {
		e.logf("respproxy: "+compared+"; left in place, because one was removed at %s: is the clock of the server's juicefs mount ahead?",
			v.Str, now.Format(time.RFC3339), dropped.Format(time.RFC3339))
		return
	}
	n, err := e.side("EVAL", dropRecordLua, "1", key, lastBackupField, string(v.Str))
	if err != nil {
		e.logf("respproxy: "+compared+"; cannot remove it: %v", v.Str, now.Format(time.RFC3339), err)
		return
	}
	if n.Int == 1 {
		*dropped = now
		e.logf("respproxy: "+compared+"; removed, so that the server writes metadata backups again", v.Str, now.Format(time.RFC3339))
	}
}
