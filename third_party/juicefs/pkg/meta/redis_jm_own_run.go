//go:build !noredis
// +build !noredis

package meta

// JMOwnRun is the last run of changes of inode that only this process made
// (JuiceMount patch 0056, jm_own_run.go). false: it knows of none.
func (m *redisMeta) JMOwnRun(inode Ino) (JMOwnRun, bool) { return m.jmOwn.of(inode) }
