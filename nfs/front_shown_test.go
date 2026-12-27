//go:build linux || darwin

package nfs

import (
	"encoding/binary"
	"strings"
	"testing"

	"github.com/lelanddutcher/juicemount/cache"
	"github.com/lelanddutcher/juicemount/metadata"
)

// blockList is a file's list with one block.
func blockList(block uint64, size int) []string {
	var record [24]byte
	binary.BigEndian.PutUint64(record[4:12], block)
	binary.BigEndian.PutUint32(record[12:16], uint32(size)) //nolint:gosec // a test's file
	binary.BigEndian.PutUint32(record[20:24], uint32(size)) //nolint:gosec // the same
	return []string{string(record[:])}
}

// A save that is larger than the room goes over a file whose blocks this Mac knows. The
// server's file has the number, the length and the date of that file. Its first part is
// up already, but before it takes the name it asks the same question as every other save:
// other blocks and another change time are a teammate's version, and no answer means wait.
func TestLargeSaveComparesTheBlocksOfTheOldFile(t *testing.T) {
	old, body := patternedPayload(3<<20, 9), patternedPayload(testLarge, 1)
	known, other := blockList(7, len(old)), blockList(8, len(old))
	for what, tc := range map[string]struct {
		now   []string
		ctime bool // the change time is the one that this Mac knew
		stays bool // the server's version keeps its name
	}{
		"the same blocks":                       {now: known},
		"other blocks":                          {now: other, stays: true},
		"other blocks, the same time of change": {now: other, ctime: true},
		"no answer":                             {},
	} {
		t.Run(what, func(t *testing.T) {
			eachSmallRoom(t, func(t *testing.T, a *offlineApp) {
				fixConflictClock(t)
				redis := startVolumeRedis(t, a.nas)
				rc, err := metadata.NewRedisClient("redis://"+redis.ln.Addr().String()+"/1", a.store)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(rc.Stop)
				a.onServer("/x.mov", old)
				a.known("x.mov")
				if !a.c.fill(a.created("x.mov.tmp"), body) {
					t.Fatal(a.c.log)
				}
				a.movedAlready("x.mov.tmp")
				a.uploads(false)
				a.offline()
				if !a.c.rename("/x.mov.tmp", "/x.mov") {
					t.Fatal(a.c.log)
				}
				a.online()
				row, err := a.spool.Meta().LookupByPath("x.mov")
				if err != nil || row == nil {
					t.Fatal(row, err)
				}
				base, _, err := a.spool.Meta().DrainBase(row.ID)
				if err != nil || base.Kind != metadata.SpoolBaseReplace || base.CtimeNs >= 0 {
					t.Fatalf("the save does not go over a file that this Mac showed: %+v %v", base, err)
				}
				redis.set(func() { redis.lists = known })
				digest, err := cache.VersionOnServer(t.Context(), rc.RawDB(), base.Ino, base.Len)
				if err != nil {
					t.Fatal(err)
				}
				ctime := int64(1)
				if tc.ctime {
					ctime = a.changeTime("x.mov")
				}
				noteBlocks(t, a.store, row.ID, base, ctime, digest[:])
				redis.set(func() { redis.lists = tc.now })
				a.srv.Handler().SetRedisClient(rc)
				a.uploads(true)
				if tc.now == nil {
					untilTrue(t, "the upload has asked", func() bool {
						a.send()
						now := mustRow(t, a.spool, row.ID)
						return strings.Contains(now.LastError, "compare the file on the server")
					})
					names, read := a.server()
					for _, n := range names {
						if strings.Contains(n, " (conflict ") {
							t.Fatalf("a conflict copy without an answer: %q", names)
						}
					}
					if got := read("x.mov"); len(got) != len(old) {
						t.Fatalf("the save replaced a file that nobody compared: %d bytes", len(got))
					}
					redis.set(func() { redis.lists = known })
				}
				if tc.stays {
					a.serverHasBoth("x.mov", old, body)
				} else {
					a.allSent(map[string][]byte{"x.mov": body})
				}
			})
		})
	}
}

func (m *volumeRedis) set(change func()) {
	m.mu.Lock()
	defer m.mu.Unlock()
	change()
}

// changeTime is when the server's file changed last.
func (a *offlineApp) changeTime(name string) int64 {
	a.t.Helper()
	st, err := a.drainer.lookNow(a.drainer.nsRoute(), a.drainer.destOf(name))
	if err != nil {
		a.t.Fatal(err)
	}
	return st.Ctim.Nano()
}
