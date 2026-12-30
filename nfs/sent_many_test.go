package nfs

import (
	"sync/atomic"
	"testing"

	"golang.org/x/sys/unix"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/metadata"
)

// An upload takes the name and its answer is lost. The link is back, but the uploads wait
// (a large copy is before them), and the user saves more often than the record of sent bytes
// can hold (metadata.sentRecordsMax). None of these saves is sent. The upload of the last one
// must still know the server's file as this Mac's own: a conflict copy would show a change
// that nobody made.
func TestManySavesAfterAnUploadWithALostAnswer(t *testing.T) {
	const saves = 70
	for name, save := range map[string]func(a *offlineApp, i int, body []byte){
		"by rename": func(a *offlineApp, i int, body []byte) { a.saveByRename("x", body) },
		"in place":  func(a *offlineApp, i int, body []byte) { a.saveOver("x", body) },
		"with pauses": func(a *offlineApp, i int, body []byte) { // the save goes on
			if i == 0 {
				a.saveOver("x", body)
				return
			}
			a.quick("write into x", func() bool {
				_, fh := a.c.lookup("/x")
				_, _, ok := a.c.writeAt(fh, 0, body)
				return ok
			})
		},
	} {
		t.Run(name, func(t *testing.T) {
			var landed atomic.Bool
			replace := drainRenameReplace
			t.Cleanup(func() { drainRenameReplace = replace })
			drainRenameReplace = func(from, to string) error {
				err := replace(from, to)
				if a := offlineAppNow.Load(); a != nil && landed.CompareAndSwap(false, true) {
					a.link(false)
					pin.SetOffline(true)
					return unix.EIO
				}
				return err
			}
			a := startSentApp(t, startOfflineApp)
			a.onServer("/x", sentOld)
			a.offline()
			a.saveByRename("x", sentFirst)
			a.online()
			untilTrue(t, "the upload has landed", func() bool {
				row, err := a.spool.Meta().LookupByPath("x")
				return landed.Load() && err == nil && row != nil && row.DrainState == metadata.DrainReady
			})
			a.uploads(false)
			a.link(true)
			pin.SetOffline(false)
			for i := range saves {
				save(a, i, patternedPayload(4000, byte(10+i)))
				a.spool.sweepOnce(0) // it has ended: nothing came for some seconds
			}
			a.uploads(true)
			a.ends(map[string][]byte{"x": patternedPayload(4000, 10+saves-1)})
			a.noneKept()
		})
	}
}
