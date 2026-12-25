//go:build redisoptionsacceptance && latency_acceptance

package nfs

import (
	"context"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/jmengine/wire"
	"github.com/juicedata/juicefs/pkg/replaceguard"
	"github.com/lelanddutcher/juicemount/internal/enginehost"
)

// An offline save by rename is proven by the date of its local copy. A date that
// an application sets then shows at once, and the server's file gets it when the
// save is settled there.
func TestDateOfAnOfflineSaveOverAFile(t *testing.T) {
	x, spool, row := publishedSettlementSDKFixture(t, []byte("the saved bytes"))
	save, ok := spool.LookupActive(row.NFSPath)
	if !ok {
		t.Fatal("no save waits")
	}
	was := dateOnDisk(t, row.SpoolFile)
	if err := x.jfs.handler.Change(x.jfs).Chtimes(row.NFSPath, chosenDate, chosenDate); err != nil {
		t.Fatal(err)
	}
	if fi, err := x.jfs.Lstat(row.NFSPath); err != nil || !fi.ModTime().Equal(chosenDate) {
		t.Errorf("the date shown is %v, %v", fi.ModTime(), err)
	}
	if now := dateOnDisk(t, row.SpoolFile); !now.Equal(was) || save.replacement == nil {
		t.Fatalf("the accepted copy has another date: %v", now)
	}
	journal, err := spool.Meta().ReplacementPublication(row)
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := replaceguard.Decode([]byte(journal.Record))
	if err != nil {
		t.Fatal(err)
	}
	// The volume's other end, with the file that this save published.
	cl := newPubDoorClient()
	stage := receipt.Stage.Inode
	for i, dir := range []string{"media", "project"} { // media/project/clip.mov
		up, ino := uint64(i+1), uint64(i+2)
		cl.attrs[ino], cl.children[ino] = wire.Attr{Inode: ino, Type: 2, Mode: 0o755, Nlink: 2}, map[string]uint64{}
		cl.children[up][dir] = ino
	}
	cl.attrs[stage] = wire.Attr{Inode: stage, Type: 1, Mode: 0o644, Nlink: 1, Size: uint64(row.Size), Mtime: receipt.Stage.MtimeNS}
	cl.children[3]["clip.mov"] = stage
	eng := newDirectEngine(newDSource(cl, enginehost.Status{State: enginehost.StateReady}))
	t.Cleanup(func() { _ = eng.Close() })
	x.jfs.handler.engine = eng
	if err := x.jfs.handler.settleReplacement(context.Background(), row.ID); err != nil {
		t.Fatal(err)
	}
	if err := x.jfs.handler.cleanupReplacement(context.Background(), row.ID); err != nil {
		t.Fatalf("the save does not end: %v", err)
	}
	cl.mu.Lock()
	server := cl.attrs[stage].Mtime
	cl.mu.Unlock()
	mirror := x.store.LookupByPath(row.NFSPath)
	if server != chosenDate.UnixNano() || !mirror.Mtime.Equal(chosenDate) || !mirror.MtimeNsecKnown {
		t.Errorf("the server's date is %v, the row's %v (known %v)", time.Unix(0, server), mirror.Mtime, mirror.MtimeNsecKnown)
	}
}
