package nfs

import (
	"bytes"
	"errors"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
)

// A write that waits for the upload of its own file tells the NFS server how far
// uploads are, so that the wait may go on only while bytes move.
func TestWriteWaitingForItsUploadCarriesProgress(t *testing.T) {
	old := reopenMaxWait
	reopenMaxWait = 50 * time.Millisecond
	t.Cleanup(func() { reopenMaxWait = old })
	_, spool, drainer, _ := newBatchWiredHandlerNoDispatch(t, 0)
	if _, err := spool.OpenWrite("first.mov"); err != nil {
		t.Fatal(err)
	}
	e, _ := spool.LookupActive("first.mov")
	if _, err := e.WriteAt(bytes.Repeat([]byte{1}, 64<<10), 0); err != nil {
		t.Fatal(err)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	drainer.DrainOnceForTest(t.Context())
	if sent := spool.sent.Load(); sent != 64<<10 {
		t.Fatalf("an upload of 64 KiB counted %d bytes", sent)
	}

	e, err := spool.OpenWrite("second.mov")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.WriteAt([]byte("part one"), 0); err != nil {
		t.Fatal(err)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	if claimed, err := spool.Meta().MarkDraining(e.ID()); err != nil || !claimed {
		t.Fatalf("claimed=%v err=%v", claimed, err)
	}
	_, err = spool.OpenWrite("second.mov")
	var upload interface{ UploadProgress() int64 }
	if !pin.IsSpoolBusy(err) || !errors.As(err, &upload) || upload.UploadProgress() != 64<<10 {
		t.Fatalf("write during the upload: %v (%T)", err, err)
	}
}
