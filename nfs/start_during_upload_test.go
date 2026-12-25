package nfs

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/metadata"
)

// The Mac app starts the uploads before it opens the listener, and opens it
// later still when the volume is late. An upload in its last step is then in
// the database with the mark that a crash also leaves.
func TestStartWhileAnUploadIsInItsLastStep(t *testing.T) {
	f := newCompletionCustodyFixture(t)
	if err := f.spool.Meta().ResetToReady(f.row.ID); err != nil { // a save that waits since the last run
		t.Fatal(err)
	}
	if _, err := f.spool.RecoverOnBoot(context.Background()); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(Config{ListenAddr: "127.0.0.1:0", FUSEPath: f.drainer.fuseRoot}, f.store)
	h := srv.Handler()
	h.SetSpool(f.spool, f.drainer)
	inLastStep, goOn := make(chan struct{}), make(chan struct{})
	f.drainer.SetOnDrainEffects(func(item metadata.DrainCommitItem, r metadata.DrainCommitResult, fd *os.File, data []byte) error {
		close(inLastStep)
		<-goOn
		return h.applyLegacyDrainEffects(item, r, fd, data)
	})
	f.drainer.Start()
	select {
	case <-inLastStep:
	case <-time.After(20 * time.Second):
		t.Fatal("the upload did not reach its last step")
	}
	err := srv.Start()
	close(goOn)
	if err != nil {
		t.Errorf("start: %v", err)
	}
	if err := srv.Stop(); err != nil {
		t.Error(err)
	}
	if !f.drainer.Stop(10 * time.Second) {
		t.Error("the drainer did not stop")
	}
	h.StopHandler()
}
