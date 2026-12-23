package nfs

import (
	"context"
	"crypto/sha256"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/metadata"
)

func TestRecoverOnBootHoldsUnfinishedBirth(t *testing.T) {
	store, err := metadata.Open(filepath.Join(t.TempDir(), "mirror.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := metadata.InitSpoolSchema(store.DB()); err != nil {
		t.Fatal(err)
	}
	meta := metadata.NewSpoolStore(store.DB())
	store.SetSpoolStore(meta)
	root := t.TempDir()
	spool, err := NewSpoolStore(root, 0, meta)
	if err != nil {
		t.Fatal(err)
	}
	defer spool.Stop()
	bornFile := filepath.Join(root, SpoolFilesSubdir, "born-private")
	const body = "last private source bytes"
	if err := os.WriteFile(bornFile, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	expected, err := store.CaptureMirror("born.mov")
	if err != nil {
		t.Fatal(err)
	}
	nonce, err := metadata.NewSpoolCustodyID()
	if err != nil {
		t.Fatal(err)
	}
	receipt, born, err := store.InsertBoundSpoolBirth(expected, metadata.MakeEntry("born.mov", false, int64(len(body)), time.Now(), 1001), bornFile, nonce)
	if err != nil {
		t.Fatal(err)
	}
	legacyFile := filepath.Join(root, SpoolFilesSubdir, "legacy-ready")
	if err := os.WriteFile(legacyFile, []byte("legacy"), 0600); err != nil {
		t.Fatal(err)
	}
	legacySum := sha256.Sum256([]byte("legacy"))
	if err := store.Insert(metadata.MakeEntry("legacy.mov", false, 6, time.Now(), 1002)); err != nil {
		t.Fatal(err)
	}
	legacyID, err := meta.Insert("legacy.mov", legacyFile)
	if err != nil {
		t.Fatal(err)
	}
	if err := meta.MarkReady(legacyID, 6, legacySum[:]); err != nil {
		t.Fatal(err)
	}
	for attempt := 0; attempt < 2; attempt++ {
		if err := store.CheckSpoolRecovery(); err != nil {
			t.Fatalf("attempt %d preflight=%v", attempt, err)
		}
		if report, err := spool.RecoverOnBoot(context.Background()); err != nil {
			t.Fatalf("attempt %d recovery=(%+v,%v)", attempt, report, err)
		}
		if got, err := os.ReadFile(bornFile); err != nil || string(got) != body {
			t.Fatalf("attempt %d source bytes=(%q,%v)", attempt, got, err)
		}
		if row := requireHeld(t, meta, receipt.SpoolID); row.SpoolFile != bornFile {
			t.Fatalf("attempt %d birth row=%+v", attempt, row)
		}
		legacy, err := meta.Get(legacyID)
		if err != nil || legacy.DrainState != metadata.DrainReady {
			t.Fatalf("attempt %d legacy index=(%+v,%v)", attempt, legacy, err)
		}
		if got := store.LookupByPath("born.mov"); got == nil || got.Version != born.Version || got.Size != int64(len(body)) {
			t.Fatalf("attempt %d mirror changed: %+v", attempt, got)
		}
	}
}
