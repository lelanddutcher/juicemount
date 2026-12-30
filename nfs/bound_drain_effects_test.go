package nfs

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/metadata"
)

func TestBoundEffectsPrivateRetirementFreshBody(t *testing.T) {
	base := t.TempDir()
	dbPath := filepath.Join(base, "mirror.db")
	db, err := metadata.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := metadata.InitSpoolSchema(db.DB()); err != nil {
		t.Fatal(err)
	}
	meta := metadata.NewSpoolStore(db.DB())
	db.SetSpoolStore(meta)
	spool, err := NewSpoolStore(filepath.Join(base, "spool"), 0, meta)
	if err != nil {
		t.Fatal(err)
	}
	name := "._exact.mov"
	seed := []byte("seed")
	custody, err := spool.PreparePrivateBirth(name, seed)
	if err != nil {
		t.Fatal(err)
	}
	expected, err := db.CaptureMirror(name)
	if err != nil {
		t.Fatal(err)
	}
	e := metadata.MakeEntry(name, false, int64(len(seed)), time.Unix(1700000000, 0), 901)
	birth, _, err := custody.CommitPrivateBirth(db, expected, e)
	if err != nil {
		t.Fatal(err)
	}
	body := []byte("full completed Finder body")
	if err := custody.image.Truncate(int64(len(body))); err != nil {
		t.Fatal(err)
	}
	if _, err := custody.image.WriteAt(body, 0); err != nil {
		t.Fatal(err)
	}
	if err := custody.image.Sync(); err != nil {
		t.Fatal(err)
	}
	hash := sha256.Sum256(body)
	if err := spool.meta.MarkReady(birth.SpoolID, int64(len(body)), hash[:]); err != nil {
		t.Fatal(err)
	}
	if ok, err := spool.meta.MarkDraining(birth.SpoolID); err != nil || !ok {
		t.Fatalf("claim %v %v", ok, err)
	}
	drainer, err := NewDrainer(spool, DrainerConfig{FuseRoot: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	obs, err := db.CaptureBoundMode(birth.SpoolID, birth.BirthID, name, birth.SpoolFile, birth.FileIdentity)
	if err != nil {
		t.Fatal(err)
	}
	dest := filepath.Join(t.TempDir(), "backing")
	dst, err := os.OpenFile(dest, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer dst.Close()
	if _, err := dst.Write(body); err != nil {
		t.Fatal(err)
	}
	_, dev, _, err := fdPhaseIdentity(dst)
	if err != nil {
		t.Fatal(err)
	}
	lease, err := drainer.boundPhases.begin(db, obs, custody.image, dst, dest, dev)
	if err != nil {
		t.Fatal(err)
	}
	mt := time.Unix(1800000000, 0)
	obs, err = lease.settle(mt, time.Second, nil)
	if err != nil {
		t.Fatal(err)
	}
	obs, backing, err := lease.transferBatch()
	if err != nil {
		t.Fatal(err)
	}
	item := metadata.BoundDrainCommitItem{SpoolID: birth.SpoolID, BirthID: birth.BirthID, Path: name, SpoolFile: birth.SpoolFile, FileIdentity: birth.FileIdentity, BackingIdentity: backing, Source: custody.image, FullSize: int64(len(body)), Expected: obs.Token, Mtime: mt}
	results, err := db.BatchCompleteBoundSpools([]metadata.BoundDrainCommitItem{item})
	if err != nil {
		t.Fatal(err)
	}
	if err := drainer.boundPhases.acceptBatchResults([]*boundFDPhase{lease}, results); err != nil {
		t.Fatal(err)
	}
	effects, err := lease.claimEffects(spool)
	if err != nil {
		t.Fatal(err)
	}
	if drainer.Stop(0) {
		t.Fatal("Stop dropped effects owner")
	}
	if err := effects.apply(nil, nil); err != nil {
		t.Fatal(err)
	}
	receipt := results[0]
	root := spool.root
	wrong := filepath.Join(t.TempDir(), "wrong")
	if err := os.MkdirAll(filepath.Join(wrong, "files"), 0700); err != nil {
		t.Fatal(err)
	}
	if _, err := metadata.PrepareBoundRetirement(receipt, custody.image, wrong); err == nil {
		t.Fatal("wrong root accepted")
	}
	var pending *metadata.PendingBoundEffects
	if err := effects.retire(); !errors.As(err, &pending) || !errors.Is(err, metadata.ErrBoundPublicationPending) {
		t.Fatalf("local settlement must remain pending: %v", err)
	}
	if drainer.Stop(0) {
		t.Fatal("Stop released unpublished effects")
	}
	if _, err := os.Stat(birth.SpoolFile); err != nil {
		t.Fatalf("retained image: %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, "birth-intents", birth.BirthID+".json")); err != nil {
		t.Fatalf("retained intent: %v", err)
	}
	var phase string
	if err := db.DB().QueryRow(`SELECT phase FROM bound_completion_effects WHERE spool_id=?`, birth.SpoolID).Scan(&phase); err != nil || phase != "awaiting_publication" {
		t.Fatalf("settled phase %q %v", phase, err)
	}
	if err := effects.retire(); !errors.Is(err, metadata.ErrBoundPublicationPending) {
		t.Fatalf("exact awaiting retry must remain pending: %v", err)
	}
	if _, err := db.DB().Exec(`UPDATE bound_completion_effects SET source_sha256=zeroblob(32) WHERE spool_id=?`, birth.SpoolID); err != nil {
		t.Fatal(err)
	}
	if err := effects.retire(); err == nil || errors.Is(err, metadata.ErrBoundPublicationPending) {
		t.Fatalf("mismatched awaiting digest accepted: %v", err)
	}
	if _, err := db.DB().Exec(`UPDATE bound_completion_effects SET source_sha256=? WHERE spool_id=?`, hash[:], birth.SpoolID); err != nil {
		t.Fatal(err)
	}
	// The remaining assertions cover historical retired sidecar readers. Only
	// this test fixture synthesizes that old database state; production has no
	// qualified receipt or retirement path in this slice.
	for _, q := range []string{
		`UPDATE bound_completion_effects SET phase='retired' WHERE spool_id=?`,
		`DELETE FROM spool_completion_holds WHERE spool_id=?`,
		`DELETE FROM spool_bindings WHERE spool_id=?`,
		`DELETE FROM spool_entries WHERE id=?`,
	} {
		if _, err := db.DB().Exec(q, birth.SpoolID); err != nil {
			t.Fatal(err)
		}
	}
	image, exists, valid, err := db.BoundSidecarBody(name)
	if err != nil || !exists || !valid || !bytes.Equal(image.Body, body) || image.Token != receipt.Published {
		t.Fatalf("body %+v %v %v %v", image, exists, valid, err)
	}
	h := &JuiceMountHandler{store: db, sidecar: newSidecarCache(), activeWriters: make(map[string]int)}
	served := make([]byte, len(body))
	if n, ok := h.boundSidecarServe(name, served, 0); !ok || n != len(body) || !bytes.Equal(served, body) {
		t.Fatalf("exact serve (%d,%v) %q", n, ok, served)
	}
	seeded, seedToken, ok := h.offlineBoundMetadataSeed(name)
	if !ok || !bytes.Equal(seeded, body) || seedToken != receipt.Published {
		t.Fatalf("exact seed %q %+v %v", seeded, seedToken, ok)
	}
	h.activeWriters[name] = 1
	if n, ok := h.boundSidecarServe(name, served, 0); ok || n != 0 {
		t.Fatal("served during active write")
	}
	if _, _, ok := h.offlineBoundMetadataSeed(name); ok {
		t.Fatal("seeded during active write")
	}
	delete(h.activeWriters, name)
	if err := db.UpdateMode(name, 0600); err != nil {
		t.Fatal(err)
	}
	modeBody, exists, valid, err := db.BoundSidecarBody(name)
	if err != nil || !exists || !valid || !bytes.Equal(modeBody.Body, body) || modeBody.Token.Revision != receipt.Published.Revision+1 {
		t.Fatalf("mode-only body %+v %v %v %v", modeBody, exists, valid, err)
	}
	spool.Stop()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	fresh, err := metadata.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer fresh.Close()
	got, exists, valid, err := fresh.BoundSidecarBody(name)
	if err != nil || !exists || !valid || !bytes.Equal(got.Body, body) || got.Token != modeBody.Token {
		t.Fatalf("fresh body %+v %v %v %v", got, exists, valid, err)
	}
	freshHandler := &JuiceMountHandler{store: fresh, sidecar: newSidecarCache()}
	other := bytes.Repeat([]byte{'S'}, len(body))
	freshHandler.sidecar.put(name, body, mt.UnixNano(), int64(len(body))) // weak fallback must not qualify bound generation
	successor := metadata.MakeEntry(name, false, int64(len(body)), mt, 902)
	successor.Mode = 0644
	if err := fresh.Insert(successor); err != nil {
		t.Fatal(err)
	}
	current := fresh.LookupByPath(name)
	if current == nil || current.Version.Incarnation == got.Token.Incarnation || current.Size != int64(len(body)) || current.Mtime.Unix() != mt.Unix() || current.Mode != 0644 {
		t.Fatalf("successor %+v", current)
	}
	if n, ok := freshHandler.boundSidecarServe(name, served, 0); ok || n != 0 {
		t.Fatal("served predecessor after same-tag successor")
	}
	if _, _, ok := freshHandler.offlineBoundMetadataSeed(name); ok {
		t.Fatal("seeded predecessor after same-tag successor")
	}
	if _, err := fresh.PublishExpected(got.Token, metadata.MakeEntry(name, false, int64(len(other)), mt, 903)); err == nil {
		t.Fatal("stale seed token passed producer CAS")
	}
}

func TestBoundEffectsTerminalSQLFailureRetainsLease(t *testing.T) {
	base := t.TempDir()
	dbPath := filepath.Join(base, "mirror.db")
	db, err := metadata.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := metadata.InitSpoolSchema(db.DB()); err != nil {
		t.Fatal(err)
	}
	meta := metadata.NewSpoolStore(db.DB())
	db.SetSpoolStore(meta)
	spool, err := NewSpoolStore(filepath.Join(base, "spool"), 0, meta)
	if err != nil {
		t.Fatal(err)
	}
	name := "._exact.mov"
	seed := []byte("seed")
	custody, err := spool.PreparePrivateBirth(name, seed)
	if err != nil {
		t.Fatal(err)
	}
	expected, err := db.CaptureMirror(name)
	if err != nil {
		t.Fatal(err)
	}
	e := metadata.MakeEntry(name, false, int64(len(seed)), time.Unix(1700000000, 0), 901)
	birth, _, err := custody.CommitPrivateBirth(db, expected, e)
	if err != nil {
		t.Fatal(err)
	}
	body := []byte("full completed Finder body")
	if err := custody.image.Truncate(int64(len(body))); err != nil {
		t.Fatal(err)
	}
	if _, err := custody.image.WriteAt(body, 0); err != nil {
		t.Fatal(err)
	}
	if err := custody.image.Sync(); err != nil {
		t.Fatal(err)
	}
	hash := sha256.Sum256(body)
	if err := spool.meta.MarkReady(birth.SpoolID, int64(len(body)), hash[:]); err != nil {
		t.Fatal(err)
	}
	if ok, err := spool.meta.MarkDraining(birth.SpoolID); err != nil || !ok {
		t.Fatalf("claim %v %v", ok, err)
	}
	drainer, err := NewDrainer(spool, DrainerConfig{FuseRoot: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	obs, err := db.CaptureBoundMode(birth.SpoolID, birth.BirthID, name, birth.SpoolFile, birth.FileIdentity)
	if err != nil {
		t.Fatal(err)
	}
	dest := filepath.Join(t.TempDir(), "backing")
	dst, err := os.OpenFile(dest, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer dst.Close()
	if _, err := dst.Write(body); err != nil {
		t.Fatal(err)
	}
	_, dev, _, err := fdPhaseIdentity(dst)
	if err != nil {
		t.Fatal(err)
	}
	lease, err := drainer.boundPhases.begin(db, obs, custody.image, dst, dest, dev)
	if err != nil {
		t.Fatal(err)
	}
	mt := time.Unix(1800000000, 0)
	obs, err = lease.settle(mt, time.Second, nil)
	if err != nil {
		t.Fatal(err)
	}
	obs, backing, err := lease.transferBatch()
	if err != nil {
		t.Fatal(err)
	}
	item := metadata.BoundDrainCommitItem{SpoolID: birth.SpoolID, BirthID: birth.BirthID, Path: name, SpoolFile: birth.SpoolFile, FileIdentity: birth.FileIdentity, BackingIdentity: backing, Source: custody.image, FullSize: int64(len(body)), Expected: obs.Token, Mtime: mt}
	results, err := db.BatchCompleteBoundSpools([]metadata.BoundDrainCommitItem{item})
	if err != nil {
		t.Fatal(err)
	}
	if err := drainer.boundPhases.acceptBatchResults([]*boundFDPhase{lease}, results); err != nil {
		t.Fatal(err)
	}
	effects, err := lease.claimEffects(spool)
	if err != nil {
		t.Fatal(err)
	}
	if drainer.Stop(0) {
		t.Fatal("Stop dropped effects owner")
	}
	if err := effects.apply(nil, nil); err != nil {
		t.Fatal(err)
	}
	receipt := results[0]
	_ = receipt
	before, _ := spool.Capacity()
	if _, err := db.DB().Exec(`CREATE TRIGGER refuse_bound_settle BEFORE UPDATE OF phase ON bound_completion_effects WHEN NEW.phase='awaiting_publication' BEGIN SELECT RAISE(ABORT,'settle denied'); END`); err != nil {
		t.Fatal(err)
	}
	err = effects.retire()
	var pending *metadata.PendingBoundEffects
	if !errors.As(err, &pending) {
		t.Fatalf("expected typed pending, got %v", err)
	}
	if drainer.Stop(0) {
		t.Fatal("Stop dropped uncertain source")
	}
	after, _ := spool.Capacity()
	if after != before {
		t.Fatalf("capacity released %d -> %d", before, after)
	}
	if _, err := custody.image.Stat(); err != nil {
		t.Fatalf("source FD lost %v", err)
	}
	if info, err := custody.image.Stat(); err != nil {
		t.Fatal(err)
	} else if st, ok := info.Sys().(*syscall.Stat_t); !ok || st.Nlink != 1 {
		t.Fatalf("source not retained linked: %+v", info.Sys())
	}
	if _, err := os.Stat(birth.SpoolFile); err != nil {
		t.Fatalf("image path missing: %v", err)
	}
	if _, err := os.Stat(filepath.Join(spool.root, "birth-intents", birth.BirthID+".json")); err != nil {
		t.Fatalf("intent path missing: %v", err)
	}
	row, err := spool.meta.Get(birth.SpoolID)
	if err != nil || row.DrainState != metadata.DrainDone {
		t.Fatalf("row %+v %v", row, err)
	}
	var holds int
	if err := db.DB().QueryRow(`SELECT count(*) FROM spool_completion_holds WHERE spool_id=?`, birth.SpoolID).Scan(&holds); err != nil || holds != 1 {
		t.Fatalf("hold %d %v", holds, err)
	}
	var phase string
	var durable []byte
	if err := db.DB().QueryRow(`SELECT phase,sidecar_body FROM bound_completion_effects WHERE spool_id=?`, birth.SpoolID).Scan(&phase, &durable); err != nil || phase != "ready" || !bytes.Equal(durable, body) {
		t.Fatalf("ready effects %q %q %v", phase, durable, err)
	}
	if err := effects.retire(); !errors.As(err, &pending) {
		t.Fatalf("failed local transition retry claimed settlement: %v", err)
	}
	if drainer.Stop(0) {
		t.Fatal("retry released uncertain lease")
	}
}

func TestBoundEffectsDelayedInvalidationPreservesSuccessor(t *testing.T) {
	base := t.TempDir()
	dbPath := filepath.Join(base, "mirror.db")
	db, err := metadata.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := metadata.InitSpoolSchema(db.DB()); err != nil {
		t.Fatal(err)
	}
	meta := metadata.NewSpoolStore(db.DB())
	db.SetSpoolStore(meta)
	spool, err := NewSpoolStore(filepath.Join(base, "spool"), 0, meta)
	if err != nil {
		t.Fatal(err)
	}
	name := "._exact.mov"
	seed := []byte("seed")
	custody, err := spool.PreparePrivateBirth(name, seed)
	if err != nil {
		t.Fatal(err)
	}
	expected, err := db.CaptureMirror(name)
	if err != nil {
		t.Fatal(err)
	}
	e := metadata.MakeEntry(name, false, int64(len(seed)), time.Unix(1700000000, 0), 901)
	birth, _, err := custody.CommitPrivateBirth(db, expected, e)
	if err != nil {
		t.Fatal(err)
	}
	body := []byte("full completed Finder body")
	if err := custody.image.Truncate(int64(len(body))); err != nil {
		t.Fatal(err)
	}
	if _, err := custody.image.WriteAt(body, 0); err != nil {
		t.Fatal(err)
	}
	if err := custody.image.Sync(); err != nil {
		t.Fatal(err)
	}
	hash := sha256.Sum256(body)
	if err := spool.meta.MarkReady(birth.SpoolID, int64(len(body)), hash[:]); err != nil {
		t.Fatal(err)
	}
	if ok, err := spool.meta.MarkDraining(birth.SpoolID); err != nil || !ok {
		t.Fatalf("claim %v %v", ok, err)
	}
	drainer, err := NewDrainer(spool, DrainerConfig{FuseRoot: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	obs, err := db.CaptureBoundMode(birth.SpoolID, birth.BirthID, name, birth.SpoolFile, birth.FileIdentity)
	if err != nil {
		t.Fatal(err)
	}
	dest := filepath.Join(t.TempDir(), "backing")
	dst, err := os.OpenFile(dest, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer dst.Close()
	if _, err := dst.Write(body); err != nil {
		t.Fatal(err)
	}
	_, dev, _, err := fdPhaseIdentity(dst)
	if err != nil {
		t.Fatal(err)
	}
	lease, err := drainer.boundPhases.begin(db, obs, custody.image, dst, dest, dev)
	if err != nil {
		t.Fatal(err)
	}
	mt := time.Unix(1800000000, 0)
	obs, err = lease.settle(mt, time.Second, nil)
	if err != nil {
		t.Fatal(err)
	}
	obs, backing, err := lease.transferBatch()
	if err != nil {
		t.Fatal(err)
	}
	item := metadata.BoundDrainCommitItem{SpoolID: birth.SpoolID, BirthID: birth.BirthID, Path: name, SpoolFile: birth.SpoolFile, FileIdentity: birth.FileIdentity, BackingIdentity: backing, Source: custody.image, FullSize: int64(len(body)), Expected: obs.Token, Mtime: mt}
	results, err := db.BatchCompleteBoundSpools([]metadata.BoundDrainCommitItem{item})
	if err != nil {
		t.Fatal(err)
	}
	if err := drainer.boundPhases.acceptBatchResults([]*boundFDPhase{lease}, results); err != nil {
		t.Fatal(err)
	}
	effects, err := lease.claimEffects(spool)
	if err != nil {
		t.Fatal(err)
	}
	if drainer.Stop(0) {
		t.Fatal("Stop dropped effects owner")
	}
	receipt := results[0]
	_ = receipt
	mb := NewMemoryBuffer(1<<20, 8<<20)
	defer mb.Stop()
	fuseFile := filepath.Join(t.TempDir(), "sidecar-source")
	if err := os.WriteFile(fuseFile, body, 0600); err != nil {
		t.Fatal(err)
	}
	waitBody := func(want []byte) {
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if got := mb.Get(name, int64(len(want)), fuseFile); bytes.Equal(got, want) {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("memory buffer never loaded %q", want)
	}
	mb.Get(name, int64(len(body)), fuseFile)
	waitBody(body)
	h := &JuiceMountHandler{store: db, memBuf: mb, sidecar: newSidecarCache()}
	h.sidecar.put(name, body, mt.UnixNano(), int64(len(body)))
	beforeMem, beforeSide := mb.captureEntry(name), h.sidecar.captureEntry(name)
	paused := make(chan struct{})
	resume := make(chan struct{})
	done := make(chan error, 1)
	effects.testBeforeCacheInvalidate = func() { close(paused); <-resume }
	go func() { done <- effects.apply(h, nil) }()
	select {
	case <-paused:
	case err := <-done:
		t.Fatalf("apply returned before invalidation: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("effects did not reach invalidation barrier")
	}
	successorBody := bytes.Repeat([]byte{'S'}, len(body))
	successor := metadata.MakeEntry(name, false, int64(len(body)), mt, 902)
	successor.Mode = 0600
	if err := db.Insert(successor); err != nil {
		t.Fatal(err)
	}
	current := db.LookupByPath(name)
	if current == nil || current.Version.Incarnation == receipt.Published.Incarnation || current.Size != int64(len(body)) || current.Mtime.Unix() != mt.Unix() || current.Mode != 0600 {
		t.Fatalf("successor %+v", current)
	}
	h.sidecar.put(name, successorBody, mt.UnixNano(), int64(len(body)))
	mb.Invalidate(name)
	if err := os.WriteFile(fuseFile, successorBody, 0600); err != nil {
		t.Fatal(err)
	}
	mb.Get(name, int64(len(body)), fuseFile)
	waitBody(successorBody)
	afterMem, afterSide := mb.captureEntry(name), h.sidecar.captureEntry(name)
	if afterMem == nil || afterSide == nil || afterMem == beforeMem || afterSide == beforeSide {
		t.Fatal("successor cache objects not published")
	}
	close(resume)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("apply %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("effects did not finish")
	}
	if got := db.LookupByPath(name); got == nil || got.Version != current.Version || got.Mode != 0600 {
		t.Fatalf("successor mirror lost %+v", got)
	}
	if got, ok := h.sidecar.get(name, mt.UnixNano(), int64(len(body))); !ok || !bytes.Equal(got, successorBody) {
		t.Fatalf("successor sidecar %q %v", got, ok)
	}
	if got := mb.Get(name, int64(len(body)), fuseFile); !bytes.Equal(got, successorBody) {
		t.Fatalf("successor mem %q", got)
	}
	if mb.captureEntry(name) != afterMem || h.sidecar.captureEntry(name) != afterSide {
		t.Fatal("predecessor invalidated successor object")
	}
}

// P54 runs two explicit local-settlement modes in separate persistent fixtures.
// The child exits with open source and database descriptors after SQL.
