package metadata

import (
	"bytes"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestLateRenamesPersistenceAndExpiry(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "meta.db")
	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	// InitSpoolSchema must be idempotent for late_rename_observations.
	if err := InitSpoolSchema(st.DB()); err != nil {
		t.Fatalf("InitSpoolSchema 1: %v", err)
	}
	if err := InitSpoolSchema(st.DB()); err != nil {
		t.Fatalf("InitSpoolSchema 2: %v", err)
	}

	spool := NewSpoolStore(st.DB())
	now := time.Now().UnixNano()
	ttl := int64(2 * time.Minute)

	// Binary principal with NUL bytes (AUTH_SYS XDR) and synthetic high-bit folder inode.
	k1 := LateRenameKey{
		Principal:     "1:\x00\x00\x00\x00\x00\x00\x01\xf5",
		FromParentIno: (1 << 63) | 42,
		FromName:      "x.tmp",
		ToParentIno:   (1 << 63) | 42,
		ToName:        "x",
	}
	kExpired := LateRenameKey{
		Principal:     "0:",
		FromParentIno: 1,
		FromName:      "old.tmp",
		ToParentIno:   1,
		ToName:        "old",
	}
	rows := []LateRenameRow{
		{Key: k1, ObservedAtNs: now, ExpiresAtNs: now + ttl, Payload: []byte(`{"v":1}`)},
		{Key: kExpired, ObservedAtNs: now - 2*ttl, ExpiresAtNs: now - ttl, Payload: []byte(`{"v":1}`)},
	}
	if err := spool.SyncLateRenames(rows, nil, 0); err != nil {
		t.Fatalf("SyncLateRenames: %v", err)
	}
	// Inject a corrupted non-hex principal row directly; LoadLateRenames must drop it cleanly.
	if _, err := st.DB().Exec(`INSERT INTO late_rename_observations
 (principal, from_parent_ino, from_fallback, from_name, to_parent_ino, to_fallback, to_name, observed_at_ns, expires_at_ns, payload)
 VALUES('not-valid-hex!', 1, '', 'bad.tmp', 1, '', 'bad', ?, ?, ?)`, now, now+ttl, []byte(`{}`)); err != nil {
		t.Fatalf("insert corrupt principal row: %v", err)
	}

	loaded, err := spool.LoadLateRenames(now)
	if err != nil {
		t.Fatalf("LoadLateRenames: %v", err)
	}
	if len(loaded) != 1 {
		t.Fatalf("loaded %d rows, want 1: %+v", len(loaded), loaded)
	}
	if loaded[0].Key != k1 || !bytes.Equal(loaded[0].Payload, []byte(`{"v":1}`)) {
		t.Fatalf("loaded mismatch: got %+v, want key=%+v", loaded[0], k1)
	}
	if n, err := spool.CountLateRenames(); err != nil || n != 1 {
		t.Fatalf("CountLateRenames after load prune: n=%d err=%v, want 1", n, err)
	}

	// DeleteExpiredLateRenames prunes after TTL.
	deleted, err := spool.DeleteExpiredLateRenames(now + ttl)
	if err != nil || deleted != 1 {
		t.Fatalf("DeleteExpiredLateRenames: deleted=%d err=%v, want 1", deleted, err)
	}
	if n, err := spool.CountLateRenames(); err != nil || n != 0 {
		t.Fatalf("CountLateRenames after expiry: n=%d err=%v, want 0", n, err)
	}
}

func TestLateRenamesConcurrentAndClosedDBSafe(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "meta.db")
	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := InitSpoolSchema(st.DB()); err != nil {
		t.Fatalf("InitSpoolSchema: %v", err)
	}
	spool := NewSpoolStore(st.DB())
	now := time.Now().UnixNano()
	ttl := int64(2 * time.Minute)

	var wg sync.WaitGroup
	for i := range 6 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			k := LateRenameKey{
				Principal:     "0:",
				FromParentIno: uint64(100 + id),
				FromName:      "a.tmp",
				ToParentIno:   uint64(100 + id),
				ToName:        "a",
			}
			for j := range 20 {
				row := LateRenameRow{
					Key:          k,
					ObservedAtNs: now + int64(j),
					ExpiresAtNs:  now + ttl + int64(j),
					Payload:      []byte(`{"v":1}`),
				}
				if err := spool.SyncLateRenames([]LateRenameRow{row}, nil, 0); err != nil {
					t.Errorf("upsert: %v", err)
					return
				}
				if j%3 == 0 {
					if _, err := spool.LoadLateRenames(now); err != nil {
						t.Errorf("load: %v", err)
						return
					}
				}
				if err := spool.SyncLateRenames(nil, []LateRenameKey{k}, 0); err != nil {
					t.Errorf("delete: %v", err)
					return
				}
			}
		}(i)
	}
	wg.Wait()

	if n, err := spool.CountLateRenames(); err != nil || n != 0 {
		t.Fatalf("CountLateRenames after concurrent cycle: n=%d err=%v, want 0", n, err)
	}

	// Closing DB must return errors cleanly without panicking.
	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := spool.LoadLateRenames(now); err == nil {
		t.Fatal("expected error from LoadLateRenames on closed DB")
	}
	if err := spool.SyncLateRenames([]LateRenameRow{{Key: LateRenameKey{FromParentIno: 1, FromName: "a", ToParentIno: 1, ToName: "b"}, ObservedAtNs: now, ExpiresAtNs: now + ttl, Payload: []byte("{}")}}, nil, 0); err == nil {
		t.Fatal("expected error from SyncLateRenames on closed DB")
	}
}
