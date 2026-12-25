//go:build h4startupacceptance

package main

import (
	"strings"
	"testing"

	"github.com/lelanddutcher/juicemount/metadata"
	jmnfs "github.com/lelanddutcher/juicemount/nfs"
)

func TestH8PersistedPublicationHoldsOneFileAtBridgeStartup(t *testing.T) {
	for _, tc := range []struct {
		name     string
		spoolRow bool
		spoolOn  bool
	}{
		{name: "disabled with surviving row", spoolRow: true},
		{name: "disabled without surviving row"},
		{name: "enabled without surviving row", spoolOn: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, _ := h4StartupConfig(t)
			cfg.SpoolEnable = tc.spoolOn
			store := h4OpenFixtureDB(t, cfg.DBPath)
			if err := metadata.InitSpoolSchema(store.DB()); err != nil {
				t.Fatal(err)
			}
			id := int64(932)
			if tc.spoolRow {
				var err error
				id, err = metadata.NewSpoolStore(store.DB()).Insert("reel.mov", t.TempDir()+"/reel")
				if err != nil {
					t.Fatal(err)
				}
			}
			if _, err := store.DB().Exec(`INSERT INTO spool_bindings(spool_id,incarnation,phase,stage_path,publish_path)
				VALUES (?, 'original-incarnation', 'publishing', '/stage/reel', 'reel.mov')`, id); err != nil {
				t.Fatal(err)
			}
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}

			t.Cleanup(func() { _ = NFSServerStop() })
			// The fixture has no Redis, so a later step may still refuse.
			if got := h4Start(t, cfg); strings.Contains(got, "spool") {
				t.Fatalf("one unfinished save stopped the volume: %q", got)
			}
			if !tc.spoolRow {
				return
			}
			_ = NFSServerStop()
			store = h4OpenFixtureDB(t, cfg.DBPath)
			defer store.Close()
			if row, err := metadata.NewSpoolStore(store.DB()).Get(id); err != nil || row.DrainState != metadata.DrainFailed || row.QualificationHold == "" {
				t.Fatalf("row is not held: (%+v, %v)", row, err)
			}
		})
	}
}

func TestH8BridgePublicationQueryFailureCanRetry(t *testing.T) {
	cfg, _ := h4StartupConfig(t)
	store := h4OpenFixtureDB(t, cfg.DBPath)
	if err := metadata.InitSpoolSchema(store.DB()); err != nil {
		t.Fatal(err)
	}
	if _, err := store.DB().Exec(`ALTER TABLE spool_bindings RENAME COLUMN phase TO phase_missing`); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	attempts := 0
	previous := startupNFSListener
	startupNFSListener = func(server *jmnfs.Server) error {
		attempts++
		return previous(server)
	}
	t.Cleanup(func() { startupNFSListener = previous })
	t.Cleanup(func() { _ = NFSServerStop() })
	if got := h4Start(t, cfg); !strings.Contains(got, "inspect spool publication before serving") {
		t.Fatalf("query failure response = %q", got)
	}
	if attempts != 0 || !h4AssertNoNFS(t, cfg.ListenAddr) {
		t.Fatalf("query failure left listener attempts=%d", attempts)
	}
	store = h4OpenFixtureDB(t, cfg.DBPath)
	if _, err := store.DB().Exec(`ALTER TABLE spool_bindings RENAME COLUMN phase_missing TO phase`); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	if got := h4Start(t, cfg); strings.HasPrefix(got, "error:") {
		t.Fatalf("corrected retry failed: %q", got)
	}
	if attempts == 0 {
		t.Fatal("corrected retry did not start NFS")
	}
}
