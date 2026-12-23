package nfs

import (
	"path/filepath"
	"testing"

	"github.com/lelanddutcher/juicemount/metadata"
)

// An in-place write that did not finish concerns one file. The server starts,
// and the journal keeps the row until the server's copy is known.
func TestServerStartsWithUnfinishedOnlineMutation(t *testing.T) {
	store, err := metadata.Open(filepath.Join(t.TempDir(), "mirror.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	server := NewServer(Config{ListenAddr: "127.0.0.1:0", FUSEPath: t.TempDir()}, store)
	if _, err := store.DB().Exec(`INSERT INTO online_mutations VALUES
	 ('00112233445566778899aabbccddeeff','truncate','reel.mov','store','inc',1,'backing','mount',8192,0,0,0)`); err != nil {
		t.Fatal(err)
	}
	if err := server.Start(); err != nil {
		t.Fatalf("one unfinished write stopped the volume: %v", err)
	}
	t.Cleanup(func() { _ = server.Stop() })
	if names, err := store.UnsettledOnlineWrites(); err != nil || len(names) != 1 || names[0] != "reel.mov" {
		t.Fatalf("unfinished writes = (%v, %v)", names, err)
	}
}
