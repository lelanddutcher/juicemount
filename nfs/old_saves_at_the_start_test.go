package nfs

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"testing"

	"github.com/lelanddutcher/juicemount/metadata"
)

// Versions 0.5.0 to 0.5.2 left saves that wait in a way of their own. Nothing but the
// start of the app makes ordinary saves of them (metadata/accepted_saves.go has the
// rules, and their test), so a start that does not leaves them on this Mac without an
// end. The row is written here as those versions wrote it.
func TestTheStartFreesTheSavesOfAnOlderVersion(t *testing.T) {
	spool, root, db := newSpoolStoreForRecovery(t)
	t.Cleanup(spool.Stop)
	const name = "project/edit.prproj"
	body, lists := []byte("a save that was made without a link"), []byte("the block lists of the old file")
	file := dropFile(t, root, "accepted", body)
	sum, blocks := sha256.Sum256(body), sha256.Sum256(lists)
	record, err := json.Marshal(map[string]any{
		"OperationID": "op", "SourceFile": file, "Image": map[string]any{"Size": len(body), "SHA256": sum[:]},
		"Destination": map[string]any{"Path": name, "Chain": []any{
			map[string]any{"Path": "", "Inode": 1, "IsDir": true},
			map[string]any{"Path": name, "Inode": 4242, "Size": 9, "MtimeSec": 1700000000, "MtimeNsec": 123},
		}},
		"Graph": lists, "GraphDigest": hex.EncodeToString(blocks[:]),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO spool_entries(id,nfs_path,spool_file,size,sha256,drain_state,created_at,updated_at,
 replacement_witness,replacement_publication_required) VALUES(1,?,?,?,?,'ready',1,1,?,1)`, name, file, len(body), sum[:], record); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO spool_replacement_publications(spool_id,operation_id,phase,payload)
 VALUES(1,'op','queued','{"operation_id":"op","phase":"queued"}')`); err != nil {
		t.Fatal(err)
	}

	if _, err := spool.RecoverOnBoot(context.Background()); err != nil {
		t.Fatal(err)
	}

	var special int
	if err := db.QueryRow(`SELECT (SELECT count(*) FROM spool_entries WHERE replacement_witness IS NOT NULL OR replacement_publication_required<>0) +
 (SELECT count(*) FROM spool_replacement_publications)`).Scan(&special); err != nil || special != 0 {
		t.Errorf("%d records of the older version are left: %v", special, err)
	}
	base, _, err := spool.Meta().DrainBase(1)
	if err != nil || base.Kind != metadata.SpoolBaseReplace || base.Ino != 4242 || base.Len != 9 || base.Blocks != string(blocks[:]) {
		t.Errorf("the save does not know the file that it replaces: %+v %v", base, err)
	}
	if row, err := spool.Meta().LookupByPath(name); err != nil || row == nil || row.DrainState != metadata.DrainReady || row.QualificationHold != "" {
		t.Errorf("the save does not wait for its upload: %+v %v", row, err)
	}
}
