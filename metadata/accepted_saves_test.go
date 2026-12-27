package metadata

import (
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"path/filepath"
	"slices"
	"testing"
)

// acceptedSave is a row as versions 0.5.0 to 0.5.2 wrote it.
type acceptedSave struct {
	state, phase string // phase "" is a row without a journal
	receipt      string // the phase in the journal's record, "" for no record
	retired      int64
	held         string
	damage       string // a part of the record that is wrong
	disposition  string
}

const (
	acceptedIno   = 4242
	acceptedStage = 777
	acceptedMtime = 1700000000*int64(1e9) + 123
)

func (a acceptedSave) insert(t *testing.T, db *sql.DB, id int64, name string) {
	t.Helper()
	file, bytes := "/spool/"+name, "the save"
	sum := sha256.Sum256([]byte(bytes))
	graph := []byte("the block lists")
	digest := sha256.Sum256(graph)
	last := map[string]any{"Path": name, "Inode": acceptedIno, "Size": 9, "MtimeSec": 1700000000, "MtimeNsec": 123}
	w := map[string]any{
		"OperationID": "op-" + name, "SourceFile": file, "Image": map[string]any{"Size": len(bytes), "SHA256": sum[:]},
		"Destination": map[string]any{"Path": name, "Chain": []any{map[string]any{"Path": "", "Inode": 1, "IsDir": true}, last}},
		"Graph":       graph, "GraphDigest": hex.EncodeToString(digest[:]),
	}
	switch a.damage {
	case "path":
		w["Destination"].(map[string]any)["Path"] = "other"
	case "bytes":
		w["Image"].(map[string]any)["SHA256"] = digest[:]
	case "blocks":
		w["GraphDigest"] = "00"
	case "file":
		last["Inode"] = 0
	case "folder":
		last["IsDir"] = true
	case "source":
		w["SourceFile"] = "/spool/other"
	}
	raw, err := json.Marshal(w)
	if err != nil {
		t.Fatal(err)
	}
	if a.damage == "json" {
		raw = []byte("{")
	}
	required := 1
	if a.phase == "" {
		required = 0
	}
	if _, err := db.Exec(`INSERT INTO spool_entries(id,nfs_path,spool_file,size,sha256,drain_state,drain_attempts,last_error,created_at,updated_at,
 replacement_witness,replacement_publication_required,wait_project,pause_since_ns,retry_after_ns,qualification_hold,retired_by)
 VALUES(?,?,?,?,?,?,3,'no answer',1,1,?,?,'proj',5,6,?,?)`, id, name, file, len(bytes), sum[:], a.state, raw, required, a.held, a.retired); err != nil {
		t.Fatal(err)
	}
	if a.phase == "" {
		return
	}
	journal := map[string]any{"operation_id": "op-" + name, "phase": a.phase}
	if a.receipt != "" {
		r, _ := json.Marshal(map[string]any{"phase": a.receipt, "image_sha256": hex.EncodeToString(sum[:]), "stage": map[string]any{"inode": acceptedStage}})
		journal["record"] = string(r)
	}
	payload, _ := json.Marshal(journal)
	if _, err := db.Exec(`INSERT INTO spool_replacement_publications(spool_id,operation_id,phase,payload)
 VALUES(?,?,?,?)`, id, "op-"+name, a.phase, payload); err != nil {
		t.Fatal(err)
	}
	if a.disposition != "" {
		if _, err := db.Exec(`INSERT INTO spool_replacement_dispositions(spool_id,operation_id,witness_sha256,journal_revision,journal_payload,state,observed_principal,observed_epoch,updated_at)
 VALUES(?,?,?,1,?,?,'other',7,0)`, id, "op-"+name, digest[:], payload, a.disposition); err != nil {
			t.Fatal(err)
		}
	}
}

// Every phase in which an older version can have left a save, and what becomes of it.
func TestAcceptedSavesBecomeOrdinaryOnes(t *testing.T) {
	const ready, done, set = string(DrainReady), string(DrainDone), string(DrainFailed)
	blocks := sha256.Sum256([]byte("the block lists"))
	over := SpoolBase{Kind: SpoolBaseReplace, Ino: acceptedIno, MtimeNs: acceptedMtime, Len: 9, Blocks: string(blocks[:])}
	beside := SpoolBase{Kind: SpoolBaseAtomicConflict}
	for name, tc := range map[string]struct {
		save    acceptedSave
		want    SpoolBase
		made    bool // the row is the upload that made the server's file
		removed bool // the local copy
	}{
		"no-journal":            {save: acceptedSave{state: ready}, want: over},
		"queued":                {save: acceptedSave{state: ready, phase: "queued"}, want: over},
		"intent":                {save: acceptedSave{state: ready, phase: "intent"}, want: over},
		"intent-waits":          {save: acceptedSave{state: ready, phase: "intent", disposition: "waiting_writer"}, want: over},
		"intent-refused":        {save: acceptedSave{state: ready, phase: "intent", disposition: "writer_changed"}, want: over},
		"intent-interrupted":    {save: acceptedSave{state: string(DrainDraining), phase: "intent"}, want: over},
		"arming":                {save: acceptedSave{state: ready, phase: "arming", receipt: "prepared"}, want: over},
		"armed":                 {save: acceptedSave{state: ready, phase: "armed", receipt: "prepared"}, want: over},
		"committed":             {save: acceptedSave{state: ready, phase: "committed", receipt: "committed"}, made: true},
		"committed-no-receipt":  {save: acceptedSave{state: ready, phase: "committed"}, want: over},
		"settled":               {save: acceptedSave{state: done, phase: "settled", receipt: "committed"}, removed: true},
		"cleaning":              {save: acceptedSave{state: done, phase: "cleaning", receipt: "committed"}, removed: true},
		"cleaned":               {save: acceptedSave{state: done, phase: "cleaned", receipt: "committed"}},
		"settled-no-receipt":    {save: acceptedSave{state: done, phase: "settled"}},
		"superseded":            {save: acceptedSave{state: ready, phase: "superseded", retired: 99}},
		"set-aside":             {save: acceptedSave{state: set, phase: "queued", held: "a reason"}, want: over},
		"damaged-json":          {save: acceptedSave{state: ready, phase: "queued", damage: "json"}, want: beside},
		"damaged-path":          {save: acceptedSave{state: ready, phase: "queued", damage: "path"}, want: beside},
		"damaged-bytes":         {save: acceptedSave{state: ready, phase: "queued", damage: "bytes"}, want: beside},
		"damaged-blocks":        {save: acceptedSave{state: ready, phase: "queued", damage: "blocks"}, want: beside},
		"damaged-file":          {save: acceptedSave{state: ready, phase: "queued", damage: "file"}, want: beside},
		"damaged-folder":        {save: acceptedSave{state: ready, phase: "queued", damage: "folder"}, want: beside},
		"damaged-source":        {save: acceptedSave{state: ready, phase: "queued", damage: "source"}, want: beside},
		"damaged-and-on-server": {save: acceptedSave{state: ready, phase: "committed", receipt: "committed", damage: "json"}, made: true},
	} {
		t.Run(name, func(t *testing.T) {
			s, db := newEmptySpool(t)
			tc.save.insert(t, db, 5, name)
			before, err := s.Get(5)
			if err != nil {
				t.Fatal(err)
			}
			var removed []string
			for range 2 { // a start that ended in the middle runs it again
				if err := s.EndAcceptedSaves(func(file string) error { removed = append(removed, file); return nil }); err != nil {
					t.Fatal(err)
				}
			}
			if want := []string{"/spool/" + name}; tc.removed != slices.Equal(removed, want) || !tc.removed && removed != nil {
				t.Fatalf("removed %v", removed)
			}
			var left int
			if err := db.QueryRow(`SELECT (SELECT count(*) FROM spool_replacement_publications) + (SELECT count(*) FROM spool_replacement_dispositions) +
 (SELECT count(*) FROM spool_entries WHERE replacement_witness IS NOT NULL OR replacement_publication_required<>0)`).Scan(&left); err != nil || left != 0 {
				t.Fatalf("%d records left: %v", left, err)
			}
			row, err := s.Get(5)
			if err != nil {
				t.Fatal(err)
			}
			if row.NFSPath != before.NFSPath || row.SpoolFile != before.SpoolFile || row.Size != before.Size || row.DrainState != before.DrainState ||
				!slices.Equal(row.SHA256, before.SHA256) || row.RetiredBy != before.RetiredBy || row.QualificationHold != before.QualificationHold {
				t.Fatalf("the save itself changed: %+v, was %+v", row, before)
			}
			base, _, err := s.DrainBase(5)
			if err != nil {
				t.Fatal(err)
			}
			switch {
			case tc.made:
				if base.Kind != SpoolBaseClaimed || base.Ino != acceptedStage || !base.Staged || base.SentSHA != string(before.SHA256) || base.SentLen != before.Size {
					t.Fatalf("base %+v is not the upload's own file", base)
				}
			case base != tc.want:
				t.Fatalf("base %+v, want %+v", base, tc.want)
			}
			waits, _ := s.WaitProject(5)
			sendable := tc.save.state == ready && tc.save.retired == 0
			if sendable && (row.DrainAttempts != 0 || row.LastError != "" || waits != "") {
				t.Fatalf("the waits of the old way are left: %d %q %q", row.DrainAttempts, row.LastError, waits)
			}
			if list, err := s.ListReady(10); err != nil || (len(list) == 1) != sendable {
				t.Fatalf("%d rows to send, %v: %v", len(list), sendable, err)
			}
		})
	}
}

// A local copy that cannot be removed does not stop the start.
func TestAcceptedSaveWhoseCopyStays(t *testing.T) {
	s, db := newEmptySpool(t)
	acceptedSave{state: string(DrainDone), phase: "settled", receipt: "committed"}.insert(t, db, 5, "a")
	if err := s.EndAcceptedSaves(func(string) error { return errors.New("no") }); err != nil {
		t.Fatal(err)
	}
}

// The block lists stay with the row, through a rename, and only for the file that
// they are of: a writer that does not know them can give the row another base.
func TestBlocksOfTheReplacedFile(t *testing.T) {
	s, db := newEmptySpool(t)
	sum := sha256.Sum256([]byte("blocks"))
	base := SpoolBase{Kind: SpoolBaseReplace, Ino: 42, MtimeNs: -5, Len: 9, CtimeNs: -17, Blocks: string(sum[:]), BlocksCtimeNs: 1234}
	is := func(id int64, want SpoolBase) {
		t.Helper()
		if got, _, err := s.DrainBase(id); err != nil || got != want {
			t.Fatalf("base %+v, want %+v: %v", got, want, err)
		}
	}
	id, err := s.InsertWithBase("a/x", "/spool/x", base, 0)
	if err != nil {
		t.Fatal(err)
	}
	is(id, base)
	moved, err := s.MigrateActivePathsWithBase("a", "b", nil)
	if err != nil || len(moved) != 1 {
		t.Fatalf("%+v: %v", moved, err)
	}
	id = moved[0].NewID
	renamed := base
	renamed.CtimeNs = 0 // the server's file moves with the row, which changes it
	is(id, renamed)
	if err := s.SetWaitingBase(id, SpoolBase{Kind: SpoolBaseReplace, Ino: 43, Len: 9}); err != nil {
		t.Fatal(err)
	}
	is(id, SpoolBase{Kind: SpoolBaseReplace, Ino: 43, Len: 9})
	if err := s.SetWaitingBase(id, base); err != nil {
		t.Fatal(err)
	}
	is(id, base)
	if _, err := db.Exec(`UPDATE spool_entries SET base_len=10 WHERE id=?`, id); err != nil { // as 0.5.2 does it
		t.Fatal(err)
	}
	other := base
	other.Len, other.Blocks, other.BlocksCtimeNs = 10, "", 0
	is(id, other)
}

func newEmptySpool(t *testing.T) (*SpoolStore, *sql.DB) {
	t.Helper()
	db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "spool.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	if err := InitSpoolSchema(db); err != nil {
		t.Fatal(err)
	}
	return NewSpoolStore(db), db
}
