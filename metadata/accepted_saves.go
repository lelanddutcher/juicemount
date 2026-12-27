package metadata

import (
	"bytes"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
)

// Saves of an older version that waited in a way of their own.
//
// Versions 0.5.0 to 0.5.2 kept a save that was made without a link, over a file that
// this Mac had read, as an "accepted image". Only a special request to the server's
// proxy could publish it, and the proxy refuses that request in its default mode. So
// the save waited without an end, and the next save over the same file failed.
//
// Every save goes up in one way now. The start makes an ordinary waiting save of each
// accepted image, with the version of the file that its record names. The upload then
// replaces that version, or keeps both when the server has another one.
//
//	phase of the record        what the row becomes
//	none, queued, intent,      waits, over the version that the record names: the
//	arming                     server's file was not touched
//	armed                      the same: the replacing rename may have been done. The
//	                           upload finds its own bytes under the name (landed)
//	committed                  waits, as the upload that made the server's file: the
//	                           next look finds that file and ends the save
//	settled, cleaning, cleaned on the server and in the list; only the local copy goes
//	superseded                 stays retired: a later save of this Mac replaced it
//	damaged                    waits, for a name beside the server's file
//
// A row that an older version set aside stays so, but can be sent or taken out.

// acceptedRecord is what the start needs of a record. The old versions wrote it as
// JSON with these names (spool_entries.replacement_witness).
type acceptedRecord struct {
	SourceFile  string
	Image       struct{ SHA256 []byte }
	Destination struct {
		Path  string
		Chain []struct {
			Path      string
			Inode     uint64
			Size      int64
			MtimeSec  int64
			MtimeNsec uint32
			IsDir     bool
		}
	}
	Graph       []byte
	GraphDigest string
}

// acceptedJournal is how far the special way had come (spool_replacement_publications).
type acceptedJournal struct {
	Phase  string `json:"phase"`
	Record string `json:"record"`
}

type acceptedRow struct {
	id                      int64
	path, file, state, held string
	size, retired           int64
	sum, record             []byte
	phase                   sql.NullString
	journal                 []byte
}

// over is the version that the save replaces, and false when the record is damaged.
func (r *acceptedRow) over() (SpoolBase, bool) {
	var w acceptedRecord
	if json.Unmarshal(r.record, &w) != nil || w.Destination.Path != r.path || w.SourceFile != r.file ||
		!bytes.Equal(w.Image.SHA256, r.sum) || len(w.Destination.Chain) == 0 {
		return SpoolBase{}, false
	}
	file := w.Destination.Chain[len(w.Destination.Chain)-1]
	blocks := sha256.Sum256(w.Graph)
	if file.Path != r.path || file.IsDir || file.Inode <= 1 || file.Inode > 1<<62 || file.Size < 0 || file.MtimeNsec >= 1e9 ||
		file.MtimeSec < 0 || file.MtimeSec > 1<<33 || hex.EncodeToString(blocks[:]) != w.GraphDigest {
		return SpoolBase{}, false
	}
	return SpoolBase{Kind: SpoolBaseReplace, Ino: file.Inode, MtimeNs: file.MtimeSec*1e9 + int64(file.MtimeNsec), Len: file.Size,
		Blocks: string(blocks[:])}, true
}

// made is the server's file that the special way made of the save, 0 when the journal
// does not say it.
func (r *acceptedRow) made() uint64 {
	var j acceptedJournal
	var receipt struct {
		Phase string `json:"phase"`
		Sum   string `json:"image_sha256"`
		Stage struct {
			Inode uint64 `json:"inode"`
		} `json:"stage"`
	}
	if json.Unmarshal(r.journal, &j) != nil || j.Phase != r.phase.String || json.Unmarshal([]byte(j.Record), &receipt) != nil ||
		receipt.Phase != "committed" || receipt.Sum != hex.EncodeToString(r.sum) || receipt.Stage.Inode <= 1 || receipt.Stage.Inode > 1<<62 {
		return 0
	}
	return receipt.Stage.Inode
}

// onServer reports that the save had come to its end on the server.
func (r *acceptedRow) onServer() bool {
	return r.state == string(DrainDone) && (r.phase.String == "settled" || r.phase.String == "cleaning") && r.made() != 0
}

// EndAcceptedSaves makes ordinary saves of all accepted images. remove deletes the
// local copy of one that is on the server. Run it at the start, before anything else
// looks at the rows. An error means that the database failed, never one record.
func (s *SpoolStore) EndAcceptedSaves(remove func(file string) error) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	rows, err := s.acceptedRows()
	if err != nil || len(rows) == 0 {
		return err
	}
	for _, r := range rows {
		if !r.onServer() {
			continue
		}
		if err := remove(r.file); err != nil { // the start lists it as a file without a receipt
			jmlog.Warn("spool: the local copy of an uploaded save stays", "path", r.path, "file", r.file, "error", err.Error())
		}
	}
	err = s.flushedTx(func(tx *sql.Tx) error {
		for _, r := range rows {
			if err := endAccepted(tx, r); err != nil {
				return fmt.Errorf("row %d: %w", r.id, err)
			}
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("saves of an older version: %w", err)
	}
	return nil
}

func (s *SpoolStore) acceptedRows() ([]*acceptedRow, error) {
	rows, err := s.db.Query(`SELECT r.id, r.nfs_path, r.spool_file, r.drain_state, r.qualification_hold, r.size, r.retired_by, r.sha256,
 r.replacement_witness, p.phase, p.payload
 FROM spool_entries r LEFT JOIN spool_replacement_publications p ON p.spool_id=r.id
 WHERE r.replacement_witness IS NOT NULL OR r.replacement_publication_required<>0 OR p.spool_id IS NOT NULL ORDER BY r.id`)
	if err != nil {
		return nil, fmt.Errorf("saves of an older version: %w", err)
	}
	defer rows.Close()
	var out []*acceptedRow
	for rows.Next() {
		r := new(acceptedRow)
		if err := rows.Scan(&r.id, &r.path, &r.file, &r.state, &r.held, &r.size, &r.retired, &r.sum, &r.record, &r.phase, &r.journal); err != nil {
			return nil, fmt.Errorf("saves of an older version: %w", err)
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func endAccepted(tx *sql.Tx, r *acceptedRow) error {
	if _, err := tx.Exec(`UPDATE spool_entries SET replacement_witness=NULL, replacement_publication_required=0 WHERE id=?`, r.id); err != nil {
		return err
	}
	// The next start of an older version must not take the row for one of its own.
	for _, table := range []string{"spool_replacement_publications", "spool_replacement_dispositions"} {
		if _, err := tx.Exec(`DELETE FROM `+table+` WHERE spool_id=?`, r.id); err != nil {
			return err
		}
	}
	if r.retired != 0 || r.state == string(DrainDone) {
		return nil
	}
	base, known := r.over()
	var sent []byte
	var sentLen int64
	switch made := r.made(); {
	case r.phase.String == "committed" && made != 0:
		base, sent, sentLen = SpoolBase{Kind: SpoolBaseClaimed, Ino: made, Staged: true}, r.sum, r.size
	case !known:
		base = SpoolBase{Kind: SpoolBaseAtomicConflict}
	}
	ino, mtime, ctime, length := base.columns()
	if _, err := tx.Exec(`UPDATE spool_entries SET base_ino=?, base_mtime_ns=?, base_ctime_ns=?, base_len=?, claim_ctime_ns=0, base_blocks=?,
 claim_sha256=?, claim_size=?, claim_done=0, claim_earlier=NULL, updated_at=? WHERE id=?`,
		ino, mtime, ctime, length, base.blocksColumn(), sent, sentLen, time.Now().Unix(), r.id); err != nil {
		return err
	}
	if r.held == "" {
		// Its waits and its messages were of the special way.
		if _, err := tx.Exec(`UPDATE spool_entries SET drain_attempts=0, last_error='', wait_project='', pause_since_ns=0, retry_after_ns=0 WHERE id=?`, r.id); err != nil {
			return err
		}
	}
	jmlog.Info("spool: a save of an older version now waits like every other save", "path", r.path, "spool_id", r.id,
		"phase", r.phase.String, "over", base.Kind.String())
	return nil
}
