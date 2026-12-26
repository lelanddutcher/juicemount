package nfs

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"slices"
	"syscall"
	"time"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
	"github.com/lelanddutcher/juicemount/internal/keptfiles"
	"github.com/lelanddutcher/juicemount/metadata"
)

// Saves that are listed as failed, and the three things a person can do with
// them: upload again (RetryFailed), move to this Mac (TakeOutKept), or delete
// (DiscardFailed). All three use FailedSaves, so a button never does something
// else than the list says.

// FailedKind says what is left of a failed save and what can be done with it.
type FailedKind string

const (
	// FailedRetry: the local copy is whole and an upload can start again.
	FailedRetry FailedKind = "retry"
	// FailedKept: nothing uploads this local copy any more. It can be the only
	// copy of the save, so a person moves it to this Mac or deletes it.
	FailedKept FailedKind = "kept"
	// FailedNoName: a file in the spool folder that this database does not know.
	// Its row may be in another database (setAsideFile), so nothing touches it.
	FailedNoName FailedKind = "no_name"
	// FailedElsewhere: these bytes are on the server under another name, or are
	// a preview that is made again. Deleting them loses nothing.
	FailedElsewhere FailedKind = "elsewhere"
	// FailedGone: no local copy is left; the entry is only a message.
	FailedGone FailedKind = "gone"
)

// FailedSave is one failed save as the menu lists it.
type FailedSave struct {
	Path string     `json:"path"`
	Kind FailedKind `json:"kind"`
	// Size is the length of the local copy, and Allocated what the disk holds of
	// it. Less than the length means that a part was never written here.
	Size            int64  `json:"size"`
	Allocated       int64  `json:"allocated"`
	OnServer        int64  `json:"on_server"` // bytes that are only in a hidden file there (front.go)
	MaybeIncomplete bool   `json:"may_be_incomplete"`
	Attempts        int    `json:"attempts"`
	LastError       string `json:"last_error"`
	// ServerIncomplete: an upload stopped while it rewrote the server's file.
	ServerIncomplete bool `json:"server_incomplete"`

	half  uint64 // the number of that file on the server
	file  string // the local copy, "" when there is none
	row   *metadata.SpoolRow
	mtime int64
}

// localCopy finds the bytes of a failed row: at their place, or in quarantine/
// after a failed checksum (QuarantineDrain does not change the row's file).
func (s *SpoolStore) localCopy(r *metadata.SpoolRow) (string, os.FileInfo) {
	if r.SpoolFile == "" {
		return "", nil
	}
	places := []string{r.SpoolFile}
	if r.QualificationHold != "" {
		places = append(places, filepath.Join(s.root, "quarantine", filepath.Base(r.SpoolFile)))
	}
	for _, file := range places {
		if fi, err := os.Lstat(file); err == nil && fi.Mode().IsRegular() {
			return file, fi
		}
	}
	return "", nil
}

func (s *SpoolStore) measure(f *FailedSave, file string, fi os.FileInfo) {
	f.file, f.Size, f.Allocated, f.mtime = file, fi.Size(), fi.Size(), fi.ModTime().UnixNano()
	if st, ok := fi.Sys().(*syscall.Stat_t); ok {
		f.Allocated = min(int64(st.Blocks)*512, f.Size) //nolint:unconvert // int64 on Darwin and Linux
	}
	f.OnServer = s.onServer(file, f.Path)
	f.MaybeIncomplete = f.Allocated+f.OnServer < f.Size
}

// FailedSaves lists every failed save, the newest first.
func (s *SpoolStore) FailedSaves() ([]FailedSave, error) {
	rows, err := s.meta.ListForStatus(time.Now().Add(time.Hour)) // no finished rows
	if err != nil {
		return nil, err
	}
	out := []FailedSave{}
	for i := len(rows) - 1; i >= 0; i-- {
		r := rows[i]
		if r.DrainState != metadata.DrainFailed {
			continue
		}
		if why, _ := s.isUnread(r.ID); why != "" {
			continue // it did not fail; it waits
		}
		f := FailedSave{Path: r.NFSPath, Size: r.Size, Attempts: r.DrainAttempts, LastError: r.LastError, row: r}
		file, fi := s.localCopy(r)
		if fi != nil {
			s.measure(&f, file, fi)
		}
		can, _ := s.canUploadAgain(r, false)
		switch {
		case fi == nil:
			f.Kind = FailedGone
		case isConflictCopyFailure(r.LastError), isDeclinedReason(r.LastError):
			f.Kind = FailedElsewhere
		case can:
			f.Kind = FailedRetry
		default:
			f.Kind = FailedKept
		}
		f.half = s.halfWrittenFor(r)
		f.ServerIncomplete = f.half != 0
		out = append(out, f)
	}
	files, err := s.meta.ListSetAsideFiles(1 << 30)
	if err != nil {
		return nil, err
	}
	for _, a := range files {
		fi, err := os.Lstat(a.File)
		if err != nil {
			continue // the user took it out of the folder
		}
		f := FailedSave{Path: a.Path, Kind: FailedKept, Size: a.Size, LastError: a.Reason, file: a.File}
		if fi.Mode().IsRegular() {
			s.measure(&f, a.File, fi)
		}
		if a.Path == "" || !fi.Mode().IsRegular() {
			f.Path, f.Kind = filepath.Base(a.File), FailedNoName
		}
		out = append(out, f)
	}
	return out, nil
}

// FailedListID identifies a list as a person saw it: the same saves with the
// same bytes. DiscardFailed deletes only what a person saw.
func FailedListID(saves []FailedSave) string {
	h := sha256.New()
	for _, f := range saves {
		var id int64
		if f.row != nil {
			id = f.row.ID
		}
		fmt.Fprintf(h, "%q %d %s %q %d %d\n", f.Path, id, f.Kind, f.file, f.Size, f.mtime)
	}
	return hex.EncodeToString(h.Sum(nil)[:16])
}

// ErrFailedListChanged: the list is not the one that the person agreed to.
var ErrFailedListChanged = errors.New("the list of failed saves changed; look at it again")

// DiscardFailed deletes the failed saves for ever: for a kept one these are the
// only bytes. seen is the FailedListID of the list that the person agreed to;
// with any other list nothing is deleted. A file without a name stays.
func (s *SpoolStore) DiscardFailed(seen string) (deleted int, bytes int64, err error) {
	if !s.takeoutMu.TryLock() {
		return 0, 0, ErrTakeoutRuns // never later, when nobody waits for it any more
	}
	defer s.takeoutMu.Unlock()
	defer s.endHalfWritten()
	saves, err := s.FailedSaves()
	if err != nil {
		return 0, 0, err
	}
	if seen == "" || FailedListID(saves) != seen {
		return 0, 0, ErrFailedListChanged
	}
	for _, f := range saves {
		if f.Kind == FailedNoName {
			continue
		}
		took, delErr := s.discard(f)
		if delErr != nil {
			log.Printf("spool: discard %s: %v", f.Path, delErr)
		}
		if !took {
			continue
		}
		deleted++
		if f.file != "" {
			bytes += f.Size
		}
		jmlog.Warn("spool: a failed save was discarded by the user",
			"path", f.Path, "kind", string(f.Kind), "bytes", f.Size, "attempts", f.Attempts, "last_error", f.LastError)
	}
	s.signalReady()
	return deleted, bytes, nil
}

func (s *SpoolStore) discard(f FailedSave) (took bool, err error) {
	shard := s.pathShard(f.Path)
	shard.Lock()
	defer shard.Unlock()
	// The row goes first, and only as it was listed: a save that was checked
	// or retried meanwhile is no longer discarded, and its file may be the
	// only copy. A file that then stays is listed at the next start.
	if f.row == nil {
		if err := s.meta.ForgetSetAsideFile(f.file); err != nil {
			return false, err
		}
	} else {
		if err := s.tellHalfWritten(f); err != nil {
			return false, err
		}
		if took, err := s.meta.DeleteFailed(f.row); err != nil || !took {
			return false, err
		}
	}
	if f.file != "" {
		if err = os.Remove(f.file); os.IsNotExist(err) {
			err = nil
		}
	}
	s.frontEnded(f.file)
	if f.row != nil {
		s.failedRowGone(f.row.NFSPath, f.row.ID)
	}
	return true, err
}

// failedRowGone ends what a failed row did to its name. The name stays blocked
// until it shows the server's file (held_names.go): the entry of a save that is
// gone must not look like a file.
func (s *SpoolStore) failedRowGone(name string, id int64) {
	if v, ok := s.readFaults.Load(name); ok && v.(int64) == id {
		s.blockHeld(name, id) // as a set-aside save: the folders above it are free
	}
	s.namesToShow.add(name, id)
}

// KeptResult says what TakeOutKept did.
type KeptResult struct {
	Folder string      `json:"folder"` // where the files are, "" when none moved
	Saved  []KeptSave  `json:"saved"`
	Left   []KeptError `json:"left"`    // still listed, with the reason
	NoName int         `json:"no_name"` // files without a name stay in the spool folder
}

// KeptSave is one save that is now a file on this Mac.
type KeptSave struct {
	Path             string `json:"path"` // its name in the volume
	File             string `json:"file"` // where it is now
	Size             int64  `json:"size"`
	MaybeIncomplete  bool   `json:"may_be_incomplete"`
	ServerIncomplete bool   `json:"server_incomplete"`
}

// KeptError is one save that could not be moved.
type KeptError struct {
	Path  string `json:"path"`
	Error string `json:"error"`
}

// ErrTakeoutRuns: another call moves the files already.
var ErrTakeoutRuns = errors.New("the files are being saved to this Mac already")

// TakeOutKept moves every save that cannot be uploaded into a new dated folder
// in home (keptfiles), under its own name and folders, and ends its entry. Each
// file is flushed first, moves in one step and never takes a name that is in
// use. A stop at any moment leaves each file in its old or its new place.
func (s *SpoolStore) TakeOutKept(home, volume string, now time.Time) (KeptResult, error) {
	res := KeptResult{Saved: []KeptSave{}, Left: []KeptError{}}
	if !s.takeoutMu.TryLock() {
		return res, ErrTakeoutRuns
	}
	defer s.takeoutMu.Unlock()
	saves, err := s.FailedSaves()
	if err != nil {
		return res, err
	}
	var kept []FailedSave
	for _, f := range saves {
		switch f.Kind {
		case FailedKept:
			kept = append(kept, f)
		case FailedNoName:
			res.NoName++
		}
	}
	if len(kept) == 0 {
		return res, nil
	}
	// What has to come over the link first does not hold up the others.
	slices.SortStableFunc(kept, func(a, b FailedSave) int { return cmp.Compare(a.OnServer, b.OnServer) })
	defer s.endHalfWritten()
	folder, err := keptfiles.Open(home, volume, now)
	if err != nil {
		return res, err
	}
	if err := s.meta.NoteTakeoutFolder(folder.Path); err != nil {
		folder.Close()
		return res, err
	}
	defer func() {
		folder.Close()
		if err := s.meta.ForgetTakeoutFolder(folder.Path); err != nil {
			log.Printf("spool: %v", err) // the next start finds nothing to clean
		}
	}()
	for _, f := range kept {
		at, err := s.takeOut(folder, f)
		if err != nil {
			log.Printf("spool: %s stays on the list, its local copy is %s: %v", f.Path, f.file, err)
			res.Left = append(res.Left, KeptError{Path: f.Path, Error: err.Error()})
			continue
		}
		res.Folder = folder.Path
		res.Saved = append(res.Saved, KeptSave{Path: f.Path, File: at, Size: f.Size,
			MaybeIncomplete: f.MaybeIncomplete, ServerIncomplete: f.ServerIncomplete})
		jmlog.Info("spool: a save that cannot be uploaded is now a file on this Mac", "path", f.Path, "file", at, "bytes", f.Size)
	}
	s.signalReady()
	return res, nil
}

// takeoutFault stops a test between two steps of takeOut.
var takeoutFault = func(step string) error { return nil }

func (s *SpoolStore) takeOut(folder *keptfiles.Folder, f FailedSave) (string, error) {
	if err := s.bringBack(f.file, f.Path); err != nil { // no lock
		return "", err
	}
	place, err := folder.Place(f.Path)
	if err != nil {
		return "", err
	}
	defer place.Close()
	if err := place.Prepare(f.file); err != nil { // can take long: no lock
		return "", err
	}
	shard := s.pathShard(f.Path)
	shard.Lock()
	defer shard.Unlock()
	t := metadata.Takeout{Source: f.file, Dest: place.Path, Path: f.Path}
	if f.row != nil {
		t.SpoolID = f.row.ID
		if err := s.tellHalfWritten(f); err != nil {
			return "", err
		}
	}
	_, err = s.meta.TakeOut(t, f.row, func() (bool, error) {
		if err := takeoutFault("recorded"); err != nil {
			return true, err // as a crash: nothing is cleaned up
		}
		moved, err := place.Move(f.file)
		if err == nil {
			err = takeoutFault("moved")
		}
		return moved, err
	})
	if err != nil {
		return "", err
	}
	s.frontEnded(f.file)
	if f.row != nil {
		s.failedRowGone(f.row.NFSPath, f.row.ID)
	}
	return place.Path, nil
}

// finishTakeouts ends the moves that a stop interrupted, before recovery looks
// at the rows. The file's place decides: gone from the spool and at its new
// place means that it moved. In every other case the row stays.
func (s *SpoolStore) finishTakeouts() error {
	moves, err := s.meta.Takeouts()
	if err != nil {
		return err
	}
	for _, t := range moves {
		_, srcErr := os.Lstat(t.Source)
		dest, destErr := os.Lstat(t.Dest)
		if !os.IsNotExist(srcErr) || destErr != nil || !dest.Mode().IsRegular() {
			if err := s.meta.ForgetTakeout(t.Source); err != nil {
				return err
			}
			continue
		}
		if err := s.meta.FinishTakeout(t); err != nil {
			return err
		}
		if t.SpoolID != 0 {
			s.namesToShow.add(t.Path, t.SpoolID)
		}
		jmlog.Info("spool: a save that was being moved to this Mac is there", "path", t.Path, "file", t.Dest)
	}
	return s.cleanTakeoutFolders()
}

// cleanTakeoutFolders removes the unfinished copies of a run that a stop ended.
// Nobody copies into these folders now: each belongs to one run of this
// database, and its lock allows one process.
func (s *SpoolStore) cleanTakeoutFolders() error {
	folders, err := s.meta.TakeoutFolders()
	if err != nil {
		return err
	}
	for _, folder := range folders {
		if err := keptfiles.RemoveStopped(folder); err != nil {
			log.Printf("spool: unfinished copies in %q stay until the next start: %v", folder, err)
			continue
		}
		if err := s.meta.ForgetTakeoutFolder(folder); err != nil {
			return err
		}
	}
	return nil
}
