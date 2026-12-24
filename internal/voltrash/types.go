// Package voltrash lists, restores and removes what a JuiceFS volume keeps in
// its trash, without a mount of the volume.
//
// JuiceFS moves a deleted or replaced file into a folder named after the hour
// (UTC), .trash/2026-12-23-14/<folder inode>-<inode>-<name>. Every entry is
// flat: a deleted folder is one entry, and each file that was in it is another
// one, linked only by the folder's inode number in its name.
//
// There are two halves, and the split is the safety rule of the package:
//
//   - View only reads. It scans the trash folders in small steps (HSCAN,
//     MGET), so a trash of any size costs bounded memory and never holds Redis
//     for long. JuiceFS's own Readdir loads a whole folder and cannot page.
//   - Mover changes things, and only through the JuiceFS metadata client
//     (Rename with "no replace", Remove). It runs in a short helper process
//     (helper.go): a JuiceFS call cannot be cancelled and the client may end
//     its process, so neither may happen inside the Manager.
//
// Mover.MoveOut puts one entry at any place in the volume, never over
// something that is there. Restore is built on it, and so can anything else
// that takes files out of the trash.
package voltrash

import (
	"encoding/base64"
	"errors"
	"strings"
	"time"
)

// RecoveredDir is the folder at the top of the volume for entries whose own
// folder no longer exists anywhere, not even in the trash.
const RecoveredDir = "Restored from Trash"

// Kinds of an entry.
const (
	KindFile   = "file"
	KindFolder = "folder"
	KindLink   = "link"
	KindOther  = "other"
)

// ID names one entry: the hour folder and the raw entry name (JuiceFS stores
// bytes; a name need not be valid UTF-8).
type ID struct {
	Hour string
	Leaf string
}

// String is the URL- and JSON-safe form.
func (id ID) String() string {
	return base64.RawURLEncoding.EncodeToString([]byte(id.Hour + "/" + id.Leaf))
}

// Path is the entry's path in the volume.
func (id ID) Path() string { return ".trash/" + id.Hour + "/" + id.Leaf }

// ParseID reads String's form.
func ParseID(s string) (ID, error) {
	raw, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		return ID{}, errors.New("not a trash entry id")
	}
	return idFromPath(string(raw))
}

// IDFromPath reads a volume path like .trash/<hour>/<entry>.
func IDFromPath(p string) (ID, error) {
	rest, ok := strings.CutPrefix(strings.TrimPrefix(p, "/"), ".trash/")
	if !ok {
		return ID{}, errors.New("not a trash entry path")
	}
	return idFromPath(rest)
}

func idFromPath(p string) (ID, error) {
	hour, leaf, ok := strings.Cut(p, "/")
	if _, err := time.Parse(hourLayout, hour); !ok || err != nil || leaf == "" || strings.Contains(leaf, "/") {
		return ID{}, errors.New("not a trash entry")
	}
	return ID{Hour: hour, Leaf: leaf}, nil
}

const hourLayout = "2006-01-02-15"

// Entry is one thing in the trash.
type Entry struct {
	ID      ID
	Ino     uint64
	Folder  uint64 // inode of the folder it was deleted from
	Name    string // its name there
	Cut     bool   // JuiceFS shortened the name (it keeps 255 bytes with the numbers)
	Kind    string
	Size    int64
	Nlink   uint32
	Deleted time.Time
	hourIno uint64
	linked  bool // has or had several names
	mtime   time.Time
	atime   time.Time
	// nameless: it has a hidden name, and its real one is not known. Only
	// realNames sets it.
	nameless bool
}

// Stamp changes when the entry was restored and deleted again since it was
// read: a caller that shows an entry sends it back to act on that same one.
// It is 0, which means "not checked", for a file with several names (hard
// links): they share one time, and a restore of one name moves it for the
// others in the same list. A removal does check them (mark).
func (e *Entry) Stamp() int64 {
	if e.linked {
		return 0
	}
	return e.Deleted.UnixNano()
}

// States of the folder an entry was deleted from.
const (
	FolderLive    = "there"
	FolderTrashed = "in_trash"
	FolderGone    = "gone"
)

// Row is an entry as a list shows it.
type Row struct {
	Entry
	OriginalPath string // "" when the folder is gone or was not resolved in time
	FolderState  string
	// Inside counts the files and folders that are already back inside a
	// trashed folder or its trashed subfolders: a restore of it was
	// interrupted. Restoring it again finishes the work; deleting the folder
	// deletes them too. It can be too low when the count took too long;
	// Select always has the full number.
	Inside int64
}

// Query selects a page. The zero value is the newest entries.
type Query struct {
	Cursor string
	Limit  int
	// Folder lists only what was deleted from this folder (inode number).
	Folder uint64
	// Match lists only names that contain it, in any case. Without Folder
	// and Match, entries of a folder that is itself in the trash are left
	// out: the folder stands for them.
	Match string
}

// Page is one page of a list, newest first.
type Page struct {
	Rows []Row
	Next string // cursor of the next page; "" at the end
	// Total counts every entry in the trash, also those a row stands for.
	Total int64
}

// Home is the place an entry goes back to.
type Home struct {
	Dir   string // volume path of the folder, "/" for the top
	State string // of the folder the entry was deleted from
	ino   uint64 // the deepest folder that exists now
	// trashed folders to put back first, top one first.
	shells []Entry
}

// Selection is a fixed set of entries: what a user saw when they confirmed.
type Selection struct {
	Marks []uint64 // sorted fingerprints
	Count int
	Bytes int64
	// Inside is the part of Count that is no entry of the trash: it sits
	// inside a trashed folder, because a restore of that was interrupted.
	Inside int
}

// Codes of an Error.
const (
	CodeGone      = "gone"      // the entry is no longer in the trash
	CodeChanged   = "changed"   // it is, but it is not the one that was shown
	CodeDenied    = "denied"    // the login may not write there
	CodeFull      = "full"      // the volume's own limit
	CodeProject   = "project"   // the target moved into a project that is not checked out
	CodeInterrupt = "interrupt" // stopped before the end
	CodeIO        = "io"
)

// Error is a refusal with a code the Manager maps to an answer.
type Error struct {
	Code string `json:"code"`
	Msg  string `json:"msg"`
	// Where is the entry's present path when it is back in the volume.
	Where string `json:"where,omitempty"`
}

func (e *Error) Error() string { return e.Msg }

// Restored is what one restore did.
type Restored struct {
	ID   string `json:"id"`
	Path string `json:"path"`
	// Renamed: something else has the old name now, so it got a new one.
	Renamed bool `json:"renamed,omitempty"`
	// FolderGone: its folder no longer exists; it went to RecoveredDir.
	FolderGone bool `json:"folder_gone,omitempty"`
	// NameCut: the trash kept only the first part of the name.
	NameCut bool `json:"name_cut,omitempty"`
	// Items counts what came back, folders included.
	Items int `json:"items"`
	// Left counts entries of the folder that stay in the trash because a
	// newer one or a file that is there now has the same name.
	Left int `json:"left,omitempty"`
	// Lost counts entries that left the trash while the restore ran (the
	// hourly clean-up or another person).
	Lost int `json:"lost,omitempty"`
	// InHistory counts files of the folder that are not in it now and have
	// versions in the version history.
	InHistory int    `json:"in_history,omitempty"`
	Err       *Error `json:"error,omitempty"`
}

// Removed is what a removal did.
type Removed struct {
	Count int   `json:"count"`
	Bytes int64 `json:"bytes"`
	// Failed counts confirmed entries that could not be removed; Error is
	// the first reason.
	Failed int    `json:"failed,omitempty"`
	Error  string `json:"error,omitempty"`
}

// ErrCursor: the cursor does not come from a page of this list.
var ErrCursor = errors.New("not a cursor of this list")
