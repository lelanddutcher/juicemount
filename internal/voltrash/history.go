package voltrash

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"
)

// The version history.
//
// A save that replaces a file leaves the old one in the trash, where it stays
// for some days. The mover (history_mover.go) takes the old versions of
// project files out of it, into historypath.Dir: a rename, so no data is
// copied. The view (history_view.go) lists them, also those that still wait in
// the trash. This file holds the rules, which need no volume.
//
// A history belongs to a folder number and a file name. The number stays when
// the folder is renamed; the file's own number changes with every save.

// Operations of a Request on the history.
const (
	OpHistory        = "history"         // one pass of the mover
	OpHistoryRestore = "history_restore" // a version comes back as a copy
)

// RestoredVersionsDir is the folder at the top of the volume for a version
// whose own folder is not in the volume any more.
const RestoredVersionsDir = "Restored versions"

// HistoryRules say what is a version and how long it stays.
type HistoryRules struct {
	// Folders are the numbers of the top-level folders that are switched on.
	Folders []uint64 `json:"folders"`
	// Kinds are name endings without the dot, in lower case.
	Kinds []string `json:"kinds"`
	// MaxSize leaves out larger files.
	MaxSize int64 `json:"max_size"`
	// Every version stays for AllDays, then the last one of each hour for
	// HourlyDays, then the last one of each day. AllDays < 0 keeps all.
	AllDays    int `json:"all_days"`
	HourlyDays int `json:"hourly_days"`
	// SpaceLimit removes the oldest versions above this many bytes, but never
	// the last one of a file. 0 is no limit.
	SpaceLimit int64 `json:"space_limit"`
}

// DefaultHistoryRules has no folder switched on.
func DefaultHistoryRules() HistoryRules {
	return HistoryRules{Folders: []uint64{}, Kinds: slices.Clone(defaultKinds), MaxSize: 1 << 30, AllDays: 7, HourlyDays: 30, SpaceLimit: 200 << 30}
}

// defaultKinds are files that people make by hand and save again and again.
// Media, renders and caches are not here: they are large and rarely replaced,
// or can be made again.
var defaultKinds = strings.Fields(`
	prproj aep aepx aet mogrt prtl sesx
	drp drt dra
	fcpxml motn moti
	avb avp avs aaf edl xml otio ale
	veg vegas kdenlive mlt
	ptx pts ptf cpr npr als rpp flp aup3
	psd psb ai idml indd eps svg afphoto afdesign afpub sketch
	blend c4d ma mb max hip hiplc hipnc nk nknc usda
	cube cdl ccc
	srt vtt ass ssa stl scc ttml itt
	fdx fountain celtx
	doc docx xls xlsx ppt pptx odt ods odp rtf txt md csv json pages numbers key
`)

// Reasons why something in the trash is not kept. They are part of the API.
const (
	SkipKind   = "kind"     // the kind is not on the list
	SkipSize   = "size"     // larger than MaxSize
	SkipName   = "name"     // the trash cut the name, so its kind is not known
	SkipLinked = "linked"   // the file has another name too
	SkipFolder = "autosave" // in an autosave or hidden folder
	SkipOff    = "off"      // its top-level folder is not switched on
	SkipGone   = "gone"     // its folder is not known any more
)

// kindOfName returns the ending that decides about name. ok is false for a
// name that is never a version: hidden files, lock files and temporary ones.
func kindOfName(name string) (kind string, ok bool) {
	if strings.HasPrefix(name, ".") || strings.HasPrefix(name, "~$") || strings.HasPrefix(name, "~WR") {
		return "", false
	}
	// Some programs keep the last save as NAME.bak or NAME~.
	low := strings.TrimSuffix(strings.TrimSuffix(strings.ToLower(name), "~"), ".bak")
	return strings.TrimPrefix(path.Ext(low), "."), true
}

func (r *HistoryRules) keepsKind(kind string) bool {
	return kind != "" && slices.Contains(r.Kinds, kind)
}

// skipFolder reports a folder whose files are no versions: a hidden one, or
// one where a program puts its own copies.
func skipFolder(name string) bool {
	low := strings.ToLower(name)
	if strings.HasPrefix(low, ".") || low == "avid attic" {
		return true
	}
	flat := strings.NewReplacer("-", "", "_", "", " ", "").Replace(low)
	return strings.Contains(flat, "autosave") || strings.Contains(flat, "autorecover")
}

const stampLayout = "20060102T150405.000000000Z"

// versionLeaf names a version in its folder. The time it was replaced is in
// the name, because the move sets the file's own change time.
func versionLeaf(replaced time.Time, ino uint64, n int) string {
	s := replaced.UTC().Format(stampLayout) + "-" + strconv.FormatUint(ino, 10)
	if n > 1 {
		s += "-" + strconv.Itoa(n)
	}
	return s
}

func parseVersionLeaf(leaf string) (replaced time.Time, ok bool) {
	stamp, _, found := strings.Cut(leaf, "-")
	t, err := time.Parse(stampLayout, stamp)
	return t, found && err == nil
}

// VersionID names one version: in the history folder, or in the trash when
// Hour is set.
type VersionID struct {
	Folder uint64 `json:"f"`
	Name   []byte `json:"n"` // of the file; JuiceFS stores bytes
	Leaf   []byte `json:"l"`
	Hour   string `json:"h,omitempty"`
}

func (id VersionID) String() string {
	b, _ := json.Marshal(id)
	return base64.RawURLEncoding.EncodeToString(b)
}

// ParseVersionID reads String's form.
func ParseVersionID(s string) (VersionID, error) {
	var id VersionID
	b, err := base64.RawURLEncoding.DecodeString(s)
	if err == nil {
		err = json.Unmarshal(b, &id)
	}
	bad := func(n []byte) bool { return len(n) == 0 || strings.Contains(string(n), "/") }
	if err != nil || id.Folder == 0 || bad(id.Name) || bad(id.Leaf) {
		return VersionID{}, errors.New("not the id of a version")
	}
	if id.Hour != "" {
		if _, err := idFromPath(id.Hour + "/" + string(id.Leaf)); err != nil {
			return VersionID{}, errors.New("not the id of a version")
		}
	} else if _, ok := parseVersionLeaf(string(id.Leaf)); !ok {
		return VersionID{}, errors.New("not the id of a version")
	}
	return id, nil
}

// Version is one kept version of a file.
type Version struct {
	ID       VersionID
	Ino      uint64
	Size     int64
	Saved    time.Time // the date the program gave the file
	Replaced time.Time // when another file took its place, or it was deleted
	Taken    time.Time // when it came into the history; zero in the trash
}

// thin returns which of the versions of one file the rules let go. vs is in
// the order of Replaced, newest first.
func (r *HistoryRules) thin(vs []Version, now time.Time) []bool {
	drop := make([]bool, len(vs))
	if r.AllDays < 0 {
		return drop
	}
	day := 24 * time.Hour
	seen := map[string]bool{}
	for i := range vs {
		// The age counts from the server's own clock.
		age := now.Sub(vs[i].Taken)
		hour, date := vs[i].Replaced.Local().Format("2006-01-02 15 MST"), vs[i].Replaced.Local().Format("2006-01-02")
		switch {
		case age <= time.Duration(r.AllDays)*day:
		case age <= time.Duration(r.AllDays+r.HourlyDays)*day:
			drop[i] = seen[hour]
		default:
			drop[i] = seen[date]
		}
		seen[hour], seen[date] = true, true
	}
	return drop
}

// sidecar is a "._NAME" file that was NAME's for some time.
type sidecar struct {
	ino     uint64
	leaf    string
	written time.Time
	until   time.Time // when it was replaced or deleted; zero for the one that is there now
	taken   time.Time
}

// sidecarSlack: a file and its "._" file are uploaded one after the other.
const sidecarSlack = time.Minute

// sidecarOf returns which of the "._" files belonged to a version when it was
// replaced, or -1.
func sidecarOf(replaced time.Time, sides []sidecar) int {
	best, gap := -1, time.Duration(0)
	for i, s := range sides {
		if s.written.After(replaced.Add(sidecarSlack)) || !s.until.IsZero() && s.until.Before(replaced.Add(-sidecarSlack)) {
			continue
		}
		g := time.Duration(1<<63 - 1)
		if !s.until.IsZero() {
			g = s.until.Sub(replaced).Abs()
		}
		if best < 0 || g < gap {
			best, gap = i, g
		}
	}
	return best
}

// HistoryRequest is one pass of the mover.
type HistoryRequest struct {
	Rules HistoryRules `json:"rules"`
	// Root is the number of the history folder as the last pass saw it, 0 for
	// none.
	Root uint64 `json:"root,omitempty"`
	// Thin applies the rules about time and space too, and counts.
	Thin bool `json:"thin,omitempty"`
	// TakeWaiting also takes what waits in the trash for a restore there.
	TakeWaiting bool `json:"take_waiting,omitempty"`
	// TrashDays, when not 0, is used in place of the volume's setting: the
	// setting is about to be lowered.
	TrashDays int `json:"trash_days,omitempty"`
}

// HistoryUsage is what the history holds.
type HistoryUsage struct {
	Versions int64 `json:"versions"`
	Files    int64 `json:"files"`
	Bytes    int64 `json:"bytes"`
}

// HistoryReport is what a pass did.
type HistoryReport struct {
	Root       uint64 `json:"root"`
	TrashDays  int    `json:"trash_days"`
	Moved      int    `json:"moved"`
	MovedBytes int64  `json:"moved_bytes"`
	// Waiting counts the last contents of deleted files: they stay in the
	// trash until a quarter of its time is left.
	Waiting int `json:"waiting"`
	// More: the pass stopped at its limit; the next one goes on.
	More bool `json:"more,omitempty"`
	// Skipped counts, by reason, replaced and deleted files that are in the
	// trash of the switched-on folders now and are not kept. Kinds counts
	// those of SkipKind by their kind.
	Skipped map[string]int `json:"skipped,omitempty"`
	Kinds   map[string]int `json:"kinds,omitempty"`
	// Failed counts versions that could not be moved, Error is the first
	// reason. The next pass tries them again.
	Failed int    `json:"failed,omitempty"`
	Error  string `json:"error,omitempty"`
	// Only with Thin.
	Usage     *HistoryUsage `json:"usage,omitempty"`
	Thinned   int           `json:"thinned,omitempty"`
	OverSpace int           `json:"over_space,omitempty"` // removed for the space limit
	StillOver bool          `json:"still_over,omitempty"` // only last versions are left
}

// Codes of an Error of the history.
const (
	CodeTrashOff  = "trash_off"  // the volume has no trash, so nothing is kept
	CodeMovedAway = "moved_away" // the history folder is at another place
)

// HistoryDir is a folder of a list.
type HistoryDir struct {
	Ino  uint64
	Name string // for a folder that is gone, its last path
}

// HistoryFile is a file of a list.
type HistoryFile struct {
	Name     string
	Live     bool // it is there now
	Size     int64
	Saved    time.Time
	Versions int
	Last     time.Time // when the newest version was replaced
	// Skip says why a file that is there now has no history.
	Skip string
	// InPlace: the file was written over after it took its place. What it had
	// before that is not kept.
	InPlace bool
	ino     uint64
}

// inPlaceSlack: the clocks of two computers differ.
const inPlaceSlack = 2 * time.Minute

// longestName: the trash keeps 255 bytes with two numbers in front, so it can
// cut a longer name. The numbers have at most 11 digits on a volume of 100
// billion files.
const longestName = 255 - 2*12

// HistoryListing is one folder of the volume, seen from its history.
type HistoryListing struct {
	Path  string
	State string // FolderLive, FolderTrashed or FolderGone
	// Skip says why nothing in this folder is kept: SkipOff or SkipFolder.
	Skip    string
	Folders []HistoryDir
	Files   []HistoryFile
	// Kinds counts the files that have no history because of their kind.
	Kinds map[string]int
	More  bool // the list is cut
}
