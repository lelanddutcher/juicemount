package voltrash

import (
	"cmp"
	"encoding/base64"
	"encoding/json"
	"errors"
	"path"
	"regexp"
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
	OpHistoryRemove  = "history_remove"  // all versions of a file go to the trash
	OpHistoryBack    = "history_back"    // the history folder was moved: back to its place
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
	// SpaceLimit removes versions above this many bytes: first those of files
	// that are gone, then the oldest, but never the last one of a file that is
	// there. 0 is no limit.
	SpaceLimit int64 `json:"space_limit"`
	// GoneDays: all versions of a file leave this many days after the file was
	// deleted, moved or renamed. < 0 keeps them.
	GoneDays int `json:"gone_days"`
}

// DefaultHistoryRules has no folder switched on.
func DefaultHistoryRules() HistoryRules {
	return HistoryRules{Folders: []uint64{}, Kinds: slices.Clone(defaultKinds), MaxSize: 1 << 30, AllDays: 7, HourlyDays: 30, SpaceLimit: 200 << 30, GoneDays: 90}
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
	SkipHidden = "hidden"   // macOS hid its name (hiddenRe), and nobody wrote it down
)

// blendRe: Blender keeps up to 32 former saves as NAME.blend1, .blend2, ...
var blendRe = regexp.MustCompile(`(?i)^(.+\.blend)([1-9]|[12][0-9]|3[0-2])$`)

// besideRe: programs that use Apple's document classes (TextEdit, Preview) move
// the old file to such a name before they put the new one in its place, and
// delete it then. Folders with such a name hold the new file until then.
var besideRe = regexp.MustCompile(`^(.+)\.sb-[0-9A-Za-z]+-[0-9A-Za-z]+$`)

// hiddenRe: the name that a file gets when it is deleted or replaced while a
// program has it open (historypath.FormerNameAttr).
var hiddenRe = regexp.MustCompile(`^\.nfs[0-9A-Fa-f.]+$`)

// backupOf returns the file that name is the former save of, or "". sure is
// false when only a look at the folder can tell: a person can name a file
// x.bak too.
func backupOf(name string) (file string, sure bool) {
	for _, re := range []*regexp.Regexp{blendRe, besideRe} {
		if m := re.FindStringSubmatch(name); m != nil {
			return m[1], true
		}
	}
	file = strings.TrimSuffix(name, "~")
	if n := len(file) - 4; file == name && n > 0 && strings.EqualFold(file[n:], ".bak") {
		file = file[:n]
	}
	if file == name {
		return "", false
	}
	return file, false
}

// stemOf takes every backup ending off a name.
func stemOf(name string) string {
	for b, _ := backupOf(name); b != ""; b, _ = backupOf(b) {
		name = b
	}
	return name
}

// fileOf returns the file whose history name belongs to: itself, or the file
// that it is the former save of. has reports what the folder and its history
// know.
func fileOf(name string, has func(string) bool) string {
	file := name
	for b, sure := backupOf(name); b != ""; b, sure = backupOf(b) {
		if sure || has(b) {
			file = b
		}
	}
	return file
}

// savedAs is the name under which a version was saved. For a name that only a
// program gives to a former save it is that of the file. A person can name a
// file x.bak, so that name stays.
func savedAs(name string) string {
	for b, sure := backupOf(name); sure; b, sure = backupOf(b) {
		name = b
	}
	return name
}

// kindOfName returns the ending that decides about name. A former save counts
// as its file. ok is false for a name that is never a version: hidden files,
// lock files and temporary ones.
func kindOfName(name string) (kind string, ok bool) {
	if strings.HasPrefix(name, ".") || strings.HasPrefix(name, "~$") || strings.HasPrefix(name, "~WR") {
		return "", false
	}
	ext := path.Ext(stemOf(name))
	if ext == "" {
		ext = path.Ext(name) // "drawing.bak"
	}
	return strings.TrimPrefix(strings.ToLower(ext), "."), true
}

func (r *HistoryRules) keepsKind(kind string) bool {
	return kind != "" && slices.Contains(r.Kinds, kind)
}

// skipFolder reports a folder whose files are no versions: a hidden one, or
// one where a program puts its own copies or a file that it still writes.
func skipFolder(name string) bool {
	low := strings.ToLower(name)
	if strings.HasPrefix(low, ".") || low == "avid attic" || besideRe.MatchString(name) {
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
	home     uint64    // its folder in the history; 0 in the trash
}

// sortVersions puts the newest first. Two names (a file and its former saves)
// are ordered by the date of the content: the former save is older than the
// file, also when both were deleted together.
func sortVersions(vs []Version) {
	mixed := slices.ContainsFunc(vs, func(v Version) bool { return string(v.ID.Name) != string(vs[0].ID.Name) })
	slices.SortFunc(vs, func(a, b Version) int {
		c := 0
		if mixed {
			c = b.Saved.Compare(a.Saved)
		}
		return cmp.Or(c, b.Replaced.Compare(a.Replaced), cmp.Compare(b.Ino, a.Ino))
	})
}

// A file that some program replaces every few seconds would fill the metadata
// server with versions that nobody can tell apart. When a file has more than
// busyDay versions of one day, only the last one of each ten minutes stays
// after an hour.
const busyDay = 300

// thin returns which of the versions of one file the rules let go. vs is in
// the order of sortVersions. Hours and days are those of the server's zone.
func (r *HistoryRules) thin(vs []Version, now time.Time) []bool {
	drop := make([]bool, len(vs))
	if r.AllDays < 0 {
		return drop
	}
	day := 24 * time.Hour
	date := func(v *Version) string { return v.Replaced.Local().Format("2006-01-02") }
	count := map[string]int{}
	for i := range vs {
		count[date(&vs[i])]++
	}
	seen := map[string]bool{}
	for i := range vs {
		// The age counts from the server's own clock.
		age := now.Sub(vs[i].Taken)
		at := vs[i].Replaced.Local()
		date, hour := date(&vs[i]), at.Format("2006-01-02 15 MST")
		ten := hour + strconv.Itoa(at.Minute()/10)
		switch {
		case age <= time.Duration(r.AllDays)*day:
			drop[i] = seen[ten] && count[date] > busyDay && age > time.Hour
		case age <= time.Duration(r.AllDays+r.HourlyDays)*day:
			drop[i] = seen[hour]
		default:
			drop[i] = seen[date]
		}
		seen[ten], seen[hour], seen[date] = true, true, true
	}
	return drop
}

// expired: the file is gone since that time, and that is too long ago.
func (r *HistoryRules) expired(since, now time.Time) bool {
	return r.GoneDays >= 0 && now.Sub(since) > time.Duration(r.GoneDays)*24*time.Hour
}

// sidecar is a "._NAME" file that was NAME's for some time.
type sidecar struct {
	ino     uint64
	home    uint64 // its folder in the history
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
	// trash until a quarter of its time is left. WaitHours has them by the
	// hour of the trash they are in: a whole hour leaves at once.
	Waiting   int            `json:"waiting"`
	WaitHours map[string]int `json:"wait_hours,omitempty"`
	// LeftHour is the oldest hour with a version that this pass wanted to take
	// and did not.
	LeftHour string `json:"left_hour,omitempty"`
	// Late counts last contents that this pass took although the trash should
	// have let them go already.
	Late int `json:"late,omitempty"`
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
	Gone      int           `json:"gone,omitempty"`       // removed because their file is gone for GoneDays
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

// TrashLeaves is when the trash lets go of what it got in an hour (the name
// of the hour's folder): JuiceFS counts from the start of the hour.
func TrashLeaves(hour string, days int) (time.Time, bool) {
	t, err := time.Parse(hourLayout, hour)
	return t.Add(time.Duration(days) * 24 * time.Hour), err == nil
}

// TrashHour is the name of the hour's folder for a time.
func TrashHour(t time.Time) string { return t.UTC().Format(hourLayout) }

// HistoryFile is a file of a list, together with its former saves
// (NAME.blend1, NAME.bak, NAME~).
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
	// Beside are the former saves that are ordinary files beside it now.
	Beside []BesideFile
	ino    uint64
}

// BesideFile is a former save that a program keeps beside its file.
type BesideFile struct {
	Name  string
	Size  int64
	Saved time.Time
}

// FileHistory is everything about one file and its former saves.
type FileHistory struct {
	Name     string
	Live     bool
	Versions []Version // newest first
	Beside   []BesideFile
	// GoneSince is when the clean-up first saw that nothing of it is there any
	// more; zero while something is, or before that.
	GoneSince time.Time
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
