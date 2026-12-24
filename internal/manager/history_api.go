package manager

// history_api.go: the pages of the version history (history.go). The lists
// read the metadata with the Manager's own login. A restore runs in the trash
// helper and checks the project out, like a restore from the trash.

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/lelanddutcher/juicemount/internal/auditlog"
	"github.com/lelanddutcher/juicemount/internal/voltrash"
)

func (a *API) registerHistory(mux routeMux, prefix string) {
	mux.HandleFunc(prefix+"/api/history", a.auth(a.handleHistory))
	mux.HandleFunc(prefix+"/api/history/list", a.auth(a.historyGet(a.handleHistoryList)))
	mux.HandleFunc(prefix+"/api/history/versions", a.auth(a.historyGet(a.handleHistoryVersions)))
	mux.HandleFunc(prefix+"/api/history/run", a.auth(a.handleHistoryRun))
	mux.HandleFunc(prefix+"/api/history/restore", a.auth(a.handleHistoryRestore))
	mux.HandleFunc(prefix+"/api/history/remove", a.auth(a.handleHistoryRemove))
	mux.HandleFunc(prefix+"/api/history/back", a.auth(a.handleHistoryBack))
}

type historyFolderJSON struct {
	Ino     string `json:"ino"`
	Name    string `json:"name"`
	On      bool   `json:"on,omitempty"`
	Missing bool   `json:"missing,omitempty"` // switched on, but not at the top of the volume any more
}

type historySettingsJSON struct {
	Folders []string `json:"folders"` // numbers of top-level folders
	Kinds   []string `json:"kinds"`
	MaxSize int64    `json:"max_size"`
	// AllDays -1 keeps every version.
	AllDays    int   `json:"all_days"`
	HourlyDays int   `json:"hourly_days"`
	SpaceLimit int64 `json:"space_limit"`
	// GoneDays -1 keeps the versions of files that are gone.
	GoneDays int `json:"gone_days"`
}

type historyJSON struct {
	Available bool                `json:"available"`
	Folders   []historyFolderJSON `json:"folders"`
	Settings  historySettingsJSON `json:"settings"`
	Defaults  historySettingsJSON `json:"defaults"`
	// Zone is the server's time zone: the rules about hours and days use it.
	Zone string `json:"zone"`
	historyStatus
}

func settingsJSON(r voltrash.HistoryRules) historySettingsJSON {
	s := historySettingsJSON{Folders: []string{}, Kinds: r.Kinds, MaxSize: r.MaxSize, AllDays: r.AllDays, HourlyDays: r.HourlyDays, SpaceLimit: r.SpaceLimit, GoneDays: r.GoneDays}
	for _, n := range r.Folders {
		s.Folders = append(s.Folders, inoText(n))
	}
	return s
}

func (h *historyKeeper) rules() (voltrash.HistoryRules, map[uint64]string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	r := h.st.Rules
	r.Folders, r.Kinds = slices.Clone(r.Folders), slices.Clone(r.Kinds)
	return r, h.st.Names
}

// historyGet wraps the lists: GET only, with a time limit.
func (a *API) historyGet(next func(http.ResponseWriter, *http.Request, *voltrash.View) error) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "GET only", http.StatusMethodNotAllowed)
			return
		}
		if !a.haveHistory(w) {
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
		defer cancel()
		v, err := a.volTrash.reader()
		if err == nil {
			err = next(w, r.WithContext(ctx), v)
		}
		if err != nil {
			trashFail(w, err)
		}
	}
}

func (a *API) haveHistory(w http.ResponseWriter) bool {
	if a.history == nil {
		http.Error(w, "The version history needs the standard install, where the Manager reads the volume's metadata (JM_META).", http.StatusNotImplemented)
	}
	return a.history != nil
}

// handleHistory is GET (the settings and what the last pass did) and PUT (new
// settings) of /api/history.
func (a *API) handleHistory(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodPut {
		http.Error(w, "GET or PUT", http.StatusMethodNotAllowed)
		return
	}
	if a.history == nil && r.Method == http.MethodGet {
		writeJSON(w, http.StatusOK, historyJSON{Folders: []historyFolderJSON{}, historyStatus: historyStatus{Status: "off", Warnings: []SafetyWarning{}}})
		return
	}
	if !a.haveHistory(w) {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	var top []voltrash.HistoryDir
	v, err := a.volTrash.reader()
	if err == nil {
		top, err = v.HistoryTop(ctx)
	}
	if err != nil {
		trashFail(w, err)
		return
	}
	rules, names := a.history.rules()
	if r.Method == http.MethodPut {
		var in historySettingsJSON
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&in); err != nil {
			http.Error(w, "invalid JSON: "+err.Error(), http.StatusBadRequest)
			return
		}
		next, nextNames, err := in.rules(rules, names, top)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := a.history.change(next, nextNames); err != nil {
			http.Error(w, err.Error(), http.StatusConflict)
			return
		}
		log.Printf("manager: version history: on for %d folders, %d kinds up to %d bytes, all for %d days, hourly for %d, those of gone files for %d, limit %d bytes",
			len(next.Folders), len(next.Kinds), next.MaxSize, next.AllDays, next.HourlyDays, next.GoneDays, next.SpaceLimit)
		rules, names = next, nextNames
	}
	out := historyJSON{Available: true, Zone: time.Now().Format("MST, -07:00"), Folders: []historyFolderJSON{}, Settings: settingsJSON(rules), Defaults: settingsJSON(voltrash.DefaultHistoryRules()), historyStatus: a.history.status()}
	for _, d := range top {
		out.Folders = append(out.Folders, historyFolderJSON{Ino: inoText(d.Ino), Name: d.Name, On: slices.Contains(rules.Folders, d.Ino)})
	}
	for _, n := range rules.Folders {
		if !slices.ContainsFunc(top, func(d voltrash.HistoryDir) bool { return d.Ino == n }) {
			out.Folders = append(out.Folders, historyFolderJSON{Ino: inoText(n), Name: names[n], On: true, Missing: true})
			out.Warnings = append(out.Warnings, SafetyWarning{Code: "history_folder_missing", Level: safetyWarn,
				Message: "The folder " + names[n] + " has the version history, and is not at the top of the volume any more. A folder that was made again with this name is another one: switch it on by itself."})
		}
	}
	writeJSON(w, http.StatusOK, out)
}

var kindRe = regexp.MustCompile(`^[a-z0-9_+-]{1,32}$`)

func (in *historySettingsJSON) rules(old voltrash.HistoryRules, oldNames map[uint64]string, top []voltrash.HistoryDir) (voltrash.HistoryRules, map[uint64]string, error) {
	out, names := voltrash.HistoryRules{Folders: []uint64{}, Kinds: []string{}, MaxSize: in.MaxSize, AllDays: in.AllDays, HourlyDays: in.HourlyDays, SpaceLimit: in.SpaceLimit, GoneDays: in.GoneDays}, map[uint64]string{}
	bad := func(format string, args ...any) (voltrash.HistoryRules, map[uint64]string, error) {
		return old, oldNames, fmt.Errorf(format, args...)
	}
	for _, s := range in.Folders {
		n, err := strconv.ParseUint(s, 10, 64)
		i := slices.IndexFunc(top, func(d voltrash.HistoryDir) bool { return d.Ino == n })
		switch {
		case err != nil || i < 0 && !slices.Contains(old.Folders, n):
			return bad("%q is not the number of a folder at the top of the volume", s)
		case slices.Contains(out.Folders, n):
			continue
		case i < 0:
			names[n] = oldNames[n]
		default:
			names[n] = top[i].Name
		}
		out.Folders = append(out.Folders, n)
	}
	for _, k := range in.Kinds {
		k = strings.TrimLeft(strings.ToLower(strings.TrimSpace(k)), "*.")
		if k == "" || slices.Contains(out.Kinds, k) {
			continue
		}
		if !kindRe.MatchString(k) {
			return bad("%q is not a kind of file: write the ending of its name, like prproj", k)
		}
		out.Kinds = append(out.Kinds, k)
	}
	switch {
	case len(out.Kinds) == 0 && len(out.Folders) > 0:
		return bad("without a kind of file nothing is kept")
	case len(out.Kinds) > 500:
		return bad("at most 500 kinds of files")
	case out.MaxSize < 1:
		return bad("the largest file must have a size above 0")
	case out.AllDays != -1 && (out.AllDays < 1 || out.AllDays > 3650):
		return bad("every version stays for 1 to 3650 days, or -1 for ever")
	case out.HourlyDays < 0 || out.HourlyDays > 3650:
		return bad("one version an hour stays for 0 to 3650 days")
	case out.GoneDays != -1 && (out.GoneDays < 1 || out.GoneDays > 3650):
		return bad("the versions of a file that is gone stay for 1 to 3650 days, or -1 for ever")
	case out.SpaceLimit < 0:
		return bad("the space limit is a number of bytes, 0 for none")
	}
	return out, names, nil
}

// handleHistoryRun is POST /api/history/run: a pass now. It answers when the
// pass has ended or after some seconds.
func (a *API) handleHistoryRun(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST only", http.StatusMethodNotAllowed)
		return
	}
	if !a.haveHistory(w) {
		return
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		ctx, cancel := context.WithTimeout(context.Background(), historyCallWait)
		defer cancel()
		_ = a.history.pass(ctx, voltrash.HistoryRequest{Thin: true}) // the status says how it went
	}()
	code := http.StatusOK
	select {
	case <-done:
	case <-time.After(trashAnswerWait):
		code = http.StatusAccepted
	case <-r.Context().Done():
		return
	}
	writeJSON(w, code, a.history.status())
}

type historyFileJSON struct {
	Name string `json:"name"`
	// Key is the name in its own bytes, which need not be text: base64url.
	Key      string `json:"key"`
	Live     bool   `json:"live"`
	Size     int64  `json:"size,omitempty"`
	SavedAt  int64  `json:"saved_at,omitempty"`
	Versions int    `json:"versions"`
	LastAt   int64  `json:"last_at,omitempty"`
	Skip     string `json:"skip,omitempty"`
	InPlace  bool   `json:"in_place,omitempty"`
	// Beside are the former saves that are ordinary files beside it.
	Beside []string `json:"beside,omitempty"`
}

func nameKey(name string) string { return base64.RawURLEncoding.EncodeToString([]byte(name)) }

func parseNameKey(key string) (string, error) {
	b, err := base64.RawURLEncoding.DecodeString(key)
	if err != nil || len(b) == 0 || strings.ContainsAny(string(b), "/\x00") {
		return "", fmt.Errorf("key must be the key of a file of the list")
	}
	return string(b), nil
}

type historyListJSON struct {
	Path    string              `json:"path"`
	State   string              `json:"state,omitempty"`
	Skip    string              `json:"skip,omitempty"`
	Folders []historyFolderJSON `json:"folders"`
	Gone    []historyFolderJSON `json:"gone,omitempty"` // only at the top
	Files   []historyFileJSON   `json:"files"`
	Kinds   map[string]int      `json:"kinds,omitempty"`
	More    bool                `json:"more,omitempty"`
}

func folderNumber(r *http.Request) (uint64, error) {
	n, err := strconv.ParseUint(r.URL.Query().Get("folder"), 10, 64)
	if err != nil || n <= 1 {
		return 0, fmt.Errorf("folder must be the number of a folder")
	}
	return n, nil
}

// handleHistoryList is GET /api/history/list?folder=<number>: the files of a
// folder with the number of their versions. Without folder it is the top of
// the volume and the folders that are gone.
func (a *API) handleHistoryList(w http.ResponseWriter, r *http.Request, v *voltrash.View) error {
	rules, _ := a.history.rules()
	out := historyListJSON{Path: "/", Folders: []historyFolderJSON{}, Files: []historyFileJSON{}}
	dirs := func(ds []voltrash.HistoryDir) []historyFolderJSON {
		js := make([]historyFolderJSON, 0, len(ds))
		for _, d := range ds {
			js = append(js, historyFolderJSON{Ino: inoText(d.Ino), Name: d.Name, On: slices.Contains(rules.Folders, d.Ino)})
		}
		return js
	}
	if !r.URL.Query().Has("folder") {
		top, err := v.HistoryTop(r.Context())
		if err != nil {
			return err
		}
		gone, err := v.HistoryGone(r.Context())
		if err != nil {
			return err
		}
		out.Folders, out.Gone = dirs(top), dirs(gone)
		writeJSON(w, http.StatusOK, out)
		return nil
	}
	folder, err := folderNumber(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return nil
	}
	l, err := v.HistoryFolder(r.Context(), folder, &rules)
	if err != nil {
		return err
	}
	out.Path, out.State, out.Skip, out.Folders, out.Kinds, out.More = l.Path, l.State, l.Skip, dirs(l.Folders), l.Kinds, l.More
	for _, f := range l.Files {
		j := historyFileJSON{Name: f.Name, Key: nameKey(f.Name), Live: f.Live, Size: f.Size, Versions: f.Versions, Skip: f.Skip, InPlace: f.InPlace}
		if f.Live && !f.Saved.IsZero() {
			j.SavedAt = f.Saved.UnixMilli()
		}
		if f.Versions > 0 {
			j.LastAt = f.Last.UnixMilli()
		}
		for _, b := range f.Beside {
			j.Beside = append(j.Beside, b.Name)
		}
		out.Files = append(out.Files, j)
	}
	writeJSON(w, http.StatusOK, out)
	return nil
}

type historyVersionJSON struct {
	ID         string `json:"id"`
	SavedAt    int64  `json:"saved_at"`
	ReplacedAt int64  `json:"replaced_at"`
	Size       int64  `json:"size"`
	// Name is the name that it had when it is not that of the page: a former
	// save, or another file that shares the list.
	Name string `json:"name,omitempty"`
	// Who saved it, from the proxy's log; empty when that does not know.
	Who string `json:"who,omitempty"`
	// Waiting: it is still in the trash.
	Waiting bool `json:"waiting,omitempty"`
}

type besideJSON struct {
	Name    string `json:"name"`
	Size    int64  `json:"size"`
	SavedAt int64  `json:"saved_at"`
}

type historyVersionsJSON struct {
	Name     string               `json:"name"`
	Key      string               `json:"key"`
	Live     bool                 `json:"live"`
	Versions []historyVersionJSON `json:"versions"`
	Beside   []besideJSON         `json:"beside,omitempty"`
	// GoneAt is when the server first saw that the file is gone, LeavesAt when
	// all of its versions leave.
	GoneAt   int64 `json:"gone_at,omitempty"`
	LeavesAt int64 `json:"leaves_at,omitempty"`
}

// handleHistoryVersions is GET /api/history/versions?folder=<number>&key=<key>
// (or &name=<name>).
func (a *API) handleHistoryVersions(w http.ResponseWriter, r *http.Request, v *voltrash.View) error {
	folder, err := folderNumber(r)
	q := r.URL.Query()
	name := q.Get("name")
	if err == nil && q.Has("key") {
		name, err = parseNameKey(q.Get("key"))
	} else if err == nil && (name == "" || strings.Contains(name, "/")) {
		err = fmt.Errorf("name must be the name of a file")
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return nil
	}
	rules, _ := a.history.rules()
	f, err := v.HistoryVersions(r.Context(), folder, name, &rules)
	if err != nil {
		return err
	}
	who := map[uint64]string{}
	if p, state, err := v.Where(r.Context(), folder); err == nil && state == voltrash.FolderLive && len(f.Versions) > 0 {
		who = a.history.savedBy(r.Context(), projectOfVolumePath(p+"/x"), folder, f.Name, f.Versions)
	}
	out := historyVersionsJSON{Name: f.Name, Key: nameKey(f.Name), Live: f.Live, Versions: make([]historyVersionJSON, 0, len(f.Versions))}
	for _, x := range f.Versions {
		j := historyVersionJSON{ID: x.ID.String(), SavedAt: x.Saved.UnixMilli(), ReplacedAt: x.Replaced.UnixMilli(), Size: x.Size, Who: who[x.Ino], Waiting: x.ID.Hour != ""}
		if n := string(x.ID.Name); n != f.Name {
			j.Name = n
		}
		out.Versions = append(out.Versions, j)
	}
	for _, b := range f.Beside {
		out.Beside = append(out.Beside, besideJSON{b.Name, b.Size, b.Saved.UnixMilli()})
	}
	if !f.GoneSince.IsZero() && len(f.Versions) > 0 {
		out.GoneAt = f.GoneSince.UnixMilli()
		if rules.GoneDays >= 0 {
			out.LeavesAt = f.GoneSince.Add(time.Duration(rules.GoneDays) * 24 * time.Hour).UnixMilli()
		}
	}
	writeJSON(w, http.StatusOK, out)
	return nil
}

// savedBy looks in the proxy's log for who gave each version its name. The log
// exists only once there are people; it can be long, so this reads for a
// limited time, newest first.
func (h *historyKeeper) savedBy(ctx context.Context, project string, folder uint64, name string, vs []voltrash.Version) map[uint64]string {
	who, want := map[uint64]string{}, map[uint64]bool{}
	oldest := vs[0].Saved
	for _, x := range vs {
		want[x.Ino] = true
		if x.Saved.Before(oldest) {
			oldest = x.Saved
		}
	}
	project, ok := strings.CutPrefix(project, "path:")
	if h.auditDir == "" || !ok {
		return who
	}
	f, end := auditlog.Filter{Project: project, Since: oldest.Add(-24 * time.Hour).UnixMilli()}, time.Now().Add(1500*time.Millisecond)
	for before := uint64(0); len(who) < len(want) && time.Now().Before(end) && ctx.Err() == nil; {
		page, err := auditlog.Query(h.auditDir, f, before, 1000)
		if err != nil {
			log.Printf("manager: version history: the log could not be read: %v", err)
			break
		}
		for i := range page.Records {
			r := &page.Records[i]
			for _, op := range r.Ops {
				if op.Op == "add" && !op.Trash && op.Parent == folder && op.Name == name && want[op.Ino] && who[op.Ino] == "" {
					by := r.PersonName
					if by == "" {
						by = r.Host
					}
					if r.AgentName != "" {
						by = r.AgentName + " (" + by + ")"
					}
					who[op.Ino] = by
				}
			}
		}
		if before = page.Next; before == 0 {
			break
		}
	}
	return who
}

// handleHistoryRestore is POST /api/history/restore {"id":"…"}: a copy of the
// version beside its file.
func (a *API) handleHistoryRestore(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST only", http.StatusMethodNotAllowed)
		return
	}
	if !a.haveHistory(w) {
		return
	}
	var body struct {
		ID string `json:"id"`
		// Zone is the person's time zone at the time of the version, in minutes
		// east of UTC: the copy's name has that time.
		Zone *int `json:"zone"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16)).Decode(&body); err != nil {
		http.Error(w, "invalid JSON: "+err.Error(), http.StatusBadRequest)
		return
	}
	id, err := voltrash.ParseVersionID(body.ID)
	if err != nil {
		http.Error(w, "id is not a version of the list", http.StatusBadRequest)
		return
	}
	if z := body.Zone; z != nil && (*z < -24*60 || *z > 24*60) {
		http.Error(w, "zone is a number of minutes east of UTC", http.StatusBadRequest)
		return
	}
	rules, _ := a.history.rules()
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	t := a.volTrash
	v, err := t.reader()
	dir, state := "", ""
	if err == nil {
		dir, state, err = v.Where(ctx, id.Folder)
	}
	if err != nil {
		trashFail(w, err)
		return
	}
	if state != voltrash.FolderLive {
		dir = "/" + voltrash.RestoredVersionsDir
	}
	req := voltrash.Request{Op: voltrash.OpHistoryRestore, Zone: body.Zone, Items: []voltrash.Item{{ID: body.ID}}, History: &voltrash.HistoryRequest{Rules: rules}}
	release, stop, err := t.checkout(ctx, &req, []string{strings.TrimSuffix(dir, "/") + "/" + string(id.Name)})
	if err != nil {
		trashFail(w, err)
		return
	}
	op, err := t.start("version", 0, false, req, stop, release)
	if err != nil {
		http.Error(w, err.Error(), http.StatusConflict)
		return
	}
	a.trashAnswer(w, r, op, func(reply *voltrash.Reply) (any, error) {
		if reply.Err != nil {
			return nil, reply.Err
		}
		return a.restoredJSON(&reply.Restored[0]), nil
	})
}

// handleHistoryRemove is POST /api/history/remove
// {"folder":"3","key":"…","count":12}: all versions of a file go to the trash.
// count is the number that the user saw.
func (a *API) handleHistoryRemove(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST only", http.StatusMethodNotAllowed)
		return
	}
	if !a.haveHistory(w) {
		return
	}
	var body struct {
		Folder string `json:"folder"`
		Key    string `json:"key"`
		Count  int    `json:"count"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16)).Decode(&body); err != nil {
		http.Error(w, "invalid JSON: "+err.Error(), http.StatusBadRequest)
		return
	}
	folder, err := strconv.ParseUint(body.Folder, 10, 64)
	name, kerr := parseNameKey(body.Key)
	if err != nil || folder <= 1 || kerr != nil || body.Count < 1 {
		http.Error(w, "send the folder, the key and the number of versions of a file of the list", http.StatusBadRequest)
		return
	}
	rules, _ := a.history.rules()
	a.history.mu.Lock()
	root := a.history.st.Root
	a.history.mu.Unlock()
	op, err := a.volTrash.start("versions", 0, false, voltrash.Request{Op: voltrash.OpHistoryRemove, Folder: folder, File: []byte(name), Count: body.Count,
		History: &voltrash.HistoryRequest{Rules: rules, Root: root}}, nil, func() {})
	if err != nil {
		http.Error(w, err.Error(), http.StatusConflict)
		return
	}
	a.trashAnswer(w, r, op, func(reply *voltrash.Reply) (any, error) {
		if reply.Removed != nil {
			a.history.removed(reply.Removed.Count, reply.Removed.Bytes)
		}
		if reply.Err != nil {
			return nil, reply.Err
		}
		return reply.Removed, nil
	})
}

// handleHistoryBack is POST /api/history/back: the history folder, which
// somebody moved, goes back to its place.
func (a *API) handleHistoryBack(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST only", http.StatusMethodNotAllowed)
		return
	}
	if !a.haveHistory(w) {
		return
	}
	a.history.mu.Lock()
	root, away := a.history.st.Root, a.history.st.Away
	a.history.mu.Unlock()
	if away == "" || root == 0 {
		http.Error(w, "The history folder is at its place.", http.StatusConflict)
		return
	}
	op, err := a.volTrash.start("history back", 0, false, voltrash.Request{Op: voltrash.OpHistoryBack, Folder: root}, nil, func() {})
	if err != nil {
		http.Error(w, err.Error(), http.StatusConflict)
		return
	}
	a.trashAnswer(w, r, op, func(reply *voltrash.Reply) (any, error) {
		if reply.Err != nil {
			return nil, reply.Err
		}
		ctx, cancel := context.WithTimeout(context.Background(), historyCallWait)
		defer cancel()
		_ = a.history.pass(ctx, voltrash.HistoryRequest{}) // the status says how it went
		return a.history.status(), nil
	})
}

// historyBefore takes the versions out of the trash before a change of it. It
// answers a refusal itself and returns false. With anyway the change goes on
// without the history: a person must always be able to free a full disk.
func (a *API) historyBefore(w http.ResponseWriter, r *http.Request, how voltrash.HistoryRequest, going func(*voltrash.Entry) bool, anyway bool) bool {
	if a.history != nil && anyway {
		n := a.history.wouldLose(r.Context(), going)
		log.Printf("manager: the trash is changed without the version history; versions that are lost: %d", n)
		a.history.emptied(n, func(hour string) bool {
			return how.TakeWaiting || going(&voltrash.Entry{ID: voltrash.ID{Hour: hour}})
		})
		return true
	}
	err := a.history.beforeTrashChange(r.Context(), how, going)
	if err == nil {
		return true
	}
	var ref *historyRefusal
	if !errors.As(err, &ref) {
		http.Error(w, err.Error(), http.StatusConflict)
		return false
	}
	writeJSON(w, http.StatusConflict, map[string]any{"error": err.Error(), "versions": ref.versions, "can_go_on": true})
	return false
}
