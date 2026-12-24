package manager

// trash_volume.go: the Trash tab of a Manager that has no mount of the volume
// (the standard install). The list reads the metadata; every change runs in a
// short helper process, this program started again (internal/voltrash says
// why). The helper logs in as `bg`, the login gc and compact use: the proxy
// lets no other one but admin write in the trash. The proxy does not check
// the project leases of `bg`, so a restore checks the project out first here.

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lelanddutcher/juicemount/internal/voltrash"
)

const (
	// trashAnswerWait: an operation that takes longer is answered with 202
	// and followed at /api/trash/op.
	trashAnswerWait = 20 * time.Second
	// trashConfirmTTL: how long a prepared deletion can be confirmed.
	trashConfirmTTL  = 15 * time.Minute
	trashConfirmKept = 4
	trashMaxItems    = 1000 // items of one restore request
)

type volumeTrash struct {
	metaURL string // with the Manager's own login; only reads
	run     voltrash.Runner
	leaser  func() ProjectLeaser
	small   chan struct{} // helpers for single entries at the same time

	mu       sync.Mutex
	view     *voltrash.View
	busy     map[string]bool // entries in work
	op       *trashOp        // the latest long operation
	prepared []*trashConfirm // newest last
}

// trashOp is a restore or removal of many entries. One runs at a time.
type trashOp struct {
	ID      string          `json:"id"`
	Kind    string          `json:"kind"` // restore | remove
	Started int64           `json:"started_at"`
	Done    int             `json:"done"`
	Total   int             `json:"total,omitempty"`
	Running bool            `json:"running"`
	Reply   *voltrash.Reply `json:"-"`
	Result  any             `json:"result,omitempty"`
	Error   string          `json:"error,omitempty"`
	ended   chan struct{}
}

type trashConfirm struct {
	token string
	at    time.Time
	sel   *voltrash.Selection
	all   bool // the whole trash
}

func newVolumeTrash(metaURL string, leaser func() ProjectLeaser) *volumeTrash {
	return &volumeTrash{metaURL: metaURL, leaser: leaser, small: make(chan struct{}, 4), busy: map[string]bool{}}
}

func (t *volumeTrash) reader() (*voltrash.View, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.view == nil {
		v, err := voltrash.OpenView(t.metaURL)
		if err != nil {
			return nil, err
		}
		t.view = v
	}
	return t.view, nil
}

// trashEntryJSON is TrashEntry plus what only the metadata knows.
type trashEntryJSON struct {
	TrashEntry
	ID string `json:"id"`
	// Stamp goes back with a restore, so it acts on the entry that was shown.
	Stamp       string `json:"stamp"`
	Name        string `json:"name"`
	Kind        string `json:"kind"`
	Folder      string `json:"folder"` // inode of its folder, for ?folder=
	FolderState string `json:"folder_state,omitempty"`
	Ino         string `json:"ino"`
	NameCut     bool   `json:"name_cut,omitempty"`
	Inside      int64  `json:"inside,omitempty"`
}

type trashPageJSON struct {
	Entries []trashEntryJSON `json:"entries"`
	Total   int64            `json:"total"`
	Limit   int              `json:"limit"`
	Next    string           `json:"next_cursor,omitempty"`
	// Folder is the path of the folder asked for with ?folder=.
	Folder      string `json:"folder,omitempty"`
	FolderState string `json:"folder_state,omitempty"`
}

func (a *API) volumeTrashList(w http.ResponseWriter, r *http.Request) {
	t, q := a.volTrash, r.URL.Query()
	if o := q.Get("offset"); o != "" && o != "0" {
		http.Error(w, "this list has no offset; send the next_cursor of the previous page as cursor", http.StatusBadRequest)
		return
	}
	_, limit := parseTrashPagination("", q.Get("limit"))
	query := voltrash.Query{Limit: limit, Cursor: q.Get("cursor"), Match: q.Get("q")}
	if f := q.Get("folder"); f != "" {
		n, err := strconv.ParseUint(f, 10, 64)
		if err != nil || n == 0 {
			http.Error(w, "folder must be the number of a folder", http.StatusBadRequest)
			return
		}
		query.Folder = n
	}
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	v, err := t.reader()
	if err != nil {
		trashFail(w, err)
		return
	}
	page, err := v.List(ctx, query)
	if err != nil {
		if errors.Is(err, voltrash.ErrCursor) {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		trashFail(w, err)
		return
	}
	out := trashPageJSON{Entries: make([]trashEntryJSON, 0, len(page.Rows)), Total: page.Total, Limit: limit, Next: page.Next}
	if query.Folder != 0 {
		p, state, err := v.Where(ctx, query.Folder)
		if err != nil {
			trashFail(w, err)
			return
		}
		out.FolderState = state
		if p != "" {
			out.Folder = a.userPath(p)
		}
	}
	for i := range page.Rows {
		e := &page.Rows[i]
		j := trashEntryJSON{
			TrashEntry: TrashEntry{Path: a.userPath("/" + e.ID.Path()), OriginalPath: e.OriginalPath,
				DeletedAt: e.Deleted.UnixMilli(), Size: e.Size},
			ID: e.ID.String(), Stamp: strconv.FormatInt(e.Stamp(), 10), Name: e.Name, Kind: e.Kind,
			Folder: strconv.FormatUint(e.Folder, 10), FolderState: e.FolderState,
			Ino: strconv.FormatUint(e.Ino, 10), NameCut: e.Cut, Inside: e.Inside,
		}
		out.Entries = append(out.Entries, j)
	}
	writeJSON(w, http.StatusOK, out)
}

func (a *API) userPath(p string) string { return strings.TrimSuffix(a.destMount, "/") + p }

// trashFail answers an error in words a user can act on.
func trashFail(w http.ResponseWriter, err error) {
	var e *voltrash.Error
	var leased *ProjectLeasedError
	switch {
	case errors.As(err, &leased):
		http.Error(w, leased.Error(), http.StatusConflict)
	case !errors.As(err, &e):
		log.Printf("manager: trash: %v", err)
		http.Error(w, "The metadata server did not answer. Nothing was changed.", http.StatusBadGateway)
	default:
		status := map[string]int{
			voltrash.CodeGone: http.StatusNotFound, voltrash.CodeChanged: http.StatusConflict,
			voltrash.CodeProject: http.StatusConflict, voltrash.CodeDenied: http.StatusForbidden, voltrash.CodeFull: http.StatusInsufficientStorage,
			voltrash.CodeInterrupt: http.StatusServiceUnavailable,
		}[e.Code]
		switch {
		case status == 0:
			status = http.StatusBadGateway
		case e.Code == voltrash.CodeGone && e.Where != "":
			status = http.StatusConflict
		}
		http.Error(w, trashMessage(e), status)
	}
}

func trashMessage(e *voltrash.Error) string {
	if e.Code == voltrash.CodeDenied && os.Getenv("JM_META_BG_PASSWORD") == "" {
		return e.Msg + " The Manager needs JM_META_BG_PASSWORD (the bg login of the Redis proxy) to change the trash."
	}
	return e.Msg
}

type trashItemRequest struct {
	ID    string `json:"id"`
	Stamp string `json:"stamp"`
}

type volumeRestoreRequest struct {
	trashItemRequest
	Path       string             `json:"path"`
	TargetPath string             `json:"target_path"`
	Items      []trashItemRequest `json:"items"`
	// Folder restores everything the trash holds from this folder, which is
	// still in the volume.
	Folder string `json:"folder"`
}

func (i trashItemRequest) item() (voltrash.Item, voltrash.ID, error) {
	id, err := voltrash.ParseID(i.ID)
	it := voltrash.Item{ID: i.ID}
	if err == nil && i.Stamp != "" {
		it.Stamp, err = strconv.ParseInt(i.Stamp, 10, 64)
	}
	return it, id, err
}

// userTrashID reads an entry's path as the list shows it.
func (a *API) userTrashID(p string) (voltrash.ID, error) {
	rel, ok := strings.CutPrefix(p, strings.TrimSuffix(a.destMount, "/")+"/")
	if !ok {
		return voltrash.ID{}, errors.New("not a trash entry path")
	}
	return voltrash.IDFromPath(rel)
}

// restoredJSON is one result of a restore. RestoredAt keeps the name of the
// mount mode's answer.
type restoredJSON struct {
	ID         string `json:"id,omitempty"`
	RestoredAt string `json:"restored_at,omitempty"`
	Renamed    bool   `json:"renamed,omitempty"`
	FolderGone bool   `json:"folder_gone,omitempty"`
	NameCut    bool   `json:"name_cut,omitempty"`
	Items      int    `json:"items"`
	Left       int    `json:"left,omitempty"`
	Lost       int    `json:"lost,omitempty"`
	InHistory  int    `json:"in_history,omitempty"`
	Error      string `json:"error,omitempty"`
}

func (a *API) restoredJSON(r *voltrash.Restored) restoredJSON {
	out := restoredJSON{ID: r.ID, Renamed: r.Renamed, FolderGone: r.FolderGone, NameCut: r.NameCut, Items: r.Items, Left: r.Left, Lost: r.Lost, InHistory: r.InHistory}
	if r.Path != "" {
		out.RestoredAt = a.userPath(r.Path)
	}
	if r.Err != nil {
		out.Error = trashMessage(r.Err)
	}
	return out
}

func (a *API) volumeTrashRestore(w http.ResponseWriter, r *http.Request) {
	t := a.volTrash
	var body volumeRestoreRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<20)).Decode(&body); err != nil {
		http.Error(w, "invalid JSON: "+err.Error(), http.StatusBadRequest)
		return
	}
	if body.TargetPath != "" {
		http.Error(w, "this Manager has no mount: it restores to the original folder only, without target_path", http.StatusBadRequest)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	v, err := t.reader()
	if err != nil {
		trashFail(w, err)
		return
	}
	req := voltrash.Request{Op: voltrash.OpRestore}
	var paths []string // where things will land, for the project leases
	long := len(body.Items) > 1
	if body.Folder != "" {
		folder, err := strconv.ParseUint(body.Folder, 10, 64)
		if err != nil {
			http.Error(w, "folder must be the number of a folder", http.StatusBadRequest)
			return
		}
		p, state, err := v.Where(ctx, folder)
		if err == nil && state != voltrash.FolderLive {
			err = &voltrash.Error{Code: voltrash.CodeGone, Msg: "This folder is no longer in the volume."}
		}
		if err != nil {
			trashFail(w, err)
			return
		}
		req.Op, req.Folder, long, paths = voltrash.OpRestoreFrom, folder, true, []string{p + "/x"}
	} else {
		items := body.Items
		if len(items) == 0 {
			if body.ID == "" && body.Path != "" {
				id, err := a.userTrashID(body.Path)
				if err != nil {
					http.Error(w, "path is not a trash entry", http.StatusBadRequest)
					return
				}
				body.ID = id.String()
			}
			items = []trashItemRequest{body.trashItemRequest}
		}
		if len(items) > trashMaxItems {
			http.Error(w, fmt.Sprintf("at most %d items at once", trashMaxItems), http.StatusBadRequest)
			return
		}
		homes := map[uint64]voltrash.Home{}
		for _, i := range items {
			it, id, err := i.item()
			if err != nil {
				http.Error(w, "id is not a trash entry", http.StatusBadRequest)
				return
			}
			req.Items = append(req.Items, it)
			e, err := v.Get(ctx, id)
			if err != nil {
				var ve *voltrash.Error
				if len(items) > 1 && errors.As(err, &ve) {
					continue // the helper reports it for this item
				}
				trashFail(w, err)
				return
			}
			home, ok := homes[e.Folder]
			if !ok {
				if home, err = v.Home(ctx, e.Folder); err != nil {
					trashFail(w, err)
					return
				}
				homes[e.Folder] = home
			}
			paths = append(paths, strings.TrimSuffix(home.Dir, "/")+"/"+e.Name)
			long = long || e.Kind == voltrash.KindFolder
		}
	}
	release, stop, err := t.checkout(ctx, &req, paths)
	if err != nil {
		trashFail(w, err)
		return
	}
	op, err := t.start("restore", 0, long, req, stop, release)
	if err != nil {
		http.Error(w, err.Error(), http.StatusConflict)
		return
	}
	a.trashAnswer(w, r, op, func(reply *voltrash.Reply) (any, error) {
		results := make([]restoredJSON, len(reply.Restored))
		for i := range reply.Restored {
			results[i] = a.restoredJSON(&reply.Restored[i])
		}
		if len(body.Items) == 0 {
			if len(results) == 1 {
				if e := reply.Restored[0].Err; e != nil {
					return nil, e
				}
				return results[0], nil
			}
			if reply.Err != nil {
				return nil, reply.Err
			}
		}
		if reply.Err != nil && len(results) == 0 {
			return nil, reply.Err
		}
		return map[string]any{"results": results}, nil
	})
}

// checkout takes the project leases of a restore. stop ends when one is lost.
func (t *volumeTrash) checkout(ctx context.Context, req *voltrash.Request, paths []string) (release func(), stop <-chan struct{}, err error) {
	var leaser ProjectLeaser
	if t.leaser != nil {
		leaser = t.leaser()
	}
	if leaser == nil {
		return func() {}, nil, nil
	}
	req.ProjectDepth = projectDepth
	var projects []string
	for _, p := range paths {
		if proj := projectOfVolumePath(p); proj != "" && !slices.Contains(projects, proj) {
			projects = append(projects, proj)
			req.Projects = append(req.Projects, strings.TrimPrefix(proj, "path:"))
		}
	}
	if len(projects) == 0 {
		return func() {}, nil, nil
	}
	release, stop, err = leaser.Checkout(ctx, projects)
	var leased *ProjectLeasedError
	if err != nil && !errors.As(err, &leased) {
		log.Printf("manager: trash restore lease checkout failed: %v", err)
		err = &voltrash.Error{Code: voltrash.CodeInterrupt, Msg: "The restore was not started: the project lease could not be checked."}
	}
	if release == nil {
		release = func() {}
	}
	return release, stop, err
}

// start runs a request in a helper. after runs when it ended, also when it
// was not started.
func (t *volumeTrash) start(kind string, total int, long bool, req voltrash.Request, stop <-chan struct{}, after func()) (*trashOp, error) {
	op := &trashOp{ID: rand.Text(), Kind: kind, Started: time.Now().UnixMilli(), Total: total, Running: true, ended: make(chan struct{})}
	t.mu.Lock()
	if long && t.op != nil && t.op.Running {
		done := t.op.Done
		t.mu.Unlock()
		after()
		return nil, fmt.Errorf("Another restore or removal is running (%d done). Try again when it has ended.", done)
	}
	for _, it := range req.Items {
		if t.busy[it.ID] {
			t.mu.Unlock()
			after()
			return nil, errors.New("Somebody else is restoring this item at this moment. Reload the list to see where it went.")
		}
	}
	for _, it := range req.Items {
		t.busy[it.ID] = true
	}
	if long {
		t.op = op
	}
	t.mu.Unlock()

	url, password := metaHelperLogin(t.metaURL)
	req.MetaURL = url
	go func() {
		// Not the request's context: closing the browser must not stop half
		// a restore.
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		if stop != nil {
			go func() {
				select {
				case <-stop:
					cancel()
				case <-ctx.Done():
				}
			}()
		}
		if !long {
			t.small <- struct{}{}
			defer func() { <-t.small }()
		}
		reply := t.run.Run(ctx, req, password, func(done int) {
			t.mu.Lock()
			op.Done = done
			t.mu.Unlock()
		})
		after()
		log.Printf("manager: trash %s ended: %s", kind, trashSummary(reply))
		t.mu.Lock()
		for _, it := range req.Items {
			delete(t.busy, it.ID)
		}
		op.Reply, op.Running = reply, false
		t.mu.Unlock()
		close(op.ended)
	}()
	return op, nil
}

func trashSummary(r *voltrash.Reply) string {
	var parts []string
	items, failed := 0, 0
	for _, x := range r.Restored {
		items += x.Items
		if x.Err != nil {
			failed++
		}
	}
	if len(r.Restored) > 0 {
		parts = append(parts, fmt.Sprintf("%d item(s) restored, %d request(s) refused", items, failed))
	}
	if r.Removed != nil {
		parts = append(parts, fmt.Sprintf("%d item(s) removed, %d failed", r.Removed.Count, r.Removed.Failed))
	}
	if r.Err != nil {
		parts = append(parts, r.Err.Msg)
	}
	return strings.Join(parts, "; ")
}

// trashAnswer waits for a short operation, and hands a long one over to
// /api/trash/op.
func (a *API) trashAnswer(w http.ResponseWriter, r *http.Request, op *trashOp, result func(*voltrash.Reply) (any, error)) {
	t := a.volTrash
	settled := make(chan error, 1)
	go func() {
		<-op.ended
		res, err := result(op.Reply)
		t.mu.Lock()
		op.Result = res
		if err != nil {
			op.Error = err.Error()
			var e *voltrash.Error
			if errors.As(err, &e) {
				op.Error = trashMessage(e)
			}
		}
		t.mu.Unlock()
		settled <- err
	}()
	wait := time.NewTimer(trashAnswerWait)
	defer wait.Stop()
	select {
	case err := <-settled:
		if err != nil {
			trashFail(w, err)
			return
		}
		writeJSON(w, http.StatusOK, op.Result)
	case <-wait.C:
		writeJSON(w, http.StatusAccepted, t.status(op))
	case <-r.Context().Done():
	}
}

func (t *volumeTrash) status(op *trashOp) trashOp {
	t.mu.Lock()
	defer t.mu.Unlock()
	return *op
}

// handleTrashOp is GET /api/trash/op: the latest long operation.
func (a *API) handleTrashOp(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "GET only", http.StatusMethodNotAllowed)
		return
	}
	if a.volTrash == nil {
		writeJSON(w, http.StatusOK, trashOp{})
		return
	}
	t := a.volTrash
	t.mu.Lock()
	op := t.op
	t.mu.Unlock()
	if op == nil {
		op = &trashOp{}
	}
	writeJSON(w, http.StatusOK, t.status(op))
}

type trashPrepareResponse struct {
	Token string `json:"token"`
	Count int    `json:"count"`
	// Inside is the part of Count that an interrupted restore left inside
	// the folders: no row of the list shows it.
	Inside    int   `json:"inside,omitempty"`
	Bytes     int64 `json:"bytes"`
	// Versions of Count are the last contents of deleted files, which the page
	// of the version history lists too: they are gone from there as well.
	Versions  int `json:"versions,omitempty"`
	ExpiresIn int `json:"expires_in_seconds"`
}

// handleTrashPrepare is POST /api/trash/prepare: it counts what a deletion
// would remove and fixes that set under a token. POST /api/trash/empty with
// the token removes exactly these entries, not what was deleted since.
func (a *API) handleTrashPrepare(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST only", http.StatusMethodNotAllowed)
		return
	}
	t := a.volTrash
	if t == nil {
		http.Error(w, "with a mount, delete entries directly", http.StatusNotImplemented)
		return
	}
	var body struct {
		All   bool               `json:"all"`
		Items []trashItemRequest `json:"items"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<20)).Decode(&body); err != nil || body.All == (len(body.Items) > 0) {
		http.Error(w, `send {"all":true} or {"items":[{"id":"…"}]}`, http.StatusBadRequest)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Minute)
	defer cancel()
	v, err := t.reader()
	if err != nil {
		trashFail(w, err)
		return
	}
	var ids []voltrash.ID
	for _, i := range body.Items {
		it, id, err := i.item()
		if err != nil {
			http.Error(w, "id is not a trash entry", http.StatusBadRequest)
			return
		}
		if e, err := v.Get(ctx, id); err != nil {
			trashFail(w, err)
			return
		} else if it.Stamp != 0 && it.Stamp != e.Stamp() {
			trashFail(w, &voltrash.Error{Code: voltrash.CodeChanged, Msg: "An item was restored and deleted again since the list was read. Reload the list."})
			return
		}
		ids = append(ids, id)
	}
	sel, err := v.Select(ctx, ids)
	if err != nil {
		trashFail(w, err)
		return
	}
	versions := 0
	if a.history != nil && !body.All {
		if versions, err = a.history.lost(ctx, true, sel.In); err != nil {
			trashFail(w, err)
			return
		}
	}
	var b [16]byte
	_, _ = rand.Read(b[:])
	c := &trashConfirm{token: hex.EncodeToString(b[:]), at: time.Now(), sel: sel, all: body.All}
	t.mu.Lock()
	t.prepared = slices.DeleteFunc(append(t.prepared, c), func(c *trashConfirm) bool { return time.Since(c.at) > trashConfirmTTL })
	if n := len(t.prepared); n > trashConfirmKept {
		t.prepared = slices.Delete(t.prepared, 0, n-trashConfirmKept)
	}
	t.mu.Unlock()
	writeJSON(w, http.StatusOK, trashPrepareResponse{Token: c.token, Count: sel.Count, Inside: sel.Inside, Bytes: sel.Bytes, Versions: versions, ExpiresIn: int(trashConfirmTTL / time.Second)})
}

func (t *volumeTrash) take(token string) *trashConfirm {
	t.mu.Lock()
	defer t.mu.Unlock()
	for i, c := range t.prepared {
		if c.token == token && time.Since(c.at) <= trashConfirmTTL {
			t.prepared = slices.Delete(t.prepared, i, i+1)
			return c
		}
	}
	return nil
}

// volumeTrashEmpty removes a prepared set. The confirm header was checked.
func (a *API) volumeTrashEmpty(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Token string `json:"token"`
		// Anyway: the history could not take its versions, and the user said
		// to go on.
		Anyway bool `json:"anyway"`
	}
	_ = json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&body)
	if body.Token == "" {
		http.Error(w, "count first: POST /api/trash/prepare, then send its token here", http.StatusPreconditionRequired)
		return
	}
	c := a.volTrash.take(body.Token)
	if c == nil {
		http.Error(w, "This confirmation is no longer valid. Count again and confirm again.", http.StatusConflict)
		return
	}
	// What the version history has not taken yet would be gone for good.
	if !a.historyBefore(w, r, voltrash.HistoryRequest{TakeWaiting: c.all}, c.sel.In, body.Anyway) {
		// The confirmation stays good for "anyway".
		a.volTrash.mu.Lock()
		a.volTrash.prepared = append(a.volTrash.prepared, c)
		a.volTrash.mu.Unlock()
		return
	}
	a.removeSelection(w, r, c.sel, func(rm *voltrash.Removed) any { return rm })
}

func (a *API) removeSelection(w http.ResponseWriter, r *http.Request, sel *voltrash.Selection, result func(*voltrash.Removed) any) {
	op, err := a.volTrash.start("remove", sel.Count, true, voltrash.Request{Op: voltrash.OpRemove, Marks: voltrash.PackMarks(sel.Marks)}, nil, func() {})
	if err != nil {
		http.Error(w, err.Error(), http.StatusConflict)
		return
	}
	a.trashAnswer(w, r, op, func(reply *voltrash.Reply) (any, error) {
		switch {
		case reply.Err != nil:
			return reply.Removed, reply.Err
		case reply.Removed.Failed > 0 && reply.Removed.Count == 0:
			return nil, &voltrash.Error{Code: voltrash.CodeDenied, Msg: reply.Removed.Error}
		}
		return result(reply.Removed), nil
	})
}

// volumeTrashDelete removes one entry that stands for nothing else. Anything
// more, also what an interrupted restore left inside a folder, is counted and
// confirmed first.
func (a *API) volumeTrashDelete(w http.ResponseWriter, r *http.Request) {
	var body struct {
		trashItemRequest
		Path string `json:"path"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&body); err != nil {
		http.Error(w, "invalid JSON: "+err.Error(), http.StatusBadRequest)
		return
	}
	if body.ID == "" && body.Path != "" {
		if id, err := a.userTrashID(body.Path); err == nil {
			body.ID = id.String()
		}
	}
	it, id, err := body.item()
	if err != nil {
		http.Error(w, "path is not a trash entry", http.StatusBadRequest)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	v, err := a.volTrash.reader()
	var e voltrash.Entry
	var sel *voltrash.Selection
	if err == nil {
		e, err = v.Get(ctx, id)
	}
	if err == nil && it.Stamp != 0 && it.Stamp != e.Stamp() {
		err = &voltrash.Error{Code: voltrash.CodeChanged, Msg: "This item was restored and deleted again since the list was read. Reload the list."}
	}
	if err == nil {
		sel, err = v.Select(ctx, []voltrash.ID{id})
	}
	if err != nil {
		trashFail(w, err)
		return
	}
	if sel.Count > 1 {
		http.Error(w, fmt.Sprintf("this folder stands for %d items: POST /api/trash/prepare, then confirm with its token", sel.Count), http.StatusPreconditionRequired)
		return
	}
	a.removeSelection(w, r, sel, func(rm *voltrash.Removed) any { return rm })
}
