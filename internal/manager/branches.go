package manager

// branches.go: project branches and "See what changed". A branch is a clone of
// a folder that the server makes in the trash helper, as `bg`: the Manager has
// no mount, and the proxy lets only `bg` and `admin` clone a folder
// (internal/voltrash/branch.go). The comparison reads the metadata with the
// Manager's own login. Both are admin requests; agent tokens may not use them.

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lelanddutcher/juicemount/internal/voltrash"
)

const (
	branchesKept = 100
	// One comparison reads at most this many names of both sides together: it
	// holds a folder's names and the folders that wait in memory.
	diffEntries    = 500000
	diffRows       = 1000
	diffRowsMost   = 5000
	diffTime       = 60 * time.Second
	branchRunning  = "running"
	branchDone     = "done"
	branchFailed   = "failed"
	branchCutShort = "The branch was stopped before it was finished. Look whether the folder is there. What was made half takes metadata memory until a GC with deletion (Maintenance) removes it, a day or more later."
)

// branchRecord is one request for a branch. Times are unix ms.
type branchRecord struct {
	ID      string `json:"id"`
	From    string `json:"from"`
	To      string `json:"to"`
	Status  string `json:"status"` // running | done | failed
	Started int64  `json:"started_at"`
	Ended   int64  `json:"ended_at,omitempty"`
	Entries uint64 `json:"entries,omitempty"` // files and folders
	Client  string `json:"client,omitempty"`  // the address that asked
	Error   string `json:"error,omitempty"`
}

// branchKeeper runs one branch at a time and keeps what was asked, in
// branches.json beside the state file.
type branchKeeper struct {
	file string // "" = kept until the Manager stops
	ctx  context.Context
	diff chan struct{} // one comparison at a time

	mu     sync.Mutex
	list   []branchRecord // newest last
	unread bool           // the file is there and cannot be read: leave it
}

func newBranchKeeper(ctx context.Context, managerState string) *branchKeeper {
	k := &branchKeeper{ctx: ctx, diff: make(chan struct{}, 1)}
	if managerState == "" {
		return k
	}
	k.file = filepath.Join(filepath.Dir(managerState), "branches.json")
	b, err := os.ReadFile(k.file)
	if err == nil {
		err = json.Unmarshal(b, &k.list)
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		log.Printf("manager: %s cannot be read, so it is not written: %v", k.file, err)
		k.list, k.unread = nil, true
	}
	for i := range k.list {
		if k.list[i].Status == branchRunning {
			k.list[i].Status, k.list[i].Error = branchFailed, branchCutShort
		}
	}
	return k
}

func (k *branchKeeper) saveLocked() {
	if k.file == "" || k.unread {
		return
	}
	b, err := json.Marshal(k.list)
	if err == nil {
		err = writeFileAtomic0600(k.file, b)
	}
	if err != nil {
		log.Printf("manager: could not save %s: %v", k.file, err)
	}
}

func (k *branchKeeper) get(id string) (r branchRecord) {
	k.mu.Lock()
	defer k.mu.Unlock()
	for _, x := range k.list {
		if x.ID == id {
			r = x
		}
	}
	return r
}

func (k *branchKeeper) update(id string, change func(*branchRecord)) {
	k.mu.Lock()
	defer k.mu.Unlock()
	for i := range k.list {
		if k.list[i].ID == id {
			change(&k.list[i])
		}
	}
}

// end records how a branch ended, and frees the slot.
func (k *branchKeeper) end(id string, entries uint64, failed string) {
	k.update(id, func(r *branchRecord) {
		r.Status, r.Ended = branchDone, time.Now().UnixMilli()
		if failed != "" {
			r.Status, r.Error = branchFailed, failed
		} else {
			r.Entries = entries
		}
	})
	k.mu.Lock()
	defer k.mu.Unlock()
	k.saveLocked()
}

// branchMessage and branchFail are trashMessage and trashFail in the words of
// a branch.
func branchMessage(e *voltrash.Error) string {
	if e.Code == voltrash.CodeDenied && os.Getenv("JM_META_BG_PASSWORD") == "" {
		return e.Msg + " The Manager needs JM_META_BG_PASSWORD (the bg login of the Redis proxy) to make a branch."
	}
	return e.Msg
}

func branchFail(w http.ResponseWriter, err error) {
	var e *voltrash.Error
	switch {
	case !errors.As(err, &e):
		trashFail(w, err)
	case e.Code == voltrash.CodeDenied:
		http.Error(w, branchMessage(e), http.StatusForbidden)
	case e.Code == voltrash.CodeExists || e.Code == voltrash.CodeNotDir:
		http.Error(w, e.Msg, http.StatusConflict)
	default:
		trashFail(w, e)
	}
}

// begin records a new branch; false while another one runs.
func (k *branchKeeper) begin(r branchRecord) bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	if slices.ContainsFunc(k.list, func(x branchRecord) bool { return x.Status == branchRunning }) {
		return false
	}
	k.list = append(k.list, r)
	if n := len(k.list) - branchesKept; n > 0 {
		k.list = slices.Delete(k.list, 0, n)
	}
	k.saveLocked()
	return true
}

func (a *API) registerBranches(mux routeMux, prefix string) {
	mux.HandleFunc(prefix+"/api/branches", a.auth(a.handleBranches))
	mux.HandleFunc(prefix+"/api/branches/diff", a.auth(a.handleBranchDiff))
}

const branchesNeed = "Branches need the standard install, where the Manager reads the volume's metadata (JM_META)."

// handleBranches is GET (the branches that were asked for, newest first) and
// POST {"from":"/Work/ProjA","to":"/Work/ProjA-agent"} of /api/branches. The
// answer to a POST that takes long is 202; GET says how it ended.
func (a *API) handleBranches(w http.ResponseWriter, r *http.Request) {
	k := a.branches
	switch r.Method {
	case http.MethodGet:
		out := []branchRecord{}
		if k != nil {
			k.mu.Lock()
			out = append(out, k.list...)
			k.mu.Unlock()
			slices.Reverse(out)
		}
		writeJSON(w, http.StatusOK, map[string]any{"available": k != nil, "branches": out})
		return
	case http.MethodPost:
	default:
		http.Error(w, "GET or POST", http.StatusMethodNotAllowed)
		return
	}
	if k == nil {
		http.Error(w, branchesNeed, http.StatusNotImplemented)
		return
	}
	var body struct {
		From string `json:"from"`
		To   string `json:"to"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16)).Decode(&body); err != nil {
		http.Error(w, "invalid JSON: "+err.Error(), http.StatusBadRequest)
		return
	}
	for _, p := range []string{body.From, body.To} {
		if _, err := voltrash.FolderPath(p); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
	}
	from, to := strings.TrimSuffix(body.From, "/"), strings.TrimSuffix(body.To, "/")
	if to == from || strings.HasPrefix(to, from+"/") {
		http.Error(w, "A branch cannot be inside the folder it is made from.", http.StatusBadRequest)
		return
	}
	rec := branchRecord{ID: rand.Text(), From: from, To: to, Status: branchRunning, Started: time.Now().UnixMilli(), Client: r.RemoteAddr}
	// The slot is taken before the checkout. Every checkout of the Manager has
	// the same lease: one that is refused afterwards would give back the
	// lease of the branch that runs.
	if !k.begin(rec) {
		http.Error(w, "Another branch is being made. Try again when it has ended.", http.StatusConflict)
		return
	}
	// The branch is a write: it must not appear in a project that a Mac has.
	req := voltrash.Request{Op: voltrash.OpBranch, From: from, To: to}
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	release, stop, err := a.volTrash.checkout(ctx, &req, []string{to})
	if err != nil {
		var ve *voltrash.Error
		if errors.As(err, &ve) {
			err = &voltrash.Error{Code: ve.Code, Msg: "The branch was not started: the project lease could not be checked."}
		}
		k.end(rec.ID, 0, err.Error())
		branchFail(w, err)
		return
	}
	log.Printf("manager: branch %q from %q asked by %s", to, from, r.RemoteAddr)
	ended := make(chan *voltrash.Error, 1)
	go a.makeBranch(req, rec, release, stop, ended)
	select {
	case e := <-ended:
		if e != nil {
			branchFail(w, e)
			return
		}
		writeJSON(w, http.StatusCreated, k.get(rec.ID))
	case <-time.After(trashAnswerWait):
		writeJSON(w, http.StatusAccepted, k.get(rec.ID))
	case <-r.Context().Done():
	}
}

// makeBranch runs the helper. It goes on when the browser leaves, and ends
// with the Manager or with a lost project lease.
func (a *API) makeBranch(req voltrash.Request, rec branchRecord, release func(), stop <-chan struct{}, ended chan<- *voltrash.Error) {
	k := a.branches
	ctx, cancel := context.WithCancel(k.ctx)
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
	url, password := metaHelperLogin(a.volTrash.metaURL)
	req.MetaURL = url
	reply := a.volTrash.run.Run(ctx, req, password, func(done int) {
		k.update(rec.ID, func(r *branchRecord) { r.Entries = uint64(done) })
	})
	release()
	if reply.Err != nil && reply.Err.Code == voltrash.CodeInterrupt {
		log.Printf("manager: branch %q: %s", rec.To, reply.Err.Msg)
		reply.Err.Msg = branchCutShort // the helper's words are those of the trash
	}
	if reply.Err == nil && reply.Branch == nil {
		reply.Err = &voltrash.Error{Code: voltrash.CodeIO, Msg: "The helper gave no answer."}
	}
	if reply.Err != nil {
		k.end(rec.ID, 0, branchMessage(reply.Err))
	} else {
		k.end(rec.ID, reply.Branch.Entries, "")
	}
	r := k.get(rec.ID)
	log.Printf("manager: branch %q from %q: %s, %d files and folders, %.1f s %s", r.To, r.From, r.Status, r.Entries, float64(r.Ended-r.Started)/1000, r.Error)
	ended <- reply.Err
}

// handleBranchDiff is GET /api/branches/diff?from=/a&to=/b[&limit=n].
func (a *API) handleBranchDiff(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "GET only", http.StatusMethodNotAllowed)
		return
	}
	if a.branches == nil {
		http.Error(w, branchesNeed, http.StatusNotImplemented)
		return
	}
	q := r.URL.Query()
	from, to := q.Get("from"), q.Get("to")
	for _, p := range []string{from, to} {
		if _, err := voltrash.FolderPath(p); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
	}
	lim := voltrash.DiffLimits{Entries: diffEntries, Changes: diffRows}
	if s := q.Get("limit"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n < 1 || n > diffRowsMost {
			http.Error(w, "limit is a number from 1 to "+strconv.Itoa(diffRowsMost), http.StatusBadRequest)
			return
		}
		lim.Changes = n
	}
	select {
	case a.branches.diff <- struct{}{}:
		defer func() { <-a.branches.diff }()
	default:
		http.Error(w, "Another comparison is running. Try again when it has ended.", http.StatusTooManyRequests)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), diffTime)
	defer cancel()
	v, err := a.volTrash.reader()
	var d *voltrash.Diff
	if err == nil {
		d, err = v.Diff(ctx, from, to, lim)
	}
	var ve *voltrash.Error
	switch {
	case errors.As(err, &ve) && ve.Code == voltrash.CodeNotDir:
		http.Error(w, ve.Msg, http.StatusConflict)
	case err != nil:
		trashFail(w, err)
	default:
		writeJSON(w, http.StatusOK, d)
	}
}
