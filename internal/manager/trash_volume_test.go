package manager

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/lelanddutcher/juicemount/internal/redisurl"
	"github.com/lelanddutcher/juicemount/internal/voltrash"
	"github.com/redis/go-redis/v9"
)

// TestMain lets the test program be the trash helper, as the Manager's own
// binary is.
func TestMain(m *testing.M) {
	if len(os.Args) == 2 && os.Args[1] == voltrash.HelperArg {
		if strings.HasSuffix(os.Getenv("TMPDIR"), "helper-dies") {
			os.Exit(1) // a helper that ends without an answer
		}
		if err := voltrash.Serve(os.Stdin, os.Stdout); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

type trashFixture struct {
	t   *testing.T
	mux *http.ServeMux
	m   meta.Meta
	ctx meta.Context
	mgr *JobManager
	url string
}

// newTrashFixture is a Manager without a mount on a throwaway volume in
// JM_TEST_TRASH_MANAGER_REDIS (a database of its own; it is flushed).
func newTrashFixture(t *testing.T, stateFile ...string) *trashFixture {
	t.Helper()
	url := os.Getenv("JM_TEST_TRASH_MANAGER_REDIS")
	if url == "" {
		t.Skip("set JM_TEST_TRASH_MANAGER_REDIS to a disposable Redis database of its own (it is flushed)")
	}
	opts, err := redisurl.Parse(url)
	if err != nil {
		t.Fatal(err)
	}
	rdb := redis.NewClient(opts)
	defer rdb.Close()
	if err := rdb.FlushDB(context.Background()).Err(); err != nil {
		t.Fatal(err)
	}
	conf := meta.DefaultConf()
	conf.NoBGJob, conf.MaxDeletes = true, 0
	m := meta.NewClient(url, conf)
	if err := m.Init(&meta.Format{Name: "trash", UUID: "00000000-0000-4000-8000-000000000002", Storage: "file",
		Bucket: t.TempDir() + "/", BlockSize: 4096, TrashDays: 7, DirStats: true}, false); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Load(true); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { m.Shutdown() })
	mux := http.NewServeMux()
	mgr := Register(mux, "", Config{MetaURL: url, VolName: "trash", DestMount: "/jfs", SourceRoots: []string{t.TempDir()}, StateFile: strings.Join(stateFile, "")})
	t.Cleanup(mgr.StopAll)
	return &trashFixture{t: t, mux: mux, m: m, ctx: meta.Background(), mgr: mgr, url: url}
}

// deleted makes /data/film/<name> and deletes it.
func (f *trashFixture) deleted(names ...string) {
	f.t.Helper()
	data, film := meta.Ino(0), meta.Ino(0)
	f.dir(meta.RootInode, "data", &data)
	f.dir(data, "film", &film)
	for _, n := range names {
		if st := f.m.Create(f.ctx, film, n, 0o644, 0, 0, nil, nil); st != 0 {
			f.t.Fatal(st)
		}
		if st := f.m.Unlink(f.ctx, film, n); st != 0 {
			f.t.Fatal(st)
		}
	}
}

func (f *trashFixture) dir(parent meta.Ino, name string, ino *meta.Ino) {
	f.t.Helper()
	var attr meta.Attr
	if f.m.Lookup(f.ctx, parent, name, ino, &attr, false) != 0 {
		if st := f.m.Mkdir(f.ctx, parent, name, 0o755, 0, 0, ino, nil); st != 0 {
			f.t.Fatal(st)
		}
	}
}

func (f *trashFixture) do(method, path string, body any, want int, header ...string) map[string]any {
	f.t.Helper()
	b, _ := json.Marshal(body)
	r := httptest.NewRequest(method, path, bytes.NewReader(b))
	for i := 0; i+1 < len(header); i += 2 {
		r.Header.Set(header[i], header[i+1])
	}
	w := httptest.NewRecorder()
	f.mux.ServeHTTP(w, r)
	if w.Code != want {
		f.t.Fatalf("%s %s: %d, want %d: %s", method, path, w.Code, want, w.Body)
	}
	out := map[string]any{}
	if json.Unmarshal(w.Body.Bytes(), &out) != nil {
		out["text"] = strings.TrimSpace(w.Body.String())
	}
	return out
}

func (f *trashFixture) list(query string) []map[string]any {
	f.t.Helper()
	var out []map[string]any
	for _, e := range f.do("GET", "/api/trash/list"+query, nil, 200)["entries"].([]any) {
		out = append(out, e.(map[string]any))
	}
	return out
}

func TestTrashWithoutMountOverHTTP(t *testing.T) {
	f := newTrashFixture(t)
	f.deleted("a.mov", "b.mov", "c.mov")
	rows := f.list("")
	if len(rows) != 3 || rows[0]["original_path"] != "/data/film/c.mov" {
		t.Fatalf("list: %v", rows)
	}

	// Restore by id. A second press, by another person, reads where it is.
	c := map[string]any{"id": rows[0]["id"], "stamp": rows[0]["stamp"]}
	if r := f.do("POST", "/api/trash/restore", c, 200); r["restored_at"] != "/jfs/data/film/c.mov" {
		t.Errorf("restore: %v", r)
	}
	if r := f.do("POST", "/api/trash/restore", c, 409); !strings.Contains(r["text"].(string), "already back in the volume, at /data/film/c.mov") {
		t.Errorf("the other person reads: %v", r)
	}
	// Restore by path, as the mount mode's API takes it.
	if r := f.do("POST", "/api/trash/restore", map[string]any{"path": rows[1]["path"]}, 200); r["restored_at"] != "/jfs/data/film/b.mov" {
		t.Errorf("restore by path: %v", r)
	}
	for _, p := range []string{"/jfs/data/film/b.mov", "/jfs/.trash/2026-01-01-00", "/etc/passwd", "/jfs/.trash/2026-01-01-00/../x"} {
		f.do("POST", "/api/trash/restore", map[string]any{"path": p}, 400)
		f.do("POST", "/api/trash/delete", map[string]any{"path": p}, 400)
	}

	// Emptying removes what was counted, not what was deleted since.
	yes := []string{"X-Confirm-Empty", "yes"}
	f.do("POST", "/api/trash/empty", map[string]any{}, 428)
	f.do("POST", "/api/trash/empty", map[string]any{}, 428, yes...)
	p := f.do("POST", "/api/trash/prepare", map[string]any{"all": true}, 200)
	if p["count"] != 1.0 {
		t.Fatalf("prepare: %v", p)
	}
	f.deleted("later.mov")
	if r := f.do("POST", "/api/trash/empty", map[string]any{"token": p["token"]}, 200, yes...); r["count"] != 1.0 {
		t.Errorf("empty: %v", r)
	}
	f.do("POST", "/api/trash/empty", map[string]any{"token": p["token"]}, 409, yes...)
	rows = f.list("")
	if len(rows) != 1 || rows[0]["name"] != "later.mov" {
		t.Fatalf("left: %v", rows)
	}
	if r := f.do("POST", "/api/trash/delete", map[string]any{"id": rows[0]["id"], "stamp": rows[0]["stamp"]}, 200); r["count"] != 1.0 {
		t.Errorf("delete: %v", r)
	}
	if rows = f.list(""); len(rows) != 0 {
		t.Errorf("left: %v", rows)
	}
}

func TestTrashFolderDeleteNeedsACount(t *testing.T) {
	f := newTrashFixture(t)
	f.deleted("a.mov", "b.mov")
	var data meta.Ino
	f.dir(meta.RootInode, "data", &data)
	if st := f.m.Rmdir(f.ctx, data, "film"); st != 0 {
		t.Fatal(st)
	}
	rows := f.list("")
	if len(rows) != 1 || rows[0]["kind"] != "folder" {
		t.Fatalf("%v", rows)
	}
	item := map[string]any{"id": rows[0]["id"], "stamp": rows[0]["stamp"]}
	f.do("POST", "/api/trash/delete", item, 428)
	if p := f.do("POST", "/api/trash/prepare", map[string]any{"items": []any{item}}, 200); p["count"] != 3.0 {
		t.Errorf("prepare: %v", p)
	}
	if in := f.list("?folder=" + rows[0]["ino"].(string)); len(in) != 2 {
		t.Errorf("inside: %v", in)
	}
	if r := f.do("POST", "/api/trash/restore", item, 200); r["items"] != 3.0 {
		t.Errorf("restore: %v", r)
	}
}

// A restore of the folder was interrupted: one file is inside it and is no
// entry of the trash. The page says so, and a deletion counts it and asks.
func TestTrashDeleteCountsWhatIsInside(t *testing.T) {
	f := newTrashFixture(t)
	f.deleted("a.mov")
	var data meta.Ino
	f.dir(meta.RootInode, "data", &data)
	if st := f.m.Rmdir(f.ctx, data, "film"); st != 0 {
		t.Fatal(st)
	}
	film := f.list("")[0]
	a := f.list("?folder=" + film["ino"].(string))[0]
	p := strings.Split(a["path"].(string), "/") // /jfs/.trash/<hour>/<entry>
	var trash, hour meta.Ino
	var attr meta.Attr
	ino, _ := strconv.ParseUint(film["ino"].(string), 10, 64)
	if st := f.m.Lookup(f.ctx, meta.RootInode, ".trash", &trash, &attr, false); st != 0 {
		t.Fatal(st)
	}
	if st := f.m.Lookup(f.ctx, trash, p[3], &hour, &attr, false); st != 0 {
		t.Fatal(st)
	}
	if st := f.m.Rename(f.ctx, hour, p[4], meta.Ino(ino), "a.mov", meta.RenameNoReplace|meta.RenameRestore, nil, nil); st != 0 {
		t.Fatal(st)
	}
	rows := f.list("")
	if len(rows) != 1 || rows[0]["inside"] != 1.0 {
		t.Fatalf("%v", rows)
	}
	item := map[string]any{"id": rows[0]["id"], "stamp": rows[0]["stamp"]}
	if r := f.do("POST", "/api/trash/delete", item, 428); !strings.Contains(r["text"].(string), "stands for 2 items") {
		t.Errorf("%v", r)
	}
	c := f.do("POST", "/api/trash/prepare", map[string]any{"items": []any{item}}, 200)
	if c["count"] != 2.0 || c["inside"] != 1.0 {
		t.Errorf("prepare: %v", c)
	}
	if r := f.do("POST", "/api/trash/empty", map[string]any{"token": c["token"]}, 200, "X-Confirm-Empty", "yes"); r["count"] != 2.0 {
		t.Errorf("empty: %v", r)
	}
}

func TestTrashRefusals(t *testing.T) {
	f := newTrashFixture(t)
	f.deleted("a.mov")
	old := f.list("")[0]
	item := map[string]any{"id": old["id"], "stamp": old["stamp"]}
	f.do("POST", "/api/trash/restore", map[string]any{"id": old["id"], "target_path": "/jfs/elsewhere"}, 400)
	if rows := f.list(""); len(rows) != 1 {
		t.Fatalf("a target_path was ignored: %v", rows)
	}
	// Restored and deleted again since the list was read.
	f.do("POST", "/api/trash/restore", item, 200)
	var data, film meta.Ino
	f.dir(meta.RootInode, "data", &data)
	f.dir(data, "film", &film)
	if st := f.m.Unlink(f.ctx, film, "a.mov"); st != 0 {
		t.Fatal(st)
	}
	if r := f.do("POST", "/api/trash/prepare", map[string]any{"items": []any{item}}, 409); !strings.Contains(r["text"].(string), "deleted again") {
		t.Errorf("prepare: %v", r)
	}
}

func TestTrashConfirmationExpires(t *testing.T) {
	sel := &voltrash.Selection{Count: 1}
	tr := newVolumeTrash("", nil)
	tr.prepared = []*trashConfirm{{token: "old", at: time.Now().Add(-trashConfirmTTL - time.Second), sel: sel}, {token: "new", at: time.Now(), sel: sel}}
	if tr.take("old") != nil {
		t.Error("an old confirmation was taken")
	}
	if c := tr.take("new"); c == nil || c.sel != sel || tr.take("new") != nil {
		t.Error("a confirmation is good for one time")
	}
}

// hangingTrash starts helpers that never answer and ignore the end of their
// input; closing stop ends them.
func hangingTrash() *volumeTrash {
	tr := newVolumeTrash("redis://127.0.0.1:1/1", nil)
	tr.run.Command = func() (string, []string, error) { return "sleep", []string{"60"}, nil }
	return tr
}

func endsSoon(t *testing.T, op *trashOp) {
	t.Helper()
	select {
	case <-op.ended:
	case <-time.After(20 * time.Second):
		t.Fatal("the helper was not ended")
	}
}

func TestTrashOneAtATime(t *testing.T) {
	tr, stop, released := hangingTrash(), make(chan struct{}), 0
	req := voltrash.Request{Op: voltrash.OpRestore, Items: []voltrash.Item{{ID: "x"}}}
	first, err := tr.start("restore", 0, true, req, stop, func() {})
	if err != nil {
		t.Fatal(err)
	}
	after := func() { released++ }
	if _, err := tr.start("remove", 0, true, voltrash.Request{Op: voltrash.OpRemove}, nil, after); err == nil || !strings.Contains(err.Error(), "Another restore or removal is running") {
		t.Errorf("a second long operation: %v", err)
	}
	if _, err := tr.start("restore", 0, false, req, nil, after); err == nil || !strings.Contains(err.Error(), "Somebody else is restoring this item") {
		t.Errorf("a second restore of the same item: %v", err)
	}
	if released != 2 {
		t.Errorf("%d of 2 refused requests gave their project back", released)
	}
	close(stop) // somebody else took the project over: the restore ends
	endsSoon(t, first)
	if len(tr.busy) != 0 {
		t.Errorf("still busy: %v", tr.busy)
	}
}

type fakeTrashLeaser struct {
	asked    [][]string
	err      error
	released int
}

func (l *fakeTrashLeaser) Checkout(_ context.Context, p []string) (func(), <-chan struct{}, error) {
	l.asked = append(l.asked, p)
	if l.err != nil {
		return nil, nil, l.err
	}
	return func() { l.released++ }, nil, nil
}

// The helper's login is not lease-checked by the proxy, so the Manager must.
func TestTrashRestoreChecksTheProjectOut(t *testing.T) {
	f := newTrashFixture(t)
	f.deleted("a.mov")
	l := &fakeTrashLeaser{err: &ProjectLeasedError{Project: "path:/data/film", Holder: "mac-1@studio"}}
	f.mgr.SetProjectLeaser(l)
	row := f.list("")[0]
	item := map[string]any{"id": row["id"]}
	if r := f.do("POST", "/api/trash/restore", item, 409); !strings.Contains(r["text"].(string), "being edited by mac-1@studio") {
		t.Errorf("%v", r)
	}
	if len(f.list("")) != 1 {
		t.Fatal("a refused restore changed the trash")
	}
	l.err = nil
	f.do("POST", "/api/trash/restore", item, 200)
	if len(l.asked) != 2 || fmt.Sprint(l.asked[1]) != "[path:/data/film]" || l.released != 1 {
		t.Errorf("%+v", l)
	}
}

// The proxy asks for a login, and the Manager's own may not change the trash:
// the helper must use the bg name and password.
func TestTrashHelperLogsInAsBG(t *testing.T) {
	f := newTrashFixture(t)
	opts, _ := redisurl.Parse(f.url)
	rdb := redis.NewClient(opts)
	defer rdb.Close()
	ctx := context.Background()
	for _, u := range [][]any{{"jmt-manager", "on", ">m-secret", "~*", "&*", "+@read", "+@connection", "+info", "+config|get"}, {"jmt-bg", "on", ">b-secret", "~*", "&*", "+@all"}} {
		if err := rdb.Do(ctx, append([]any{"ACL", "SETUSER"}, u...)...).Err(); err != nil {
			t.Fatal(err)
		}
	}
	defer rdb.Do(ctx, "ACL", "DELUSER", "jmt-manager", "jmt-bg")
	t.Setenv("JM_META_PASSWORD", "m-secret")
	t.Setenv("JM_META_BG_USER", "jmt-bg")
	t.Setenv("JM_META_BG_PASSWORD", "b-secret")
	f.mux = http.NewServeMux()
	mgr := Register(f.mux, "", Config{MetaURL: strings.Replace(f.url, "redis://", "redis://jmt-manager@", 1), VolName: "trash", DestMount: "/jfs", SourceRoots: []string{t.TempDir()}})
	defer mgr.StopAll()
	f.deleted("a.mov")
	f.do("POST", "/api/trash/restore", map[string]any{"id": f.list("")[0]["id"]}, 200)
	t.Setenv("JM_META_BG_PASSWORD", "wrong")
	f.deleted("b.mov")
	if r := f.do("POST", "/api/trash/restore", map[string]any{"id": f.list("")[0]["id"]}, 502); strings.Contains(fmt.Sprint(r), "wrong") {
		t.Errorf("the answer holds the password: %v", r)
	}
}

func TestTrashHelperStops(t *testing.T) {
	r := voltrash.Runner{Stall: 300 * time.Millisecond, Command: func() (string, []string, error) { return "sleep", []string{"60"}, nil }}
	at := time.Now()
	reply := r.Run(context.Background(), voltrash.Request{}, "s3cret", nil)
	if reply.Err == nil || reply.Err.Code != voltrash.CodeInterrupt || !strings.Contains(reply.Err.Msg, "did not answer in time") || time.Since(at) > 5*time.Second {
		t.Errorf("a helper that hangs: %+v", reply.Err)
	}
	r.Command = func() (string, []string, error) {
		return "sh", []string{"-c", "echo bad login $META_PASSWORD $JM_ADMIN_KEY >&2; exit 3"}, nil
	}
	t.Setenv("JM_ADMIN_KEY", "admin-secret")
	reply = r.Run(context.Background(), voltrash.Request{}, "s3cret", nil)
	if reply.Err == nil || !strings.HasSuffix(reply.Err.Msg, "(bad login ***)") {
		t.Errorf("a helper that dies: %+v", reply.Err)
	}
}

func TestTrashServerThatDoesNotAnswer(t *testing.T) {
	mux := http.NewServeMux()
	mgr := Register(mux, "", Config{MetaURL: "redis://127.0.0.1:1/1", VolName: "x", DestMount: "/jfs", SourceRoots: []string{t.TempDir()}})
	defer mgr.StopAll()
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest("GET", "/api/trash/list", nil))
	if w.Code != http.StatusBadGateway || !strings.Contains(w.Body.String(), "did not answer") {
		t.Errorf("%d %s", w.Code, w.Body)
	}
}
