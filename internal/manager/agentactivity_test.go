package manager

import (
	"fmt"
	"net"
	"os"
	"path"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/lelanddutcher/juicemount/internal/auditlog"
	"github.com/lelanddutcher/juicemount/internal/redisurl"
	"github.com/lelanddutcher/juicemount/internal/respproxy"
)

const undoTestAgent = "0123456789abcdef"

// asAgent runs work on the volume through a real jm-respproxy and writes what
// it logged into auditDir with the agent's ID on each record: the one thing
// today's proxy does not do (agentactivity.go, "THE SEAM").
func asAgent(t *testing.T, url, auditDir string, work func(meta.Meta)) {
	t.Helper()
	opts, err := redisurl.Parse(url)
	if err != nil {
		t.Fatal(err)
	}
	hash, err := respproxy.HashPassword("synthetic-secret", 1, 64, 1)
	if err != nil {
		t.Fatal(err)
	}
	principals, err := respproxy.ParsePrincipals([]byte(fmt.Sprintf(
		`{"principals":[{"name":"agent","kind":"admin","host":"bay","argon2id":%q}]}`, hash)))
	if err != nil {
		t.Fatal(err)
	}
	proxyLog := t.TempDir()
	log, err := auditlog.Open(proxyLog, auditlog.Options{})
	if err != nil {
		t.Fatal(err)
	}
	proxy, err := respproxy.New(respproxy.Config{Upstream: opts.Addr, Principals: principals, Mode: respproxy.ModeEnforce,
		VolumeDB: opts.DB, Logf: t.Logf, ModePoll: time.Hour, Audit: log, AuditWindow: 20 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	eng := respproxy.NewLeaseEngine(respproxy.LeaseConfig{Side: proxy.Side(), VolumeDB: opts.DB, Logf: t.Logf,
		SweepEvery: time.Hour, FlushEvery: 50 * time.Millisecond})
	if err := eng.Start(); err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	proxy.SetPolicy(eng)
	if err := proxy.Start(); err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go proxy.Serve(ln)
	conf := meta.DefaultConf()
	conf.NoBGJob, conf.MaxDeletes = true, 0
	m := meta.NewClient(fmt.Sprintf("redis://agent:synthetic-secret@%s/%d", ln.Addr(), opts.DB), conf)
	if _, err := m.Load(true); err != nil {
		t.Fatal(err)
	}
	work(m)
	m.Shutdown()
	proxy.Close() // it writes out the window of the content records
	if err := log.Sync(); err != nil {
		t.Fatal(err)
	}
	page, err := auditlog.Query(proxyLog, auditlog.Filter{}, 0, 1000)
	if err != nil || page.Next != 0 {
		t.Fatal(err, page.Next)
	}
	out, err := auditlog.Open(auditDir, auditlog.Options{})
	if err != nil {
		t.Fatal(err)
	}
	units := map[uint64]uint64{}
	for i := len(page.Records) - 1; i >= 0; i-- {
		r := page.Records[i]
		if r.Principal != "agent" {
			continue
		}
		was := r.Seq
		r.Agent, r.Unit = undoTestAgent, units[r.Unit]
		seq, err := out.Append(&r)
		if err != nil {
			t.Fatal(err)
		}
		units[was] = seq
	}
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}
}

// The agent replaces many files, deletes one, saves one the way editors that
// keep a backup do, renames one, makes one and writes into one. One undo
// brings back every version there is, as copies with the old content. The
// default is 10 replaced files (each restore starts a helper process);
// JM_TEST_AGENT_UNDO_FILES=100 is the roadmap's check.
func TestAgentUndoBringsBackEveryVersion(t *testing.T) {
	auditDir := t.TempDir()
	t.Setenv("JM_AUDIT_DIR", auditDir)
	f := newHistoryFixture(t)
	write := func(m meta.Meta, ino meta.Ino) uint64 {
		var id uint64
		if st := m.NewSlice(f.ctx, &id); st != 0 {
			t.Fatal(st)
		}
		if st := m.Write(f.ctx, ino, 0, 0, meta.Slice{Id: id, Size: 4096, Len: 4096}, time.Now()); st != 0 {
			t.Fatal(st)
		}
		return id
	}
	create := func(m meta.Meta, name string) (ino meta.Ino, content uint64) {
		if st := m.Create(f.ctx, f.film, name, 0o644, 0, 0, &ino, nil); st != 0 {
			t.Fatal(name, st)
		}
		return ino, write(m, ino)
	}
	rename := func(m meta.Meta, from, to string) {
		if st := m.Rename(f.ctx, f.film, from, f.film, to, 0, nil, nil); st != 0 {
			t.Fatal(from, to, st)
		}
	}
	unlink := func(m meta.Meta, name string) {
		if st := m.Unlink(f.ctx, f.film, name); st != 0 {
			t.Fatal(name, st)
		}
	}
	before := map[string]uint64{} // name -> the content before the agent
	files := 10
	if n, err := strconv.Atoi(os.Getenv("JM_TEST_AGENT_UNDO_FILES")); err == nil {
		files = n
	}
	for i := range files {
		before[fmt.Sprintf("Cut%03d.prproj", i)] = 0
	}
	before["gone.prproj"], before["backup.prproj"] = 0, 0
	for name := range before {
		_, before[name] = create(f.m, name)
	}
	create(f.m, "moved.prproj")
	inPlace, _ := create(f.m, "inplace.prproj")
	f.on()

	asAgent(t, f.url, auditDir, func(m meta.Meta) {
		for i := range files {
			create(m, "save.tmp")
			rename(m, "save.tmp", fmt.Sprintf("Cut%03d.prproj", i))
		}
		unlink(m, "gone.prproj")
		rename(m, "backup.prproj", "backup.prproj~")
		create(m, "backup.prproj")
		unlink(m, "backup.prproj~")
		rename(m, "moved.prproj", "moved2.prproj")
		create(m, "new.prproj")
		write(m, inPlace)
	})
	f.do("POST", "/api/history/run", nil, 200)

	url := "/api/agent-activity/" + undoTestAgent
	changes := map[string]string{} // change -> the names
	plan := f.do("GET", url, nil, 200)
	for _, x := range plan["files"].([]any) {
		c := x.(map[string]any)
		kind := c["change"].(string)
		if c["version"] != nil {
			kind += "+version"
		}
		if name := path.Base(c["path"].(string)); !strings.HasPrefix(name, "Cut") {
			name = strings.TrimPrefix(name, fmt.Sprintf("file number %d", inPlace))
			changes[kind] += name
		} else {
			changes[kind] += "C"
		}
	}
	want := map[string]string{"replaced+version": strings.Repeat("C", files) + "backup.prproj", "removed+version": "gone.prproj",
		"moved": "moved.prproj", "created": "new.prproj", "written in place": ""}
	if fmt.Sprint(changes) != fmt.Sprint(want) || int(plan["undoable"].(float64)) != files+2 || len(plan["warnings"].([]any)) != 0 {
		t.Fatalf("plan: %v undoable %v warnings %v", changes, plan["undoable"], plan["warnings"])
	}

	saved := agentUndoWait // many restores take a while
	agentUndoWait = 5 * time.Minute
	defer func() { agentUndoWait = saved }()
	run := f.do("POST", url+"/undo", nil, 200)
	if run["running"] == true || run["failed"].(float64) != 0 || int(run["done"].(float64)) != files+2 {
		t.Fatalf("%v", run)
	}
	for _, x := range run["restored"].([]any) {
		c := x.(map[string]any)
		name, at := path.Base(c["path"].(string)), path.Base(c["restored_at"].(string))
		var ino meta.Ino
		var attr meta.Attr
		var slices []meta.Slice
		if st := f.m.Lookup(f.ctx, f.film, at, &ino, &attr, false); st != 0 || at == name {
			t.Fatalf("%s restored at %q: %v", name, at, st)
		}
		if st := f.m.Read(f.ctx, ino, 0, &slices); st != 0 || len(slices) != 1 || slices[0].Id != before[name] {
			t.Fatalf("%s: the copy has %v, before it was %d", name, slices, before[name])
		}
		delete(before, name)
	}
	if len(before) != 0 {
		t.Fatalf("not brought back: %v", before)
	}
	// It is on record, and a second click does not make the copies again.
	again := f.do("GET", url, nil, 200)
	if again["undone_at"] == nil || again["catalog"].([]any)[0].(map[string]any)["action"] != agentUndoAction {
		t.Fatalf("%v %v", again["undone_at"], again["catalog"])
	}
	f.do("POST", url+"/undo", nil, 409)

	// An agent with no record; another agent's record is not this one's; a
	// log that cannot be read is an error and not an empty record.
	f.do("GET", "/api/agent-activity/ffffffffffffffff", nil, 404)
	f.do("GET", url+"/undo", nil, 405)
	f.do("GET", "/api/agent-activity/x", nil, 404)
	if err := os.WriteFile(auditDir+"/audit-09999999999999999999.jsonl", []byte("x\n"), 0); err != nil {
		t.Fatal(err)
	}
	if os.Getuid() != 0 {
		f.do("GET", url, nil, 500)
	}
}
