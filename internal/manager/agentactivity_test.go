package manager

import (
	"bytes"
	"cmp"
	"fmt"
	"net"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/lelanddutcher/juicemount/internal/auditlog"
	"github.com/lelanddutcher/juicemount/internal/redisurl"
	"github.com/lelanddutcher/juicemount/internal/respproxy"
)

const undoTestAgent = "0123456789abcdef"

// asAgent runs work through a real jm-respproxy and copies its log to auditDir
// with the agent's ID on each record, which today's proxy does not do.
func asAgent(t *testing.T, url, auditDir string, work func(meta.Meta)) {
	t.Helper()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	opts, err := redisurl.Parse(url)
	must(err)
	hash, err := respproxy.HashPassword("synthetic-secret", 1, 64, 1)
	must(err)
	principals, err := respproxy.ParsePrincipals([]byte(fmt.Sprintf(
		`{"principals":[{"name":"agent","kind":"admin","host":"bay","argon2id":%q}]}`, hash)))
	must(err)
	proxyLog := t.TempDir()
	log, err := auditlog.Open(proxyLog, auditlog.Options{})
	must(err)
	proxy, err := respproxy.New(respproxy.Config{Upstream: opts.Addr, Principals: principals, Mode: respproxy.ModeEnforce,
		VolumeDB: opts.DB, Logf: t.Logf, ModePoll: time.Hour, Audit: log, AuditWindow: 20 * time.Millisecond})
	must(err)
	eng := respproxy.NewLeaseEngine(respproxy.LeaseConfig{Side: proxy.Side(), VolumeDB: opts.DB, Logf: t.Logf,
		SweepEvery: time.Hour, FlushEvery: 50 * time.Millisecond})
	must(eng.Start())
	defer eng.Close()
	proxy.SetPolicy(eng)
	must(proxy.Start())
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	must(err)
	go proxy.Serve(ln)
	conf := meta.DefaultConf()
	conf.NoBGJob, conf.MaxDeletes = true, 0
	m := meta.NewClient(fmt.Sprintf("redis://agent:synthetic-secret@%s/%d", ln.Addr(), opts.DB), conf)
	_, err = m.Load(true)
	must(err)
	work(m)
	m.Shutdown()
	proxy.Close() // it writes out the window of the content records
	must(log.Sync())
	page, err := auditlog.Query(proxyLog, auditlog.Filter{}, 0, 1000)
	must(err)
	out, err := auditlog.Open(auditDir, auditlog.Options{})
	must(err)
	units := map[uint64]uint64{}
	for i := len(page.Records) - 1; i >= 0; i-- {
		r := page.Records[i]
		if r.Principal != "agent" {
			continue
		}
		was := r.Seq
		r.Agent, r.Unit = undoTestAgent, units[r.Unit]
		units[was], err = out.Append(&r)
		must(err)
	}
	must(out.Close())
}

// Undo brings back every version as a copy with the old content, and one that
// cannot restore a file is finished by the next. JM_TEST_AGENT_UNDO_FILES=100
// is the roadmap's check (default 10 replaced files).
func TestAgentUndoBringsBackEveryVersion(t *testing.T) {
	auditDir := t.TempDir()
	t.Setenv("JM_AUDIT_DIR", auditDir)
	f := newHistoryFixture(t)
	var other meta.Ino
	f.dir(f.data, "other", &other)
	ok := func(st syscall.Errno) {
		t.Helper()
		if st != 0 {
			t.Fatal(st)
		}
	}
	write := func(m meta.Meta, ino meta.Ino) (id uint64) {
		ok(m.NewSlice(f.ctx, &id))
		ok(m.Write(f.ctx, ino, 0, 0, meta.Slice{Id: id, Size: 4096, Len: 4096}, time.Now()))
		return id
	}
	createIn := func(m meta.Meta, dir meta.Ino, name string) (ino meta.Ino, content uint64) {
		ok(m.Create(f.ctx, dir, name, 0o644, 0, 0, &ino, nil))
		return ino, write(m, ino)
	}
	create := func(m meta.Meta, name string) (meta.Ino, uint64) { return createIn(m, f.film, name) }
	rename := func(m meta.Meta, from, to string) { ok(m.Rename(f.ctx, f.film, from, f.film, to, 0, nil, nil)) }
	before := map[string]uint64{} // name -> the content before the agent
	n, _ := strconv.Atoi(os.Getenv("JM_TEST_AGENT_UNDO_FILES"))
	files := cmp.Or(n, 10)
	for i := range files {
		before[fmt.Sprintf("Cut%03d.prproj", i)] = 0
	}
	before["gone.prproj"], before["backup.prproj"] = 0, 0
	for name := range before {
		_, before[name] = create(f.m, name)
	}
	_, before["locked.prproj"] = createIn(f.m, other, "locked.prproj")
	create(f.m, "moved.prproj")
	inPlace, _ := create(f.m, "inplace.prproj")
	f.on()

	asAgent(t, f.url, auditDir, func(m meta.Meta) {
		for i := range files {
			create(m, "save.tmp")
			rename(m, "save.tmp", fmt.Sprintf("Cut%03d.prproj", i))
		}
		createIn(m, other, "save.tmp")
		ok(m.Rename(f.ctx, other, "save.tmp", other, "locked.prproj", 0, nil, nil))
		ok(m.Unlink(f.ctx, f.film, "gone.prproj"))
		rename(m, "backup.prproj", "backup.prproj~")
		create(m, "backup.prproj")
		ok(m.Unlink(f.ctx, f.film, "backup.prproj~"))
		rename(m, "moved.prproj", "moved2.prproj")
		create(m, "new.prproj")
		ok(m.Link(f.ctx, inPlace, f.film, "link.prproj", nil))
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
		name := strings.TrimPrefix(path.Base(c["path"].(string)), fmt.Sprintf("file number %d", inPlace))
		if strings.HasPrefix(name, "Cut") {
			name = "C"
		}
		changes[kind] += name
	}
	want := map[string]string{"replaced+version": strings.Repeat("C", files) + "locked.prprojbackup.prproj", "removed+version": "gone.prproj",
		"moved": "moved.prproj", "created": "new.prprojlink.prproj", "written in place": ""}
	if fmt.Sprint(changes) != fmt.Sprint(want) || int(plan["undoable"].(float64)) != files+3 || len(plan["warnings"].([]any)) != 0 {
		t.Fatalf("plan: %v undoable %v warnings %v", changes, plan["undoable"], plan["warnings"])
	}

	// No undo with records missing: cut (as by retention), lost, or not taken.
	segments, _ := filepath.Glob(auditDir + "/audit-*.jsonl")
	full, err := os.ReadFile(segments[0])
	if err != nil || len(segments) != 1 {
		t.Fatal(err, segments)
	}
	incomplete := func(why string) {
		t.Helper()
		if got := f.do("GET", url, nil, 200); got["partial"] != true || got["undoable"].(float64) != 0 {
			t.Fatalf("%s: %v %v", why, got["partial"], got["warnings"])
		}
		f.do("POST", url+"/undo", nil, 409)
		os.WriteFile(segments[0], full, 0o600)
	}
	os.WriteFile(segments[0], full[bytes.IndexByte(full, '\n')+1:], 0o600)
	incomplete("cut")
	w, _ := auditlog.Open(auditDir, auditlog.Options{})
	w.Append(&auditlog.Record{Type: auditlog.TypeGap, Dropped: 1})
	w.Close()
	incomplete("lost")
	os.WriteFile(auditDir+".health", fmt.Appendf(nil, `{"ts_ms":%d,"active":true}`, time.Now().UnixMilli()), 0o600)
	incomplete("unhealthy")
	os.Remove(auditDir + ".health")

	defer func(d time.Duration) { agentUndoWait = d }(agentUndoWait)
	agentUndoWait = 5 * time.Minute // many restores take a while
	undo := func(done, failed int) {
		t.Helper()
		run := f.do("POST", url+"/undo", nil, 200)
		if run["running"] == true || int(run["failed"].(float64)) != failed || int(run["done"].(float64)) != done {
			t.Fatalf("%v", run)
		}
		for _, x := range run["restored"].([]any) {
			c := x.(map[string]any)
			if c["error"] != nil {
				continue
			}
			name, at := path.Base(c["path"].(string)), path.Base(c["restored_at"].(string))
			var ino meta.Ino
			var slices []meta.Slice
			dir := map[bool]meta.Ino{false: f.film, true: other}[name == "locked.prproj"]
			ok(f.m.Lookup(f.ctx, dir, at, &ino, &meta.Attr{}, false))
			ok(f.m.Read(f.ctx, ino, 0, &slices))
			if at == name || len(slices) != 1 || slices[0].Id != before[name] {
				t.Fatalf("%s restored at %q: %v, before it was %d", name, at, slices, before[name])
			}
			delete(before, name)
		}
	}
	lock := func(flags uint8) { ok(f.m.SetAttr(f.ctx, other, meta.SetAttrFlag, 0, &meta.Attr{Flags: flags})) }
	lock(meta.FlagImmutable)
	undo(files+3, 1)
	half := f.do("GET", url, nil, 200)
	last := half["catalog"].([]any)[0].(map[string]any)
	if half["undone_at"] != nil || half["undoable"].(float64) != 1 || last["outcome"] != auditlog.OutcomeRefused || !strings.Contains(last["reason"].(string), "incomplete") {
		t.Fatalf("after a failed file: %v %v %v", half["undone_at"], half["undoable"], last)
	}
	lock(0)
	undo(1, 0) // only the one that is left
	if len(before) != 0 {
		t.Fatalf("not brought back: %v", before)
	}
	if f.do("GET", url, nil, 200)["undone_at"] == nil {
		t.Fatal("not marked as undone")
	}
	f.do("POST", url+"/undo", nil, 409)
}
