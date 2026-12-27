package nfs

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	nfsc "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"
	"github.com/willscott/go-nfs-client/nfs/xdr"

	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/internal/enginehost"
	"github.com/lelanddutcher/juicemount/metadata"
)

// Requests over the wire, sent again: after "try again later" in one run, and
// after a crash with the mount still there.

const (
	wireDone, wireNoEnt, wireExists, wireLater = 0, 2, 17, 10008
)

func wireHeader(proc uint32) rpc.Header {
	return rpc.Header{Rpcvers: 2, Prog: nfsc.Nfs3Prog, Vers: nfsc.Nfs3Vers, Proc: proc,
		Cred: rpc.NewAuthUnix("t", 0, 0).Auth(), Verf: rpc.AuthNull}
}

type WireNames struct {
	rpc.Header
	Dir  []byte
	Name string
}

func wireCall(t *testing.T, v *nfsc.Target, call any) (uint32, *bytes.Reader) {
	t.Helper()
	r, err := v.Call(call)
	if err != nil {
		t.Fatal(err)
	}
	status, err := xdr.ReadUint32(r)
	if err != nil {
		t.Fatal(err)
	}
	rest := new(bytes.Buffer)
	_, _ = rest.ReadFrom(r)
	return status, bytes.NewReader(rest.Bytes())
}

func wireRoot(t *testing.T, v *nfsc.Target) []byte {
	t.Helper()
	_, fh, err := v.Lookup("/")
	if err != nil {
		t.Fatal(err)
	}
	return fh
}

// wireCreate sends CREATE; how: 0 unchecked, 1 guarded.
func wireCreate(t *testing.T, v *nfsc.Target, name string, how uint32) (uint32, []byte) {
	t.Helper()
	status, r := wireCall(t, v, &struct {
		WireNames
		How, SetMode, Mode, UID, GID, Size, Atime, Mtime uint32
	}{WireNames: WireNames{wireHeader(8), wireRoot(t, v), name}, How: how, SetMode: 1, Mode: 0o644})
	if status != wireDone {
		return status, nil
	}
	if follows, _ := xdr.ReadUint32(r); follows != 1 {
		t.Fatal("no handle in the answer to CREATE")
	}
	fh, err := xdr.ReadOpaque(r)
	if err != nil {
		t.Fatal(err)
	}
	return status, fh
}

func wireMkdir(t *testing.T, v *nfsc.Target, name string) uint32 {
	t.Helper()
	status, _ := wireCall(t, v, &struct {
		WireNames
		Mode, UID, GID, Size, Atime, Mtime uint32
	}{WireNames: WireNames{wireHeader(9), wireRoot(t, v), name}})
	return status
}

func wireSymlink(t *testing.T, v *nfsc.Target, name, target string) uint32 {
	t.Helper()
	status, _ := wireCall(t, v, &struct {
		WireNames
		Mode, UID, GID, Size, Atime, Mtime uint32
		Target                             string
	}{WireNames: WireNames{wireHeader(10), wireRoot(t, v), name}, Target: target})
	return status
}

func wireRemove(t *testing.T, v *nfsc.Target, name string) uint32 {
	t.Helper()
	status, _ := wireCall(t, v, &WireNames{wireHeader(12), wireRoot(t, v), name})
	return status
}

func wireRmdir(t *testing.T, v *nfsc.Target, name string) uint32 {
	t.Helper()
	status, _ := wireCall(t, v, &WireNames{wireHeader(13), wireRoot(t, v), name})
	return status
}

func wireRename(t *testing.T, v *nfsc.Target, from, to string) uint32 {
	t.Helper()
	status, _ := wireCall(t, v, &struct {
		WireNames
		ToDir  []byte
		ToName string
	}{WireNames: WireNames{wireHeader(14), wireRoot(t, v), from}, ToDir: wireRoot(t, v), ToName: to})
	return status
}

// serverFile is a file that a teammate has put on the volume, and its row.
func (a *lateApp) serverFile(t *testing.T, name, body string) {
	t.Helper()
	p := filepath.Join(a.nas, name)
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(p)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.store.Insert(metadata.MakeEntry(name, false, fi.Size(), fi.ModTime(), statInode(fi))); err != nil {
		t.Fatal(err)
	}
}

// busy runs do while something else owns name: a request for it is answered "try
// again later" and does nothing.
func (a *lateApp) busy(t *testing.T, name string, do func() uint32) {
	t.Helper()
	op := a.srv.Handler().namespace.begin([]string{name})
	if op == nil {
		t.Fatalf("%s is busy already", name)
	}
	status := do()
	op.finish(nil)
	if status != wireLater {
		t.Fatalf("a request for a busy name: status %d", status)
	}
}

// die ends the app as a crash does: nothing is stopped in order.
func (a *lateApp) die(t *testing.T) {
	t.Helper()
	_ = a.srv.Stop() // only the listener
	a.srv.Handler().spoolSweeperStop()
	a.drainer.Stop(5 * time.Second)
	a.spool.ended.die()
	if err := a.store.Close(); err != nil {
		t.Fatal(err)
	}
}

// loseAnswer takes the last final answer out of the request log: the app died
// between the change and its answer.
func loseAnswer(t *testing.T, dir string) {
	t.Helper()
	p := filepath.Join(dir, resendLogName)
	raw, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	const record = 17
	if len(raw) < record || raw[len(raw)-record] != 'F' {
		t.Fatalf("the request log does not end with an answer (%d bytes)", len(raw))
	}
	if err := os.WriteFile(p, raw[:len(raw)-record], 0o600); err != nil {
		t.Fatal(err)
	}
}

func mounted(string) bool { return true }

func startKept(t *testing.T, dir string) *lateApp {
	t.Helper()
	return startLateAppWith(t, dir, Config{ExportStateDir: dir, ExportMounted: mounted})
}

// "Try again later" is no proof that anything was done. A teammate's file that
// came meanwhile must not be answered as the one that the program created: the
// program would write into it.
func TestRequestThatDidNothingIsNotDone(t *testing.T) {
	t.Setenv("JM_MUTATION_OP_TIMEOUT_MS", "300")
	for _, crash := range []bool{false, true} {
		dir := t.TempDir()
		a := startKept(t, dir)
		v := a.dial(t)
		a.serverFile(t, "doc.tmp", "the new one")
		a.serverFile(t, "doc", "the old one")
		names := map[string]uint32{"unchecked.txt": 0, "guarded.txt": 1}
		for name, how := range names {
			a.busy(t, name, func() uint32 { s, _ := wireCreate(t, v, name, how); return s })
			a.serverFile(t, name, "THEIRS")
		}
		a.busy(t, "doc", func() uint32 { return wireRename(t, v, "doc.tmp", "doc") })
		if err := os.Remove(filepath.Join(a.nas, "doc.tmp")); err != nil {
			t.Fatal(err)
		}
		if err := a.store.Delete("doc.tmp"); err != nil {
			t.Fatal(err)
		}
		if crash {
			a.die(t)
			a = startKept(t, dir)
			if !a.store.ClientsKept() {
				t.Fatal("the export is not kept")
			}
			v = a.dial(t)
		}
		for name, how := range names {
			if status, _ := wireCreate(t, v, name, how); status != wireExists {
				t.Errorf("crash=%v: CREATE %s again: status %d; it is a teammate's file", crash, name, status)
			}
		}
		if status := wireRename(t, v, "doc.tmp", "doc"); status != wireNoEnt {
			t.Errorf("crash=%v: RENAME again: status %d; it never ran", crash, status)
		}
		for name, want := range map[string]string{"unchecked.txt": "THEIRS", "guarded.txt": "THEIRS", "doc": "the old one"} {
			if got, err := os.ReadFile(filepath.Join(a.nas, name)); err != nil || string(got) != want {
				t.Errorf("crash=%v: %s holds %q, %v", crash, name, got, err)
			}
		}
		a.stop(t)
	}
}

// A request that was done, and the service died before its answer: the client
// sends it again and must hear that it worked. Each kind is a run of its own.
func TestRequestDoneBeforeTheCrashIsAnsweredDone(t *testing.T) {
	type step struct {
		prepare func(a *lateApp, v *nfsc.Target)
		call    func(v *nfsc.Target) uint32
	}
	file := func(name string) func(*lateApp, *nfsc.Target) {
		return func(a *lateApp, v *nfsc.Target) { a.serverFile(t, name, name) }
	}
	for what, s := range map[string]step{
		"CREATE guarded":   {call: func(v *nfsc.Target) uint32 { s, _ := wireCreate(t, v, "a", 1); return s }},
		"CREATE unchecked": {call: func(v *nfsc.Target) uint32 { s, _ := wireCreate(t, v, "a", 0); return s }},
		"MKDIR":            {call: func(v *nfsc.Target) uint32 { return wireMkdir(t, v, "d") }},
		"SYMLINK":          {call: func(v *nfsc.Target) uint32 { return wireSymlink(t, v, "l", "to/there") }},
		"RENAME":           {file("from"), func(v *nfsc.Target) uint32 { return wireRename(t, v, "from", "to") }},
		"RENAME of a new save": {func(a *lateApp, v *nfsc.Target) {
			if status, _ := wireCreate(t, v, "from", 0); status != wireDone {
				t.Fatal(status)
			}
		}, func(v *nfsc.Target) uint32 { return wireRename(t, v, "from", "to") }},
	} {
		t.Run(what, func(t *testing.T) {
			dir := t.TempDir()
			a := startKept(t, dir)
			v := a.dial(t)
			if s.prepare != nil {
				s.prepare(a, v)
			}
			if status := s.call(v); status != wireDone {
				t.Fatalf("the first time: status %d", status)
			}
			a.die(t)
			loseAnswer(t, dir)
			a = startKept(t, dir)
			defer a.stop(t)
			v = a.dial(t)
			if status := s.call(v); status != wireDone {
				t.Errorf("sent again after the crash: status %d", status)
			}
		})
	}
	// A name that is gone needs no memory: REMOVE of it always succeeds.
	t.Run("REMOVE and RMDIR", func(t *testing.T) {
		a := startKept(t, t.TempDir())
		defer a.stop(t)
		v := a.dial(t)
		a.serverFile(t, "r", "r")
		wireMkdir(t, v, "d")
		for n := range 2 {
			if file, dir := wireRemove(t, v, "r"), wireRmdir(t, v, "d"); file != wireDone || dir != wireDone {
				t.Errorf("%d: REMOVE status %d, RMDIR status %d", n, file, dir)
			}
		}
	})
	t.Run("another link", func(t *testing.T) {
		dir := t.TempDir()
		a := startKept(t, dir)
		v := a.dial(t)
		if status := wireSymlink(t, v, "l", "to/there"); status != wireDone {
			t.Fatal(status)
		}
		a.die(t)
		loseAnswer(t, dir)
		if err := os.Remove(filepath.Join(a.nas, "l")); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink("elsewhere", filepath.Join(a.nas, "l")); err != nil {
			t.Fatal(err)
		}
		a = startKept(t, dir)
		defer a.stop(t)
		if status := wireSymlink(t, a.dial(t), "l", "to/there"); status == wireDone {
			t.Error("another program's link is answered as the one that was asked for")
		}
	})
}

// The service died inside CREATE: the save has its row, and the local copy was
// not made yet. No byte was ever accepted, so nothing is set aside for the
// person, and the CREATE that comes again makes the file.
func TestCreateCutInTwo(t *testing.T) {
	// The copy is made next, and the line in the folder list last.
	for _, madeCopy := range []bool{false, true} {
		t.Run(fmt.Sprintf("copy made=%v", madeCopy), func(t *testing.T) { createCutInTwo(t, madeCopy) })
	}
	// With its line the file was made: only the answer is missing.
	t.Run("whole", func(t *testing.T) {
		dir := t.TempDir()
		a := startKept(t, dir)
		if status, _ := wireCreate(t, a.dial(t), "new.txt", 0); status != wireDone {
			t.Fatal(status)
		}
		a.die(t)
		loseAnswer(t, dir)
		a = startKept(t, dir)
		defer a.stop(t)
		if _, ok := a.spool.LookupActive("new.txt"); !ok {
			t.Error("the save of a file that was made is gone")
		}
	})
}

// Bytes are never deleted on the word of the request log alone.
func TestCreateCutInTwoKeepsBytes(t *testing.T) {
	dir := t.TempDir()
	a := startKept(t, dir)
	if status, _ := wireCreate(t, a.dial(t), "new.txt", 0); status != wireDone {
		t.Fatal(status)
	}
	e, _ := a.spool.LookupActive("new.txt")
	if err := a.store.Delete("new.txt"); err != nil {
		t.Fatal(err)
	}
	a.die(t)
	loseAnswer(t, dir)
	if err := os.WriteFile(e.SpoolFilePath(), []byte("bytes"), 0o600); err != nil {
		t.Fatal(err)
	}
	a = startKept(t, dir)
	defer a.stop(t)
	if got, err := os.ReadFile(e.SpoolFilePath()); err != nil || string(got) != "bytes" {
		t.Errorf("the copy holds %q, %v", got, err)
	}
}

func createCutInTwo(t *testing.T, madeCopy bool) {
	dir := t.TempDir()
	a := startKept(t, dir)
	if status, _ := wireCreate(t, a.dial(t), "new.txt", 0); status != wireDone {
		t.Fatal(status)
	}
	e, ok := a.spool.LookupActive("new.txt")
	if !ok {
		t.Fatal("the new file is no save")
	}
	if err := a.store.Delete("new.txt"); err != nil {
		t.Fatal(err)
	}
	a.die(t)
	loseAnswer(t, dir)
	if !madeCopy {
		if err := os.Remove(e.SpoolFilePath()); err != nil {
			t.Fatal(err)
		}
	}
	a = startKept(t, dir)
	defer a.stop(t)
	if n := spoolStatus(t, a.spool).FailedFiles; n != 0 {
		t.Errorf("%d saves set aside for a file that never got a byte", n)
	}
	if status, _ := wireCreate(t, a.dial(t), "new.txt", 0); status != wireDone {
		t.Errorf("CREATE again: status %d", status)
	}
}

// The service died inside MKDIR: the note of the folder to make is on disk, and
// the folder list does not have it yet. The MKDIR that comes again goes on with
// that note. The measured fault: "permission denied".
func TestMkdirCutInTwo(t *testing.T) {
	dir := t.TempDir()
	a := startKept(t, dir)
	const number = 1 << 40
	if err := a.spool.addPendingDir("d", number); err != nil {
		t.Fatal(err)
	}
	a.die(t)
	a = startLateAppAs(t, dir, Config{ExportStateDir: dir, ExportMounted: mounted}, func(d *Drainer) {
		d.dirInodes = &dirInodePool{ctl: newJFSControl(d.fuseRoot), ranges: []inodeRange{{next: 2 * number, end: 2*number + 100}}}
	})
	defer a.stop(t)
	v := a.dial(t)
	status := wireMkdir(t, v, "d")
	// The drainer can have the name just then: the client asks again.
	for i := 0; status == wireLater && i < 100; i++ {
		time.Sleep(20 * time.Millisecond)
		status = wireMkdir(t, v, "d")
	}
	if status != wireDone {
		t.Errorf("MKDIR again: status %d", status)
	}
	if e := a.store.LookupByPath("d"); e == nil || !e.IsDir {
		t.Errorf("the folder list has %+v", e)
	}
}

// The engine is there some moments after the server. A rename of a client that kept
// its mount, or the first read of a new one, got an I/O error in that time.
func TestFirstRequestsWaitForTheEngine(t *testing.T) {
	src := newDSource(nil, enginehost.Status{})
	h := &JuiceMountHandler{engine: newDirectEngine(src)}
	yes := func() bool { return true }
	took := func(limit time.Duration, on func() bool) time.Duration {
		begun := time.Now()
		h.awaitEngine(limit, on)
		return time.Since(begun)
	}
	if d := took(100*time.Millisecond, yes); d < 100*time.Millisecond || d > 5*time.Second {
		t.Errorf("an engine that does not come: %v", d)
	}
	if d := took(time.Minute, func() bool { return false }); d > 5*time.Second {
		t.Errorf("a server that stopped: %v", d)
	}
	pin.SetOffline(true)
	if d := took(time.Minute, yes); d > 5*time.Second {
		t.Errorf("without a link: %v", d)
	}
	pin.SetOffline(false)
	time.AfterFunc(100*time.Millisecond, func() {
		src.mu.Lock()
		defer src.mu.Unlock()
		src.cl = &dClient{reads: true, control: true, meta: true, writes: true}
	})
	if d := took(time.Minute, yes); d < 100*time.Millisecond || d > 30*time.Second {
		t.Errorf("an engine that comes after 100 ms: %v", d)
	}

	// After a crash with its mount, and after any other start.
	dir := t.TempDir()
	startKept(t, dir).die(t)
	for _, cfg := range []Config{{ExportStateDir: dir, ExportMounted: mounted}, {}} {
		late := newDSource(nil, enginehost.Status{})
		a := startLateAppWith(t, dir, cfg, WithEngine(newDirectEngine(late)))
		begun := time.Now()
		time.AfterFunc(300*time.Millisecond, func() {
			late.mu.Lock()
			defer late.mu.Unlock()
			late.cl = &dClient{reads: true, control: true, meta: true, writes: true}
		})
		a.dial(t)
		if d := time.Since(begun); d < 300*time.Millisecond {
			t.Errorf("kept %v: the server answered after %v, before its engine", a.store.ClientsKept(), d)
		}
		a.stop(t)
	}
}

// The service died between the two halves of a rename: the save has its new
// name, and the folder list still shows the old one. The start ends the rename.
func TestStartEndsARenameThatWasCutInTwo(t *testing.T) {
	dir := t.TempDir()
	a := startKept(t, dir)
	v := a.dial(t)
	a.serverFile(t, "doc", "the old one")
	if status, _ := wireCreate(t, v, "doc.tmp", 0); status != wireDone {
		t.Fatal(status)
	}
	e, _ := a.spool.LookupActive("doc.tmp")
	if _, err := e.WriteAt([]byte("the new one, longer"), 0); err != nil {
		t.Fatal(err)
	}
	if err := e.Sync(); err != nil {
		t.Fatal(err)
	}
	if n, _, err := a.spool.MigrateForRename("doc.tmp", "doc"); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	a.die(t)
	a = startKept(t, dir)
	defer a.stop(t)
	for end := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		old, now := a.store.LookupByPath("doc.tmp"), a.store.LookupByPath("doc")
		if old == nil && now != nil && now.Size == 19 {
			return
		}
		if time.Now().After(end) {
			t.Fatalf("the folder list has doc.tmp %+v and doc %+v", old, now)
		}
	}
}

// A MKDIR whose work ended after the answer "try again later" is done when it
// comes again, once. The measured fault: 2 of 1,742 calls of a copy failed with
// "file exists".
func TestMkdirThatEndedLate(t *testing.T) {
	t.Setenv("JM_MUTATION_OP_TIMEOUT_MS", "300")
	a := startLateApp(t, t.TempDir())
	defer a.stop(t)
	h := a.srv.Handler()
	release := make(chan struct{})
	h.namespace.phase = func(stage, name string) {
		if stage == "publish" && name == "d" {
			<-release
		}
	}
	v := a.dial(t)
	if status := wireMkdir(t, v, "d"); status != wireLater {
		t.Fatalf("a MKDIR that takes long: status %d", status)
	}
	if status := wireMkdir(t, v, "d"); status != wireLater {
		t.Fatalf("again while the first one runs: status %d", status)
	}
	close(release)
	var status uint32 = wireLater
	for end := time.Now().Add(10 * time.Second); status == wireLater && time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		status = wireMkdir(t, v, "d")
	}
	if status != wireDone {
		t.Fatalf("again after it ended: status %d", status)
	}
	if status := wireMkdir(t, v, "d"); status != wireExists {
		t.Fatalf("another MKDIR of the same folder: status %d", status)
	}
}

// The export of the run before is used again only after a crash whose mount is
// still there. An orderly stop and a mount that is gone make a new one, and the
// start knows that no client is left. The first request of a client is noted.
func TestExportAfterEachKindOfEnd(t *testing.T) {
	dir := t.TempDir()
	a := startKept(t, dir)
	first := a.srv.ExportPath()
	if a.store.ClientsKept() || !a.store.ClientBack().IsZero() {
		t.Fatal("a first start believes in clients of a run before")
	}
	a.dial(t)
	a.die(t)

	a = startKept(t, dir)
	if a.srv.ExportPath() != first || !a.store.ClientsKept() {
		t.Fatalf("after a crash with its mount: %s, kept %v", a.srv.ExportPath(), a.store.ClientsKept())
	}
	if !a.store.ClientBack().IsZero() {
		t.Fatal("the client is back before it said a word")
	}
	wireRoot(t, a.dial(t))
	if a.store.ClientBack().IsZero() {
		wireCreate(t, a.dial(t), "x", 0)
		if a.store.ClientBack().IsZero() {
			t.Fatal("the client's request is not noted")
		}
	}
	a.stop(t)
	for _, left := range []string{exportStateName, handleLogName, resendLogName} {
		if _, err := os.Stat(filepath.Join(dir, left)); err == nil {
			t.Errorf("%s is still there after an orderly stop", left)
		}
	}

	a = startKept(t, dir)
	second := a.srv.ExportPath()
	if second == first || a.store.ClientsKept() {
		t.Fatal("an orderly stop did not end the export")
	}
	a.die(t)

	a = startLateAppWith(t, dir, Config{ExportStateDir: dir}) // as the Mac app: it takes no mount over
	if a.srv.ExportPath() == second || a.store.ClientsKept() {
		t.Fatal("the export was used again without a look at the mount table")
	}
	a.stop(t)
}
