package nfs

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/willscott/go-nfs-client/nfs/xdr"

	"github.com/lelanddutcher/juicemount/internal/jmlog"
	nfslib "github.com/lelanddutcher/juicemount/internal/nfs"
	"github.com/lelanddutcher/juicemount/metadata"
)

// macRenames makes the drainer's renames behave as on macOS (xnu vn_rename) on
// a mount without native extended attributes: the "._" file of the new name is
// deleted, because the source has none, unless the source itself starts with
// "._".
func macRenames(t *testing.T) {
	t.Helper()
	noReplace, replace := drainRenameNoReplace, drainRenameReplace
	wrap := func(rename func(a, b string) error) func(a, b string) error {
		return func(a, b string) error {
			err := rename(a, b)
			if err == nil && !strings.HasPrefix(filepath.Base(a), "._") {
				_ = os.Remove(filepath.Join(filepath.Dir(b), "._"+filepath.Base(b)))
			}
			return err
		}
	}
	drainRenameNoReplace, drainRenameReplace = wrap(noReplace), wrap(replace)
	t.Cleanup(func() { drainRenameNoReplace, drainRenameReplace = noReplace, replace })
}

// untilTrue polls a condition; the bound is only for a failing run.
func untilTrue(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(15 * time.Second); !ok(); time.Sleep(2 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out: %s", what)
		}
	}
}

func heldNames(h *JuiceMountHandler) (names []string) {
	h.namespace.mu.Lock()
	defer h.namespace.mu.Unlock()
	for op, held := range h.namespace.active {
		if op.failed {
			names = append(names, held...)
		}
	}
	return names
}

func deliverAll(t *testing.T, jfs *juiceFS, spool *SpoolStore, drainer *Drainer) {
	t.Helper()
	awaitNamespaceIdle(t, &jfs.handler.namespace)
	spool.sweepOnce(0)
	untilTrue(t, "uploads", func() bool {
		drainAllForTest(t, drainer)
		n, _, err := spool.Meta().PendingStats()
		return err == nil && n == 0
	})
}

func requireVolume(t *testing.T, root, name string, want []byte) {
	t.Helper()
	if got, err := os.ReadFile(filepath.Join(root, name)); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("volume has %d bytes at %s (%v), want %d", len(got), name, err, len(want))
	}
}

// The upload of a file must not delete the "._" file beside it.
func TestUploadKeepsTheSidecarOfItsName(t *testing.T) {
	jfs, spool, drainer, root := newSpoolWiredHandlerNoDrain(t)
	macRenames(t)
	main, side := patternedPayload(20480, 1), patternedPayload(4096, 2)
	for round := 0; round < 2; round++ { // a new name, then a replacing save
		simulateNFSCreateThenWrite(t, jfs, "._clip.tmp", side, 4096)
		simulateNFSCreateThenWrite(t, jfs, "clip.tmp", main, 20480)
		for _, p := range []string{"._clip", "clip"} {
			if err := jfs.Rename(p+".tmp", p+".mov"); err != nil {
				t.Fatal(err)
			}
		}
		deliverAll(t, jfs, spool, drainer)
		requireVolume(t, root, "clip.mov", main)
		requireVolume(t, root, "._clip.mov", side)
	}
}

// The file goes from the volume while the last step of its upload runs. JuiceFS
// answers a chmod of a deleted file with EPERM.
func TestUploadIsSentAgainWhenItsFileIsGone(t *testing.T) {
	jfs, spool, drainer, root := newSpoolWiredHandlerNoDrain(t)
	if err := jfs.MkdirAll("d", 0o755); err != nil {
		t.Fatal(err)
	}
	const name = "d/._clip.mov"
	body := patternedPayload(4096, 3)
	effects, failed := drainer.onDrainEffects, false
	drainer.SetOnDrainEffects(func(i metadata.DrainCommitItem, r metadata.DrainCommitResult, f *os.File, b []byte) error {
		if !failed {
			failed = true
			if err := os.Remove(filepath.Join(root, name)); err != nil {
				t.Error(err)
			}
			return &os.PathError{Op: "chmod", Path: f.Name(), Err: syscall.EPERM}
		}
		return effects(i, r, f, b)
	})
	simulateNFSCreateThenWrite(t, jfs, name, body, 4096)
	spool.sweepOnce(0)
	drainAllForTest(t, drainer)
	if !failed {
		t.Fatal("precondition: the last step did not run")
	}
	if held := heldNames(jfs.handler); len(held) != 0 {
		t.Fatalf("names still held: %q", held)
	}
	if _, ok := jfs.StatCacheOnly(name); !ok {
		t.Fatal("LOOKUP does not find the file")
	}
	if infos, err := jfs.ReadDir("d"); err != nil || len(infos) != 1 {
		t.Fatalf("listing: %v, %v", infos, err)
	}
	deliverAll(t, jfs, spool, drainer)
	requireVolume(t, root, name, body)
	if used, _ := spool.Capacity(); used != 0 {
		t.Fatalf("%d bytes still counted", used)
	}
}

// The last step fails, but the volume has the file: the upload is complete.
func TestUploadIsCompleteWhenTheVolumeHasTheFile(t *testing.T) {
	jfs, spool, drainer, root := newSpoolWiredHandlerNoDrain(t)
	body := patternedPayload(4096, 4)
	drainer.SetOnDrainEffects(func(_ metadata.DrainCommitItem, _ metadata.DrainCommitResult, f *os.File, _ []byte) error {
		return &os.PathError{Op: "chmod", Path: f.Name(), Err: syscall.EPERM}
	})
	simulateNFSCreateThenWrite(t, jfs, "a.mov", body, 4096)
	deliverAll(t, jfs, spool, drainer)
	requireVolume(t, root, "a.mov", body)
	if used, _ := spool.Capacity(); used != 0 || len(heldNames(jfs.handler)) != 0 {
		t.Fatalf("%d bytes counted, held %q", used, heldNames(jfs.handler))
	}
}

// The row of a waiting save goes before its RENAME (a late event of the
// previous save under the same temporary name).
func TestRenameOfASaveWhoseRowIsGone(t *testing.T) {
	for _, over := range []bool{false, true} {
		t.Run(fmt.Sprintf("over=%v", over), func(t *testing.T) {
			jfs, spool, drainer, root := newSpoolWiredHandlerNoDrain(t)
			if over {
				simulateNFSCreateThenWrite(t, jfs, "clip.mov", patternedPayload(9000, 9), 9000)
				deliverAll(t, jfs, spool, drainer)
			}
			body := patternedPayload(4096, 5)
			simulateNFSCreateThenWrite(t, jfs, "clip.tmp", body, 4096)
			if err := jfs.handler.store.Delete("clip.tmp"); err != nil {
				t.Fatal(err)
			}
			if err := jfs.Rename("clip.tmp", "clip.mov"); err != nil {
				t.Fatalf("rename = %v", err)
			}
			if fi, ok := jfs.StatCacheOnly("clip.mov"); !ok || fi.Size() != 4096 {
				t.Fatalf("after the rename: found=%v %+v", ok, fi)
			}
			deliverAll(t, jfs, spool, drainer)
			requireVolume(t, root, "clip.mov", body)
		})
	}
}

// The mirror refuses the new name after the file has it.
func TestRenameWhoseRowGoesMeanwhile(t *testing.T) {
	jfs, store, root := newIntegrityHarness(t)
	body := patternedPayload(4096, 6)
	seedFile(t, jfs, store, root, "d/a.mov", body)
	mirror(t, store, root, "d", true)
	jfs.handler.namespace.phase = func(phase, name string) {
		if phase == "publish" && name == "d/a.mov" {
			if err := store.Delete(name); err != nil {
				t.Error(err)
			}
		}
	}
	if err := jfs.Rename("d/a.mov", "d/b.mov"); err != nil {
		t.Fatalf("rename = %v", err)
	}
	if _, ok := jfs.StatCacheOnly("d/a.mov"); ok {
		t.Fatal("the old name is still found")
	}
	if fi, ok := jfs.StatCacheOnly("d/b.mov"); !ok || fi.Size() != 4096 {
		t.Fatal("the new name is not found")
	}
	if infos, err := jfs.ReadDir("d"); err != nil || len(infos) != 1 {
		t.Fatalf("listing: %v, %v", infos, err)
	}
	requireVolume(t, root, "d/b.mov", body)
}

// The inode of a name turns up under another name, as it does when two events
// of a teammate arrive in the wrong order. That takes the name from memory
// but not from the database, and no save over it may fail for that.
func TestSaveOverANameThatOnlyTheDatabaseHas(t *testing.T) {
	jfs, spool, drainer, root := newSpoolWiredHandlerNoDrain(t)
	store := jfs.handler.store
	simulateNFSCreateThenWrite(t, jfs, "a.mov", []byte("old"), 3)
	deliverAll(t, jfs, spool, drainer)
	stray := metadata.MakeEntry("stray.mov", false, 3, time.Now(), store.LookupByPath("a.mov").Inode)
	if err := store.Insert(stray); err != nil {
		t.Fatal(err)
	}
	if store.LookupByPath("a.mov") != nil {
		t.Fatal("the name is still in memory; the test tests nothing")
	}
	simulateNFSCreateThenWrite(t, jfs, "a.tmp", []byte("the new save"), 12)
	if err := jfs.Rename("a.tmp", "a.mov"); err != nil {
		t.Fatalf("rename = %v", err)
	}
	deliverAll(t, jfs, spool, drainer)
	requireVolume(t, root, "a.mov", []byte("the new save"))
}

// macOS moves "._x" together with "x", so the client's own RENAME of "._x"
// finds nothing to move. The file has its new name: that is a success.
func TestRenameThatHappenedAlready(t *testing.T) {
	jfs, store, root := newIntegrityHarness(t)
	seedFile(t, jfs, store, root, "._a.mov", patternedPayload(4096, 7))
	if err := os.Rename(filepath.Join(root, "._a.mov"), filepath.Join(root, "._b.mov")); err != nil {
		t.Fatal(err)
	}
	if err := jfs.Rename("._a.mov", "._b.mov"); err != nil {
		t.Fatalf("rename = %v", err)
	}
	if _, ok := jfs.StatCacheOnly("._b.mov"); !ok || store.LookupByPath("._a.mov") != nil {
		t.Fatal("the mirror does not follow the volume")
	}
	// A source that is gone changes nothing and holds nothing.
	seedFile(t, jfs, store, root, "gone.mov", []byte("x"))
	if err := os.Remove(filepath.Join(root, "gone.mov")); err != nil {
		t.Fatal(err)
	}
	if err := jfs.Rename("gone.mov", "new.mov"); !os.IsNotExist(err) {
		t.Fatalf("rename of a missing file = %v", err)
	}
	if held := heldNames(jfs.handler); len(held) != 0 || store.LookupByPath("gone.mov") != nil {
		t.Fatalf("held %q, row %v", held, store.LookupByPath("gone.mov"))
	}
}

// wireClient sends single NFS calls and sees the status of each answer.
type wireClient struct {
	t    *testing.T
	conn net.Conn
	jfs  *juiceFS
}

func newWireClient(t *testing.T, jfs *juiceFS) *wireClient {
	t.Helper()
	server := nfslib.NewManagedServer(jfs.handler)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = server.Serve(listener) }()
	conn, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
		_ = listener.Close()
		server.Quiesce(5 * time.Second)
	})
	return &wireClient{t: t, conn: conn, jfs: jfs}
}

func (c *wireClient) call(proc nfslib.NFSProcedure, args ...any) (nfslib.NFSStatus, []byte) {
	c.t.Helper()
	var request bytes.Buffer
	for _, word := range []uint32{1, 0, 2, 100003, 3, uint32(proc), 0, 0, 0, 0} {
		_ = binary.Write(&request, binary.BigEndian, word)
	}
	for _, arg := range args {
		if err := xdr.Write(&request, arg); err != nil {
			c.t.Fatal(err)
		}
	}
	frame := binary.BigEndian.AppendUint32(nil, uint32(request.Len())|1<<31)
	if err := c.conn.SetDeadline(time.Now().Add(30 * time.Second)); err != nil {
		c.t.Fatal(err)
	}
	if _, err := c.conn.Write(append(frame, request.Bytes()...)); err != nil {
		c.t.Fatal(err)
	}
	var reply []byte
	for last := false; !last; {
		var marker uint32
		if err := binary.Read(c.conn, binary.BigEndian, &marker); err != nil {
			c.t.Fatal(err)
		}
		part := make([]byte, marker&^(1<<31))
		if _, err := io.ReadFull(c.conn, part); err != nil {
			c.t.Fatal(err)
		}
		reply, last = append(reply, part...), marker&(1<<31) != 0
	}
	return nfslib.NFSStatus(binary.BigEndian.Uint32(reply[24:])), reply[28:]
}

func (c *wireClient) root() []byte { return c.jfs.handler.ToHandle(c.jfs, nil) }

func (c *wireClient) lookup(name string) nfslib.NFSStatus {
	st, _ := c.call(nfslib.NFSProcedureLookup, c.root(), name)
	return st
}

// create sends CREATE UNCHECKED with a mode, and a size when it is given.
func (c *wireClient) create(name string, size ...uint64) nfslib.NFSStatus {
	args := []any{c.root(), name, uint32(0), uint32(1), uint32(0o644), uint32(0), uint32(0)}
	if len(size) > 0 {
		args = append(args, uint32(1), size[0])
	} else {
		args = append(args, uint32(0))
	}
	st, _ := c.call(nfslib.NFSProcedureCreate, append(args, uint32(0), uint32(0))...)
	return st
}

func (c *wireClient) list() nfslib.NFSStatus {
	st, _ := c.call(nfslib.NFSProcedureReadDir, c.root(), uint64(0), uint64(0), uint32(8192))
	return st
}

func (c *wireClient) rootTime() []byte {
	st, body := c.call(nfslib.NFSProcedureGetAttr, c.root())
	if st != nfslib.NFSStatusOk {
		c.t.Fatalf("GETATTR of the root = %v", st)
	}
	return body[68:76] // fattr3.mtime
}

// While the volume does not answer, a name in doubt is "try later", never "not
// there", and after the grace an I/O error. It is free when the volume answers.
func TestNameInDoubtIsNeverNotFound(t *testing.T) {
	jfs, store, root := newIntegrityHarness(t)
	const name = "a.mov"
	seedFile(t, jfs, store, root, name, []byte("content"))
	var mu sync.Mutex
	answers := false
	jfs.handler.namespace.settle = func(names []string) error {
		mu.Lock()
		defer mu.Unlock()
		if !answers {
			return errors.New("the volume does not answer")
		}
		return jfs.handler.settleNames(names)
	}
	c := newWireClient(t, jfs)

	var logs bytes.Buffer
	if err := jmlog.Init(jmlog.Config{Stderr: &logs}); err != nil {
		t.Fatal(err)
	}
	op := jfs.handler.namespace.begin([]string{name})
	op.what, op.mutated = "rename", true
	op.finish(errors.New("the database refused"))
	_ = jmlog.Init(jmlog.Config{Stderr: os.Stderr})
	for _, want := range []string{`"level":"WARN"`, `"operation":"rename"`, `"names":"a.mov"`, "the database refused"} {
		if !strings.Contains(logs.String(), want) {
			t.Errorf("the log lacks %s: %s", want, logs.String())
		}
	}

	calls := map[string]func() nfslib.NFSStatus{
		"LOOKUP":  func() nfslib.NFSStatus { return c.lookup(name) },
		"CREATE":  func() nfslib.NFSStatus { return c.create(name) },
		"READDIR": c.list,
	}
	for what, call := range calls {
		if st := call(); st != nfslib.NFSStatusJukebox {
			t.Errorf("%s while the name is settled = %v, want try later", what, st)
		}
	}
	jfs.handler.namespace.mu.Lock()
	op.failedAt = op.failedAt.Add(-settleGrace)
	jfs.handler.namespace.mu.Unlock()
	for what, call := range calls {
		if st := call(); st != nfslib.NFSStatusIO {
			t.Errorf("%s after the grace = %v, want an I/O error", what, st)
		}
	}
	mu.Lock()
	answers = true
	mu.Unlock()
	awaitNamespaceIdle(t, &jfs.handler.namespace)
	if st := c.lookup(name); st != nfslib.NFSStatusOk {
		t.Errorf("LOOKUP after the volume answered = %v", st)
	}
	if st := c.list(); st != nfslib.NFSStatusOk {
		t.Errorf("READDIR after the volume answered = %v", st)
	}
	requireVolume(t, root, name, []byte("content"))
}

// open(O_CREAT) of a file that macOS does not have in its cache: CREATE without
// a size, "exists", then a LOOKUP and the append or the truncate.
func TestCreateOfAnUploadedFileKeepsItsBytes(t *testing.T) {
	for _, use := range []string{"append", "rewrite", "size 0", "size 100"} {
		t.Run(use, func(t *testing.T) {
			jfs, spool, drainer, root := newSpoolWiredHandlerNoDrain(t)
			const name = "clip.mov"
			old := patternedPayload(20480, 5)
			simulateNFSCreateThenWrite(t, jfs, name, old, 20480)
			deliverAll(t, jfs, spool, drainer)
			c := newWireClient(t, jfs)
			before := c.rootTime()
			var want []byte
			switch use {
			case "size 0", "size 100":
				var size uint64
				fmt.Sscanf(use, "size %d", &size)
				if st := c.create(name, size); st != nfslib.NFSStatusOk {
					t.Fatalf("CREATE with a size = %v", st)
				}
				want = old[:size]
			default:
				if st := c.create(name); st != nfslib.NFSStatusExist {
					t.Fatalf("CREATE = %v, want exists", st)
				}
				requireVolume(t, root, name, old)
				if bytes.Equal(before, c.rootTime()) {
					t.Fatal("the folder's time did not move: macOS keeps its \"not found\"")
				}
				if st := c.lookup(name); st != nfslib.NFSStatusOk {
					t.Fatalf("LOOKUP = %v", st)
				}
				line, at, flag := []byte("one more line\n"), int64(len(old)), os.O_RDWR
				want = append(append([]byte{}, old...), line...)
				if use == "rewrite" {
					at, flag, want = 0, flag|os.O_TRUNC, line
				}
				f, err := jfs.OpenFile(name, flag, 0)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := f.(io.WriterAt).WriteAt(line, at); err != nil {
					t.Fatal(err)
				}
				if err := f.Close(); err != nil {
					t.Fatal(err)
				}
			}
			deliverAll(t, jfs, spool, drainer)
			requireVolume(t, root, name, want)
		})
	}
}

// A client that only repeats the CREATE gets an error in the end, and a name
// whose file is gone from the volume can be created.
func TestRepeatedCreateOfAnExistingFileEnds(t *testing.T) {
	jfs, spool, drainer, root := newSpoolWiredHandlerNoDrain(t)
	body := patternedPayload(4096, 8)
	simulateNFSCreateThenWrite(t, jfs, "a.mov", body, 4096)
	deliverAll(t, jfs, spool, drainer)
	c := newWireClient(t, jfs)
	n := 0
	for c.create("a.mov") == nfslib.NFSStatusExist {
		if n++; n > 1000 {
			t.Fatal("the answer never changes")
		}
	}
	if st := c.create("a.mov"); st != nfslib.NFSStatusIO {
		t.Fatalf("the repeat ends with %v", st)
	}
	requireVolume(t, root, "a.mov", body)

	if err := os.Remove(filepath.Join(root, "a.mov")); err != nil { // another client
		t.Fatal(err)
	}
	if st := c.create("a.mov"); st != nfslib.NFSStatusOk {
		t.Fatalf("CREATE of a name whose file is gone = %v", st)
	}
}

// Stages of this version and of older ones are hidden and swept alike.
func TestDrainStageNameStaysHidden(t *testing.T) {
	stage, err := drainStagePath("/v/clip.mov", "0123456789abcdef", 7)
	if err != nil {
		t.Fatal(err)
	}
	name := filepath.Base(stage)
	if !strings.HasPrefix(name, "._") {
		t.Fatalf("stage %q: macOS deletes ._clip.mov when it is renamed to clip.mov", name)
	}
	for _, n := range []string{name, strings.TrimPrefix(name, "._")} {
		if !metadata.StreamPartialName(n) {
			t.Errorf("%q would be listed", n)
		}
		if m := drainStageName.FindStringSubmatch(n); m == nil || m[2] != "7" {
			t.Errorf("%q would not be swept after a crash", n)
		}
	}
}
