package nfscustody

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lelanddutcher/juicemount/internal/mountbroker"
	"github.com/lelanddutcher/juicemount/internal/mounttable"
)

type cleanupRoot struct {
	mounted          *bool
	detaches, closes int
	forced           int
	failDetach       bool
	refuseOrdinary   bool
}

func (*cleanupRoot) FSID() [2]int32 { return [2]int32{31, 41} }
func (r *cleanupRoot) Detach() error {
	r.detaches++
	if r.failDetach || r.refuseOrdinary && r.forced == 0 {
		return errors.New("original detach uncertain")
	}
	*r.mounted = false
	return nil
}
func (r *cleanupRoot) DetachDead() error { r.forced++; return r.Detach() }
func (r *cleanupRoot) Close() error      { r.closes++; return nil }

type cleanupHeld struct{}

func cleanupFixture(t *testing.T) (mountbroker.Creator, mountbroker.Record, *cleanupRoot) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "journal")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	spec := mountbroker.Spec{MountPath: "/private/owned", Endpoint: "127.0.0.1:12049",
		ExportPath:   "/jm-abcdef0123456789abcdef0123456789",
		Source:       "127.0.0.1:/jm-abcdef0123456789abcdef0123456789",
		MetadataPath: "/private/meta.db"}
	mounted := false
	creator := mountbroker.Creator{Directory: dir, ServiceDead: func() bool { return true }}
	creator.Observe = func(context.Context) (mounttable.Snapshot, error) {
		rows := []mounttable.MountEntry{}
		if mounted {
			rows = append(rows, mounttable.MountEntry{Path: spec.MountPath, Source: spec.Source,
				Type: "nfs", FSID: [2]int32{31, 41}})
		}
		return mounttable.Snapshot{Version: 1, BootID: "boot", Entries: rows}, nil
	}
	result := creator.CreateBound(context.Background(), spec, func(mountbroker.Record) error {
		mounted = true
		return nil
	})
	if err := result.Failure(); err != nil {
		t.Fatal(err)
	}
	return creator, *result.Record, &cleanupRoot{mounted: &mounted}
}

func TestOriginalHelperArmedCleanEOFAndOutputFailure(t *testing.T) {
	for _, failAck := range []bool{false, true} {
		t.Run(map[bool]string{false: "ack", true: "failed-ack"}[failAck], func(t *testing.T) {
			creator, record, root := cleanupFixture(t)
			const session = "0123456789abcdef0123456789abcdef"
			var in, out bytes.Buffer
			if err := writeRequestFrame(&in, request{Version: protocolVersion, Session: session,
				ID: 1, Op: "arm", Record: &record}); err != nil {
				t.Fatal(err)
			}
			writer := io.Writer(&out)
			if failAck {
				writer = &failSecondWrite{dest: &out}
			}
			rc := runWithOpenAndCreator(session, record.BootID, record.OperationID,
				record.Spec.MountPath, record.Spec.Source, &in, writer,
				func(string, string) (rootCustody, error) { return root, nil },
				func() (mountbroker.Creator, error) { return creator, nil })
			if rc != 0 || root.detaches != 1 || root.forced != 1 || root.closes != 1 {
				t.Fatalf("clean original EOF did not settle: rc=%d detach=%d close=%d", rc, root.detaches, root.closes)
			}
			r := bufio.NewReader(&out)
			var admission event
			if err := readFrame(r, &admission); err != nil || admission.State != "root_admitted" {
				t.Fatal("admission missing")
			}
			if !failAck {
				var ack event
				if err := readFrame(r, &ack); err != nil || ack.State != "armed" || ack.ID != 1 {
					t.Fatal("arm ack missing")
				}
			}
		})
	}
}

func TestFailedArmAckDoesNotTreatLiveStdinAsDeath(t *testing.T) {
	creator, record, root := cleanupFixture(t)
	const session = "0123456789abcdef0123456789abcdef"
	reader, writer := io.Pipe()
	var out bytes.Buffer
	failed := make(chan struct{})
	done := make(chan int, 1)
	joined := false
	go func() {
		done <- runWithOpenAndCreator(session, record.BootID, record.OperationID,
			record.Spec.MountPath, record.Spec.Source, reader, &failSecondWrite{dest: &out, failed: failed},
			func(string, string) (rootCustody, error) { return root, nil },
			func() (mountbroker.Creator, error) { return creator, nil })
	}()
	defer func() {
		_ = writer.Close()
		if !joined {
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Error("original helper not joined during test cleanup")
			}
		}
		_ = reader.Close()
	}()
	if err := writeRequestFrame(writer, request{Version: protocolVersion, Session: session,
		ID: 1, Op: "arm", Record: &record}); err != nil {
		t.Fatal(err)
	}
	// Observe the failed acknowledgment rather than assuming scheduling time.
	select {
	case <-failed:
	case <-time.After(time.Second):
		t.Fatal("ack writer never failed")
	}
	select {
	case <-done:
		joined = true
		t.Fatal("output failure acted as controller EOF")
	default:
	}
	if root.detaches != 0 {
		t.Fatal("output failure detached while stdin remained open")
	}
	_ = writer.Close()
	select {
	case rc := <-done:
		joined = true
		if rc != 0 || root.detaches != 1 || root.closes != 1 {
			t.Fatal("clean EOF did not settle original")
		}
	case <-time.After(time.Second):
		t.Fatal("original helper did not join after clean EOF")
	}
}

// The end of the pipe is no proof that the service died: only a custodian that
// launchd has inherited, or whose service is provably ending, may force.
func TestCustodianProvesTheEndOfItsParent(t *testing.T) {
	parent, ended, grace := 4711, false, 40*time.Second
	creator, err := custodianCreator(func() (mountbroker.Creator, error) {
		return mountbroker.Creator{HelperGrace: grace}, nil
	}, func() int { return parent }, func() bool { return ended })()
	if err != nil || creator.HelperGrace != grace || creator.ServiceDead == nil || creator.ServiceDead() {
		t.Fatalf("a live parent: %+v %v", creator, err)
	}
	if ended = true; !creator.ServiceDead() {
		t.Fatal("the service hangs in its end, and still counts as alive")
	}
	if parent, ended = 1, false; !creator.ServiceDead() {
		t.Fatal("launchd is the parent now, and the service still counts as alive")
	}
}

// deadServiceRun starts an armed custodian whose pipe stays open, after the
// frames of the service. It returns the exit, or a hold.
func deadServiceRun(t *testing.T, dead func() bool, root *cleanupRoot, creator mountbroker.Creator, record mountbroker.Record, after ...string) (exit chan int, held chan struct{}, send func(op string) error) {
	t.Helper()
	old := servicePoll
	servicePoll = 5 * time.Millisecond
	reader, writer := io.Pipe()
	exit, held = make(chan int, 1), make(chan struct{})
	release := make(chan struct{})
	t.Cleanup(func() { close(release); _ = writer.Close(); _ = reader.Close(); servicePoll = old })
	creator.ServiceDead = dead
	const session = "0123456789abcdef0123456789abcdef"
	go func() {
		exit <- runWithOpenAndCreatorHold(session, record.BootID, record.OperationID,
			record.Spec.MountPath, record.Spec.Source, reader, io.Discard,
			func(string, string) (rootCustody, error) { return root, nil },
			func() (mountbroker.Creator, error) { return creator, nil },
			func() { close(held); <-release; runtime.Goexit() })
	}()
	var id uint64
	send = func(op string) error {
		id++
		req := request{Version: protocolVersion, Session: session, ID: id, Op: op}
		if op == "arm" {
			req.Record = &record
		}
		return writeRequestFrame(writer, req)
	}
	for _, op := range append([]string{"arm"}, after...) {
		if err := send(op); err != nil {
			t.Fatal(err)
		}
	}
	return exit, held, send
}

// Between its looks the custodian still obeys a living service.
func TestCustodianObeysALivingServiceAfterManyLooks(t *testing.T) {
	creator, record, root := cleanupFixture(t)
	exit, held, send := deadServiceRun(t, func() bool { return false }, root, creator, record)
	time.Sleep(20 * servicePoll)
	go func() { _, _ = send("detach"), send("release") }() // blocks when nobody listens
	select {
	case rc := <-exit:
		if rc != 0 || root.detaches != 1 || root.forced != 0 || root.closes != 1 {
			t.Fatalf("rc=%d detaches=%d forced=%d", rc, root.detaches, root.forced)
		}
	case <-held:
		t.Fatal("held for ever")
	case <-time.After(5 * time.Second):
		t.Fatal("the custodian no longer listens")
	}
}

// A service that is killed while one of its threads waits for its own mount
// stays, with its side of the pipe. No end of the pipe comes.
func TestCustodianEndsTheMountOfAServiceThatHangsInItsEnd(t *testing.T) {
	creator, record, root := cleanupFixture(t)
	var dead atomic.Bool
	exit, held, _ := deadServiceRun(t, dead.Load, root, creator, record)
	select {
	case <-exit:
		t.Fatal("the custodian acted while its service lives")
	case <-time.After(100 * time.Millisecond):
	}
	dead.Store(true)
	select {
	case rc := <-exit:
		if rc != 0 || root.forced != 1 || root.closes != 1 {
			t.Fatalf("rc=%d forced=%d closed=%d", rc, root.forced, root.closes)
		}
	case <-held:
		t.Fatal("held for ever")
	case <-time.After(5 * time.Second):
		t.Fatal("the custodian waits for the end of the pipe")
	}
}

// A Stop asked for an ordinary detach, macOS refused it, then the service died.
// The dead mount must still go, by force.
func TestCustodianForcesAfterAFailedStop(t *testing.T) {
	creator, record, root := cleanupFixture(t)
	root.refuseOrdinary = true
	exit, held, _ := deadServiceRun(t, func() bool { return true }, root, creator, record, "detach")
	select {
	case rc := <-exit:
		if rc != 0 || root.detaches != 2 || root.forced != 1 {
			t.Fatalf("rc=%d detaches=%d forced=%d", rc, root.detaches, root.forced)
		}
	case <-held:
		t.Fatal("held for ever")
	case <-time.After(5 * time.Second):
		t.Fatal("no end")
	}
}

type failSecondWrite struct {
	dest   io.Writer
	writes int
	failed chan struct{}
}

func (w *failSecondWrite) Write(b []byte) (int, error) {
	w.writes++
	if w.writes == 2 {
		if w.failed != nil {
			close(w.failed)
		}
		return 0, errors.New("controller output closed")
	}
	return w.dest.Write(b)
}

func TestOriginalHelperUnarmedOrPartialEOFNeverDetaches(t *testing.T) {
	for _, input := range []string{"", "{\"version\":1", "{\"version\":1,\"session\":\"wrong\"}\n"} {
		creator, record, root := cleanupFixture(t)
		var out bytes.Buffer
		func() {
			defer func() {
				if recover() != (cleanupHeld{}) {
					t.Fatal("lost control did not remain held")
				}
			}()
			runWithOpenAndCreatorHold("0123456789abcdef0123456789abcdef", record.BootID,
				record.OperationID, record.Spec.MountPath, record.Spec.Source,
				bytes.NewBufferString(input), &out,
				func(string, string) (rootCustody, error) { return root, nil },
				func() (mountbroker.Creator, error) { return creator, nil },
				func() { panic(cleanupHeld{}) })
		}()
		if root.detaches != 0 || root.closes != 0 {
			t.Fatal("unarmed or partial control detached")
		}
	}
}

// A broken command or a detach that succeeded: the custodian holds. A detach that
// failed is over, so after the service's death there is one forced try, and never
// a second one.
func TestArmedPartialEOFAndNormalDetachNeverCleanup(t *testing.T) {
	for _, variant := range []string{"partial", "failed-normal-detach", "successful-normal-detach"} {
		creator, record, root := cleanupFixture(t)
		const session = "0123456789abcdef0123456789abcdef"
		var in, out bytes.Buffer
		if err := writeRequestFrame(&in, request{Version: protocolVersion,
			Session: session, ID: 1, Op: "arm", Record: &record}); err != nil {
			t.Fatal(err)
		}
		if variant == "partial" {
			in.WriteString("{\"version\":1")
		} else {
			root.failDetach = variant == "failed-normal-detach"
			if err := writeFrame(&in, request{Version: protocolVersion, Session: session,
				ID: 2, Op: "detach"}); err != nil {
				t.Fatal(err)
			}
		}
		func() {
			defer func() {
				if recover() != (cleanupHeld{}) {
					t.Fatal("ambiguous original control did not HOLD")
				}
			}()
			runWithOpenAndCreatorHold(session, record.BootID, record.OperationID,
				record.Spec.MountPath, record.Spec.Source, &in, &out,
				func(string, string) (rootCustody, error) { return root, nil },
				func() (mountbroker.Creator, error) { return creator, nil },
				func() { panic(cleanupHeld{}) })
		}()
		want := map[string][2]int{"partial": {0, 0}, "failed-normal-detach": {2, 1}, "successful-normal-detach": {1, 0}}[variant]
		if root.closes != 0 || [2]int{root.detaches, root.forced} != want {
			t.Fatalf("%s: detaches=%d forced=%d closes=%d", variant, root.detaches, root.forced, root.closes)
		}
	}
}

func TestOriginalHelperRejectsMalformedArmWithoutDetach(t *testing.T) {
	const session = "0123456789abcdef0123456789abcdef"
	mutations := map[string]func(*request){
		"session":   func(q *request) { q.Session = "wrong" },
		"sequence":  func(q *request) { q.ID = 2 },
		"boot":      func(q *request) { q.Record.BootID = "foreign" },
		"operation": func(q *request) { q.Record.OperationID = "foreign" },
		"path":      func(q *request) { q.Record.Spec.MountPath = "/private/foreign" },
		"source":    func(q *request) { q.Record.Spec.Source = "127.0.0.1:/foreign" },
		"fsid":      func(q *request) { q.Record.Mount.FSID = [2]int32{99, 99} },
		"endpoint":  func(q *request) { q.Record.Spec.Endpoint = "127.0.0.1:9999" },
		"metadata":  func(q *request) { q.Record.Spec.MetadataPath = "/private/foreign.db" },
		"export":    func(q *request) { q.Record.Spec.ExportPath = "/foreign" },
	}
	for name, mutate := range mutations {
		t.Run(name, func(t *testing.T) {
			creator, record, root := cleanupFixture(t)
			copy := record
			mount := *record.Mount
			copy.Mount = &mount
			q := request{Version: protocolVersion, Session: session, ID: 1, Op: "arm", Record: &copy}
			mutate(&q)
			var input, out bytes.Buffer
			if err := writeRequestFrame(&input, q); err != nil {
				t.Fatal(err)
			}
			assertHelperHoldsWithoutDetach(t, creator, record, root, session, &input, &out)
		})
	}
	for name, frame := range map[string]func(request) []byte{
		"unknown_field": func(q request) []byte {
			b, _ := json.Marshal(q)
			return append(bytes.TrimSuffix(b, []byte("}")), []byte(",\"foreign\":1}\n")...)
		},
		"trailing_object": func(q request) []byte { b, _ := json.Marshal(q); return append(b, []byte(" {}\n")...) },
		"oversized_arm": func(q request) []byte {
			b, _ := json.Marshal(q)
			return append(append(b, bytes.Repeat([]byte(" "), maxArmFrame)...), '\n')
		},
		"oversized_nonarm": func(q request) []byte {
			q.Op = "detach"
			q.Record = nil
			b, _ := json.Marshal(q)
			return append(append(b, bytes.Repeat([]byte(" "), maxFrame)...), '\n')
		},
	} {
		t.Run(name, func(t *testing.T) {
			creator, record, root := cleanupFixture(t)
			q := request{Version: protocolVersion, Session: session, ID: 1, Op: "arm", Record: &record}
			var out bytes.Buffer
			assertHelperHoldsWithoutDetach(t, creator, record, root, session, bytes.NewReader(frame(q)), &out)
		})
	}
}

func assertHelperHoldsWithoutDetach(t *testing.T, creator mountbroker.Creator, record mountbroker.Record, root *cleanupRoot, session string, input io.Reader, out io.Writer) {
	t.Helper()
	defer func() {
		if recover() != (cleanupHeld{}) {
			t.Fatal("invalid original frame did not HOLD")
		}
		if root.detaches != 0 || root.closes != 0 {
			t.Fatal("invalid original frame detached or closed")
		}
	}()
	runWithOpenAndCreatorHold(session, record.BootID, record.OperationID, record.Spec.MountPath, record.Spec.Source,
		input, out, func(string, string) (rootCustody, error) { return root, nil },
		func() (mountbroker.Creator, error) { return creator, nil }, func() { panic(cleanupHeld{}) })
}

func TestArmPendingPayloadAndAcknowledgedIdentity(t *testing.T) {
	w := &countWriter{}
	s := &Session{stdin: w, events: make(chan received, 2), waitDone: make(chan struct{}),
		gate: make(chan struct{}, 1), session: "0123456789abcdef0123456789abcdef",
		boot: "boot", operation: "abcdef0123456789abcdef0123456789",
		path: "/private/owned", source: "127.0.0.1:/jm-abcdef0123456789abcdef0123456789",
		ready: true, fsid: [2]int32{31, 41}}
	s.gate <- struct{}{}
	r := mountbroker.Record{Version: 1, OperationID: s.operation, BootID: s.boot,
		Spec: mountbroker.Spec{MountPath: s.path, Source: s.source,
			Endpoint: "127.0.0.1:12049", ExportPath: "/jm-abcdef0123456789abcdef0123456789",
			MetadataPath: "/private/meta.db"}, State: mountbroker.Observed,
		Mount: &mounttable.MountEntry{Path: s.path, Source: s.source, Type: "nfs", FSID: s.fsid}}
	if err := s.Arm(r, 10*time.Millisecond); err == nil || !s.ArmPending() {
		t.Fatal("unanswered arm was lost")
	}
	changed := r
	changed.Spec.MetadataPath = "/private/other.db"
	if err := s.Arm(changed, time.Second); err == nil || w.writes.Load() != 1 {
		t.Fatal("changed pending payload replayed")
	}
	s.events <- received{event: event{Version: protocolVersion, Session: s.session, ID: 1,
		State: "armed", Boot: s.boot, Operation: s.operation, Path: s.path, Source: s.source, FSID: s.fsid}}
	if err := s.Arm(r, time.Second); err != nil || !s.Armed() || w.writes.Load() != 1 {
		t.Fatal("same original arm did not reconcile one ID")
	}
	if err := s.Arm(changed, time.Second); err == nil {
		t.Fatal("acknowledged authority rebound")
	}
}
