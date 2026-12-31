package tier0proof

import (
	"os"
	"path/filepath"
	"testing"
)

func writeTree(t *testing.T, files map[string]string) string {
	t.Helper()
	root := t.TempDir()
	for name, body := range files {
		p := filepath.Join(root, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

func scanTree(t *testing.T, files map[string]string) []Finding {
	t.Helper()
	res, err := Scan(writeTree(t, files))
	if err != nil {
		t.Fatal(err)
	}
	return res.Findings
}

func byRule(fs []Finding, rule string) []Finding {
	var out []Finding
	for _, f := range fs {
		if f.Rule == rule {
			out = append(out, f)
		}
	}
	return out
}

func TestErrorWrap(t *testing.T) {
	fs := scanTree(t, map[string]string{
		"p/a.go": `package p
import "fmt"
func a(err error) error { return fmt.Errorf("a: %v", err) }
func b(saveErr error) error { return fmt.Errorf("b: %s", saveErr) }
func c(err error) error { return fmt.Errorf("%[2]v %[1]s", "x", err) }
func ok(err error) error { return fmt.Errorf("wrap: %w", err) }
func both(a, b error) error { return fmt.Errorf("both: %w / %v", a, b) }
func str(x string) error { return fmt.Errorf("x: %v", x) }
func errText(err error) error { return fmt.Errorf("e: %s", err.Error()) }
`,
		"p/alias.go": `package p
import f "fmt"
func alias(err error) error { return f.Errorf("alias: %v", err) }
`,
	})
	got := byRule(fs, RuleErrorWrap)
	if len(got) != 4 {
		t.Fatalf("error-wrap findings = %d, want 4: %v", len(got), got)
	}
}

func TestContextRoot(t *testing.T) {
	fs := scanTree(t, map[string]string{
		"p/a.go": `package p
import "context"
func a(ctx context.Context) { _ = context.Background(); _ = context.TODO() }
type S struct{}
func (s *S) b(ctx context.Context) { go func() { _ = context.Background() }() }
func root() context.Context { return context.Background() }
func uses(ctx context.Context) { _ = context.WithValue(ctx, struct{}{}, 1) }
func allowed(ctx context.Context) {
	_ = context.Background() //tier0:allow context-root: detached shutdown context by design
}
`,
	})
	got := byRule(fs, RuleContextRoot)
	if len(got) != 3 {
		t.Fatalf("context-root findings = %d, want 3: %v", len(got), got)
	}
}

func TestTestSleep(t *testing.T) {
	fs := scanTree(t, map[string]string{
		"p/a_test.go": `package p
import "time"
func TestSlow(t *testing.T) { time.Sleep(time.Millisecond) }
func TestAllowed(t *testing.T) {
	time.Sleep(time.Millisecond) //tier0:allow test-sleep: waits for helper lock release
	//tier0:allow test-sleep: waits for helper lock release
	time.Sleep(time.Millisecond)
}
`,
		"p/prod.go": `package p
import "time"
func wait() { time.Sleep(time.Millisecond) }
`,
	})
	got := byRule(fs, RuleTestSleep)
	if len(got) != 1 {
		t.Fatalf("test-sleep findings = %d, want 1: %v", len(got), got)
	}
}

func TestLockUnlock(t *testing.T) {
	fs := scanTree(t, map[string]string{
		"p/bad.go": `package p
import "sync"
type S struct{ mu sync.Mutex }
func (s *S) leak() { s.mu.Lock() }
func (s *S) rleak() { s.mu.RLock() }
`,
		"p/good.go": `package p
import "sync"
type S struct{ mu sync.Mutex }
func (s *S) ok() { s.mu.Lock(); defer s.mu.Unlock() }
func (s *S) chain() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := 0; i < 2; i++ {
		s.mu.Unlock()
		s.mu.Lock()
		if i == 1 { return }
	}
}
func (s *S) value() { s.mu.Lock(); _ = s.mu.Unlock }
type File struct{}
func (f *File) Lock() error { return nil }
func use(f *File) { f.Lock() }
`,
	})
	got := byRule(fs, RuleLockUnlock)
	if len(got) != 2 {
		t.Fatalf("lock-unlock findings = %d, want 2: %v", len(got), got)
	}
}

func TestLockOrder(t *testing.T) {
	fs := scanTree(t, map[string]string{
		"p/pos.go": `package p
import "sync"
type A struct{ mu, other sync.Mutex }
func (a *A) one() { a.mu.Lock(); a.other.Lock(); a.other.Unlock(); a.mu.Unlock() }
func (a *A) two() { a.other.Lock(); a.mu.Lock(); a.mu.Unlock(); a.other.Unlock() }
`,
	})
	if got := byRule(fs, RuleLockOrder); len(got) != 2 {
		t.Fatalf("lock-order findings = %d, want 2: %v", len(got), got)
	}
	fs = scanTree(t, map[string]string{
		"p/neg.go": `package p
import "sync"
type A struct{ mu, other sync.Mutex }
func (a *A) one() { a.mu.Lock(); a.other.Lock(); a.other.Unlock(); a.mu.Unlock() }
func (a *A) two() { a.mu.Lock(); a.other.Lock(); a.other.Unlock(); a.mu.Unlock() }
func (a *A) exclusive(flag bool) {
	if flag { a.mu.Lock(); defer a.mu.Unlock(); return }
	a.mu.Lock()
	a.mu.Unlock()
}
func (a *A) choose(flag bool) {
	if flag { a.mu.Lock() } else { a.mu.Lock() }
	a.mu.Unlock()
}
type B struct{ mu, other sync.Mutex }
func (b *B) reverse() { b.other.Lock(); b.mu.Lock(); b.mu.Unlock(); b.other.Unlock() }
func (a *A) sequential() { a.mu.Lock(); a.mu.Unlock(); a.other.Lock(); a.other.Unlock() }
`,
	})
	if got := byRule(fs, RuleLockOrder); len(got) != 0 {
		t.Fatalf("lock-order false positives: %v", got)
	}
}

func TestGoroutineCapture(t *testing.T) {
	fs := scanTree(t, map[string]string{
		"p/race_test.go": `package p
import "testing"
func TestRace(t *testing.T) {
	peak := 0
	stop := make(chan struct{})
	go func() {
		for {
			select {
			case <-stop:
				return
			default:
				if peak < 1 { peak = 1 }
			}
		}
	}()
	close(stop)
	if peak > 0 { t.Fatal("peak") }
}
`,
	})
	got := byRule(fs, RuleGoRacePickup)
	if len(got) != 1 {
		t.Fatalf("go-race-capture findings = %d, want 1: %v", len(got), got)
	}
	fs = scanTree(t, map[string]string{
		"p/sync_test.go": `package p
import (
	"sync"
	"testing"
)
func TestDone(t *testing.T) {
	x := 0
	done := make(chan struct{})
	go func() { defer close(done); x = 1 }()
	<-done
	if x != 1 { t.Fatal(x) }
}
func TestWG(t *testing.T) {
	var wg sync.WaitGroup
	wg.Add(1)
	x := 0
	go func() { defer wg.Done(); x = 1 }()
	wg.Wait()
	_ = x
}
func TestMutex(t *testing.T) {
	var mu sync.Mutex
	x := 0
	go func() { mu.Lock(); x = 1; mu.Unlock() }()
	mu.Lock()
	if x != 1 { t.Fatal(x) }
	mu.Unlock()
}
type R struct {
	err  error
	done chan struct{}
}
func TestField(t *testing.T) {
	r := &R{done: make(chan struct{})}
	go func() { r.err = nil; close(r.done) }()
	<-r.done
	_ = r
}
`,
	})
	if got := byRule(fs, RuleGoRacePickup); len(got) != 0 {
		t.Fatalf("go-race-capture false positives: %v", got)
	}
}

func TestAllowDirectivesAndExclusions(t *testing.T) {
	fs := scanTree(t, map[string]string{
		"p/bad.go": `package p
//tier0:allow unknown-rule: long enough reason here
func a() {}
//tier0:allow test-sleep: short
func b() {}
`,
		"third_party/fork/bad_test.go": `package fork
import "time"
func TestSlow(t *testing.T) { time.Sleep(time.Second) }
`,
		"p/testdata/bad_test.go": `package p
import "time"
func TestSlow(t *testing.T) { time.Sleep(time.Second) }
`,
	})
	if got := byRule(fs, RuleAllow); len(got) != 2 {
		t.Fatalf("allow-directive findings = %d, want 2: %v", len(got), got)
	}
	if got := byRule(fs, RuleTestSleep); len(got) != 0 {
		t.Fatalf("excluded paths were scanned: %v", got)
	}
}

func TestBaselineRatchet(t *testing.T) {
	root := writeTree(t, map[string]string{
		"p.go": `package p
import "fmt"
func a(err error) error { return fmt.Errorf("first: %v", err) }
`,
	})
	base := filepath.Join(root, "baseline.json")
	if n, err := WriteBaseline(root, base); err != nil || n != 1 {
		t.Fatalf("WriteBaseline = %d, %v; want 1, nil", n, err)
	}
	run := func(strict map[string]bool) RunResult {
		res, err := Run(Options{Root: root, BaselinePath: base, StrictFiles: strict})
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	if res := run(nil); len(res.Findings) != 0 || res.Exempt != 1 {
		t.Fatalf("baseline exempt failed: %+v", res)
	}
	if res := run(map[string]bool{"p.go": true}); len(res.Findings) != 1 || res.Findings[0].Rule != RuleErrorWrap {
		t.Fatalf("strict file did not block: %+v", res)
	}
	// Editing the finding's line creates a new fingerprint and is blocked.
	if err := os.WriteFile(filepath.Join(root, "p.go"), []byte(`package p
import "fmt"
func a(err error) error { return fmt.Errorf("second: %v", err) }
`), 0o644); err != nil {
		t.Fatal(err)
	}
	if res := run(nil); len(byRule(res.Findings, RuleErrorWrap)) != 1 || len(byRule(res.Findings, RuleBaseline)) != 1 {
		t.Fatalf("edited finding line was not blocked: %+v", res)
	}
	// Fixing the violation leaves a stale baseline entry until pruned.
	if err := os.WriteFile(filepath.Join(root, "p.go"), []byte(`package p
import "fmt"
func a(err error) error { return fmt.Errorf("first: %w", err) }
`), 0o644); err != nil {
		t.Fatal(err)
	}
	if res := run(nil); len(res.Findings) != 1 || res.Findings[0].Rule != RuleBaseline {
		t.Fatalf("stale baseline not reported: %+v", res)
	}
}
