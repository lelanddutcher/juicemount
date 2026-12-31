package tier0proof

import (
	"os"
	"path/filepath"
	"strings"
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

func lineOf(t *testing.T, src, needle string) int {
	t.Helper()
	idx := strings.Index(src, needle)
	if idx < 0 {
		t.Fatalf("needle %q not found", needle)
	}
	return strings.Count(src[:idx], "\n") + 1
}

func wantLines(t *testing.T, fs []Finding, lines ...int) {
	t.Helper()
	if len(fs) != len(lines) {
		t.Fatalf("findings=%d want lines %v: %v", len(fs), lines, fs)
	}
	for i, f := range fs {
		if f.Line != lines[i] {
			t.Fatalf("finding %d at line %d want %d: %v", i, f.Line, lines[i], fs)
		}
	}
}

func wantMsg(t *testing.T, fs []Finding, rule, substr string) {
	t.Helper()
	for _, f := range fs {
		if f.Rule == rule && strings.Contains(f.Message, substr) {
			return
		}
	}
	t.Fatalf("no %s message contains %q: %v", rule, substr, fs)
}

func oneRuleBaseline(rule, snippet string, files map[string]int) *Baseline {
	b := &Baseline{Schema: 2, Files: map[string]map[string]map[string]int{}}
	for path, n := range files {
		b.Files[path] = map[string]map[string]int{rule: {snippet: n}}
	}
	return b
}

func TestErrorWrap(t *testing.T) {
	src := `package p
import "fmt"
func a(err error) error { return fmt.Errorf("a: %v", err) }
func b(saveErr error) error { return fmt.Errorf("b: %s", saveErr) }
func c(err error) error { return fmt.Errorf("%[2]v %[1]s", "x", err) }
func ok(err error) error { return fmt.Errorf("wrap: %w", err) }
func both(a, b error) error { return fmt.Errorf("both: %w / %v", a, b) }
func str(x string) error { return fmt.Errorf("x: %v", x) }
func strLast(lastError string) error { return fmt.Errorf("e: %v", lastError) }
func inferred() error { lastError := "text"; return fmt.Errorf("e: %v", lastError) }
func errText(err error) error { return fmt.Errorf("e: %s", err.Error()) }
func typed(lastError error) error { return fmt.Errorf("e: %v", lastError) }
`
	fs := scanTree(t, map[string]string{"p/a.go": src})
	got := byRule(fs, RuleErrorWrap)
	wantLines(t, got, lineOf(t, src, "func a("), lineOf(t, src, "func b("), lineOf(t, src, "func c("), lineOf(t, src, "func typed("))
	wantMsg(t, got, RuleErrorWrap, "use %w")
	alias := `package p
import f "fmt"
func alias(err error) error { return f.Errorf("alias: %v", err) }
`
	fs = scanTree(t, map[string]string{"p/b.go": alias})
	wantLines(t, byRule(fs, RuleErrorWrap), lineOf(t, alias, "func alias("))
}

func TestContextRoot(t *testing.T) {
	src := `package p
import "context"
func a(ctx context.Context) {
	_ = context.Background()
	_ = context.TODO()
}
type S struct{}
func (s *S) b(ctx context.Context) { go func() { _ = context.Background() }() }
func root() context.Context { return context.Background() }
func uses(ctx context.Context) { _ = context.WithValue(ctx, struct{}{}, 1) }
func guarded(ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}
	_ = context.WithValue(ctx, struct{}{}, 1)
}
func notAssigned(ctx context.Context) {
	if ctx == nil { _ = context.Background() }
}
func allowed(ctx context.Context) {
	_ = context.Background() //tier0:allow context-root: detached shutdown context by design
}
`
	fs := scanTree(t, map[string]string{"p/a.go": src})
	got := byRule(fs, RuleContextRoot)
	wantLines(t, got, lineOf(t, src, "_ = context.Background()"), lineOf(t, src, "_ = context.TODO()"),
		lineOf(t, src, `go func() { _ = context.Background() }`), lineOf(t, src, "_ = context.Background() }\n}"))
	wantMsg(t, got, RuleContextRoot, "context.WithoutCancel(ctx)")
}

func TestTestSleep(t *testing.T) {
	src := `package p
import "time"
func TestSlow(t *testing.T) { time.Sleep(time.Millisecond) }
func TestAllowed(t *testing.T) {
	time.Sleep(time.Millisecond) //tier0:allow test-sleep: waits for helper lock release
	//tier0:allow test-sleep: waits for helper lock release
	time.Sleep(time.Millisecond)
}
func TestDeadlineLoop(t *testing.T) {
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
}
func TestBareAfter(t *testing.T) { <-time.After(time.Millisecond) }
func TestBareTimer(t *testing.T) {
	timer := time.NewTimer(time.Millisecond)
	<-timer.C
}
func TestSelectTimeout(t *testing.T) {
	timer := time.NewTimer(time.Millisecond)
	defer timer.Stop()
	select {
	case <-time.After(time.Millisecond):
	case <-time.NewTimer(time.Millisecond).C:
	case <-timer.C:
	}
}
`
	fs := scanTree(t, map[string]string{"p/a_test.go": src, "p/prod.go": "package p\nimport \"time\"\nfunc wait() { time.Sleep(time.Millisecond) }\n"})
	got := byRule(fs, RuleTestSleep)
	wantLines(t, got, lineOf(t, src, "time.Sleep(time.Millisecond) }"), lineOf(t, src, "func TestBareAfter("), lineOf(t, src, "<-timer.C"))
	wantMsg(t, got, RuleTestSleep, "deadline-bounded loop")
	wantMsg(t, got, RuleTestSleep, "bare <-time.After")
	wantMsg(t, got, RuleTestSleep, "timer channel received directly")
}

func TestLockUnlock(t *testing.T) {
	src := `package p
import "sync"
type S struct{ mu sync.Mutex }
func (s *S) leak() { s.mu.Lock() }
func (s *S) rleak() { s.mu.RLock() }
func (s *S) cross(a, b *S) { a.mu.Lock(); b.mu.Unlock() }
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
func lockAllShards(ss []*S) { for _, s := range ss { s.mu.Lock() } }
func (s *S) documented() { s.mu.Lock() } //tier0:allow lock-unlock: ownership handed to release helper
type File struct{}
func (f *File) Lock() error { return nil }
func use(f *File) { f.Lock() }
`
	fs := scanTree(t, map[string]string{"p/a.go": src})
	got := byRule(fs, RuleLockUnlock)
	wantLines(t, got, lineOf(t, src, "func (s *S) leak()"), lineOf(t, src, "func (s *S) rleak()"), lineOf(t, src, "func (s *S) cross("))
	wantMsg(t, got, RuleLockUnlock, "has no matching Unlock")
}

func TestLockOrder(t *testing.T) {
	src := `package p
import "sync"
type A struct{ mu, other sync.Mutex }
func (a *A) one() { a.mu.Lock(); a.other.Lock(); a.other.Unlock(); a.mu.Unlock() }
func (a *A) two() { a.other.Lock(); a.mu.Lock(); a.mu.Unlock(); a.other.Unlock() }
func (a *A) twice() { a.mu.Lock(); a.mu.Lock(); a.mu.Unlock(); a.mu.Unlock() }
`
	fs := scanTree(t, map[string]string{"p/pos.go": src})
	got := byRule(fs, RuleLockOrder)
	wantLines(t, got, lineOf(t, src, "func (a *A) one()"), lineOf(t, src, "func (a *A) two()"), lineOf(t, src, "func (a *A) twice()"))
	wantMsg(t, got, RuleLockOrder, "lock order inversion")
	wantMsg(t, got, RuleLockOrder, "re-entrant Lock")
	neg := `package p
import "sync"
type A struct{ mu, other sync.Mutex }
func (a *A) one() { a.mu.Lock(); a.other.Lock(); a.other.Unlock(); a.mu.Unlock() }
func (a *A) two() { a.mu.Lock(); a.other.Lock(); a.other.Unlock(); a.mu.Unlock() }
func (a *A) exclusive(flag bool) { if flag { a.mu.Lock(); defer a.mu.Unlock(); return }; a.mu.Lock(); a.mu.Unlock() }
func (a *A) choose(flag bool) { if flag { a.mu.Lock() } else { a.mu.Lock() }; a.mu.Unlock() }
func (a *A) twoInstances(b *A) { a.mu.Lock(); b.mu.Lock(); b.mu.Unlock(); a.mu.Unlock() }
type B struct{ mu, other sync.Mutex }
func (b *B) reverse() { b.other.Lock(); b.mu.Lock(); b.mu.Unlock(); b.other.Unlock() }
func (a *A) sequential() { a.mu.Lock(); a.mu.Unlock(); a.other.Lock(); a.other.Unlock() }
`
	fs = scanTree(t, map[string]string{"p/neg.go": neg})
	wantLines(t, byRule(fs, RuleLockOrder))
}

func TestGoroutineCapture(t *testing.T) {
	src := `package p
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
`
	fs := scanTree(t, map[string]string{"p/race_test.go": src})
	got := byRule(fs, RuleGoRacePickup)
	wantLines(t, got, lineOf(t, src, "go func() {"))
	wantMsg(t, got, RuleGoRacePickup, `"peak"`)
	neg := `package p
import (
	"sync"
	"testing"
)
func TestDone(t *testing.T) {
	x, done := 0, make(chan struct{})
	go func() { defer close(done); x = 1 }()
	<-done
	if x != 1 { t.Fatal(x) }
}
func TestRange(t *testing.T) {
	results, x := make(chan int), 0
	go func() { x = 1; results <- 1 }()
	for range results {}
	if x != 1 { t.Fatal(x) }
}
func TestWG(t *testing.T) { var wg sync.WaitGroup; wg.Add(1); x := 0; go func() { defer wg.Done(); x = 1 }(); wg.Wait(); _ = x }
func TestMutex(t *testing.T) { var mu sync.Mutex; x := 0; go func() { mu.Lock(); x = 1; mu.Unlock() }(); mu.Lock(); if x != 1 { t.Fatal(x) }; mu.Unlock() }
type R struct{ err error; done chan struct{} }
func TestField(t *testing.T) { r := &R{done: make(chan struct{})}; go func() { r.err = nil; close(r.done) }(); <-r.done; _ = r }
`
	fs = scanTree(t, map[string]string{"p/sync_test.go": neg})
	wantLines(t, byRule(fs, RuleGoRacePickup))
}

func TestAllowDirectivesAndExclusions(t *testing.T) {
	src := `package p
//tier0:allow unknown-rule: long enough reason here
func a() {}
//tier0:allow test-sleep: short
func b() {}
`
	fs := scanTree(t, map[string]string{
		"p/bad.go":                     src,
		"third_party/fork/bad_test.go": "package fork\nimport \"time\"\nfunc TestSlow(t *testing.T) { time.Sleep(time.Second) }\n",
		"p/testdata/bad_test.go":       "package p\nimport \"time\"\nfunc TestSlow(t *testing.T) { time.Sleep(time.Second) }\n",
	})
	got := byRule(fs, RuleAllow)
	wantLines(t, got, lineOf(t, src, "unknown-rule"), lineOf(t, src, "test-sleep: short"))
	wantMsg(t, got, RuleAllow, `unknown rule "unknown-rule"`)
	wantMsg(t, got, RuleAllow, "at least 8 non-space")
	wantLines(t, byRule(fs, RuleTestSleep))
}

func TestBaselineRatchet(t *testing.T) {
	src := "package p\nimport \"fmt\"\nfunc a(err error) error { return fmt.Errorf(\"first: %v\", err) }\n"
	root := writeTree(t, map[string]string{"p.go": src})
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
	if res := run(map[string]bool{"p.go": true}); len(res.Findings) != 1 || res.Findings[0].Rule != RuleErrorWrap || res.Findings[0].Line != 3 {
		t.Fatalf("strict file did not block: %+v", res)
	}
	write := func(body string) {
		if err := os.WriteFile(filepath.Join(root, "p.go"), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	edited := "package p\nimport \"fmt\"\nfunc a(err error) error { return fmt.Errorf(\"second: %v\", err) }\n"
	write(edited)
	res := run(nil)
	if len(byRule(res.Findings, RuleErrorWrap)) != 1 || len(byRule(res.Findings, RuleBaseline)) != 1 {
		t.Fatalf("edited finding line was not blocked: %+v", res)
	}
	wantMsg(t, res.Findings, RuleBaseline, "--prune-baseline")
	fixed := "package p\nimport \"fmt\"\nfunc a(err error) error { return fmt.Errorf(\"first: %w\", err) }\n"
	write(fixed)
	if res := run(nil); len(res.Findings) != 1 || res.Findings[0].Rule != RuleBaseline {
		t.Fatalf("stale baseline not reported: %+v", res)
	}
	if removed, err := PruneBaseline(root, base); err != nil || removed != 1 {
		t.Fatalf("PruneBaseline = %d, %v; want 1, nil", removed, err)
	}
	if res := run(nil); len(res.Findings) != 0 || res.Exempt != 0 {
		t.Fatalf("pruned baseline not clean: %+v", res)
	}
	write(edited)
	if removed, err := PruneBaseline(root, base); err != nil || removed != 0 {
		t.Fatalf("PruneBaseline absorbed new finding: %d, %v", removed, err)
	}
	if res := run(nil); len(byRule(res.Findings, RuleErrorWrap)) != 1 {
		t.Fatalf("prune did not preserve new finding blocking: %+v", res)
	}
	baseB := oneRuleBaseline(RuleTestSleep, "time.Sleep(time.Second)", map[string]int{"old_test.go": 2})
	if g := CheckBaselineGrowth(baseB, oneRuleBaseline(RuleTestSleep, "time.Sleep(time.Second)", map[string]int{"new_test.go": 2})); len(g) != 0 {
		t.Fatalf("git mv flagged as growth: %v", g)
	}
	if g := CheckBaselineGrowth(baseB, oneRuleBaseline(RuleTestSleep, "time.Sleep(time.Second)", map[string]int{"a_test.go": 1, "b_test.go": 1})); len(g) != 0 {
		t.Fatalf("split flagged as growth: %v", g)
	}
	growth := CheckBaselineGrowth(baseB, oneRuleBaseline(RuleTestSleep, "time.Sleep(time.Second)", map[string]int{"new_test.go": 3}))
	if len(growth) != 1 {
		t.Fatalf("new sleep growth findings = %d, want 1: %v", len(growth), growth)
	}
	wantMsg(t, growth, RuleBaselineGrowth, "baseline grew test-sleep")
	movedRoot := writeTree(t, map[string]string{"new_test.go": "package p\nimport \"time\"\nfunc TestSleep(t *testing.T) {\n\ttime.Sleep(time.Second)\n\ttime.Sleep(time.Second)\n}\n"})
	movedBase := filepath.Join(movedRoot, "baseline.json")
	if err := writeBaselineFile(movedBase, baseB); err != nil {
		t.Fatal(err)
	}
	if res, err := Run(Options{Root: movedRoot, BaselinePath: "baseline.json"}); err != nil || len(res.Findings) != 0 || res.Exempt != 2 {
		t.Fatalf("moved file did not stay exempt: %+v %v", res, err)
	}
	if reason, ok := FindBaselineOverride("x\nTier0-Baseline-Override: widen tier0 sleep rule deliberately"); !ok || reason == "" {
		t.Fatalf("override not parsed: %q %v", reason, ok)
	}
	if _, ok := FindBaselineOverride("Tier0-Baseline-Override: short"); ok {
		t.Fatal("short override accepted")
	}
}
