package respproxy

import (
	"errors"
	"go/ast"
	"go/constant"
	"go/parser"
	"go/token"
	"go/types"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type noImports struct{}

func (noImports) Import(string) (*types.Package, error) { return nil, errors.New("no imports") }

// extractFarmqueueScripts parses internal/farmqueue/*.go (excluding tests) and
// evaluates every Lua script constant passed to Eval, EvalRO, or redis.NewScript.
func extractFarmqueueScripts(t testing.TB) map[string]string {
	t.Helper()
	fset := token.NewFileSet()
	files, err := filepath.Glob("../../internal/farmqueue/*.go")
	if err != nil {
		t.Fatal(err)
	}
	var parsed []*ast.File
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		af, err := parser.ParseFile(fset, f, nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", f, err)
		}
		parsed = append(parsed, af)
	}
	if len(parsed) == 0 {
		t.Fatal("no non-test Go files found in internal/farmqueue")
	}
	info := &types.Info{
		Types: map[ast.Expr]types.TypeAndValue{},
		Defs:  map[*ast.Ident]types.Object{},
	}
	conf := types.Config{
		Importer: noImports{},
		Error:    func(error) {},
	}
	_, _ = conf.Check("farmqueue", fset, parsed, info)

	scripts := map[string]string{}
	for _, af := range parsed {
		ast.Inspect(af, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			sel, ok := call.Fun.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			idx := -1
			switch sel.Sel.Name {
			case "Eval", "EvalRO":
				idx = 1
			case "NewScript":
				idx = 0
			case "EvalSha", "EvalShaRO", "ScriptLoad":
				t.Errorf("%s: unexpected %s call in internal/farmqueue; pin constant body instead", fset.Position(call.Pos()), sel.Sel.Name)
				return true
			}
			if idx < 0 || len(call.Args) <= idx {
				return true
			}
			tv := info.Types[call.Args[idx]]
			if tv.Value == nil || tv.Value.Kind() != constant.String {
				t.Errorf("%s: non-constant Lua script passed to %s", fset.Position(call.Pos()), sel.Sel.Name)
				return true
			}
			body := constant.StringVal(tv.Value)
			scripts[ScriptSHA([]byte(body))] = body
			return true
		})
	}
	if len(scripts) < 30 {
		t.Fatalf("found only %d farmqueue Lua scripts; AST extraction is broken", len(scripts))
	}
	return scripts
}

func farmqueueScriptBySHA(t testing.TB, sha string) string {
	t.Helper()
	scripts := extractFarmqueueScripts(t)
	body, ok := scripts[sha]
	if !ok {
		t.Fatalf("farmqueue script %s not found in internal/farmqueue/*.go", sha)
	}
	return body
}

// TestFarmScriptAllowListPinned recomputes every farm-queue Lua script SHA1
// directly from internal/farmqueue/*.go and verifies:
//   - exact 1:1 parity with AllowedFarmScripts (edits fail CI until re-pinned),
//   - farm and manager principals can run/load every pinned script on farm keys,
//   - non-farm principals cannot run/load pinned farm scripts,
//   - pinned farm scripts cannot be pointed at non-farm KEYS, and
//   - arbitrary unpinned Lua is denied for farm and manager (admin only).
func TestFarmScriptAllowListPinned(t *testing.T) {
	scripts := extractFarmqueueScripts(t)

	for sha, body := range scripts {
		if AllowedFarmScripts[sha] == "" {
			t.Errorf("farmqueue script %s is not in AllowedFarmScripts (edited? re-review and re-pin):\n%.200s", sha, body)
		}
		if AllowedScripts[sha] != "" {
			t.Errorf("script %s appears in both AllowedScripts and AllowedFarmScripts", sha)
		}
	}
	for sha, label := range AllowedFarmScripts {
		if _, ok := scripts[sha]; !ok {
			t.Errorf("AllowedFarmScripts entry %s (%s) no longer exists in internal/farmqueue", sha, label)
		}
	}

	farm := Principal{Name: "farm1", Kind: KindFarm}
	mgr := Principal{Name: "mgr1", Kind: KindManager}
	mac := Principal{Name: "mac1", Kind: KindMac, Host: "mac1-host"}
	bg := Principal{Name: "bg1", Kind: KindBG}
	dav := Principal{Name: "dav1", Kind: KindWebDAV}
	admin := Principal{Name: "admin1", Kind: KindAdmin}

	g := NewGuard(NewMemSessionStore(), fakeChunks{})

	for sha, body := range scripts {
		for _, p := range []Principal{farm, mgr} {
			// EVAL with exact pinned body on farm key is admitted and NOT marked read-only.
			info := Classify(bytesArgs("EVAL", body, "1", "juicefarm:test"))
			if info.Script != "" || info.FarmScript != sha {
				t.Fatalf("Classify(EVAL %s) = Script:%q FarmScript:%q", sha, info.Script, info.FarmScript)
			}
			if d, _, _ := guardRun(g, p, UnitBare, []string{"EVAL", body, "1", "juicefarm:test"}); d != nil {
				t.Fatalf("%s EVAL pinned %s refused: %+v", p.Kind, sha, d)
			}
			// EVALSHA (lower and upper hex) is admitted.
			if d, _, _ := guardRun(g, p, UnitBare, []string{"EVALSHA", sha, "1", "juicefarm:test"}); d != nil {
				t.Fatalf("%s EVALSHA pinned %s refused: %+v", p.Kind, sha, d)
			}
			if d, _, _ := guardRun(g, p, UnitBare, []string{"EVALSHA", strings.ToUpper(sha), "1", "juicefarm:test"}); d != nil {
				t.Fatalf("%s EVALSHA uppercase pinned %s refused: %+v", p.Kind, sha, d)
			}
			// SCRIPT LOAD with pinned farm body is admitted for farm/manager.
			if d, _, _ := guardRun(g, p, UnitBare, []string{"SCRIPT", "LOAD", body}); d != nil {
				t.Fatalf("%s SCRIPT LOAD pinned %s refused: %+v", p.Kind, sha, d)
			}
			// Confused-deputy defense: pointing a pinned farm script at a non-farm key is denied.
			for _, badKey := range []string{"setting", "i1", "jmlease:v1:cfg", LastRunIDKey} {
				if d, _, _ := guardRun(g, p, UnitBare, []string{"EVALSHA", sha, "1", badKey}); d == nil || d.Reason != ReasonAdminOnly {
					t.Fatalf("%s EVALSHA pinned %s on %s: got %+v, want ADMIN_ONLY", p.Kind, sha, badKey, d)
				}
			}
		}
		// Non-farm, non-admin principals are refused pinned farm scripts.
		for _, p := range []Principal{mac, bg, dav} {
			if d, _, _ := guardRun(g, p, UnitBare, []string{"EVAL", body, "1", "juicefarm:test"}); d == nil || d.Reason != ReasonAdminOnly {
				t.Fatalf("%s EVAL pinned farm %s: got %+v, want ADMIN_ONLY", p.Kind, sha, d)
			}
			if d, _, _ := guardRun(g, p, UnitBare, []string{"EVALSHA", sha, "1", "juicefarm:test"}); d == nil || d.Reason != ReasonAdminOnly {
				t.Fatalf("%s EVALSHA pinned farm %s: got %+v, want ADMIN_ONLY", p.Kind, sha, d)
			}
			if d, _, _ := guardRun(g, p, UnitBare, []string{"SCRIPT", "LOAD", body}); d == nil || d.Reason != ReasonAdminOnly {
				t.Fatalf("%s SCRIPT LOAD pinned farm %s: got %+v, want ADMIN_ONLY", p.Kind, sha, d)
			}
		}
	}

	// Arbitrary unpinned Lua is DENIED for farm and manager, and ALLOWED only for admin.
	unpinned := [][]string{
		{"EVAL", "return redis.call('FLUSHALL')", "0"},
		{"EVAL", "return redis.call('SET', 'foo', 'bar')", "0"},
		{"EVAL", "return redis.call('SET', KEYS[1], 'v')", "1", "juicefarm:test"},
		{"EVALSHA", "0123456789abcdef0123456789abcdef01234567", "1", "juicefarm:test"},
		{"SCRIPT", "LOAD", "return redis.call('FLUSHALL')"},
	}
	for _, cmd := range unpinned {
		for _, p := range []Principal{farm, mgr} {
			if d, _, _ := guardRun(g, p, UnitBare, cmd); d == nil || d.Reason != ReasonAdminOnly {
				t.Fatalf("%s %v: got %+v, want ADMIN_ONLY", p.Kind, cmd, d)
			}
		}
		if d, _, _ := guardRun(g, admin, UnitBare, cmd); d != nil {
			t.Fatalf("admin %v refused: %+v", cmd, d)
		}
	}
}

// Regression test for F1: numkeys near MaxInt64 must not overflow 3+nk and
// panic Classify on either read-only AllowedScripts or AllowedFarmScripts.
func TestClassifyNumkeysOverflowNoPanic(t *testing.T) {
	roSHA := "8526c64984678fc27f67f44755c8ba7dcdf7ea60"
	farmSHA := "eb04987b903d9f859056a023f7483888244dc788"
	farmBody := farmqueueScriptBySHA(t, farmSHA)
	badCounts := []string{
		"9223372036854775807", // math.MaxInt64: 3+nk overflows negative
		"9223372036854775806",
		"9223372036854775805",
		"-1",
		"99999999999999999999999999999",
	}
	for _, nk := range badCounts {
		for _, argv := range [][]string{
			{"EVALSHA", roSHA, nk},
			{"EVALSHA_RO", roSHA, nk},
			{"EVALSHA", farmSHA, nk},
			{"EVAL", farmBody, nk},
		} {
			got := Classify(bytesArgs(argv...))
			if got.Class != ClassScript || got.Script != "" || got.FarmScript != "" {
				t.Fatalf("Classify(%v) = %+v, want unpinned ClassScript", argv, got)
			}
		}
	}
}

// Live wire regression test for F1: a pre-auth or post-auth client sending
// EVALSHA <pinned> 9223372036854775807 must receive a clean error reply
// without crashing the proxy process.
func TestLiveNumkeysOverflowWireNoCrash(t *testing.T) {
	f := startFakeCrashFenceRedis(t, "run-f1")
	tp := startProxy(t, f.ln.Addr().String(), ModeEnforce, func(c *Config) { c.ModePoll = time.Hour })

	// Pre-auth packet (66 bytes) with MaxInt64 numkeys.
	rc := tp.raw(t)
	v := rc.do("EVALSHA", "8526c64984678fc27f67f44755c8ba7dcdf7ea60", "9223372036854775807")
	mustDeny(t, v, ReasonAuthRequired, "pre-auth EVALSHA MaxInt64 numkeys")

	// Proxy is still alive; post-auth MaxInt64 numkeys on both read-only and
	// farm pinned SHAs returns clean -JMDENY ADMIN_ONLY without panicking.
	rc2 := tp.raw(t)
	rc2.login("farm1")
	for _, sha := range []string{
		"8526c64984678fc27f67f44755c8ba7dcdf7ea60",
		"eb04987b903d9f859056a023f7483888244dc788",
	} {
		mustDeny(t, rc2.do("EVALSHA", sha, "9223372036854775807"), ReasonAdminOnly, "post-auth EVALSHA MaxInt64 "+sha)
	}
	if pong := rc2.do("PING"); string(pong.Str) != "PONG" {
		t.Fatalf("proxy unhealthy after MaxInt64 EVALSHA: %+v", pong)
	}
}

// Regression test for F2: a compromised farm principal staging custody_source
// outside juicefarm:queue:watch-v2:* (e.g. a JuiceFS chunk list c123_0 or
// proxy metadata key jmproxy:v1:last_run_id) must be rejected by
// recoverTrackedTransferScript without mutating either target key.
func TestLiveRecoverTrackedTransferKeyspaceEscapeDenied(t *testing.T) {
	addr := redisAddr(t, false)
	rdb := direct(t, addr)
	ctx := ctx5(t)

	// Seed a JuiceFS chunk key and a formatted counter so LastRunIDKey is armed.
	if err := rdb.Set(ctx, "nextchunk", 4096, 0).Err(); err != nil {
		t.Fatal(err)
	}
	if err := rdb.RPush(ctx, "c123_0", "existing-slice").Err(); err != nil {
		t.Fatal(err)
	}
	tp := startProxy(t, addr, ModeEnforce)
	origRunID := rdb.Get(ctx, LastRunIDKey).Val()
	if origRunID == "" {
		t.Fatal("expected LastRunIDKey to be initialized on formatted DB")
	}

	farm := tp.client(t, "farm1")
	script := farmqueueScriptBySHA(t, "8c47004595b3a8fa6b1216fa5783ceb1fa6f4a44")

	for i, target := range []string{"c123_0", LastRunIDKey, "juicefarm:config", "juicefarm:queue:watch-v2:"} {
		jobID := "evil-" + string(rune('a'+i))
		raw := `{"id":"` + jobID + `"}`
		procKey := "juicefarm:watch:v2:processing:worker-evil"
		if err := farm.HSet(ctx, "juicefarm:job:"+jobID,
			"claim_phase", "transfer",
			"lease_owner", "worker-evil",
			"claim_generation", "1",
			"custody_source", target,
			"custody_raw", raw,
			"custody_processing_raw", raw,
		).Err(); err != nil {
			t.Fatalf("stage job %s: %v", jobID, err)
		}
		if err := farm.LPush(ctx, procKey, raw).Err(); err != nil {
			t.Fatalf("stage processing %s: %v", jobID, err)
		}
		err := farm.Eval(ctx, script, []string{
			"juicefarm:job:" + jobID,
			"juicefarm:watch:v2:custody:jobs",
			"juicefarm:leases",
			"juicefarm:watch:v2:processing",
		}, jobID).Err()
		if err == nil || !strings.Contains(err.Error(), "invalid tracked transfer metadata") {
			t.Fatalf("custody_source=%q: got err=%v, want invalid tracked transfer metadata", target, err)
		}
	}

	// Verify neither c123_0 nor jmproxy:v1:last_run_id (nor :seq keys) were modified.
	elems, err := rdb.LRange(ctx, "c123_0", 0, -1).Result()
	if err != nil || len(elems) != 1 || elems[0] != "existing-slice" {
		t.Fatalf("c123_0 tampered: elems=%v err=%v", elems, err)
	}
	if n := rdb.Exists(ctx, "c123_0:seq", LastRunIDKey+":seq").Val(); n != 0 {
		t.Fatalf("unexpected :seq key created outside farm queue namespace: %d", n)
	}
	if got := rdb.Get(ctx, LastRunIDKey).Val(); got != origRunID {
		t.Fatalf("LastRunIDKey tampered: got %q, want %q", got, origRunID)
	}
}
