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
