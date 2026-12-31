// Package tier0proof implements fast, blocking Go static checks for the
// Blueprint Tier-0 gate. It uses only go/parser and go/ast (no type checking
// or external tools) so a full repository scan finishes in seconds.
package tier0proof

import (
	"bytes"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
)

// Rule names. They are stable identifiers used by allow comments and the
// baseline ratchet. Keep them kebab-case.
const (
	RuleAllow          = "allow-directive"
	RuleBaseline       = "baseline-stale"
	RuleBaselineGrowth = "baseline-growth"
	RuleErrorWrap      = "error-wrap"
	RuleContextRoot    = "context-root"
	RuleTestSleep      = "test-sleep"
	RuleLockUnlock     = "lock-unlock"
	RuleLockOrder      = "lock-order"
	RuleGoRacePickup   = "go-race-capture"
)

var knownRules = map[string]bool{
	RuleErrorWrap:    true,
	RuleContextRoot:  true,
	RuleTestSleep:    true,
	RuleLockUnlock:   true,
	RuleLockOrder:    true,
	RuleGoRacePickup: true,
}

// Finding is one blocking violation.
type Finding struct {
	Path    string `json:"path"`
	Line    int    `json:"line"`
	Col     int    `json:"col"`
	Rule    string `json:"rule"`
	Message string `json:"message"`
	Snippet string `json:"snippet,omitempty"`
}

func (f Finding) String() string {
	if f.Line > 0 {
		return fmt.Sprintf("%s:%d:%d: %s: %s", f.Path, f.Line, f.Col, f.Rule, f.Message)
	}
	return fmt.Sprintf("%s: %s: %s", f.Path, f.Rule, f.Message)
}

// ScanResult is the raw result of scanning the repository tree.
type ScanResult struct {
	Findings []Finding
	Files    int
}

// Baseline is the snippet-fingerprint ratchet for pre-existing debt. Each
// entry counts pre-existing findings by path, rule and normalized source line,
// so untouched debt is exempt while a new or edited finding line is blocking.
type Baseline struct {
	Schema int                                  `json:"schema"`
	Files  map[string]map[string]map[string]int `json:"files"`
}

// RunResult is the final gated result.
type RunResult struct {
	Findings []Finding
	Exempt   int
	Files    int
}

// Options control how Scan results are filtered.
type Options struct {
	Root         string
	BaselinePath string
	StrictFiles  map[string]bool
}

var allowRe = regexp.MustCompile(`^tier0:allow\s+([a-z0-9-]+)\s*:\s*(\S.*)$`)
var errLikeRe = regexp.MustCompile(`^err\d+$`)
var sentinelErrRe = regexp.MustCompile(`^Err[A-Z]`)
var baselineOverrideRe = regexp.MustCompile(`(?i)^\s*Tier0-Baseline-Override\s*:[ \t]*(.*)$`)

type allowKey struct {
	rule string
	line int
}

type allowSet map[allowKey]string

func (a allowSet) allowed(rule string, line int) bool {
	if _, ok := a[allowKey{rule, line}]; ok {
		return true
	}
	_, ok := a[allowKey{rule, line - 1}]
	return ok
}

type parsedFile struct {
	rel           string
	dir           string
	pkgName       string
	fset          *token.FileSet
	file          *ast.File
	isTest        bool
	allow         allowSet
	allowProblems []allowFindingRec
	selIds        map[*ast.Ident]bool
	lines         []string
}

type pkgInfo struct {
	structs map[string]map[string]string
	aliases map[string]string
	vars    map[string]string
}

type lockEdge struct {
	from, to string
	pos      token.Pos
	funcName string
}

type typeEnv struct {
	params map[string]string
	locals map[string]string
	pkg    *pkgInfo
	funcID string
	selIds map[*ast.Ident]bool
}

func newTypeEnv(pkg *pkgInfo, funcID string, selIds map[*ast.Ident]bool) typeEnv {
	return typeEnv{
		params: map[string]string{},
		locals: map[string]string{},
		pkg:    pkg,
		funcID: funcID,
		selIds: selIds,
	}
}

func (e typeEnv) clone() typeEnv {
	c := typeEnv{
		params: map[string]string{},
		locals: map[string]string{},
		pkg:    e.pkg,
		funcID: e.funcID,
		selIds: e.selIds,
	}
	for k, v := range e.params {
		c.params[k] = v
	}
	for k, v := range e.locals {
		c.locals[k] = v
	}
	return c
}

type analyzer struct {
	pf       *parsedFile
	pkg      *pkgInfo
	findings []Finding
	seen     map[string]bool
	edges    []lockEdge
}

func (a *analyzer) add(pos token.Pos, rule, format string, args ...any) {
	line, col := 0, 0
	if pos.IsValid() {
		p := a.pf.fset.Position(pos)
		line, col = p.Line, p.Column
	}
	if rule != RuleAllow && a.pf.allow.allowed(rule, line) {
		return
	}
	msg := fmt.Sprintf(format, args...)
	key := fmt.Sprintf("%s|%d|%d|%s", a.pf.rel, line, col, rule)
	if a.seen[key] {
		return
	}
	a.seen[key] = true
	a.findings = append(a.findings, Finding{
		Path: a.pf.rel, Line: line, Col: col, Rule: rule, Message: msg,
		Snippet: a.pf.snippet(line),
	})
}

func (a *analyzer) addEdge(e lockEdge) {
	for _, old := range a.edges {
		if old.from == e.from && old.to == e.to && old.pos == e.pos {
			return
		}
	}
	a.edges = append(a.edges, e)
}

func (a *analyzer) emitAllowFindings() {
	for _, r := range a.pf.allowProblems {
		a.addAtLine(r.line, RuleAllow, "%s", r.msg)
	}
}

func (a *analyzer) addAtLine(line int, rule, format string, args ...any) {
	if rule != RuleAllow && a.pf.allow.allowed(rule, line) {
		return
	}
	msg := fmt.Sprintf(format, args...)
	key := fmt.Sprintf("%s|%d|0|%s", a.pf.rel, line, rule)
	if a.seen[key] {
		return
	}
	a.seen[key] = true
	a.findings = append(a.findings, Finding{
		Path: a.pf.rel, Line: line, Col: 0, Rule: rule, Message: msg,
		Snippet: a.pf.snippet(line),
	})
}

// Scan walks root (excluding third_party, testdata, vendor and hidden dirs),
// parses all non-generated Go files, and runs every rule.
func Scan(root string) (ScanResult, error) {
	rootAbs, err := filepath.Abs(root)
	if err != nil {
		return ScanResult{}, err
	}
	paths, err := listGoFiles(rootAbs)
	if err != nil {
		return ScanResult{}, err
	}

	parsed := make([]*parsedFile, len(paths))
	parseErrs := make([]error, len(paths))
	parallel(len(paths), func(i int) {
		pf, err := parseFile(rootAbs, paths[i])
		if err != nil {
			parseErrs[i] = err
			return
		}
		parsed[i] = pf
	})
	for _, err := range parseErrs {
		if err != nil {
			return ScanResult{}, err
		}
	}
	files := make([]*parsedFile, 0, len(parsed))
	for _, pf := range parsed {
		if pf != nil {
			files = append(files, pf)
		}
	}

	pkgs := buildPackages(files)
	analyzers := make([]*analyzer, len(files))
	parallel(len(files), func(i int) {
		pf := files[i]
		a := &analyzer{
			pf:   pf,
			pkg:  pkgs[pkgKey(pf)],
			seen: map[string]bool{},
		}
		a.emitAllowFindings()
		a.checkErrorWrap()
		a.checkContextRoot()
		if pf.isTest {
			a.checkTestSleep()
		}
		a.analyzeFuncs()
		analyzers[i] = a
	})

	// Aggregate lock-order edges by package and emit findings for inversions.
	byPkg := map[string][]*analyzer{}
	for _, a := range analyzers {
		k := pkgKey(a.pf)
		byPkg[k] = append(byPkg[k], a)
	}
	for k, as := range byPkg {
		addLockOrderFindings(k, as)
	}

	var findings []Finding
	for _, a := range analyzers {
		findings = append(findings, a.findings...)
	}
	sortFindings(findings)
	return ScanResult{Findings: findings, Files: len(files)}, nil
}

func listGoFiles(root string) ([]string, error) {
	var paths []string
	skipDirs := map[string]bool{
		".git": true, ".claude": true, "third_party": true,
		"vendor": true, "testdata": true, "node_modules": true,
	}
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if path == root {
				return nil
			}
			name := d.Name()
			if skipDirs[name] || strings.HasPrefix(name, ".") {
				return filepath.SkipDir
			}
			return nil
		}
		if strings.HasSuffix(d.Name(), ".go") {
			paths = append(paths, path)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Strings(paths)
	return paths, nil
}

func parallel(n int, fn func(int)) {
	if n == 0 {
		return
	}
	workers := runtime.GOMAXPROCS(0)
	if workers < 1 {
		workers = 1
	}
	if workers > 8 {
		workers = 8
	}
	if workers > n {
		workers = n
	}
	jobs := make(chan int)
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer wg.Done()
			for i := range jobs {
				fn(i)
			}
		}()
	}
	for i := 0; i < n; i++ {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
}

func parseFile(root, abs string) (*parsedFile, error) {
	rel, err := filepath.Rel(root, abs)
	if err != nil {
		return nil, err
	}
	rel = filepath.ToSlash(rel)
	src, err := os.ReadFile(abs)
	if err != nil {
		return nil, err
	}
	head := src
	if len(head) > 4096 {
		head = head[:4096]
	}
	if bytes.Contains(head, []byte("Code generated")) && bytes.Contains(head, []byte("DO NOT EDIT")) {
		return nil, nil
	}
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, abs, src, parser.ParseComments|parser.SkipObjectResolution)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", rel, err)
	}
	pf := &parsedFile{
		rel:     rel,
		dir:     filepath.Dir(rel),
		pkgName: file.Name.Name,
		fset:    fset,
		file:    file,
		isTest:  strings.HasSuffix(rel, "_test.go"),
		selIds:  map[*ast.Ident]bool{},
	}
	pf.lines = strings.Split(strings.ReplaceAll(string(src), "\r\n", "\n"), "\n")
	ast.Inspect(file, func(n ast.Node) bool {
		if sel, ok := n.(*ast.SelectorExpr); ok {
			pf.selIds[sel.Sel] = true
		}
		return true
	})
	pf.allow, pf.allowProblems = parseAllowDirectives(pf)
	return pf, nil
}

func parseAllowDirectives(pf *parsedFile) (allowSet, []allowFindingRec) {
	allow := allowSet{}
	var problems []allowFindingRec
	for _, cg := range pf.file.Comments {
		for _, c := range cg.List {
			if !strings.HasPrefix(c.Text, "//") {
				continue
			}
			text := strings.TrimSpace(strings.TrimPrefix(c.Text, "//"))
			if !strings.HasPrefix(text, "tier0:allow") {
				continue
			}
			if text != "tier0:allow" && !strings.HasPrefix(text, "tier0:allow ") &&
				!strings.HasPrefix(text, "tier0:allow\t") && !strings.HasPrefix(text, "tier0:allow:") {
				continue
			}
			p := pf.fset.Position(c.Pos())
			m := allowRe.FindStringSubmatch(text)
			if m == nil {
				problems = append(problems, allowFindingRec{p.Line, p.Column, "malformed //tier0:allow (want //tier0:allow <rule>: <reason >= 8 chars>)"})
				continue
			}
			rule, reason := m[1], m[2]
			if !knownRules[rule] {
				problems = append(problems, allowFindingRec{p.Line, p.Column, fmt.Sprintf("unknown rule %q in //tier0:allow", rule)})
				continue
			}
			if len(strings.Join(strings.Fields(reason), "")) < 8 {
				problems = append(problems, allowFindingRec{p.Line, p.Column, "//tier0:allow reason must have at least 8 non-space characters"})
				continue
			}
			allow[allowKey{rule: rule, line: p.Line}] = reason
		}
	}
	return allow, problems
}

type allowFindingRec struct {
	line, col int
	msg       string
}

func (pf *parsedFile) snippet(line int) string {
	if line < 1 || line > len(pf.lines) {
		return ""
	}
	return strings.TrimSpace(pf.lines[line-1])
}

func pkgKey(pf *parsedFile) string {
	return pf.dir + "\x00" + pf.pkgName
}

func buildPackages(files []*parsedFile) map[string]*pkgInfo {
	pkgs := map[string]*pkgInfo{}
	for _, pf := range files {
		k := pkgKey(pf)
		p := pkgs[k]
		if p == nil {
			p = &pkgInfo{
				structs: map[string]map[string]string{},
				aliases: map[string]string{},
				vars:    map[string]string{},
			}
			pkgs[k] = p
		}
		for _, decl := range pf.file.Decls {
			gd, ok := decl.(*ast.GenDecl)
			if !ok {
				continue
			}
			switch gd.Tok {
			case token.TYPE:
				for _, spec := range gd.Specs {
					ts, ok := spec.(*ast.TypeSpec)
					if !ok {
						continue
					}
					if st, ok := ts.Type.(*ast.StructType); ok {
						fields := map[string]string{}
						for _, fld := range st.Fields.List {
							ft := renderType(fld.Type)
							if len(fld.Names) == 0 {
								if name := embeddedName(fld.Type); name != "" {
									fields[name] = ft
								}
								continue
							}
							for _, n := range fld.Names {
								fields[n.Name] = ft
							}
						}
						p.structs[ts.Name.Name] = fields
					} else if t := renderType(ts.Type); t != "" && t != "?" {
						p.aliases[ts.Name.Name] = t
					}
				}
			case token.VAR:
				for _, spec := range gd.Specs {
					vs, ok := spec.(*ast.ValueSpec)
					if !ok {
						continue
					}
					for i, n := range vs.Names {
						t := ""
						if vs.Type != nil {
							t = renderType(vs.Type)
						} else if i < len(vs.Values) {
							t = inferValueType(vs.Values[i])
						}
						p.vars[n.Name] = t
					}
				}
			}
		}
	}
	return pkgs
}

func embeddedName(e ast.Expr) string {
	switch t := e.(type) {
	case *ast.Ident:
		return t.Name
	case *ast.StarExpr:
		return embeddedName(t.X)
	case *ast.SelectorExpr:
		return t.Sel.Name
	}
	return ""
}

func inferValueType(e ast.Expr) string {
	switch t := e.(type) {
	case *ast.CompositeLit:
		return renderType(t.Type)
	case *ast.BasicLit:
		switch t.Kind {
		case token.STRING:
			return "string"
		case token.INT:
			return "int"
		case token.FLOAT:
			return "float64"
		case token.CHAR:
			return "rune"
		}
	case *ast.UnaryExpr:
		if t.Op == token.AND {
			return "*" + inferValueType(t.X)
		}
	case *ast.CallExpr:
		if id, ok := t.Fun.(*ast.Ident); ok {
			switch id.Name {
			case "new":
				if len(t.Args) == 1 {
					return "*" + renderType(t.Args[0])
				}
			case "make":
				if len(t.Args) >= 1 {
					return renderType(t.Args[0])
				}
			case "string":
				return "string"
			case "error":
				return "error"
			}
		}
		if sel, ok := t.Fun.(*ast.SelectorExpr); ok {
			if id, ok := sel.X.(*ast.Ident); ok {
				switch id.Name + "." + sel.Sel.Name {
				case "errors.New", "fmt.Errorf":
					return "error"
				case "fmt.Sprintf", "fmt.Sprint", "strings.Join", "strings.TrimSpace":
					return "string"
				}
			}
		}
	}
	return ""
}

func renderType(e ast.Expr) string {
	switch t := e.(type) {
	case *ast.Ident:
		return t.Name
	case *ast.StarExpr:
		return "*" + renderType(t.X)
	case *ast.SelectorExpr:
		return renderType(t.X) + "." + t.Sel.Name
	case *ast.ParenExpr:
		return renderType(t.X)
	case *ast.ArrayType:
		if t.Len == nil {
			return "[]" + renderType(t.Elt)
		}
		return "[" + renderExpr(t.Len) + "]" + renderType(t.Elt)
	case *ast.MapType:
		return "map[" + renderType(t.Key) + "]" + renderType(t.Value)
	case *ast.Ellipsis:
		return "..." + renderType(t.Elt)
	case *ast.ChanType:
		return "chan " + renderType(t.Value)
	case *ast.IndexExpr:
		return renderType(t.X) + "[" + renderType(t.Index) + "]"
	case *ast.IndexListExpr:
		return renderType(t.X) + "[]"
	case *ast.InterfaceType:
		return "interface{}"
	case *ast.FuncType:
		return "func"
	}
	return "?"
}

func renderExpr(e ast.Expr) string {
	switch t := e.(type) {
	case *ast.Ident:
		return t.Name
	case *ast.ParenExpr:
		return "(" + renderExpr(t.X) + ")"
	case *ast.SelectorExpr:
		return renderExpr(t.X) + "." + t.Sel.Name
	case *ast.StarExpr:
		return "*" + renderExpr(t.X)
	case *ast.UnaryExpr:
		return t.Op.String() + renderExpr(t.X)
	case *ast.IndexExpr:
		return renderExpr(t.X) + "[" + renderExpr(t.Index) + "]"
	case *ast.CallExpr:
		return renderExpr(t.Fun) + "()"
	case *ast.BasicLit:
		return t.Value
	}
	return "?"
}

func (p *pkgInfo) resolveAlias(t string) string {
	seen := map[string]bool{}
	for {
		t = strings.TrimPrefix(strings.TrimSpace(t), "*")
		t = strings.TrimPrefix(t, "(")
		t = strings.TrimSuffix(t, ")")
		next, ok := p.aliases[t]
		if !ok || seen[t] || next == "" || next == "?" {
			return t
		}
		seen[t] = true
		t = next
	}
}

func (p *pkgInfo) isMutexType(t string) bool {
	t = p.resolveAlias(t)
	return t == "sync.Mutex" || t == "sync.RWMutex"
}

func (e typeEnv) lookup(name string) (string, bool) {
	if v, ok := e.locals[name]; ok {
		return v, true
	}
	if v, ok := e.params[name]; ok {
		return v, true
	}
	if e.pkg != nil {
		if v, ok := e.pkg.vars[name]; ok {
			return v, true
		}
	}
	return "", false
}

func resolveType(e ast.Expr, env typeEnv) string {
	switch t := e.(type) {
	case *ast.ParenExpr:
		return resolveType(t.X, env)
	case *ast.Ident:
		v, _ := env.lookup(t.Name)
		return v
	case *ast.SelectorExpr:
		// A package-qualified type conversion or selector on a variable.
		if id, ok := t.X.(*ast.Ident); ok {
			if v, ok := env.pkg.vars[id.Name]; ok && v == "" {
				_ = v
			}
		}
		base := resolveType(t.X, env)
		if base == "" {
			return ""
		}
		return fieldType(base, t.Sel.Name, env.pkg)
	case *ast.IndexExpr:
		base := resolveType(t.X, env)
		return elemType(base)
	case *ast.UnaryExpr:
		if t.Op == token.AND {
			return "*" + resolveType(t.X, env)
		}
	case *ast.StarExpr:
		return strings.TrimPrefix(resolveType(t.X, env), "*")
	case *ast.CallExpr:
		return inferValueType(t)
	}
	return ""
}

func fieldType(base, field string, pkg *pkgInfo) string {
	if pkg == nil {
		return ""
	}
	base = strings.TrimPrefix(pkg.resolveAlias(base), "*")
	fields, ok := pkg.structs[base]
	if !ok {
		return ""
	}
	return fields[field]
}

func elemType(t string) string {
	t = strings.TrimPrefix(strings.TrimSpace(t), "*")
	if strings.HasPrefix(t, "[]") {
		return t[2:]
	}
	if strings.HasPrefix(t, "[") {
		if i := strings.Index(t, "]"); i >= 0 {
			return t[i+1:]
		}
	}
	if strings.HasPrefix(t, "map[") {
		depth := 0
		for i := 4; i < len(t); i++ {
			if t[i] == '[' {
				depth++
			} else if t[i] == ']' {
				if depth == 0 {
					return t[i+1:]
				}
				depth--
			}
		}
	}
	return ""
}

func isMutexExpr(e ast.Expr, env typeEnv) bool {
	t := resolveType(e, env)
	if t == "" || env.pkg == nil {
		return false
	}
	return env.pkg.isMutexType(t)
}

func addFieldParams(params map[string]string, fl *ast.FieldList) {
	if fl == nil {
		return
	}
	for _, fld := range fl.List {
		t := renderType(fld.Type)
		for _, n := range fld.Names {
			if n.Name != "_" {
				params[n.Name] = t
			}
		}
	}
}

func (a *analyzer) analyzeFuncs() {
	for _, decl := range a.pf.file.Decls {
		switch d := decl.(type) {
		case *ast.FuncDecl:
			if d.Body == nil {
				continue
			}
			env := newTypeEnv(a.pkg, d.Name.Name, a.pf.selIds)
			addFieldParams(env.params, d.Recv)
			addFieldParams(env.params, d.Type.Params)
			a.analyzeBody(d.Name.Name, d.Body, env)
		case *ast.GenDecl:
			if d.Tok != token.VAR {
				continue
			}
			for _, spec := range d.Specs {
				vs, ok := spec.(*ast.ValueSpec)
				if !ok {
					continue
				}
				for _, v := range vs.Values {
					if fl, ok := v.(*ast.FuncLit); ok {
						env := newTypeEnv(a.pkg, "var@"+a.pf.rel, a.pf.selIds)
						a.analyzeFuncLit(fl, env)
					}
				}
			}
		}
	}
}

func (a *analyzer) analyzeFuncLit(fl *ast.FuncLit, parent typeEnv) {
	env := parent.clone()
	env.funcID = fmt.Sprintf("%s/lit@%d", parent.funcID, a.pf.fset.Position(fl.Pos()).Line)
	addFieldParams(env.params, fl.Type.Params)
	for name := range env.params {
		delete(env.locals, name)
	}
	a.analyzeBody("func literal", fl.Body, env)
}

func (a *analyzer) analyzeBody(funcName string, body *ast.BlockStmt, env typeEnv) {
	collectLocalTypes(body, &env)
	a.checkLocks(funcName, body, env)
	if a.pf.isTest {
		a.checkGoroutineCapture(body, env)
	}
	// Recurse into function literals in this body, but not into deeper
	// literals here; each literal's own analyzeBody handles its children.
	for _, fl := range directFuncLits(body) {
		a.analyzeFuncLit(fl, env)
	}
}

func collectLocalTypes(body *ast.BlockStmt, env *typeEnv) {
	ast.Inspect(body, func(n ast.Node) bool {
		if fl, ok := n.(*ast.FuncLit); ok {
			_ = fl
			return false
		}
		switch t := n.(type) {
		case *ast.AssignStmt:
			if t.Tok != token.DEFINE {
				return true
			}
			for i, lhs := range t.Lhs {
				id, ok := lhs.(*ast.Ident)
				if !ok || id.Name == "_" {
					continue
				}
				var typ string
				if i < len(t.Rhs) {
					typ = inferValueType(t.Rhs[i])
				}
				if old, exists := env.locals[id.Name]; exists && old != typ {
					typ = ""
				}
				env.locals[id.Name] = typ
			}
		case *ast.DeclStmt:
			gd, ok := t.Decl.(*ast.GenDecl)
			if !ok || gd.Tok != token.VAR {
				return true
			}
			for _, spec := range gd.Specs {
				vs, ok := spec.(*ast.ValueSpec)
				if !ok {
					continue
				}
				for i, n := range vs.Names {
					if n.Name == "_" {
						continue
					}
					typ := ""
					if vs.Type != nil {
						typ = renderType(vs.Type)
					} else if i < len(vs.Values) {
						typ = inferValueType(vs.Values[i])
					}
					if old, exists := env.locals[n.Name]; exists && old != typ {
						typ = ""
					}
					env.locals[n.Name] = typ
				}
			}
		case *ast.RangeStmt:
			if t.Tok == token.DEFINE {
				for _, e := range []ast.Expr{t.Key, t.Value} {
					if id, ok := e.(*ast.Ident); ok && id.Name != "_" {
						if _, exists := env.locals[id.Name]; !exists {
							env.locals[id.Name] = ""
						}
					}
				}
			}
		}
		return true
	})
}

func directFuncLits(body *ast.BlockStmt) []*ast.FuncLit {
	var out []*ast.FuncLit
	var walk func(ast.Node)
	walk = func(n ast.Node) {
		if n == nil {
			return
		}
		if fl, ok := n.(*ast.FuncLit); ok {
			out = append(out, fl)
			return
		}
		ast.Inspect(n, func(child ast.Node) bool {
			if child == nil || child == n {
				return true
			}
			if fl, ok := child.(*ast.FuncLit); ok {
				out = append(out, fl)
				return false
			}
			return true
		})
	}
	for _, stmt := range body.List {
		walk(stmt)
	}
	return out
}

// --- error-wrap ---

type formatVerb struct {
	verb byte
	arg  int
}

func parseFormatVerbs(format string) []formatVerb {
	var verbs []formatVerb
	argNum := 0
	i := 0
	for i < len(format) {
		if format[i] != '%' {
			i++
			continue
		}
		i++
		if i >= len(format) {
			break
		}
		if format[i] == '%' {
			i++
			continue
		}
		if format[i] == '[' {
			if n, next, ok := parseIndex(format, i); ok {
				argNum = n - 1
				if argNum < 0 {
					argNum = 0
				}
				i = next
			}
		}
		for i < len(format) && strings.ContainsRune("+#- 0", rune(format[i])) {
			i++
		}
		if i < len(format) && format[i] == '*' {
			i++
			argNum++
		} else {
			for i < len(format) && format[i] >= '0' && format[i] <= '9' {
				i++
			}
		}
		if i < len(format) && format[i] == '.' {
			i++
			if i < len(format) && format[i] == '*' {
				i++
				argNum++
			} else {
				for i < len(format) && format[i] >= '0' && format[i] <= '9' {
					i++
				}
			}
		}
		if i < len(format) && format[i] == '[' {
			if n, next, ok := parseIndex(format, i); ok {
				argNum = n - 1
				if argNum < 0 {
					argNum = 0
				}
				i = next
			}
		}
		if i >= len(format) {
			break
		}
		verb := format[i]
		i++
		verbs = append(verbs, formatVerb{verb: verb, arg: argNum})
		argNum++
	}
	return verbs
}

// parseIndex parses "[n]" at s[i], returning n (1-based) and the index after ']'.
func parseIndex(s string, i int) (int, int, bool) {
	if i >= len(s) || s[i] != '[' {
		return 0, i, false
	}
	j := i + 1
	for j < len(s) && s[j] >= '0' && s[j] <= '9' {
		j++
	}
	if j == i+1 || j >= len(s) || s[j] != ']' {
		return 0, i, false
	}
	n, err := strconv.Atoi(s[i+1 : j])
	if err != nil || n < 1 {
		return 0, i, false
	}
	return n, j + 1, true
}

func looksLikeError(e ast.Expr, env typeEnv) bool {
	if t := resolveType(e, env); t != "" && t != "?" {
		base := strings.TrimSpace(t)
		for strings.HasPrefix(base, "*") || (strings.HasPrefix(base, "(") && strings.HasSuffix(base, ")")) {
			if strings.HasPrefix(base, "*") {
				base = base[1:]
			} else {
				base = strings.TrimSpace(base[1 : len(base)-1])
			}
		}
		if base == "error" || strings.HasSuffix(base, "Error") {
			return true
		}
		return false
	}
	switch t := e.(type) {
	case *ast.ParenExpr:
		return looksLikeError(t.X, env)
	case *ast.Ident:
		name := t.Name
		lower := strings.ToLower(name)
		return name == "err" || errLikeRe.MatchString(lower) ||
			strings.HasSuffix(name, "Err") || lower == "serr" ||
			sentinelErrRe.MatchString(name)
	case *ast.SelectorExpr:
		name := t.Sel.Name
		return name == "Err" || name == "err" || strings.HasSuffix(name, "Err")
	}
	return false
}

func (a *analyzer) checkErrorWrap() {
	alias := ""
	for _, imp := range a.pf.file.Imports {
		path, err := strconv.Unquote(imp.Path.Value)
		if err != nil || path != "fmt" {
			continue
		}
		if imp.Name != nil {
			alias = imp.Name.Name
		} else {
			alias = "fmt"
		}
	}
	if alias == "" || alias == "_" || alias == "." {
		return
	}
	for _, decl := range a.pf.file.Decls {
		switch d := decl.(type) {
		case *ast.FuncDecl:
			if d.Body == nil {
				continue
			}
			env := newTypeEnv(a.pkg, d.Name.Name, a.pf.selIds)
			addFieldParams(env.params, d.Recv)
			addFieldParams(env.params, d.Type.Params)
			a.checkErrorWrapFunc(alias, d.Body, env)
		case *ast.GenDecl:
			if d.Tok != token.VAR {
				continue
			}
			for _, spec := range d.Specs {
				vs, ok := spec.(*ast.ValueSpec)
				if !ok {
					continue
				}
				for _, v := range vs.Values {
					if fl, ok := v.(*ast.FuncLit); ok {
						env := newTypeEnv(a.pkg, "var@"+a.pf.rel, a.pf.selIds)
						a.checkErrorWrapLit(alias, fl, env)
					}
				}
			}
		}
	}
}

func (a *analyzer) checkErrorWrapFunc(alias string, body *ast.BlockStmt, env typeEnv) {
	collectLocalTypes(body, &env)
	a.checkErrorWrapBlock(alias, body, env)
	for _, fl := range directFuncLits(body) {
		a.checkErrorWrapLit(alias, fl, env)
	}
}

func (a *analyzer) checkErrorWrapLit(alias string, fl *ast.FuncLit, parent typeEnv) {
	env := parent.clone()
	addFieldParams(env.params, fl.Type.Params)
	for name := range env.params {
		delete(env.locals, name)
	}
	a.checkErrorWrapFunc(alias, fl.Body, env)
}

func (a *analyzer) checkErrorWrapBlock(alias string, body *ast.BlockStmt, env typeEnv) {
	ast.Inspect(body, func(n ast.Node) bool {
		if _, ok := n.(*ast.FuncLit); ok {
			return false
		}
		call, ok := n.(*ast.CallExpr)
		if !ok || len(call.Args) == 0 {
			return true
		}
		sel, ok := call.Fun.(*ast.SelectorExpr)
		if !ok || sel.Sel.Name != "Errorf" {
			return true
		}
		id, ok := sel.X.(*ast.Ident)
		if !ok || id.Name != alias {
			return true
		}
		lit, ok := call.Args[0].(*ast.BasicLit)
		if !ok || lit.Kind != token.STRING {
			return true
		}
		format, err := strconv.Unquote(lit.Value)
		if err != nil {
			return true
		}
		verbs := parseFormatVerbs(format)
		hasWrap := false
		for _, v := range verbs {
			if v.verb == 'w' {
				hasWrap = true
				break
			}
		}
		if hasWrap {
			return true
		}
		for _, v := range verbs {
			if v.verb != 'v' && v.verb != 's' {
				continue
			}
			argIdx := v.arg + 1
			if argIdx < 0 || argIdx >= len(call.Args) {
				continue
			}
			if looksLikeError(call.Args[argIdx], env) {
				a.add(call.Pos(), RuleErrorWrap,
					"fmt.Errorf formats error %s with %%%c; use %%w to preserve errors.Is/As",
					renderExpr(call.Args[argIdx]), v.verb)
				break
			}
		}
		return true
	})
}

// --- context-root ---

func (a *analyzer) checkContextRoot() {
	alias := ""
	for _, imp := range a.pf.file.Imports {
		path, err := strconv.Unquote(imp.Path.Value)
		if err != nil || path != "context" {
			continue
		}
		if imp.Name != nil {
			alias = imp.Name.Name
		} else {
			alias = "context"
		}
	}
	if alias == "" || alias == "_" || alias == "." {
		return
	}
	isCtxType := func(e ast.Expr) bool {
		for {
			p, ok := e.(*ast.ParenExpr)
			if !ok {
				break
			}
			e = p.X
		}
		sel, ok := e.(*ast.SelectorExpr)
		if !ok || sel.Sel.Name != "Context" {
			return false
		}
		id, ok := sel.X.(*ast.Ident)
		return ok && id.Name == alias
	}
	checkBody := func(name string, params *ast.FieldList, body *ast.BlockStmt) {
		if body == nil || params == nil {
			return
		}
		ctxNames := map[string]bool{}
		hasCtx := false
		for _, fld := range params.List {
			if !isCtxType(fld.Type) {
				continue
			}
			hasCtx = true
			for _, n := range fld.Names {
				ctxNames[n.Name] = true
			}
		}
		if !hasCtx {
			return
		}
		// Exempt the conventional nil guard:
		// if ctx == nil { ctx = context.Background() }
		exempt := map[token.Pos]bool{}
		ast.Inspect(body, func(n ast.Node) bool {
			ifs, ok := n.(*ast.IfStmt)
			if !ok {
				return true
			}
			guarded := nilGuardCtxNames(ifs.Cond, ctxNames)
			if len(guarded) == 0 {
				return true
			}
			ast.Inspect(ifs.Body, func(m ast.Node) bool {
				as, ok := m.(*ast.AssignStmt)
				if !ok || len(as.Lhs) != len(as.Rhs) {
					return true
				}
				for i, lhs := range as.Lhs {
					id, ok := unwrapParen(lhs).(*ast.Ident)
					if !ok || !guarded[id.Name] {
						continue
					}
					if contextRootName(as.Rhs[i], alias) != "" {
						exempt[as.Rhs[i].Pos()] = true
					}
				}
				return true
			})
			return true
		})
		ast.Inspect(body, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			root := contextRootName(call, alias)
			if root == "" || exempt[call.Pos()] {
				return true
			}
			a.add(call.Pos(), RuleContextRoot,
				"%s() in %s which already receives context.Context; derive from the parameter or use context.WithoutCancel(ctx) for a detached lifetime",
				root, name)
			return true
		})
	}
	const funcName = "anonymous function"
	for _, decl := range a.pf.file.Decls {
		switch d := decl.(type) {
		case *ast.FuncDecl:
			checkBody(d.Name.Name, d.Type.Params, d.Body)
		case *ast.GenDecl:
			ast.Inspect(d, func(n ast.Node) bool {
				if fl, ok := n.(*ast.FuncLit); ok {
					checkBody(funcName, fl.Type.Params, fl.Body)
				}
				return true
			})
		}
	}
	// Func literals inside function declarations.
	ast.Inspect(a.pf.file, func(n ast.Node) bool {
		if fl, ok := n.(*ast.FuncLit); ok {
			checkBody(funcName, fl.Type.Params, fl.Body)
		}
		return true
	})
}

func unwrapParen(e ast.Expr) ast.Expr {
	for {
		p, ok := e.(*ast.ParenExpr)
		if !ok {
			return e
		}
		e = p.X
	}
}

func isNilExpr(e ast.Expr) bool {
	id, ok := unwrapParen(e).(*ast.Ident)
	return ok && id.Name == "nil"
}

func nilGuardCtxNames(cond ast.Expr, ctxNames map[string]bool) map[string]bool {
	out := map[string]bool{}
	var visit func(ast.Expr)
	visit = func(e ast.Expr) {
		e = unwrapParen(e)
		bin, ok := e.(*ast.BinaryExpr)
		if !ok {
			return
		}
		if bin.Op == token.LAND {
			visit(bin.X)
			visit(bin.Y)
			return
		}
		if bin.Op != token.EQL {
			return
		}
		if isNilExpr(bin.Y) {
			if id, ok := unwrapParen(bin.X).(*ast.Ident); ok && ctxNames[id.Name] {
				out[id.Name] = true
			}
		}
		if isNilExpr(bin.X) {
			if id, ok := unwrapParen(bin.Y).(*ast.Ident); ok && ctxNames[id.Name] {
				out[id.Name] = true
			}
		}
	}
	visit(cond)
	return out
}

func contextRootName(e ast.Expr, alias string) string {
	call, ok := e.(*ast.CallExpr)
	if !ok {
		return ""
	}
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return ""
	}
	id, ok := sel.X.(*ast.Ident)
	if !ok || id.Name != alias {
		return ""
	}
	if sel.Sel.Name == "Background" || sel.Sel.Name == "TODO" {
		return sel.Sel.Name
	}
	return ""
}

// --- test-sleep ---

func (a *analyzer) checkTestSleep() {
	alias := ""
	for _, imp := range a.pf.file.Imports {
		path, err := strconv.Unquote(imp.Path.Value)
		if err != nil || path != "time" {
			continue
		}
		if imp.Name != nil {
			alias = imp.Name.Name
		} else {
			alias = "time"
		}
	}
	if alias == "" || alias == "_" || alias == "." {
		return
	}
	parents := buildParents(a.pf.file)
	// Timers whose channel is later received directly (outside a select) are
	// just a sleep with more steps.
	timerVars := map[string]bool{}
	ast.Inspect(a.pf.file, func(n ast.Node) bool {
		switch t := n.(type) {
		case *ast.AssignStmt:
			if len(t.Lhs) == 1 && len(t.Rhs) == 1 {
				if id, ok := t.Lhs[0].(*ast.Ident); ok && isTimePkgCall(t.Rhs[0], alias, "NewTimer") {
					timerVars[id.Name] = true
				}
			}
		case *ast.ValueSpec:
			for i, n := range t.Names {
				if i < len(t.Values) && isTimePkgCall(t.Values[i], alias, "NewTimer") {
					timerVars[n.Name] = true
				}
			}
		}
		return true
	})
	ast.Inspect(a.pf.file, func(n ast.Node) bool {
		switch t := n.(type) {
		case *ast.CallExpr:
			if isTimePkgCall(t, alias, "Sleep") {
				if !enclosingDeadlineLoop(t, parents, alias) {
					a.add(t.Pos(), RuleTestSleep,
						"raw time.Sleep in a test outside a deadline-bounded loop; wait on a condition/channel or add //tier0:allow test-sleep: <reason>")
				}
			}
		case *ast.UnaryExpr:
			if t.Op != token.ARROW || insideSelect(t, parents) {
				return true
			}
			switch x := t.X.(type) {
			case *ast.CallExpr:
				if isTimePkgCall(x, alias, "After") {
					a.add(t.Pos(), RuleTestSleep,
						"bare <-time.After(...) as a sleep in a test; wait on the real condition or add //tier0:allow test-sleep: <reason>")
				}
			case *ast.SelectorExpr:
				if x.Sel.Name != "C" {
					return true
				}
				if isTimePkgCall(x.X, alias, "NewTimer") {
					a.add(t.Pos(), RuleTestSleep,
						"<-time.NewTimer(...).C sleep workaround in a test; wait on the real condition or add //tier0:allow test-sleep: <reason>")
					return true
				}
				if id, ok := x.X.(*ast.Ident); ok && timerVars[id.Name] {
					a.add(t.Pos(), RuleTestSleep,
						"timer channel received directly as a sleep in a test; use a select/timeout or add //tier0:allow test-sleep: <reason>")
				}
			}
		}
		return true
	})
}

func isTimePkgCall(e ast.Expr, alias, name string) bool {
	call, ok := e.(*ast.CallExpr)
	if !ok {
		return false
	}
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok || sel.Sel.Name != name {
		return false
	}
	id, ok := sel.X.(*ast.Ident)
	return ok && id.Name == alias
}

func buildParents(file *ast.File) map[ast.Node]ast.Node {
	parents := map[ast.Node]ast.Node{}
	var stack []ast.Node
	ast.Inspect(file, func(n ast.Node) bool {
		if n == nil {
			if len(stack) > 0 {
				stack = stack[:len(stack)-1]
			}
			return true
		}
		if len(stack) > 0 {
			parents[n] = stack[len(stack)-1]
		}
		stack = append(stack, n)
		return true
	})
	return parents
}

func insideSelect(n ast.Node, parents map[ast.Node]ast.Node) bool {
	for p := parents[n]; p != nil; p = parents[p] {
		switch p.(type) {
		case *ast.SelectStmt:
			return true
		case *ast.FuncDecl, *ast.FuncLit:
			return false
		}
	}
	return false
}

func enclosingDeadlineLoop(n ast.Node, parents map[ast.Node]ast.Node, alias string) bool {
	for p := parents[n]; p != nil; p = parents[p] {
		switch x := p.(type) {
		case *ast.ForStmt:
			if loopHasDeadlineCheck(x, alias) {
				return true
			}
		case *ast.FuncDecl, *ast.FuncLit:
			return false
		}
	}
	return false
}

func loopHasDeadlineCheck(fs *ast.ForStmt, alias string) bool {
	for _, n := range []ast.Node{fs.Init, fs.Cond, fs.Post, fs.Body} {
		if n != nil && hasDeadlineCheck(n, alias) {
			return true
		}
	}
	return false
}

func hasDeadlineCheck(n ast.Node, alias string) bool {
	found := false
	ast.Inspect(n, func(m ast.Node) bool {
		if found {
			return false
		}
		switch x := m.(type) {
		case *ast.CallExpr:
			if isTimePkgCall(x, alias, "Sleep") {
				return false
			}
			if sel, ok := x.Fun.(*ast.SelectorExpr); ok {
				if id, ok := sel.X.(*ast.Ident); ok && id.Name == alias &&
					(sel.Sel.Name == "Since" || sel.Sel.Name == "Until" || sel.Sel.Name == "After") {
					found = true
					return false
				}
			}
		case *ast.SelectorExpr:
			switch x.Sel.Name {
			case "Before", "After", "Deadline", "Done":
				found = true
				return false
			}
		case *ast.BinaryExpr:
			for _, side := range []ast.Expr{x.X, x.Y} {
				if id, ok := side.(*ast.Ident); ok {
					lower := strings.ToLower(id.Name)
					if strings.Contains(lower, "deadline") || strings.Contains(lower, "timeout") ||
						strings.Contains(lower, "expir") || strings.Contains(lower, "until") {
						found = true
						return false
					}
				}
			}
		}
		return true
	})
	return found
}

// --- locks ---

type lockKind int

const (
	kindLock lockKind = iota
	kindRLock
	kindUnlock
	kindRUnlock
	kindReturn
)

type lockEvent struct {
	kind     lockKind
	key      string
	orderKey string
	display  string
	cross    bool
	pos      token.Pos
	deferred bool
	nested   bool
}

func (a *analyzer) checkLocks(funcName string, body *ast.BlockStmt, env typeEnv) {
	events := a.collectLockEvents(body, env)
	if len(events) == 0 {
		return
	}
	// A release is any Unlock/RUnlock call or method value on the same lock.
	// The zero-release check only flags locks that are never released in any
	// form in this function; branch-shaped release counts are handled by the
	// path walk below.
	release := map[releaseKey]bool{}
	ast.Inspect(body, func(n ast.Node) bool {
		sel, ok := n.(*ast.SelectorExpr)
		if !ok {
			return true
		}
		readSide := false
		switch sel.Sel.Name {
		case "Unlock":
			readSide = false
		case "RUnlock":
			readSide = true
		default:
			return true
		}
		if !isMutexExpr(sel.X, env) {
			return true
		}
		release[releaseKey{key: renderExpr(sel.X), readSide: readSide}] = true
		return true
	})
	helperName := strings.ToLower(funcName)
	deliberateHelper := strings.HasPrefix(helperName, "lock") ||
		strings.HasPrefix(helperName, "acquire") ||
		strings.HasPrefix(helperName, "trylock")
	flagged := map[releaseKey]bool{}
	for _, ev := range events {
		if ev.kind != kindLock && ev.kind != kindRLock || deliberateHelper {
			continue
		}
		readSide := ev.kind == kindRLock
		rk := releaseKey{key: ev.key, readSide: readSide}
		if release[rk] || flagged[rk] {
			continue
		}
		flagged[rk] = true
		verb := "Lock"
		if readSide {
			verb = "RLock"
		}
		a.add(ev.pos, RuleLockUnlock,
			"%s on %s has no matching Unlock in %s", verb, ev.display, funcName)
	}

	w := &lockWalker{a: a, events: events, funcName: funcName}
	st := &lockState{held: map[string]heldState{}}
	w.walkStmt(body, st)
}

type releaseKey struct {
	key      string
	readSide bool
}

type heldState struct {
	kind     lockKind
	count    int
	orderKey string
	cross    bool
}

type lockState struct {
	held map[string]heldState
	dead bool
}

func (s *lockState) clone() *lockState {
	c := &lockState{held: map[string]heldState{}, dead: s.dead}
	for k, v := range s.held {
		c.held[k] = v
	}
	return c
}

func (s *lockState) clear() {
	s.held = map[string]heldState{}
}

func mergeLockStates(a, b *lockState) *lockState {
	if a.dead && b.dead {
		return &lockState{held: map[string]heldState{}, dead: true}
	}
	if a.dead {
		return b.clone()
	}
	if b.dead {
		return a.clone()
	}
	out := &lockState{held: map[string]heldState{}}
	for k, va := range a.held {
		vb, ok := b.held[k]
		if !ok || va.kind != vb.kind || va.orderKey != vb.orderKey {
			continue
		}
		count := va.count
		if vb.count < count {
			count = vb.count
		}
		out.held[k] = heldState{kind: va.kind, count: count, orderKey: va.orderKey, cross: va.cross}
	}
	return out
}

type lockWalker struct {
	a        *analyzer
	events   []lockEvent
	funcName string
}

func (w *lockWalker) processRange(start, end token.Pos, st *lockState) {
	if st.dead {
		return
	}
	for _, ev := range w.events {
		if ev.pos < start || ev.pos > end || ev.kind == kindReturn {
			continue
		}
		w.processEvent(ev, st)
	}
}

func (w *lockWalker) processEvent(ev lockEvent, st *lockState) {
	switch ev.kind {
	case kindLock, kindRLock:
		if hs, ok := st.held[ev.key]; ok {
			if ev.kind == kindRLock && hs.kind == kindRLock {
				hs.count++
				st.held[ev.key] = hs
				return
			}
			if ev.kind == kindLock || hs.kind == kindLock {
				verb := "RLock"
				if ev.kind == kindLock {
					verb = "Lock"
				}
				w.a.add(ev.pos, RuleLockOrder,
					"re-entrant %s on %s while already held in %s", verb, ev.display, w.funcName)
			}
		}
		if ev.cross {
			for hk, hs := range st.held {
				if hk == ev.key || hs.count == 0 || !hs.cross || hs.orderKey == "" || hs.orderKey == ev.orderKey {
					continue
				}
				w.a.addEdge(lockEdge{from: hs.orderKey, to: ev.orderKey, pos: ev.pos, funcName: w.funcName})
			}
		}
		st.held[ev.key] = heldState{kind: ev.kind, count: 1, orderKey: ev.orderKey, cross: ev.cross}
	case kindUnlock, kindRUnlock:
		if ev.deferred {
			return
		}
		hs, ok := st.held[ev.key]
		if !ok {
			return
		}
		if ev.kind == kindUnlock && hs.kind == kindLock {
			delete(st.held, ev.key)
		} else if ev.kind == kindRUnlock && hs.kind == kindRLock {
			hs.count--
			if hs.count <= 0 {
				delete(st.held, ev.key)
			} else {
				st.held[ev.key] = hs
			}
		}
	}
}

func (w *lockWalker) walkStmts(stmts []ast.Stmt, st *lockState) {
	for _, stmt := range stmts {
		if st.dead {
			return
		}
		w.walkStmt(stmt, st)
	}
}

func (w *lockWalker) walkStmt(node ast.Node, st *lockState) {
	if node == nil || st.dead {
		return
	}
	switch t := node.(type) {
	case *ast.BlockStmt:
		w.walkStmts(t.List, st)
	case *ast.LabeledStmt:
		w.walkStmt(t.Stmt, st)
	case *ast.IfStmt:
		w.processRange(t.Pos(), t.Body.Pos()-1, st)
		base := st.clone()
		thenSt := base.clone()
		w.walkStmt(t.Body, thenSt)
		elseSt := base.clone()
		if t.Else != nil {
			w.walkStmt(t.Else, elseSt)
		}
		merged := mergeLockStates(thenSt, elseSt)
		*st = *merged
	case *ast.ForStmt:
		w.processRange(t.Pos(), t.Body.Pos()-1, st)
		base := st.clone()
		bodySt := base.clone()
		w.walkStmt(t.Body, bodySt)
		if t.Post != nil && !bodySt.dead {
			w.walkStmt(t.Post, bodySt)
		}
		*st = *mergeLockStates(base, bodySt)
	case *ast.RangeStmt:
		w.processRange(t.Pos(), t.Body.Pos()-1, st)
		base := st.clone()
		bodySt := base.clone()
		w.walkStmt(t.Body, bodySt)
		*st = *mergeLockStates(base, bodySt)
	case *ast.SwitchStmt:
		w.processRange(t.Pos(), t.Body.Pos()-1, st)
		base := st.clone()
		var merged *lockState
		for _, cc := range t.Body.List {
			clause, ok := cc.(*ast.CaseClause)
			if !ok {
				continue
			}
			cs := base.clone()
			w.walkStmts(clause.Body, cs)
			if merged == nil {
				merged = cs
			} else {
				merged = mergeLockStates(merged, cs)
			}
		}
		if merged == nil {
			merged = base
		} else {
			merged = mergeLockStates(base, merged)
		}
		*st = *merged
	case *ast.TypeSwitchStmt:
		w.processRange(t.Pos(), t.Body.Pos()-1, st)
		base := st.clone()
		var merged *lockState
		for _, cc := range t.Body.List {
			clause, ok := cc.(*ast.CaseClause)
			if !ok {
				continue
			}
			cs := base.clone()
			w.walkStmts(clause.Body, cs)
			if merged == nil {
				merged = cs
			} else {
				merged = mergeLockStates(merged, cs)
			}
		}
		if merged == nil {
			merged = base
		} else {
			merged = mergeLockStates(base, merged)
		}
		*st = *merged
	case *ast.SelectStmt:
		base := st.clone()
		var merged *lockState
		for _, cc := range t.Body.List {
			clause, ok := cc.(*ast.CommClause)
			if !ok {
				continue
			}
			cs := base.clone()
			if clause.Comm != nil {
				w.walkStmt(clause.Comm, cs)
			}
			w.walkStmts(clause.Body, cs)
			if merged == nil {
				merged = cs
			} else {
				merged = mergeLockStates(merged, cs)
			}
		}
		if merged == nil {
			merged = base
		}
		*st = *merged
	case *ast.ReturnStmt:
		w.processRange(t.Pos(), t.End(), st)
		st.dead = true
		st.clear()
	case *ast.GoStmt:
		w.processRange(t.Pos(), t.End(), st)
	default:
		w.processRange(node.Pos(), node.End(), st)
	}
}

func (a *analyzer) collectLockEvents(body *ast.BlockStmt, env typeEnv) []lockEvent {
	deferPos := map[token.Pos]bool{}
	ast.Inspect(body, func(n ast.Node) bool {
		if _, ok := n.(*ast.FuncLit); ok {
			return false
		}
		if d, ok := n.(*ast.DeferStmt); ok && d.Call != nil {
			deferPos[d.Call.Pos()] = true
		}
		return true
	})
	var events []lockEvent
	ast.Inspect(body, func(n ast.Node) bool {
		if _, ok := n.(*ast.FuncLit); ok {
			return false
		}
		if _, ok := n.(*ast.ReturnStmt); ok {
			events = append(events, lockEvent{kind: kindReturn, pos: n.Pos()})
			return true
		}
		call, ok := n.(*ast.CallExpr)
		if !ok || len(call.Args) != 0 {
			return true
		}
		sel, ok := call.Fun.(*ast.SelectorExpr)
		if !ok {
			return true
		}
		var kind lockKind
		switch sel.Sel.Name {
		case "Lock":
			kind = kindLock
		case "RLock":
			kind = kindRLock
		case "Unlock":
			kind = kindUnlock
		case "RUnlock":
			kind = kindRUnlock
		default:
			return true
		}
		target := sel.X
		if !isMutexExpr(target, env) {
			return true
		}
		key := renderExpr(target)
		orderKey, cross := lockOrderKey(target, env)
		events = append(events, lockEvent{
			kind:     kind,
			key:      key,
			orderKey: orderKey,
			display:  key,
			cross:    cross,
			pos:      call.Pos(),
			deferred: deferPos[call.Pos()],
		})
		return true
	})
	sort.Slice(events, func(i, j int) bool { return events[i].pos < events[j].pos })
	return events
}

func lockOrderKey(e ast.Expr, env typeEnv) (key string, cross bool) {
	rendered := renderExpr(e)
	root := rootIdent(e)
	if root == "" {
		return "", false
	}
	path := ""
	if rendered == root {
		path = ""
	} else if strings.HasPrefix(rendered, root+".") {
		path = strings.TrimPrefix(rendered, root+".")
	} else {
		path = rendered[len(root):]
		if strings.HasPrefix(path, ".") {
			path = path[1:]
		}
	}
	if _, ok := env.locals[root]; ok {
		return "", false
	}
	if typ, ok := env.params[root]; ok {
		if path != "" && typ != "" && typ != "?" {
			return normalizeKeyType(typ) + "." + path, true
		}
		return "", false
	}
	if env.pkg != nil {
		if _, ok := env.pkg.vars[root]; ok {
			if path != "" {
				return root + "." + path, true
			}
			return root, true
		}
	}
	return "", false
}

func normalizeKeyType(t string) string {
	t = strings.TrimSpace(t)
	for strings.HasPrefix(t, "*") {
		t = t[1:]
	}
	t = strings.Trim(t, "()")
	return t
}

func rootIdent(e ast.Expr) string {
	switch t := e.(type) {
	case *ast.Ident:
		return t.Name
	case *ast.ParenExpr:
		return rootIdent(t.X)
	case *ast.SelectorExpr:
		return rootIdent(t.X)
	case *ast.IndexExpr:
		return rootIdent(t.X)
	case *ast.StarExpr:
		return rootIdent(t.X)
	}
	return ""
}

func addLockOrderFindings(pkgKey string, as []*analyzer) {
	type edgeKey struct{ from, to string }
	present := map[edgeKey]bool{}
	type site struct {
		a   *analyzer
		key edgeKey
		pos token.Pos
		fn  string
	}
	var sites []site
	for _, a := range as {
		for _, e := range a.edges {
			k := edgeKey{e.from, e.to}
			present[k] = true
			sites = append(sites, site{a: a, key: k, pos: e.pos, fn: e.funcName})
		}
	}
	conflict := map[edgeKey]bool{}
	for k := range present {
		rev := edgeKey{k.to, k.from}
		if k.from != k.to && present[rev] {
			conflict[k] = true
		}
	}
	if len(conflict) == 0 {
		return
	}
	for _, s := range sites {
		if !conflict[s.key] {
			continue
		}
		line := s.a.pf.fset.Position(s.pos).Line
		rev := s.a.edgesReverse(s.key.to, s.key.from)
		extra := ""
		if rev != "" {
			extra = fmt.Sprintf(" (reverse order at %s)", rev)
		}
		s.a.addAtLine(line, RuleLockOrder,
			"lock order inversion: %s acquired before %s in %s%s",
			s.key.from, s.key.to, s.fn, extra)
	}
	_ = pkgKey
}

func (a *analyzer) edgesReverse(from, to string) string {
	// Best-effort deterministic pointer to the reverse site within this analyzer;
	// cross-file reverse sites are summarized by the package edges themselves.
	for _, e := range a.edges {
		if e.from == from && e.to == to {
			p := a.pf.fset.Position(e.pos)
			return fmt.Sprintf("%s:%d", a.pf.rel, p.Line)
		}
	}
	return ""
}

// --- goroutine-capture race in tests ---

func (a *analyzer) checkGoroutineCapture(body *ast.BlockStmt, env typeEnv) {
	scopeVars := scopeLocalVars(body, env)
	if len(scopeVars) == 0 {
		return
	}
	var gos []*ast.GoStmt
	ast.Inspect(body, func(n ast.Node) bool {
		if _, ok := n.(*ast.FuncLit); ok {
			return false
		}
		if g, ok := n.(*ast.GoStmt); ok {
			gos = append(gos, g)
		}
		return true
	})
	for _, g := range gos {
		fl, ok := g.Call.Fun.(*ast.FuncLit)
		if !ok {
			continue
		}
		writes := goroutineWrites(fl, scopeVars)
		if len(writes) == 0 {
			continue
		}
		waits := outerWaits(body, g.End())
		goroutineLocks := a.collectLockEvents(fl.Body, env)
		outerLocks := a.collectLockEvents(body, env)
		for _, name := range sortedKeys(writes) {
			accessPos, ok := firstOuterAccess(body, g.End(), name, a.pf.selIds)
			if !ok {
				continue
			}
			if hasAnyWaitBefore(waits, accessPos) {
				continue
			}
			if locksOverlapAt(goroutineLocks, writes[name], outerLocks, accessPos) {
				continue
			}
			pos := a.pf.fset.Position(accessPos)
			a.add(g.Pos(), RuleGoRacePickup,
				"test goroutine writes captured %q and outer test reads it at line %d without a wait/channel/lock sync",
				name, pos.Line)
			break
		}
	}
}

func scopeLocalVars(body *ast.BlockStmt, env typeEnv) map[string]bool {
	vars := map[string]bool{}
	for name := range env.params {
		vars[name] = true
	}
	for name := range env.locals {
		vars[name] = true
	}
	addSpec := func(spec *ast.ValueSpec) {
		for _, n := range spec.Names {
			if n.Name != "_" {
				vars[n.Name] = true
			}
		}
	}
	for _, stmt := range body.List {
		switch s := stmt.(type) {
		case *ast.AssignStmt:
			if s.Tok == token.DEFINE {
				for _, lhs := range s.Lhs {
					if id, ok := lhs.(*ast.Ident); ok && id.Name != "_" {
						vars[id.Name] = true
					}
				}
			}
		case *ast.DeclStmt:
			if gd, ok := s.Decl.(*ast.GenDecl); ok && gd.Tok == token.VAR {
				for _, spec := range gd.Specs {
					if vs, ok := spec.(*ast.ValueSpec); ok {
						addSpec(vs)
					}
				}
			}
		case *ast.RangeStmt:
			if s.Tok == token.DEFINE {
				for _, e := range []ast.Expr{s.Key, s.Value} {
					if id, ok := e.(*ast.Ident); ok && id.Name != "_" {
						vars[id.Name] = true
					}
				}
			}
		}
	}
	return vars
}

func goroutineWrites(fl *ast.FuncLit, outer map[string]bool) map[string]token.Pos {
	shadow := map[string]bool{}
	for _, fld := range fl.Type.Params.List {
		for _, n := range fld.Names {
			shadow[n.Name] = true
		}
	}
	// Any local declaration in the goroutine shadows an outer name.
	ast.Inspect(fl.Body, func(n ast.Node) bool {
		if _, ok := n.(*ast.FuncLit); ok {
			return false
		}
		switch t := n.(type) {
		case *ast.AssignStmt:
			if t.Tok == token.DEFINE {
				for _, lhs := range t.Lhs {
					if id, ok := lhs.(*ast.Ident); ok {
						shadow[id.Name] = true
					}
				}
			}
		case *ast.DeclStmt:
			if gd, ok := t.Decl.(*ast.GenDecl); ok && gd.Tok == token.VAR {
				for _, spec := range gd.Specs {
					if vs, ok := spec.(*ast.ValueSpec); ok {
						for _, n := range vs.Names {
							shadow[n.Name] = true
						}
					}
				}
			}
		case *ast.RangeStmt:
			if t.Tok == token.DEFINE {
				for _, e := range []ast.Expr{t.Key, t.Value} {
					if id, ok := e.(*ast.Ident); ok {
						shadow[id.Name] = true
					}
				}
			}
		}
		return true
	})
	writes := map[string]token.Pos{}
	mark := func(e ast.Expr, pos token.Pos) {
		id, ok := e.(*ast.Ident)
		if !ok || id.Name == "" || !outer[id.Name] || shadow[id.Name] {
			return
		}
		if _, ok := writes[id.Name]; !ok {
			writes[id.Name] = pos
		}
	}
	ast.Inspect(fl.Body, func(n ast.Node) bool {
		if fl2, ok := n.(*ast.FuncLit); ok && fl2 != fl {
			return false
		}
		switch t := n.(type) {
		case *ast.AssignStmt:
			if t.Tok == token.DEFINE {
				return true
			}
			for _, lhs := range t.Lhs {
				mark(lhs, t.Pos())
			}
		case *ast.IncDecStmt:
			mark(t.X, t.Pos())
		case *ast.RangeStmt:
			if t.Tok == token.ASSIGN {
				mark(t.Key, t.Pos())
				if t.Value != nil {
					mark(t.Value, t.Pos())
				}
			}
		}
		return true
	})
	return writes
}

type outerWait struct {
	pos token.Pos
}

func outerWaits(body *ast.BlockStmt, after token.Pos) []outerWait {
	deferPos := map[token.Pos]bool{}
	ast.Inspect(body, func(n ast.Node) bool {
		if _, ok := n.(*ast.FuncLit); ok {
			return false
		}
		if d, ok := n.(*ast.DeferStmt); ok && d.Call != nil {
			deferPos[d.Call.Pos()] = true
		}
		return true
	})
	var out []outerWait
	ast.Inspect(body, func(n ast.Node) bool {
		if _, ok := n.(*ast.FuncLit); ok {
			return false
		}
		switch t := n.(type) {
		case *ast.UnaryExpr:
			if t.Op == token.ARROW && t.Pos() > after {
				out = append(out, outerWait{pos: t.Pos()})
			}
		case *ast.CallExpr:
			if t.Pos() <= after {
				return true
			}
			if sel, ok := t.Fun.(*ast.SelectorExpr); ok && sel.Sel.Name == "Wait" && !deferPos[t.Pos()] {
				out = append(out, outerWait{pos: t.Pos()})
			}
		case *ast.RangeStmt:
			if t.Pos() > after {
				out = append(out, outerWait{pos: t.Pos()})
			}
		}
		return true
	})
	return out
}

func activeLockKeys(events []lockEvent, pos token.Pos) map[string]int {
	held := map[string]int{}
	for _, ev := range events {
		if ev.pos >= pos {
			break
		}
		switch ev.kind {
		case kindReturn:
			held = map[string]int{}
		case kindLock, kindRLock:
			held[ev.key]++
		case kindUnlock, kindRUnlock:
			if ev.deferred {
				continue
			}
			if held[ev.key] > 0 {
				held[ev.key]--
				if held[ev.key] == 0 {
					delete(held, ev.key)
				}
			}
		}
	}
	return held
}

func locksOverlapAt(a []lockEvent, aPos token.Pos, b []lockEvent, bPos token.Pos) bool {
	ak := activeLockKeys(a, aPos)
	if len(ak) == 0 {
		return false
	}
	bk := activeLockKeys(b, bPos)
	for k := range ak {
		if bk[k] > 0 {
			return true
		}
	}
	return false
}

func hasAnyWaitBefore(waits []outerWait, before token.Pos) bool {
	for _, w := range waits {
		if w.pos < before {
			return true
		}
	}
	return false
}

func firstOuterAccess(body *ast.BlockStmt, after token.Pos, name string, selIds map[*ast.Ident]bool) (token.Pos, bool) {
	var hit token.Pos
	var scanExpr func(e ast.Node)
	scanExpr = func(e ast.Node) {
		if e == nil || hit.IsValid() {
			return
		}
		ast.Inspect(e, func(n ast.Node) bool {
			if hit.IsValid() {
				return false
			}
			if _, ok := n.(*ast.FuncLit); ok {
				return false
			}
			if id, ok := n.(*ast.Ident); ok {
				if id.Name == name && !selIds[id] && id.Pos() > after {
					hit = id.Pos()
					return false
				}
			}
			return true
		})
	}
	var scanBlock func(stmts []ast.Stmt, top bool)
	var scanStmt func(st ast.Stmt, top bool)
	scanBlock = func(stmts []ast.Stmt, top bool) {
		if hit.IsValid() {
			return
		}
		// A nested block that redeclares name shadows the outer variable.
		if !top && blockDeclares(stmts, name) {
			return
		}
		for _, st := range stmts {
			if hit.IsValid() {
				return
			}
			scanStmt(st, top)
		}
	}
	scanStmt = func(st ast.Stmt, top bool) {
		if st == nil || hit.IsValid() {
			return
		}
		switch t := st.(type) {
		case *ast.LabeledStmt:
			scanStmt(t.Stmt, top)
		case *ast.BlockStmt:
			scanBlock(t.List, false)
		case *ast.IfStmt:
			if t.Init != nil {
				if blockDeclares([]ast.Stmt{t.Init}, name) {
					// init shadows only the if statement
				} else {
					scanStmt(t.Init, top)
				}
			}
			scanExpr(t.Cond)
			scanBlock(t.Body.List, false)
			scanStmt(t.Else, false)
		case *ast.ForStmt:
			if t.Init != nil && !blockDeclares([]ast.Stmt{t.Init}, name) {
				scanStmt(t.Init, top)
			}
			scanExpr(t.Cond)
			scanStmt(t.Post, top)
			scanBlock(t.Body.List, false)
		case *ast.RangeStmt:
			if t.Tok == token.DEFINE && (identName(t.Key) == name || identName(t.Value) == name) {
				return
			}
			if t.Tok == token.ASSIGN {
				scanExpr(t.Key)
				if t.Value != nil {
					scanExpr(t.Value)
				}
			}
			scanExpr(t.X)
			scanBlock(t.Body.List, false)
		case *ast.SwitchStmt:
			if t.Init != nil && !blockDeclares([]ast.Stmt{t.Init}, name) {
				scanStmt(t.Init, top)
			}
			scanExpr(t.Tag)
			for _, cc := range t.Body.List {
				if clause, ok := cc.(*ast.CaseClause); ok {
					for _, e := range clause.List {
						scanExpr(e)
					}
					scanBlock(clause.Body, false)
				}
			}
		case *ast.TypeSwitchStmt:
			if t.Init != nil && !blockDeclares([]ast.Stmt{t.Init}, name) {
				scanStmt(t.Init, top)
			}
			scanStmt(t.Assign, top)
			for _, cc := range t.Body.List {
				if clause, ok := cc.(*ast.CaseClause); ok {
					scanBlock(clause.Body, false)
				}
			}
		case *ast.SelectStmt:
			for _, cc := range t.Body.List {
				if clause, ok := cc.(*ast.CommClause); ok {
					if clause.Comm != nil {
						scanStmt(clause.Comm, top)
					}
					scanBlock(clause.Body, false)
				}
			}
		case *ast.GoStmt:
			// Don't descend into the goroutine literal.
			scanExpr(t.Call)
			scanExpr(t.Call.Fun)
		case *ast.DeferStmt:
			scanExpr(t.Call)
		case *ast.ReturnStmt:
			for _, e := range t.Results {
				scanExpr(e)
			}
		case *ast.ExprStmt:
			scanExpr(t.X)
		case *ast.SendStmt:
			scanExpr(t.Chan)
			scanExpr(t.Value)
		case *ast.IncDecStmt:
			scanExpr(t.X)
		case *ast.AssignStmt:
			for _, e := range t.Lhs {
				scanExpr(e)
			}
			for _, e := range t.Rhs {
				scanExpr(e)
			}
		case *ast.DeclStmt:
			if gd, ok := t.Decl.(*ast.GenDecl); ok {
				for _, spec := range gd.Specs {
					if vs, ok := spec.(*ast.ValueSpec); ok {
						for _, e := range vs.Values {
							scanExpr(e)
						}
					}
				}
			}
		}
	}
	scanBlock(body.List, true)
	return hit, hit.IsValid()
}

func identName(e ast.Expr) string {
	if id, ok := e.(*ast.Ident); ok {
		return id.Name
	}
	return ""
}

func blockDeclares(stmts []ast.Stmt, name string) bool {
	for _, st := range stmts {
		switch t := st.(type) {
		case *ast.AssignStmt:
			if t.Tok == token.DEFINE {
				for _, lhs := range t.Lhs {
					if identName(lhs) == name {
						return true
					}
				}
			}
		case *ast.DeclStmt:
			if gd, ok := t.Decl.(*ast.GenDecl); ok && gd.Tok == token.VAR {
				for _, spec := range gd.Specs {
					if vs, ok := spec.(*ast.ValueSpec); ok {
						for _, n := range vs.Names {
							if n.Name == name {
								return true
							}
						}
					}
				}
			}
		case *ast.RangeStmt:
			if t.Tok == token.DEFINE && (identName(t.Key) == name || identName(t.Value) == name) {
				return true
			}
		}
	}
	return false
}

func sortedKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// --- baseline and filtering ---

// LoadBaseline reads the JSON baseline file.
func LoadBaseline(path string) (*Baseline, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return parseBaselineBytes(data, path)
}

func parseBaselineBytes(data []byte, name string) (*Baseline, error) {
	var b Baseline
	if err := json.Unmarshal(data, &b); err != nil {
		return nil, fmt.Errorf("parse baseline %s: %w", name, err)
	}
	if b.Files == nil {
		b.Files = map[string]map[string]map[string]int{}
	}
	return &b, nil
}

// LoadBaselineFromGit loads the baseline file at a git ref. ok is false when
// the file does not exist at that ref (for example the first PR adding it).
func LoadBaselineFromGit(root, relPath, ref string) (*Baseline, bool, error) {
	if ref == "" {
		return nil, false, nil
	}
	if err := exec.Command("git", "-C", root, "rev-parse", "--verify", ref+"^{commit}").Run(); err != nil {
		return nil, false, fmt.Errorf("resolve baseline base ref %q: %w", ref, err)
	}
	relPath = filepath.ToSlash(filepath.Clean(relPath))
	spec := ref + ":" + relPath
	if err := exec.Command("git", "-C", root, "cat-file", "-e", spec).Run(); err != nil {
		return nil, false, nil
	}
	out, err := exec.Command("git", "-C", root, "show", spec).Output()
	if err != nil {
		return nil, false, fmt.Errorf("git show %s: %w", spec, err)
	}
	b, err := parseBaselineBytes(out, spec)
	if err != nil {
		return nil, false, err
	}
	return b, true, nil
}

type baselineKey struct {
	rule    string
	snippet string
}

func baselineGlobalTotals(files map[string]map[string]map[string]int) (map[baselineKey]int, map[baselineKey]string) {
	totals := map[baselineKey]int{}
	paths := map[baselineKey]string{}
	for _, path := range sortedKeys(files) {
		for _, rule := range sortedKeys(files[path]) {
			for _, snippet := range sortedKeys(files[path][rule]) {
				k := baselineKey{rule: rule, snippet: snippet}
				totals[k] += files[path][rule][snippet]
				if _, ok := paths[k]; !ok {
					paths[k] = path
				}
			}
		}
	}
	return totals, paths
}

// CheckBaselineGrowth fails when a head baseline adds any (rule, fingerprint)
// key or increases any global count over the base baseline. It ignores file
// paths so git mv / file splits are neutral, while a new or edited finding
// line still adds a key or count and blocks.
func CheckBaselineGrowth(base, head *Baseline) []Finding {
	if head == nil {
		return nil
	}
	baseTotals := map[baselineKey]int{}
	if base != nil {
		baseTotals, _ = baselineGlobalTotals(base.Files)
	}
	headTotals, headPaths := baselineGlobalTotals(head.Files)
	var out []Finding
	for k, n := range headTotals {
		old := baseTotals[k]
		if n <= old {
			continue
		}
		short := k.snippet
		if len(short) > 80 {
			short = short[:80] + "..."
		}
		out = append(out, Finding{
			Path: headPaths[k], Rule: RuleBaselineGrowth,
			Message: fmt.Sprintf("baseline grew %s for %q from %d to %d; fix/allow the finding, prune old entries, or add Tier0-Baseline-Override",
				k.rule, short, old, n),
		})
	}
	sortFindings(out)
	return out
}

// FindBaselineOverride returns the first valid single-line
// "Tier0-Baseline-Override: <reason>" directive with at least 8 non-space
// characters, mirroring scripts/ci-test-budget.py's budget override.
func FindBaselineOverride(text string) (string, bool) {
	for _, line := range strings.Split(text, "\n") {
		m := baselineOverrideRe.FindStringSubmatch(line)
		if m == nil {
			continue
		}
		reason := strings.TrimSpace(m[1])
		if len(strings.Join(strings.Fields(reason), "")) < 8 {
			continue
		}
		return reason, true
	}
	return "", false
}

// GitCommitMessages returns the commit messages in range for baseline override lookup.
func GitCommitMessages(root, revRange string) (string, error) {
	out, err := exec.Command("git", "-C", root, "log", "--format=%B", revRange).Output()
	if err != nil {
		return "", fmt.Errorf("git log %s: %w", revRange, err)
	}
	return string(out), nil
}

func findingKey(f Finding) string {
	if s := strings.TrimSpace(f.Snippet); s != "" {
		return s
	}
	return f.Message
}

func baselineCounts(root string) (*Baseline, int, error) {
	res, err := Scan(root)
	if err != nil {
		return nil, 0, err
	}
	b := &Baseline{Schema: 2, Files: map[string]map[string]map[string]int{}}
	total := 0
	for _, f := range res.Findings {
		if f.Rule == RuleAllow {
			return nil, 0, fmt.Errorf("cannot baseline with malformed allow directive: %s", f)
		}
		byRule := b.Files[f.Path]
		if byRule == nil {
			byRule = map[string]map[string]int{}
			b.Files[f.Path] = byRule
		}
		bySnippet := byRule[f.Rule]
		if bySnippet == nil {
			bySnippet = map[string]int{}
			byRule[f.Rule] = bySnippet
		}
		bySnippet[findingKey(f)]++
		total++
	}
	return b, total, nil
}

func writeBaselineFile(path string, b *Baseline) error {
	data, err := json.MarshalIndent(b, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	return os.WriteFile(path, data, 0o644)
}

// WriteBaseline scans root and writes a fingerprint baseline to path.
func WriteBaseline(root, path string) (int, error) {
	b, total, err := baselineCounts(root)
	if err != nil {
		return 0, err
	}
	if err := writeBaselineFile(path, b); err != nil {
		return 0, err
	}
	return total, nil
}

// PruneBaseline only removes stale baseline entries and lowers counts; it
// never adds a new entry or raises a count, so it cannot absorb new debt.
func PruneBaseline(root, path string) (int, error) {
	current, _, err := baselineCounts(root)
	if err != nil {
		return 0, err
	}
	currentTotals, _ := baselineGlobalTotals(current.Files)
	old, err := LoadBaseline(path)
	if err != nil {
		return 0, err
	}
	pruned := &Baseline{Schema: 2, Files: map[string]map[string]map[string]int{}}
	removed := 0
	for _, pathKey := range sortedKeys(old.Files) {
		for _, rule := range sortedKeys(old.Files[pathKey]) {
			for _, snippet := range sortedKeys(old.Files[pathKey][rule]) {
				oldN := old.Files[pathKey][rule][snippet]
				k := baselineKey{rule: rule, snippet: snippet}
				available := currentTotals[k]
				keep := oldN
				if available < keep {
					keep = available
				}
				currentTotals[k] -= keep
				removed += oldN - keep
				if keep <= 0 {
					continue
				}
				if pruned.Files[pathKey] == nil {
					pruned.Files[pathKey] = map[string]map[string]int{}
				}
				if pruned.Files[pathKey][rule] == nil {
					pruned.Files[pathKey][rule] = map[string]int{}
				}
				pruned.Files[pathKey][rule][snippet] = keep
			}
		}
	}
	if err := writeBaselineFile(path, pruned); err != nil {
		return 0, err
	}
	return removed, nil
}

// Run scans root and applies allow comments, the global snippet baseline and any
// explicitly strict files.
func Run(opts Options) (RunResult, error) {
	root := opts.Root
	if root == "" {
		root = "."
	}
	res, err := Scan(root)
	if err != nil {
		return RunResult{}, err
	}
	var base *Baseline
	if opts.BaselinePath != "" {
		p := opts.BaselinePath
		if !filepath.IsAbs(p) {
			p = filepath.Join(root, p)
		}
		base, err = LoadBaseline(p)
		if err != nil {
			return RunResult{}, err
		}
	}
	remaining := map[baselineKey]int{}
	baselinePath := map[baselineKey]string{}
	if base != nil {
		remaining, baselinePath = baselineGlobalTotals(base.Files)
	}
	out := RunResult{Files: res.Files}
	for _, f := range res.Findings {
		if f.Rule == RuleAllow {
			out.Findings = append(out.Findings, f)
			continue
		}
		key := baselineKey{rule: f.Rule, snippet: findingKey(f)}
		matched := remaining[key] > 0
		if matched {
			remaining[key]--
		}
		if !matched || opts.StrictFiles[f.Path] {
			out.Findings = append(out.Findings, f)
			continue
		}
		out.Exempt++
	}
	// Any unused baseline count is stale and must be pruned by the PR.
	for key, n := range remaining {
		if n <= 0 {
			continue
		}
		short := key.snippet
		if len(short) > 80 {
			short = short[:80] + "..."
		}
		out.Findings = append(out.Findings, Finding{
			Path: baselinePath[key], Rule: RuleBaseline,
			Message: fmt.Sprintf("baseline has %d unused %s finding(s) for %q; prune with: bash scripts/tier0-proof.sh --prune-baseline", n, key.rule, short),
		})
	}
	sortFindings(out.Findings)
	return out, nil
}

func sortFindings(findings []Finding) {
	sort.Slice(findings, func(i, j int) bool {
		a, b := findings[i], findings[j]
		if a.Path != b.Path {
			return a.Path < b.Path
		}
		if a.Line != b.Line {
			return a.Line < b.Line
		}
		if a.Col != b.Col {
			return a.Col < b.Col
		}
		if a.Rule != b.Rule {
			return a.Rule < b.Rule
		}
		return a.Message < b.Message
	})
}
