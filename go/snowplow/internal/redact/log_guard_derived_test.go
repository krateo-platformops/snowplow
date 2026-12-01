package redact

// log_guard_derived_test.go (#1692) is the derived-string half of the log guard,
// for the jq error path. The #1688 rule is on the TYPE of what is logged (an
// error, an upstream Status, a string built from one in the same expression or
// through a local). It cannot see a string that is built from an error in one
// place, STORED in a struct field, and logged in another place by code that
// never holds an error. #1692 was exactly that: skipReason.detail held a jq
// runtime error's text, which can quote the data the filter read (an identity),
// and a DEBUG line logged the field.
//
// WHY ONLY THE JQ PATH. The general rule ("no string holding an error's text is
// stored in a struct field or returned by a helper") was tried over the whole
// module and fires on ~45 legitimate sites: Error() methods, caller-facing
// Status messages, inspect reasons. It cannot be a hard rule without an
// allowlist as long as the findings. A jq error is different: it is the one
// error whose text is made of the DATA the query read, in every phase after
// compile, so the rule for it is absolute.
//
// THE TWO CHECKS
//
//  1. TestS1692_NoJQErrorTextInAStringFieldOrResult: an error that came from a
//     jq call (jqOrigin: the jq support package, the path template, evalJQE,
//     evalFilter, EvalValue) must not have its text put in a string struct
//     field (composite literal, keyed or positional, or x.f = ...), nor
//     returned from a function whose result is a string, outside a redact.*
//     call, nor held by a local that is. Exempt: a path template's typed rule
//     errors (IsRefused, IsEmptySegment guard), which name a rule and never a
//     value. jqAllow lists the rest, each with its reason.
//  2. TestS1692_SkipDetailIsNeverLogged: the one field that does hold jq error
//     text for the inspect reason, skipReason.detail, is never an argument of a
//     log call (the logging path reads logText, which gives a jq skip's class).
//
// WHAT IS COVERED: those two shapes, in every production package the load sees,
// for an error obtained from a jq call by assignment in the same function. WHAT
// IS NOT: a jq error that reaches the field through a function parameter, a
// second hop (field copied to field), a map or channel, or a func value; a
// string built by a non-stdlib helper; a []string or map field; and files behind
// a build tag. Those stay with the review rule and the per-site tests (the
// api package pins the log line of every jq skip class). Direct logging of a
// jq error value is already the type rule's (TestS453_NoLoggedValue...).

import (
	"fmt"
	"go/ast"
	"go/types"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"golang.org/x/tools/go/packages"
)

type jqCfg struct {
	pkgs   map[string]bool   // packages whose every call is a jq call
	funcs  map[string]bool   // function names that are jq calls wherever they live
	exempt map[string]bool   // function names guarding a typed rule error
	allow  map[string]string // "dir/file.go:Func" -> why
	clean  map[string]bool   // redaction helper packages
}

var jqProd = jqCfg{
	pkgs: map[string]bool{
		"github.com/krateo-platformops/snowplow/internal/support/jq":   true,
		"github.com/krateo-platformops/snowplow/internal/pathtemplate": true,
	},
	funcs:  map[string]bool{"evalJQE": true, "evalFilter": true, "EvalValue": true},
	exempt: map[string]bool{"IsRefused": true, "IsEmptySegment": true},
	allow: map[string]string{
		"api/resolve.go:evalEndpointRef": "the endpointRef name a failed template renders to (#341): the text is evalJQE's, already SanitizeError'd (class and jq types, never a value; pinned by TestSanitizeError*), kept byte-identical as a lookup name that matches no Secret",
		"api/setup.go:evalJQ":            "test-only fixture (no production caller, setup.go): returns the sanitized text of a jq error as the value, the #293 swallow oracle",
	},
	clean: map[string]bool{"github.com/krateo-platformops/snowplow/internal/redact": true},
}

func isStringType(t types.Type) bool {
	if t == nil {
		return false
	}
	b, ok := t.Underlying().(*types.Basic)
	return ok && b.Kind() == types.String
}

func (c jqCfg) jqCall(info *types.Info, call *ast.CallExpr) bool {
	var id *ast.Ident
	switch f := call.Fun.(type) {
	case *ast.Ident:
		id = f
	case *ast.SelectorExpr:
		id = f.Sel
	}
	if id == nil {
		return false
	}
	fn, _ := info.Uses[id].(*types.Func)
	if fn == nil {
		return false
	}
	return c.funcs[fn.Name()] || (fn.Pkg() != nil && c.pkgs[fn.Pkg().Path()])
}

// jqScanDecl reports the sinks of one declaration that hold jq error text.
func (c jqCfg) jqScanDecl(p *packages.Package, d ast.Decl) []string {
	info := p.TypesInfo
	jqErr := map[types.Object]bool{}   // error locals obtained from a jq call
	derived := map[types.Object]bool{} // string locals holding such an error's text
	guarded := map[ast.Node][]types.Object{}

	// guardedIn: idents guarded by an enclosing `if ...IsRefused(x)` are typed
	// rule errors; collected as the objects exempt inside that if.
	ast.Inspect(d, func(n ast.Node) bool {
		ifs, ok := n.(*ast.IfStmt)
		if !ok {
			return true
		}
		ast.Inspect(ifs.Cond, func(m ast.Node) bool {
			call, ok := m.(*ast.CallExpr)
			if !ok {
				return true
			}
			var name string
			switch f := call.Fun.(type) {
			case *ast.Ident:
				name = f.Name
			case *ast.SelectorExpr:
				name = f.Sel.Name
			}
			if c.exempt[name] && len(call.Args) > 0 {
				if id, ok := call.Args[0].(*ast.Ident); ok {
					guarded[ifs] = append(guarded[ifs], info.ObjectOf(id))
				}
			}
			return true
		})
		return true
	})

	record := func(m map[types.Object]bool, id *ast.Ident, on bool) {
		if o := info.ObjectOf(id); o != nil && id.Name != "_" && on {
			m[o] = true
		}
	}
	// carries: a string expression that holds a jq error's text. exemptObjs are
	// the errors a guarding if has typed as rule errors.
	var carries func(e ast.Expr, exemptObjs map[types.Object]bool) bool
	carries = func(e ast.Expr, exemptObjs map[types.Object]bool) bool {
		found := false
		ast.Inspect(e, func(n ast.Node) bool {
			switch v := n.(type) {
			case *ast.FuncLit:
				return false
			case *ast.CallExpr:
				if fn, ok := info.Uses[calleeIdent(v)].(*types.Func); ok && fn.Pkg() != nil && c.clean[fn.Pkg().Path()] {
					return false
				}
			case *ast.Ident:
				o := info.ObjectOf(v)
				if (jqErr[o] || derived[o]) && !exemptObjs[o] && (isErrT(info.TypeOf(v)) || isStringType(info.TypeOf(v))) {
					found = true
				}
			}
			return !found
		})
		return found && isStringType(info.TypeOf(e))
	}

	// pass 1: jq error locals, then derived string locals, in source order.
	for pass := 0; pass < 2; pass++ {
		ast.Inspect(d, func(n ast.Node) bool {
			as, ok := n.(*ast.AssignStmt)
			if !ok {
				return true
			}
			if len(as.Rhs) == 1 {
				if call, isCall := as.Rhs[0].(*ast.CallExpr); isCall && c.jqCall(info, call) {
					for _, l := range as.Lhs {
						if id, ok := l.(*ast.Ident); ok && isErrT(info.TypeOf(id)) {
							record(jqErr, id, true)
						}
					}
				}
			}
			if len(as.Lhs) == len(as.Rhs) {
				for i, l := range as.Lhs {
					if id, ok := l.(*ast.Ident); ok && isStringType(info.TypeOf(id)) {
						record(derived, id, carries(as.Rhs[i], nil))
					}
				}
			}
			return true
		})
	}

	funcName := "<decl>"
	var fd *ast.FuncDecl
	if f, ok := d.(*ast.FuncDecl); ok {
		fd, funcName = f, f.Name.Name
	}
	var hits []string
	report := func(e ast.Expr, what string) {
		pos := p.Fset.Position(e.Pos())
		dirBase := filepath.Base(filepath.Dir(pos.Filename))
		if c.allow[dirBase+"/"+filepath.Base(pos.Filename)+":"+funcName] != "" {
			return
		}
		hits = append(hits, fmt.Sprintf("%s/%s:%d: %s holds a jq error's text (%s): a jq error quotes the data the filter read; "+
			"store its class (jqsupport.FaultOf) and the filter's digest, never its text (#1692)",
			dirBase, filepath.Base(pos.Filename), pos.Line, what, types.ExprString(e)))
	}

	// pass 2: the sinks, walking with the stack of enclosing ifs for the exemption.
	var stack []ast.Node
	exemptNow := func() map[types.Object]bool {
		m := map[types.Object]bool{}
		for _, n := range stack {
			for _, o := range guarded[n] {
				m[o] = true
			}
		}
		return m
	}
	var walk func(n ast.Node)
	walk = func(n ast.Node) {
		if n == nil {
			return
		}
		stack = append(stack, n)
		defer func() { stack = stack[:len(stack)-1] }()
		switch v := n.(type) {
		case *ast.CompositeLit:
			if tv := info.TypeOf(v); tv != nil {
				if st, ok := tv.Underlying().(*types.Struct); ok {
					for i, el := range v.Elts {
						var val ast.Expr
						var ft types.Type
						if kv, isKV := el.(*ast.KeyValueExpr); isKV {
							if id, _ := kv.Key.(*ast.Ident); id != nil {
								for j := 0; j < st.NumFields(); j++ {
									if st.Field(j).Name() == id.Name {
										ft = st.Field(j).Type()
									}
								}
							}
							val = kv.Value
						} else if i < st.NumFields() {
							ft, val = st.Field(i).Type(), el
						}
						if ft != nil && isStringType(ft) && carries(val, exemptNow()) {
							report(val, "struct field")
						}
					}
				}
			}
		case *ast.AssignStmt:
			if len(v.Lhs) == len(v.Rhs) {
				for i, l := range v.Lhs {
					if sel, ok := l.(*ast.SelectorExpr); ok {
						if si, isSel := info.Selections[sel]; isSel && si.Kind() == types.FieldVal && isStringType(si.Type()) &&
							carries(v.Rhs[i], exemptNow()) {
							report(v.Rhs[i], "struct field")
						}
					}
				}
			}
		case *ast.ReturnStmt:
			if fd != nil && fd.Type.Results != nil && len(v.Results) == fd.Type.Results.NumFields() {
				i := 0
				for _, r := range fd.Type.Results.List {
					for k := 0; k < max(len(r.Names), 1); k++ {
						if isStringType(info.TypeOf(r.Type)) && carries(v.Results[i], exemptNow()) {
							report(v.Results[i], "returned string")
						}
						i++
					}
				}
			}
		case *ast.FuncLit:
			return
		}
		ast.Inspect(n, func(m ast.Node) bool {
			if m == n {
				return true
			}
			walk(m)
			return false
		})
	}
	walk(d)
	return hits
}

func calleeIdent(c *ast.CallExpr) *ast.Ident {
	switch f := c.Fun.(type) {
	case *ast.Ident:
		return f
	case *ast.SelectorExpr:
		return f.Sel
	}
	return nil
}

func jqScanPkgs(loaded []*packages.Package, cfg jqCfg) []string {
	var hits []string
	for _, p := range loaded {
		for _, f := range p.Syntax {
			fname := p.Fset.Position(f.Pos()).Filename
			if strings.HasSuffix(fname, "_test.go") || devToolFile(fname) {
				continue
			}
			for _, d := range f.Decls {
				hits = append(hits, cfg.jqScanDecl(p, d)...)
			}
		}
	}
	sort.Strings(hits)
	return hits
}

func TestS1692_NoJQErrorTextInAStringFieldOrResult(t *testing.T) {
	if testing.Short() {
		t.Skip("type-checks the whole module")
	}
	pkgs := loadPackages(t, filepath.Join("..", ".."))
	if len(pkgs) < 20 {
		t.Fatalf("NON-VACUITY: only %d packages loaded", len(pkgs))
	}
	for _, h := range jqScanPkgs(pkgs, jqProd) {
		t.Errorf("#1692 jq error text stored: %s", h)
	}
}

// skipDetailReads reports every log-call argument that reads the field `detail`
// of a struct type named skipReason.
func skipDetailReads(loaded []*packages.Package) []string {
	var hits []string
	for _, p := range loaded {
		for _, f := range p.Syntax {
			fname := p.Fset.Position(f.Pos()).Filename
			if strings.HasSuffix(fname, "_test.go") || devToolFile(fname) {
				continue
			}
			ast.Inspect(f, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				for _, a := range sinkArgs(call) {
					ast.Inspect(a, func(m ast.Node) bool {
						sel, ok := m.(*ast.SelectorExpr)
						if !ok || sel.Sel.Name != "detail" {
							return true
						}
						if tv := p.TypesInfo.TypeOf(sel.X); tv != nil {
							t := tv
							if ptr, isPtr := t.(*types.Pointer); isPtr {
								t = ptr.Elem()
							}
							if named, isNamed := t.(*types.Named); isNamed && named.Obj().Name() == "skipReason" {
								pos := p.Fset.Position(sel.Pos())
								hits = append(hits, fmt.Sprintf("%s/%s:%d: %s is logged: it holds a jq error's text; log sr.logText() (#1692)",
									filepath.Base(filepath.Dir(pos.Filename)), filepath.Base(pos.Filename), pos.Line, types.ExprString(sel)))
							}
						}
						return true
					})
				}
				return true
			})
		}
	}
	sort.Strings(hits)
	return hits
}

func TestS1692_SkipDetailIsNeverLogged(t *testing.T) {
	if testing.Short() {
		t.Skip("type-checks the whole module")
	}
	pkgs := loadPackages(t, filepath.Join("..", ".."))
	if len(pkgs) < 20 {
		t.Fatalf("NON-VACUITY: only %d packages loaded", len(pkgs))
	}
	found := false
	for _, p := range pkgs {
		if strings.HasSuffix(p.PkgPath, "/internal/resolvers/restactions/api") && p.Types.Scope().Lookup("skipReason") != nil {
			found = true
		}
	}
	if !found {
		t.Fatal("NON-VACUITY: api.skipReason not found: the check watches a type that moved")
	}
	for _, h := range skipDetailReads(pkgs) {
		t.Errorf("#1692 %s", h)
	}
}

// TestS1692_ScansDetectEveryShape is the non-vacuity arm over a throwaway
// module: each leaking shape reported, each clean shape not.
func TestS1692_ScansDetectEveryShape(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "fixture")
	for _, d := range []string{"", "jq", "redact"} {
		if err := os.MkdirAll(filepath.Join(dir, d), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	files := map[string]string{
		"go.mod":           "module fixture\n\ngo 1.22\n",
		"redact/redact.go": "package redact\nfunc Err(err error) string { return \"x\" }\n",
		"jq/jq.go": `package jq
func Eval(q string) (string, error) { return "", nil }
func IsRefused(err error) bool { return false }
`,
		"f.go": `package fixture

import (
	"fmt"
	"log/slog"

	"fixture/jq"
	"fixture/redact"
)

type skipReason struct {
	class  string
	detail string
}

func other() (string, error) { return "", nil }

func Keyed() skipReason {
	_, err := jq.Eval("q")
	return skipReason{class: "c", detail: "errored: " + err.Error()} // LEAK
}

func Positional() skipReason {
	_, err := jq.Eval("q")
	return skipReason{"c", err.Error()} // LEAK
}

func ViaLocal() skipReason {
	_, err := jq.Eval("q")
	m := fmt.Sprintf("x: %v", err)
	return skipReason{class: "c", detail: m} // LEAK
}

func Assign() skipReason {
	var s skipReason
	_, err := jq.Eval("q")
	s.detail = err.Error() // LEAK
	return s
}

func describe() string {
	_, err := jq.Eval("q")
	return "failed: " + err.Error() // LEAK
}

func Clean(l *slog.Logger) (skipReason, string) {
	_, err := jq.Eval("q")
	_, oerr := other()
	if err != nil && jq.IsRefused(err) {
		return skipReason{class: "c", detail: err.Error()}, ""
	}
	l.Debug("x", "ok", oerr.Error())
	return skipReason{class: "c", detail: oerr.Error()}, redact.Err(err)
}

func Logs(l *slog.Logger, sr skipReason) {
	l.Debug("a", "reason", sr.detail) // DETAIL
	l.Debug("b", "reason", sr.class)
}
`,
	}
	for name, body := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	cfg := jqCfg{
		pkgs:   map[string]bool{"fixture/jq": true},
		funcs:  map[string]bool{},
		exempt: map[string]bool{"IsRefused": true},
		allow:  map[string]string{},
		clean:  map[string]bool{"fixture/redact": true},
	}
	pkgs := loadPackages(t, dir)
	src := files["f.go"]
	check := func(name, marker string, hits []string) {
		want := map[int]bool{}
		for i, l := range strings.Split(src, "\n") {
			if strings.Contains(l, "// "+marker) {
				want[i+1] = true
			}
		}
		if len(want) == 0 {
			t.Fatalf("%s: no %s markers in the fixture", name, marker)
		}
		got := map[int]bool{}
		for _, h := range hits {
			var ln int
			if _, err := fmt.Sscanf(h[strings.Index(h, ".go:")+4:], "%d", &ln); err != nil {
				t.Fatalf("unparsable hit %q", h)
			}
			got[ln] = true
			if !want[ln] {
				t.Errorf("%s: clean shape flagged: %s", name, h)
			}
		}
		for ln := range want {
			if !got[ln] {
				t.Errorf("%s: RED shape not detected at fixture line %d", name, ln)
			}
		}
	}
	check("jq scan", "LEAK", jqScanPkgs(pkgs, cfg))
	check("detail scan", "DETAIL", skipDetailReads(pkgs))
}

// isErrT is isErrorType for a type that may be absent (an unresolved expression).
func isErrT(t types.Type) bool { return t != nil && isErrorType(t) }
