package redact

// log_guard_upstream_test.go is the TYPED upstream-text half of the log guard
// (#1684, follow-up of #1682/#1683). The syntactic half (log_guard_test.go,
// upstreamTextExpr) flags a literal `.Message` selector only. This half follows
// the VALUE with go/types, so an alias (`m := rt.Message; slog.String("e", m)`),
// `err.Error()` and `slog.Any("err", err)` of an apiserver error are caught too.
//
// What an upstream value is (an apiserver, conversion-webhook or aggregated-API
// answer can carry free text naming the requesting user in shapes no pattern
// lists, so the text never reaches a log attribute or a span):
//
//   - an expression whose static type is *apierrors.StatusError, metav1.Status
//     or plumbing's response.Status (any pointer/slice of them);
//   - the .Message field of such a value (however reached, incl. Status().Message);
//   - err.Error() / fmt.Errorf / errors.* / a string concatenation / a
//     conversion built from an upstream value;
//   - a local assigned from an upstream expression (flow-insensitive, per
//     declaration, to a fixpoint), which is the alias case;
//   - an error returned by a call into the apiserver client path (every
//     function or method declared under k8s.io/client-go/ or snowplow's
//     internal/dynamic, whose Get/List/... return the apiserver's StatusError
//     as a plain error), and an error PARAMETER of a function whose signature
//     also takes a client-go type (the reflector watch-error handler).
//
// An upstream value is clean only inside a call into this package (redact.*):
// UpstreamText/ServiceAccountsAttr (digest, positive extraction) or Err/ErrorText
// (a snowplow-own error, scrubbed).
//
// WHAT IT DOES NOT CATCH, said plainly: taint does not cross a function
// boundary. An error that a snowplow helper returns after wrapping an apiserver
// error (fmt.Errorf("...%w", err) in function A, logged by its caller B) is a
// plain `error` to B and is not flagged; the same for a struct field or a
// channel/map element holding such an error, and for files behind a build tag
// (the load uses the default build context). Those are covered by the review
// rule and by the per-site tests, not by this scan.

import (
	"fmt"
	"go/ast"
	"go/token"
	"go/types"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"golang.org/x/tools/go/packages"
)

type upstreamCfg struct {
	typeNames   map[string]bool // "pkgpath.TypeName" of an upstream Status carrier
	srcPrefixes []string        // functions declared under these paths return apiserver errors
	paramTypes  []string        // an error param beside a param of a type under these paths is an apiserver error
	cleanPkgs   map[string]bool // calls into these packages are redaction helpers
}

var upstreamProd = upstreamCfg{
	typeNames: map[string]bool{
		"k8s.io/apimachinery/pkg/api/errors.StatusError":              true,
		"k8s.io/apimachinery/pkg/apis/meta/v1.Status":                 true,
		"github.com/krateo-platformops/plumbing/http/response.Status": true,
	},
	srcPrefixes: []string{"k8s.io/client-go/dynamic", "k8s.io/client-go/kubernetes/", "github.com/krateo-platformops/snowplow/internal/dynamic"},
	paramTypes:  []string{"k8s.io/client-go/tools/cache"},
	cleanPkgs:   map[string]bool{"github.com/krateo-platformops/snowplow/internal/redact": true},
}

func (c upstreamCfg) upstreamType(t types.Type) bool {
	for t != nil {
		switch u := t.(type) {
		case *types.Pointer:
			t = u.Elem()
		case *types.Slice:
			t = u.Elem()
		case *types.Array:
			t = u.Elem()
		case *types.Named:
			o := u.Obj()
			return o.Pkg() != nil && c.typeNames[o.Pkg().Path()+"."+o.Name()]
		default:
			return false
		}
	}
	return false
}

func hasPrefixIn(path string, prefixes []string) bool {
	for _, p := range prefixes {
		if strings.HasPrefix(path, p) {
			return true
		}
	}
	return false
}

func (c upstreamCfg) fromSrcPkg(path string) bool { return hasPrefixIn(path, c.srcPrefixes) }

// asgn is one assignment to a local: from pos on, the local holds upstream text or not.
type asgn struct {
	pos token.Pos
	bad bool
}

type upstreamScan struct {
	c    upstreamCfg
	info *types.Info
	asg  map[types.Object][]asgn // assignments of each local, in source order
}

func (s *upstreamScan) callee(call *ast.CallExpr) *types.Func {
	var id *ast.Ident
	switch f := call.Fun.(type) {
	case *ast.Ident:
		id = f
	case *ast.SelectorExpr:
		id = f.Sel
	case *ast.IndexExpr:
		return s.callee(&ast.CallExpr{Fun: f.X})
	}
	if id == nil {
		return nil
	}
	fn, _ := s.info.Uses[id].(*types.Func)
	return fn
}

// srcCall reports a call into the apiserver client path.
func (s *upstreamScan) srcCall(e ast.Expr) bool {
	call, ok := ast.Unparen(e).(*ast.CallExpr)
	if !ok {
		return false
	}
	fn := s.callee(call)
	return fn != nil && fn.Pkg() != nil && s.c.fromSrcPkg(fn.Pkg().Path()) && upstreamVerbs[fn.Name()]
}

// upstreamVerbs are the apiserver round trips: an error these return is the
// apiserver's (or a conversion webhook's, or an aggregated API's) StatusError.
// Client construction, discovery set-up and credential lookup are not in it.
var upstreamVerbs = map[string]bool{
	"Get": true, "List": true, "ListObjects": true, "Create": true, "Update": true,
	"UpdateStatus": true, "Delete": true, "DeleteCollection": true, "Patch": true,
	"Watch": true, "Apply": true,
}

// holdsAt reports whether local o holds upstream text at pos: its last
// assignment before pos did. Source order approximates control flow (a local
// reused after a clean assignment is clean again), which a flow-insensitive set
// cannot do and which would flag every reused err.
func (s *upstreamScan) holdsAt(o types.Object, pos token.Pos) bool {
	bad := false
	for _, a := range s.asg[o] {
		if a.pos > pos {
			break
		}
		bad = a.bad
	}
	return bad
}

// tainted reports whether e carries upstream text, outside a redact.* call.
func (s *upstreamScan) tainted(e ast.Expr) bool {
	e = ast.Unparen(e)
	if tv, ok := s.info.Types[e]; ok && tv.Type != nil && s.c.upstreamType(tv.Type) {
		return true
	}
	switch v := e.(type) {
	case *ast.Ident:
		return s.holdsAt(s.info.ObjectOf(v), v.Pos())
	case *ast.SelectorExpr:
		return v.Sel.Name == "Message" && s.tainted(v.X)
	case *ast.StarExpr:
		return s.tainted(v.X)
	case *ast.UnaryExpr:
		return s.tainted(v.X)
	case *ast.BinaryExpr:
		return s.tainted(v.X) || s.tainted(v.Y)
	case *ast.CallExpr:
		fn := s.callee(v)
		if fn != nil && fn.Pkg() != nil && s.c.cleanPkgs[fn.Pkg().Path()] {
			return false
		}
		if sel, ok := v.Fun.(*ast.SelectorExpr); ok && sel.Sel.Name == "Error" && len(v.Args) == 0 && s.tainted(sel.X) {
			return true
		}
		// a conversion, or a stdlib text combinator, passes its arguments' text on
		passes := fn == nil // a conversion has no callee
		if fn != nil && fn.Pkg() != nil {
			switch fn.Pkg().Path() {
			case "fmt", "errors", "strings", "strconv":
				passes = true
			}
		}
		if passes {
			for _, a := range v.Args {
				if s.tainted(a) {
					return true
				}
			}
		}
	}
	return false
}

func (s *upstreamScan) record(id *ast.Ident, at token.Pos, bad bool) {
	if o := s.info.ObjectOf(id); o != nil && id.Name != "_" {
		s.asg[o] = append(s.asg[o], asgn{pos: at, bad: bad})
	}
}

// collect records, in source order, each local's assignments: from an upstream
// expression, from an apiserver round trip (error results), and the error
// parameters that sit beside a client-go parameter.
func (s *upstreamScan) collect(root ast.Node) {
	ast.Inspect(root, func(n ast.Node) bool {
		var ft *ast.FuncType
		switch f := n.(type) {
		case *ast.FuncDecl:
			ft = f.Type
		case *ast.FuncLit:
			ft = f.Type
		case *ast.AssignStmt:
			for i, l := range f.Lhs {
				id, ok := l.(*ast.Ident)
				if !ok {
					continue
				}
				rhs := f.Rhs[0]
				if len(f.Lhs) == len(f.Rhs) {
					rhs = f.Rhs[i]
				}
				s.record(id, f.End(), s.tainted(rhs) || (s.srcCall(rhs) && isErrorObj(s.info.ObjectOf(id))))
			}
		case *ast.ValueSpec:
			for i, id := range f.Names {
				if len(f.Values) == 0 {
					continue
				}
				rhs := f.Values[0]
				if len(f.Names) == len(f.Values) {
					rhs = f.Values[i]
				}
				s.record(id, f.End(), s.tainted(rhs) || (s.srcCall(rhs) && isErrorObj(s.info.ObjectOf(id))))
			}
		}
		if ft == nil || ft.Params == nil {
			return true
		}
		src := false
		for _, p := range ft.Params.List {
			if tv, ok := s.info.Types[p.Type]; ok && s.typeFromSrc(tv.Type) {
				src = true
			}
		}
		if !src {
			return true
		}
		for _, p := range ft.Params.List {
			if tv, ok := s.info.Types[p.Type]; ok && isErrorType(tv.Type) {
				for _, id := range p.Names {
					s.record(id, ft.Pos(), true)
				}
			}
		}
		return true
	})
}

func isErrorObj(o types.Object) bool { return o != nil && isErrorType(o.Type()) }

func (s *upstreamScan) typeFromSrc(t types.Type) bool {
	for t != nil {
		switch u := t.(type) {
		case *types.Pointer:
			t = u.Elem()
		case *types.Named:
			return u.Obj().Pkg() != nil && hasPrefixIn(u.Obj().Pkg().Path(), s.c.paramTypes)
		default:
			return false
		}
	}
	return false
}

// sinkArgs are the expressions a call renders to a log line or a span: every
// argument of a slog constructor, a log method (message included), a print sink.
func sinkArgs(c *ast.CallExpr) []ast.Expr {
	pkg, name := calleeName(c.Fun)
	if pkg == "slog" && (slogAttrCtors[name] || slogValueCtors[name]) {
		return c.Args
	}
	if first, ok := printSinks[pkg+"."+name]; ok {
		return c.Args[min(first, len(c.Args)):]
	}
	if _, isSel := c.Fun.(*ast.SelectorExpr); isSel {
		if msgIdx, ok := logMethods[name]; ok {
			return c.Args[min(max(msgIdx, 0), len(c.Args)):]
		}
	}
	return nil
}

// upstreamScanPkgs reports every logged argument of a production file that
// carries upstream text outside a redact.* helper.
func upstreamScanPkgs(pkgs []*packages.Package, cfg upstreamCfg) []string {
	var hits []string
	for _, p := range pkgs {
		for _, f := range p.Syntax {
			fname := p.Fset.Position(f.Pos()).Filename
			if strings.HasSuffix(fname, "_test.go") {
				continue
			}
			for _, d := range f.Decls {
				s := &upstreamScan{c: cfg, info: p.TypesInfo, asg: map[types.Object][]asgn{}}
				s.collect(d)
				ast.Inspect(d, func(n ast.Node) bool {
					c, ok := n.(*ast.CallExpr)
					if !ok {
						return true
					}
					if fn := s.callee(c); fn != nil && fn.Pkg() != nil && cfg.cleanPkgs[fn.Pkg().Path()] {
						return false // redact.*(...): its arguments are the helper's input
					}
					for _, a := range sinkArgs(c) {
						if tv, ok := p.TypesInfo.Types[a]; ok && tv.Type != nil && isSlogType(tv.Type) {
							continue // an Attr/Value: its own constructor call is checked
						}
						if s.tainted(a) {
							pos := p.Fset.Position(a.Pos())
							hits = append(hits, fmt.Sprintf("%s/%s:%d: logged %s carries upstream error/Status text — log status, reason, "+
								"redact.UpstreamText and redact.ServiceAccountsAttr (or redact.Err for a snowplow-own error)",
								filepath.Base(filepath.Dir(pos.Filename)), filepath.Base(pos.Filename), pos.Line, types.ExprString(a)))
						}
					}
					return true
				})
			}
		}
	}
	sort.Strings(hits)
	return hits
}

func TestS453_NoLoggedValueIsUpstreamStatusText(t *testing.T) {
	if testing.Short() {
		t.Skip("type-checks the whole module")
	}
	pkgs := loadPackages(t, filepath.Join("..", ".."))
	if len(pkgs) < 20 {
		t.Fatalf("NON-VACUITY: only %d packages loaded", len(pkgs))
	}
	for _, h := range upstreamScanPkgs(pkgs, upstreamProd) {
		t.Errorf("#1684 upstream text on a log line: %s", h)
	}
}

// TestS453_UpstreamScanDetectsEveryShape is the non-vacuity arm over a throwaway
// module with stand-ins for the apiserver types: each leaking shape reported,
// each clean shape not.
func TestS453_UpstreamScanDetectsEveryShape(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "fixture")
	for _, d := range []string{"", "api", "client", "redact"} {
		if err := os.MkdirAll(filepath.Join(dir, d), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	files := map[string]string{
		"go.mod": "module fixture\n\ngo 1.22\n",
		"api/api.go": `package api
type Status struct{ Message string; Code int; Reason string }
type StatusError struct{ ErrStatus Status }
func (e *StatusError) Error() string { return e.ErrStatus.Message }
func (e *StatusError) Status() Status { return e.ErrStatus }
`,
		"client/client.go": `package client
type Reflector struct{}
func Get(name string) (string, error) { return name, nil }
`,
		"redact/redact.go": `package redact
import "log/slog"
func UpstreamText(s string) slog.Attr { return slog.String("msg_sha256", s[:1]) }
func Err(err error) string { return "x" }
func ServiceAccountsAttr(s string) slog.Attr { return slog.Attr{} }
`,
		"f.go": `package fixture

import (
	"errors"
	"fmt"
	"log/slog"

	"fixture/api"
	"fixture/client"
	"fixture/redact"
)

func F(l *slog.Logger, rt api.Status, se *api.StatusError, own error) {
	slog.Error("a", slog.String("err", rt.Message)) // LEAK
	m := rt.Message
	slog.Error("b", slog.String("err", m)) // LEAK
	slog.Error("c", slog.String("err", se.Error())) // LEAK
	slog.Error("d", slog.Any("err", se)) // LEAK
	slog.Error("e", slog.String("err", se.Status().Message)) // LEAK
	_, err := client.Get("x")
	slog.Error("f", slog.Any("err", err)) // LEAK
	l.Error("g", "err", err.Error()) // LEAK
	wrapped := fmt.Errorf("get: %w", err)
	l.Error("h", "err", wrapped) // LEAK
	n := m + "!"
	slog.Error("i", slog.String("e", n)) // LEAK
	slog.Error("j: "+m, slog.Int("code", rt.Code)) // LEAK
	h := func(r *client.Reflector, e error) {
		slog.Warn("k", slog.Any("err", e)) // LEAK
	}
	_ = h
	slog.Error("l", redact.UpstreamText(rt.Message), slog.Int("status", rt.Code), slog.String("reason", rt.Reason)) // CLEAN
	slog.Error("m", slog.String("err", redact.Err(err)), redact.ServiceAccountsAttr(rt.Message)) // CLEAN
	slog.Error("n", slog.Any("err", own), slog.String("e", errors.New("x").Error())) // CLEAN
	slog.Error("o", slog.Int("code", rt.Code), slog.String("reason", se.Status().Reason)) // CLEAN
	own2 := errors.New("dial")
	slog.Error("p", slog.Any("err", own2)) // CLEAN
}
`,
	}
	for name, body := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	cfg := upstreamCfg{
		typeNames:   map[string]bool{"fixture/api.StatusError": true, "fixture/api.Status": true},
		srcPrefixes: []string{"fixture/client"},
		paramTypes:  []string{"fixture/client"},
		cleanPkgs:   map[string]bool{"fixture/redact": true},
	}
	hits := upstreamScanPkgs(loadPackages(t, dir), cfg)
	src := files["f.go"]
	want := map[int]bool{}
	for i, l := range strings.Split(src, "\n") {
		if strings.Contains(l, "// LEAK") {
			want[i+1] = true
		}
	}
	if len(want) != 11 {
		t.Fatalf("fixture has %d LEAK markers, want 11", len(want))
	}
	got := map[int]bool{}
	for _, h := range hits {
		var ln int
		if _, err := fmt.Sscanf(h[strings.Index(h, ".go:")+4:], "%d", &ln); err != nil {
			t.Fatalf("unparsable hit %q", h)
		}
		got[ln] = true
		if !want[ln] {
			t.Errorf("clean shape flagged: %s", h)
		}
	}
	for ln := range want {
		if !got[ln] {
			t.Errorf("RED shape not detected at fixture line %d: %s", ln, strings.TrimSpace(strings.Split(src, "\n")[ln-1]))
		}
	}
}
