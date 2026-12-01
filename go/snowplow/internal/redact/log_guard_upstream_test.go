package redact

// log_guard_upstream_test.go is the upstream-text half of the log guard
// (#1684, #1686): no error value reaches a log attribute, a key/value pair, a
// slog.Value, a log message or a print sink except through a redact.* helper.
//
// WHY A RULE ON THE TYPE, NOT A TAINT. An apiserver, conversion-webhook or
// aggregated-API answer carries free text that can name the requesting user in
// a shape no pattern lists. Such an error reaches a log line through any
// number of snowplow helpers, func values, method values, struct fields and
// channels. #1685 followed the value with go/types, #1688's first cut followed
// it across functions to a fixpoint, and the reviewer still found two
// production paths through func values (resolveApiRefFn, the refresher's
// handler table). Precision-based taint keeps leaking at the call shapes it
// cannot resolve, so the rule is on the TYPE of the value, which no call shape
// can hide:
//
//	every expression whose static type is an error (or is, or points to, or
//	holds as a field, a type implementing error), every .Error() of one, every
//	apiserver Status carrier (*apierrors.StatusError, metav1.Status,
//	response.Status) and its .Message, and every string built from one by
//	fmt/errors/strings/strconv or a conversion, or assigned to a local that is
//	then logged, MUST be wrapped in a call into internal/redact:
//	redact.UpstreamErr(err) for an error (a Status in the chain is logged
//	as status, reason, digest and service accounts, anything else as its
//	scrubbed text), redact.UpstreamStatus for a code/reason/message triple,
//	redact.Err for a string form.
//
// THE CONVENTION: redact.UpstreamErr(err) is the attribute of an error
// on a log line. redact.Err (a scrubbed string) stays where it already is; it
// satisfies the guard and prints the same text for a non-Status error.
//
// ALLOWLIST: none today. upstreamProd.allow names, with a reason each, a
// snowplow-only sentinel variable or error type that may be logged raw.
//
// PRECISION, said plainly. The rule is an over-approximation by design: it
// flags a snowplow-own error as well (its remedy is the same one-token change,
// and UpstreamErr prints its text unchanged). It does not see a value whose
// static type is an interface other than error (a bare `any`), a string that a
// snowplow helper builds from an error and returns (describe(err) string), a
// package-level variable's or a channel element's contents, or files behind a
// build tag (the load uses the default build context). Those stay with the
// review rule and the per-site tests.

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
	typeNames map[string]bool   // "pkgpath.TypeName" of an upstream Status carrier
	cleanPkgs map[string]bool   // calls into these packages are redaction helpers
	allow     map[string]string // "pkgpath.Name" of a snowplow-only error var or type -> why it is safe raw
}

var upstreamProd = upstreamCfg{
	typeNames: map[string]bool{
		"k8s.io/apimachinery/pkg/api/errors.StatusError":              true,
		"k8s.io/apimachinery/pkg/apis/meta/v1.Status":                 true,
		"github.com/krateo-platformops/plumbing/http/response.Status": true,
	},
	cleanPkgs: map[string]bool{"github.com/krateo-platformops/snowplow/internal/redact": true},
	allow:     map[string]string{},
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

// errorish reports whether t is an error, or holds one (a pointer or slice of
// it, a map value, a struct field, to depth 2).
func errorish(t types.Type, depth int) bool {
	if t == nil || depth > 2 {
		return false
	}
	errIface, _ := types.Universe.Lookup("error").Type().Underlying().(*types.Interface)
	if types.Implements(t, errIface) {
		return true
	}
	if _, isIface := t.Underlying().(*types.Interface); !isIface && types.Implements(types.NewPointer(t), errIface) {
		return true
	}
	switch u := t.Underlying().(type) {
	case *types.Pointer:
		return errorish(u.Elem(), depth+1)
	case *types.Slice:
		return errorish(u.Elem(), depth+1)
	case *types.Array:
		return errorish(u.Elem(), depth+1)
	case *types.Map:
		return errorish(u.Elem(), depth+1)
	case *types.Struct:
		for i := 0; i < u.NumFields(); i++ {
			if errorish(u.Field(i).Type(), depth+1) {
				return true
			}
		}
	}
	return false
}

// asgn is one assignment to a local: from pos on, the local holds error text or not.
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

// holdsAt reports whether local o holds error text at pos: its last
// assignment before pos did. Source order approximates control flow (a local
// reused after a clean assignment is clean again), which a flow-insensitive set
// cannot do and which would flag every reused string.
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

// allowed reports whether e names an allowlisted snowplow-only sentinel
// variable or a value of an allowlisted error type.
func (s *upstreamScan) allowed(e ast.Expr) bool {
	if len(s.c.allow) == 0 {
		return false
	}
	var obj types.Object
	switch v := e.(type) {
	case *ast.Ident:
		obj = s.info.ObjectOf(v)
	case *ast.SelectorExpr:
		obj = s.info.ObjectOf(v.Sel)
	}
	if o, ok := obj.(*types.Var); ok && o.Pkg() != nil && o.Parent() == o.Pkg().Scope() && s.c.allow[o.Pkg().Path()+"."+o.Name()] != "" {
		return true
	}
	if tv, ok := s.info.Types[e]; ok && tv.Type != nil {
		t := tv.Type
		if p, isPtr := t.(*types.Pointer); isPtr {
			t = p.Elem()
		}
		if n, ok := t.(*types.Named); ok && n.Obj().Pkg() != nil && s.c.allow[n.Obj().Pkg().Path()+"."+n.Obj().Name()] != "" {
			return true
		}
	}
	return false
}

// tainted reports whether e carries an error's text, outside a redact.* call.
func (s *upstreamScan) tainted(e ast.Expr) bool {
	e = ast.Unparen(e)
	if tv, ok := s.info.Types[e]; ok && tv.Type != nil && (s.c.upstreamType(tv.Type) || errorish(tv.Type, 0)) {
		if s.allowed(e) {
			return false
		}
		if call, isCall := e.(*ast.CallExpr); isCall {
			if fn := s.callee(call); fn != nil && fn.Pkg() != nil && s.c.cleanPkgs[fn.Pkg().Path()] {
				return false
			}
		}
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
		return v.Op == token.ADD && (s.tainted(v.X) || s.tainted(v.Y)) // a comparison or logical operator yields a bool
	case *ast.CallExpr:
		fn := s.callee(v)
		if fn != nil && fn.Pkg() != nil && s.c.cleanPkgs[fn.Pkg().Path()] {
			return false
		}
		if sel, ok := v.Fun.(*ast.SelectorExpr); ok && sel.Sel.Name == "Error" && len(v.Args) == 0 && s.taintedRecv(sel.X) {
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

// taintedRecv is tainted for the receiver of .Error(): an error-typed receiver
// is flagged unless it is an allowlisted sentinel.
func (s *upstreamScan) taintedRecv(x ast.Expr) bool {
	x = ast.Unparen(x)
	if s.allowed(x) {
		return false
	}
	if call, isCall := x.(*ast.CallExpr); isCall {
		if fn := s.callee(call); fn != nil && fn.Pkg() != nil && s.c.cleanPkgs[fn.Pkg().Path()] {
			return false // redact.ErrorURL(err).Error(): the helper's scrubbed error
		}
	}
	if tv, ok := s.info.Types[x]; ok && tv.Type != nil && (s.c.upstreamType(tv.Type) || errorish(tv.Type, 0)) {
		return true
	}
	return s.tainted(x)
}

func (s *upstreamScan) record(id *ast.Ident, at token.Pos, bad bool) {
	if o := s.info.ObjectOf(id); o != nil && id.Name != "_" {
		s.asg[o] = append(s.asg[o], asgn{pos: at, bad: bad})
	}
}

// collect records, in source order, each local's assignments from an error
// expression: the alias case (m := err.Error(); log(m)).
func (s *upstreamScan) collect(root ast.Node) {
	ast.Inspect(root, func(n ast.Node) bool {
		switch f := n.(type) {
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
				s.record(id, f.End(), s.tainted(rhs))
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
				s.record(id, f.End(), s.tainted(rhs))
			}
		}
		return true
	})
}

// devToolFile: build-time tools and test support print diagnostics to stderr;
// they are not part of the served binary and log nothing a caller or an
// operator's log pipeline sees.
func devToolFile(path string) bool {
	return strings.Contains(path, "/scripts/") || strings.Contains(path, "/internal/testsupport/") || strings.Contains(path, "/e2e/")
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
	// StageErrorSink.Bump(stage, own): the sink's sample is logged later, so what
	// is recorded is what is logged (#1688). BumpErr/BumpStatus record through
	// redact and are not sinks.
	if sel, isSel := c.Fun.(*ast.SelectorExpr); isSel && sel.Sel.Name == "Bump" && len(c.Args) == 2 {
		return c.Args[1:]
	}
	// ownSample(text) is the resolver's wrapper of Bump for snowplow's own text.
	if id, isID := c.Fun.(*ast.Ident); isID && id.Name == "ownSample" && len(c.Args) == 1 {
		return c.Args
	}
	if _, isSel := c.Fun.(*ast.SelectorExpr); isSel {
		if msgIdx, ok := logMethods[name]; ok {
			return c.Args[min(max(msgIdx, 0), len(c.Args)):]
		}
	}
	return nil
}

// upstreamScanPkgs reports every logged argument of a production file that
// carries an error (or upstream Status text) outside a redact.* helper.
func upstreamScanPkgs(pkgs []*packages.Package, cfg upstreamCfg) []string {
	var hits []string
	for _, p := range pkgs {
		for _, f := range p.Syntax {
			fname := p.Fset.Position(f.Pos()).Filename
			if strings.HasSuffix(fname, "_test.go") || devToolFile(fname) {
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
					if fn := s.callee(c); fn != nil && fn.Pkg() != nil {
						if cfg.cleanPkgs[fn.Pkg().Path()] {
							return false // redact.*(...): its arguments are the helper's input
						}
						if fn.Pkg().Path() == "net/http" {
							return true // http.Error writes the caller's response, not a log line
						}
					}
					for _, a := range sinkArgs(c) {
						if tv, ok := p.TypesInfo.Types[a]; ok && tv.Type != nil && isSlogType(tv.Type) {
							continue // an Attr/Value: its own constructor call is checked
						}
						if s.tainted(a) {
							pos := p.Fset.Position(a.Pos())
							hits = append(hits, fmt.Sprintf("%s/%s:%d: logged %s is, or carries, an error: log it through redact.UpstreamErr(err) "+
								"(or redact.UpstreamStatus / redact.Err), never raw (#1684, #1686)",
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
		t.Errorf("#1686 raw error on a log line: %s", h)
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
func Get(name string) (string, error) { return name, nil }
`,
		"redact/redact.go": `package redact
import "log/slog"
func UpstreamErr(err error) slog.Attr { return slog.String("err", "x") }
func UpstreamStatus(code int, reason, msg string) slog.Attr { return slog.Group("err", slog.Int("status", code)) }
func Err(err error) string { return "x" }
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

// ErrOwn is the one allowlisted sentinel.
var ErrOwn = errors.New("own sentinel")

// a helper returning a wrapped apiserver error (the rbac.selfSubjectAccessReview shape)
func review() error {
	_, err := client.Get("ssar")
	return fmt.Errorf("%w: %w", ErrOwn, err)
}

type holder struct{ err error }

func (h *holder) Do() error { return h.err }

type wrapper struct {
	n   int
	err error
}

func sink(reason string, err error) {
	slog.Warn("s", slog.String("reason", reason), slog.Any("err", err)) // LEAK
}

type sinkT struct{}

func (s *sinkT) Bump(stage, own string)                     {}
func (s *sinkT) BumpErr(stage string, err error)            {}
func (s *sinkT) BumpStatus(stage string, c int, r, m string) {}

func ownSample(text string) func() { return func() {} }

func Sink(s *sinkT, rt api.Status, own error) {
	_ = ownSample(rt.Message)         // LEAK
	_ = ownSample("a fixed own text") // CLEAN
	s.Bump("a", rt.Message)         // LEAK
	s.Bump("b", own.Error())        // LEAK
	s.Bump("c", "a fixed own text") // CLEAN
	s.BumpErr("d", own)             // CLEAN
	s.BumpStatus("e", rt.Code, rt.Reason, rt.Message) // CLEAN
}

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
	h := func(e error) {
		slog.Warn("k", slog.Any("err", e)) // LEAK
	}
	_ = h
	// #1686 shapes: a helper's wrapped error, a func value, a method value, a field, a holder
	slog.Error("q1", slog.Any("err", review())) // LEAK
	fv := func() error { return review() }
	slog.Error("q2", slog.Any("err", fv())) // LEAK
	hh := &holder{}
	mv := hh.Do
	slog.Error("q3", slog.Any("err", mv())) // LEAK
	slog.Error("q4", slog.Any("err", hh.err)) // LEAK
	slog.Error("q5", slog.Any("w", wrapper{err: review()})) // LEAK
	slog.Error("q6", slog.Any("err", own)) // LEAK
	slog.Error("q7", slog.Any("err", errors.New("x"))) // LEAK
	slog.Error("q8", slog.String("e", fmt.Sprintf("%v", own))) // LEAK
	feedSink := func() { sink("r", review()) }
	_ = feedSink

	slog.Error("l", redact.UpstreamStatus(rt.Code, rt.Reason, rt.Message)) // CLEAN
	slog.Error("m", slog.String("err", redact.Err(err)), redact.UpstreamErr(own)) // CLEAN
	slog.Error("o", slog.Int("code", rt.Code), slog.String("reason", se.Status().Reason)) // CLEAN
	slog.Error("p", slog.Any("err", ErrOwn)) // CLEAN (allowlisted sentinel)
	slog.Error("r", slog.Bool("failed", err != nil && !errors.Is(err, ErrOwn))) // CLEAN
	slog.Error("s", redact.UpstreamErr(review())) // CLEAN
	slog.Error("t", slog.String("e", ErrOwn.Error())) // CLEAN (allowlisted sentinel)
}
`,
	}
	for name, body := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	cfg := upstreamCfg{
		typeNames: map[string]bool{"fixture/api.StatusError": true, "fixture/api.Status": true},
		cleanPkgs: map[string]bool{"fixture/redact": true},
		allow:     map[string]string{"fixture.ErrOwn": "a constant sentinel with no upstream text"},
	}
	hits := upstreamScanPkgs(loadPackages(t, dir), cfg)
	src := files["f.go"]
	want := map[int]bool{}
	for i, l := range strings.Split(src, "\n") {
		if strings.Contains(l, "// LEAK") {
			want[i+1] = true
		}
	}
	if len(want) != 23 {
		t.Fatalf("fixture has %d LEAK markers, want 23", len(want))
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
