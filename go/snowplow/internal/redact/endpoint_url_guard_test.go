package redact

// endpoint_url_guard_test.go — #503. No log site in this module may emit a
// URL-bearing endpoint field without routing it through redact.URL.
//
// THE DEFECT THIS PINS. 14 sites handed Endpoint.ServerURL straight to slog
// (internal/resolvers/restactions/api/resolve.go — 3 at Error, 1 at Warn, 9 at
// Debug — and endpoints_tls_233.go at Warn). Error and Warn are always on in
// production, so a ServerURL of the ordinary "https://user:pass@host/base"
// shape reached otel_logs in clear. #502 hardened endpointLogAttr until it
// refuses anything it cannot clean; none of these sites went through it.
//
// WHY THIS GUARD IS NOT A SPELLING MATCH. The #453 scan in log_guard_test.go is
// SYNTACTIC: it matches identity field names and identifier conventions in the
// source text. That is the #485/#500 bypass class — hoist the field into a
// local and the spelling is gone:
//
//	u := ep.ServerURL
//	slog.String("host", u)        // a spelling match sees only "u"
//
// So this guard is TYPE-driven on the ORIGIN of the value, not on how it is
// written:
//
//   - A leak is SEEDED from go/types: a selector whose *types.Selection is a
//     FieldVal naming a string field whose name ends in URL/URI, on any struct
//     type. The field is identified by its type object, so renaming the local,
//     the receiver or the import changes nothing. It is deliberately not pinned
//     to endpoints.Endpoint: a new URL field on any logged struct is covered
//     without anyone editing a list.
//
//   - Taint PROPAGATES to a fixed point over a single module-wide object map,
//     so the hoist above is caught, and so are the variants: a re-assignment, a
//     string concatenation, fmt.Sprintf, strings.TrimSuffix, url.Parse followed
//     by u.String() or u.Host, a struct field written in one function and logged
//     in another, and a helper function that RETURNS the field (the callee's
//     *types.Func object is itself tainted, so `slog.String("h", host(ep))`
//     fails too). Since #533 it also follows the field INTO a callee, by
//     binding a call ARGUMENT to the callee's PARAMETER object — so
//     `logHost(call.Endpoint.ServerURL)`, with the log site inside logHost,
//     fails as well. That is the same hoist as the one above, taken one step
//     further: out of the function rather than into a local.
//
//   - A sanitiser is recognised by its *types.Func OBJECT — package path plus
//     name — never by the source spelling. An import alias, a dot-import or a
//     rename cannot launder a value past it. (#502's own structural guard was
//     rewritten twice for exactly these evasions.)
//
//   - Only a value whose static type can CARRY text is flagged
//     (canRenderURLText): a bool or an int derived from a URL cannot leak it,
//     so `slog.Bool("self", parsedHostEqualsSelf(ep.ServerURL))` is clean.
//
// WHAT IT STILL DOES NOT SEE — stated rather than implied, because claiming
// more than was built is the failure #503 warns about:
//
//   - The RECEIVER of a method call is not bound to the receiver VARIABLE.
//     #533 added argument binding (see bindArgs) but deliberately stopped short
//     of the receiver, because tainting a receiver taints every field read off
//     it. `u.String()` on a tainted u is still caught — callTaint reads the
//     receiver EXPRESSION — so what is missing is only the shape where a method
//     logs an unrelated field of a receiver that was itself tainted wholesale.
//   - A call that SPREADS a multi-value call into a parameter list, f(g()),
//     binds only parameter index 0. No instance exists in this module.
//   - Taint is flow-INSENSITIVE. An object assigned a URL anywhere in the
//     module is tainted at every read of it, so a variable deliberately
//     overwritten with a clean value before being logged would be a false
//     positive. None exists today; the direction is the safe one.
//   - It is INTRA-module. A method on a dependency's type that returns a URL
//     field (none exists on endpoints.Endpoint today) is not followed.
//   - A func VALUE (a closure assigned to a variable, a method value passed as
//     a callback) is not followed — only a direct call of a named function.
//   - The SINK SET is an enumeration: logMethods, printSinks and urlAttrCtors.
//     Its package is resolved by object (so an aliased or dot-imported slog is
//     still seen), but a logging shape not in those tables is not a sink here.
//     It also scans PRODUCTION files only, in parity with the #453 typed half:
//     a _test.go leak is not a production leak.
//   - It proves nothing about what redact.URL itself returns. That is
//     internal/redact's own corpus arm (TestS499_URLNeverLeaksOverAShapeCorpus)
//     plus the behavioural arms in the api package
//     (TestS503_ResolveErrorLogNeverCarriesAServerURLPassword and
//     TestS503_UnparseableCAWarnNeverCarriesAServerURLPassword), which drive a
//     credential-bearing ServerURL through the real resolver and the real TLS
//     client builder. The same holds for redact.ErrorURL, added to the sanitiser
//     set by #523: url_error_test.go covers the function and
//     errortext_redaction_523_test.go (api) drives it through the real fetch.
//   - A URL that reaches a sink as a STRING FIELD of a struct is not followed:
//     propagatesURL stops at an arbitrary struct, so a URL written into one
//     function's struct field and logged out of it in another is invisible here.
//     That is not hypothetical — it is the #523 production path itself
//     (external_fetch.go folds a *url.Error into response.New, and resolve.go
//     logs the resulting Message), which is why #523 is fixed at its SOURCE and
//     not by this guard. Following a URL into and out of a dependency type's
//     field is the full taint pass #500 asks for.
//     TestS523_ErrorTextIsFollowedButAStructFieldIsNotYet pins it in the failing
//     direction. A green run of this file is therefore not a proof of
//     completeness for any fix, #523's included.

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

// urlSanitizers are the functions that make a URL-derived value fit to log,
// keyed "<package path>.<Func>" so the key is an identity, not a spelling.
//
// redact.URLOrigin is the one that renders: scheme, host and port, and
// URLUnparseable for anything it cannot clean. redact.URL is deliberately
// ABSENT: it keeps the path, and an endpoint's path can be its credential. The rest are
// one-way keyed digests (Digest and the labels built on it) — they cannot
// return their input, so a URL passed through one cannot leak either.
//
// redact.ErrorText is deliberately ABSENT. It rewrites the apiserver's
// `User "x"` and `"x-clientconfig"` patterns and nothing else (redact.go:129),
// so it does not remove a credential from a URL and must not be treated as if
// it did.
//
// redact.ErrorURL (#523) IS here, and it is the only member that is neither a
// renderer of a URL field nor a one-way digest: it returns error TEXT. It
// qualifies because its guarantee is structural — it finds each *net/url.Error
// in the chain by TYPE and re-renders it with URLOrigin(e.URL) in place of e.URL,
// so every URL it emits came out of URLOrigin, the member directly above. That guarantee
// is held up by its own arms in url_error_test.go, which is why registering it
// is a checked claim rather than a courtesy.
var urlSanitizers = map[string]bool{
	"github.com/krateo-platformops/snowplow/internal/redact.URLOrigin":   true,
	"github.com/krateo-platformops/snowplow/internal/redact.ErrorURL":    true,
	"github.com/krateo-platformops/snowplow/internal/redact.Digest":      true,
	"github.com/krateo-platformops/snowplow/internal/redact.User":        true,
	"github.com/krateo-platformops/snowplow/internal/redact.Prefixed":    true,
	"github.com/krateo-platformops/snowplow/internal/redact.KeyLabel":    true,
	"github.com/krateo-platformops/snowplow/internal/redact.ValueDigest": true,

	// A module helper that only ever returns redact.URLOrigin output.
	// TestS503_RegisteredHelpersReturnOnlySanitisedURLs checks every return
	// statement of each one, so registering a helper cannot smuggle a raw URL
	// through this set.
	"github.com/krateo-platformops/snowplow/internal/handlers.logServerURL": true,
}

// urlHelperSanitizers is the subset of urlSanitizers that is a MODULE function
// rather than one of this package's own primitives. Each is verified by
// TestS503_RegisteredHelpersReturnOnlySanitisedURLs.
var urlHelperSanitizers = map[string]bool{
	"github.com/krateo-platformops/snowplow/internal/handlers.logServerURL": true,
}

// urlFieldSuffixes name a struct field that holds a URL. A URL is the carrier
// #503 is about: credentials ride in its userinfo and its query.
var urlFieldSuffixes = []string{"URL", "Url", "URI", "Uri"}

// WHY THIS GUARD IS NOT SEEDED FROM "ANY Endpoint FIELD", which #503 suggests.
// It was built that way and then backed out, on evidence.
//
// Pinning plumbing's Endpoint by type identity (package path
// "github.com/krateo-platformops/plumbing/endpoints", name "Endpoint") and
// seeding from EVERY string field of it also drags in Token, Username,
// Password and the Aws* credentials. Run against the module, that produced
// five findings, all in internal/handlers/dispatchers/resolve_populate.go
// (:233 and :401/437/473/582), and NONE of them is a URL leak:
//
//	refreshUser := inputs.RepresentativeUsername
//	if saUser, ok := phase1SAUsername(saEP.Token); ok { refreshUser = saUser }
//
// refreshUser is a USERNAME extracted from a service-account JWT, not the
// token, and it reached its log sites through a redacting helper of #453's
// (#1192 took it off those lines). The findings were artefacts of this guard
// not sharing that registry.
//
// So the credential fields of an Endpoint are #453's territory: the syntactic
// scan's identitySelectors and the typed half's sensitiveFieldExact.
// Duplicating them here would rebuild #453 inside #503, and until it was
// duplicated this guard would tell a reader to "wrap it in redact.URL" for a
// bearer token — advice that is simply wrong.
//
// Checked while backing it out: NO site in the module logs a raw Endpoint
// credential field. The five findings above were the complete result, and all
// five were redacted or descriptive values.
//
// isURLBearingField reports whether f is a string struct field whose name says
// it holds a URL — on ANY struct, not only an Endpoint, so a URL field on a
// type this guard has never heard of is covered the day it is written.
//
// Driven off the *types.Var, so it is the field's identity that matches, not
// the text at the call site. The NAME is a heuristic and is admitted as one —
// see the note above on why the wider "any Endpoint field" seed was built,
// measured and then removed rather than kept.
func isURLBearingField(f *types.Var) bool {
	if f == nil || !f.IsField() {
		return false
	}
	b, ok := f.Type().Underlying().(*types.Basic)
	if !ok || b.Info()&types.IsString == 0 {
		return false
	}
	for _, s := range urlFieldSuffixes {
		if strings.HasSuffix(f.Name(), s) {
			return true
		}
	}
	return false
}

// canRenderURLText reports whether a value of type t can carry URL text into a
// record. A bool or a number computed FROM a URL cannot leak it, so those are
// not flagged; everything else (string, interface, pointer, struct, slice) is.
func canRenderURLText(t types.Type) bool {
	if t == nil {
		return true
	}
	if b, ok := t.Underlying().(*types.Basic); ok {
		return b.Info()&types.IsString != 0
	}
	return true
}

// isNetURL reports whether t is net/url.URL.
func isNetURL(t types.Type) bool {
	n, ok := t.(*types.Named)
	if !ok {
		return false
	}
	return n.Obj().Pkg() != nil && n.Obj().Pkg().Path() == "net/url" && n.Obj().Name() == "URL"
}

// propagatesURL draws THE BOUNDARY OF WHAT THIS GUARD CLAIMS, and it is the one
// decision in this file worth arguing with.
//
// Taint follows a URL through a value that still IS the URL: a string (or a
// named string type), a []byte or []string of them, and a net/url.URL — the
// shapes a transform like fmt.Sprintf, strings.TrimSuffix or url.Parse hands
// back. Those are the #503 class: the field, or the field restated.
//
// IT NOW ALSO FOLLOWS AN ERROR (#523). It used to stop there, on the ground that
// a URL inside an error is inside free TEXT and could not be cleaned without a
// regex. That ground is gone: redact.ErrorURL cleans it STRUCTURALLY — it finds
// each *net/url.Error in the chain by type and re-renders it through redact.URL
// — so an error carrying a URL now has a sanitiser and the guard can demand it.
// The shape that motivated the change was traced in production:
// httpFetchAllowingNonJSON (external_fetch.go) builds `uri` from
// Endpoint.ServerURL and, when url.Parse rejects it, returns
// response.New(500, err) — and url.Error.Error() renders its URL VERBATIM,
// credentials and all (probed: `parse "https://u:pa ss@host/...": net/url:
// invalid control character in URL`). resolve.go then logs that envelope's
// Message at Error level.
//
// MEASURED COST OF THE WIDENING, on the tree that shipped it: ZERO new hits over
// the whole module. That zero was checked at both extremes rather than trusted —
// planting `slog.Error("…", slog.Any("err", err))` on external_fetch.go's
// url.Parse branch made the module arm RED naming that line, and removing it
// made it green again. So the zero means "no production site logs a URL-bearing
// error today", not "the scan went blind".
//
// IT STILL STOPS AT AN ARBITRARY STRUCT, and that is exactly why the widening
// above does NOT by itself catch the #523 production path: that leak reaches the
// log site as response.Status.Message, a STRING FIELD of a struct the fetch
// returned, and following a URL into and out of a struct field of a dependency's
// type is the full taint pass #500 asks for. #523 is fixed at its source for
// that reason. TestS523_ErrorTextIsFollowedButAStructFieldIsNotYet pins both
// halves — the new coverage and the remaining gap — in the directions that fail.
func propagatesURL(t types.Type) bool {
	if t == nil {
		return false
	}
	// An error is a carrier of URL TEXT, and redact.ErrorURL is its sanitiser.
	// isErrorType (log_guard_test.go) matches the `error` interface and any
	// concrete type that implements it, so neither `err error` nor a bare
	// *url.Error slips past on spelling.
	if isErrorType(t) {
		return true
	}
	switch u := t.Underlying().(type) {
	case *types.Basic:
		return u.Info()&types.IsString != 0
	case *types.Slice:
		b, ok := u.Elem().Underlying().(*types.Basic)
		return ok && (b.Info()&types.IsString != 0 || b.Kind() == types.Uint8)
	case *types.Pointer:
		return isNetURL(u.Elem())
	case *types.Struct:
		return isNetURL(t)
	}
	return false
}

// urlAttrCtors are the slog constructors whose VALUE argument this guard reads.
// slog.String is the one the #503 sites used and the one loggedValues (the
// #453 typed half) deliberately ignores, because that half only looks for a
// struct logged whole and slog.String forces a string.
var urlAttrCtors = map[string]int{ // ctor -> number of args when the value is the last one
	"String": 2, "Any": 2, "StringValue": 1, "AnyValue": 1,
}

// loggedURLValues returns the argument expressions of c that a log or print
// sink renders as text (nil when c is not a sink).
//
// The sink's PACKAGE is resolved through go/types where it can be, so an alias
// or a dot-import of log/slog, fmt or log cannot hide a sink behind a different
// spelling — the same reasoning as isSanitizerCall. The name tables are then
// still consulted as a fallback, which is a UNION rather than a replacement:
// resolving strictly to log/slog would lose a module logger WRAPPER whose
// method is also called Debug/Warn/Error, and losing a sink is a false
// negative. So this accepts a sink if either route recognises it.
func (g *urlGuard) loggedURLValues(c *ast.CallExpr) []ast.Expr {
	pkg, name := calleeName(c.Fun)
	resolved := false
	if fn := g.funcObject(c); fn != nil && fn.Pkg() != nil {
		switch p := fn.Pkg().Path(); p {
		case "log/slog":
			pkg, name, resolved = "slog", fn.Name(), true
		case "fmt", "log":
			pkg, name, resolved = p, fn.Name(), true
		}
	}
	if pkg == "slog" {
		if want, ok := urlAttrCtors[name]; ok && len(c.Args) == want {
			return c.Args[want-1:]
		}
		if name == "Group" && len(c.Args) > 1 {
			return c.Args[1:]
		}
	}
	if first, ok := printSinks[pkg+"."+name]; ok {
		return c.Args[min(first, len(c.Args)):]
	}
	msgIdx, isLogMethod := logMethods[name]
	if !isLogMethod {
		return nil
	}
	// A resolved log/slog top-level function (a dot-import makes it a bare
	// Ident) is a sink whatever its syntactic shape; for the unresolved
	// fallback, keep the existing guard's requirement that it be a method
	// call, so a local function that merely happens to be named Log is not
	// mistaken for one.
	if _, isSel := c.Fun.(*ast.SelectorExpr); !isSel && !(resolved && pkg == "slog") {
		return nil
	}
	return c.Args[min(msgIdx+1, len(c.Args)):]
}

// urlGuard is the module-wide taint state. One map of *types.Object for the
// whole module: object identity is unique per declaration, so locals of
// different functions never collide, while a struct FIELD or a named FUNCTION
// is shared — which is what makes cross-function taint work.
type urlGuard struct {
	sanitizers map[string]bool
	taint      map[types.Object]string
	// fnTaint is per RESULT INDEX, not per function. Precision matters here:
	// httpFetchAllowingNonJSON returns (*response.Status, []byte, string,
	// error) and only results 0 and 3 carry the URL. Since #523, result 3 (the
	// error) propagates and result 0 (*response.Status) still does not —
	// propagatesURL stops at an arbitrary struct. Tainting the whole function
	// instead would taint `res` too and report a struct-field leak as if this
	// guard covered it, which it does not (that is #500).
	fnTaint map[*types.Func]map[int]string
	// lent are the tainted objects whose taint came only through a parameter of
	// their function (bindArgs). It is that call's, not the function's: what the
	// function returns of it is judged at each call by the arguments (callTaint), so
	// redact.Path of a stage's path is clean although redact.URL, which it calls, is
	// also handed an endpoint's URL. Only a local that is assigned by value is lent: a
	// write through a pointer, an index or a channel can outlive the call (mark).
	lent map[types.Object]bool
	// ownOnly makes taintedExpr pass over lent objects (ownTaint).
	ownOnly bool
	pkg     *packages.Package
}

// ownTaint calls f without the taint that is only lent.
func (g *urlGuard) ownTaint(f func()) {
	saved := g.ownOnly
	g.ownOnly = true
	defer func() { g.ownOnly = saved }()
	f()
}

// funcObject returns the *types.Func a call resolves to, by OBJECT. An import
// alias, a dot-import or a local rename all land on the same object, so none of
// them can launder a value past the sanitiser set.
func (g *urlGuard) funcObject(c *ast.CallExpr) *types.Func {
	var id *ast.Ident
	switch f := c.Fun.(type) {
	case *ast.Ident:
		id = f
	case *ast.SelectorExpr:
		id = f.Sel
	case *ast.IndexExpr: // a generic instantiation
		switch inner := f.X.(type) {
		case *ast.Ident:
			id = inner
		case *ast.SelectorExpr:
			id = inner.Sel
		}
	}
	if id == nil {
		return nil
	}
	fn, _ := g.pkg.TypesInfo.Uses[id].(*types.Func)
	return fn
}

func (g *urlGuard) isSanitizerCall(c *ast.CallExpr) bool {
	fn := g.funcObject(c)
	if fn == nil || fn.Pkg() == nil {
		return false
	}
	return g.sanitizers[fn.Pkg().Path()+"."+fn.Name()]
}

// objectOf resolves an identifier to its declared object (a use or a def).
func (g *urlGuard) objectOf(id *ast.Ident) types.Object {
	if o := g.pkg.TypesInfo.Uses[id]; o != nil {
		return o
	}
	return g.pkg.TypesInfo.Defs[id]
}

// fieldOf returns the struct field a selector reads, when it is one.
func (g *urlGuard) fieldOf(sel *ast.SelectorExpr) (*types.Var, types.Type) {
	s, ok := g.pkg.TypesInfo.Selections[sel]
	if !ok || s.Kind() != types.FieldVal {
		return nil, nil
	}
	v, _ := s.Obj().(*types.Var)
	return v, s.Recv()
}

// taintedExpr returns the originating field label when e carries a URL, "" when
// it does not. A sanitiser call stops the walk — that is the only way a tainted
// value becomes clean.
func (g *urlGuard) taintedExpr(e ast.Expr) string {
	switch v := e.(type) {
	case nil:
		return ""
	case *ast.ParenExpr:
		return g.taintedExpr(v.X)
	case *ast.Ident:
		if o := g.objectOf(v); o != nil && !(g.ownOnly && g.lent[o]) {
			return g.taint[o]
		}
	case *ast.SelectorExpr:
		if f, recv := g.fieldOf(v); f != nil {
			if isURLBearingField(f) {
				name := "a struct"
				if recv != nil {
					name = recv.String()
				}
				return name + "." + f.Name()
			}
			if l := g.taint[f]; l != "" {
				return l
			}
		}
		return g.taintedExpr(v.X)
	case *ast.StarExpr:
		return g.taintedExpr(v.X)
	case *ast.UnaryExpr:
		return g.taintedExpr(v.X)
	case *ast.BinaryExpr: // string concatenation
		if s := g.taintedExpr(v.X); s != "" {
			return s
		}
		return g.taintedExpr(v.Y)
	case *ast.IndexExpr:
		return g.taintedExpr(v.X)
	case *ast.SliceExpr:
		return g.taintedExpr(v.X)
	case *ast.TypeAssertExpr:
		return g.taintedExpr(v.X)
	case *ast.CallExpr:
		return g.callTaint(v)[0]
	case *ast.CompositeLit:
		for _, el := range v.Elts {
			if kv, ok := el.(*ast.KeyValueExpr); ok {
				if s := g.taintedExpr(kv.Value); s != "" {
					return s
				}
				continue
			}
			if s := g.taintedExpr(el); s != "" {
				return s
			}
		}
	case *ast.KeyValueExpr:
		return g.taintedExpr(v.Value)
	}
	return ""
}

// callTaint returns the taint of a call PER RESULT INDEX. A result is tainted
// when either:
//
//   - the callee is a module function whose body was traced returning a URL at
//     that index that was not handed in as an argument (this is what catches a
//     hoist behind a function boundary, `slog.String("host", hostOf(ep))`); or
//   - a tainted value was handed in — as an argument or as the receiver — and
//     the result's TYPE can still be the URL (propagatesURL). This covers
//     fmt.Sprintf, strings.TrimSuffix, url.Parse and anything else that
//     restates a URL, without having to enumerate them.
//
// A sanitiser call is clean at every index: that is the one cleansing step.
func (g *urlGuard) callTaint(v *ast.CallExpr) map[int]string {
	if g.isSanitizerCall(v) {
		return nil
	}
	rt := g.pkg.TypesInfo.Types[v].Type
	tup, isTuple := rt.(*types.Tuple)
	n := 1
	if isTuple {
		n = tup.Len()
	}
	resultAt := func(i int) types.Type {
		if isTuple {
			return tup.At(i).Type()
		}
		return rt
	}

	out := map[int]string{}
	if fn := g.funcObject(v); fn != nil {
		for i, l := range g.fnTaint[fn] {
			if i < n && l != "" && propagatesURL(resultAt(i)) {
				out[i] = l
			}
		}
	}

	in := ""
	if sel, ok := v.Fun.(*ast.SelectorExpr); ok {
		in = g.taintedExpr(sel.X) // a method on a tainted receiver: u.String()
	}
	if in == "" {
		for _, a := range v.Args {
			if s := g.taintedExpr(a); s != "" {
				in = s
				break
			}
		}
	}
	if in != "" {
		for i := 0; i < n; i++ {
			if out[i] == "" && propagatesURL(resultAt(i)) {
				out[i] = in
			}
		}
	}
	return out
}

// multiTaint returns the per-index taint of the single right-hand side of an
// n-target assignment (`u, err := url.Parse(...)`). A non-call right-hand side
// (a type assertion, a map index, a channel receive) taints every target.
func (g *urlGuard) multiTaint(rhs ast.Expr, n int) map[int]string {
	if call, ok := rhs.(*ast.CallExpr); ok {
		return g.callTaint(call)
	}
	out := map[int]string{}
	if l := g.taintedExpr(rhs); l != "" {
		for i := 0; i < n; i++ {
			out[i] = l
		}
	}
	return out
}

// mark taints the object an assignment target denotes: a local (an Ident) or a
// struct field (a Selector). Marking the FIELD object is what carries taint
// across functions. What is written through a pointer, into a map or a slice, or handed to
// append can be read after the call, so it is not lent, whatever lent says.
func (g *urlGuard) mark(lhs ast.Expr, label string, lent bool) bool {
	if label == "" {
		return false
	}
	var o types.Object
	switch v := lhs.(type) {
	case *ast.Ident:
		if v.Name == "_" {
			return false
		}
		o = g.objectOf(v)
		if o != nil {
			if _, ok := o.Type().Underlying().(*types.Slice); ok {
				return g.markObject(o, label, false) // list = append(list[:0], raw)
			}
		}
	case *ast.SelectorExpr:
		if f, _ := g.fieldOf(v); f != nil {
			o = f
		}
	case *ast.StarExpr:
		return g.mark(v.X, label, false)
	case *ast.IndexExpr:
		return g.mark(v.X, label, false)
	}
	return g.markObject(o, label, lent)
}

// markObject taints an object directly, for the edges that have no assignment
// target to walk — a call argument binding to its parameter. An object that is
// lent becomes its function's own when it is marked so, never the other way. A
// field and a package variable outlive the call, so they are never lent.
func (g *urlGuard) markObject(o types.Object, label string, lent bool) bool {
	if v, ok := o.(*types.Var); ok && (v.IsField() || v.Pkg() != nil && v.Parent() == v.Pkg().Scope()) {
		lent = false
	}
	if o == nil || label == "" || g.taint[o] != "" && (lent || !g.lent[o]) {
		return false
	}
	g.taint[o] = label
	g.lent[o] = lent
	return true
}

// move taints lhs with what rhs carries.
func (g *urlGuard) move(lhs, rhs ast.Expr) (changed bool) {
	g.ownTaint(func() { changed = g.mark(lhs, g.taintedExpr(rhs), false) })
	return g.mark(lhs, g.taintedExpr(rhs), true) || changed
}

// moveResults is move for the single right-hand side of several targets.
func (g *urlGuard) moveResults(lhs []ast.Expr, rhs ast.Expr) (changed bool) {
	from := func(lent bool) {
		for i, l := range g.multiTaint(rhs, len(lhs)) {
			changed = g.mark(lhs[i], l, lent) || changed
		}
	}
	g.ownTaint(func() { from(false) })
	from(true)
	return changed
}

// bindArgs is the ARGUMENT direction — #533.
//
// WHAT WAS MISSING. #526 bound taint across AssignStmt, ValueSpec, RangeStmt,
// SendStmt and ReturnStmt. Every one of those is a value moving INTO a name the
// scan can already see. A call argument is the one edge that moves a value into
// a name declared somewhere else, so a URL reaching a log site through a
// parameter was invisible:
//
//	func logHost(host string) { slog.Error("m", slog.String("host", host)) }
//	logHost(call.Endpoint.ServerURL)   // was NOT reported
//
// That is the #485/#500 hoist taken one step further — out of the function
// rather than into a local — and #533 proved it on the real tree, not on a
// fixture: an added always-on Error site of this shape left all four guards
// green.
//
// WHY THIS IS THE CHEAP VERSION, and the cost it was weighed against. The
// expensive, precise analysis is per-CALL-SITE: a parameter would be tainted
// only on the paths that reach it from a tainted argument, which needs a call
// graph and a context for each edge. This does none of that. A parameter is a
// *types.Var — one object per DECLARATION, exactly like the locals the guard
// already tracks — so binding is one map write into the SAME module-wide map,
// and the existing fixed point carries it transitively with no new machinery.
// It is flow-insensitive in precisely the way the rest of the guard already is,
// which keeps the whole file one mechanism rather than two.
//
// WHAT THAT COSTS, stated rather than hoped. If a helper is called once with a
// URL and elsewhere with something else, its parameter is tainted at EVERY log
// site that reads it. That is not a false positive in the sense that matters:
// that parameter CAN hold the URL at that site, and the fix — redact it — is
// correct for both callers. What the helper RETURNS of its parameter is another
// matter: that is judged at each call (urlGuard.lent). The genuine false positives
// are the ones the guard
// already has in the assignment direction: a parameter deliberately overwritten
// with a clean value before being logged, and a non-URL value derived from a
// URL-typed string (propagatesURL cannot tell "the host" from "the scheme").
// Measured over the real module while this was built: ZERO new hits, and the
// sanitised floor unchanged at 15.
//
// THREE DELIBERATE RESTRICTIONS, each one a cost the extension declined to pay:
//
//   - Only a parameter whose TYPE can still BE the URL is bound
//     (propagatesURL). Handing a struct that CONTAINS a URL to a function does
//     not taint the parameter: the URL field read inside the callee is SEEDED
//     directly and is reported on its own, while tainting the struct would
//     taint every unrelated field read off it. Measured, not assumed — remove
//     this restriction and the carrier shape in
//     TestS533_GuardFollowsTheURLIntoACalleesPARAMETER reports c.Name, a field
//     that holds no URL, as carrying one.
//
//     Note what this restriction is NOT. It is not what keeps the #503
//     back-out from returning; that is kept by the SEED, which binding does not
//     widen at all. Token, Username and Password are still #453's territory
//     either way, and this guard still never tells a reader to wrap a bearer
//     token in redact.URL. Checked on the real module: a deliberate
//     argument-direction URL leak injected into the very file that produced
//     those five findings (dispatchers/resolve_populate.go) is reported, and
//     it is reported ALONE — the five refreshUser sites beside it are not.
//
//   - The RECEIVER is not bound. Tainting a receiver variable taints every
//     field read off it, which is a large false-positive surface for one shape
//     that callTaint already covers in the direction that matters (a method on
//     a tainted receiver returns a tainted result).
//
//   - A call that spreads a multi-value call into a parameter list,
//     f(g()), binds only index 0. The shape does not exist in this module and
//     the under-approximation is the safe direction for a guard that must not
//     redden on correct code.
func (g *urlGuard) bindArgs(c *ast.CallExpr) bool {
	fn := g.funcObject(c)
	if fn == nil {
		return false
	}
	sig, ok := fn.Type().(*types.Signature)
	if !ok {
		return false
	}
	params := sig.Params()
	if params == nil || params.Len() == 0 {
		return false
	}
	changed := false
	for i, a := range c.Args {
		idx := i
		if sig.Variadic() && idx >= params.Len()-1 {
			idx = params.Len() - 1
		}
		if idx >= params.Len() {
			break
		}
		p := params.At(idx)
		if !propagatesURL(p.Type()) {
			continue
		}
		if l := g.taintedExpr(a); l != "" {
			changed = g.markObject(p, l, true) || changed
		}
	}
	return changed
}

// propagate runs one pass of the taint relation over a declaration and reports
// whether anything changed. The caller iterates to a fixed point.
func (g *urlGuard) propagate(decl ast.Decl) bool {
	changed := false
	// The function object a return statement belongs to, innermost first.
	var fnStack []*types.Func
	if fd, ok := decl.(*ast.FuncDecl); ok {
		if fn, _ := g.pkg.TypesInfo.Defs[fd.Name].(*types.Func); fn != nil {
			fnStack = append(fnStack, fn)
		}
	}
	ast.Inspect(decl, func(n ast.Node) bool {
		switch s := n.(type) {
		case *ast.CallExpr:
			// #533, the ARGUMENT direction: a value handed to a callee reaches
			// that callee's PARAMETER object. Everything else in this switch
			// moves a value into a name declared in the same declaration; this
			// is the one edge that does not.
			changed = g.bindArgs(s) || changed
		case *ast.AssignStmt:
			if len(s.Rhs) == len(s.Lhs) {
				for i := range s.Rhs {
					changed = g.move(s.Lhs[i], s.Rhs[i]) || changed
				}
			} else if len(s.Rhs) == 1 {
				// u, err := url.Parse(ep.ServerURL) — per result index, so the
				// *url.URL is tainted and the error is not.
				changed = g.moveResults(s.Lhs, s.Rhs[0]) || changed
			}
		case *ast.ValueSpec:
			if len(s.Values) == len(s.Names) {
				for i := range s.Values {
					changed = g.move(s.Names[i], s.Values[i]) || changed
				}
			} else if len(s.Values) == 1 {
				names := make([]ast.Expr, len(s.Names))
				for i, name := range s.Names {
					names[i] = name
				}
				changed = g.moveResults(names, s.Values[0]) || changed
			}
		case *ast.RangeStmt:
			changed = g.move(s.Key, s.X) || changed
			changed = g.move(s.Value, s.X) || changed
		case *ast.SendStmt:
			changed = g.mark(s.Chan, g.taintedExpr(s.Value), false) || changed
		case *ast.ReturnStmt:
			if len(fnStack) == 0 {
				return true
			}
			fn := fnStack[len(fnStack)-1]
			for i, res := range s.Results {
				var l string
				g.ownTaint(func() { l = g.taintedExpr(res) })
				if l == "" {
					continue
				}
				if g.fnTaint[fn] == nil {
					g.fnTaint[fn] = map[int]string{}
				}
				if g.fnTaint[fn][i] == "" {
					g.fnTaint[fn][i] = l
					changed = true
				}
			}
		}
		return true
	})
	return changed
}

// urlScanMaxPasses bounds the fixed point. Measured on the real module (#533):
// the taint relation closes in 2 passes without argument binding and 4 with it,
// so the bound is roughly 3x the observed need rather than tuned to it.
//
// It is a BOUND, not a budget: reaching it means the relation had not closed and
// the scan is reporting a PARTIAL taint set — fewer hits than the truth, which
// reads as health. endpointURLScan therefore returns whether it converged and
// the module arm fails when it did not, rather than letting a silently truncated
// analysis pass as a clean one. That is the same failure #533 is about, one
// level down.
const urlScanMaxPasses = 12

// endpointURLScan reports every production log site in pkgs that emits a
// URL-derived value without a sanitiser, counts the sites that DO go through one
// (the non-vacuity signal: a scan that stopped recognising the field would
// report zero of both), and reports whether the taint relation reached a fixed
// point within urlScanMaxPasses.
func endpointURLScan(pkgs []*packages.Package, sanitizers map[string]bool) (hits []string, sanitised int, converged bool) {
	type decl struct {
		p *packages.Package
		f *ast.File
		d ast.Decl
	}
	var decls []decl
	for _, p := range pkgs {
		for _, f := range p.Syntax {
			if strings.HasSuffix(p.Fset.Position(f.Pos()).Filename, "_test.go") {
				continue
			}
			for _, d := range f.Decls {
				decls = append(decls, decl{p, f, d})
			}
		}
	}

	g := &urlGuard{sanitizers: sanitizers, taint: map[types.Object]string{}, fnTaint: map[*types.Func]map[int]string{}, lent: map[types.Object]bool{}}
	// Fixed point over the WHOLE module, so a field or a helper tainted in one
	// package is tainted at a log site in another. Bounded: each pass can only
	// add to the map, and the bound is generous rather than tuned.
	for pass := 0; pass < urlScanMaxPasses; pass++ {
		changed := false
		for _, d := range decls {
			g.pkg = d.p
			changed = g.propagate(d.d) || changed
		}
		if !changed {
			converged = true
			break
		}
	}

	for _, d := range decls {
		g.pkg = d.p
		ast.Inspect(d.d, func(n ast.Node) bool {
			c, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			for _, v := range g.loggedURLValues(c) {
				tv := d.p.TypesInfo.Types[v]
				if isSlogType(tv.Type) {
					// An Attr/Value handed to a log method: its own constructor
					// call is a sink in its own right and is visited separately,
					// so counting it here would report (and count) every site
					// twice.
					continue
				}
				if !canRenderURLText(tv.Type) {
					continue
				}
				pos := d.p.Fset.Position(v.Pos())
				where := filepath.Base(filepath.Dir(pos.Filename)) + "/" + filepath.Base(pos.Filename)
				if l := g.taintedExpr(v); l != "" {
					hits = append(hits, fmt.Sprintf("%s:%d: logged value %s carries %s without redact.URLOrigin",
						where, pos.Line, types.ExprString(v), l))
					continue
				}
				// A sanitised URL: the value is a sanitiser call wrapping
				// something tainted. Counted so the arm cannot pass vacuously.
				if call, ok := v.(*ast.CallExpr); ok && g.isSanitizerCall(call) {
					for _, a := range call.Args {
						if g.taintedExprIgnoringSanitizers(a) != "" {
							sanitised++
							break
						}
					}
				}
			}
			return true
		})
	}
	sort.Strings(hits)
	return hits, sanitised, converged
}

// taintedExprIgnoringSanitizers is taintedExpr with the cleansing step removed,
// used only to count how many sanitised sites exist. Without it a redact.URL
// call would report "" for its own argument and the non-vacuity count would
// always be zero.
func (g *urlGuard) taintedExprIgnoringSanitizers(e ast.Expr) string {
	saved := g.sanitizers
	g.sanitizers = map[string]bool{}
	defer func() { g.sanitizers = saved }()
	return g.taintedExpr(e)
}

// ---------------------------------------------------------------------------
// The module arm
// ---------------------------------------------------------------------------

// TestS503_NoLogSiteEmitsAnEndpointURLWithoutRedactURL is the #503 invariant
// over the real module: no production log site renders a URL-bearing endpoint
// field, or anything derived from one, without redact.URLOrigin.
//
// Mutation evidence (PR #503): dropping redact.URL from ANY of the 14 fixed
// sites makes this RED, and so does the hoisted form
// `u := call.Endpoint.ServerURL; slog.String("host", u)`, which the syntactic
// #453 scan passes.
func TestS503_NoLogSiteEmitsAnEndpointURLWithoutRedactURL(t *testing.T) {
	if testing.Short() {
		t.Skip("type-checks the whole module")
	}
	pkgs := loadPackages(t, filepath.Join("..", ".."))
	if len(pkgs) < 20 {
		t.Fatalf("NON-VACUITY: only %d packages loaded", len(pkgs))
	}
	hits, sanitised, converged := endpointURLScan(pkgs, urlSanitizers)
	if !converged {
		t.Errorf("NON-VACUITY: the taint relation did not reach a fixed point in %d passes, so this scan "+
			"saw only PART of the taint set and its hit list is an under-report, not a clean bill of health. "+
			"Raise urlScanMaxPasses deliberately, after checking the relation still terminates", urlScanMaxPasses)
	}
	for _, h := range hits {
		t.Errorf("#503 endpoint URL logged unredacted: %s — wrap it in redact.URLOrigin", h)
	}
	// A scan that stopped recognising the field — a renamed field, a changed
	// selection kind, a broken package load — would report ZERO hits and read
	// as perfect health. So the arm also requires it to still SEE the sites
	// that ARE correctly redacted, and the floor is the exact count rather
	// than a token non-zero: deleting a redaction is then caught here even if
	// the hit list were somehow empty.
	//
	// 15 = the 14 #503 sites (resolve.go x13 + endpoints_tls_233.go x1) plus
	// the pre-existing endpointLogAttr site (internal/handlers/endpoint_log.go,
	// via the registered logServerURL helper — #487/#502).
	//
	// If a log site is legitimately REMOVED, this number must come down with
	// it, deliberately and in the same commit. That is the intended cost.
	const wantSanitised = 15
	if sanitised < wantSanitised {
		t.Errorf("NON-VACUITY: the scan recognised only %d sanitised endpoint-URL log sites, want at least %d "+
			"(14 #503 sites + endpointLogAttr). A lower number means either a redaction was deleted or this "+
			"guard stopped seeing the field at all; both are failures, and neither may pass as an empty hit list",
			sanitised, wantSanitised)
	}
}

// TestS503_RegisteredHelpersReturnOnlySanitisedURLs verifies every module
// helper in urlSanitizers actually returns only sanitiser output. Registering a
// helper is how a raw URL could otherwise be smuggled through the set, so the
// registration is checked rather than trusted — the same discipline
// checkHelpers applies to the #453 identity helpers.
func TestS503_RegisteredHelpersReturnOnlySanitisedURLs(t *testing.T) {
	if testing.Short() {
		t.Skip("type-checks the whole module")
	}
	if len(urlHelperSanitizers) == 0 {
		t.Skip("no module helpers registered")
	}
	pkgs := loadPackages(t, filepath.Join("..", ".."))
	g := &urlGuard{sanitizers: urlSanitizers, taint: map[types.Object]string{}, fnTaint: map[*types.Func]map[int]string{}, lent: map[types.Object]bool{}}

	seen := map[string]bool{}
	for _, p := range pkgs {
		g.pkg = p
		for _, f := range p.Syntax {
			if strings.HasSuffix(p.Fset.Position(f.Pos()).Filename, "_test.go") {
				continue
			}
			for _, d := range f.Decls {
				fd, ok := d.(*ast.FuncDecl)
				if !ok || fd.Recv != nil || fd.Body == nil {
					continue
				}
				key := p.PkgPath + "." + fd.Name.Name
				if !urlHelperSanitizers[key] {
					continue
				}
				seen[key] = true
				ast.Inspect(fd.Body, func(n ast.Node) bool {
					ret, ok := n.(*ast.ReturnStmt)
					if !ok {
						return true
					}
					for _, res := range ret.Results {
						call, isCall := res.(*ast.CallExpr)
						if !isCall || !g.isSanitizerCall(call) {
							pos := p.Fset.Position(res.Pos())
							t.Errorf("#503: registered helper %s returns %s at %s:%d, which is not a sanitiser call — "+
								"either make it one or drop the helper from urlSanitizers",
								key, types.ExprString(res), filepath.Base(pos.Filename), pos.Line)
						}
					}
					return true
				})
			}
		}
	}
	for key := range urlHelperSanitizers {
		if !seen[key] {
			t.Errorf("NON-VACUITY: registered helper %s was not found in the module — a stale entry in "+
				"urlSanitizers silently widens the clean set", key)
		}
	}
}

// TestS503_EveryRegisteredSanitizerStillExists checks the OTHER half of the same
// risk, for the whole set rather than only the module helpers.
//
// urlSanitizers is keyed by "<package path>.<Func>" — a STRING. Nothing in Go
// ties that string to the function it names, so renaming or deleting a
// sanitiser leaves an entry behind that matches nothing, and the set silently
// keeps claiming a cleansing step the module no longer has. The existing
// helper arm catches this for the one module helper; this catches it for
// redact's own primitives, redact.ErrorURL (#523) included — whose registration
// is otherwise exercised by no production site today, because #523 is fixed at
// the error-construction site rather than at a log site, so a typo in its key
// would go unnoticed until the first log site needed it.
func TestS503_EveryRegisteredSanitizerStillExists(t *testing.T) {
	if testing.Short() {
		t.Skip("type-checks the whole module")
	}
	pkgs := loadPackages(t, filepath.Join("..", ".."))

	found := map[string]bool{}
	for _, p := range pkgs {
		for _, f := range p.Syntax {
			if strings.HasSuffix(p.Fset.Position(f.Pos()).Filename, "_test.go") {
				continue
			}
			for _, d := range f.Decls {
				fd, ok := d.(*ast.FuncDecl)
				if !ok || fd.Recv != nil {
					continue
				}
				found[p.PkgPath+"."+fd.Name.Name] = true
			}
		}
	}
	// NON-VACUITY: a package load that returned nothing useful would make every
	// key "missing" OR, with the check inverted, every key "present". Requiring
	// a plausible floor of discovered functions distinguishes the two.
	if len(found) < 200 {
		t.Fatalf("NON-VACUITY: only %d top-level functions discovered across %d packages; the scan is not seeing "+
			"the module", len(found), len(pkgs))
	}
	for key := range urlSanitizers {
		if !found[key] {
			t.Errorf("#503/#523: urlSanitizers names %s, which no longer exists in the module. A stale entry "+
				"matches nothing and silently keeps claiming a cleansing step that is gone — fix the key or "+
				"drop it, in the same commit as the rename", key)
		}
	}
}

// ---------------------------------------------------------------------------
// The guard's own non-vacuity arm, over a throwaway module
// ---------------------------------------------------------------------------

// TestS503_GuardDetectsEveryBypassShape is the arm on the arm. Each bypass the
// issue names — above all the HOIST that defeats a spelling match — must be
// reported, and each clean shape must NOT be, so the guard is coverage in both
// directions rather than only the strict one.
func TestS503_GuardDetectsEveryBypassShape(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "fixture")
	for _, sub := range []string{"", "redact", "endpoints", "hoist"} {
		if err := os.MkdirAll(filepath.Join(dir, sub), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	write := func(rel, content string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, rel), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	write("go.mod", "module fixture\n\ngo 1.22\n")
	write("endpoints/endpoints.go", `package endpoints

type Endpoint struct {
	ServerURL string
	ProxyURL  string
	Token     string
}
`)
	// A helper in ANOTHER package that returns the field. This is the arm for
	// cross-package fnTaint, which depends on *types.Func pointer identity
	// holding across packages in one packages.Load — an assumption worth
	// testing rather than believing.
	write("hoist/hoist.go", `package hoist

import "fixture/endpoints"

// Host hoists the field across a PACKAGE boundary.
func Host(ep *endpoints.Endpoint) string { return ep.ServerURL }
`)
	// The fixture's sanitiser is a DIFFERENT package from the real one, which
	// is why the sanitiser set is a parameter: the guard matches the function
	// OBJECT, so the fixture proves the mechanism without touching the module.
	write("redact/redact.go", `package redact

// URL is the fixture stand-in for the real redact.URL.
func URL(raw string) string { return "clean" }

// ErrorText is NOT a URL sanitiser — it stands in for the real one, which
// rewrites identity patterns only.
func ErrorText(s string) string { return s }
`)
	src := `package fixture

import (
	"fmt"
	"log/slog"
	lg "log/slog"
	"net/url"
	"os"
	"strings"

	"fixture/endpoints"
	"fixture/hoist"
	ralias "fixture/redact"
)

type holder struct{ host string }

// hostOf hoists the field behind a FUNCTION boundary.
func hostOf(ep *endpoints.Endpoint) string { return ep.ServerURL }

// cleanHostOf is the same shape, sanitised.
func cleanHostOf(ep *endpoints.Endpoint) string { return ralias.URL(ep.ServerURL) }

func isSelf(ep *endpoints.Endpoint) bool { return ep.ServerURL == "self" }

func F(ep *endpoints.Endpoint, h *holder, l *slog.Logger) {
	slog.Error("direct", slog.String("host", ep.ServerURL)) // LEAK

	u := ep.ServerURL
	slog.Error("hoisted local", slog.String("host", u)) // LEAK

	v := u
	slog.Warn("re-assigned", slog.String("host", v)) // LEAK

	slog.Warn("concatenated", slog.String("host", "at "+u)) // LEAK

	slog.Info("sprintf", slog.String("host", fmt.Sprintf("%s/base", ep.ServerURL))) // LEAK

	slog.Info("trimmed", slog.String("host", strings.TrimSuffix(ep.ServerURL, "/"))) // LEAK

	pu, _ := url.Parse(ep.ServerURL)
	slog.Error("reparsed string", slog.String("host", pu.String())) // LEAK
	slog.Error("reparsed host", slog.String("host", pu.Host))       // LEAK

	h.host = ep.ServerURL
	slog.Error("via struct field", slog.String("host", h.host)) // LEAK

	slog.Error("via helper", slog.String("host", hostOf(ep))) // LEAK

	slog.Error("proxy field", slog.String("proxy", ep.ProxyURL)) // LEAK

	l.With("host", u).Error("kv pair") // LEAK

	slog.Error("any", slog.Any("host", u)) // LEAK

	fmt.Fprintf(os.Stderr, "host=%s\n", u) // LEAK

	slog.Error("not a sanitiser", slog.String("host", ralias.ErrorText(ep.ServerURL))) // LEAK

	// An ALIASED slog import: the sink's package is resolved by object, so the
	// spelling "lg" does not hide it.
	lg.Error("aliased slog import", lg.String("host", u)) // LEAK

	slog.Error("helper in another package", slog.String("host", hoist.Host(ep))) // LEAK

	// ---- clean shapes: these must NOT be flagged ----
	slog.Error("redacted direct", slog.String("host", ralias.URL(ep.ServerURL)))        // CLEAN
	slog.Error("redacted hoisted", slog.String("host", ralias.URL(u)))                  // CLEAN
	slog.Error("redacted helper", slog.String("host", cleanHostOf(ep)))                 // CLEAN
	slog.Error("a bool cannot carry it", slog.Bool("self", isSelf(ep)))                 // CLEAN
	slog.Error("a length cannot carry it", slog.Int("n", len(ep.ServerURL)))            // CLEAN
	slog.Error("a non-URL field", slog.String("tok", ep.Token))                         // CLEAN (#453's job)
	slog.Error("a literal", slog.String("host", "https://kubernetes.default.svc"))      // CLEAN
}
`
	write("f.go", src)

	sanitizers := map[string]bool{"fixture/redact.URL": true}
	hits, sanitised, converged := endpointURLScan(loadPackages(t, dir), sanitizers)
	if !converged {
		t.Fatalf("the fixture taint relation did not close in %d passes", urlScanMaxPasses)
	}

	lines := strings.Split(src, "\n")
	want := map[int]bool{}
	for i, l := range lines {
		if strings.Contains(l, "// LEAK") {
			want[i+1] = true
		}
	}
	if len(want) != 17 {
		t.Fatalf("fixture has %d LEAK markers, want 17", len(want))
	}

	got := map[int]bool{}
	for _, h := range hits {
		var ln int
		if _, err := fmt.Sscanf(h[strings.Index(h, ".go:")+4:], "%d", &ln); err == nil {
			got[ln] = true
		}
		if !want[ln] {
			t.Errorf("CLEAN shape flagged — the guard is too strict: %s", h)
		}
	}
	for ln := range want {
		if !got[ln] {
			t.Errorf("BYPASS not detected at fixture line %d: %s", ln, strings.TrimSpace(lines[ln-1]))
		}
	}
	// The counter measures DIRECT sanitiser wraps — a sanitiser call whose own
	// argument is tainted. The fixture has two (`URL(ep.ServerURL)` and
	// `URL(u)`); `cleanHostOf(ep)` is clean because its BODY sanitises, which
	// makes it clean without being a wrap, so it is deliberately not counted.
	if sanitised != 2 {
		t.Errorf("NON-VACUITY: the fixture has 2 directly-wrapped sanitised sites, the scan counted %d", sanitised)
	}

	// The sanitiser set is what makes the clean shapes clean: with it emptied,
	// redact.URL("...") must itself become a hit. Without this, a guard whose
	// sanitiser matching had silently stopped working would still pass the
	// assertions above.
	emptied, _, _ := endpointURLScan(loadPackages(t, dir), nil)
	if len(emptied) <= len(hits) {
		t.Errorf("NON-VACUITY: emptying the sanitiser set must turn the redacted sites into hits; "+
			"got %d hits with it and %d without", len(hits), len(emptied))
	}
}

// TestS523_ErrorTextIsFollowedButAStructFieldIsNotYet REPLACES
// TestS503_ErrorTextEmbeddingIsTheDOCUMENTEDGap, deliberately and by #523.
//
// WHAT CHANGED, AND WHY THE OLD ARM HAD TO GO. That arm asserted, in the failing
// direction, that a URL reaching a log site inside an error's TEXT is NOT
// reported here — and it said in so many words that if a later change taught the
// guard to follow error text, it had to be deleted ON PURPOSE with the issue it
// closes named. This is that change and this is that issue. #523 added
// redact.ErrorURL, a STRUCTURAL sanitiser for a URL inside an error (it finds
// each *net/url.Error in the chain by type and re-renders it through
// redact.URL), so the reason the boundary sat where it did — "there is no way to
// clean error text short of a regex" — no longer holds, and propagatesURL now
// follows an error.
//
// EVERY ASSERTION THE OLD ARM MADE STILL STANDS SOMEWHERE:
//
//   - "the error VALUE shape is not reported" and "the error TEXT shape is not
//     reported" are INVERTED here, on purpose: both are now hits. That inversion
//     IS the fix, and it is asserted rather than assumed.
//   - "the plain field read IS reported" is kept verbatim below, so the #503
//     mechanism is still proven live by this fixture.
//   - the tripwire is kept and RE-POINTED at what is still missing.
//
// WHAT IS STILL MISSING, pinned in the failing direction exactly as before: a
// URL that reaches the sink as a STRING FIELD of a struct a callee returned.
// That is not a hypothetical — it is the #523 production path itself
// (external_fetch.go folds the *url.Error into response.New, whose Message field
// resolve.go then logs), which is why #523 is fixed AT ITS SOURCE and not by
// this guard. Following a URL into and out of a struct field is the full taint
// pass #500 asks for, and it is NOT closed here — a green run of this file does
// not claim it is.
//
// The ARGUMENT direction (#533) was the sibling gap when this arm was first
// written and is now CLOSED, by bindArgs — so it is no longer named here as
// missing. This arm does not depend on it: the fixture's taint reaches the log
// sites through fnTaint (parseIt RETURNS a value built from ep.ServerURL, a
// field read seeded directly off the parameter's type), not through bindArgs
// binding the argument. Measured, not assumed — reverting bindArgs leaves this
// arm GREEN and takes only TestS533_GuardFollowsTheURLIntoACalleesPARAMETER
// RED, which is the right split: each guard fails for its own reason.
func TestS523_ErrorTextIsFollowedButAStructFieldIsNotYet(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "fixture")
	for _, sub := range []string{"", "redact", "endpoints"} {
		if err := os.MkdirAll(filepath.Join(dir, sub), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	write := func(rel, content string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, rel), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("go.mod", "module fixture\n\ngo 1.22\n")
	write("endpoints/endpoints.go", "package endpoints\n\ntype Endpoint struct{ ServerURL string }\n")
	// The fixture's sanitisers are a DIFFERENT package from the real ones, which
	// is why the sanitiser set is a parameter: the guard matches the function
	// OBJECT, so this proves the mechanism without touching the module.
	write("redact/redact.go", `package redact

func URL(raw string) string { return "clean" }

// ErrorURL stands in for the real structural error sanitiser (#523).
func ErrorURL(err error) error { return err }

// ErrorText is NOT a URL sanitiser — it stands in for the real one, which
// rewrites identity patterns only.
func ErrorText(s string) string { return s }
`)
	src := `package fixture

import (
	"fmt"
	"log/slog"

	"fixture/endpoints"
	ralias "fixture/redact"
)

// envelope mimics plumbing's response.Status: a plain struct whose string field
// holds an error's rendered TEXT.
type envelope struct{ Message string }

// parseIt mimics external_fetch.go: the URL rides out inside an error.
func parseIt(ep *endpoints.Endpoint) error { return fmt.Errorf("parse %q: bad", ep.ServerURL) }

// envelopeFor mimics response.New(code, err): the error's text is copied into a
// struct field, and THAT is what the production site logs.
func envelopeFor(ep *endpoints.Endpoint) *envelope { return &envelope{Message: parseIt(ep).Error()} }

func F(ep *endpoints.Endpoint) {
	err := parseIt(ep)

	slog.Error("an error VALUE", slog.Any("err", err))               // LEAK
	slog.Error("an error's TEXT", slog.String("error", err.Error())) // LEAK

	// The SAME field as a plain string — the #503 shape, unchanged.
	slog.Error("the plain field", slog.String("host", ep.ServerURL)) // LEAK

	// ---- clean: the error sanitiser must make both error shapes clean ----
	slog.Error("sanitised at the site", slog.Any("err", ralias.ErrorURL(err))) // CLEAN
	clean := ralias.ErrorURL(err)
	slog.Error("sanitised via a local", slog.Any("err", clean))             // CLEAN
	slog.Error("sanitised error text", slog.String("error", clean.Error())) // CLEAN

	// ErrorText is NOT the error-URL sanitiser, and registering ErrorURL must
	// not have widened it by association.
	slog.Error("not the sanitiser", slog.String("error", ralias.ErrorText(err.Error()))) // LEAK

	// ---- THE REMAINING GAP: the URL reaches the sink as a struct FIELD ----
	env := envelopeFor(ep)
	slog.Error("through a struct field", slog.String("error", env.Message)) // GAP
}
`
	write("f.go", src)

	sanitizers := map[string]bool{"fixture/redact.URL": true, "fixture/redact.ErrorURL": true}
	hits, sanitised, converged := endpointURLScan(loadPackages(t, dir), sanitizers)
	// #533's convergence signal, asserted here too: an under-converged scan
	// under-reports, and this arm's whole job is to say which shapes ARE and are
	// NOT reported. A fixture that silently stopped closing would read as "the
	// gap is still open" when it is really "the scan gave up".
	if !converged {
		t.Fatalf("the fixture taint relation did not close in %d passes", urlScanMaxPasses)
	}

	lines := strings.Split(src, "\n")
	want := map[int]bool{}
	gap := map[int]bool{}
	for i, l := range lines {
		switch {
		case strings.Contains(l, "// LEAK"):
			want[i+1] = true
		case strings.Contains(l, "// GAP"):
			gap[i+1] = true
		}
	}
	if len(want) != 4 || len(gap) != 1 {
		t.Fatalf("fixture has %d LEAK and %d GAP markers, want 4 and 1", len(want), len(gap))
	}

	got := map[int]bool{}
	for _, h := range hits {
		var ln int
		if _, err := fmt.Sscanf(h[strings.Index(h, ".go:")+4:], "%d", &ln); err == nil {
			got[ln] = true
		}
		if gap[ln] {
			t.Errorf("GAP CLOSED UNINTENTIONALLY: this guard now follows a URL out of a STRUCT FIELD (%s). "+
				"That is a real improvement and it is most of #500 — but say so in propagatesURL's comment, "+
				"name the issue it closes, and re-point or delete this arm deliberately rather than leaving "+
				"the claim ambiguous", h)
			continue
		}
		if !want[ln] {
			t.Errorf("CLEAN shape flagged — the guard is too strict: %s", h)
		}
	}
	for ln := range want {
		if !got[ln] {
			t.Errorf("NOT DETECTED at fixture line %d: %s", ln, strings.TrimSpace(lines[ln-1]))
		}
	}
	// NON-VACUITY, the same floor the sibling arms use: the sanitiser set is
	// what makes the clean shapes clean. The counter measures DIRECT wraps — a
	// sanitiser call that IS the logged value and whose own argument is tainted
	// — so only `slog.Any("err", ErrorURL(err))` counts. The two sites that go
	// through the `clean` local are clean because `clean` is, which is not a
	// wrap and is deliberately not counted.
	if sanitised != 1 {
		t.Errorf("NON-VACUITY: the fixture has 1 directly-wrapped sanitised site (ErrorURL(err)); the scan counted %d",
			sanitised)
	}
	emptied, _, _ := endpointURLScan(loadPackages(t, dir), nil)
	if len(emptied) <= len(hits) {
		t.Errorf("NON-VACUITY: emptying the sanitiser set must turn the sanitised sites into hits; "+
			"got %d hits with it and %d without", len(hits), len(emptied))
	}
}

// TestS503_SanitizerIsMatchedByObjectNotBySpelling pins the evasion #502's own
// structural guard was rewritten twice for: a dot-import and an alias must not
// change whether a call counts as the sanitiser, and a DIFFERENT function that
// merely happens to be named URL must not count as one.
func TestS503_SanitizerIsMatchedByObjectNotBySpelling(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "fixture")
	for _, sub := range []string{"", "redact", "endpoints", "impostor"} {
		if err := os.MkdirAll(filepath.Join(dir, sub), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	write := func(rel, content string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, rel), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("go.mod", "module fixture\n\ngo 1.22\n")
	write("endpoints/endpoints.go", "package endpoints\n\ntype Endpoint struct{ ServerURL string }\n")
	write("redact/redact.go", "package redact\n\nfunc URL(raw string) string { return \"clean\" }\n")
	// A package of the same FUNCTION NAME that does nothing. A spelling match
	// on "redact.URL" or on "URL(" would accept it.
	write("impostor/impostor.go", "package impostor\n\nfunc URL(raw string) string { return raw }\n")
	src := `package fixture

import (
	"log/slog"

	"fixture/endpoints"
	. "fixture/redact"
	impostor "fixture/impostor"
)

func F(ep *endpoints.Endpoint) {
	slog.Error("dot-imported real sanitiser", slog.String("host", URL(ep.ServerURL)))    // CLEAN
	slog.Error("aliased impostor", slog.String("host", impostor.URL(ep.ServerURL)))      // LEAK
}
`
	write("f.go", src)

	hits, sanitised, _ := endpointURLScan(loadPackages(t, dir), map[string]bool{"fixture/redact.URL": true})
	joined := strings.Join(hits, "\n")
	if len(hits) != 1 {
		t.Fatalf("want exactly 1 hit (the impostor), got %d:\n%s", len(hits), joined)
	}
	if !strings.Contains(joined, "impostor.URL") {
		t.Errorf("the impostor URL() must be the hit; got %s", joined)
	}
	if sanitised != 1 {
		t.Errorf("the DOT-IMPORTED real sanitiser must be recognised as one (sanitised=1); got %d", sanitised)
	}
}

// TestS533_GuardFollowsTheURLIntoACalleesPARAMETER is the arm for #533: the
// hoist in the ARGUMENT direction.
//
// #526's guard defeated the #485/#500 hoist-into-a-local. It did not defeat the
// same hoist taken one step further — OUT of the function, into a helper's
// parameter — because propagate() bound taint across assignments, declarations,
// ranges, sends and returns, and never across a call's argument list. An
// independent gate added an always-on Error site of exactly this shape to the
// real tree and left go build 0, go vet 0 and all four guards GREEN.
//
// This arm is a REAL boundary, not an installed end state: reverting bindArgs
// (the one function #533 adds) turns every LEAK line below into an undetected
// bypass, which is the mutation recorded in the PR.
//
// Each of the five shapes the issue names has its own marked line, so a partial
// regression — say, parameters bound within a package but not across one —
// fails on the shape it broke rather than on a single aggregate count.
func TestS533_GuardFollowsTheURLIntoACalleesPARAMETER(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "fixture")
	for _, sub := range []string{"", "redact", "endpoints", "sink"} {
		if err := os.MkdirAll(filepath.Join(dir, sub), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	write := func(rel, content string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, rel), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	write("go.mod", "module fixture\n\ngo 1.22\n")
	write("endpoints/endpoints.go", "package endpoints\n\ntype Endpoint struct{ ServerURL string }\n")
	write("redact/redact.go", "package redact\n\nfunc URL(raw string) string { return \"clean\" }\n")
	// SHAPE 4 and SHAPE 5 live in another package, so they also exercise the
	// assumption cross-package taint rests on: that the *types.Var of a
	// parameter is the SAME object in the caller's signature view and in the
	// callee's own Defs, within one packages.Load.
	sinkSrc := `package sink

import (
	"log/slog"

	"fixture/redact"
)

// Pkg holds a value handed in from another package.
var Pkg string

// LogIt logs its PARAMETER — shape 4, cross-package parameter.
func LogIt(host string) {
	slog.Error("cross-package parameter", slog.String("host", host)) // LEAK
}

// Stash parks its parameter in a package-level var that something else logs.
func Stash(host string) { Pkg = host }

// LogStashed logs that package-level var — shape 5.
func LogStashed() {
	slog.Error("cross-package package var", slog.String("host", Pkg)) // LEAK
}

// LogClean sanitises its parameter before logging it: binding a parameter must
// NOT make a callee that redacts its input a hit.
func LogClean(host string) {
	slog.Error("sanitised in the callee", slog.String("host", redact.URL(host))) // CLEAN
}
`
	write("sink/sink.go", sinkSrc)

	src := `package fixture

import (
	"log/slog"

	"fixture/endpoints"
	ralias "fixture/redact"
	"fixture/sink"
)

type rec struct{ host string }

type box struct{ held string }

var pkgHeld string

// logHost is SHAPE 1 — a free function that logs its parameter.
func logHost(host string) {
	slog.Error("free-function parameter", slog.String("host", host)) // LEAK
}

// logHostClean takes the same parameter and sanitises it. Binding must not
// turn a correct helper red; that is the false-positive direction.
func logHostClean(host string) {
	slog.Error("parameter sanitised here", slog.String("host", ralias.URL(host))) // CLEAN
}

// logHostM is SHAPE 2 — a METHOD that logs its parameter.
func (r *rec) logHostM(host string) {
	slog.Error("method parameter", slog.String("host", host)) // LEAK
}

// stash is SHAPE 3 — the parameter is parked in a struct field and logged by
// an entirely different function.
func (b *box) stash(host string) { b.held = host }

func (b *box) emit() {
	slog.Error("parameter via struct field", slog.String("host", b.held)) // LEAK
}

// logUnrelated takes a string that NO caller ever feeds a URL. It must stay
// clean: binding is per-OBJECT, so an unrelated parameter is not collateral.
func logUnrelated(what string) {
	slog.Error("an unrelated parameter", slog.String("what", what)) // CLEAN
}

// takesSanitised is only ever called with redact.URL output.
func takesSanitised(host string) {
	slog.Error("only ever handed sanitised input", slog.String("host", host)) // CLEAN
}

// carrier is handed in WHOLE, with a URL inside it.
type carrier struct {
	HostURL string
	Name    string
}

// takesCarrier is the arm for the propagatesURL RESTRICTION on parameters.
// The argument expression is tainted (the composite literal holds the URL), but
// the parameter's TYPE is a struct, so the parameter is not bound. Its URL field
// is still a hit — the SEED reaches it directly — while its unrelated Name field
// stays clean. Drop the restriction and Name becomes a false positive, because
// tainting a struct taints every field read off it.
func takesCarrier(c carrier) {
	slog.Error("the URL field of a carrier", slog.String("host", c.HostURL)) // LEAK
	slog.Error("an unrelated field of the same carrier", slog.String("name", c.Name)) // CLEAN
}

func F(ep *endpoints.Endpoint, r *rec, b *box) {
	logHost(ep.ServerURL)       // shape 1
	logHostClean(ep.ServerURL)  // the clean counterpart of shape 1
	r.logHostM(ep.ServerURL)    // shape 2
	b.stash(ep.ServerURL)       // shape 3
	b.emit()
	sink.LogIt(ep.ServerURL)    // shape 4
	sink.Stash(ep.ServerURL)    // shape 5
	sink.LogStashed()
	sink.LogClean(ep.ServerURL) // the clean counterpart, across a package

	logUnrelated("a literal")
	takesSanitised(ralias.URL(ep.ServerURL))
	takesCarrier(carrier{HostURL: ep.ServerURL, Name: "n"})

	// The hoist through a local still works — the ASSIGNMENT direction #526
	// already covered — so this arm cannot pass by having replaced one
	// mechanism with the other.
	u := ep.ServerURL
	slog.Error("the #526 hoist still caught", slog.String("host", u)) // LEAK

	// A parameter handed on to a SECOND callee: binding must be transitive,
	// because a one-hop rule is defeated by adding a hop.
	relay(ep.ServerURL)

	pkgHeld = ep.ServerURL
	slog.Error("a package-level var in THIS package", slog.String("host", pkgHeld)) // LEAK
}

func relay(host string) { logRelayed(host) }

func logRelayed(host string) {
	slog.Error("two hops of parameter", slog.String("host", host)) // LEAK
}
`
	write("f.go", src)

	sanitizers := map[string]bool{"fixture/redact.URL": true}
	hits, _, converged := endpointURLScan(loadPackages(t, dir), sanitizers)
	if !converged {
		t.Fatalf("the #533 fixture taint relation did not close in %d passes — a two-hop parameter chain must still reach a fixed point", urlScanMaxPasses)
	}

	// Marked lines are collected from BOTH files, keyed by file base name, so a
	// shape detected in the wrong file cannot stand in for one that was missed.
	type mark struct {
		file string
		line int
	}
	wantLeak := map[mark]string{}
	wantClean := map[mark]string{}
	for _, f := range []struct {
		name, body string
	}{{"f.go", src}, {"sink.go", sinkSrc}} {
		for i, l := range strings.Split(f.body, "\n") {
			switch {
			case strings.Contains(l, "// LEAK"):
				wantLeak[mark{f.name, i + 1}] = strings.TrimSpace(l)
			case strings.Contains(l, "// CLEAN"):
				wantClean[mark{f.name, i + 1}] = strings.TrimSpace(l)
			}
		}
	}
	// An instrument check at BOTH extremes: a marker scan that silently matched
	// nothing, or everything, would make every assertion below vacuous.
	if len(wantLeak) != 9 {
		t.Fatalf("fixture has %d LEAK markers, want 9", len(wantLeak))
	}
	if len(wantClean) != 5 {
		t.Fatalf("fixture has %d CLEAN markers, want 5", len(wantClean))
	}

	got := map[mark]string{}
	for _, h := range hits {
		// "<dir>/<file>.go:<line>: ..."
		base := h[:strings.Index(h, ":")]
		base = base[strings.LastIndex(base, "/")+1:]
		var ln int
		if _, err := fmt.Sscanf(h[strings.Index(h, ".go:")+4:], "%d", &ln); err != nil {
			t.Fatalf("cannot read a line number out of a hit — the hit format changed: %s", h)
		}
		m := mark{base, ln}
		got[m] = h
		if _, ok := wantLeak[m]; !ok {
			src := wantClean[m]
			if src == "" {
				src = "(an UNMARKED line — the fixture did not expect a verdict here at all)"
			}
			t.Errorf("CLEAN shape flagged — argument binding is too strict: %s\n  source: %s", h, src)
		}
	}
	for m, l := range wantLeak {
		if _, ok := got[m]; !ok {
			t.Errorf("ARGUMENT-DIRECTION BYPASS not detected at %s:%d: %s", m.file, m.line, l)
		}
	}
}

// TestS503_AFunctionIsJudgedByWhatItIsHanded: redact.URL and redact.Path keep the
// path of a URL, so neither may render an endpoint's URL, and both may render a
// stage's own path. URLOrigin hands an endpoint's URL to URL itself, which must not
// taint what URL returns to anyone else. A function that keeps what it is handed, in
// whatever outlives the call, or reads a URL of its own, returns it to everyone.
func TestS503_AFunctionIsJudgedByWhatItIsHanded(t *testing.T) {
	files := map[string]string{
		"go.mod":                 "module fixture\n\ngo 1.22\n",
		"endpoints/endpoints.go": "package endpoints\n\ntype Endpoint struct{ ServerURL string }\n",
		// The calls of internal/redact among themselves.
		"redact/redact.go": `package redact

import (
	"log/slog"
	"net/url"
	"strings"
)

func URL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	out := u.String()
	return out
}

func URLOrigin(raw string) string { return URL(raw) }

func ErrorURL(err error) error {
	if ue, ok := err.(*url.Error); ok {
		return &url.Error{Op: ue.Op, URL: URLOrigin(ue.URL)}
	}
	return err
}

func Path(raw string) string {
	if !strings.HasPrefix(raw, "/") {
		return URL(raw)
	}
	rest, _ := strings.CutPrefix(URL("https://path.invalid"+raw), "https://path.invalid")
	return rest
}

func PathAttr(key, raw string) slog.Attr {
	return slog.Any(key, pathValue(raw)) // LEAK: F hands it a ServerURL
}

type pathValue string

func (p pathValue) LogValue() slog.Value { return slog.StringValue(Path(string(p))) } // CLEAN
`,
		"f.go": `package fixture

import (
	"log/slog"
	"net/url"

	"fixture/endpoints"
	"fixture/redact"
)

type stage struct{ Path string }

type box struct{ held string }

var last string

func show(raw string) string { s := redact.Path(raw); return s }

func (b *box) put(raw string) { b.held = raw }
func (b *box) get() string    { return b.held }

func keep(raw string) { last = raw }
func kept() string    { return last }

// lend stands before or, whose parameter is so first tainted by a call and then by itself.
func lend(ep *endpoints.Endpoint) { or(ep.ServerURL, ep) }

func or(raw string, ep *endpoints.Endpoint) string {
	if raw == "" {
		raw = ep.ServerURL
	}
	return raw
}

// Each swap returns what the call before it handed in.

func swap(cell *string, raw string) string { old := *cell; *cell = raw; return old }

type cells map[string]string

func (m cells) swap(raw string) string { old := m["k"]; m["k"] = raw; return old }

type shelf struct{ held map[string]string }

func (s *shelf) swap(raw string) string { m := s.held; old := m["k"]; m["k"] = raw; return old }

func swapFirst(list []string, raw string) string { old := list[0]; list[0] = raw; return old }

func swapAppend(list []string, raw string) string { old := list[0]; list = append(list[:0], raw); return old }

func swapChan(ch chan string, raw string) string { old := <-ch; ch <- raw; return old }

func two(raw string, ep *endpoints.Endpoint) (string, string) { return raw, ep.ServerURL }

func own(n int, ep *endpoints.Endpoint) string {
	if n == 0 {
		return ep.ServerURL
	}
	return own(n-1, ep)
}

func down(raw string, n int, ep *endpoints.Endpoint) string {
	if n == 0 {
		return raw
	}
	return down(ep.ServerURL, n-1, ep)
}

func same(raw string, n int) string {
	if n == 0 {
		return raw
	}
	return same(raw, n-1)
}

func outlives(ep *endpoints.Endpoint, s stage) {
	c, m, sh, list, ch := "", cells{}, &shelf{held: map[string]string{}}, []string{""}, make(chan string, 2)
	swap(&c, ep.ServerURL)
	slog.Error("m", slog.String("host", swap(&c, ""))) // LEAK
	m.swap(ep.ServerURL)
	slog.Error("m", slog.String("host", m.swap(""))) // LEAK
	sh.swap(ep.ServerURL)
	slog.Error("m", slog.String("host", sh.swap(""))) // LEAK
	swapFirst(list, ep.ServerURL)
	slog.Error("m", slog.String("host", swapFirst(list, ""))) // LEAK
	swapAppend(list, ep.ServerURL)
	slog.Error("m", slog.String("host", swapAppend(list, ""))) // LEAK
	ch <- ""
	swapChan(ch, ep.ServerURL)
	slog.Error("m", slog.String("host", swapChan(ch, ""))) // LEAK

	two(ep.ServerURL, ep)
	lent, its := two(s.Path, ep)
	slog.Error("m", slog.String("path", lent)) // CLEAN
	slog.Error("m", slog.String("host", its))  // LEAK

	slog.Error("m", slog.String("host", own(1, ep)))          // LEAK
	slog.Error("m", slog.String("host", down(s.Path, 1, ep))) // LEAK
	same(ep.ServerURL, 1)
	slog.Error("m", slog.String("path", same(s.Path, 1))) // CLEAN
}

func F(ep *endpoints.Endpoint, ue *url.Error, s stage, b *box) {
	slog.Error("m", slog.String("host", redact.Path(ep.ServerURL))) // LEAK
	slog.Error("m", slog.String("host", redact.URL(ep.ServerURL)))  // LEAK
	slog.Error("m", slog.String("host", redact.Path(ue.URL)))       // LEAK
	slog.Error("m", slog.String("host", redact.URL(ue.URL)))        // LEAK
	slog.Error("m", slog.String("host", show(ep.ServerURL)))        // LEAK
	u := redact.Path(ep.ServerURL)
	slog.Error("m", slog.String("host", u)) // LEAK
	slog.Error("m", redact.PathAttr("path", ep.ServerURL))
	b.put(ep.ServerURL)
	slog.Error("m", slog.String("host", b.get())) // LEAK
	keep(ep.ServerURL)
	slog.Error("m", slog.String("host", kept()))       // LEAK
	slog.Error("m", slog.String("host", or("/x", ep))) // LEAK

	slog.Error("m", slog.String("path", redact.Path(s.Path)))            // CLEAN
	slog.Error("m", slog.String("path", redact.URL(s.Path)))             // CLEAN
	slog.Error("m", slog.String("path", show(s.Path)))                   // CLEAN
	slog.Error("m", redact.PathAttr("path", s.Path))                     // CLEAN
	slog.Error("m", slog.String("host", redact.URLOrigin(ep.ServerURL))) // CLEAN
	slog.Error("m", slog.Any("err", redact.ErrorURL(ue)))                // CLEAN
	p := redact.Path(s.Path)
	slog.Error("m", slog.String("path", p)) // CLEAN
}
`,
	}
	dir := filepath.Join(t.TempDir(), "fixture")
	want := map[string]bool{}
	for name, body := range files {
		path := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		for i, l := range strings.Split(body, "\n") {
			if strings.Contains(l, "// LEAK") {
				want[fmt.Sprintf("%s:%d", filepath.Base(name), i+1)] = true
			}
		}
	}
	hits, sanitised, converged := endpointURLScan(loadPackages(t, dir), map[string]bool{"fixture/redact.URLOrigin": true, "fixture/redact.ErrorURL": true})
	if len(want) != 19 || !converged {
		t.Fatalf("SETUP: %d lines with a leak, want 19; converged: %v", len(want), converged)
	}
	for _, h := range hits {
		at := strings.SplitN(h[strings.Index(h, "/")+1:], ": ", 2)[0]
		if !want[at] {
			t.Errorf("RED: a clean line is reported: %s", h)
		}
		delete(want, at)
	}
	for at := range want {
		t.Errorf("RED: the leak in %s is not reported", at)
	}
	if sanitised != 1 {
		t.Errorf("RED: %d lines with a cleaned URL, want 1", sanitised)
	}
}
