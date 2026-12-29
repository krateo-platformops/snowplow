package redact

// log_guard_outputs_test.go follows three kinds of text to every place snowplow
// writes to: a log line, a klog line, a print, a span (attribute, error, event, name,
// status), a metric label, a debug variable, a panic.
//
//   - THE TEXT OF AN API SERVER'S ANSWER: the Message of a Status, also when it
//     was put into a new error or string. An admission webhook, a validation
//     error or a conversion can quote the object that was sent.
//     A Status that fmt prints, or its own String(), is that text too.
//   - A BODY: what io.ReadAll read or io.Copy put into a buffer, the raw answer
//     of a client-go request (DoRaw, Result.Raw), a token of a JSON decoder, a
//     YAML or JSON conversion, and the payload of a call snowplow makes.
//   - THE ENVIRONMENT, read whole (os.Environ): a value can come from a Secret.
//
// None may be written, whole or in part. A length and a digest may: that is
// redact.UpstreamStatus, redact.UpstreamErr and redact.Digest.
//
// WHY A SECOND RULE BESIDE log_guard_upstream_test.go. That one works on the
// type of the logged value: an error must go through redact.UpstreamErr. It is
// blind to an error whose text was copied out of a Status with %s: UpstreamErr
// finds no Status in the chain and prints the text. So the origin is followed
// here, over the whole module, through locals, parameters, results and fields.
//
// RULES
//
//	R1  no value of these origins reaches an output, nor a redact function that
//	    prints text (UpstreamErr, Err, ErrorText, ErrSample, OwnSample).
//	R2  an error is not turned into the text of a NEW error (%s, %v, .Error())
//	    when that new error reaches an output: wrap it with %w. The text is
//	    followed through locals, parameters and results, and into the literal
//	    of an error type that has no Unwrap. A struct with a field that a literal
//	    filled with such a text is not logged whole.
//	R3  a log line does not print redact.Err: it is the text of a Status too.
//	R4  the identity rules of log_guard_test.go hold for the other outputs.
//	R5  a log line, a klog line and a panic do not hold the TEXT of an error (as
//	    in R2): log redact.UpstreamErr(err), panic with an error that wraps it.
//	R6  a span records no error (RecordError writes its text).
//
// LIMITS, said plainly. A value that was decoded (JSON into a map or a struct)
// is not followed: the typed scan refuses to log such a value. A JSON token is
// followed until it is asserted to a type: then it is a decoded value. The
// export of the audit records is not an output here: they hold identities, and
// what was sent, on purpose. What a client library logs by itself is not in this
// module's code: internal/clientgolog withholds it, held by that package's tests.
// A value is lost in an interface other than error, in a map or a channel, in
// the parameter of a function VALUE and behind an interface's method. What a
// debug page answers is not looked at. Files behind a build tag are not loaded. One variable read
// by its name (os.Getenv) is not followed: most are settings a line may show.
// The reason and the evaluation error of an access review are not followed; the
// one line that has them (rbac.UserCanE) is covered by its own test,
// TestAccessReview_ItsExplanationIsNotLogged.
//
// The text of an error (R2) is followed less far than the origins: a field
// is seen where a literal fills it, and only in an error type or in a struct
// that is logged whole; a slice, a map or a builder loses the text. An error
// type WITH an Unwrap is trusted: the Status behind it is found, but when there
// is none, its own text is printed. R5 does not look at a print, at a field
// that is read, at the text a caller declares to be its own (ownSample, Bump),
// nor inside a log handler, which rewrites what a checked line already holds. R3
// sees redact.Err only where it is called inside the log call.

import (
	"fmt"
	"go/ast"
	"go/constant"
	"go/token"
	"go/types"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"golang.org/x/tools/go/packages"
)

type outputCfg struct {
	upstream  upstreamCfg       // the Status types
	redactPkg string            // this package
	attrPkg   string            // OpenTelemetry's attribute package
	tracePkg  string            // OpenTelemetry's trace package
	payload   string            // a field Payload of a type below this path is a body
	bodies    map[string]bool   // "pkgpath.Func" (or a method's name) whose first result is a body
	klog      map[string]bool   // the packages whose calls write a klog line
	allow     map[string]string // "pkgpath.Func" that returns only text of its own -> why
}

var outputProd = outputCfg{
	upstream:  upstreamProd,
	redactPkg: "github.com/krateo-platformops/snowplow/internal/redact",
	attrPkg:   "go.opentelemetry.io/otel/attribute",
	tracePkg:  "go.opentelemetry.io/otel/trace",
	payload:   "github.com/krateo-platformops/plumbing/",
	bodies: map[string]bool{
		"k8s.io/client-go/rest.DoRaw": true, "k8s.io/client-go/rest.Raw": true,
		"sigs.k8s.io/yaml.YAMLToJSON": true, "sigs.k8s.io/yaml.JSONToYAML": true,
	},
	klog: map[string]bool{
		"k8s.io/klog/v2": true, "github.com/go-logr/logr": true, "k8s.io/apimachinery/pkg/util/runtime": true,
	},
	allow: map[string]string{
		"github.com/krateo-platformops/snowplow.envNames":                                              "the names of the variables, cut before the first =: TestLogEnvironment_NamesOnly",
		"github.com/krateo-platformops/snowplow/internal/resolvers/crds/schema.validateCustomResource": "it CAN quote a value of the widget (an enum, a pattern). Its only caller marks it InvalidStatusError, and widgets.Resolve makes a 400 Status of that, so a line gets its digest: TestSeedLine_NamesTheStepAndNotTheQuotedValue",
	},
}

const (
	fromStatus = "the text of an API server's answer"
	fromBody   = "a body"
	fromEnv    = "the environment, whose values can be secrets"
	fromError  = "the text of another error (wrap it with %w)"
)

// textFunctions of this package print what they are given.
var textFunctions = map[string]bool{"UpstreamErr": true, "Err": true, "ErrorText": true, "ErrSample": true, "OwnSample": true}

// passThrough are the packages whose functions hand a text on.
var passThrough = map[string]bool{
	"fmt": true, "errors": true, "strings": true, "bytes": true, "strconv": true, "slices": true,
	"encoding/json": true, "encoding/base64": true, "encoding/hex": true,
	"github.com/krateo-platformops/plumbing/ptr": true,
}

const flowMaxPasses = 24

// textFlow is the module-wide state: which object (a local, a parameter, a
// field) and which result of a function carries a followed text, and from where.
type textFlow struct {
	c     outputCfg
	p     *packages.Package
	held  map[types.Object]string
	quote map[types.Object]bool // a local or a parameter made of an error's text
	ret   map[*types.Func]map[int]string
	// quoteRet: the results of a function that are made of an error's text.
	quoteRet map[*types.Func]map[int]bool
	// quoteField: a struct's field that a literal fills with an error's text.
	quoteField map[types.Object]bool
}

func (g *textFlow) typeOf(e ast.Expr) types.Type { return g.p.TypesInfo.Types[e].Type }

func (g *textFlow) isStatus(t types.Type) bool { return t != nil && g.c.upstream.upstreamType(t) }

func isNamedType(t types.Type, pkg string, names ...string) bool {
	n, ok := t.(*types.Named)
	if !ok || n.Obj().Pkg() == nil || n.Obj().Pkg().Path() != pkg {
		return false
	}
	for _, name := range names {
		if n.Obj().Name() == name {
			return true
		}
	}
	return false
}

// carries reports whether a value of type t can hold a followed text: a string,
// bytes, an error, a slice of them or a pointer to one, a string builder. A
// Status is not one: it is logged as a digest, and its Message is an origin.
func (g *textFlow) carries(t types.Type) bool { return g.carriesTo(t, 0) }

func (g *textFlow) carriesTo(t types.Type, depth int) bool {
	if t == nil || depth > 3 || g.isStatus(t) {
		return false
	}
	if isErrorType(t) || isNamedType(t, "strings", "Builder") || isNamedType(t, "bytes", "Buffer") || isJSONToken(t) {
		return true
	}
	switch u := t.Underlying().(type) {
	case *types.Basic:
		return u.Info()&types.IsString != 0
	case *types.Pointer:
		return g.carriesTo(u.Elem(), depth+1)
	case *types.Slice:
		if b, ok := u.Elem().Underlying().(*types.Basic); ok {
			return b.Info()&types.IsString != 0 || b.Kind() == types.Uint8 || b.Kind() == types.Int32
		}
		return g.carriesTo(u.Elem(), depth+1)
	}
	return false
}

// isJSONToken: json.Token is an interface, and what a decoder's Token returns.
func isJSONToken(t types.Type) bool { return isNamedType(t, "encoding/json", "Token") }

func (g *textFlow) callee(c *ast.CallExpr) *types.Func {
	f := ast.Unparen(c.Fun)
	switch x := f.(type) { // a generic instantiation
	case *ast.IndexExpr:
		f = x.X
	case *ast.IndexListExpr:
		f = x.X
	}
	var id *ast.Ident
	switch x := f.(type) {
	case *ast.Ident:
		id = x
	case *ast.SelectorExpr:
		id = x.Sel
	}
	if id == nil {
		return nil
	}
	fn, _ := g.p.TypesInfo.Uses[id].(*types.Func)
	if fn != nil {
		fn = fn.Origin()
	}
	return fn
}

func pkgPathOf(fn *types.Func) string {
	if fn == nil || fn.Pkg() == nil {
		return ""
	}
	return fn.Pkg().Path()
}

func (g *textFlow) isBuiltin(c *ast.CallExpr, name string) bool {
	id, ok := ast.Unparen(c.Fun).(*ast.Ident)
	if !ok || id.Name != name {
		return false
	}
	_, ok = g.p.TypesInfo.Uses[id].(*types.Builtin)
	return ok
}

// origin returns where the followed text in e comes from ("" when e has none).
func (g *textFlow) origin(e ast.Expr) string {
	if e == nil {
		return ""
	}
	e = ast.Unparen(e)
	if tv, ok := g.p.TypesInfo.Types[e]; ok && (tv.Value != nil || g.isStatus(tv.Type)) {
		return ""
	}
	switch v := e.(type) {
	case *ast.Ident:
		return g.held[g.p.TypesInfo.ObjectOf(v)]
	case *ast.SelectorExpr:
		sel, ok := g.p.TypesInfo.Selections[v]
		if !ok { // pkg.Name
			return g.held[g.p.TypesInfo.ObjectOf(v.Sel)]
		}
		f, isVar := sel.Obj().(*types.Var)
		if sel.Kind() != types.FieldVal || !isVar {
			return ""
		}
		return g.fieldOrigin(f, g.typeOf(v.X))
	case *ast.StarExpr:
		return g.origin(v.X)
	case *ast.UnaryExpr:
		if v.Op == token.AND {
			return g.origin(v.X)
		}
	case *ast.BinaryExpr:
		if v.Op == token.ADD {
			if o := g.origin(v.X); o != "" {
				return o
			}
			return g.origin(v.Y)
		}
	case *ast.IndexExpr:
		return g.origin(v.X)
	case *ast.SliceExpr:
		return g.origin(v.X)
	case *ast.TypeAssertExpr:
		if isJSONToken(g.typeOf(v.X)) {
			return "" // a decoded value
		}
		return g.origin(v.X)
	case *ast.CompositeLit:
		for _, el := range v.Elts {
			if kv, ok := el.(*ast.KeyValueExpr); ok {
				el = kv.Value
			}
			if o := g.origin(el); o != "" {
				return o
			}
		}
		if g.flattens(v) {
			return fromError
		}
	case *ast.CallExpr:
		return g.results(v)[0]
	}
	return ""
}

func (g *textFlow) fieldOrigin(f *types.Var, holder types.Type) string {
	if f.Name() == "Message" && g.isStatus(holder) {
		return fromStatus
	}
	if f.Name() == "Payload" && f.Pkg() != nil && strings.HasPrefix(f.Pkg().Path()+"/", g.c.payload) {
		return fromBody
	}
	return g.held[f.Origin()]
}

func (g *textFlow) anyOrigin(args []ast.Expr) string {
	for _, a := range args {
		if o := g.origin(a); o != "" {
			return o
		}
	}
	return ""
}

// flattens reports whether cl is an error that holds another one's text, or
// the other one itself, and has no Unwrap: the Status behind it is lost, and
// UpstreamErr prints the text.
func (g *textFlow) flattens(cl *ast.CompositeLit) bool {
	t := g.typeOf(cl)
	if t == nil {
		return false
	}
	if _, isStruct := t.Underlying().(*types.Struct); !isStruct {
		return false
	}
	ptr := types.NewPointer(t)
	if !isErrorType(t) && !isErrorType(ptr) || types.NewMethodSet(ptr).Lookup(nil, "Unwrap") != nil {
		return false
	}
	for _, el := range cl.Elts {
		if kv, ok := el.(*ast.KeyValueExpr); ok {
			el = kv.Value
		}
		if et := g.typeOf(el); et != nil && isErrorType(et) || g.quotesError(el) {
			return true
		}
	}
	return false
}

// textField names a field of a struct logged whole that holds a followed text
// or an error's ("" when it has none).
func (g *textFlow) textField(t types.Type, depth int) string {
	if t == nil || depth > 4 || g.isStatus(t) || isErrorType(t) || isSlogType(t) {
		return ""
	}
	switch u := t.Underlying().(type) {
	case *types.Pointer:
		return g.textField(u.Elem(), depth+1)
	case *types.Slice:
		return g.textField(u.Elem(), depth+1)
	case *types.Array:
		return g.textField(u.Elem(), depth+1)
	case *types.Map:
		return g.textField(u.Elem(), depth+1)
	case *types.Struct:
		if rendersItself(t) {
			return ""
		}
		for i := 0; i < u.NumFields(); i++ {
			f := u.Field(i)
			if g.quoteField[f.Origin()] || g.held[f.Origin()] != "" {
				return f.Name()
			}
			if name := g.textField(f.Type(), depth+1); name != "" {
				return f.Name() + "." + name
			}
		}
	}
	return ""
}

// isText reports whether t can hold an error's text and is not an error.
func (g *textFlow) isText(t types.Type) bool { return t != nil && !isErrorType(t) && g.carries(t) }

func (g *textFlow) markQuote(o types.Object) bool {
	if o == nil || g.quote[o] || !g.isText(o.Type()) {
		return false
	}
	g.quote[o] = true
	return true
}

func (g *textFlow) markField(f *types.Var, val ast.Expr) bool {
	if g.quoteField[f] || !g.isText(f.Type()) || !g.quotesError(val) {
		return false
	}
	g.quoteField[f] = true
	return true
}

// quotedResults are the results of a call that are made of an error's text.
func (g *textFlow) quotedResults(c *ast.CallExpr) map[int]bool {
	fn := g.callee(c)
	pkg := pkgPathOf(fn)
	if fn == nil || pkg == g.c.redactPkg || g.c.allow[pkg+"."+fn.Name()] != "" {
		return nil
	}
	return g.quoteRet[fn]
}

// quotesError reports whether e is the TEXT of an error: err.Error(), an error
// formatted by fmt, or what a concatenation, a string function, a local, a
// parameter or a function's result makes of one.
func (g *textFlow) quotesError(e ast.Expr) bool {
	e = ast.Unparen(e)
	if tv, ok := g.p.TypesInfo.Types[e]; ok && tv.Value != nil {
		return false
	}
	switch v := e.(type) {
	case *ast.Ident:
		return g.quote[g.p.TypesInfo.ObjectOf(v)]
	case *ast.BinaryExpr:
		return v.Op == token.ADD && (g.quotesError(v.X) || g.quotesError(v.Y))
	case *ast.SliceExpr:
		return g.quotesError(v.X)
	case *ast.IndexExpr:
		return g.isText(g.typeOf(v)) && g.quotesError(v.X)
	case *ast.CallExpr:
		if tv, ok := g.p.TypesInfo.Types[v.Fun]; ok && tv.IsType() { // a conversion
			return len(v.Args) == 1 && g.isText(tv.Type) && g.quotesError(v.Args[0])
		}
		if sel, ok := ast.Unparen(v.Fun).(*ast.SelectorExpr); ok && sel.Sel.Name == "Error" && len(v.Args) == 0 {
			t := g.typeOf(sel.X)
			return t != nil && isErrorType(t)
		}
		if fn := g.callee(v); pkgPathOf(fn) == "fmt" && strings.HasPrefix(fn.Name(), "Sprint") {
			for _, a := range v.Args {
				if t := g.typeOf(a); t != nil && isErrorType(t) || g.quotesError(a) {
					return true
				}
			}
			return false
		}
		if pkg := pkgPathOf(g.callee(v)); (pkg == "strings" || pkg == "bytes") && g.isText(g.typeOf(v)) {
			for _, a := range v.Args {
				if g.quotesError(a) {
					return true
				}
			}
			return false
		}
		return g.quotedResults(v)[0]
	}
	return false
}

// formatVerbs returns the verb of each operand of a format string.
func formatVerbs(format string) []byte {
	var out []byte
	for i := 0; i < len(format); i++ {
		if format[i] != '%' {
			continue
		}
		for i++; i < len(format) && strings.IndexByte("+-# 0123456789.[]*", format[i]) >= 0; i++ {
			if format[i] == '*' {
				out = append(out, '*')
			}
		}
		if i < len(format) && format[i] != '%' {
			out = append(out, format[i])
		}
	}
	return out
}

// printed are the operands of a call to fmt whose value ends in the text: all of
// them, without those a constant format prints with %T.
func (g *textFlow) printed(c *ast.CallExpr, fn *types.Func) []ast.Expr {
	at, ok := map[string]int{"Errorf": 0, "Sprintf": 0, "Printf": 0, "Appendf": 1, "Fprintf": 1}[fn.Name()]
	if !ok || at >= len(c.Args) {
		return c.Args
	}
	tv := g.p.TypesInfo.Types[c.Args[at]]
	if tv.Value == nil || tv.Value.Kind() != constant.String {
		return c.Args
	}
	verbs := formatVerbs(constant.StringVal(tv.Value))
	out := append([]ast.Expr{}, c.Args[:at+1]...)
	for i, a := range c.Args[at+1:] {
		if i >= len(verbs) || verbs[i] != 'T' {
			out = append(out, a)
		}
	}
	return out
}

// printedOrigin is the origin of what a call to fmt prints: an operand's own, or
// a Status, which fmt prints with its Message.
func (g *textFlow) printedOrigin(c *ast.CallExpr, fn *types.Func) string {
	args := g.printed(c, fn)
	if o := g.anyOrigin(args); o != "" {
		return o
	}
	for _, a := range args {
		if t := g.typeOf(a); g.isStatus(t) && !isErrorType(t) {
			return fromStatus
		}
	}
	return ""
}

// errorfOrigin is the origin of fmt.Errorf's result: an operand's own, or R2.
func (g *textFlow) errorfOrigin(c *ast.CallExpr, fn *types.Func) string {
	if len(c.Args) == 0 {
		return ""
	}
	if o := g.printedOrigin(c, fn); o != "" {
		return o
	}
	var verbs []byte
	if tv := g.p.TypesInfo.Types[c.Args[0]]; tv.Value != nil && tv.Value.Kind() == constant.String {
		verbs = formatVerbs(constant.StringVal(tv.Value))
	}
	for i, a := range c.Args[1:] {
		if i < len(verbs) && verbs[i] == 'w' {
			continue
		}
		if i < len(verbs) && verbs[i] == 'T' {
			continue
		}
		if t := g.typeOf(a); t != nil && isErrorType(t) || g.quotesError(a) {
			return fromError
		}
	}
	return ""
}

// results is the origin of each result of a call.
func (g *textFlow) results(c *ast.CallExpr) map[int]string {
	if tv, ok := g.p.TypesInfo.Types[c.Fun]; ok && tv.IsType() { // a conversion
		return map[int]string{0: g.anyOrigin(c.Args)}
	}
	if g.isBuiltin(c, "append") {
		return map[int]string{0: g.anyOrigin(c.Args)}
	}
	fn := g.callee(c)
	if fn == nil {
		return nil
	}
	sel, isSel := ast.Unparen(c.Fun).(*ast.SelectorExpr)
	if isSel && fn.Name() == "Error" && len(c.Args) == 0 {
		if o := g.origin(sel.X); o != "" {
			return map[int]string{0: o}
		}
	}
	if isSel && fn.Name() == "String" && len(c.Args) == 0 && g.isStatus(g.typeOf(sel.X)) {
		return map[int]string{0: fromStatus}
	}
	pkg := pkgPathOf(fn)
	if g.c.allow[pkg+"."+fn.Name()] != "" {
		return nil
	}
	switch {
	case pkg == g.c.redactPkg:
		if fn.Name() == "ErrorURL" { // the same error, its URLs cleaned
			return map[int]string{0: g.anyOrigin(c.Args)}
		}
		return nil
	case pkg == "io" && fn.Name() == "ReadAll", pkg == "net/http/httputil" && strings.HasPrefix(fn.Name(), "Dump"),
		g.c.bodies[pkg+"."+fn.Name()], pkg == "encoding/json" && fn.Name() == "Token":
		return map[int]string{0: fromBody}
	case pkg == "os" && fn.Name() == "Environ":
		return map[int]string{0: fromEnv}
	case pkg == "fmt" && fn.Name() == "Errorf":
		return map[int]string{0: g.errorfOrigin(c, fn)}
	case pkg == "errors" && fn.Name() == "New" && len(c.Args) == 1:
		if g.origin(c.Args[0]) == "" && g.quotesError(c.Args[0]) {
			return map[int]string{0: fromError}
		}
	}
	if passThrough[pkg] {
		o := g.anyOrigin(c.Args)
		if pkg == "fmt" {
			o = g.printedOrigin(c, fn)
		}
		if o == "" && isSel && g.p.TypesInfo.Selections[sel] != nil {
			o = g.origin(sel.X) // builder.String()
		}
		out := map[int]string{}
		sig := fn.Type().(*types.Signature)
		for i := 0; o != "" && i < sig.Results().Len(); i++ {
			t := g.typeOf(c) // the instantiated type
			if tup, ok := t.(*types.Tuple); ok {
				t = tup.At(i).Type()
			}
			// the error of json.Unmarshal(body) is not the body
			if g.carries(t) && (!isErrorType(t) || pkg == "fmt" || pkg == "errors") {
				out[i] = o
			}
		}
		return out
	}
	return g.ret[fn]
}

func (g *textFlow) holdObject(o types.Object, from string) bool {
	if o == nil || from == "" || o.Name() == "_" || g.held[o] != "" || !g.carries(o.Type()) {
		return false
	}
	g.held[o] = from
	return true
}

// hold records that an assignment's target holds the text.
func (g *textFlow) hold(lhs ast.Expr, from string) bool {
	if from == "" || lhs == nil {
		return false
	}
	switch v := ast.Unparen(lhs).(type) {
	case *ast.Ident:
		return g.holdObject(g.p.TypesInfo.ObjectOf(v), from)
	case *ast.SelectorExpr:
		if sel, ok := g.p.TypesInfo.Selections[v]; ok {
			if f, ok := sel.Obj().(*types.Var); ok && sel.Kind() == types.FieldVal && !g.isStatus(g.typeOf(v.X)) {
				return g.holdObject(f.Origin(), from)
			}
			return false
		}
		return g.holdObject(g.p.TypesInfo.ObjectOf(v.Sel), from)
	case *ast.StarExpr:
		return g.hold(v.X, from)
	case *ast.UnaryExpr:
		return g.hold(v.X, from)
	case *ast.IndexExpr:
		return g.hold(v.X, from)
	}
	return false
}

// holdFields records the fields a struct literal fills.
func (g *textFlow) holdFields(cl *ast.CompositeLit) bool {
	t := g.typeOf(cl)
	if t == nil || g.isStatus(t) {
		return false
	}
	st, ok := t.Underlying().(*types.Struct)
	if !ok {
		return false
	}
	changed := false
	for i, el := range cl.Elts {
		if kv, ok := el.(*ast.KeyValueExpr); ok {
			if id, ok := kv.Key.(*ast.Ident); ok {
				if f, ok := g.p.TypesInfo.Uses[id].(*types.Var); ok {
					changed = g.holdObject(f.Origin(), g.origin(kv.Value)) || changed
					changed = g.markField(f.Origin(), kv.Value) || changed
				}
			}
			continue
		}
		if i < st.NumFields() {
			changed = g.holdObject(st.Field(i).Origin(), g.origin(el)) || changed
			changed = g.markField(st.Field(i).Origin(), el) || changed
		}
	}
	return changed
}

// bind hands a call's arguments to the callee's parameters, and to a builder.
func (g *textFlow) bind(c *ast.CallExpr) bool {
	fn := g.callee(c)
	pkg := pkgPathOf(fn)
	if fn == nil || pkg == g.c.redactPkg {
		return false
	}
	if pkg == "fmt" && strings.HasPrefix(fn.Name(), "Fprint") && len(c.Args) > 1 {
		return g.hold(c.Args[0], g.printedOrigin(c, fn))
	}
	if pkg == "io" && strings.HasPrefix(fn.Name(), "Copy") && len(c.Args) > 1 {
		return g.hold(c.Args[0], fromBody)
	}
	if sel, ok := ast.Unparen(c.Fun).(*ast.SelectorExpr); ok && (pkg == "strings" || pkg == "bytes") && strings.HasPrefix(fn.Name(), "Write") {
		return g.hold(sel.X, g.anyOrigin(c.Args))
	} else if ok && pkg == "bytes" && fn.Name() == "ReadFrom" {
		return g.hold(sel.X, fromBody)
	}
	changed := false
	params := fn.Type().(*types.Signature).Params()
	variadic := fn.Type().(*types.Signature).Variadic()
	for i, a := range c.Args {
		if variadic && i >= params.Len() {
			i = params.Len() - 1
		}
		if i < params.Len() {
			changed = g.holdObject(params.At(i), g.origin(a)) || changed
			if g.quotesError(a) {
				changed = g.markQuote(params.At(i)) || changed
			}
		}
	}
	return changed
}

// pass runs once over a declaration and reports whether anything new was found.
func (g *textFlow) pass(d ast.Decl) bool {
	changed := false
	var fn *types.Func
	if fd, ok := d.(*ast.FuncDecl); ok {
		fn, _ = g.p.TypesInfo.Defs[fd.Name].(*types.Func)
	}
	inner := map[ast.Node]bool{} // the returns of a function literal are not fn's
	returns := func(i int, from string) {
		if from == "" || g.ret[fn][i] != "" {
			return
		}
		if g.ret[fn] == nil {
			g.ret[fn] = map[int]string{}
		}
		g.ret[fn][i] = from
		changed = true
	}
	quotes := func(i int) {
		if g.quoteRet[fn][i] || !g.isText(fn.Type().(*types.Signature).Results().At(i).Type()) {
			return
		}
		if g.quoteRet[fn] == nil {
			g.quoteRet[fn] = map[int]bool{}
		}
		g.quoteRet[fn][i] = true
		changed = true
	}
	assign := func(lhs []ast.Expr, rhs []ast.Expr) {
		if len(lhs) != len(rhs) {
			if len(rhs) == 1 {
				if c, ok := ast.Unparen(rhs[0]).(*ast.CallExpr); ok {
					for i, from := range g.results(c) {
						if i < len(lhs) {
							changed = g.hold(lhs[i], from) || changed
						}
					}
					for i := range g.quotedResults(c) {
						if id, ok := ast.Unparen(lhs[i]).(*ast.Ident); ok {
							changed = g.markQuote(g.p.TypesInfo.ObjectOf(id)) || changed
						}
					}
				} else {
					changed = g.hold(lhs[0], g.origin(rhs[0])) || changed // v, ok := x.(T)
				}
			}
			return
		}
		for i := range rhs {
			changed = g.hold(lhs[i], g.origin(rhs[i])) || changed
			if id, ok := ast.Unparen(lhs[i]).(*ast.Ident); ok && g.quotesError(rhs[i]) {
				changed = g.markQuote(g.p.TypesInfo.ObjectOf(id)) || changed
			}
		}
	}
	ast.Inspect(d, func(n ast.Node) bool {
		switch s := n.(type) {
		case *ast.FuncLit:
			ast.Inspect(s.Body, func(m ast.Node) bool {
				if r, ok := m.(*ast.ReturnStmt); ok {
					inner[r] = true
				}
				return true
			})
		case *ast.CallExpr:
			changed = g.bind(s) || changed
		case *ast.CompositeLit:
			changed = g.holdFields(s) || changed
		case *ast.AssignStmt:
			assign(s.Lhs, s.Rhs)
		case *ast.ValueSpec:
			names := make([]ast.Expr, len(s.Names))
			for i, id := range s.Names {
				names[i] = id
			}
			assign(names, s.Values)
		case *ast.RangeStmt:
			changed = g.hold(s.Value, g.origin(s.X)) || changed
		case *ast.ReturnStmt:
			if fn == nil || inner[s] {
				return true
			}
			res := fn.Type().(*types.Signature).Results()
			switch {
			case len(s.Results) == 0:
				for i := 0; i < res.Len(); i++ {
					returns(i, g.held[res.At(i)])
					if g.quote[res.At(i)] {
						quotes(i)
					}
				}
			case len(s.Results) == 1 && res.Len() > 1:
				if c, ok := ast.Unparen(s.Results[0]).(*ast.CallExpr); ok {
					for i, from := range g.results(c) {
						returns(i, from)
					}
					for i := range g.quotedResults(c) {
						quotes(i)
					}
				}
			default:
				for i, r := range s.Results {
					if i < res.Len() && g.carries(res.At(i).Type()) {
						returns(i, g.origin(r))
						if g.quotesError(r) {
							quotes(i)
						}
					}
				}
			}
		}
		return true
	})
	return changed
}

const klogLine = "a klog line"

// outputArgs are the expressions a call writes out, and the name of the output.
func (g *textFlow) outputArgs(c *ast.CallExpr) (string, []ast.Expr) {
	fn := g.callee(c)
	name := ""
	if fn != nil {
		name = fn.Name()
	}
	switch pkg := pkgPathOf(fn); {
	case g.isBuiltin(c, "panic"):
		return "a panic", c.Args
	case pkg == "net/http":
		return "", nil // http.Error answers the caller
	case pkg == g.c.redactPkg:
		if textFunctions[name] {
			return "redact." + name, c.Args
		}
		return "", nil
	case pkg == g.c.attrPkg:
		return "a span attribute or metric label", c.Args
	case pkg == g.c.tracePkg:
		switch name {
		case "SetStatus", "AddEvent", "SetName", "RecordError":
			return "a span (" + name + ")", c.Args
		case "Start":
			return "a span's name", c.Args[min(1, len(c.Args)):]
		}
		return "", nil
	case pkg == "expvar":
		return "a debug variable", c.Args
	case g.c.klog[pkg]:
		return klogLine, c.Args
	}
	return "a log line or print", sinkArgs(c)
}

// identityOf applies the identity rules of log_guard_test.go to an output that
// is not a log line (R4).
func (g *textFlow) identityOf(c *ast.CallExpr, args []ast.Expr) string {
	s := &scanner{fset: g.p.Fset}
	if fn := g.callee(c); pkgPathOf(fn) == g.c.attrPkg {
		key, val := ast.Expr(nil), ast.Expr(nil)
		if sel, ok := ast.Unparen(c.Fun).(*ast.SelectorExpr); ok && g.p.TypesInfo.Selections[sel] != nil {
			key = sel.X // attribute.Key("k").String(v)
			if k, ok := ast.Unparen(key).(*ast.CallExpr); ok && len(k.Args) == 1 {
				key = k.Args[0]
			}
			if len(args) == 1 {
				val = args[0]
			}
		} else if len(args) == 2 {
			key, val = args[0], args[1]
		}
		if val == nil {
			return ""
		}
		k := ""
		if tv := g.p.TypesInfo.Types[key]; tv.Value != nil && tv.Value.Kind() == constant.String {
			k = constant.StringVal(tv.Value)
		}
		s.checkAttr(c, k, val)
	} else {
		for _, a := range args {
			if src := labelledIdentity(a); src != "" {
				s.add(a, "an identity label (%s)", src)
			} else if src := s.identityExpr(a); src != "" {
				s.add(a, "identity source %s", src)
			}
		}
	}
	if len(s.findings) == 0 {
		return ""
	}
	return s.findings[0].what
}

type outputReport struct {
	hits      []string
	converged bool
	digested  int // texts of a Status that went through redact as they should
	bodies    int // io.ReadAll calls seen
}

func outputScan(pkgs []*packages.Package, cfg outputCfg) outputReport {
	type decl struct {
		p *packages.Package
		d ast.Decl
	}
	var decls []decl
	for _, p := range pkgs {
		if p.PkgPath == cfg.redactPkg {
			continue // it is the one that may see the text; what goes in is checked at the call
		}
		for _, f := range p.Syntax {
			name := p.Fset.Position(f.Pos()).Filename
			if strings.HasSuffix(name, "_test.go") || devToolFile(name) {
				continue
			}
			for _, d := range f.Decls {
				decls = append(decls, decl{p, d})
			}
		}
	}
	g := &textFlow{c: cfg, held: map[types.Object]string{}, quote: map[types.Object]bool{}, ret: map[*types.Func]map[int]string{}, quoteRet: map[*types.Func]map[int]bool{}, quoteField: map[types.Object]bool{}}
	rep := outputReport{}
	for i := 0; i < flowMaxPasses && !rep.converged; i++ {
		rep.converged = true
		for _, d := range decls {
			g.p = d.p
			if g.pass(d.d) {
				rep.converged = false
			}
		}
	}
	seen := map[string]bool{}
	for _, d := range decls {
		g.p = d.p
		handler := g.ofLogHandler(d.d)
		ast.Inspect(d.d, func(n ast.Node) bool {
			c, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			add := func(at ast.Node, format string, a ...any) {
				pos := d.p.Fset.Position(at.Pos())
				h := fmt.Sprintf("%s/%s:%d: ", filepath.Base(filepath.Dir(pos.Filename)), filepath.Base(pos.Filename), pos.Line) + fmt.Sprintf(format, a...)
				if !seen[h] {
					seen[h] = true
					rep.hits = append(rep.hits, h)
				}
			}
			fn := g.callee(c)
			if pkgPathOf(fn) == "io" && fn.Name() == "ReadAll" {
				rep.bodies++
			}
			if pkgPathOf(fn) == cfg.redactPkg && !textFunctions[fn.Name()] && g.anyOrigin(c.Args) == fromStatus {
				rep.digested++
			}
			out, args := g.outputArgs(c)
			for _, a := range args {
				t := g.typeOf(a)
				if t != nil && isSlogType(t) {
					continue // its own constructor is checked
				}
				if o := g.origin(a); o != "" {
					add(a, "%s gets %s: write its length and digest (redact.UpstreamStatus, redact.UpstreamErr of the wrapped error, redact.Digest)", out, o)
				}
				if (out == "a panic" || out == klogLine || out == "a log line or print" && isLogCall(c) && !handler) && g.quotesError(a) {
					add(a, "%s holds the text of an error: log redact.UpstreamErr(err), panic with an error that wraps it", out)
				}
				if out == "a log line or print" {
					if f := g.textField(t, 0); f != "" {
						add(a, "a log line prints a struct whose field %s holds the text of an error or a followed text: log the fields that do not", f)
					}
					if in, ok := ast.Unparen(a).(*ast.CallExpr); ok && pkgPathOf(g.callee(in)) == cfg.redactPkg && g.callee(in).Name() == "Err" && !isPrint(c) {
						add(a, "a log line prints redact.Err, the text of a Status too: use redact.UpstreamErr(err)")
					}
				}
			}
			switch pkgPathOf(fn) {
			case cfg.attrPkg, cfg.tracePkg, "expvar":
				if out == "" {
					return true
				}
				if fn.Name() == "RecordError" {
					add(c, "a span records an error: its text goes to the trace")
				}
				for _, a := range args {
					if t := g.typeOf(a); fn.Name() != "RecordError" && t != nil && isErrorType(t) || g.quotesError(a) {
						add(a, "%s gets the text of an error", out)
					}
				}
				if what := g.identityOf(c, args); what != "" {
					add(c, "%s: %s", out, what)
				}
			}
			return true
		})
	}
	sort.Strings(rep.hits)
	return rep
}

// isLogCall reports whether a call sinkArgs knows is a log line or a slog value:
// not a print, nor one that takes snowplow's own text (Bump, ownSample).
func isLogCall(c *ast.CallExpr) bool {
	sel, ok := c.Fun.(*ast.SelectorExpr)
	return ok && sel.Sel.Name != "Bump" && !isPrint(c)
}

// ofLogHandler reports whether d is a method of a slog.Handler.
func (g *textFlow) ofLogHandler(d ast.Decl) bool {
	fd, ok := d.(*ast.FuncDecl)
	if !ok || fd.Recv == nil {
		return false
	}
	fn, _ := g.p.TypesInfo.Defs[fd.Name].(*types.Func)
	if fn == nil {
		return false
	}
	methods := types.NewMethodSet(fn.Type().(*types.Signature).Recv().Type())
	for _, name := range []string{"Enabled", "Handle", "WithAttrs", "WithGroup"} {
		if methods.Lookup(nil, name) == nil {
			return false
		}
	}
	return true
}

func isPrint(c *ast.CallExpr) bool {
	pkg, name := calleeName(c.Fun)
	_, ok := printSinks[pkg+"."+name]
	return ok
}

func TestLogGuard_NoOutputCarriesAnAPIServersTextOrABody(t *testing.T) {
	if testing.Short() {
		t.Skip("type-checks the whole module")
	}
	pkgs := loadPackages(t, filepath.Join("..", ".."))
	if len(pkgs) < 20 {
		t.Fatalf("NON-VACUITY: only %d packages loaded", len(pkgs))
	}
	rep := outputScan(pkgs, outputProd)
	if !rep.converged {
		t.Errorf("RED: NON-VACUITY: no fixed point after %d passes: the list below is incomplete", flowMaxPasses)
	}
	for _, h := range rep.hits {
		t.Errorf("RED: %s", h)
	}
	// A scan that no longer recognises its origins reports nothing and looks healthy.
	if rep.digested < 4 || rep.bodies < 8 {
		t.Errorf("RED: NON-VACUITY: %d texts of a Status seen on their way into redact (want 4 or more), %d io.ReadAll (want 8 or more)", rep.digested, rep.bodies)
	}
	for name := range outputProd.allow {
		found := false
		for _, p := range pkgs {
			if i := strings.LastIndex(name, "."); p.PkgPath == name[:i] && p.Types.Scope().Lookup(name[i+1:]) != nil {
				found = true
			}
		}
		if !found {
			t.Errorf("RED: the allow-list names %s, which does not exist: remove the entry", name)
		}
	}
}

// TestLogGuard_OutputScanDetectsEveryShape plants each leak once per output and
// per way the text can take, over a throwaway module, and asks that each clean
// neighbour stays clean.
func TestLogGuard_OutputScanDetectsEveryShape(t *testing.T) {
	files := map[string]string{
		"go.mod": "module fixture\n\ngo 1.22\n",
		"api/api.go": `package api
type Status struct{ Message, Reason string; Code int }
func (s *Status) String() string { return s.Message }
type StatusError struct{ ErrStatus Status }
func (e *StatusError) Error() string { return e.ErrStatus.Message }
func (e *StatusError) Status() Status { return e.ErrStatus }
`,
		"klog/klog.go": `package klog
func Errorf(format string, args ...any) {}
func ErrorS(err error, msg string, keysAndValues ...any) {}
`,
		"rest/rest.go": `package rest
type Request struct{}
func (r *Request) DoRaw(ctx any) ([]byte, error) { return nil, nil }
func (r *Request) Do(ctx any) Result { return Result{} }
type Result struct{}
func (r Result) Raw() ([]byte, error) { return nil, nil }
`,
		"yaml/yaml.go": `package yaml
func YAMLToJSON(y []byte) ([]byte, error) { return nil, nil }
`,
		"req/req.go": `package req
type Info struct{ Path string; Payload *string }
type Options struct{ Info; Name string }
`,
		"redact/redact.go": `package redact
import "log/slog"
type Sample struct{ Own string }
func (s Sample) LogAttr() slog.Attr { return slog.String("err", s.Own) }
func UpstreamErr(err error) slog.Attr { return slog.String("err", err.Error()) }
func UpstreamStatus(code int, reason, msg string) slog.Attr { return slog.Int("err", code) }
func StatusSample(code int, reason, msg string) Sample { return Sample{} }
func OwnSample(text string) Sample { return Sample{text} }
func ErrSample(err error) Sample { return Sample{err.Error()} }
func ErrorURL(err error) error { return err }
func Err(err error) string { return err.Error() }
func Digest(s string) string { return "d" }
`,
		"attribute/attribute.go": `package attribute
type Key string
type KeyValue struct{ K Key; V any }
func (k Key) String(v string) KeyValue { return KeyValue{k, v} }
func String(k, v string) KeyValue { return KeyValue{Key(k), v} }
func Int(k string, v int) KeyValue { return KeyValue{Key(k), v} }
`,
		"trace/trace.go": `package trace
import "fixture/attribute"
type Span interface {
	RecordError(err error)
	SetStatus(code int, description string)
	AddEvent(name string)
	SetName(name string)
	SetAttributes(kv ...attribute.KeyValue)
}
type Tracer interface{ Start(ctx any, name string) (any, Span) }
`,
		"store/store.go": `package store
// Rows keeps the errors of the items; another package logs them.
type Rows struct{ Errs []error }
type Failure struct{ err error }
func (f *Failure) Error() string { return f.err.Error() }
func NewFailure(err error) *Failure { return &Failure{err: err} }
func (r *Rows) Record(i int, err error) { r.Errs[i] = NewFailure(err) }
`,
		"f.go": `package fixture

import (
	"bytes"
	"encoding/json"
	"errors"
	"expvar"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"

	"fixture/api"
	"fixture/attribute"
	"fixture/klog"
	"fixture/redact"
	"fixture/req"
	"fixture/rest"
	"fixture/store"
	"fixture/trace"
	"fixture/yaml"
)

const keyUser = "user.name"

var counts = expvar.NewMap("m")

// ---- the text of a Status

func itemError(rows *store.Rows, res api.Status, id string) {
	msg := res.Message
	rows.Record(0, fmt.Errorf("api %s failed: %s", id, msg))
}

func logRows(l *slog.Logger, rows *store.Rows) {
	if joined := errors.Join(rows.Errs...); joined != nil {
		l.Debug("items failed", redact.UpstreamErr(joined)) // LEAK
	}
	for _, e := range rows.Errs {
		l.Debug("item failed", redact.UpstreamErr(e)) // LEAK
	}
	l.Debug("items failed", slog.Int("n", len(rows.Errs))) // CLEAN
}

func describe(res *api.Status) string { return "answered: " + strings.TrimSpace(res.Message) }

func named(res *api.Status) (out string, err error) {
	out = res.Message
	return
}

func both(res *api.Status) (string, error) { return named(res) }

func sayTo(l *slog.Logger, what string) {
	l.Info("m", slog.String("what", what)) // LEAK
}

func Status(l *slog.Logger, sp trace.Span, tr trace.Tracer, res *api.Status, se *api.StatusError) {
	l.Info("m", slog.String("what", describe(res))) // LEAK
	l.Info("m: " + describe(res)) // LEAK
	l.Info("m", "what", describe(res)) // LEAK
	s, _ := both(res)
	l.Info("m", slog.String("what", s)) // LEAK
	sayTo(l, res.Message)
	short := []rune(res.Message)[:8]
	l.Info("m", slog.String("what", string(short))) // LEAK
	var b strings.Builder
	b.WriteString(res.Message)
	l.Info("m", slog.String("what", b.String())) // LEAK
	fmt.Fprintln(os.Stderr, describe(res)) // LEAK
	_ = redact.OwnSample(res.Message) // LEAK
	_ = redact.ErrSample(errors.New(res.Message)) // LEAK
	_ = redact.UpstreamErr(redact.ErrorURL(fmt.Errorf("x: %s", res.Message))) // LEAK
	_ = redact.UpstreamErr(fmt.Errorf("outer: %w", errors.New(describe(res)))) // LEAK
	_ = attribute.String("what", describe(res)) // LEAK
	_ = attribute.Key("what").String(describe(res)) // LEAK
	sp.SetStatus(1, describe(res)) // LEAK
	sp.AddEvent(describe(res)) // LEAK
	sp.SetName(describe(res)) // LEAK
	tr.Start(nil, describe(res)) // LEAK
	counts.Add(describe(res), 1) // LEAK
	if res.Code == 0 {
		panic("no code: " + describe(res)) // LEAK
	}

	l.Info("m", redact.UpstreamStatus(res.Code, res.Reason, res.Message)) // CLEAN
	l.Info("m", redact.UpstreamErr(se)) // CLEAN
	l.Info("m", redact.UpstreamErr(fmt.Errorf("get: %w", se))) // CLEAN
	l.Info("m", redact.StatusSample(res.Code, res.Reason, res.Message).LogAttr()) // CLEAN
	l.Info("m", slog.String("digest", redact.Digest(res.Message)), slog.Int("bytes", len(res.Message))) // CLEAN
	l.Info("m", slog.String("reason", res.Reason)) // CLEAN
	answer := api.Status{Message: describe(res)}
	l.Info("m", redact.UpstreamErr(&api.StatusError{ErrStatus: answer})) // CLEAN
}

// ---- a new error made of another one's text

func Quoted(l *slog.Logger, sp trace.Span, err error) {
	l.Info("m", redact.UpstreamErr(fmt.Errorf("get: %v", err))) // LEAK
	l.Info("m", redact.UpstreamErr(fmt.Errorf("get %q: %s", "x", err.Error()))) // LEAK
	l.Info("m", redact.UpstreamErr(errors.New("get: " + err.Error()))) // LEAK
	msg := fmt.Sprintf("get: %v", err)
	l.Info("m", redact.UpstreamErr(errors.New(msg))) // LEAK
	l.Info("m", slog.String("err", redact.Err(err))) // LEAK
	l.Info("m", "err", redact.Err(err)) // LEAK
	sp.RecordError(err) // LEAK
	sp.SetStatus(1, err.Error()) // LEAK
	_ = attribute.String("what", err.Error()) // LEAK

	l.Info("m", redact.UpstreamErr(fmt.Errorf("get %q (%T): %w", "x", err, err))) // CLEAN
	l.Info("m", redact.UpstreamErr(errors.New("a text of our own"))) // CLEAN
	l.Info("m", redact.UpstreamErr(own(err))) // CLEAN (allow-listed)
	fmt.Fprintln(os.Stderr, "start:", redact.Err(err)) // CLEAN
	sp.SetStatus(1, "handler panic") // CLEAN
}

func own(err error) error { return errors.New("field: " + err.Error()) }

// ---- the text of another error behind a helper, a parameter or an error type

func say(err error) string { return "failed: " + strings.TrimSpace(err.Error()) }

func parts(err error) (int, string) { return 1, say(err) }

func refuse(why string) error { return errors.New(why) }

type unserved struct{ code int; why string }

func (e *unserved) Error() string { return e.why }

func flat(err error) error { return &unserved{1, err.Error()} }

type wrapped struct{ error }

type outcome struct{ Stage, Why string }

type verdict struct{ Stage, Reason string }

type kept struct{ text string; cause error }

func (e *kept) Error() string { return e.text }
func (e *kept) Unwrap() error { return e.cause }

func Helped(l *slog.Logger, sp trace.Span, err error) {
	l.Info("m", redact.UpstreamErr(errors.New(say(err)))) // LEAK
	_, text := parts(err)
	l.Info("m", redact.UpstreamErr(fmt.Errorf("get: %s", text))) // LEAK
	l.Info("m", redact.UpstreamErr(refuse(err.Error()))) // LEAK
	l.Info("m", redact.UpstreamErr(&unserved{why: err.Error()})) // LEAK
	l.Info("m", redact.UpstreamErr(flat(err))) // LEAK
	l.Info("m", redact.UpstreamErr(&wrapped{err})) // LEAK
	sp.SetStatus(1, say(err)) // LEAK
	rows := []outcome{{Stage: "a", Why: say(err)}}
	l.Info("m", slog.Any("rows", rows)) // LEAK

	l.Info("m", slog.String("what", say(err))) // LEAK
	l.Info("m: " + say(err)) // LEAK
	l.Info("m", "what", text) // LEAK
	noted(l, say(err))
	if err != nil {
		panic("x: " + say(err)) // LEAK
	}

	if text == "" {
		panic(fmt.Errorf("x: %w", err)) // CLEAN
	}
	fmt.Fprintln(os.Stderr, say(err)) // CLEAN
	l.Info("m", slog.Bool("closed", strings.Contains(err.Error(), "closed")), slog.Int("bytes", len(say(err)))) // CLEAN
	l.Info("m", slog.Any("rows", []verdict{{Stage: rows[0].Stage, Reason: "denied"}})) // CLEAN
	l.Info("m", redact.UpstreamErr(&kept{text: say(err), cause: err})) // CLEAN
	l.Info("m", redact.UpstreamErr(&unserved{why: "not served"})) // CLEAN
	l.Info("m", redact.UpstreamErr(errors.New("n " + strings.Repeat("x", len(say(err)))))) // CLEAN
}

func noted(l *slog.Logger, why string) {
	l.Info("m", slog.String("why", why)) // LEAK
}

// scrubber is a slog.Handler: it rewrites what a line already holds.
type scrubber struct{ slog.Handler }

func (h scrubber) attr(err error) slog.Attr { return slog.String("err", say(err)) } // CLEAN

// ---- a body

type call struct{ dat []byte }

func (c *call) read(r io.Reader) (err error) {
	c.dat, err = io.ReadAll(r)
	return err
}

func cut(data []byte, n int) string {
	s := string(data)
	if len(s) <= n {
		return s
	}
	return string([]rune(s)[:n]) + "..."
}

func Body(l *slog.Logger, r io.Reader, c *call, o req.Options, sp trace.Span) error {
	err := c.read(r)
	l.Debug("m", redact.UpstreamErr(err)) // CLEAN
	l.Debug("m", slog.String("data", cut(c.dat, 128))) // LEAK
	l.Debug("m", slog.Any("data", c.dat)) // LEAK
	l.Debug("m", slog.Any("data", json.RawMessage(c.dat))) // LEAK
	o.Payload = ptr(string(c.dat))
	l.Debug("m", slog.String("payload", *o.Payload)) // LEAK
	line := strings.Split(string(c.dat), "\n")[0]
	l.Debug("m", slog.String("first", line)) // LEAK
	fmt.Printf("%s\n", c.dat) // LEAK
	_ = attribute.String("first", line) // LEAK
	counts.Add(line, 1) // LEAK
	_ = redact.UpstreamErr(fmt.Errorf("cannot read %q", c.dat)) // LEAK

	var v struct{ Kind string }
	uerr := json.Unmarshal(c.dat, &v)
	l.Debug("m", redact.UpstreamErr(uerr), slog.String("kind", v.Kind)) // CLEAN
	l.Debug("m", slog.Int("bytes", len(c.dat)), slog.String("digest", redact.Digest(string(c.dat)))) // CLEAN
	l.Debug("m", slog.String("path", o.Path), slog.String("name", o.Name)) // CLEAN
	l.Debug("m", slog.Bool("empty", string(c.dat) == "")) // CLEAN
	sp.SetAttributes(attribute.Int("bytes", len(c.dat))) // CLEAN
	run := func() error { return errors.New(line) } // CLEAN: not this function's result
	_ = run
	return nil
}

func ptr(s string) *string { return &s }

func RawAnswer(l *slog.Logger, q *rest.Request) {
	raw, err := q.DoRaw(nil)
	l.Debug("m", slog.String("raw", string(raw))) // LEAK
	l.Debug("m", redact.UpstreamErr(err), slog.Int("bytes", len(raw))) // CLEAN
	again, _ := q.Do(nil).Raw()
	l.Debug("m", slog.String("raw", string(again))) // LEAK
}

func Copied(l *slog.Logger, r io.Reader) {
	var one, two, three bytes.Buffer
	_, _ = io.Copy(&one, r)
	l.Debug("m", slog.String("copied", one.String())) // LEAK
	_, _ = two.ReadFrom(r)
	l.Debug("m", slog.String("copied", two.String())) // LEAK
	three.WriteString("a text of our own")
	l.Debug("m", slog.String("copied", three.String())) // CLEAN
	_, _ = io.Copy(io.Discard, r)
}

func open(dec *json.Decoder) error {
	tok, err := dec.Token()
	if err != nil {
		return fmt.Errorf("read: %w", err)
	}
	if d, ok := tok.(json.Delim); !ok || d != '{' {
		return fmt.Errorf("expected an object, got %v", tok)
	}
	return nil
}

func typed(dec *json.Decoder) error {
	tok, _ := dec.Token()
	if _, ok := tok.(json.Delim); !ok {
		return fmt.Errorf("expected an object, got %T", tok)
	}
	return nil
}

func Decoded(l *slog.Logger, dec *json.Decoder) {
	l.Debug("m", redact.UpstreamErr(open(dec))) // LEAK
	l.Debug("m", redact.UpstreamErr(typed(dec))) // CLEAN
}

func Converted(l *slog.Logger, sent []byte) {
	out, _ := yaml.YAMLToJSON(sent)
	l.Debug("m", slog.String("json", string(out))) // LEAK
}

func Formatted(l *slog.Logger, res *api.Status) {
	l.Info("m", slog.String("what", fmt.Sprintf("%+v", res))) // LEAK
	l.Info("m", slog.String("what", res.String())) // LEAK
	l.Info("m", redact.UpstreamErr(fmt.Errorf("answered %v", *res))) // LEAK
	l.Info("m", slog.String("what", fmt.Sprintf("%T %d", res, res.Code))) // CLEAN
}

func Klog(res *api.Status, err error) {
	klog.Errorf("refused: %s", res.Message) // LEAK
	klog.ErrorS(nil, "refused", "why", describe(res)) // LEAK
	klog.Errorf("refused: " + err.Error()) // LEAK
	klog.ErrorS(err, "refused", "code", res.Code) // CLEAN: the route withholds the error
}

func AfterBody(l *slog.Logger, r io.Reader, c *call, o req.Options, sp trace.Span) {
	l.Debug("m", redact.UpstreamErr(Body(l, r, c, o, sp))) // CLEAN
}

// ---- the environment

func envNames() (out []string) {
	for _, kv := range os.Environ() {
		name, _, _ := strings.Cut(kv, "=")
		out = append(out, name)
	}
	return out
}

func Environment(l *slog.Logger) {
	l.Debug("m", slog.Any("env", os.Environ())) // LEAK
	for _, kv := range os.Environ() {
		_, value, _ := strings.Cut(kv, "=")
		l.Debug("m", slog.String("value", value)) // LEAK
	}
	l.Debug("m", slog.Any("env", envNames())) // CLEAN (allow-listed)
	l.Debug("m", slog.Int("n", len(os.Environ()))) // CLEAN
}

// ---- identities on the other outputs

type who struct{ Username string; Recipients, AccessRecipients []string; AccessRoleName string; RoleRef struct{ Name string } }

func Identity(sp trace.Span, tr trace.Tracer, w who, x string) {
	_ = attribute.String(keyUser, x) // LEAK
	_ = attribute.String("recipients", x) // LEAK
	_ = attribute.Key("role_name").String(x) // LEAK
	_ = attribute.String("what", w.RoleRef.Name) // LEAK
	sp.AddEvent("for " + w.Username) // LEAK
	tr.Start(nil, w.Username) // LEAK
	counts.Add(w.Recipients[0], 1) // LEAK
	_ = attribute.String("krateo.audit.access.role_name", x) // LEAK
	_ = attribute.String("what", w.AccessRoleName) // LEAK
	counts.Add(w.AccessRecipients[0], 1) // LEAK

	_ = attribute.String("reason", x) // CLEAN
	counts.Add("reason", 1) // CLEAN
}
`,
	}
	dir := filepath.Join(t.TempDir(), "fixture")
	for name, body := range files {
		path := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	cfg := outputCfg{
		upstream:  upstreamCfg{typeNames: map[string]bool{"fixture/api.StatusError": true, "fixture/api.Status": true}},
		redactPkg: "fixture/redact", attrPkg: "fixture/attribute", tracePkg: "fixture/trace", payload: "fixture/req/",
		bodies: map[string]bool{"fixture/rest.DoRaw": true, "fixture/rest.Raw": true, "fixture/yaml.YAMLToJSON": true},
		klog:   map[string]bool{"fixture/klog": true},
		allow:  map[string]string{"fixture.own": "its own text", "fixture.envNames": "names only"},
	}
	rep := outputScan(loadPackages(t, dir), cfg)
	if !rep.converged {
		t.Error("RED: no fixed point on the fixture")
	}
	want := map[int]string{}
	for i, l := range strings.Split(files["f.go"], "\n") {
		if strings.Contains(l, "// LEAK") {
			want[i+1] = strings.TrimSpace(l)
		}
	}
	const planted = 77
	if len(want) != planted {
		t.Fatalf("the fixture has %d planted leaks, want %d", len(want), planted)
	}
	got := map[int]bool{}
	for _, h := range rep.hits {
		var line int
		at := strings.Index(h, "f.go:")
		if at < 0 {
			t.Errorf("RED: a clean file is flagged: %s", h)
			continue
		}
		if _, err := fmt.Sscanf(h[at+len("f.go:"):], "%d", &line); err != nil {
			t.Fatalf("unreadable hit %q", h)
		}
		got[line] = true
		if want[line] == "" {
			t.Errorf("RED: a clean line is flagged: %s", h)
		}
	}
	for line, src := range want {
		if !got[line] {
			t.Errorf("RED: planted leak not found, line %d: %s", line, src)
		}
	}
}
