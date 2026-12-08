package jq

// clock.go — #1699: a jq program that READS THE CLOCK (`now`) is detected on its
// parsed AST, and every run of it reports the read to the resolve that ran it.
//
// WHY THE AST. The krateo gojq fork resolves a builtin before a custom function
// (compiler.go), so `WithFunction("now")` cannot intercept the call at run time.
// The only complete signal is the parsed program: ANY call to `now` anywhere in it
// counts, in an untaken branch, a `def` nobody calls, or an `include`d module
// (the loader answers the module's AST). That is deliberately conservative: a
// false positive is a cell that is resolved instead of stored; a false negative
// is a frozen timestamp served as fresh.
//
// WHERE IT IS REPORTED. Program is the only handle a compile returns (CompileQuery
// is the one compile point, #1664) and it has no way to run that does not take the
// resolve's context, so a run cannot forget to report. The report goes to a hook
// the cache package installs (SetClockReadHook): it marks the resolve's Put-gate
// sink (cache.ExternalTouchedSink.MarkReadsClock), which the verdict reads.
// support/jq cannot import cache (jqinterest's tests import this package).

import (
	"context"
	"strings"
	"sync/atomic"

	"github.com/itchyny/gojq"
)

// clockReadHook is installed once, at init, by the cache package.
var clockReadHook atomic.Pointer[func(context.Context)]

// SetClockReadHook installs the function a run of a clock-reading program calls
// with the resolve's context.
func SetClockReadHook(f func(ctx context.Context)) {
	clockReadHook.Store(&f)
}

func reportClockRead(ctx context.Context) {
	if f := clockReadHook.Load(); f != nil && ctx != nil {
		(*f)(ctx)
	}
}

// Program is a compiled jq program plus what its AST says about it.
type Program struct {
	code       *gojq.Code
	readsClock bool
}

// ReadsClock reports whether the program contains a call to `now`.
func (p *Program) ReadsClock() bool { return p != nil && p.readsClock }

// RunWithContext runs p on ctx, which is also the resolve context the clock read
// is reported to.
func (p *Program) RunWithContext(ctx context.Context, v any) gojq.Iter {
	return p.RunOn(ctx, ctx, v)
}

// RunDetached runs p on context.Background(), the one context the gojq fork does
// not poll before every opcode (execute.go:24, run 23), and reports a clock read
// to resolve, the resolve's own context.
func (p *Program) RunDetached(resolve context.Context, v any) gojq.Iter {
	return p.RunOn(resolve, context.Background(), v)
}

// RunOn runs p on run and reports a clock read to resolve: the one way to run a
// Program, so no run can skip the report.
func (p *Program) RunOn(resolve, run context.Context, v any) gojq.Iter {
	if p.readsClock {
		reportClockRead(resolve)
	}
	return p.code.RunWithContext(run, v)
}

// QueryReadsClock reports whether q, or any module it includes or imports,
// calls `now`. ml answers the modules (nil: none can be read).
func QueryReadsClock(q *gojq.Query, ml gojq.ModuleLoader) bool {
	w := &clockWalk{ml: ml, seen: map[string]bool{}}
	return w.query(q)
}

type clockWalk struct {
	ml   gojq.ModuleLoader
	seen map[string]bool
}

func isNowCall(name string) bool {
	return name == "now" || strings.HasSuffix(name, "::now")
}

func (w *clockWalk) query(q *gojq.Query) bool {
	if q == nil {
		return false
	}
	for _, imp := range q.Imports {
		if w.module(imp) {
			return true
		}
	}
	for _, fd := range q.FuncDefs {
		if w.query(fd.Body) {
			return true
		}
	}
	return w.term(q.Term) || w.query(q.Left) || w.query(q.Right) || w.patterns(q.Patterns)
}

func (w *clockWalk) module(imp *gojq.Import) bool {
	path := imp.ImportPath
	if path == "" {
		path = imp.IncludePath
	}
	if path == "" || w.ml == nil || w.seen[path] {
		return false
	}
	w.seen[path] = true
	loader, ok := w.ml.(interface {
		LoadModule(string) (*gojq.Query, error)
	})
	if !ok {
		return false
	}
	mq, err := loader.LoadModule(path)
	if err != nil {
		return false // the compile fails the same way; there is no program to run
	}
	return w.query(mq)
}

func (w *clockWalk) patterns(ps []*gojq.Pattern) bool {
	for _, p := range ps {
		if w.pattern(p) {
			return true
		}
	}
	return false
}

func (w *clockWalk) pattern(p *gojq.Pattern) bool {
	if p == nil {
		return false
	}
	if w.patterns(p.Array) {
		return true
	}
	for _, o := range p.Object {
		if w.str(o.KeyString) || w.query(o.KeyQuery) || w.pattern(o.Val) {
			return true
		}
	}
	return false
}

func (w *clockWalk) str(s *gojq.String) bool {
	if s == nil {
		return false
	}
	for _, q := range s.Queries {
		if w.query(q) {
			return true
		}
	}
	return false
}

func (w *clockWalk) index(i *gojq.Index) bool {
	if i == nil {
		return false
	}
	return w.str(i.Str) || w.query(i.Start) || w.query(i.End)
}

func (w *clockWalk) term(t *gojq.Term) bool {
	if t == nil {
		return false
	}
	if t.Func != nil {
		if isNowCall(t.Func.Name) {
			return true
		}
		for _, a := range t.Func.Args {
			if w.query(a) {
				return true
			}
		}
	}
	if w.index(t.Index) || w.str(t.Str) || w.query(t.Query) {
		return true
	}
	if o := t.Object; o != nil {
		for _, kv := range o.KeyVals {
			if w.str(kv.KeyString) || w.query(kv.KeyQuery) || w.query(kv.Val) {
				return true
			}
		}
	}
	if t.Array != nil && w.query(t.Array.Query) {
		return true
	}
	if t.Unary != nil && w.term(t.Unary.Term) {
		return true
	}
	if f := t.If; f != nil {
		if w.query(f.Cond) || w.query(f.Then) || w.query(f.Else) {
			return true
		}
		for _, e := range f.Elif {
			if w.query(e.Cond) || w.query(e.Then) {
				return true
			}
		}
	}
	if t.Try != nil && (w.query(t.Try.Body) || w.query(t.Try.Catch)) {
		return true
	}
	if r := t.Reduce; r != nil && (w.query(r.Query) || w.pattern(r.Pattern) || w.query(r.Start) || w.query(r.Update)) {
		return true
	}
	if f := t.Foreach; f != nil && (w.query(f.Query) || w.pattern(f.Pattern) || w.query(f.Start) || w.query(f.Update) || w.query(f.Extract)) {
		return true
	}
	if t.Label != nil && w.query(t.Label.Body) {
		return true
	}
	for _, s := range t.SuffixList {
		if w.index(s.Index) {
			return true
		}
	}
	return false
}
