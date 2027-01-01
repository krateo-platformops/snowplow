// clock.go — does a part read the clock, or anything else that is not its input?
//
// WHAT COUNTS is a CALL in the parsed program: of now, input, inputs, halt, halt_error,
// input_line_number, modulemeta, and of any function this package does not know. A word in a
// string, in a comment, as a key or as a field is no call; a call inside an interpolation,
// `"\(now)"`, is one. A function or parameter of the program with such a name hides the
// builtin, as gojq does it: by name and number of arguments, from its definition on. A call
// in a definition counts whether or not the definition is used. A program that does not
// parse counts, too.
//
// WHAT DOES NOT COUNT. The time zone (localtime, strflocaltime) and the environment (env,
// $ENV; empty in snowplow) are the same for the life of the process. debug and stderr give
// back their input. input_filename is nothing here.
//
// MODULES. One that is built into snowplow is followed. A module of the operator is a file
// that can change while snowplow runs, and no event says so: importing one counts.
//
// WHICH TEXT IS A PROGRAM. Filters, the iterator of a stage and the expressions of a
// userAccessFilter are programs as they stand. Everything else is a template: the resolvers
// evaluate the first `${ … }` in it (MaybeQuery) and take the text as it is when there is none.
package jqinterest

import (
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/itchyny/gojq"

	jqsupport "github.com/krateo-platformops/snowplow/internal/support/jq"
)

// clockAnswers keeps clockOf per program: the text decides, since a built-in module never
// changes and any other one counts unread. It holds the programs in use: one that was not
// asked for since the last GC cycle is dropped at the end of the next, as the compiled
// programs are (support/jq/compiled.go).
var clockAnswers sync.Map // jq program -> *clockAnswer

type clockAnswer struct {
	why  string
	used atomic.Bool
}

func init() { jqsupport.AfterEveryGC(sweepClockAnswers) }

func sweepClockAnswers() {
	clockAnswers.Range(func(program, v any) bool {
		if !v.(*clockAnswer).used.Swap(false) {
			clockAnswers.Delete(program)
		}
		return true
	})
}

// clockOf names what in a program is not a function of its input, "" when nothing is.
func clockOf(program string) string {
	if program == "" {
		return ""
	}
	v, ok := clockAnswers.Load(program)
	if !ok {
		v, _ = clockAnswers.LoadOrStore(program, &clockAnswer{why: clockWalk{module: builtinModule}.program(program)})
	}
	a := v.(*clockAnswer)
	if !a.used.Load() {
		a.used.Store(true)
	}
	return a.why
}

// clockOfTemplate is clockOf for what the resolvers evaluate of a template.
func clockOfTemplate(text string) string {
	program, ok := MaybeQuery(text)
	if !ok {
		return ""
	}
	return clockOf(program)
}

// builtinModule is a module that is part of snowplow.
func builtinModule(name string) (*gojq.Query, bool) {
	ml, ok := jqsupport.ModuleLoader().(interface {
		LoadModule(string) (*gojq.Query, error)
	})
	if !ok || !slices.Contains(jqsupport.BuiltinModuleNames(), name) {
		return nil, false
	}
	q, err := ml.LoadModule(name)
	return q, err == nil
}

// steadyBuiltins are the functions of the input that builtin() knows by a rule of their own;
// genericBuiltins has the others.
var steadyBuiltins = map[string]bool{
	"empty": true, "not": true, "type": true, "length": true, "keys": true, "keys_unsorted": true, "has": true,
	"select": true, "map": true, "first": true, "last": true, "nth": true, "limit": true, "skip": true,
	"isempty": true, "any": true, "all": true, "sort_by": true, "group_by": true, "unique_by": true,
	"min_by": true, "max_by": true, "values": true, "nulls": true, "booleans": true, "numbers": true,
	"strings": true, "arrays": true, "objects": true, "iterables": true, "scalars": true, "error": true,
	"debug": true, "stderr": true, "env": true, "del": true,
}

// definedNames are the functions and parameters a program has defined where a call stands,
// each as name/arguments.
type definedNames struct {
	up   *definedNames
	name string
}

func (d *definedNames) with(name string, args int) *definedNames {
	return &definedNames{up: d, name: name + "/" + strconv.Itoa(args)}
}

func (d *definedNames) has(name string) bool {
	for ; d != nil; d = d.up {
		if d.name == name {
			return true
		}
	}
	return false
}

// clockWalk looks for the first such call in a program.
type clockWalk struct {
	module func(name string) (*gojq.Query, bool)
}

func (w clockWalk) program(text string) string {
	q, err := gojq.Parse(text)
	if err != nil {
		return "does not parse"
	}
	return w.query(q, nil)
}

func (w clockWalk) query(q *gojq.Query, known *definedNames) string {
	for _, im := range q.Imports {
		name, prefix := im.IncludePath, ""
		if im.ImportPath != "" {
			name, prefix = im.ImportPath, im.ImportAlias+"::"
		}
		m, ok := w.module(name)
		if !ok || strings.HasPrefix(prefix, "$") {
			return "module " + name
		}
		if why := w.query(m, nil); why != "" {
			return why
		}
		for _, fd := range m.FuncDefs {
			known = known.with(prefix+fd.Name, len(fd.Args))
		}
	}
	for _, fd := range q.FuncDefs {
		known = known.with(fd.Name, len(fd.Args))
		inside := known
		for _, arg := range fd.Args {
			inside = inside.with(strings.TrimPrefix(arg, "$"), 0) // $a is also the function a
		}
		if why := w.query(fd.Body, inside); why != "" {
			return why
		}
	}
	rest := *q
	rest.Meta, rest.Imports, rest.FuncDefs = nil, nil, nil
	return w.node(reflect.ValueOf(rest), known)
}

// node walks every field of a parsed program, whatever it is called, so that no place a call
// can stand in is forgotten. Only a query opens a scope.
func (w clockWalk) node(v reflect.Value, known *definedNames) string {
	switch v.Kind() {
	case reflect.String, reflect.Bool, reflect.Int:
		return ""
	case reflect.Slice:
		for i := range v.Len() {
			if why := w.node(v.Index(i), known); why != "" {
				return why
			}
		}
		return ""
	case reflect.Struct:
		for i := range v.NumField() {
			if why := w.node(v.Field(i), known); why != "" {
				return why
			}
		}
		return ""
	case reflect.Pointer:
		if v.IsNil() {
			return ""
		}
		if !v.CanInterface() {
			break
		}
		switch n := v.Interface().(type) {
		case *gojq.Query:
			return w.query(n, known)
		case *gojq.Func:
			if why := clockCall(n, known); why != "" {
				return why
			}
		}
		return w.node(v.Elem(), known)
	}
	return "a part of a program this package does not know"
}

// clockCall is the call itself when its value is not a function of the input. A variable is
// none: what it holds was computed by an expression the walk sees where it stands.
func clockCall(f *gojq.Func, known *definedNames) string {
	name := f.Name + "/" + strconv.Itoa(len(f.Args))
	if strings.HasPrefix(f.Name, "$") || known.has(name) ||
		steadyBuiltins[f.Name] || genericBuiltins[f.Name] || genericBuiltins[name] {
		return ""
	}
	return name
}

func anyClock(of func(string) string, texts ...string) bool {
	return slices.ContainsFunc(texts, func(t string) bool { return of(t) != "" })
}

// ReadsClock reports whether any jq of the RESTAction reads the clock. The name of an
// endpoint is not looked at: a call to a named endpoint is one no event covers, and that
// keeps the marks of the part by itself.
func (ra *RESTAction) ReadsClock() bool {
	if ra == nil {
		return false
	}
	if ra.Filter != nil && anyClock(clockOf, *ra.Filter) {
		return true
	}
	for _, s := range ra.Stages {
		if anyClock(clockOf, s.Iterator) || s.Filter != nil && anyClock(clockOf, *s.Filter) ||
			s.UAF != nil && anyClock(clockOf, s.UAF.NamespaceFrom, s.UAF.NameFrom, s.UAF.ResourcesFrom) ||
			anyClock(clockOfTemplate, s.Path, s.Payload) || anyClock(clockOfTemplate, s.Headers...) ||
			anyClock(clockOfTemplate, s.Access...) {
			return true
		}
	}
	return false
}

// ReadsClock is the same for a widget's templates.
func (w *Widget) ReadsClock() bool {
	if w == nil {
		return false
	}
	for _, r := range w.ResourcesRefs {
		if anyClock(clockOfTemplate, r.Iterator) || anyClock(clockOfTemplate, r.Fields...) {
			return true
		}
	}
	return anyClock(clockOfTemplate, w.DataTemplates...)
}
