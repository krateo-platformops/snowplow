package jq

import (
	"errors"
	"reflect"
	"strings"

	"github.com/itchyny/gojq"
)

// RuntimeError is a jq RUNTIME error with the evaluated data removed (#638).
//
// gojq renders most runtime errors with a preview of the value they failed on —
// `keys cannot be applied to: string ("<first bytes of a Secret value>")`,
// `cannot iterate over: object ({"data":{...)`, `error(<any value>)`. Those
// values are the RESPONSE being filtered: per-identity bodies, ConfigMap and
// Secret data. A resolve-path jq error is logged and written to the stage's
// errorKey, so the raw gojq text would carry response bytes into both.
//
// RuntimeError keeps only what the query author needs and nothing the data
// supplied: the gojq error CLASS (its Go type, e.g. "iteratorError"), the jq
// function or operator name when the class has one (that comes from the query
// text), and the jq TYPE of each offending value (object/array/string/...),
// never the value. A null value carries no data, so the nil-iteration case keeps
// gojq's exact "cannot iterate over: null" wording (IsBenignNilIteration keys on
// it).
//
// Parse and compile errors are NOT runtime errors: they are derived from the
// query text alone (the parse error carries its byte offset — the jq position)
// and are returned unchanged by SanitizeError.
type RuntimeError struct {
	Class string   // gojq error class, e.g. "func0TypeError"
	Name  string   // jq function/operator name, when the class carries one
	Types []string // jq types of the offending value(s), never the values
}

func (e *RuntimeError) Error() string {
	if e.Class == "iteratorError" && len(e.Types) == 1 && e.Types[0] == "null" {
		return "jq runtime error: " + gojqNilIterationMarker
	}
	var b strings.Builder
	b.WriteString("jq runtime error: ")
	b.WriteString(e.Class)
	if e.Name != "" {
		b.WriteString(" in ")
		b.WriteString(e.Name)
	}
	if len(e.Types) > 0 {
		b.WriteString(" (got ")
		b.WriteString(strings.Join(e.Types, ", "))
		b.WriteString(")")
	}
	b.WriteString(" [value withheld]")
	return b.String()
}

// SanitizeError returns err with every evaluated value removed. A parse or
// compile error (query-derived) is returned unchanged; anything else is a
// runtime error and becomes a *RuntimeError. nil stays nil; an already
// sanitized error is returned as-is.
func SanitizeError(err error) error {
	if err == nil {
		return nil
	}
	var re *RuntimeError
	if errors.As(err, &re) {
		return err
	}
	if isQueryDerived(err) {
		return err
	}
	return toRuntimeError(err)
}

// isQueryDerived reports whether err was produced from the query text alone:
// a gojq *ParseError, or the parse/compile wrappers both jqutil.Eval and the
// resolver's CompileJQ put around them (compile runs before any data exists).
func isQueryDerived(err error) bool {
	var pe *gojq.ParseError
	if errors.As(err, &pe) {
		return true
	}
	// The wrappers are fmt.Errorf("... %w", cause): they WRAP. A runtime error
	// raised by the data (jq `error(.field)`) renders as the data's own string
	// and wraps nothing, so a message that merely STARTS with the wrapper text
	// ("invalid jq query ...") must not pass for one (#1692).
	if errors.Unwrap(err) == nil {
		return false
	}
	msg := err.Error()
	return strings.HasPrefix(msg, "invalid jq query ") || strings.HasPrefix(msg, "unable to compile jq query ")
}

// Fault phases: where in the life of a filter it failed.
const (
	FaultParse   = "parse"
	FaultCompile = "compile"
	FaultRuntime = "runtime"
)

// FaultOf is what may be said about a jq error on a log line or a span without
// quoting anything: the phase (FaultParse, FaultCompile, FaultRuntime) and the
// class (the gojq error's Go type name, e.g. "ParseError" or "iteratorError").
// It reads no message, so a runtime error that quotes data (#1692) is reduced
// to its class by construction. nil gives "", "".
func FaultOf(err error) (phase, class string) {
	if err == nil {
		return "", ""
	}
	var re *RuntimeError
	if errors.As(err, &re) {
		return FaultRuntime, re.Class
	}
	var pe *gojq.ParseError
	switch {
	case errors.As(err, &pe):
		phase = FaultParse
	case isQueryDerived(err):
		phase = FaultCompile
	default:
		return FaultRuntime, toRuntimeError(err).Class
	}
	inner := err
	for u := errors.Unwrap(inner); u != nil; u = errors.Unwrap(inner) {
		inner = u
	}
	return phase, goTypeName(inner)
}

// PhaseIn is the phase (FaultParse, FaultCompile, FaultRuntime) of the jq fault
// err wraps anywhere in its chain, and false when it wraps none. FaultOf reads
// the error itself; PhaseIn is for a caller that holds an error a stage wrapped
// ("unable to resolve filter: %w") and must tell a jq fault from any other
// failure without reading a message.
func PhaseIn(err error) (phase string, ok bool) {
	for cur := err; cur != nil; cur = errors.Unwrap(cur) {
		var re *RuntimeError
		var pe *gojq.ParseError
		switch {
		case errors.As(cur, &re):
			return FaultRuntime, true
		case errors.As(cur, &pe):
			return FaultParse, true
		case isQueryDerived(cur):
			return FaultCompile, true
		}
	}
	return "", false
}

func goTypeName(err error) string {
	class := reflect.TypeOf(err).String()
	if i := strings.LastIndex(class, "."); i >= 0 {
		class = class[i+1:]
	}
	return class
}

func toRuntimeError(err error) *RuntimeError {
	// The class is the innermost gojq error's type.
	inner := err
	for {
		u := errors.Unwrap(inner)
		if u == nil {
			break
		}
		inner = u
	}
	re := &RuntimeError{Class: goTypeName(inner)}
	v := reflect.ValueOf(inner)
	if v.Kind() == reflect.Pointer {
		v = v.Elem()
	}
	if v.Kind() != reflect.Struct {
		return re
	}
	if f := v.FieldByName("name"); f.IsValid() && f.Kind() == reflect.String {
		re.Name = f.String()
	}
	// The offending value(s): gojq names them v (and w/x for arguments), l/r
	// for binary operators. Only their jq TYPE is read — reflect Kind, never
	// the content.
	for _, fn := range []string{"v", "l", "r"} {
		if f := v.FieldByName(fn); f.IsValid() {
			re.Types = append(re.Types, jqTypeOf(f))
		}
	}
	return re
}

// jqTypeOf maps a reflected value to its jq type name without reading it.
func jqTypeOf(f reflect.Value) string {
	for f.Kind() == reflect.Interface {
		if f.IsNil() {
			return "null"
		}
		f = f.Elem()
	}
	switch f.Kind() {
	case reflect.Map:
		return "object"
	case reflect.Slice, reflect.Array:
		return "array"
	case reflect.String:
		return "string"
	case reflect.Bool:
		return "boolean"
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64,
		reflect.Float32, reflect.Float64:
		return "number"
	case reflect.Pointer:
		if f.IsNil() {
			return "null"
		}
		return "number" // *big.Int is gojq's only pointer value type
	case reflect.Invalid:
		return "null"
	}
	return "value"
}
