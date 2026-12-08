package jq

// builtins.go — the ONE jq builtin set and the ONE compile point (#1664).
//
// Every snowplow jq program — a RESTAction filter, a stage iterator, a stage
// path template, a widget widgetDataTemplate, a resourcesRefsTemplate — is
// compiled with Builtins(), so a function added here is available everywhere
// with one meaning. gojq.Compile is called here and nowhere else in non-test
// code (guard: builtins_guard_1664_test.go).

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"

	"github.com/itchyny/gojq"
	"github.com/krateo-platformops/plumbing/jqutil"
)

// Builtins is the shared jq builtin set. Each call returns a fresh slice, so a
// caller may append its own options to the result. The set is the same
// everywhere, so a compile cache keyed on the query text and the module loader
// (compiled.go) needs no change.
//
//	sha256  string -> lowercase hex SHA-256 of its UTF-8 bytes (64 characters).
//	        Pure and deterministic. Any other input is a jq error: no coercion.
func Builtins() []gojq.CompilerOption {
	return []gojq.CompilerOption{
		gojq.WithFunction("sha256", 0, 0, func(v any, _ []any) any {
			s, ok := v.(string)
			if !ok {
				return fmt.Errorf("sha256 cannot be applied to %s: it takes a string", typeName(v))
			}
			sum := sha256.Sum256([]byte(s))
			return hex.EncodeToString(sum[:])
		}),
	}
}

func typeName(v any) string {
	switch v.(type) {
	case nil:
		return "null"
	case bool:
		return "boolean"
	case int, float64, uint64:
		return "number"
	case string:
		return "string"
	case []any:
		return "array"
	case map[string]any:
		return "object"
	default:
		return fmt.Sprintf("%T", v)
	}
}

// CompileQuery is the single gojq.Compile call: the shared Builtins plus the
// module loader (when non-nil) plus any extra options.
//
// #1699: the program it returns knows whether its AST calls `now` (clock.go), and
// every run of it reports that to the resolve that ran it.
func CompileQuery(q *gojq.Query, ml gojq.ModuleLoader, extra ...gojq.CompilerOption) (*Program, error) {
	opts := Builtins()
	if ml != nil {
		opts = append(opts, gojq.WithModuleLoader(ml))
	}
	opts = append(opts, extra...)
	code, err := gojq.Compile(q, opts...)
	if err != nil {
		return nil, err
	}
	return &Program{code: code, readsClock: QueryReadsClock(q, ml)}, nil
}

// EvalOptions are jqutil.EvalOptions: same fields, same meaning.
type EvalOptions = jqutil.EvalOptions

// Eval is jqutil.Eval compiled with the shared Builtins: the same parse,
// compile and run, the same errors, the same text (each output encoded by
// jqutil's own encoder and concatenated, then optionally unquoted).
func Eval(ctx context.Context, opts EvalOptions) (string, error) {
	return evalWith(ctx, opts, func(p *Program) gojq.Iter { return p.RunWithContext(ctx, opts.Data) })
}

// EvalDetached is Eval on context.Background(), the one context the gojq fork
// does not poll before every opcode (execute.go:24, run 23). resolve is the
// resolve's own context: a clock read of the query is reported to it (#1699).
func EvalDetached(resolve context.Context, opts EvalOptions) (string, error) {
	return evalWith(context.Background(), opts, func(p *Program) gojq.Iter { return p.RunDetached(resolve, opts.Data) })
}

func evalWith(ctx context.Context, opts EvalOptions, run func(*Program) gojq.Iter) (string, error) {
	q, err := gojq.Parse(opts.Query)
	if err != nil {
		return "", fmt.Errorf("invalid jq query %q: %w", opts.Query, err)
	}
	code, err := CompileQuery(q, opts.ModuleLoader)
	if err != nil {
		return "", fmt.Errorf("unable to compile jq query %q: %w", opts.Query, err)
	}
	var res string
	iter := run(code)
	for {
		v, ok := iter.Next()
		if !ok {
			break
		}
		if e, isErr := v.(error); isErr {
			return "", e
		}
		s, err := EncodeValue(ctx, v)
		if err != nil {
			return "", err
		}
		res += s
	}
	if opts.Unquote {
		if unq, err := strconv.Unquote(res); err == nil {
			res = unq
		}
	}
	return res, nil
}

// EncodeValue is the JSON text jqutil encoder writes for one value: the
// identity program over it. It runs no user expression.
func EncodeValue(ctx context.Context, v any) (string, error) {
	return jqutil.Eval(ctx, jqutil.EvalOptions{Query: ".", Data: v})
}
