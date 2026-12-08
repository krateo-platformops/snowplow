package jq

// clock_test.go — #1699: a program that reads the clock is found on its AST,
// and every run of it reports the read to the resolve that ran it.

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/itchyny/gojq"
)

func TestQueryReadsClock_AST(t *testing.T) {
	for name, tc := range map[string]struct {
		q    string
		want bool
	}{
		"plain":                {`.a.b`, false},
		"todate on input":      {`.t | todate`, false},
		"now":                  {`now`, true},
		"now|todate":           {`(now|todate)`, true},
		"untaken branch":       {`if false then now else 1 end`, true},
		"elif branch":          {`if false then 1 elif false then now else 2 end`, true},
		"inside a def":         {`def f: now; 1`, true},
		"inside a def, called": {`def f: now|floor; f`, true},
		"in an object value":   {`{a: now}`, true},
		"in an object key":     {`{(now|tostring): 1}`, true},
		"in a string interp":   {`"x-\(now)"`, true},
		"in an array":          {`[1, now]`, true},
		"in a function arg":    {`map(. + now)`, true},
		"in reduce":            {`reduce .[] as $x (0; . + now)`, true},
		"in foreach":           {`[foreach .[] as $x (0; . + 1; . + now)]`, true},
		"in try":               {`try now catch 0`, true},
		"in catch":             {`try error catch now`, true},
		"in a label":           {`label $out | now`, true},
		"in an index":          {`.[now|floor]`, true},
		"in a slice":           {`.[1:(now|floor)]`, true},
		"in an optional":       {`now?`, true},
		"in a suffix index":    {`.a[now|floor]`, true},
		"in a destructure":     {`. as {a: $a} | now`, true},
		"in a pipe lhs":        {`now | . + 1`, true},
		"in a comparison":      {`. < now`, true},
		"in alternative":       {`.a // now`, true},
		"a name that is not":   {`.now`, false},
		"a key that is not":    {`{now: 1}`, false},
		"a variable that is":   {`1 as $now | $now`, false},
		"a string that is not": {`"now"`, false},
	} {
		q, err := gojq.Parse(tc.q)
		if err != nil {
			t.Fatalf("%s: parse %q: %v", name, tc.q, err)
		}
		if got := QueryReadsClock(q, nil); got != tc.want {
			t.Errorf("%s: QueryReadsClock(%q) = %v, want %v", name, tc.q, got, tc.want)
		}
	}
}

// A module a program includes is part of the program: a `now` in it counts, and
// so does one reached through a module that includes another.
func TestQueryReadsClock_IncludedModules(t *testing.T) {
	mods := map[string]string{
		"clocked":  `def stamp: now|todate;`,
		"clean":    `def twice: . * 2;`,
		"indirect": `include "clocked"; def wrapped: stamp;`,
	}
	ml := moduleMap(mods)
	for name, tc := range map[string]struct {
		q    string
		want bool
	}{
		"clocked":  {`include "clocked"; stamp`, true},
		"clean":    {`include "clean"; twice`, false},
		"indirect": {`include "indirect"; wrapped`, true},
		"import":   {`import "clocked" as c; c::stamp`, true},
	} {
		q, err := gojq.Parse(tc.q)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if got := QueryReadsClock(q, ml); got != tc.want {
			t.Errorf("%s: QueryReadsClock(%q) = %v, want %v", name, tc.q, got, tc.want)
		}
	}
}

type moduleMap map[string]string

func (m moduleMap) LoadModule(name string) (*gojq.Query, error) {
	src, ok := m[name]
	if !ok {
		return nil, context.Canceled
	}
	return gojq.Parse(src)
}

// Every compile route returns a Program that knows, and a run reports once per
// run to the context it is handed — also when it executes on Background.
func TestProgram_ReportsClockRead(t *testing.T) {
	var reports atomic.Int64
	var seen atomic.Value
	SetClockReadHook(func(ctx context.Context) {
		reports.Add(1)
		seen.Store(ctx.Value(clockTestKey{}))
	})
	t.Cleanup(func() { SetClockReadHook(func(context.Context) {}) })

	resolve := context.WithValue(context.Background(), clockTestKey{}, "resolve")
	drain := func(it gojq.Iter) {
		for {
			if _, ok := it.Next(); !ok {
				return
			}
		}
	}

	clocked, err := Compile(`now|todate`)
	if err != nil {
		t.Fatal(err)
	}
	clean, err := Compile(`.a`)
	if err != nil {
		t.Fatal(err)
	}
	if !clocked.ReadsClock() || clean.ReadsClock() {
		t.Fatalf("ReadsClock: clocked=%v clean=%v", clocked.ReadsClock(), clean.ReadsClock())
	}

	drain(clean.RunWithContext(resolve, map[string]any{"a": 1}))
	drain(clean.RunDetached(resolve, map[string]any{"a": 1}))
	if n := reports.Load(); n != 0 {
		t.Fatalf("a program without now reported %d time(s)", n)
	}
	drain(clocked.RunWithContext(resolve, nil))
	drain(clocked.RunDetached(resolve, nil))
	drain(clocked.RunOn(resolve, context.Background(), nil))
	if n := reports.Load(); n != 3 {
		t.Fatalf("reports = %d, want 3 (one per run, on every way of running one)", n)
	}
	if got := seen.Load(); got != "resolve" {
		t.Fatalf("the report went to %v, want the resolve's context", got)
	}

	// The one-shot evaluators report too (widgetDataTemplate, resourcesRefsTemplate, payload).
	reports.Store(0)
	if _, err := Eval(resolve, EvalOptions{Query: `now`}); err != nil {
		t.Fatal(err)
	}
	if _, err := EvalDetached(resolve, EvalOptions{Query: `now`}); err != nil {
		t.Fatal(err)
	}
	if _, err := IterateValues(resolve, `[now]`, nil, nil); err != nil {
		t.Fatal(err)
	}
	if n := reports.Load(); n != 3 {
		t.Fatalf("Eval/EvalDetached/IterateValues reported %d time(s), want 3", n)
	}
}

type clockTestKey struct{}
