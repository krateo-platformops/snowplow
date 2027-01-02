package jq

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// EvalForCaller says whose an error is from where it comes: the query and the
// data are the caller's; a module that snowplow holds and cannot use, and a
// context that ended, are not.
func TestEvalForCaller_WhoseIsTheError(t *testing.T) {
	dir := t.TempDir()
	write := func(name, src string) {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(src), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("good.jq", `def one: 1;`)
	write("unparsable.jq", `def (`)
	// There, and it cannot be read.
	if err := os.Mkdir(filepath.Join(dir, "unreadable.jq"), 0o700); err != nil {
		t.Fatal(err)
	}
	loader := newLayeredModuleLoader(builtinModulesFS, builtinRoot, dir)

	ended, cancel := context.WithCancel(context.Background())
	cancel()
	late, cancel2 := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel2()

	for _, c := range []struct {
		name, query string
		ctx         context.Context
		data        any
		failed      bool
		callers     bool
	}{
		{name: "good", query: `.a`, data: map[string]any{"a": 1.0}},
		{name: "a module that is fine", query: `include "good"; one`},
		{name: "syntax error", query: `.a |`, failed: true, callers: true},
		{name: "function that is not there", query: `nosuch`, failed: true, callers: true},
		{name: "module that is not there", query: `include "nosuch"; .`, failed: true, callers: true},
		{name: "module name that climbs out", query: `include "../x"; .`, failed: true, callers: true},
		{name: "module name too long for a file", query: `include "` + strings.Repeat("a", 300) + `"; .`, failed: true, callers: true},
		{name: "module name through a file", query: `include "good.jq/x"; .`, failed: true, callers: true},
		{name: "error() of the query", query: `error("context canceled")`, failed: true, callers: true},
		{name: "type error on the data", query: `.a | keys`, data: map[string]any{"a": "s"}, failed: true, callers: true},
		{name: "builtin of snowplow on the wrong type", query: `sha256`, data: 1.0, failed: true, callers: true},
		{name: "operator's module that does not parse", query: `include "unparsable"; .`, failed: true},
		{name: "operator's module that cannot be read", query: `include "unreadable"; .`, failed: true},
		{name: "cancelled", query: `range(100000000)`, ctx: ended, failed: true},
		{name: "out of time", query: `range(100000000)`, ctx: late, failed: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx := c.ctx
			if ctx == nil {
				ctx = context.Background()
			}
			_, callers, err := EvalForCaller(ctx, EvalOptions{Query: c.query, Data: c.data, ModuleLoader: loader})
			if (err != nil) != c.failed {
				t.Fatalf("SETUP: failed=%v, want %v (%v)", err != nil, c.failed, SanitizeError(err))
			}
			if callers != c.callers {
				t.Errorf("RED: the caller's=%v, want %v (%v)", callers, c.callers, SanitizeError(err))
			}
		})
	}
}
