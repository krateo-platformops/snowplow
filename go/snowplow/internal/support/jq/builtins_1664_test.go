package jq_test

// builtins_1664_test.go — #1664: the shared jq builtin set. sha256/0 has known
// vectors, takes a string only, and is available at EVERY compile site: the RA
// stage filter (Compile), the iterator (IterateValues), the CompileJQ/EvalValue
// path, the path template, and a widget widgetDataTemplate.

import (
	"context"
	"strings"
	"testing"

	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/pathtemplate"
	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets/widgetdatatemplate"
	jqsupport "github.com/krateo-platformops/snowplow/internal/support/jq"
)

const (
	shaEmpty = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	shaABC   = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
	// "héllo wörld ✓" — 2-byte and 3-byte UTF-8 sequences; its digest is the
	// SHA-256 of the UTF-8 bytes (sha256sum of the same bytes).
	nonASCII    = "héllo wörld ✓"
	shaNonASCII = "c2a59c71097b678dc5af2eb1f98ddc575b63948b0fa6740071a945673aaada4d"
)

func runFilter(t *testing.T, q string, in any) (any, error) {
	t.Helper()
	code, err := jqsupport.Compile(q)
	if err != nil {
		t.Fatalf("compile %q: %v", q, err)
	}
	it := code.RunWithContext(context.Background(), in)
	v, ok := it.Next()
	if !ok {
		t.Fatalf("%q yielded nothing", q)
	}
	if e, isErr := v.(error); isErr {
		return nil, e
	}
	return v, nil
}

func TestSha256_KnownVectors(t *testing.T) {
	for _, c := range []struct{ in, want string }{
		{"", shaEmpty}, {"abc", shaABC}, {nonASCII, shaNonASCII},
	} {
		got, err := runFilter(t, "sha256", c.in)
		if err != nil {
			t.Fatalf("sha256(%q): %v", c.in, err)
		}
		if got != c.want {
			t.Fatalf("sha256(%q) = %v, want %s", c.in, got, c.want)
		}
		if s := got.(string); len(s) != 64 || s != strings.ToLower(s) {
			t.Fatalf("sha256(%q) = %q: not 64 lowercase hex characters", c.in, s)
		}
	}
}

func TestSha256_NonStringInputIsAnError_NoCoercion(t *testing.T) {
	for name, in := range map[string]any{
		"null": nil, "number": 1, "float": 1.5, "bool": true,
		"array": []any{"abc"}, "object": map[string]any{"a": "abc"},
	} {
		if got, err := runFilter(t, "sha256", in); err == nil {
			t.Fatalf("sha256 of a %s = %v, want a jq error", name, got)
		}
	}
}

func TestSha256_AvailableAtEveryCompileSite(t *testing.T) {
	ctx := context.Background()
	data := map[string]any{"username": "abc"}

	t.Run("ra_stage_filter", func(t *testing.T) {
		got, err := runFilter(t, ".username | sha256", data)
		if err != nil || got != shaABC {
			t.Fatalf("got %v, %v", got, err)
		}
	})
	t.Run("iterator", func(t *testing.T) {
		vals, err := jqsupport.IterateValues(ctx, `[.username, ""] | map(sha256)`, data, nil)
		if err != nil || len(vals) != 2 || vals[0] != shaABC || vals[1] != shaEmpty {
			t.Fatalf("got %v, %v", vals, err)
		}
	})
	t.Run("compilejq_evalvalue", func(t *testing.T) {
		v, ok, err := api.EvalValue(ctx, `.username | sha256`, data, nil)
		if err != nil || !ok || v != shaABC {
			t.Fatalf("got %v, %v, %v", v, ok, err)
		}
	})
	t.Run("path_template", func(t *testing.T) {
		got, err := pathtemplate.Render(ctx, `${ "/api/v1/x/" + (.username | sha256 | .[0:16]) }`, data)
		if err != nil || got != "/api/v1/x/"+shaABC[:16] {
			t.Fatalf("got %q, %v", got, err)
		}
	})
	t.Run("path_template_interpolation_s7_form", func(t *testing.T) {
		got, err := pathtemplate.Render(ctx, `${ "/api/v1/namespaces/krateo-user-layouts/configmaps/dashboard-\(.username | sha256 | .[0:16])" }`, data)
		if err != nil || got != "/api/v1/namespaces/krateo-user-layouts/configmaps/dashboard-"+shaABC[:16] {
			t.Fatalf("got %q, %v", got, err)
		}
	})
	t.Run("widget_data_template", func(t *testing.T) {
		res, err := widgetdatatemplate.Resolve(ctx, widgetdatatemplate.ResolveOptions{
			Items: []templatesv1.WidgetDataTemplate{
				{ForPath: ".key", Expression: `${ .username | sha256 | .[0:16] }`},
			},
			DataSource: data,
		})
		if err != nil || len(res) != 1 || res[0].Value != shaABC[:16] {
			t.Fatalf("got %+v, %v", res, err)
		}
	})
}
