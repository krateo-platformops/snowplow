package widgetdatatemplate_test

import (
	"context"
	"testing"

	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets/widgetdatatemplate"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A jq expression that produces NO output (`empty`) assigns nothing; `null`
// and `""` are real values and still assign. Multi-output keeps the
// jqutil.Eval behaviour: outputs are concatenated as JSON text and the first
// JSON value of that text wins.
func TestResolve_NoOutputOmitsTheKey(t *testing.T) {
	dict := map[string]any{"a": 1, "list": []any{1, 2}}
	cases := []struct {
		name string
		expr string
		want []widgetdatatemplate.EvalResult
	}{
		{"empty omits", `${ empty }`, []widgetdatatemplate.EvalResult{}},
		{"failed select omits", `${ .a | select(. > 5) }`, []widgetdatatemplate.EvalResult{}},
		{"empty in alternative omits", `${ .missing // empty }`, []widgetdatatemplate.EvalResult{}},
		{"null assigns nil", `${ null }`, []widgetdatatemplate.EvalResult{{Path: "k", Value: nil}}},
		{"absent field is null, assigns nil", `${ .missing }`, []widgetdatatemplate.EvalResult{{Path: "k", Value: nil}}},
		{"empty string assigns empty string", `${ "" }`, []widgetdatatemplate.EvalResult{{Path: "k", Value: ""}}},
		{"empty array assigns empty array", `${ [] }`, []widgetdatatemplate.EvalResult{{Path: "k", Value: []any{}}}},
		{"collected empty is an array, not no-output", `${ [.list[] | select(. > 5)] }`, []widgetdatatemplate.EvalResult{{Path: "k", Value: []any{}}}},
		{"false assigns false", `${ false }`, []widgetdatatemplate.EvalResult{{Path: "k", Value: false}}},
		// Unchanged multi-output behaviour (documented, not endorsed).
		{"two numbers concatenate", `${ 1, 2 }`, []widgetdatatemplate.EvalResult{{Path: "k", Value: int32(12)}}},
		{"two strings: first wins", `${ "a", "b" }`, []widgetdatatemplate.EvalResult{{Path: "k", Value: "a"}}},
		{"one output after a no-output branch", `${ (empty, "x") }`, []widgetdatatemplate.EvalResult{{Path: "k", Value: "x"}}},
		{"static (non-jq) expression assigns itself", `plain`, []widgetdatatemplate.EvalResult{{Path: "k", Value: "plain"}}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := widgetdatatemplate.Resolve(context.Background(), widgetdatatemplate.ResolveOptions{
				Items:      []templatesv1.WidgetDataTemplate{{ForPath: "k", Expression: c.expr}},
				DataSource: dict,
			})
			require.NoError(t, err)
			assert.Equal(t, c.want, got)
		})
	}
}

// The omitted entry must not disturb its neighbours: they keep their order
// and values.
func TestResolve_NoOutputEntryDoesNotDropNeighbours(t *testing.T) {
	got, err := widgetdatatemplate.Resolve(context.Background(), widgetdatatemplate.ResolveOptions{
		Items: []templatesv1.WidgetDataTemplate{
			{ForPath: "a", Expression: `${ 1 }`},
			{ForPath: "b", Expression: `${ empty }`},
			{ForPath: "c", Expression: `${ "" }`},
		},
		DataSource: map[string]any{},
	})
	require.NoError(t, err)
	assert.Equal(t, []widgetdatatemplate.EvalResult{
		{Path: "a", Value: int32(1)},
		{Path: "c", Value: ""},
	}, got)
}
