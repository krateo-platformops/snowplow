package widgets

import (
	"testing"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// TestResolve_RegistersTheRenderedTemplatesOnTheKeysNarrowScope pins #1687's
// hand-off: widgets.Resolve gives the cell's narrow scope the templates it
// renders (read through the same accessors), so the list-narrowing analysis of
// the key sees a clock read in a widgetDataTemplate. Dropping the registration
// leaves the scope empty and the analysis blind to the widget (RED).
func TestResolve_RegistersTheRenderedTemplatesOnTheKeysNarrowScope(t *testing.T) {
	stubApiRef(t, map[string]any{"list": []any{}}, nil)
	stubValidate(t, nil)
	ctx := cache.WithL1KeyContext(hermeticCtx(t), "w1687-key")

	w := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "widgets.templates.krateo.io/v1beta1",
		"kind":       "Anything",
		"metadata":   map[string]any{"name": "w", "namespace": "demo-system"},
		"spec": map[string]any{
			"widgetData": map[string]any{"label": "x"},
			"widgetDataTemplate": []any{
				map[string]any{"forPath": "at", "expression": "${ now | todate }"},
			},
			"resourcesRefsTemplate": []any{
				map[string]any{
					"iterator": "${ .list }",
					"template": map[string]any{"id": "${ .name }", "name": "${ .name }", "namespace": "ns",
						"resource": "things", "apiVersion": "v1", "verb": "GET"},
				},
			},
		},
	}}
	_, err := Resolve(ctx, ResolveOptions{In: w})
	require.NoError(t, err)

	got := cache.NarrowScopeFromContext(ctx, "w1687-key").Widgets()
	require.Len(t, got, 1, "the widget's templates must be on the key's scope")
	assert.Contains(t, got[0].DataTemplates, "${ now | todate }")
	require.Len(t, got[0].ResourcesRefs, 1)
	assert.Equal(t, "${ .list }", got[0].ResourcesRefs[0].Iterator)
	assert.Contains(t, got[0].ResourcesRefs[0].Fields, "${ .name }")
}
