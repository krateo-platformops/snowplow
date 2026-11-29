package widgets

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// A widgetDataTemplate entry whose jq produces no output (`empty`) assigns
// nothing: a static widgetData value stays, an absent key stays absent. `null`
// and `""` still assign.
func TestResolveWidgetData_NoOutputKeepsStaticAndOmitsAbsent(t *testing.T) {
	w := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "widgets.templates.krateo.io/v1beta1",
		"kind":       "Alert",
		"metadata":   map[string]any{"name": "w", "namespace": "demo-system"},
		"spec": map[string]any{
			"widgetData": map[string]any{"kept": "static", "overwrittenNull": "static", "overwrittenEmptyStr": "static"},
			"widgetDataTemplate": []any{
				map[string]any{"forPath": "kept", "expression": `${ empty }`},
				map[string]any{"forPath": "rowsFold", "expression": `${ .fold | select(. != null) }`},
				map[string]any{"forPath": "overwrittenNull", "expression": `${ null }`},
				map[string]any{"forPath": "overwrittenEmptyStr", "expression": `${ "" }`},
			},
		},
	}}

	got, err := resolveWidgetData(context.Background(), w, map[string]any{})
	require.NoError(t, err)
	assert.Equal(t, "static", got["kept"], "no output must leave the static value")
	_, present := got["rowsFold"]
	assert.False(t, present, "no output must leave an absent key absent")
	v, present := got["overwrittenNull"]
	assert.True(t, present)
	assert.Nil(t, v, "null still assigns null")
	assert.Equal(t, "", got["overwrittenEmptyStr"], `"" still assigns ""`)

	got, err = resolveWidgetData(context.Background(), w, map[string]any{"fold": "open"})
	require.NoError(t, err)
	assert.Equal(t, "open", got["rowsFold"], "a value is still assigned when the expression yields one")
}
