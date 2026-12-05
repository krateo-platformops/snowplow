package widgets

// issue1730_access_dict_not_surfaced_test.go — #1730: an apiRef widget with NO
// render template stays identity-free (isRBACSensitiveApiRefWidget is
// unchanged) because it cannot surface the apiRef RESTAction's dict: the dict
// reaches status only through widgetDataTemplate / resourcesRefsTemplate. So an
// access stage's per-caller verdict cannot land in the shared identity-free
// cell through such a widget.

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

const canary1730 = "CANARY-1730-ACCESS-VERDICT"

func TestIssue1730_ApiRefWidgetWithoutTemplate_CannotSurfaceTheDict(t *testing.T) {
	// The apiRef's resolved dict carries an access-stage result.
	ds := map[string]any{
		"perm": []any{map[string]any{"verb": canary1730, "group": "g", "resource": "r",
			"namespace": "", "name": "", "allowed": true}},
	}
	stubApiRef(t, ds, nil)
	stubValidate(t, nil)

	w := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "widgets.templates.krateo.io/v1beta1",
		"kind":       "Button",
		"metadata":   map[string]any{"name": "w", "namespace": "demo-system"},
		"spec": map[string]any{
			"apiRef":     map[string]any{"name": "ra", "namespace": "demo-system"},
			"widgetData": map[string]any{"label": "static"},
		},
	}}
	_, err := Resolve(hermeticCtx(t), ResolveOptions{In: w})
	require.NoError(t, err)

	body, _ := json.Marshal(w.Object["status"])
	assert.NotContains(t, string(body), canary1730, "no template: the apiRef dict has no way into the widget's status")

	// CONTROL: the same dict DOES surface through a template (so the arm is not
	// vacuous, and that is the class isRBACSensitiveApiRefWidget routes away).
	stubApiRef(t, ds, nil)
	w2 := w.DeepCopy()
	spec := w2.Object["spec"].(map[string]any)
	spec["widgetDataTemplate"] = []any{map[string]any{"forPath": "label", "expression": `${ .perm[0].verb }`}}
	_, err = Resolve(hermeticCtx(t), ResolveOptions{In: w2})
	require.NoError(t, err)
	body2, _ := json.Marshal(w2.Object["status"])
	assert.Contains(t, string(body2), canary1730, "CONTROL: a template can surface the dict")
}
