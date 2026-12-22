//go:build unit || integration

package main

import (
	"reflect"
	"testing"
)

// #1792 — the corpus keeps a resourcesRefsTemplate's extras templates, so the
// differential fuzz analyses them with the other templated fields.
func TestCorpusgen1792_KeepsResourcesRefsTemplateExtras(t *testing.T) {
	c := &Corpus{}
	add(c, map[string]any{
		"apiVersion": "widgets.templates.krateo.io/v1beta1",
		"kind":       "Panel",
		"metadata":   map[string]any{"name": "w", "namespace": "ns"},
		"spec": map[string]any{
			"apiRef": map[string]any{"name": "ra", "namespace": "ns"},
			"resourcesRefsTemplate": []any{
				map[string]any{
					"iterator": "${ .items }",
					"template": map[string]any{
						"id": "${ .name }", "verb": "get",
						"extras": map[string]any{"currency": "${ .code }", "fixed": "x"},
					},
				},
				map[string]any{"template": map[string]any{"id": "plain"}},
			},
		},
	})
	if len(c.Widgets) != 1 || len(c.Widgets[0].ResourcesRefs) != 2 {
		t.Fatalf("want one widget with two templates, got %+v", c.Widgets)
	}
	rr := c.Widgets[0].ResourcesRefs
	if want := map[string]string{"currency": "${ .code }", "fixed": "x"}; !reflect.DeepEqual(rr[0].Extras, want) {
		t.Fatalf("extras = %v, want %v", rr[0].Extras, want)
	}
	if _, isString := rr[0].Template["extras"]; isString {
		t.Fatalf("extras is a map, not a string field of the template: %v", rr[0].Template)
	}
	if rr[1].Extras != nil {
		t.Fatalf("a template without extras has none: %v", rr[1].Extras)
	}
}
