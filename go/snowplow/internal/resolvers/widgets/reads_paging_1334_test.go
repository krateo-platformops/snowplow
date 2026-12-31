package widgets

import (
	"testing"

	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
)

// Whether a widget's result can depend on its request's page/perPage: by itself, or
// through the RESTAction it names.
func TestIssue1334_ReadsPaging_Widget(t *testing.T) {
	pages := map[string]any{"spec": map[string]any{"filter": "{rows: .items[.slice.offset:]}"}}
	fixed := map[string]any{"spec": map[string]any{"filter": "{rows: .items}"}}
	apiRef := map[string]any{"name": "rows", "namespace": "demo"}
	data := func(expression string) []any {
		return []any{map[string]any{"forPath": "title", "expression": expression}}
	}
	refs := func(iterator, name string) []any {
		return []any{map[string]any{"iterator": iterator, "template": map[string]any{
			"id": "${ .id }", "name": name, "namespace": "demo", "resource": "panels", "apiVersion": "v1", "verb": "GET"}}}
	}
	for name, c := range map[string]struct {
		spec map[string]any
		ra   map[string]any // nil: not in memory
		want bool
	}{
		"its RESTAction does":           {map[string]any{"apiRef": apiRef, "widgetDataTemplate": data("${ .rows }")}, pages, true},
		"its RESTAction isn't held":     {map[string]any{"apiRef": apiRef, "widgetDataTemplate": data("${ .rows }")}, nil, true},
		"its RESTAction has no filter":  {map[string]any{"apiRef": apiRef}, map[string]any{"spec": map[string]any{}}, true},
		"widgetDataTemplate":            {map[string]any{"widgetDataTemplate": data("${ .slice.page }")}, nil, true},
		"widgetDataTemplate, all of it": {map[string]any{"widgetDataTemplate": data("${ . }")}, nil, true},
		"the template's iterator":       {map[string]any{"resourcesRefsTemplate": refs("${ .rows[.slice.offset:] }", "a")}, nil, true},
		"the template's name":           {map[string]any{"resourcesRefsTemplate": refs("${ .rows }", "${ .slice.page }")}, nil, true},
		"its RESTAction does, by all of its text": {map[string]any{"apiRef": apiRef}, map[string]any{"spec": map[string]any{
			"filter": `del(.secret) + {hint: "${1}"}`}}, true},
		"the iterator, all of it": {map[string]any{"resourcesRefsTemplate": refs("${ [.[]] }", "a")}, nil, true},
		"a widget it renders in place": {map[string]any{"resourcesRefs": map[string]any{"items": []any{
			map[string]any{"id": "a", "name": "a"}, map[string]any{"id": "b", "name": "b", "inline": true}}}}, nil, true},
		"apiRef of a wrong shape": {map[string]any{"apiRef": "rows"}, fixed, true},

		"neither it nor its RESTAction": {map[string]any{"apiRef": apiRef, "widgetDataTemplate": data(`${ (.rows | length | tostring) + " rows" }`),
			"resourcesRefsTemplate": refs("${ .rows }", "${ .name }"),
			"resourcesRefs": map[string]any{"items": []any{map[string]any{"id": "a", "name": "a", "inline": false,
				"slice": map[string]any{"page": int64(1), "perPage": int64(5)}}}}}, fixed, false},
		"a widget of fixed values":  {map[string]any{"widgetData": map[string]any{"title": "slice"}, "widgetDataTemplate": data("a title")}, nil, false},
		"an iterator that isn't jq": {map[string]any{"resourcesRefsTemplate": refs("keys", "a")}, nil, false},
		"an empty spec":             {map[string]any{}, nil, false},
	} {
		obj := map[string]any{"spec": c.spec}
		got := OwnTextsReadPaging(obj) || RESTActionReadsPaging(obj, func(ref templatesv1.ObjectReference) bool {
			if ref.Name != "rows" || ref.Namespace != "demo" || ref.Resource != "restactions" {
				t.Errorf("%s: asked for %+v", name, ref)
			}
			return c.ra == nil || api.RESTActionReadsPaging(c.ra)
		})
		if got != c.want {
			t.Errorf("RED: %s: reads paging = %v, want %v", name, got, c.want)
		}
	}
}
