//go:build unit || integration

package main

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
)

// sentinelTemplate builds a resourcesRefsTemplate `template` from every field of
// templatesv1.ResourceRef, each templated field set to its own sentinel (a
// string field to a string, a map-valued field to a map of strings), as the
// object a widget CR carries. It fails on a field type it does not know, so a
// field added to the API must be classified here.
func sentinelTemplate(t *testing.T) (tpl map[string]any, sentinels map[string]string) {
	t.Helper()
	tpl, sentinels = map[string]any{}, map[string]string{}
	rt := reflect.TypeOf(templatesv1.ResourceRef{})
	for i := 0; i < rt.NumField(); i++ {
		f := rt.Field(i)
		name := strings.Split(f.Tag.Get("json"), ",")[0]
		switch {
		case f.Type.Kind() == reflect.String:
			s := "${ .S_" + name + " }"
			tpl[name], sentinels[name] = s, s
		case f.Type == reflect.TypeOf(map[string]string(nil)):
			s := "${ .S_" + name + "_k }"
			tpl[name], sentinels[name+".k"] = map[string]any{"k": s}, s
		case name == "slice" && f.Type == reflect.TypeOf((*templatesv1.Slice)(nil)):
		case name == "inline" && f.Type.Kind() == reflect.Bool:
		default:
			t.Fatalf("ResourceRef field %q has type %s, which this test does not classify: say whether it is a template and how the corpus carries it", name, f.Type)
		}
	}
	return tpl, sentinels
}

// Every templated field of a resourcesRefsTemplate template, run through the
// real corpusgen add(), is in the corpus it writes.
func TestCorpusgen1794_CarriesEveryTemplatedFieldOfAResourceRef(t *testing.T) {
	tpl, sentinels := sentinelTemplate(t)
	c := &Corpus{}
	add(c, map[string]any{
		"apiVersion": "widgets.templates.krateo.io/v1beta1",
		"kind":       "Panel",
		"metadata":   map[string]any{"name": "w", "namespace": "ns"},
		"spec": map[string]any{
			"apiRef":                map[string]any{"name": "ra", "namespace": "ns"},
			"resourcesRefsTemplate": []any{map[string]any{"iterator": "${ .items }", "template": tpl}},
		},
	})
	if len(c.Widgets) != 1 || len(c.Widgets[0].ResourcesRefs) != 1 {
		t.Fatalf("want one widget with one template, got %+v", c.Widgets)
	}
	// What the corpus writes, as the corpus reader sees it.
	raw, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	for field, s := range sentinels {
		if !strings.Contains(string(raw), s) {
			t.Fatalf("#1794 corpus RED: the templated field %q (%s) is not in the corpus corpusgen writes", field, s)
		}
	}
}
