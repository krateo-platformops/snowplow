package jqinterest

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
)

// Every templated field of a resourcesRefsTemplate template, in a corpus
// document, comes out of the corpus loader as a template of the widget's
// resourcesRefs: the string fields (except verb, which is not a template)
// through the Template map, a map-valued field (extras, #1792) through its own
// field. A field added to templatesv1.ResourceRef that this test cannot classify
// fails it, so the analysis cannot silently skip a field.
func TestCorpus1794_LoadsEveryTemplatedFieldOfAResourceRef(t *testing.T) {
	tpl := map[string]any{}
	extrasDoc := map[string]any{}
	want := map[string]string{} // field -> sentinel
	rt := reflect.TypeOf(templatesv1.ResourceRef{})
	for i := 0; i < rt.NumField(); i++ {
		f := rt.Field(i)
		name := strings.Split(f.Tag.Get("json"), ",")[0]
		switch {
		case f.Type.Kind() == reflect.String:
			s := "${ .S_" + name + " }"
			tpl[name] = s
			if name != "verb" {
				want[name] = s
			}
		case f.Type == reflect.TypeOf(map[string]string(nil)):
			s := "${ .S_" + name + "_k }"
			extrasDoc[name] = map[string]any{"k": s}
			want[name+".k"] = s
		case name == "slice" && f.Type == reflect.TypeOf((*templatesv1.Slice)(nil)):
		case name == "inline" && f.Type.Kind() == reflect.Bool:
		default:
			t.Fatalf("ResourceRef field %q has type %s, which this test does not classify: say whether it is a template and how the corpus carries it", name, f.Type)
		}
	}
	// The corpus document, in the shape corpusgen writes (Template carries the
	// string fields; a map-valued field has a field of its own).
	rr := map[string]any{"iterator": "${ .items }", "template": tpl}
	for k, v := range extrasDoc {
		rr[k] = v
	}
	doc, err := json.Marshal(map[string]any{
		"restactions": []any{map[string]any{"name": "ra", "namespace": "ns",
			"stages": []any{map[string]any{"name": "s", "path": "/apis/x/v1/things"}}}},
		"widgets": []any{map[string]any{"kind": "Panel", "name": "w", "namespace": "ns", "apiRef": "ns/ra",
			"resourcesRefsTemplate": []any{rr}}},
	})
	if err != nil {
		t.Fatal(err)
	}

	_, chains := parseCorpus(t, doc)
	var fields []string
	for _, ch := range chains {
		if ch.chain.Widget == nil {
			continue
		}
		for _, r := range ch.chain.Widget.ResourcesRefs {
			fields = append(fields, r.Fields...)
		}
	}
	if len(fields) == 0 {
		t.Fatal("PRECONDITION: the loader produced no widget chain")
	}
	got := strings.Join(fields, "\n")
	for field, s := range want {
		if !strings.Contains(got, s) {
			t.Fatalf("#1794 corpus RED: the templated field %q (%s) is not among the resourcesRefs templates the loader hands to the analysis", field, s)
		}
	}
}
