package jqinterest

import (
	"reflect"
	"strings"
	"testing"

	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
)

// The corpus test reads every template-valued field of a resourcesRefsTemplate
// template: the string ones through the generic Template map, a map-valued one
// (extras, #1792) through a field of its own. This fails on a ResourceRef field
// of a type it does not classify, so a field added to the API cannot be left
// out of the analysis unnoticed (the same classification as corpusgen's).
func TestCorpus1794_ReadsEveryTemplateFieldOfAResourceRef(t *testing.T) {
	refs := reflect.TypeOf(corpusFile{}).
		Field(mustField(t, reflect.TypeOf(corpusFile{}), "Widgets")).Type.Elem()
	rrt := refs.Field(mustField(t, refs, "ResourcesRefs")).Type.Elem()
	have := map[string]bool{}
	for i := 0; i < rrt.NumField(); i++ {
		have[strings.Split(rrt.Field(i).Tag.Get("json"), ",")[0]] = true
	}
	if !have["template"] {
		t.Fatal("the corpus test lost the Template map that carries every string template field")
	}

	rt := reflect.TypeOf(templatesv1.ResourceRef{})
	for i := 0; i < rt.NumField(); i++ {
		f := rt.Field(i)
		name := strings.Split(f.Tag.Get("json"), ",")[0]
		switch {
		case f.Type.Kind() == reflect.String:
		case f.Type == reflect.TypeOf(map[string]string(nil)):
			if !have[name] {
				t.Fatalf("ResourceRef.%s is a map of templates but the corpus test reads no %q field", name, name)
			}
		case name == "slice" && f.Type == reflect.TypeOf((*templatesv1.Slice)(nil)):
		case name == "inline" && f.Type.Kind() == reflect.Bool:
		default:
			t.Fatalf("ResourceRef field %q has type %s, which the corpus test does not classify", name, f.Type)
		}
	}
}

func mustField(t *testing.T, rt reflect.Type, name string) int {
	t.Helper()
	f, ok := rt.FieldByName(name)
	if !ok {
		t.Fatalf("%s has no field %s", rt, name)
	}
	return f.Index[0]
}
