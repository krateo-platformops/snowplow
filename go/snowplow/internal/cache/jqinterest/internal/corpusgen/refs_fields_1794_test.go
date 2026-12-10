//go:build unit || integration

package main

import (
	"reflect"
	"strings"
	"testing"

	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
)

// refTemplateFieldKinds classifies every field of templatesv1.ResourceRef for a
// corpus: "string" (a jq template carried by the generic Template map),
// "map" (a map of templates, which the corpus must carry as a field of its
// own), "none" (never a template). It fails on a type it does not know, so a
// field added to ResourceRef cannot be silently dropped from the corpus the
// differential fuzz reads.
func refTemplateFieldKinds(t *testing.T) map[string]string {
	t.Helper()
	out := map[string]string{}
	rt := reflect.TypeOf(templatesv1.ResourceRef{})
	for i := 0; i < rt.NumField(); i++ {
		f := rt.Field(i)
		name := strings.Split(f.Tag.Get("json"), ",")[0]
		switch {
		case f.Type.Kind() == reflect.String:
			out[name] = "string"
		case f.Type == reflect.TypeOf(map[string]string(nil)):
			out[name] = "map"
		case name == "slice" && f.Type == reflect.TypeOf((*templatesv1.Slice)(nil)):
			out[name] = "none"
		case name == "inline" && f.Type.Kind() == reflect.Bool:
			out[name] = "none"
		default:
			t.Fatalf("ResourceRef field %q has type %s, which the corpus does not classify: carry it in the corpus (corpusgen ResourcesRef and the corpus test) or classify it as a non-template", name, f.Type)
		}
	}
	return out
}

// jsonFields is the set of json field names of a struct type.
func jsonFields(rt reflect.Type) map[string]bool {
	out := map[string]bool{}
	for i := 0; i < rt.NumField(); i++ {
		out[strings.Split(rt.Field(i).Tag.Get("json"), ",")[0]] = true
	}
	return out
}

// Every template-valued field of a resourcesRefsTemplate template reaches the
// corpus: strings through the generic Template map, a map-valued field through
// a field of its own.
func TestCorpusgen1794_CarriesEveryTemplateFieldOfAResourceRef(t *testing.T) {
	have := jsonFields(reflect.TypeOf(ResourcesRef{}))
	for name, kind := range refTemplateFieldKinds(t) {
		if kind == "map" && !have[name] {
			t.Fatalf("ResourceRef.%s is a map of templates but corpusgen's ResourcesRef has no %q field: the corpus would drop it", name, name)
		}
	}
	if !have["template"] {
		t.Fatal("corpusgen's ResourcesRef lost its Template map, which carries every string template field")
	}
}
