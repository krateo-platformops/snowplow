//go:build unit || integration

package resourcesrefstemplate

// extras_1792_test.go — #1792: a template's own extras, evaluated per item.
//
//	(a) each extras value is a jq template evaluated against the iterator item,
//	    like name and namespace: N items give N refs, each with its own values;
//	    a literal value stays literal; a template without extras is unchanged;
//	(b) a failing extras value fails the WHOLE template (#651), and the error
//	    names the key, never the value;
//	(c) THE GUARD: the ref fields createResourceRef evaluates and the templates
//	    NarrowWidget hands the read-set analysis are the same set. A field one
//	    side learns about and the other does not leaves the list edge's read set
//	    too narrow once narrowing is enforced (#1792 work item 3).

import (
	"context"
	"reflect"
	"sort"
	"strings"
	"testing"

	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"k8s.io/utils/ptr"
)

func TestExtras1792_EvaluatedPerIteratorItem(t *testing.T) {
	ds := map[string]any{"currencies": []any{
		map[string]any{"code": "EUR", "label": "Euro"},
		map[string]any{"code": "USD", "label": "Dollar"},
		map[string]any{"code": "GBP", "label": "Pound"},
	}}
	tpl := templatesv1.ResourceRefTemplate{
		Iterator: ptr.To("${ .currencies }"),
		Template: templatesv1.ResourceRef{
			ID: "${ \"tile-\" + .code }", Verb: "get", Resource: "panels", APIVersion: "widgets.templates.krateo.io/v1beta1",
			Name: "currency-tile", Namespace: "ns-1792",
			Extras: map[string]string{"currency": "${ .code }", "title": "${ .label }", "fixed": "literal"},
		},
	}
	got, err := Resolve(context.Background(), []templatesv1.ResourceRefTemplate{tpl}, ds)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 {
		t.Fatalf("want 3 refs (one per item), got %d", len(got))
	}
	for i, want := range []struct{ code, label string }{{"EUR", "Euro"}, {"USD", "Dollar"}, {"GBP", "Pound"}} {
		e := got[i].Extras
		if got[i].Name != "currency-tile" || e["currency"] != want.code || e["title"] != want.label || e["fixed"] != "literal" || len(e) != 3 {
			t.Fatalf("item %d: want its own extras {%s, %s, literal}; got name=%q extras=%v", i, want.code, want.label, got[i].Name, e)
		}
	}
	// The template's own map is not what the refs carry.
	got[0].Extras["currency"] = "mutated"
	if tpl.Template.Extras["currency"] != "${ .code }" || got[1].Extras["currency"] != "USD" {
		t.Fatal("refs share the template's (or each other's) extras map")
	}
}

func TestExtras1792_NoExtrasIsUnchanged(t *testing.T) {
	got, err := Resolve(context.Background(), []templatesv1.ResourceRefTemplate{a651Good()}, a651DS())
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].Extras != nil || got[1].Extras != nil {
		t.Fatalf("a template without extras yields refs without extras: %+v", got)
	}
}

func TestExtras1792_FailingValueFailsTheTemplateAndNamesTheKeyOnly(t *testing.T) {
	for _, iterated := range []bool{true, false} {
		bad := a651Good()
		bad.Template.Extras = map[string]string{"currency": "${ .secret + 1 }"}
		ds := a651DS()
		if !iterated {
			bad.Iterator = nil
			ds["secret"] = a651Sentinel // the non-iterated template reads the dict itself
		}
		got, err := Resolve(context.Background(), []templatesv1.ResourceRefTemplate{bad, a651Good()}, ds)
		if err == nil {
			t.Fatalf("iterated=%v: a failing extras value must fail its template", iterated)
		}
		if !strings.Contains(err.Error(), "extras[currency]") {
			t.Fatalf("iterated=%v: the error names the key: %v", iterated, err)
		}
		if strings.Contains(err.Error(), a651Sentinel) {
			t.Fatalf("iterated=%v: the error must carry the class only, never the data: %v", iterated, err)
		}
		if len(got) != 2 {
			t.Fatalf("iterated=%v: the failing template emits no ref (and the sibling still expands): %d refs", iterated, len(got))
		}
	}
}

// guardMarker is the template the guard puts on a ref field: it evaluates to
// "<field>" and is unique per field.
func guardMarker(field string) string { return `${ "m-` + field + `" }` }

// TestExtras1792_NarrowWidgetListsExactlyWhatCreateResourceRefEvaluates fills
// EVERY evaluable field of ResourceRef (found by reflection, so a field added
// later is filled too) with its own marker, renders the ref, and compares the
// fields that came out evaluated with the templates NarrowWidget lists.
func TestExtras1792_NarrowWidgetListsExactlyWhatCreateResourceRefEvaluates(t *testing.T) {
	tpl := templatesv1.ResourceRef{}
	rv := reflect.ValueOf(&tpl).Elem()
	rt := rv.Type()
	var filled []string
	for i := 0; i < rt.NumField(); i++ {
		f := rt.Field(i)
		name := f.Tag.Get("json")
		name = strings.Split(name, ",")[0]
		switch {
		case name == "verb":
			// Copied as is, never a template (createResourceRef: out.Verb = Verb).
			continue
		case f.Type.Kind() == reflect.String:
			rv.Field(i).SetString(guardMarker(name))
			filled = append(filled, name)
		case f.Type == reflect.TypeOf(map[string]string(nil)):
			rv.Field(i).Set(reflect.ValueOf(map[string]string{"k": guardMarker(name + ".k")}))
			filled = append(filled, name+".k")
		case name == "slice" && f.Type == reflect.TypeOf((*templatesv1.Slice)(nil)):
			// Pagination data, never a template.
		case name == "inline" && f.Type.Kind() == reflect.Bool:
			// A flag, never a template.
		default:
			// A field type this guard does not classify: it may be a template
			// createResourceRef evaluates and NarrowWidget must list. Classify it
			// here (and in NarrowWidget, corpusgen and the corpus test) before
			// anything else.
			t.Fatalf("ResourceRef field %q has type %s, which this guard does not classify as a template or a non-template", name, f.Type)
		}
	}
	if len(filled) < 6 {
		t.Fatalf("PRECONDITION: the reflection found too few evaluable fields: %v", filled)
	}

	ref, err := createResourceRef(context.Background(), &templatesv1.ResourceRefTemplate{Template: tpl}, map[string]any{})
	if err != nil {
		t.Fatal(err)
	}
	// What came out evaluated: every string field / extras value that now holds
	// its marker's output.
	var evaluated []string
	rr := reflect.ValueOf(ref)
	for i := 0; i < rt.NumField(); i++ {
		name := strings.Split(rt.Field(i).Tag.Get("json"), ",")[0]
		switch v := rr.Field(i).Interface().(type) {
		case string:
			if strings.HasPrefix(v, "m-") {
				evaluated = append(evaluated, name)
			}
		case map[string]string:
			for k, val := range v {
				if strings.HasPrefix(val, "m-") {
					evaluated = append(evaluated, name+"."+k)
				}
			}
		}
	}
	sort.Strings(evaluated)

	w := api.NarrowWidget(nil, []templatesv1.ResourceRefTemplate{{Template: tpl}})
	if len(w.ResourcesRefs) != 1 {
		t.Fatalf("NarrowWidget: want 1 resourcesRefs entry, got %d", len(w.ResourcesRefs))
	}
	var listed []string
	byMarker := map[string]string{}
	for _, f := range filled {
		byMarker[guardMarker(f)] = f
	}
	for _, q := range w.ResourcesRefs[0].Fields {
		name, ok := byMarker[q]
		if !ok {
			t.Fatalf("NarrowWidget lists a template that is no field of the ref: %q", q)
		}
		listed = append(listed, name)
	}
	sort.Strings(listed)

	if !reflect.DeepEqual(evaluated, listed) {
		t.Fatalf("DIVERGED: createResourceRef evaluates %v but NarrowWidget lists %v.\n"+
			"A field evaluated but not listed leaves the list edge's read set too narrow; update both together.",
			evaluated, listed)
	}
	// And every field the reflection filled is evaluated, so a new field that
	// createResourceRef forgot cannot pass as "neither side knows it".
	sort.Strings(filled)
	if !reflect.DeepEqual(filled, evaluated) {
		t.Fatalf("a ref field is a template for the author but createResourceRef does not evaluate it: filled %v, evaluated %v", filled, evaluated)
	}
}
