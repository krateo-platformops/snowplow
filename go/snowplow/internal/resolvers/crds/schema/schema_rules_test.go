package schema

// The kept rules (schema_rules.go) against the check as it always was:
// kube-openapi over the whole document. For every document below the verdict of
// both must be the same, and so must the text of the error.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"weak"

	apiextensions "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions"
	"k8s.io/apiextensions-apiserver/pkg/apiserver/validation"
	runtimeschema "k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/kube-openapi/pkg/validation/spec"
)

// both is one schema with the two ways to check a document against it.
type both struct {
	crv     *apiextensions.CustomResourceValidation
	kept    *keptSchema
	library validation.SchemaValidator
}

func bothOf(t *testing.T, crv *apiextensions.CustomResourceValidation) *both {
	t.Helper()
	library, _, err := validation.NewSchemaValidator(crv.OpenAPIV3Schema)
	if err != nil {
		t.Fatal(err)
	}
	return &both{crv: crv, kept: keepSchema(crv), library: library}
}

func (b *both) valid(doc map[string]any) bool {
	return len(validation.ValidateCustomResource(nil, doc, b.library)) == 0
}

// sameVerdict reports what is wrong, or "". The kept rules may be unsure about a
// valid document, which costs the whole check but changes nothing; that they
// never are for these documents is what makes them worth having.
func (b *both) sameVerdict(doc map[string]any) string {
	certain, valid := b.kept.certainlyValid(doc), b.valid(doc)
	switch {
	case certain && !valid:
		return fmt.Sprintf("WRONG: certainly valid, but the whole check says %v", validateCustomResource(b.crv, doc))
	case valid && !certain:
		return "UNSURE: valid, but the kept rules don't say so"
	}
	return ""
}

// keepForConfigMaps puts crv into the memo under a built-in kind, whose plural
// no request asks for, and returns the real check of a widget with the data doc.
func keepForConfigMaps(t *testing.T, crv *apiextensions.CustomResourceValidation) func(doc map[string]any) error {
	t.Helper()
	resetCRDSchemaMemoForTest()
	t.Cleanup(resetCRDSchemaMemoForTest)
	storeCRDSchema(runtimeschema.GroupVersionResource{Version: "v1", Resource: "configmaps"}, crv, currentSchemaGen())
	return checkConfigMap
}

func checkConfigMap(doc map[string]any) error {
	return ValidateObjectStatus(context.Background(), nil, map[string]any{
		"apiVersion": "v1", "kind": "ConfigMap", "metadata": map[string]any{"name": "w", "namespace": "ns"},
		"status": map[string]any{widgetDataKey: doc},
	})
}

// sameText compares the error of the real check with the one of the whole check.
// Several errors come in the order of a map, in both: then the same ones.
func sameText(whole, now error) string {
	if whole == nil || now == nil {
		if whole == nil && now == nil {
			return ""
		}
		return fmt.Sprintf("WRONG: %v, the whole check says %v", now, whole)
	}
	var invalid *InvalidStatusError
	if !errors.As(now, &invalid) {
		return fmt.Sprintf("WRONG: a %T, want *InvalidStatusError", now)
	}
	same := whole.Error() == now.Error()
	if strings.HasPrefix(whole.Error(), "[") {
		same = equalStringSlices(sortedErrParts(whole), sortedErrParts(now))
	}
	if !same {
		return fmt.Sprintf("WRONG text:\n  now    %v\n  before %v", now, whole)
	}
	return ""
}

// sample is a value that obeys s, as far as its parts can be made: with all that
// s names, or only with what it requires.
func sample(s *apiextensions.JSONSchemaProps, all bool) any {
	if len(s.Enum) > 0 {
		return any(s.Enum[0])
	}
	switch {
	case s.XIntOrString, s.Type == "integer", s.Type == "number":
		n := int64(1)
		if s.Minimum != nil && float64(n) < *s.Minimum {
			n = int64(*s.Minimum)
		}
		return n
	case s.Type == "boolean":
		return true
	case s.Type == "array":
		n := 0
		if all {
			n = 1
		}
		if s.MinItems != nil {
			n = max(n, int(*s.MinItems))
		}
		list := []any{}
		for range n {
			var item any = "a"
			if s.Items != nil && s.Items.Schema != nil {
				item = sample(s.Items.Schema, all)
			}
			list = append(list, item)
		}
		return list
	case s.Type == "object":
		needed := slices.Clone(s.Required)
		if len(s.AnyOf) > 0 {
			needed = append(needed, s.AnyOf[0].Required...)
		}
		object := map[string]any{}
		for name, property := range s.Properties {
			if all || slices.Contains(needed, name) {
				object[name] = sample(&property, all)
			}
		}
		if all && s.AdditionalProperties != nil && s.AdditionalProperties.Schema != nil {
			object["other"] = sample(s.AdditionalProperties.Schema, all)
		}
		return object
	}
	for _, text := range someTexts {
		leaf := *s
		leaf.Nullable = false
		if library, _, err := validation.NewSchemaValidator(&leaf); err == nil && library.Validate(text).IsValid() {
			return text
		}
	}
	return "a"
}

// someTexts hold one for each pattern of the widget types.
var someTexts = []string{"a", "404", "/a", "10%", "krateo-a", "https://a", "", "zz zz", strings.Repeat("a", 80), strings.Repeat("é", 3)}

// values are what a place with the schema s is tried with: every kind of value,
// what s allows, and one step beyond each of its limits.
func values(s *apiextensions.JSONSchemaProps) []any {
	all := []any{
		nil, true, int64(0), int64(1), int64(-1), int64(1) << 40, 1.5, 2.0, 1e300, 9007199254740992.0,
		[]any{}, []any{"a"}, []any{int64(1)}, []any{nil}, []any{"a", "a"}, []any(nil), map[string]any(nil),
		map[string]any{}, map[string]any{"other": "a"}, map[string]any{"other": map[string]any{"x": int64(1)}},
		sample(s, true), sample(s, false),
	}
	for _, text := range someTexts {
		all = append(all, text)
	}
	for _, v := range s.Enum {
		all = append(all, any(v))
	}
	for _, bound := range []*float64{s.Minimum, s.Maximum, s.MultipleOf} {
		if bound != nil {
			all = append(all, *bound, *bound-1, *bound+1, *bound+0.5, int64(*bound), int64(*bound)-1, int64(*bound)+1)
		}
	}
	for _, length := range []*int64{s.MinLength, s.MaxLength} {
		if length != nil {
			for n := max(0, *length-1); n <= *length+1; n++ {
				all = append(all, strings.Repeat("a", int(n)), strings.Repeat("é", int(n)))
			}
		}
	}
	for _, count := range []*int64{s.MinItems, s.MaxItems} {
		if count != nil {
			var item any = "a"
			if s.Items != nil && s.Items.Schema != nil {
				item = sample(s.Items.Schema, false)
			}
			for n := max(0, *count-1); n <= *count+1; n++ {
				all = append(all, slices.Repeat([]any{item}, int(n)))
			}
		}
	}
	for _, count := range []*int64{s.MinProperties, s.MaxProperties} {
		if count != nil {
			var value any = "a"
			if s.AdditionalProperties != nil && s.AdditionalProperties.Schema != nil {
				value = sample(s.AdditionalProperties.Schema, false)
			}
			for n := max(0, *count-1); n <= *count+1; n++ {
				object := map[string]any{}
				for i := range n {
					object[fmt.Sprintf("p%d", i)] = value
				}
				all = append(all, object)
			}
		}
	}
	for _, with := range []bool{true, false} {
		object, isObject := sample(s, with).(map[string]any)
		if !isObject {
			continue
		}
		more := maps.Clone(object)
		more["unknownField"] = "a"
		all = append(all, more)
		for name := range object {
			less := maps.Clone(object)
			delete(less, name)
			all = append(all, less)
		}
	}
	return all
}

// everyPlace calls try for each place of the schema s, with the function that
// puts a value there, in a document that holds only what it must besides.
func everyPlace(s *apiextensions.JSONSchemaProps, at string, put func(any) any, try func(s *apiextensions.JSONSchemaProps, at string, put func(any) any)) {
	try(s, at, put)
	inObject := func(name string) func(any) any {
		return func(v any) any {
			object, _ := sample(s, false).(map[string]any)
			if object == nil {
				object = map[string]any{}
			}
			object[name] = v
			return put(object)
		}
	}
	for name, property := range s.Properties {
		everyPlace(&property, at+"."+name, inObject(name), try)
	}
	if s.AdditionalProperties != nil && s.AdditionalProperties.Schema != nil {
		everyPlace(s.AdditionalProperties.Schema, at+".<other>", inObject("other"), try)
	}
	if s.Items != nil && s.Items.Schema != nil {
		everyPlace(s.Items.Schema, at+"[]", func(v any) any {
			list := []any{v}
			for s.MinItems != nil && int64(len(list)) < *s.MinItems {
				list = append(list, sample(s.Items.Schema, false))
			}
			return put(list)
		}, try)
	}
}

// descriptions are no rules: two places that differ only there are one schema.
var descriptions = regexp.MustCompile(`"Description":"(?:[^"\\]|\\.)*",`)

func itself(v any) any { return v }

// TestKeptRules_EveryWidgetType: every place of every widget type, with every
// value of values. The text is compared for one refused document of each
// distinct schema (the error comes from the whole check, which is unchanged).
func TestKeptRules_EveryWidgetType(t *testing.T) {
	crds := widgetCRDs(t)
	if len(crds) != 53 {
		t.Fatalf("SETUP: %d widget types, want 53", len(crds))
	}
	type refused struct {
		at  string
		doc map[string]any
	}
	var (
		mu    sync.Mutex
		texts = map[string][]refused{}
		crvs  = map[string]*apiextensions.CustomResourceValidation{}
		seen  = map[string]bool{}
		tried int
	)
	t.Run("verdict", func(t *testing.T) {
		for file, crd := range crds {
			t.Run(file, func(t *testing.T) {
				t.Parallel()
				crv, err := extractOpenAPISchemaFromCRD(crd, "v1beta1")
				if err != nil {
					t.Fatal(err)
				}
				b := bothOf(t, crv)
				root := crv.OpenAPIV3Schema
				some, _ := sample(root, false).(map[string]any)
				full, _ := sample(root, true).(map[string]any)
				if !b.valid(some) && !b.valid(full) {
					t.Errorf("SETUP: no valid document to start from: %v", validateCustomResource(crv, some))
				}
				n, wrong := 0, 0
				var mine []refused
				everyPlace(root, file, itself, func(s *apiextensions.JSONSchemaProps, at string, put func(any) any) {
					text, err := json.Marshal(s)
					if err != nil {
						t.Fatal(err)
					}
					mu.Lock()
					rules := descriptions.ReplaceAllString(string(text), "")
					first := !seen[rules]
					seen[rules] = true
					mu.Unlock()
					for _, v := range values(s) {
						doc, isObject := put(v).(map[string]any)
						if !isObject {
							continue // the data of a widget is an object: ValidateObjectStatus
						}
						n++
						if what := b.sameVerdict(doc); what != "" {
							if wrong++; wrong <= 10 {
								t.Errorf("%s = %#v: %s", at, v, what)
							}
						}
						if first && !b.valid(doc) {
							first = false
							mine = append(mine, refused{at, doc})
						}
					}
				})
				mu.Lock()
				defer mu.Unlock()
				tried += n
				texts[file], crvs[file] = mine, crv
			})
		}
	})
	compared := 0
	for file, docs := range texts {
		check := keepForConfigMaps(t, crvs[file])
		for _, r := range docs {
			compared++
			if what := sameText(validateCustomResource(crvs[file], r.doc), check(r.doc)); what != "" {
				t.Fatalf("%s: %s", r.at, what)
			}
		}
	}
	t.Logf("%d widget types, %d documents, %d texts, %d distinct schemas", len(crvs), tried, compared, len(seen))
	if tried < 50_000 || compared < 200 {
		t.Errorf("SETUP: only %d documents and %d texts", tried, compared)
	}
}

type feature struct {
	name   string
	schema string // of the one property v
	good   []any  // the whole check allows them
	bad    []any  // and refuses these
}

func obj(pairs ...any) map[string]any {
	o := map[string]any{}
	for i := 0; i < len(pairs); i += 2 {
		o[pairs[i].(string)] = pairs[i+1]
	}
	return o
}

func list(items ...any) []any { return append([]any{}, items...) }

const abObject = `"type":"object","properties":{"a":{"type":"string"},"b":{"type":"string"}}`

// features: everything a schema can say, those included that Kubernetes does not
// take in a CRD today.
var features = []feature{
	{"string", `{"type":"string"}`, list("a", ""), list(nil, int64(1), true, list(), obj())},
	{"integer", `{"type":"integer"}`, list(int64(1), int64(1)<<62, 2.0, -3.0), list(nil, 1.5, 1e300, "1")},
	{"number", `{"type":"number"}`, list(int64(1), 1.5, 1e300), list(nil, "1", true)},
	{"boolean", `{"type":"boolean"}`, list(true, false), list(nil, "true", int64(1))},
	{"any-list", `{"type":"array"}`, list(list(), list(int64(1), "a", nil)), list(nil, obj(), "a")},
	{"no-type", `{"description":"anything"}`, list(nil, "a", int64(1), 1.5, list(nil), obj("x", nil)), nil},
	{"nullable-string", `{"type":"string","nullable":true}`, list(nil, "a"), list(int64(1))},
	{"nullable-object", `{"nullable":true,` + abObject + `}`, list(nil, obj("a", "x")), list("x", obj("a", nil))},
	{"nullable-items", `{"type":"array","items":{"type":"integer","nullable":true}}`, list(list(nil, int64(1))), list(list("a"))},

	{"enum-texts", `{"type":"string","enum":["x","y"]}`, list("x", "y"), list("z", "", nil, int64(1))},
	{"enum-texts-nullable", `{"type":"string","nullable":true,"enum":["x"]}`, list("x"), list(nil, "z")},
	{"enum-with-null", `{"type":"string","nullable":true,"enum":["x",null]}`, list("x"), list(nil, "z")},
	{"enum-numbers", `{"type":"integer","enum":[1,2]}`, list(int64(1), int64(2)), list(int64(3), "1", nil)},
	{"enum-mixed", `{"x-kubernetes-int-or-string":true,"enum":["a",1]}`, list("a", int64(1)), list("b", int64(2), nil)},
	{"enum-no-type", `{"enum":["x"]}`, list("x"), list("z", nil, int64(1))},
	{"enum-objects", `{"enum":[{"a":"x"}]}`, list(obj("a", "x")), list(obj("a", "y"), "a")},

	{"pattern", `{"type":"string","pattern":"^[a-z]+$"}`, list("abc"), list("A1", "", nil, int64(1))},
	{"pattern-go-has-not", `{"type":"string","pattern":"^(?=a)a$"}`, nil, list("a", "b")},
	{"min-length", `{"type":"string","minLength":2}`, list("ab", "éé"), list("é", "a")},
	{"max-length", `{"type":"string","maxLength":2}`, list("ab", "éé"), list("abc", "ééé")},
	{"format-date-time", `{"type":"string","format":"date-time"}`, list("2027-01-02T10:00:00Z"), list("yesterday", int64(1))},
	{"format-ipv4", `{"type":"string","format":"ipv4"}`, list("10.0.0.1"), list("10.0.0", "x")},
	{"format-unknown", `{"type":"string","format":"shoe-size"}`, list("44"), list(int64(44))},
	{"format-int32", `{"type":"integer","format":"int32"}`, list(int64(5), 5.0), list(int64(1)<<40, "x")},
	{"format-int64", `{"type":"integer","format":"int64"}`, list(int64(1) << 40), list("x", 1.5)},
	{"format-float", `{"type":"number","format":"float"}`, list(1.5), list(1e300)},
	{"format-double", `{"type":"number","format":"double"}`, list(1e300), list("x")},

	{"minimum", `{"type":"integer","minimum":2}`, list(int64(2), 2.0), list(int64(1), 1.0)},
	{"maximum", `{"type":"number","maximum":1.5}`, list(1.5, int64(1)), list(1.6, int64(2))},
	{"exclusive-minimum", `{"type":"integer","minimum":2,"exclusiveMinimum":true}`, list(int64(3)), list(int64(2))},
	{"exclusive-maximum", `{"type":"integer","maximum":2,"exclusiveMaximum":true}`, list(int64(1)), list(int64(2))},
	{"a-bound-that-is-no-integer", `{"type":"integer","maximum":1.5}`, nil, list(int64(1), int64(2))},
	{"multiple-of", `{"type":"integer","multipleOf":5}`, list(int64(10)), list(int64(7))},

	{"items", `{"type":"array","items":{"type":"string"}}`, list(list(), list("a")), list(list(int64(1)), list("a", nil))},
	{"min-items", `{"type":"array","minItems":1}`, list(list("a")), list(list())},
	{"max-items", `{"type":"array","maxItems":1}`, list(list("a")), list(list("a", "b"))},
	{"unique-items", `{"type":"array","uniqueItems":true}`, list(list("a", "b")), list(list("a", "a"))},
	{"tuple", `{"type":"array","items":[{"type":"string"},{"type":"integer"}]}`, list(list("a", int64(1)), list("a")), list(list(int64(1), int64(1)))},
	{"tuple-and-no-more", `{"type":"array","items":[{"type":"string"}],"additionalItems":false}`, list(list("a")), list(list("a", "b"))},
	{"no-additional-items", `{"type":"array","items":{"type":"string"},"additionalItems":false}`, list(list("a")), list(list(int64(1)))},
	{"list-type-set", `{"type":"array","items":{"type":"string"},"x-kubernetes-list-type":"set"}`, list(list("a", "a")), list(list(int64(1)))},
	{"list-type-map", `{"type":"array","x-kubernetes-list-type":"map","x-kubernetes-list-map-keys":["a"],"items":{` + abObject + `,"required":["a"]}}`,
		list(list(obj("a", "x"), obj("a", "x"))), list(list(obj("b", "x")))},

	{"required", `{` + abObject + `,"required":["a"]}`, list(obj("a", "x")), list(obj(), obj("b", "x"), obj("a", nil))},
	{"no-other-property", `{` + abObject + `}`, list(obj(), obj("b", "x")), list(obj("z", int64(1)))},
	{"any-other-property", `{` + abObject + `,"additionalProperties":true}`, list(obj("z", int64(1))), list(obj("a", int64(1)))},
	{"other-properties", `{` + abObject + `,"additionalProperties":{"type":"integer"}}`, list(obj("a", "x", "z", int64(1))), list(obj("z", "x"), obj("a", int64(1)))},
	{"min-properties", `{"type":"object","additionalProperties":true,"minProperties":1}`, list(obj("z", int64(1))), list(obj())},
	{"max-properties", `{"type":"object","additionalProperties":true,"maxProperties":1}`, list(obj("z", int64(1))), list(obj("y", int64(1), "z", int64(1)))},
	{"pattern-properties", `{"type":"object","patternProperties":{"^x-":{"type":"string"}},"additionalProperties":false}`, list(obj("x-a", "s")), list(obj("x-a", int64(1)), obj("b", "s"))},
	{"dependencies", `{"type":"object","additionalProperties":true,"dependencies":{"a":["b"]}}`, list(obj("a", "x", "b", "x"), obj("b", "x")), list(obj("a", "x"))},
	{"dependency-schema", `{"type":"object","additionalProperties":true,"dependencies":{"a":{"required":["b"]}}}`, list(obj("a", "x", "b", "x")), list(obj("a", "x"))},

	{"one-of", `{` + abObject + `,"oneOf":[{"required":["a"]},{"required":["b"]}]}`, list(obj("a", "x"), obj("b", "x")), list(obj(), obj("a", "x", "b", "x"))},
	{"any-of", `{` + abObject + `,"anyOf":[{"required":["a"]},{"required":["b"]}]}`, list(obj("a", "x"), obj("a", "x", "b", "x")), list(obj())},
	{"all-of", `{"type":"string","allOf":[{"minLength":2},{"maxLength":3}]}`, list("ab"), list("a", "abcd")},
	{"not", `{"type":"string","not":{"enum":["x"]}}`, list("y"), list("x")},

	{"int-or-string", `{"x-kubernetes-int-or-string":true}`, list(int64(1), "a", 2.0), list(nil, true, 1.5, obj())},
	{"int-or-string-pattern", `{"x-kubernetes-int-or-string":true,"anyOf":[{"type":"integer"},{"type":"string"}],"pattern":"^[0-9]+%$"}`, list(int64(5), "5%"), list("x", nil)},
	{"preserve-unknown", `{"type":"object","x-kubernetes-preserve-unknown-fields":true}`, list(obj("z", obj("y", list(int64(1))))), list("x", nil)},
	{"preserve-unknown-and-known", `{` + abObject + `,"x-kubernetes-preserve-unknown-fields":true}`, list(obj("z", int64(1))), list(obj("a", int64(1)))},
	{"preserve-unknown-not-below", `{"type":"object","x-kubernetes-preserve-unknown-fields":true,"properties":{"in":{` + abObject + `}}}`,
		list(obj("in", obj("a", "x"))), list(obj("in", obj("z", int64(1))))},
	{"preserve-unknown-no-type", `{"x-kubernetes-preserve-unknown-fields":true}`, list(nil, "a", obj("z", nil)), nil},
	{"embedded-resource", `{"type":"object","x-kubernetes-embedded-resource":true,"x-kubernetes-preserve-unknown-fields":true}`, list(obj(), obj("kind", int64(1))), list("x")},
	{"map-type", `{` + abObject + `,"x-kubernetes-map-type":"atomic"}`, list(obj("a", "x")), list(obj("z", "x"))},
	{"default", `{"type":"object","required":["a"],"properties":{"a":{"type":"string","default":"x"}}}`, list(obj("a", "y")), list(obj())},
	{"cel-rule", `{"type":"integer","x-kubernetes-validations":[{"rule":"self > 3","message":"more"}]}`, list(int64(1)), list("x")},
}

// featureCRV compiles the feature as a widget's schema is compiled, at three
// places: a property, an item, and the value of an unnamed property.
func featureCRV(t *testing.T, f feature) *apiextensions.CustomResourceValidation {
	t.Helper()
	var data map[string]any
	text := fmt.Sprintf(`{"type":"object","properties":{"v":%s,"items":{"type":"array","items":%s},"others":{"type":"object","additionalProperties":%s}}}`, f.schema, f.schema, f.schema)
	if err := json.Unmarshal([]byte(text), &data); err != nil {
		t.Fatalf("SETUP: %v", err)
	}
	crv, err := buildValidationFromSchemaData(data)
	if err != nil {
		t.Fatalf("SETUP: %v", err)
	}
	return crv
}

var featurePlaces = map[string]func(any) map[string]any{
	"property": func(v any) map[string]any { return obj("v", v) },
	"item":     func(v any) map[string]any { return obj("items", list(v)) },
	"other":    func(v any) map[string]any { return obj("others", obj("some", v)) },
}

// TestKeptRules_EveryFeature: every feature at every place, with verdict and text.
func TestKeptRules_EveryFeature(t *testing.T) {
	for _, f := range features {
		t.Run(f.name, func(t *testing.T) {
			crv := featureCRV(t, f)
			b := bothOf(t, crv)
			check := keepForConfigMaps(t, crv)
			property := crv.OpenAPIV3Schema.Properties["v"]
			for at, put := range featurePlaces {
				for _, v := range f.good {
					if !b.valid(put(v)) {
						t.Errorf("SETUP: %s = %#v: the whole check refuses it: %v", at, v, validateCustomResource(crv, put(v)))
					}
				}
				for _, v := range f.bad {
					// Unknown properties are refused in properties and items only
					// (enforceStrictObjects).
					if at != "other" && b.valid(put(v)) {
						t.Errorf("SETUP: %s = %#v: the whole check allows it", at, v)
					}
				}
				for _, v := range slices.Concat(f.good, f.bad, values(&property)) {
					doc := put(v)
					if what := b.sameVerdict(doc); what != "" {
						t.Errorf("%s = %#v: %s", at, v, what)
					}
					if what := sameText(validateCustomResource(crv, doc), check(doc)); what != "" {
						t.Errorf("%s = %#v: %s", at, v, what)
					}
				}
			}
			// Two wrong values: as many errors as before.
			for _, v := range f.bad {
				doc := obj("v", v, "items", list(v, v), "unknownField", v)
				if what := sameText(validateCustomResource(crv, doc), check(doc)); what != "" {
					t.Errorf("several times %#v: %s", v, what)
				}
			}
		})
	}
}

// TestKeptRules_NoFieldIsForgotten: each field of kube-openapi's schema is one
// that the walk reads, one that kube-openapi's check doesn't read, or one that
// hands the value over to kube-openapi. A new field is the third or this fails.
func TestKeptRules_NoFieldIsForgotten(t *testing.T) {
	walked := []string{"Type", "Nullable", "Enum", "Items", "MinItems", "MaxItems", "Properties", "AdditionalProperties", "Required", "MinProperties", "MaxProperties"}
	unread := []string{"ID", "Schema", "Description", "Title", "Default", "Definitions", "ExclusiveMinimum", "ExclusiveMaximum"}
	props := reflect.TypeFor[spec.SchemaProps]()
	handedOver := 0
	for i := range props.NumField() {
		name := props.Field(i).Name
		if slices.Contains(walked, name) || slices.Contains(unread, name) {
			continue
		}
		handedOver++
		var s spec.Schema
		field := reflect.ValueOf(&s.SchemaProps).Elem().Field(i)
		switch field.Kind() {
		case reflect.Bool:
			field.SetBool(true)
		case reflect.String:
			field.SetString("x")
		case reflect.Pointer:
			field.Set(reflect.New(field.Type().Elem()))
		case reflect.Slice:
			field.Set(reflect.MakeSlice(field.Type(), 1, 1))
		case reflect.Map:
			field.Set(reflect.MakeMap(field.Type()))
			field.SetMapIndex(reflect.Zero(field.Type().Key()), reflect.Zero(field.Type().Elem()))
		default:
			if name != "Ref" {
				t.Fatalf("%s is a new kind of field (%s): read what it does", name, field.Kind())
			}
			s.Ref = spec.MustCreateRef("#/x")
		}
		if ownRules(&s) {
			t.Errorf("RED: a schema with %s is not handed over to kube-openapi", name)
		}
	}
	if handedOver != 16 {
		t.Errorf("%d fields are handed over, want 16: read what the new one does", handedOver)
	}
	if n := reflect.TypeFor[spec.Schema]().NumField(); n != 4 {
		t.Errorf("spec.Schema has %d parts, want 4: read what the new one does", n)
	}
	for name, s := range map[string]spec.Schema{
		"a list of item schemas":    {SchemaProps: spec.SchemaProps{Items: &spec.SchemaOrArray{Schemas: make([]spec.Schema, 1)}}},
		"an enum that has a number": {SchemaProps: spec.SchemaProps{Enum: []any{"a", int64(1)}}},
	} {
		if ownRules(&s) {
			t.Errorf("RED: a schema with %s is not handed over to kube-openapi", name)
		}
	}
}

// TestKeptRules_UnsureIsAskedAgain: valid values that the walk doesn't know pass,
// because the whole check is asked.
func TestKeptRules_UnsureIsAskedAgain(t *testing.T) {
	for _, c := range []struct {
		name, schema string
		value        any
	}{
		{"a number as text", `{"type":"integer"}`, json.Number("5")},
		{"nearly whole", `{"x-kubernetes-int-or-string":true}`, 5.0000000001},
		{"a number read as a letter", `{"enum":["a"]}`, int64('a')},
	} {
		t.Run(c.name, func(t *testing.T) {
			crv := featureCRV(t, feature{schema: c.schema})
			check := keepForConfigMaps(t, crv)
			doc := obj("v", c.value)
			if err := validateCustomResource(crv, doc); err != nil {
				t.Fatalf("SETUP: the whole check refuses it: %v", err)
			}
			if keepSchema(crv).certainlyValid(doc) {
				t.Errorf("SETUP: the kept rules know it, so this shows nothing")
			}
			if err := check(doc); err != nil {
				t.Errorf("RED: refused: %v", err)
			}
		})
	}
}

// TestKeptRules_ManyAtOnce: many requests use one type's rules at the same time,
// the validators that are built at the first use included.
func TestKeptRules_ManyAtOnce(t *testing.T) {
	for _, f := range features {
		crv := featureCRV(t, f)
		b := bothOf(t, crv)
		start := make(chan struct{})
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				<-start
				for _, put := range featurePlaces {
					for _, v := range slices.Concat(f.good, f.bad) {
						if what := b.sameVerdict(put(v)); what != "" {
							t.Errorf("%s: %#v: %s", f.name, v, what)
						}
					}
				}
			})
		}
		close(start)
		wg.Wait()
	}
}

// TestKeptRules_GoWithTheSchema: a changed CRD takes the old rules away with the
// old schema, and nothing keeps them in memory.
func TestKeptRules_GoWithTheSchema(t *testing.T) {
	doc := obj("v", "a")
	check := keepForConfigMaps(t, featureCRV(t, feature{schema: `{"type":"string"}`}))
	if err := check(doc); err != nil {
		t.Fatalf("SETUP: %v", err)
	}
	configMaps := runtimeschema.GroupVersionResource{Version: "v1", Resource: "configmaps"}
	old, hit := lookupKeptSchema(configMaps)
	if !hit {
		t.Fatal("SETUP: the schema is not kept")
	}
	left := weak.Make(old)
	old = nil
	InvalidateCRDSchemaMemo()
	storeCRDSchema(configMaps, featureCRV(t, feature{schema: `{"type":"integer"}`}), currentSchemaGen())
	if err := check(doc); err == nil {
		t.Error("RED: the old rules still allow what the new schema refuses")
	}
	for end := time.Now().Add(10 * time.Second); left.Value() != nil; runtime.GC() {
		if time.Now().After(end) {
			t.Fatal("RED: the old rules are still in memory")
		}
	}
}

// TestKeptRules_ATableCostsNoAllocation: the walk builds nothing per value. This
// is what the kept rules are for.
func TestKeptRules_ATableCostsNoAllocation(t *testing.T) {
	crv, err := extractOpenAPISchemaFromCRD(widgetCRDs(t)["Table.crd.yaml"], "v1beta1")
	if err != nil {
		t.Fatal(err)
	}
	kept, data := keepSchema(crv), tableData(20, 55)
	if err := validateCustomResource(crv, data); err != nil {
		t.Fatalf("SETUP: %v", err)
	}
	if !kept.certainlyValid(data) {
		t.Fatal("RED: the table is not known as valid")
	}
	if n := testing.AllocsPerRun(10, func() { kept.certainlyValid(data) }); n != 0 {
		t.Errorf("RED: %v allocations for 1,100 cells, want none", n)
	}
}

// TestKeptRules_WhatIsKept says how much memory the rules of all widget types
// take. It only reports.
func TestKeptRules_WhatIsKept(t *testing.T) {
	var crvs []*apiextensions.CustomResourceValidation
	for _, crd := range widgetCRDs(t) {
		crv, err := extractOpenAPISchemaFromCRD(crd, "v1beta1")
		if err != nil {
			t.Fatal(err)
		}
		crvs = append(crvs, crv)
	}
	live := func() uint64 {
		runtime.GC()
		runtime.GC()
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		return m.HeapAlloc
	}
	before := live()
	kept := make([]*keptSchema, len(crvs))
	for i, crv := range crvs {
		kept[i] = keepSchema(crv)
	}
	after := live()
	t.Logf("KEPT: the rules of %d widget types take %d KB", len(kept), (int64(after)-int64(before))/1024)
	runtime.KeepAlive(kept)
	runtime.KeepAlive(crvs)
}
