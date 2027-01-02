// schema_rules.go: the rules of a type's widgetData, prepared once and kept
// beside its compiled schema in the memo.
//
// kube-openapi builds a validator with eight parts, and the text of its path,
// for every single value it checks. For a table with many cells that is most of
// the work of a resolve. Nearly every answer obeys its schema, so a first pass
// walks the data with the kept rules and only says whether it is certainly
// valid. Whenever it does not say so, validateCustomResource checks the whole
// document as before, and it alone writes the error.
//
// So a mistake here could only be a "certainly valid" that kube-openapi would
// not give. Two things keep that apart:
//   - ownRules names what the walk decides itself: the type, null, required,
//     additional and nested properties, the items of a list, the two counts, and
//     an enum of texts. A schema that says anything else (a bound, a pattern, a
//     format, anyOf, ...) is not read here: kube-openapi's own validator for that
//     part, built once, decides about the value and all that is below it.
//   - schema_rules_test.go compares both ways for every feature and every widget
//     type, and fails when kube-openapi's schema gets a field that it doesn't
//     know.
//
// What the check never looked at (x-kubernetes-validations and the other
// x-kubernetes-* fields, defaults) is not looked at here either.
// x-kubernetes-int-or-string and x-kubernetes-preserve-unknown-fields take effect
// before, when the schema is converted or compiled.
//
// The rules are read-only after rulesOf, and so are kube-openapi's validators
// (Validate writes only to the Result it returns): any number of requests use
// them at the same time.

package schema

import (
	"math"
	"slices"
	"sync"

	apiextensions "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions"
	"k8s.io/apiextensions-apiserver/pkg/apiserver/validation"
	"k8s.io/kube-openapi/pkg/validation/spec"
	"k8s.io/kube-openapi/pkg/validation/strfmt"
	"k8s.io/kube-openapi/pkg/validation/validate"
)

// maxWholeFloat is the largest float64 that kube-openapi takes for an integer.
const maxWholeFloat = 1<<53 - 1

// keptSchema is what the memo holds for one type: its compiled schema and the
// rules made from it. Both are read-only.
type keptSchema struct {
	crv   *apiextensions.CustomResourceValidation
	rules *rules // nil if the schema can't be converted: validateCustomResource says why
}

func keepSchema(crv *apiextensions.CustomResourceValidation) *keptSchema {
	_, converted, err := validation.NewSchemaValidator(crv.OpenAPIV3Schema)
	if err != nil {
		return &keptSchema{crv: crv}
	}
	return &keptSchema{crv: crv, rules: rulesOf(converted)}
}

// certainlyValid reports that validateCustomResource finds no error in doc.
// false says nothing: validateCustomResource must be asked.
func (k *keptSchema) certainlyValid(doc map[string]any) bool {
	return k.rules != nil && k.rules.allow(doc)
}

// rules are one schema's rules for a value.
type rules struct {
	// library decides alone if the schema says more than ownRules names.
	library func() *validate.SchemaValidator

	// The kinds of value the schema allows. whole is a float64 without a
	// fraction where an integer is asked for.
	null, boolean, text, integer, number, whole, list, object bool

	texts map[string]bool // the enum; nil: any text

	items              *rules // nil: any item
	minItems, maxItems *int64

	properties                   map[string]*rules
	others                       *rules // for a property that has no rules of its own; nil: any value
	closed                       bool   // no other property is allowed
	required                     []string
	minProperties, maxProperties *int64
}

// ownRules reports that the walk knows every rule of s itself. Everything that
// is named here as absent belongs to kube-openapi.
func ownRules(s *spec.Schema) bool {
	return s.Ref.String() == "" &&
		len(s.AllOf) == 0 && len(s.OneOf) == 0 && len(s.AnyOf) == 0 && s.Not == nil &&
		len(s.Dependencies) == 0 && len(s.PatternProperties) == 0 &&
		s.Format == "" && s.Pattern == "" && s.MinLength == nil && s.MaxLength == nil &&
		s.Minimum == nil && s.Maximum == nil && s.MultipleOf == nil &&
		!s.UniqueItems && s.AdditionalItems == nil && (s.Items == nil || len(s.Items.Schemas) == 0) &&
		!slices.ContainsFunc(s.Enum, func(v any) bool { _, isText := v.(string); return !isText })
}

func rulesOf(s *spec.Schema) *rules {
	if !ownRules(s) {
		// Built when a value first gets here, as kube-openapi builds it.
		return &rules{library: sync.OnceValue(func() *validate.SchemaValidator {
			return validate.NewSchemaValidator(s, nil, "", strfmt.Default)
		})}
	}
	is := func(types ...string) bool {
		return len(s.Type) == 0 || slices.ContainsFunc(types, s.Type.Contains)
	}
	r := &rules{
		text:          is("string"),
		minItems:      s.MinItems,
		maxItems:      s.MaxItems,
		required:      s.Required,
		minProperties: s.MinProperties,
		maxProperties: s.MaxProperties,
	}
	if len(s.Enum) > 0 {
		// null is never in an enum for kube-openapi, and neither is a value of
		// another kind in an enum of texts.
		r.texts = make(map[string]bool, len(s.Enum))
		for _, v := range s.Enum {
			r.texts[v.(string)] = true
		}
		return r
	}
	r.null = s.Nullable || is("null")
	r.boolean = is("boolean")
	r.integer = is("integer", "number")
	r.number = is("number")
	r.whole = is("integer")
	r.list = is("array")
	r.object = is("object")
	if s.Items != nil && s.Items.Schema != nil {
		r.items = rulesOf(s.Items.Schema)
	}
	if len(s.Properties) > 0 {
		r.properties = make(map[string]*rules, len(s.Properties))
		for name, property := range s.Properties {
			r.properties[name] = rulesOf(&property)
		}
	}
	if others := s.AdditionalProperties; others != nil {
		r.closed = !others.Allows
		if others.Schema != nil {
			r.others = rulesOf(others.Schema)
		}
	}
	return r
}

// allow reports that kube-openapi finds no error in value.
func (r *rules) allow(value any) bool {
	if r.library != nil {
		return r.library().Validate(value).IsValid()
	}
	switch v := value.(type) {
	case nil:
		return r.null
	case string:
		return r.text && (r.texts == nil || r.texts[v])
	case bool:
		return r.boolean
	case int64:
		return r.integer
	case float64:
		return r.number || r.whole && v == math.Trunc(v) && math.Abs(v) <= maxWholeFloat
	case []any:
		return r.list && r.allowItems(v)
	case map[string]any:
		return r.object && r.allowProperties(v)
	}
	return false // no kind that a decoded JSON document holds
}

func (r *rules) allowItems(items []any) bool {
	if !within(len(items), r.minItems, r.maxItems) {
		return false
	}
	if r.items == nil {
		return true
	}
	for _, item := range items {
		if !r.items.allow(item) {
			return false
		}
	}
	return true
}

func (r *rules) allowProperties(object map[string]any) bool {
	if !within(len(object), r.minProperties, r.maxProperties) {
		return false
	}
	for _, name := range r.required {
		if _, there := object[name]; !there {
			return false
		}
	}
	for name, value := range object {
		property := r.properties[name]
		if property == nil {
			if r.closed {
				return false
			}
			if property = r.others; property == nil {
				continue
			}
		}
		if !property.allow(value) {
			return false
		}
	}
	return true
}

func within(n int, least, most *int64) bool {
	return (least == nil || int64(n) >= *least) && (most == nil || int64(n) <= *most)
}
