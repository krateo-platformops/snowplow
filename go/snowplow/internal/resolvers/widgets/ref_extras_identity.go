package widgets

// ref_extras_identity.go — #1792: which extras a widget's refs compute from the
// viewer's identity.
//
// A ref's extras can be a template over the widget's data, and a widget that
// declares spec.identityContext has the viewer's identity in that data. A value
// computed from it belongs to one viewer. A background resolve runs under the
// service account, so what it reads there is a value no viewer has.

import (
	"slices"

	"github.com/krateo-platformops/plumbing/jqutil"
	jqsupport "github.com/krateo-platformops/snowplow/internal/support/jq"
	"k8s.io/utils/ptr"
)

// RefExtrasFromIdentity returns the extras keys whose value a
// spec.resourcesRefsTemplate entry of obj computes by reading the viewer's
// identity. nil when obj declares none, the usual case.
//
// The names to look for are the ones obj declares (GetIdentityContext), which are
// the ones a resolve injects (DeclaredIdentity). What a template reads
// comes from jqsupport.RootKeys; a template it cannot follow counts as reading the
// identity. With an iterator the values are evaluated on its elements, so it is
// the iterator that reads.
//
// NOT SEEN: an identity that reaches the value through the apiRef RESTAction's
// output (the widget hands it its extras). The rows are then the service
// account's.
func RefExtrasFromIdentity(obj map[string]any) map[string]struct{} {
	identity := GetIdentityContext(obj)
	if len(identity) == 0 {
		return nil
	}
	templates, err := GetResourcesRefsTemplate(obj)
	if err != nil {
		return nil // the resolve reads the same field and lists no templated ref
	}
	query := func(template string) string { // "" for a literal
		q, ok := jqutil.MaybeQuery(template)
		if !ok {
			return ""
		}
		return q
	}
	reads := func(q string) bool {
		keys, ok := jqsupport.RootKeys(q)
		if !ok {
			return true
		}
		for _, k := range keys {
			if slices.Contains(identity, k) {
				return true
			}
		}
		return false
	}
	var out map[string]struct{}
	for _, t := range templates {
		iterator := query(ptr.Deref(t.Iterator, ""))
		for k, v := range t.Template.Extras {
			source := query(v)
			if source == "" {
				continue
			}
			if iterator != "" {
				source = iterator
			}
			if !reads(source) {
				continue
			}
			if out == nil {
				out = map[string]struct{}{}
			}
			out[k] = struct{}{}
		}
	}
	return out
}
