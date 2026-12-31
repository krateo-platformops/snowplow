package widgets

// reads_paging.go — #1334: whether what Resolve returns for a widget can depend on its
// request's page/perPage, by the widget's own spec (OwnTextsReadPaging) or through its
// RESTAction (RESTActionReadsPaging). See api/reads_paging.go for how templates are read,
// and for why "no" is a promise.
//
// What isn't asked for: status.resourcesRefs.slice repeats a request's paging to it, and
// says `continue` only when the RESTAction's own output has a `slice` (SourcePagination),
// which its filter has to name.

import (
	"github.com/krateo-platformops/plumbing/maps"
	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
)

// OwnTextsReadPaging: through its own templates, or through a referenced widget it
// renders in place (that one is resolved with the same paging).
func OwnTextsReadPaging(obj map[string]any) bool {
	refs, _, err := maps.NestedSliceNoCopy(obj, "spec", resourcesRefsKey, "items")
	if err != nil {
		return true
	}
	for _, r := range refs {
		if m, ok := r.(map[string]any); ok && api.TemplatesReadPaging(map[string]any{"inline": m["inline"]}) {
			return true
		}
	}
	for _, field := range []string{widgetDataTemplateKey, resourcesRefsTemplateKey} {
		items, _, err := maps.NestedSliceNoCopy(obj, "spec", field)
		// A stage's iterator runs as it stands, a widget's only what `${ }` wraps.
		if err != nil || api.TemplatesReadPaging(items, "iterator") {
			return true
		}
	}
	return false
}

// RESTActionReadsPaging: through the RESTAction its spec.apiRef names, as pages answers
// for it.
func RESTActionReadsPaging(obj map[string]any, pages func(templatesv1.ObjectReference) bool) bool {
	ref, err := GetApiRef(obj)
	if err != nil {
		return true
	}
	if ref.Name == "" || ref.Namespace == "" {
		return false // nothing is read
	}
	return pages(ref)
}
