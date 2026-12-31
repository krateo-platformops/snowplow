package api

// reads_paging.go — #1334: can what a RESTAction or a widget returns depend on
// the page/perPage of its request?
//
// The two reach a calculation in one place only: the key `slice` of the data its
// jq templates are evaluated on (Resolve and widgets.Resolve write it). A result
// can also depend on them without naming the key: by returning all of that data (a
// RESTAction with no spec.filter), by handing the request's paging on to an object
// it resolves in its place (a stage's `resolve: true`, a reference's `inline:
// true`), or by a jq that uses its input as a whole.
//
// So the question is answered from the stored spec alone: no kind, no resource and
// no name is looked at. The answer "no" is a promise (the caller gives such a
// request the answer of the request without paging), and everything this file can't
// follow is answered "yes".

import (
	"slices"
	"strings"

	"github.com/krateo-platformops/plumbing/jqutil"
	"github.com/krateo-platformops/plumbing/maps"
	jqsupport "github.com/krateo-platformops/snowplow/internal/support/jq"
)

// pagingKey is the key Resolve writes a request's paging under.
const pagingKey = "slice"

// literalUnlessWrapped are the spec fields whose text is what it says unless a part of
// it is wrapped in `${ }`: that part is jq. The text of every other field is taken for
// jq as a whole: filter, iterator and the userAccessFilter expressions are, and a field
// added later is until it is named here.
var literalUnlessWrapped = map[string]bool{
	"name": true, "namespace": true, "path": true, "verb": true, "group": true,
	"version": true, "apiVersion": true, "resource": true, "kind": true, "id": true,
	"headers": true, "payload": true, "errorKey": true, "template": true,
	"forPath": true, "expression": true, "value": true,
}

// RESTActionReadsPaging reports whether the result of the RESTAction obj can depend
// on its request's page/perPage.
func RESTActionReadsPaging(obj map[string]any) bool {
	spec, ok, err := maps.NestedMapNoCopy(obj, "spec")
	if !ok || err != nil {
		return true
	}
	if f, _ := spec["filter"].(string); strings.TrimSpace(f) == "" {
		return true // the result is all the data, with the paging in it
	}
	return TemplatesReadPaging(spec)
}

// TemplatesReadPaging reports whether a template anywhere in v, a part of a stored
// spec, can read its request's page/perPage. wrapped names further fields of it that
// are run as those of literalUnlessWrapped.
func TemplatesReadPaging(v any, wrapped ...string) bool {
	// The word first: it needs no parsing, and most templates that page name it.
	return anyLeaf(v, "", false, wrapped, func(_ string, _ bool, leaf any) bool {
		s, _ := leaf.(string)
		return strings.Contains(s, pagingKey)
	}) || anyLeaf(v, "", false, wrapped, leafReadsPaging)
}

// anyLeaf reports whether is holds for some value in v that is neither a map nor a
// list. field is the name of the nearest field above it, literal whether that or a
// field further up is one of literalUnlessWrapped or of wrapped.
func anyLeaf(v any, field string, literal bool, wrapped []string, is func(field string, literal bool, leaf any) bool) bool {
	switch x := v.(type) {
	case map[string]any:
		for k, e := range x {
			if anyLeaf(e, k, literal || literalUnlessWrapped[k] || slices.Contains(wrapped, k), wrapped, is) {
				return true
			}
		}
		return false
	case []any:
		for _, e := range x {
			if anyLeaf(e, field, literal, wrapped, is) {
				return true
			}
		}
		return false
	default:
		return is(field, literal, v)
	}
}

func leafReadsPaging(field string, literal bool, leaf any) bool {
	if on, ok := leaf.(bool); ok {
		// The object is resolved in place, with this request's paging.
		return on && (strings.EqualFold(field, "resolve") || strings.EqualFold(field, "inline"))
	}
	s, ok := leaf.(string)
	if !ok || strings.TrimSpace(s) == "" {
		return false
	}
	query, wrapped := jqutil.MaybeQuery(s)
	if literal {
		return wrapped && jqReadsPaging(query)
	}
	// It runs as it stands: a `${ }` in it is a part of a jq string or of a comment.
	return jqReadsPaging(s) || (wrapped && jqReadsPaging(query))
}

func jqReadsPaging(query string) bool {
	keys, known := jqsupport.RootKeys(query)
	if !known {
		return true
	}
	for _, k := range keys {
		if k == pagingKey { // written with an escape, or the word would have been found
			return true
		}
	}
	return false
}
