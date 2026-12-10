package api

// extras_read.go — #1793: which request extras can a RESTAction's resolve read?
//
// A widget's cache key drops request extras its spec.keyExtras does not declare,
// so a request carrying one is served the cell a request without it stored. That
// is right when the widget cannot observe the extra and wrong when it can. A
// widget's apiRef hands the request extras to its RESTAction (the dict the
// RESTAction's templates render against is seeded from them, resolve.go), so the
// widget's answer depends on what that RESTAction reads.
//
// ExtrasRead is that read set, from the jq the author wrote (jqsupport.RootKeys,
// the analysis NeedsRequestExtras uses): every template a resolve of the
// RESTAction evaluates. It over-approximates and never under-approximates: what
// the analysis cannot prove unread is reported as read (All), so a caller that
// misses on a read key can only miss too often, never serve a body that ignored
// a key.

import (
	"github.com/krateo-platformops/plumbing/jqutil"
	"k8s.io/utils/ptr"

	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	jqsupport "github.com/krateo-platformops/snowplow/internal/support/jq"
)

// ExtrasRead is the set of request-extras keys a resolve can read.
type ExtrasRead struct {
	// All: the analysis cannot bound the keys read (a parse failure, a read of
	// the whole input or through a function or a dynamic key, a nested resolve
	// that receives every extra). Keys is then meaningless.
	All bool
	// Keys are the dict keys the templates read. A key naming a stage or a
	// reserved key is included too: it is a read of that name, and an extra can
	// carry it (a key equal to a stage name is seeded upstream data).
	Keys map[string]struct{}
}

// Reads reports whether a resolve can read the request extra k.
func (e ExtrasRead) Reads(k string) bool {
	if e.All {
		return true
	}
	_, ok := e.Keys[k]
	return ok
}

// Merge adds o's reads to e.
func (e *ExtrasRead) Merge(o ExtrasRead) {
	if o.All {
		e.All = true
	}
	for k := range o.Keys {
		e.add(k)
	}
}

func (e *ExtrasRead) add(k string) {
	if e.Keys == nil {
		e.Keys = map[string]struct{}{}
	}
	e.Keys[k] = struct{}{}
}

// AddTemplate records the reads of a `${...}` template string (nothing for a
// string that is not a template). wrapped=false is a bare jq query that may
// also be written as a template (an iterator, resourcesFrom).
func (e *ExtrasRead) AddTemplate(s string, wrapped bool) {
	q := s
	if inner, isTemplate := jqutil.MaybeQuery(s); isTemplate {
		q = inner
	} else if wrapped {
		return // a literal reads nothing
	}
	if q == "" {
		return
	}
	keys, ok := jqsupport.RootKeys(q)
	if !ok {
		e.All = true
		return
	}
	for _, k := range keys {
		e.add(k)
	}
}

// addFilter records the reads of a filter. Its input holds the request extras
// at the root of the RESTAction's own filter and under `extras` for a stage
// filter (handler.go jsonHandlerCore), so both shapes count.
func (e *ExtrasRead) addFilter(f string) {
	q := f
	if inner, isTemplate := jqutil.MaybeQuery(f); isTemplate {
		q = inner
	}
	if q == "" {
		return
	}
	keys, sub, subOK, ok := jqsupport.RootKeysUnder(q, "extras")
	if !ok {
		e.All = true
		return
	}
	for _, k := range keys {
		e.add(k)
		if k == "extras" && !subOK {
			e.All = true
		}
	}
	for _, k := range sub {
		e.add(k)
	}
}

// RESTActionExtrasRead is the read set of one resolve of a RESTAction with the
// given api steps and spec.filter: the union over every template a resolve
// evaluates, as the stage code renders them (setup.go, resolve.go,
// access_stage.go, handler.go).
//
// An iterator stage renders its path, payload, headers and access fields from
// the iterator's elements, not the dict, so only the iterator reads the dict
// there; its endpointRef.name and userAccessFilter.resourcesFrom still render
// against the dict. A stage with resolve:true hands EVERY extra to a nested
// resolve (resolve_inprocess.go), whose reads this analysis does not follow, so
// it is All.
func RESTActionExtrasRead(items []*templates.API, filter *string) ExtrasRead {
	var out ExtrasRead
	for _, st := range items {
		if st == nil {
			continue
		}
		if ptr.Deref(st.Resolve, false) {
			out.All = true
		}
		if st.EndpointRef != nil {
			out.AddTemplate(st.EndpointRef.Name, true)
		}
		iterated := false
		if st.DependsOn != nil && st.DependsOn.Iterator != nil && *st.DependsOn.Iterator != "" {
			iterated = true
			out.AddTemplate(*st.DependsOn.Iterator, false)
		}
		if st.UserAccessFilter != nil && st.UserAccessFilter.ResourcesFrom != "" {
			out.AddTemplate(st.UserAccessFilter.ResourcesFrom, false)
		}
		if st.Filter != nil {
			out.addFilter(*st.Filter)
		}
		if iterated {
			continue
		}
		out.AddTemplate(st.Path, true)
		if st.Verb != nil {
			out.AddTemplate(*st.Verb, true)
		}
		if st.Payload != nil {
			out.AddTemplate(*st.Payload, true)
		}
		for _, h := range st.Headers {
			out.AddTemplate(h, true)
		}
		if a := st.Access; a != nil {
			for _, f := range []string{a.Verb, a.Group, a.Resource, a.Namespace, a.Name} {
				out.AddTemplate(f, true)
			}
		}
	}
	if filter != nil {
		out.addFilter(*filter)
	}
	return out
}
