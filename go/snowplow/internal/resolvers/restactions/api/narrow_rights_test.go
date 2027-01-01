package api

import (
	"context"
	"testing"

	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// What the reads behind one list edge say, from the filter and what it did.
func TestMarksCount_WhatTheReadsOfAListSay(t *testing.T) {
	gvr := schema.GroupVersionResource{Group: "things.krateo.io", Version: "v1", Resource: "things"}
	dk := cache.DepKey{GVR: gvr, Name: "*"}
	filtered := cache.RightsFiltered(cache.RightsFilter{Verb: "get", Group: gvr.Group, Resources: []string{"things"}})
	listed := cache.RightsFiltered(cache.RightsFilter{Verb: "list", Group: gvr.Group, Resources: []string{"things"}})
	uaf := func(verb, ns, name string) *templates.UserAccessFilterSpec {
		return &templates.UserAccessFilterSpec{Verb: verb, Group: gvr.Group, Resource: "things", NamespaceFrom: ns, NameFrom: name}
	}
	done := refilterResult{Finished: true, Checked: []string{"things"}}
	const path = "/apis/things.krateo.io/v1/things"
	for _, c := range []struct {
		name     string
		query    string
		uaf      *templates.UserAccessFilterSpec
		results  []refilterResult
		recorded int
		want     cache.RightsVerdict
	}{
		{"the defaults", "", uaf("get", "", ""), []refilterResult{done}, 1, filtered},
		{"the defaults, written out", "", uaf("get", ".metadata.namespace", ".metadata.name"), []refilterResult{done}, 1, filtered},
		{"every call of an iterator", "", uaf("get", "", ""), []refilterResult{done, done, done}, 3, filtered},
		{"one call of three never came to the filter", "", uaf("get", "", ""), []refilterResult{done, done}, 3, cache.RightsKept(cache.RightsUnfiltered)},
		{"no filter", "", nil, []refilterResult{done}, 1, cache.RightsKept(cache.RightsUnfiltered)},
		{"the last call was cut short", "", uaf("get", "", ""), []refilterResult{done, {Checked: []string{"things"}, CutShort: true}}, 2, cache.RightsKept(cache.RightsFilterCut)},
		{"the resources are not known", "", uaf("get", "", ""), []refilterResult{{ResourcesUnresolved: true}}, 1, cache.RightsKept(cache.RightsFilterCut)},
		{"another field for the namespace", "", uaf("get", ".spec.owner", ""), []refilterResult{done}, 1, cache.RightsKept(cache.RightsOtherField)},
		{"an expression for the namespace", "", uaf("get", `.metadata.namespace // "x"`, ""), []refilterResult{done}, 1, cache.RightsKept(cache.RightsOtherField)},
		{"another field for the name", "", uaf("get", "", ".spec.name"), []refilterResult{done}, 1, cache.RightsKept(cache.RightsOtherField)},
		{"a verb that asks for no name", "", uaf("list", "", ".spec.name"), []refilterResult{done}, 1, listed},
		{"a selector on labels", "?labelSelector=a%3Db", uaf("get", "", ""), []refilterResult{done}, 1, filtered},
		{"a selector on the name", "?fieldSelector=metadata.name%3Dt0", uaf("get", "", ""), []refilterResult{done}, 1, filtered},
		{"both selectors", "?labelSelector=a&fieldSelector=metadata.name!%3Dt0", uaf("get", "", ""), []refilterResult{done}, 1, filtered},
		{"a query that says nothing", "?", uaf("get", "", ""), []refilterResult{done}, 1, filtered},
		{"a page", "?limit=1", uaf("get", "", ""), []refilterResult{done}, 1, cache.RightsKept(cache.RightsQuery)},
		{"the next page", "?continue=x", uaf("get", "", ""), []refilterResult{done}, 1, cache.RightsKept(cache.RightsQuery)},
		{"a page of a selection", "?labelSelector=a&limit=1", uaf("get", "", ""), []refilterResult{done}, 1, cache.RightsKept(cache.RightsQuery)},
		{"a version", "?resourceVersion=7", uaf("get", "", ""), []refilterResult{done}, 1, cache.RightsKept(cache.RightsQuery)},
		{"a parameter nobody knows here", "?x=y", uaf("get", "", ""), []refilterResult{done}, 1, cache.RightsKept(cache.RightsQuery)},
		{"a selector nobody can read here", "?labelSelector=%3D%3D", uaf("get", "", ""), []refilterResult{done}, 1, cache.RightsKept(cache.RightsQuery)},
		{"the same parameter twice", "?labelSelector=a&labelSelector=b", uaf("get", "", ""), []refilterResult{done}, 1, cache.RightsKept(cache.RightsQuery)},
		{"a field snowplow does not select by", "?fieldSelector=spec.a%3Db", uaf("get", "", ""), []refilterResult{done}, 1, cache.RightsKept(cache.RightsQuery)},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := &resolveRun{ctx: context.Background()}
			r.narrow = &narrowRun{run: r}
			for _, rf := range c.results {
				r.noteRightsFiltered("s", path+c.query, c.uaf, rf)
			}
			if got := r.narrow.rights[narrowEdgeKey{stage: "s", dk: dk}].verdict(c.recorded); got != c.want {
				t.Errorf("RED: %s: %+v, want %+v", c.name, got, c.want)
			}
		})
	}
}

// One call of three asked for a page: the whole edge is kept, whichever came last.
func TestMarksCount_OnePageAmongTheCallsKeepsTheEdge(t *testing.T) {
	uaf := &templates.UserAccessFilterSpec{Verb: "get", Group: "things.krateo.io", Resource: "things"}
	done := refilterResult{Finished: true, Checked: []string{"things"}}
	const path = "/apis/things.krateo.io/v1/things"
	for _, queries := range [][]string{{"?limit=1", "", "?labelSelector=a"}, {"", "?labelSelector=a", "?limit=1"}} {
		r := &resolveRun{ctx: context.Background()}
		r.narrow = &narrowRun{run: r}
		for _, q := range queries {
			r.noteRightsFiltered("s", path+q, uaf, done)
		}
		k := narrowEdgeKey{stage: "s", dk: cache.DepKey{GVR: schema.GroupVersionResource{Group: "things.krateo.io", Version: "v1", Resource: "things"}, Name: "*"}}
		if got, want := r.narrow.rights[k].verdict(3), cache.RightsKept(cache.RightsQuery); got != want {
			t.Errorf("RED: the calls %q: %+v, want %+v", queries, got, want)
		}
	}
}

// A resolve that must leave nothing behind has no record of its reads, and what its filter
// did is noted nowhere.
func TestMarksCount_AResolveThatLeavesNothingBehindNotesNothing(t *testing.T) {
	t.Setenv("CACHE_ENABLED", "true")
	t.Setenv("RESOLVED_CACHE_ENABLED", "true")
	uaf := &templates.UserAccessFilterSpec{Verb: "get", Group: "only-in-this-test.krateo.io", Resource: "things"}
	done := refilterResult{Finished: true, Checked: []string{"things"}}
	const path = "/apis/things.krateo.io/v1/things"
	for _, c := range []struct {
		name  string
		ctx   context.Context
		notes bool
	}{
		{"any other resolve", cache.WithL1KeyContext(context.Background(), "k"), true},
		{"leaves nothing behind", cache.WithInert(cache.WithL1KeyContext(context.Background(), "k")), false},
	} {
		r := &resolveRun{ctx: c.ctx}
		if n := newNarrowRun(r); (n != nil) != c.notes {
			t.Errorf("RED: %s: a record of its reads: %t, want %t", c.name, n != nil, c.notes)
		}
		r.narrow = newNarrowRun(r)
		r.noteRightsFiltered("s", path, uaf, done)
		if got := r.narrow != nil && len(r.narrow.rights) > 0; got != c.notes {
			t.Errorf("RED: %s: noted: %t, want %t", c.name, got, c.notes)
		}
	}
}
