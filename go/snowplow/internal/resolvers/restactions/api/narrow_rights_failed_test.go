package api

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// A RESTAction with a filtered list and one call that fails. Whether the failure keeps the
// marks of the whole part depends on what could change it (narrow_rights.go).
func TestRightsCount_WhichFailedCallsKeepTheMarks(t *testing.T) {
	table := func(s *templates.API) *templates.API { // the informer has no such answer: the requester's own dial
		s.Headers = []string{"Accept: application/json;as=Table;g=meta.k8s.io;v=v1"}
		return s
	}
	status := func(code int, reason string) http.HandlerFunc {
		return func(rw http.ResponseWriter, _ *http.Request) {
			rw.WriteHeader(code)
			_, _ = fmt.Fprintf(rw, `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":%q,"code":%d,"message":"x"}`, reason, code)
		}
	}
	for _, c := range []struct {
		name  string
		user  string
		stage *templates.API
		api   http.HandlerFunc
		fails bool // PRE: the call left an error
		keeps bool
	}{
		{name: "nothing fails", user: u1883Team, stage: list1883("more", p1883WidgetsA)},
		{name: "snowplow refuses a list", user: u1883None, stage: list1883("more", p1883WidgetsA), fails: true},
		{name: "the API server refuses an object, and so does snowplow", user: u1883None, stage: list1883("more", p1883WidgetsA+"/widget-team-a"), fails: true},
		{name: "the API server refuses what snowplow would allow", user: u1883Team, stage: table(list1883("more", p1883WidgetsA)), fails: true, keeps: true},
		{name: "a refusal that ends the resolve", user: u1883None, stage: func() *templates.API {
			s := list1883("more", p1883WidgetsA)
			s.ContinueOnError = nil
			return s
		}(), fails: true, keeps: true},
		{name: "one object is not there", user: u1883Team, stage: list1883("more", p1883WidgetsA+"/ghost"), api: status(404, "NotFound"), fails: true},
		{name: "a 500", user: u1883Team, stage: table(list1883("more", p1883WidgetsA)), api: status(500, "InternalError"), fails: true, keeps: true},
		{name: "a list that is not there", user: u1883Team, stage: table(list1883("more", p1883WidgetsA)), api: status(404, "NotFound"), fails: true, keeps: true},
		{name: "an answer nobody can read", user: u1883Team, stage: table(list1883("more", p1883WidgetsA)),
			api: func(rw http.ResponseWriter, _ *http.Request) { _, _ = fmt.Fprint(rw, `{"kind":`) }, fails: true, keeps: true},
		{name: "a jq error", user: u1883Team, stage: func() *templates.API {
			s := list1883("more", p1883WidgetsA)
			s.Filter = ptr.To(`error("x")`)
			return s
		}(), fails: true, keeps: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			w := newWorld1883(t)
			w.api = c.api
			t.Cleanup(SetServiceAccountEndpointForTest(func() (*endpoints.Endpoint, error) {
				return &endpoints.Endpoint{ServerURL: "http://test.invalid", Token: "sa"}, nil
			}))
			rows := list1883("rows", p1883Widgets)
			rows.UserAccessFilter = &templates.UserAccessFilterSpec{Verb: "get", Group: f1WidgetsGVR.Group, Resource: "widgets"}
			const key = "L1_rights_failed"
			got := w.resolve(c.user, key, nil, rows, c.stage)
			if _, failed := got.dict["moreErr"]; failed != c.fails {
				t.Fatalf("SETUP: the call failed: %t, want %t: %s", failed, c.fails, jsonOf(t, got.dict))
			}
			if _, failed := got.dict["rowsErr"]; failed {
				t.Fatalf("SETUP: the filtered list failed: %s", jsonOf(t, got.dict))
			}
			cache.NarrowScopeFromContext(got.ctx, key).Commit()
			edge := cache.RightsEdgeForTest(key, cache.DepKey{GVR: f1WidgetsGVR, Name: "*"})
			if !strings.HasPrefix(edge, "filtered:get|widgets.krateo.io|widgets") {
				t.Fatalf("RED: the filtered list says %q", edge)
			}
			if keeps := strings.HasSuffix(edge, "+failed"); keeps != c.keeps {
				t.Errorf("RED: the failure keeps the marks: %t, want %t (%s)", keeps, c.keeps, edge)
			}
		})
	}
}

// A document of what is installed, and a type that is not, are watched once snowplow has
// answered from what it watches. A read of either that it did not answer is not.
func TestRightsCount_WhatIsInstalledIsWatchedOnceAnswered(t *testing.T) {
	newWatcher375(t)
	gone := schema.GroupVersionResource{Group: "nowatch.example.io", Version: "v1", Resource: "things"}
	for _, c := range []struct {
		name string
		do   func(r *resolveRun)
		want bool
	}{
		{"a watched type", func(r *resolveRun) { r.noteCoverage(f1WidgetsGVR, true) }, false},
		{"a type nobody watches", func(r *resolveRun) { r.noteCoverage(gone, true) }, true},
		{"a type that is not installed", func(r *resolveRun) { r.noteCoverage(gone, true); r.noteInstallCovers(gone) }, false},
		{"a document the API server was asked for", func(r *resolveRun) { r.noteDiscoveryRead() }, true},
		{"a document answered here", func(r *resolveRun) { r.noteDiscoveryRead(); r.noteDiscoveryAnswered() }, false},
		{"one of two was answered here", func(r *resolveRun) { r.noteDiscoveryRead(); r.noteDiscoveryRead(); r.noteDiscoveryAnswered() }, true},
	} {
		r := &resolveRun{ctx: cache.WithL1KeyContext(context.Background(), "L1_rights_installed")}
		if r.narrow = newNarrowRun(r); r.narrow == nil {
			t.Fatal("SETUP: no record of the reads")
		}
		c.do(r)
		if got := r.narrow.RightsPart().Unwatched; got != c.want {
			t.Errorf("RED: %s: something is not watched: %t, want %t", c.name, got, c.want)
		}
		if strings.Contains(c.name, "document") && !r.narrow.scope.Untracked() {
			t.Errorf("RED: %s: no list edge may narrow beside it, as before", c.name)
		}
	}
}

// A list answer that carries more than its items can move with an object nobody sees.
func TestRightsCount_AnAnswerWithMoreThanItsItemsIsNotFinished(t *testing.T) {
	newWatcher375(t)
	uaf := &templates.UserAccessFilterSpec{Verb: "get", Group: "things.krateo.io", Resource: "things"}
	for name, c := range map[string]struct {
		answer any
		want   bool
	}{
		"a list":               {map[string]any{"apiVersion": "v1", "kind": "List", "items": []any{}}, true},
		"with a count of it":   {map[string]any{"apiVersion": "v1", "kind": "List", "items": []any{}, "total": 7}, false},
		"with its own version": {map[string]any{"kind": "List", "items": []any{}, "metadata": map[string]any{"resourceVersion": "7"}, "x": 1}, false},
		"no list at all":       {map[string]any{"kind": "Status"}, false},
	} {
		pig := map[string]any{"s": c.answer}
		rf := applyUserAccessFilterOnPig(ctxWithUser("someone"), pig, map[string]any{}, "s", uaf, schema.GroupResource{}, false)
		if rf.Finished != c.want {
			t.Errorf("RED: %s: finished: %t, want %t", name, rf.Finished, c.want)
		}
	}
}
