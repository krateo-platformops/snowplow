// narrow_commit_before_put_765b_test.go — #765 B P8a, as redesigned by #603
// step 2: ONE decision point per key, at its terminal accepted Put.
//
// The replay fix reads a raKey edge's LIVE interest state when a widget slices
// the raKey cell (apiref ra_full_list.go). That is sound because the state is
// decided at the key's Put (cache.NarrowScope.Commit, called by
// remarkIfDepsMovedFrom), BEFORE any consumer can slice the cell the Put stored:
// the Put that stores V2's bytes also settles V2's edges.
//
//	P8a  nothing is narrowed before the Put: a clean resolve leaves its edge
//	     pending (reads as all) until the Put's commit;
//	P8d  a key that never reaches a Put narrows nothing;
//	P8c  a failing V2 over a V1 that narrowed: the Put that would store V2's
//	     bytes decides the edge all.
package api

import (
	"context"
	"strings"
	"testing"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/jwtutil"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"k8s.io/client-go/rest"
)

// resolve765b resolves st under key and returns the ctx (the key's scope is on it).
func resolve765b(key string, st *templates.API) context.Context {
	ctx := xcontext.BuildContext(cache.WithL1KeyContext(context.Background(), key),
		xcontext.WithUserInfo(jwtutil.UserInfo{Username: u375}))
	ctx = cache.WithInternalEndpoint(ctx, &endpoints.Endpoint{ServerURL: "http://test.invalid"})
	_ = Resolve(ctx, ResolveOptions{
		RC: &rest.Config{}, Items: []*templates.API{st},
		RESTActionNamespace: "default", RESTActionName: "c765b",
	})
	return ctx
}

func TestNarrow765b_P8a_NothingIsNarrowedBeforeTheKeysPut(t *testing.T) {
	newWatcher375(t)
	const key = "n765b-p8a"
	ctx := resolve765b(key, stage765(`[.w.items[] | {name: .metadata.name}]`))
	// Every run has finished; the Put has not happened.
	if got := cache.ListInterestStateForTest(key, dk765()); got != "pending" {
		t.Fatalf("P8a RED: after the last run and BEFORE the Put the edge is %q, want pending (reads as all): "+
			"nothing may narrow before the key's computation is complete", got)
	}
	cache.NarrowScopeFromContext(ctx, key).Commit() // the key's terminal accepted Put
	if got := cache.ListInterestStateForTest(key, dk765()); !strings.HasPrefix(got, "narrowed:") {
		t.Fatalf("P8a: the Put's commit must narrow a clean informer-served edge, got %q", got)
	}
}

func TestNarrow765b_P8d_NoPutNarrowsNothing(t *testing.T) {
	newWatcher375(t)
	const key = "n765b-p8d"
	resolve765b(key, stage765(`[.w.items[] | {name: .metadata.name}]`))
	if got := cache.ListInterestStateForTest(key, dk765()); strings.HasPrefix(got, "narrowed:") {
		t.Fatalf("P8d RED: a key that never reached a Put narrowed its edge: %q", got)
	}
}

func TestNarrow765b_P8c_AFailingV2IsDecidedByTheKeysPut(t *testing.T) {
	newWatcher375(t)
	const key = "n765b-p8c"
	ctx := resolve765b(key, stage765(`[.w.items[] | {name: .metadata.name}]`))
	cache.NarrowScopeFromContext(ctx, key).Commit() // V1's Put
	if got := cache.ListInterestStateForTest(key, dk765()); !strings.HasPrefix(got, "narrowed:") {
		t.Fatalf("P8c setup: V1 must narrow the edge, got %q", got)
	}
	// V2: a stage filter that raises at run time (#638: the stage fails, the
	// resolve is tainted). V1's body is still the stored one until V2's Put.
	ctx2 := resolve765b(key, stage765(`[.w.items[] | {name: .metadata.name}] | error("v2 fails")`))
	cache.NarrowScopeFromContext(ctx2, key).Commit() // the Put that stores V2's bytes
	if got := cache.ListInterestStateForTest(key, dk765()); got != "all" {
		t.Fatalf("P8c RED: after the Put of the failing V2 the edge is %q, want all: a widget slicing V2 would "+
			"otherwise carry V1's read set (the replay reads the live state)", got)
	}
}
