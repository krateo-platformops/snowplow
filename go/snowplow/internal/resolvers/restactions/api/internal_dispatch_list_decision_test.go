package api

// internal_dispatch_list_decision_test.go: a LIST that branch C answers from a servable
// informer is decided by the requester's RBAC rules, as the live LIST is. The apiserver of
// these tests can't be reached, so an answer can only come from the informer.

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"k8s.io/client-go/rest"
)

const listDecisionBase = "/apis/templates.krateo.io/v1/"

func listDecisionCtx(t *testing.T) context.Context {
	t.Helper()
	resetInternalClientCacheForTest()
	t.Cleanup(resetInternalClientCacheForTest)
	rw, _ := newRBACNarrowWatcher(t) // narrowUser may list in team-a and team-b
	if !rw.IsServable(dispatchTestGVR) {
		t.Fatal("SETUP: the type must be servable")
	}
	ctx := cache.WithInternalRESTConfig(ctxWithUser(narrowUser), &rest.Config{Host: "http://127.0.0.1:1"})
	return ownClusterCtx(cache.WithServeWatcher(ctx, rw))
}

func TestInternalDispatchListDecision_ByTheRequestersRules(t *testing.T) {
	ctx := listDecisionCtx(t)
	for _, c := range []struct{ name, path, want string }{
		{"a_namespace_it_may_list", "namespaces/team-a/restactions", "team-a-x team-a-y"},
		{"one_object_of_it", "namespaces/team-a/restactions?fieldSelector=metadata.name%3Dteam-a-y", "team-a-y"},
		{"a_selector_that_fits_nothing", "namespaces/team-a/restactions?labelSelector=team%3Dnobody", "-"},
		{"another_namespace", "namespaces/bench-ns-1/restactions", ""},
		{"all_namespaces", "restactions", ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			raw, served, err := dispatchViaInternalRESTConfig(ctx, buildCall(http.MethodGet, listDecisionBase+c.path))
			if c.want == "" {
				if served || raw != nil || !isRegateDenied(err) {
					t.Fatalf("RED: served=%v, %d bytes, err=%v, want the re-gate's Forbidden", served, len(raw), err)
				}
				return
			}
			if err != nil || !served {
				t.Fatalf("RED: served=%v, err=%v, want %s", served, err, c.want)
			}
			got := strings.Join(sortedSet(servedItemNames(t, raw)), " ")
			if got == "" {
				got = "-"
			}
			if got != c.want {
				t.Fatalf("RED: the list holds %q, want %q", got, c.want)
			}
		})
	}
}

// Without a published RBAC snapshot there is no verdict: nothing is served, and nothing is
// refused either.
func TestInternalDispatchListDecision_NoVerdictYet(t *testing.T) {
	ctx := listDecisionCtx(t)
	cache.PublishRBACSnapshotForTest(nil)
	if cache.LiveRBACSnapshot() != nil {
		t.Fatal("SETUP: an RBAC snapshot is published")
	}
	for _, path := range []string{"namespaces/team-a/restactions", "namespaces/bench-ns-1/restactions"} {
		raw, served, err := dispatchViaInternalRESTConfig(ctx, buildCall(http.MethodGet, listDecisionBase+path))
		if served || raw != nil || err != nil {
			t.Fatalf("RED: %s: served=%v, %d bytes, err=%v, want no answer", path, served, len(raw), err)
		}
	}
}
