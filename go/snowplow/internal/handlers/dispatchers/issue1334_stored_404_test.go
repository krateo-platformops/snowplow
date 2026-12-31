package dispatchers

// issue1334_stored_404_test.go: the right to read a type comes from an authorizer that
// only the API server knows, and the object a page asks for isn't there. The first visit's
// 404 starts the watch of the type, the next one's is stored (#1080: a 404 is stored only
// while snowplow watches the type, so that the object's creation is noticed).

import (
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

func TestIssue1334_T_A404IsStoredForARightOnlyTheAPIServerKnows(t *testing.T) {
	e := n1882Setup(t)
	cache.ResetResourceVerbsMemoForTest()
	t.Cleanup(cache.ResetResourceVerbsMemoForTest)
	e.mu.Lock()
	e.open = true
	e.mu.Unlock()
	e.install(n1882Agents)
	e.page(n1882Stage("agents", "/apis/kagent.dev/v1alpha2/namespaces/team/agents/one"))
	if e.rw.IsRegistered(n1882Agents) {
		t.Fatal("SETUP: the type is watched already")
	}
	if a := e.visit(n1882Dora); a.reads != 1 || !a.parts["agents"].Missing { // no RBAC rule lets Dora read it
		t.Fatalf("PRE: %d requests, %+v, want one and its 404", a.reads, a.parts["agents"])
	}
	if !e.rw.IsRegistered(n1882Agents) {
		t.Fatal("RED: the 404 of a type that discovery lists didn't start its watch")
	}
	i1126WaitFor(t, 20*time.Second, "RED: the type to be watched", func() bool { return e.isWatched(n1882Agents) })
	e.rw.WaitTypesWatchedForTest(t, n1882Agents)
	next := e.visit(n1882Dora)
	if !next.parts["agents"].Missing {
		t.Fatalf("RED: the next visit isn't told 404: %+v", next.parts["agents"])
	}
	if _, ok := e.stored(n1882Dora); !ok {
		t.Fatal("RED: the next visit's 404 wasn't stored: every visit asks again")
	}
	if a := e.visit(n1882Dora); a.reads != 0 || a.raw != next.raw {
		t.Errorf("RED: a visit after it made %d requests, same body: %v", a.reads, a.raw == next.raw)
	}
}
