// narrow_603_replay_test.go — #603 step 2: an edge that reaches a key by REPLAY
// (a memo hit, a slice of the shared full-list cell) belongs to no resolve. The
// producer's narrowed state is an INPUT to the key's decision at its terminal
// accepted Put, never copied through: a widget with a clean replayed apiRef and
// an untracked second apiRef must not narrow the replayed edge, in either order.
package dispatchers

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/jwtutil"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets/apiref"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/rest"
)

// n603Replay builds a narrowed producer raKey, then a widget key that takes its
// edges by replay and (per order) resolves an untracked RESTAction. It returns
// the replayed edge's state before and after the widget key's Put.
func n603Replay(t *testing.T, wKey string, order string) (before, after string) {
	t.Helper()
	const ns, user, raKey = "krateo-system", "n603-user", "n603-rakey-"
	newNestedCallWatcherWithInners(t,
		[]*unstructured.Unstructured{n603Inner(ns, "ra-clean"), n603ExtRA(ns, "ra-ext")},
		nestedCallRoleBinding(ns, user))
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"rows":[1]}`)
	}))
	t.Cleanup(srv.Close)
	base := func(key string) context.Context {
		ctx := xcontext.BuildContext(cache.WithL1KeyContext(context.Background(), key),
			xcontext.WithUserInfo(jwtutil.UserInfo{Username: user}))
		ctx = cache.WithInternalEndpoint(ctx, &endpoints.Endpoint{ServerURL: srv.URL})
		return cache.WithInternalRESTConfig(ctx, &rest.Config{Host: srv.URL})
	}
	resolveRA := func(ctx context.Context, name string) {
		t.Helper()
		if _, err := apiref.Resolve(ctx, apiref.ResolveOptions{
			RC: &rest.Config{Host: srv.URL},
			ApiRef: templates.ObjectReference{
				Reference:  templates.Reference{Name: name, Namespace: ns},
				Resource:   nestedCallInnerGVR.Resource,
				APIVersion: nestedCallInnerGVR.Group + "/" + nestedCallInnerGVR.Version,
			},
		}); err != nil {
			t.Fatalf("setup: apiref.Resolve(%s): %v", name, err)
		}
	}
	dk := cache.DepKey{GVR: nestedCallInnerGVR, Namespace: ns, Name: "*"}

	// The producer: a clean RESTAction under its own key, Put, so its edge is narrowed.
	pKey := raKey + wKey
	pctx := base(pKey)
	resolveRA(pctx, "ra-clean")
	n603Put(t, pctx, pKey)
	if got := cache.ListInterestStateForTest(pKey, dk); !strings.HasPrefix(got, "narrowed:") {
		t.Fatalf("setup: the producer's edge must be narrowed, got %q", got)
	}
	edges := cache.Deps().EdgesUnder(pKey)
	states := cache.Deps().EdgeNarrowStates(pKey, edges)

	wctx := base(wKey)
	replay := func() { cache.Deps().ReplayEdgesWithStates(wctx, wKey, edges, states, cache.ReplaySiteFullList) }
	switch order {
	case "control":
		replay()
	case "replay-first":
		replay()
		resolveRA(wctx, "ra-ext")
	case "replay-last":
		resolveRA(wctx, "ra-ext")
		replay()
	}
	before = cache.ListInterestStateForTest(wKey, dk)
	n603Put(t, wctx, wKey)
	return before, cache.ListInterestStateForTest(wKey, dk)
}

func TestNarrow603_Replay_AnUntrackedReadOfTheKeyWidensTheReplayedEdgeInEitherOrder(t *testing.T) {
	before, after := n603Replay(t, "n603-replay-control", "control")
	if strings.HasPrefix(before, "narrowed:") || !strings.HasPrefix(after, "narrowed:") {
		t.Fatalf("control: a replayed edge is pending before the Put and narrowed after it, got %q then %q", before, after)
	}
	for _, order := range []string{"replay-first", "replay-last"} {
		before, after := n603Replay(t, "n603-replay-"+order, order)
		if strings.HasPrefix(before, "narrowed:") {
			t.Fatalf("RED (%s): the replayed edge was narrowed BEFORE the key's Put: %q", order, before)
		}
		if after != "all" {
			t.Fatalf("RED (%s): an untracked read under the key must widen the replayed edge at the Put, got %q", order, after)
		}
	}
}
