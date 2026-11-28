// narrow_603_untracked_test.go — #603 step 2: a resolve with a stage whose input
// the dependency graph does not track commits All for EVERY list edge
// (why=untracked_stage), however clean and informer-served the edge's own stage.
//
//	U1  informer-served list stage + an external endpoint stage (after it, and
//	    before it): All; the control without it narrows;
//	U2  the external stage's path parses to a GVR (an edge exists for it): the
//	    external fall-through still widens the informer edge;
//	U3  a stage with no edge (a bare group-discovery GET) widens it;
//	U4  a tracked fall-through beside an informer-served edge: the list narrows,
//	    the fall-through edge widens alone (not_informer);
//	U5  commit level: the flag widens every edge, with the closed why;
//	U6  a nested resolve's external touch reaches the outer commit.
package api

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
	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
)

var other603 = schema.GroupVersionResource{Group: "other.example.io", Version: "v1", Resource: "things"}

func ext603Server(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"rows":[1,2,3]}`)
	}))
	t.Cleanup(srv.Close)
	return srv
}

// resolve603 resolves stages as u375 under key with the internal endpoint at
// serverURL, and returns the widgets list edge's state.
func resolve603(t *testing.T, ctx context.Context, key, serverURL string, stages ...*templates.API) string {
	t.Helper()
	ctx = xcontext.BuildContext(cache.WithL1KeyContext(ctx, key),
		xcontext.WithUserInfo(jwtutil.UserInfo{Username: u375}))
	ctx = cache.WithInternalEndpoint(ctx, &endpoints.Endpoint{ServerURL: serverURL})
	dict := Resolve(ctx, ResolveOptions{
		RC: &rest.Config{}, Items: stages,
		RESTActionNamespace: "default", RESTActionName: "c603",
	})
	if _, ok := dict["w"]; !ok {
		t.Fatalf("setup: stage w produced nothing: %v", dict)
	}
	return cache.ListInterestStateForTest(key, dk765())
}

func narrowedW603() *templates.API { return stage765(`[.w.items[] | {name: .metadata.name}]`) }

func extStage603(name, path string) *templates.API {
	return &templates.API{Name: name, Path: path, Verb: ptr.To(http.MethodGet), Filter: ptr.To("." + name)}
}

func TestNarrow603_U1_ExternalStageWidensTheInformerEdge(t *testing.T) {
	newWatcher375(t)
	srv := ext603Server(t)
	bg := context.Background()
	// Control: no external stage, the edge narrows.
	if got := resolve603(t, bg, "n603-u1-control", srv.URL, narrowedW603()); !strings.HasPrefix(got, "narrowed:") {
		t.Fatalf("U1 control: a clean informer-served resolve must narrow, got %q", got)
	}
	// The external stage runs after the informer stage.
	second := extStage603("zext", "/ext")
	second.DependsOn = &templates.Dependency{Name: "w"}
	if got := resolve603(t, bg, "n603-u1-second", srv.URL, narrowedW603(), second); got != "all" {
		t.Fatalf("U1 RED: an external stage after the informer stage must leave the edge all, got %q", got)
	}
	// And before it: a check of only the first, or only the last, stage is not enough.
	w := narrowedW603()
	w.DependsOn = &templates.Dependency{Name: "aext"}
	if got := resolve603(t, bg, "n603-u1-first", srv.URL, extStage603("aext", "/ext"), w); got != "all" {
		t.Fatalf("U1 RED: an external stage before the informer stage must leave the edge all, got %q", got)
	}
}

func TestNarrow603_U2_ExternalPathThatParsesToAGVRStillWidens(t *testing.T) {
	newWatcher375(t)
	srv := ext603Server(t)
	// An API-shaped path whose query the informer cannot reproduce: it goes to
	// the endpoint (here the test server) through the external fall-through,
	// and the path parses, so an edge exists for it.
	st := stage375("zext", g375Gadgets)
	st.Path += "?fieldSelector=spec.x%3Dy"
	st.Filter = ptr.To(".zext")
	st.DependsOn = &templates.Dependency{Name: "w"}
	if got := resolve603(t, context.Background(), "n603-u2", srv.URL, narrowedW603(), st); got != "all" {
		t.Fatalf("U2 RED: an endpoint-served stage with an API-shaped path must widen the informer edge, got %q", got)
	}
}

func TestNarrow603_U3_StageWithNoEdgeWidens(t *testing.T) {
	newWatcher375(t)
	srv := ext603Server(t)
	rc, _ := countingDiscoveryServer(t)
	withDiscoverySARESTConfig(t, rc)
	st := extStage603("zdisc", "/apis/composition.krateo.io/v1")
	st.DependsOn = &templates.Dependency{Name: "w"}
	got := resolve603(t, ownClusterCtx(context.Background()), "n603-u3", srv.URL, narrowedW603(), st)
	if got != "all" {
		t.Fatalf("U3 RED: a stage no edge covers must leave the informer edge all, got %q", got)
	}
}

// commitRun603 builds a resolve with the widgets stage informer-served and the
// "b" edge recorded on other603, served or not.
func commitRun603(t *testing.T, ctx context.Context, key string, bServed bool) *resolveRun {
	t.Helper()
	st := narrowedW603()
	r := &resolveRun{ctx: cache.WithL1KeyContext(ctx, key), opts: ResolveOptions{Items: []*templates.API{st}}}
	r.narrow = newNarrowRun(r)
	if r.narrow == nil {
		t.Fatalf("setup: no narrow run")
	}
	r.recordListEdge("w", key, f1WidgetsGVR, "")
	r.noteNarrowServed("w", st.Path)
	r.recordListEdge("b", key, other603, "")
	if bServed {
		r.noteNarrowServed("b", "/apis/other.example.io/v1/things")
	}
	return r
}

func TestNarrow603_U4_TrackedFallThroughWidensOnlyItsOwnEdge(t *testing.T) {
	newWatcher375(t)
	key := "n603-u4"
	dkB := cache.DepKey{GVR: other603, Namespace: "", Name: "*"}
	commitRun603(t, context.Background(), key, false).commitNarrow()
	if g := cache.ListInterestStateForTest(key, dk765()); !strings.HasPrefix(g, "narrowed:") {
		t.Fatalf("U4 RED: an informer-served edge beside a tracked fall-through must narrow, got %q", g)
	}
	if g := cache.ListInterestStateForTest(key, dkB); g != "all" {
		t.Fatalf("U4: the fall-through edge widens on its own, got %q", g)
	}
}

func TestNarrow603_U5_CommitWidensEveryEdgeWithTheClosedWhy(t *testing.T) {
	newWatcher375(t)
	key := "n603-u5"
	dkB := cache.DepKey{GVR: other603, Namespace: "", Name: "*"}
	r := commitRun603(t, context.Background(), key, true)
	// Control: the same resolve without the untracked read narrows the widgets
	// edge (the "b" stage is not in the analysed chain, so its edge stays all
	// on its own account).
	commitRun603(t, context.Background(), key+"-control", true).commitNarrow()
	if g := cache.ListInterestStateForTest(key+"-control", dk765()); !strings.HasPrefix(g, "narrowed:") {
		t.Fatalf("U5 control: edge = %q, want narrowed", g)
	}
	r.noteUntrackedCall()
	r.commitNarrow()
	for _, dk := range []cache.DepKey{dk765(), dkB} {
		if g := cache.ListInterestStateForTest(key, dk); g != "all" {
			t.Fatalf("U5 RED: edge %v = %q, want all", dk, g)
		}
	}
}

// A nested in-process resolve's external touch reaches the outer resolve through
// the sink's parent chain.
func TestNarrow603_U6_NestedExternalTouchReachesTheOuterCommit(t *testing.T) {
	newWatcher375(t)
	key := "n603-u6"
	outerCtx, outer := cache.WithExternalTouchedSink(context.Background())
	r := commitRun603(t, outerCtx, key, true)
	childCtx, _ := cache.WithChildPutGateSinks(outerCtx)
	cache.ExternalTouchedSinkFromContext(childCtx).Bump()
	if outer.Count() == 0 {
		t.Fatalf("setup: the child bump did not reach the parent")
	}
	r.commitNarrow()
	if g := cache.ListInterestStateForTest(key, dk765()); g != "all" {
		t.Fatalf("U6 RED: a nested external touch must widen the outer edge, got %q", g)
	}
}
