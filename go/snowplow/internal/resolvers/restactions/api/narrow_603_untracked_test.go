// narrow_603_untracked_test.go — #603 step 2: a resolve with a stage whose input
// the dependency graph does not track commits All for EVERY list edge
// (why=untracked_stage), however clean and informer-served the edge's own stage.
//
//	U1  informer-served list stage + an external endpoint stage (after it, and
//	    before it): All; the control without it narrows;
//	U2  a fall-through GET of a watched GVR (an edge exists) is tracked; an
//	    edge on a GVR with no informer is not; U7 every iterator item counts;
//	    U8 a write is untracked;
//	U3  a stage with no edge (a bare group-discovery GET) widens it;
//	U4  a tracked fall-through beside an informer-served edge: the list narrows,
//	    the fall-through edge widens alone (not_informer);
//	U5  commit level: the flag widens every edge, with the closed why;
//	(nested two-level resolves: handlers/dispatchers/narrow_603_nested_test.go)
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
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
)

var other603 = g375Gadgets // a second GVR with a registered informer in the #375 harness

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
	cache.NarrowScopeFromContext(ctx, key).Commit() // the key's terminal Put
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

// U2: tracked is by COVERAGE, not by who dialled. A stage whose API-shaped path
// the informer cannot serve (a query it cannot reproduce) falls through to the
// endpoint, but it recorded an edge on a watched GVR and targets this cluster:
// it is tracked, the informer edge still narrows, and only its own edge widens.
func TestNarrow603_U2_AFallThroughOfAWatchedGVRIsTracked(t *testing.T) {
	newWatcher375(t)
	srv := ext603Server(t)
	st := stage375("zext", g375Gadgets)
	st.Path += "?fieldSelector=spec.x%3Dy"
	st.Filter = ptr.To(".zext")
	st.DependsOn = &templates.Dependency{Name: "w"}
	if got := resolve603(t, context.Background(), "n603-u2", srv.URL, narrowedW603(), st); !strings.HasPrefix(got, "narrowed:") {
		t.Fatalf("U2 RED: a fall-through GET of a watched GVR (an edge exists) must not widen the informer edge, got %q", got)
	}
}

// U2b: an edge on a GVR with no informer produces no marks: untracked.
func TestNarrow603_U2b_AnEdgeOnAnUnwatchedGVRIsUntracked(t *testing.T) {
	newWatcher375(t)
	key := "n603-u2b"
	r := commitRun603(t, context.Background(), key, true)
	r.recordListEdge("c", key, schema.GroupVersionResource{Group: "nowatch.example.io", Version: "v1", Resource: "things"}, "")
	r.noteCoverage(schema.GroupVersionResource{Group: "nowatch.example.io", Version: "v1", Resource: "things"}, true)
	r.commitNarrow()
	if g := cache.ListInterestStateForTest(key, dk765()); g != "all" {
		t.Fatalf("U2b RED: an edge whose GVR has no informer must widen every edge, got %q", g)
	}
}

// U7: an iterator whose FIRST item is covered and a LATER one is not: every
// item counts (kills "check only the first item").
func TestNarrow603_U7_AnUncoveredLaterIteratorItemWidens(t *testing.T) {
	newWatcher375(t)
	srv := ext603Server(t)
	run := func(key, second string) string {
		it := &templates.API{
			Name:      "it",
			Path:      `${ "/" + .root + "/" + .g + "/" + .v + "/" + .res }`,
			Verb:      ptr.To(http.MethodGet),
			DependsOn: &templates.Dependency{Iterator: ptr.To(".vals")},
			Filter:    ptr.To("{ok: true}"),
		}
		it.ContinueOnError = ptr.To(true)
		ctx := xcontext.BuildContext(cache.WithL1KeyContext(context.Background(), key),
			xcontext.WithUserInfo(jwtutil.UserInfo{Username: u375}))
		ctx = cache.WithInternalEndpoint(ctx, &endpoints.Endpoint{ServerURL: srv.URL})
		d := Resolve(ctx, ResolveOptions{
			RC: &rest.Config{}, Items: []*templates.API{narrowedW603(), it},
			Extras: map[string]any{"vals": []any{
				map[string]any{"root": "apis", "g": g375Gadgets.Group, "v": g375Gadgets.Version, "res": g375Gadgets.Resource},
				map[string]any{"root": second, "g": g375Gadgets.Group, "v": g375Gadgets.Version, "res": g375Gadgets.Resource},
			}},
			RESTActionNamespace: "default", RESTActionName: "c603",
		})
		cache.NarrowScopeFromContext(ctx, key).Commit() // the key's terminal Put
		if _, bad := d["error"]; bad {
			t.Fatalf("setup: an iterator item failed: %v", d["error"])
		}
		return cache.ListInterestStateForTest(key, dk765())
	}
	if got := run("n603-u7-control", "apis"); !strings.HasPrefix(got, "narrowed:") {
		t.Fatalf("U7 control: every item covered must narrow, got %q", got)
	}
	if got := run("n603-u7", "ext"); got != "all" {
		t.Fatalf("U7 RED: a later uncovered item must widen the edge, got %q", got)
	}
}

// U9: a stage that dials a NAMED endpoint (another cluster, ClickHouse, ...) does
// not target this cluster: even with an API-shaped path on a watched GVR, its
// answer is not what the informer delivers, so it is untracked.
func TestNarrow603_U9_ANamedEndpointStageWithAnAPIShapedPathIsUntracked(t *testing.T) {
	newWatcher375(t)
	srv := ext603Server(t)
	cache.ResetSecretsSnapshotForTest()
	cache.PublishSecretsSnapshotForTest(&cache.SecretsSnapshot{ByName: map[string]*corev1.Secret{
		"n603-ext": {ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "n603-ext"},
			Data: map[string][]byte{"server-url": []byte(srv.URL), "token": []byte("t")}},
	}})
	cache.ForceSecretsCacheReadyForTest("default")
	st := stage375("zref", g375Gadgets)
	st.Filter = ptr.To(".zref")
	st.EndpointRef = &templates.Reference{Name: "n603-ext", Namespace: "default"}
	st.DependsOn = &templates.Dependency{Name: "w"}
	if got := resolve603(t, context.Background(), "n603-u9", srv.URL, narrowedW603(), st); got != "all" {
		t.Fatalf("U9 RED: a named-endpoint stage must leave the informer edge all, got %q", got)
	}
}

// U8: a write verb has no edge: untracked.
func TestNarrow603_U8_AWriteStageIsUntracked(t *testing.T) {
	newWatcher375(t)
	srv := ext603Server(t)
	post := extStage603("zpost", "/ext")
	post.Verb = ptr.To(http.MethodPost)
	post.DependsOn = &templates.Dependency{Name: "w"}
	if got := resolve603(t, context.Background(), "n603-u8", srv.URL, narrowedW603(), post); got != "all" {
		t.Fatalf("U8 RED: a write stage must leave the edge all, got %q", got)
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
	r.noteCoverage(f1WidgetsGVR, true)
	r.noteNarrowServed("w", st.Path)
	r.recordListEdge("b", key, other603, "")
	r.noteCoverage(other603, true)
	if bServed {
		r.noteNarrowServed("b", "/apis/"+other603.Group+"/"+other603.Version+"/"+other603.Resource)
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
	r.noteCoverage(schema.GroupVersionResource{}, false)
	r.commitNarrow()
	for _, dk := range []cache.DepKey{dk765(), dkB} {
		if g := cache.ListInterestStateForTest(key, dk); g != "all" {
			t.Fatalf("U5 RED: edge %v = %q, want all", dk, g)
		}
	}
}
