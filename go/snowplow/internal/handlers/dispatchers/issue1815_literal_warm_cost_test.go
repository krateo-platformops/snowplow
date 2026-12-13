// issue1815_literal_warm_cost_test.go — #1815 second review: the literal-stage
// warm (phase1_literal_stage_warm.go) costs one content fill per DISTINCT
// literal call, never sends a stage's call to the apiserver, and never runs a
// nested resolve.
//
//	(w1) N RESTActions share one literal stage → the content layer is asked
//	     for that call once (one fill, no re-reads).
//	(w2) a literal stage the content layer cannot store (a sensitive GVR) →
//	     0 apiserver dials during the warm.
//	(w3) a literal resolve:true stage → its raw object's cell is warmed and no
//	     nested resolve runs.
//	(w4) cost: 1,000 harvested RESTActions sharing five literal calls → five
//	     content-layer calls, five warmed, five fills (the time share is
//	     logged as a report).
//	(w5) the literal predicate's refusals, as a table.
//
// The RESTActions of w1–w3 also need a request extra, so the content pass
// skips their full resolve (#1477): what is measured is the warm alone.
package dispatchers

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	restactionsapi "github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// i1815NeedsExtrasStage is a stage whose endpointRef reads the request extra
// `.name`: its RESTAction's full resolve is skipped by the content pass.
func i1815NeedsExtrasStage() *templates.API {
	return &templates.API{
		Name: "spoke", Verb: ptr.To("GET"), Path: "/apis/apiextensions.k8s.io/v1/customresourcedefinitions",
		EndpointRef: &templates.Reference{Name: `${ .name + "-endpoint" }`, Namespace: "default"},
	}
}

func i1815NamedRA(name string, stages ...*templates.API) *templates.RESTAction {
	ra := i1815RA(stages...)
	ra.Name = name
	return ra
}

// (w1) — one literal call shared by 50 RESTActions reaches the content layer
// once: one lookup that misses and fills, and no hit (a re-read of a cell the
// warm already filled is a repeated call).
func TestIssue1815_W1_ASharedLiteralCallIsWarmedOnce(t *testing.T) {
	h := newI1815Harness(t)
	const n = 50
	ras := make([]*templates.RESTAction, 0, n)
	for i := 0; i < n; i++ {
		ras = append(ras, i1815NamedRA(fmt.Sprintf("i1815-shared-%02d", i), i1815DirectStage(), i1815NeedsExtrasStage()))
	}
	store := cache.ResolvedCache()
	before := store.Stats()
	h.i1815ContentPassBootAll(context.Background(), t, ras...)
	after := store.Stats()
	i1815AssertClusterCellIncremental(t, "(w1)")
	hits := after.HitTotal - before.HitTotal
	stores := after.StoreTotal - before.StoreTotal
	t.Logf("(w1) %d RESTActions sharing one literal call: store hits %d, stores %d", n, hits, stores)
	if hits != 0 {
		t.Fatalf("RED #1815 (w1): %d RESTActions sharing one literal call read its content cell %d more times after the fill — "+
			"the warm repeats a call per RESTAction instead of once per distinct call", n, hits)
	}
	if stores != 1 {
		t.Fatalf("(w1) the shared literal call stored %d cells, want exactly 1", stores)
	}
}

// (w2) — a literal stage on a GVR the content layer cannot store (a
// sensitive resource: never informer-served) dials nothing during the warm.
func TestIssue1815_W2_ALiteralStageTheContentLayerCannotStoreIsNeverDialled(t *testing.T) {
	h := newI1815Harness(t)
	secrets := &templates.API{Name: "secrets", Verb: ptr.To("GET"), Path: "/api/v1/namespaces/team-a/secrets"}
	h.i1815ContentPassBoot(t, i1815NamedRA("i1815-sensitive", secrets, i1815NeedsExtrasStage()))
	if n := h.dials.Load(); n != 0 {
		h.dialMu.Lock()
		dials := append([]string(nil), h.dialLog...)
		h.dialMu.Unlock()
		t.Fatalf("RED #1815 (w2): the literal warm dialled the apiserver %d times for a call the content layer cannot store: %v — "+
			"an apiserver answer is not stored, so the warm must drop the call", n, dials)
	}
}

// (w3) — a literal resolve:true stage: the raw object's cell is warmed, and
// the nested resolve (which would resolve the named RESTAction's own stages)
// never runs. The nested object's stages are warmed by its own harvested
// entry, not by the warm of a stage that names it.
func TestIssue1815_W3_AResolveTrueLiteralStageWarmsTheRawCellOnly(t *testing.T) {
	h := newI1815Harness(t)
	var nested atomic.Int64
	restactionsapi.RegisterNestedCallResolver(func(context.Context, templates.ObjectReference, int, int, map[string]any) ([]byte, error) {
		nested.Add(1)
		return []byte(`{}`), nil
	})
	t.Cleanup(func() { restactionsapi.RegisterNestedCallResolver(nil) })
	// The RESTAction informer is synced before the pass, as the harness's
	// widgets informer is: this arm measures a servable call. (An unsynced
	// GVR is not servable; the warm drops its call, counted not_servable.)
	if _, syncCh := cache.Global().EnsureResourceType(i1815RAGVR); syncCh != nil {
		select {
		case <-syncCh:
		case <-time.After(5 * time.Second):
			t.Fatalf("(w3) restactions informer did not sync")
		}
	}
	inner := &templates.API{
		Name: "inner", Verb: ptr.To("GET"), Path: "/apis/templates.krateo.io/v1/namespaces/default/restactions/i1815-inner",
		Resolve: ptr.To(true),
	}
	h.i1815ContentPassBoot(t, i1815NamedRA("i1815-outer", inner, i1815NeedsExtrasStage()))
	if n := nested.Load(); n != 0 {
		t.Fatalf("RED #1815 (w3): the literal warm ran %d nested resolve(s) for a resolve:true stage — it must warm the raw call only", n)
	}
	rawKey := cache.ComputeKey(cache.ResolvedKeyInputs{
		CacheEntryClass: cache.CacheEntryClassApistage,
		Group:           i1815RAGVR.Group, Version: i1815RAGVR.Version, Resource: i1815RAGVR.Resource,
		Namespace: "default", Name: "i1815-inner",
	})
	if _, ok := cache.ResolvedCache().GetNoTouch(rawKey); !ok {
		t.Fatalf("(w3) the raw object's content cell of the resolve:true stage was not warmed")
	}
}

// (w4) — cost. 1,000 harvested RESTActions, each holding the same five literal
// LIST stages (five namespaces) and resolved whole by the content pass. The
// gate is COUNTS (N-4, third review): the literal warm asks the content layer
// for exactly the 5 distinct calls, all 5 are warmed, and the whole pass fills
// exactly 5 cells (the full resolves hit them). The literal pass's share of the
// content pass's time (literal_stages_ms) is logged as a report, not gated: a
// wall-clock share moves with machine load.
func TestIssue1815_W4_TheLiteralPassWarmsEachDistinctCallOnce(t *testing.T) {
	h := newI1815Harness(t)
	nss := []string{"team-a", "team-b", "team-c", "team-d", "team-e"}
	const n = 1000
	ras := make([]*templates.RESTAction, 0, n)
	for i := 0; i < n; i++ {
		stages := make([]*templates.API, 0, len(nss))
		for _, ns := range nss {
			stages = append(stages, &templates.API{Name: "s-" + ns, Verb: ptr.To("GET"),
				Path: "/apis/gizmos.krateo.io/v1/namespaces/" + ns + "/widgets"})
		}
		ras = append(ras, i1815NamedRA(fmt.Sprintf("i1815-big-%04d", i), stages...))
	}
	var calls, warmed atomic.Int64
	orig := warmContentCallFn
	t.Cleanup(func() { warmContentCallFn = orig })
	warmContentCallFn = func(ctx context.Context, path string, headers []string) (restactionsapi.ContentWarmOutcome, schema.GroupVersionResource, error) {
		out, gvr, err := orig(ctx, path, headers)
		calls.Add(1)
		if out == restactionsapi.ContentWarmed {
			warmed.Add(1)
		}
		return out, gvr, err
	}
	store := cache.ResolvedCache()
	before := store.Stats()
	var literal time.Duration = -1
	start := time.Now()
	h.i1815ContentPassBootAll(withLiteralStagesTiming(context.Background(), &literal, nil), t, ras...)
	total := time.Since(start)
	after := store.Stats()
	fills := after.StoreTotal - before.StoreTotal
	t.Logf("(w4) %d RESTActions x %d literal stages: content-layer calls %d, warmed %d, fills %d, store hits %d (#1823); literal pass %s of a %s content pass (%.1f%%, report only)",
		n, len(nss), calls.Load(), warmed.Load(), fills, after.HitTotal-before.HitTotal, literal, total, 100*float64(literal)/float64(total))
	if c, w := calls.Load(), warmed.Load(); c != int64(len(nss)) || w != int64(len(nss)) {
		t.Fatalf("(w4) the literal warm asked the content layer for %d calls and warmed %d, want %d and %d (one per distinct call)",
			c, w, len(nss), len(nss))
	}
	if fills != uint64(len(nss)) {
		t.Fatalf("(w4) the content pass filled %d cells, want %d (one per distinct call; the full resolves hit them)", fills, len(nss))
	}
	if literal < 0 {
		t.Fatalf("(w4) the literal pass recorded no elapsed time (literal_stages_ms would read -1)")
	}
}

// (w5) — the literal predicate, pinned: what it refuses, and that a
// resolve:true stage is accepted (its raw call is warmed; WarmContentCall
// never runs the nested resolve).
func TestIssue1815_W5_LiteralPredicateTable(t *testing.T) {
	path := "/apis/gizmos.krateo.io/v1/widgets"
	tpl := `${ "/apis/gizmos.krateo.io/v1/namespaces/" + .ns + "/widgets" }`
	for _, tc := range []struct {
		name  string
		stage *templates.API
		want  bool
	}{
		{"plain GET", &templates.API{Name: "a", Verb: ptr.To("GET"), Path: path}, true},
		{"verb omitted (GET)", &templates.API{Name: "a", Path: path}, true},
		{"resolve:true (raw call warmed)", &templates.API{Name: "a", Path: path, Resolve: ptr.To(true)}, true},
		{"dependsOn without iterator", &templates.API{Name: "a", Path: path, DependsOn: &templates.Dependency{Name: "b"}}, true},
		{"write verb", &templates.API{Name: "a", Verb: ptr.To("POST"), Path: path}, false},
		{"HEAD", &templates.API{Name: "a", Verb: ptr.To("HEAD"), Path: path}, false},
		{"endpointRef", &templates.API{Name: "a", Path: path, EndpointRef: &templates.Reference{Name: "other", Namespace: "default"}}, false},
		{"iterator", &templates.API{Name: "a", Path: path, DependsOn: &templates.Dependency{Name: "b", Iterator: ptr.To(".b")}}, false},
		{"templated path", &templates.API{Name: "a", Path: tpl}, false},
		{"templated header", &templates.API{Name: "a", Path: path, Headers: []string{`Accept: ${ .accept }`}}, false},
		{"templated payload", &templates.API{Name: "a", Path: path, Payload: ptr.To(`${ .body }`)}, false},
		{"not own-cluster (absolute URL)", &templates.API{Name: "a", Path: "https://other.example" + path}, false},
		{"not own-cluster (relative)", &templates.API{Name: "a", Path: "apis/gizmos.krateo.io/v1/widgets"}, false},
		{"access stage", &templates.API{Name: "a", Path: path, Access: &templates.AccessSpec{}}, false},
		{"nil", nil, false},
	} {
		if got := stageCallIsLiteral(tc.stage); got != tc.want {
			t.Errorf("stageCallIsLiteral(%s) = %v, want %v", tc.name, got, tc.want)
		}
	}
}
