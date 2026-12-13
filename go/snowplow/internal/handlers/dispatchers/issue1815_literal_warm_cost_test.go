// issue1815_literal_warm_cost_test.go — #1815 second review: the literal-stage
// warm (phase1_literal_stage_warm.go) costs one content fill per DISTINCT
// literal call, never dials, never runs a nested resolve, and stays a small
// share of the content pass.
//
//	(w1) N RESTActions share one literal stage → the content layer is asked
//	     for that call once (one fill, no re-reads).
//	(w2) a literal stage the content layer cannot store (a sensitive GVR) →
//	     0 apiserver dials during the warm.
//	(w3) a literal resolve:true stage → its raw object's cell is warmed and no
//	     nested resolve runs.
//	(w4) cost: 1,000 harvested RESTActions sharing five literal calls → the
//	     literal pass is a small share of the content pass (numbers logged).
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
// literal pass warms five calls; the full resolves then hit those cells. Its
// elapsed time (literal_stages_ms) must be a small share of the content pass.
func TestIssue1815_W4_TheLiteralPassIsASmallShareOfTheContentPass(t *testing.T) {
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
	var literal time.Duration = -1
	start := time.Now()
	h.i1815ContentPassBootAll(withLiteralStagesTiming(context.Background(), &literal), t, ras...)
	total := time.Since(start)
	if literal < 0 {
		t.Fatalf("(w4) the literal pass recorded no elapsed time (literal_stages_ms would read -1)")
	}
	share := float64(literal) / float64(total)
	t.Logf("(w4) %d RESTActions x %d literal stages (%d distinct calls): literal pass %s, content pass %s, share %.1f%%",
		n, len(nss), len(nss), literal, total, 100*share)
	if share > 0.10 {
		t.Fatalf("(w4) the literal pass took %s of a %s content pass (%.1f%%), want ≤ 10%%", literal, total, 100*share)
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
