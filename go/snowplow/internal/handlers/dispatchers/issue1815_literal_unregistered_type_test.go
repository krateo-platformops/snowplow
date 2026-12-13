// issue1815_literal_unregistered_type_test.go — #1815 S-A (third review): a
// literal LIST stage on a type NOTHING else registers is resident, as an
// incremental list cell, when the content pass returns (before Ready).
//
// The case. The content pass cannot resolve the RESTAction that holds the
// stage (it needs a request extra; or an earlier stage fails), so only the
// literal warm reaches the stage's call. No informer of the type exists at
// boot: the Step 7 barrier waited only for the informers registered before
// it. The warm's own read starts the informer, finds it unsynced and drops the
// call. Unless the pass waits for that informer and warms the call again, the
// pod goes Ready with the cell cold and the first customer pays the fill.
//
//	(u1) the RESTAction needs a request extra: its full resolve is skipped.
//	(u2) the stage depends on a stage that fails: the full resolve stops
//	     before it.
//
// Each arm checks, after runContentPrewarmPass returns: the cell is resident
// and is an incremental list cell; a customer read is served FROM that cell
// (one store hit, no store) with 0 apiserver dials.
package dispatchers

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	restactionsapi "github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// i1815FooStage is a literal cluster-scope LIST of the type nothing registers.
func i1815FooStage() *templates.API {
	return &templates.API{Name: "foos", Verb: ptr.To("GET"), Path: "/apis/x.example/v1/foos"}
}

func i1815FooCellKey() string {
	return cache.ComputeKey(cache.ResolvedKeyInputs{
		CacheEntryClass: cache.CacheEntryClassApistage,
		Group:           i1815FooGVR.Group, Version: i1815FooGVR.Version, Resource: i1815FooGVR.Resource,
	})
}

// i1815FooNotRegistered is the arms' precondition: before the pass, no
// informer of the type exists.
func i1815FooNotRegistered(t *testing.T, arm string) {
	t.Helper()
	if cache.Global().ServabilitySnapshotFor(i1815FooGVR).Registered {
		t.Fatalf("%s precondition: the %s informer is registered before the pass — the arm needs a type nothing registers", arm, i1815FooGVR)
	}
}

// i1815FooWarmAndServed asserts what the pass left and what the customer then
// gets.
func (h *i1815Harness) i1815FooWarmAndServed(t *testing.T, arm string) {
	t.Helper()
	e, ok := cache.ResolvedCache().GetNoTouch(i1815FooCellKey())
	if !ok || e == nil {
		t.Fatalf("RED #1815 S-A %s: when the content pass returned (before Ready) the cell of the literal LIST of a type "+
			"nothing else registers is not resident — the warm found the informer it started unsynced and dropped the call",
			arm)
	}
	if e.ListCell() == nil {
		t.Fatalf("#1815 S-A %s: the cell is resident but is a plain entry, not an incremental list cell", arm)
	}
	store := cache.ResolvedCache()
	before := store.Stats()
	got := h.resolve(t, i1815Broad, i1815FooStage())
	after := store.Stats()
	if !i1815Has(got, "team-a/foo-a@7") {
		t.Fatalf("#1815 S-A %s: the customer read was served %v, want team-a/foo-a@7", arm, got)
	}
	if hits, stores := after.HitTotal-before.HitTotal, after.StoreTotal-before.StoreTotal; hits != 1 || stores != 0 {
		t.Fatalf("#1815 S-A %s: the customer read made %d store hit(s) and %d store(s), want 1 and 0 (served from the warm cell)",
			arm, hits, stores)
	}
	h.noDials(t)
}

// (u1) — a needs-extras RESTAction (skipped by the content pass, #1477) with a
// literal LIST of a type nothing registers.
func TestIssue1815_U1_LiteralListOfAnUnregisteredTypeInANeedsExtrasRESTActionIsWarmBeforeReady(t *testing.T) {
	h := newI1815Harness(t)
	i1815FooNotRegistered(t, "(u1)")
	ra := i1815NamedRA("i1815-foos-extras", i1815FooStage(), i1815NeedsExtrasStage())
	if !restactionNeedsRequestExtras(ra, nil) {
		t.Fatalf("(u1) precondition: the RESTAction must need a request extra (#1477)")
	}
	h.i1815ContentPassBoot(t, ra)
	h.bootDialsAreDiscoveryOnly(t)
	h.i1815FooWarmAndServed(t, "(u1)")
}

// (u2) — the literal LIST of a type nothing registers depends on a stage that
// fails (its literal endpointRef names a Secret that does not exist): the full
// resolve stops before it.
func TestIssue1815_U2_LiteralListOfAnUnregisteredTypeAfterAFailingStageIsWarmBeforeReady(t *testing.T) {
	h := newI1815Harness(t)
	i1815FooNotRegistered(t, "(u2)")
	gate := &templates.API{
		Name: "gate", Verb: ptr.To("GET"), Path: "/apis/apiextensions.k8s.io/v1/customresourcedefinitions",
		EndpointRef: &templates.Reference{Name: "i1815-missing-endpoint", Namespace: "default"},
	}
	foos := i1815FooStage()
	foos.DependsOn = &templates.Dependency{Name: "gate"}
	// N-1 (fourth review): the warm's later call of the foos path must find
	// the cell still absent, so the full resolve (which stops at the failing
	// stage) did not fill it and this arm cannot pass without the retry.
	var fooWarms, residentAtRetry atomic.Int64
	orig := warmContentCallFn
	t.Cleanup(func() { warmContentCallFn = orig })
	warmContentCallFn = func(ctx context.Context, path string, headers []string) (restactionsapi.ContentWarmOutcome, schema.GroupVersionResource, error) {
		if path == foos.Path {
			if fooWarms.Add(1) > 1 {
				if _, ok := cache.ResolvedCache().GetNoTouch(i1815FooCellKey()); ok {
					residentAtRetry.Add(1)
				}
			}
		}
		return orig(ctx, path, headers)
	}
	h.i1815ContentPassBootAll(context.Background(), t, i1815NamedRA("i1815-foos-gated", gate, foos))
	if fooWarms.Load() < 2 {
		t.Fatalf("RED #1815 S-A (u2): the warm called the foos path %d time(s); the not-synced call was never retried", fooWarms.Load())
	}
	if residentAtRetry.Load() != 0 {
		t.Fatalf("(u2) precondition: the foos cell was already resident when the warm retried it — the full resolve reached the stage, so this arm would not test the retry")
	}
	h.dialMu.Lock()
	for _, d := range h.dialLog {
		if strings.Contains(d, "/apis/x.example/") {
			h.dialMu.Unlock()
			t.Fatalf("(u2) precondition: the full resolve dialled the foos stage (%s) — it must stop at the failing stage", d)
		}
	}
	h.dialMu.Unlock()
	// The failing stage's endpoint read may reach the apiserver: not judged.
	h.dialMu.Lock()
	h.dialLog = nil
	h.dials.Store(0)
	h.dialMu.Unlock()
	h.i1815FooWarmAndServed(t, "(u2)")
}
