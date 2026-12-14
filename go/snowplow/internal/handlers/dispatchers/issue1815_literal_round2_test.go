// issue1815_literal_round2_test.go — #1815 fourth review: the literal warm's
// second round (the not-synced calls, retried after the full resolves).
//
//	(r1) B1: a type whose LIST fails forever (a 500, not a refusal) costs at
//	     most one Step 7 sync pass, not the phase-1 budget. The seed after the
//	     pass still has budget, and another not-synced type that does sync is
//	     retried and warmed whatever happened to the stuck one.
//	(r2) S1: a literal GET-by-name of a type nothing registers, with discovery
//	     wired and slower than the type's LIST: the type is confirmed before
//	     the retry, so the cell is resident before Ready.
package dispatchers

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	clienttesting "k8s.io/client-go/testing"
)

func i1815BarStage() *templates.API {
	return &templates.API{Name: "bars", Verb: ptr.To("GET"), Path: "/apis/x.example/v1/bars"}
}

func i1815BarCellKey() string {
	return cache.ComputeKey(cache.ResolvedKeyInputs{
		CacheEntryClass: cache.CacheEntryClassApistage,
		Group:           i1815BarGVR.Group, Version: i1815BarGVR.Version, Resource: i1815BarGVR.Resource,
	})
}

// (r1) — B1. The foos LIST answers 500 forever; bars syncs. The pass must end
// within one sync pass (the existing PHASE1_SYNC_PASS_GRACE_SECONDS /
// PHASE1_SYNC_QUIESCENCE_SECONDS, short here), leave the phase-1 ctx most of
// its budget, and still warm bars.
func TestIssue1815_R1_AStuckTypeCostsOneSyncPassNotThePhase1Budget(t *testing.T) {
	const grace = 2 * time.Second
	t.Setenv("PHASE1_SYNC_PASS_GRACE_SECONDS", "2")
	t.Setenv("PHASE1_SYNC_QUIESCENCE_SECONDS", "1")
	h := newI1815Harness(t)
	i1815FooNotRegistered(t, "(r1)")
	h.dyn.PrependReactor("list", i1815FooGVR.Resource, func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewInternalError(fmt.Errorf("conversion webhook unavailable"))
	})
	const budget = 20 * time.Second
	ctx, cancel := context.WithTimeout(context.Background(), budget)
	defer cancel()
	ra := i1815NamedRA("i1815-stuck", i1815FooStage(), i1815BarStage(), i1815NeedsExtrasStage())
	start := time.Now()
	h.i1815ContentPassBootAll(ctx, t, ra)
	took := time.Since(start)
	t.Logf("(r1) the content pass took %s with a type whose LIST fails forever (pass grace %s, phase-1 budget %s)", took, grace, budget)
	if took > grace+3*time.Second {
		t.Fatalf("RED #1815 B1 (r1): the content pass took %s with a type whose LIST fails forever — the second round must "+
			"wait at most one sync pass (%s), not the phase-1 budget", took, grace)
	}
	if ctx.Err() != nil || time.Until(mustDeadline(t, ctx)) < budget/2 {
		t.Fatalf("RED #1815 B1 (r1): after the content pass the phase-1 ctx has %s of %s left (err %v) — the seed would get nothing",
			time.Until(mustDeadline(t, ctx)), budget, ctx.Err())
	}
	e, ok := cache.ResolvedCache().GetNoTouch(i1815BarCellKey())
	if !ok || e == nil || e.ListCell() == nil {
		t.Fatalf("RED #1815 B1 (r1): the bars LIST (its type synced) was not warmed as an incremental cell — the retry of a type "+
			"that synced must not depend on another type that did not (resident %v)", ok)
	}
	if _, ok := cache.ResolvedCache().GetNoTouch(i1815FooCellKey()); ok {
		t.Fatalf("(r1) the foos cell is resident although its LIST never succeeded")
	}
}

func mustDeadline(t *testing.T, ctx context.Context) time.Time {
	t.Helper()
	dl, ok := ctx.Deadline()
	if !ok {
		t.Fatalf("ctx has no deadline")
	}
	return dl
}

// i1815SlowDiscovery is a discovery double that serves x.example/v1 (foos,
// bars) after a delay, as a real discovery read can take longer than a small
// type's LIST. Every other group/version is unknown.
type i1815SlowDiscovery struct{ delay time.Duration }

func (d i1815SlowDiscovery) ServerResourcesForGroupVersion(gv string) (*metav1.APIResourceList, error) {
	time.Sleep(d.delay)
	if gv != i1815FooGVR.Group+"/"+i1815FooGVR.Version {
		return nil, apierrors.NewNotFound(schema.GroupResource{Resource: gv}, "")
	}
	verbs := metav1.Verbs{"get", "list", "watch"}
	return &metav1.APIResourceList{GroupVersion: gv, APIResources: []metav1.APIResource{
		{Name: i1815FooGVR.Resource, Namespaced: true, Kind: "Foo", Verbs: verbs},
		{Name: i1815BarGVR.Resource, Namespaced: true, Kind: "Bar", Verbs: verbs},
	}}, nil
}

// (r2) — S1. The RESTAction (skipped by the content pass: it needs a request
// extra) lists bars, then GETs foos/foo-a by name. Neither type is
// registered. Discovery is wired (servability needs the type confirmed) and
// answers after 1 s. The foos registration finds its group/version in the
// registration gate's memo (bars just fetched it), so its confirmation is the
// asynchronous prime, which lands after foos has synced.
func TestIssue1815_R2_ALiteralGetByNameOfAnUnregisteredTypeIsWarmBeforeReady(t *testing.T) {
	h := newI1815Harness(t)
	i1815FooNotRegistered(t, "(r2)")
	cache.Global().SetDiscoveryClient(i1815SlowDiscovery{delay: time.Second})
	byName := &templates.API{Name: "foo", Verb: ptr.To("GET"), Path: "/apis/x.example/v1/namespaces/team-a/foos/foo-a"}
	h.i1815ContentPassBootAll(context.Background(), t, i1815NamedRA("i1815-foo-by-name", i1815BarStage(), byName, i1815NeedsExtrasStage()))
	key := cache.ComputeKey(cache.ResolvedKeyInputs{
		CacheEntryClass: cache.CacheEntryClassApistage,
		Group:           i1815FooGVR.Group, Version: i1815FooGVR.Version, Resource: i1815FooGVR.Resource,
		Namespace: "team-a", Name: "foo-a",
	})
	if _, ok := cache.ResolvedCache().GetNoTouch(key); !ok {
		t.Fatalf("RED #1815 S1 (r2): when the content pass returned (before Ready) the cell of a literal GET-by-name of a type "+
			"nothing registered is not resident — its retry ran before the type was confirmed (servable=%v)",
			cache.Global().IsServable(i1815FooGVR))
	}
	h.dialMu.Lock()
	h.dialLog = nil
	h.dials.Store(0)
	h.dialMu.Unlock()
	store := cache.ResolvedCache()
	before := store.Stats()
	got := h.resolve(t, i1815Broad, byName)
	after := store.Stats()
	if !i1815Has(got, "team-a/foo-a@7") {
		t.Fatalf("#1815 S1 (r2): the customer read was served %v, want team-a/foo-a@7", got)
	}
	if hits, stores := after.HitTotal-before.HitTotal, after.StoreTotal-before.StoreTotal; hits != 1 || stores != 0 {
		t.Fatalf("#1815 S1 (r2): the customer read made %d store hit(s) and %d store(s), want 1 and 0 (served from the warm cell)", hits, stores)
	}
	h.noDials(t)
}
