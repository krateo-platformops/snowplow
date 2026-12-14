// issue1815_literal_round3_test.go — #1815 fifth review: the literal warm's
// second round (continued).
//
//	(r3) S-a: a discovery read that hangs does not extend the second round
//	     past its pass, and the other types are still retried.
//	(r4) S-b: a literal GET of a type whose registration is refused (a
//	     version its CRD retired, #807) is not servable: no wait, no WARN.
//	(r5) S-c: a type registered after the Step 7 barrier's last pass and
//	     still syncing when the warm reads it is waited on, and warmed.
package dispatchers

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	restactionsapi "github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	clienttesting "k8s.io/client-go/testing"
)

// i1815LiteralLines captures the content.prewarm.literal_stages records.
type i1815LiteralLines struct {
	mu   sync.Mutex
	recs []slog.Record
}

func (c *i1815LiteralLines) Enabled(context.Context, slog.Level) bool { return true }
func (c *i1815LiteralLines) Handle(_ context.Context, r slog.Record) error {
	if r.Message == "content.prewarm.literal_stages" {
		c.mu.Lock()
		c.recs = append(c.recs, r.Clone())
		c.mu.Unlock()
	}
	return nil
}
func (c *i1815LiteralLines) WithAttrs([]slog.Attr) slog.Handler { return c }
func (c *i1815LiteralLines) WithGroup(string) slog.Handler      { return c }

func captureI1815LiteralLines(t *testing.T) *i1815LiteralLines {
	t.Helper()
	c := &i1815LiteralLines{}
	orig := slog.Default()
	slog.SetDefault(slog.New(c))
	t.Cleanup(func() { slog.SetDefault(orig) })
	return c
}

// only returns the one literal_stages record and its int attributes.
func (c *i1815LiteralLines) only(t *testing.T) (slog.Level, map[string]int64) {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.recs) != 1 {
		t.Fatalf("want exactly one content.prewarm.literal_stages line, got %d", len(c.recs))
	}
	attrs := map[string]int64{}
	c.recs[0].Attrs(func(a slog.Attr) bool {
		switch a.Value.Kind() {
		case slog.KindInt64:
			attrs[a.Key] = a.Value.Int64()
		case slog.KindBool:
			if a.Value.Bool() {
				attrs[a.Key] = 1
			} else {
				attrs[a.Key] = 0
			}
		}
		return true
	})
	return c.recs[0].Level, attrs
}

// i1815Discovery is a discovery double. A group/version in hang never
// answers until release is closed. A group/version in firstHangs has its
// FIRST read never answer until release (the registration's asynchronous
// confirm-prime is that first read when the registration gate is off), and
// every later read answered at once. Any other known group/version answers
// at once.
type i1815Discovery struct {
	release    chan struct{}
	hang       map[string]bool
	firstHangs map[string]bool
	mu         sync.Mutex
	reads      map[string]int
}

func newI1815Discovery(release chan struct{}, hang, firstHangs []string) *i1815Discovery {
	d := &i1815Discovery{release: release, hang: map[string]bool{}, firstHangs: map[string]bool{}, reads: map[string]int{}}
	for _, gv := range hang {
		d.hang[gv] = true
	}
	for _, gv := range firstHangs {
		d.firstHangs[gv] = true
	}
	return d
}

func (d *i1815Discovery) ServerResourcesForGroupVersion(gv string) (*metav1.APIResourceList, error) {
	d.mu.Lock()
	d.reads[gv]++
	n := d.reads[gv]
	d.mu.Unlock()
	if d.hang[gv] || (d.firstHangs[gv] && n == 1) {
		<-d.release
	}
	verbs := metav1.Verbs{"get", "list", "watch"}
	switch gv {
	case i1815ZedGVR.Group + "/" + i1815ZedGVR.Version:
		return &metav1.APIResourceList{GroupVersion: gv, APIResources: []metav1.APIResource{
			{Name: i1815ZedGVR.Resource, Namespaced: true, Kind: "Zed", Verbs: verbs},
		}}, nil
	case i1815FooGVR.Group + "/" + i1815FooGVR.Version:
		return &metav1.APIResourceList{GroupVersion: gv, APIResources: []metav1.APIResource{
			{Name: i1815FooGVR.Resource, Namespaced: true, Kind: "Foo", Verbs: verbs},
			{Name: i1815BarGVR.Resource, Namespaced: true, Kind: "Bar", Verbs: verbs},
		}}, nil
	}
	return nil, apierrors.NewNotFound(schema.GroupResource{Resource: gv}, "")
}

// readsOf is how many discovery reads gv has had.
func (d *i1815Discovery) readsOf(gv string) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.reads[gv]
}

const (
	i1815XGV = "x.example/v1"
	i1815YGV = "y.example/v1"
)

func i1815ByNameKey(gvr schema.GroupVersionResource, ns, name string) string {
	return cache.ComputeKey(cache.ResolvedKeyInputs{
		CacheEntryClass: cache.CacheEntryClassApistage,
		Group:           gvr.Group, Version: gvr.Version, Resource: gvr.Resource,
		Namespace: ns, Name: name,
	})
}

// (r3) — S-a + N-3. Discovery hangs on x.example/v1. On y.example/v1 its
// first read (the registration's confirm-prime) never answers and later reads
// answer at once, so only round 2's confirm can confirm zeds. The RESTAction
// (needs extras) GETs foos/foo-a and zeds/zed-a by name; neither type is
// registered. The registration gate's own discovery read is switched off
// through its existing setting, so round 1 does not reach a hanging read
// (#1824). Round 2 must still end within its pass, and zeds must be confirmed
// by round 2 although x.example/v1 hangs, then retried and warmed.
func TestIssue1815_R3_AHangingDiscoveryDoesNotExtendTheSecondRound(t *testing.T) {
	const grace = 2 * time.Second
	t.Setenv("PHASE1_SYNC_PASS_GRACE_SECONDS", "2")
	t.Setenv("PHASE1_SYNC_QUIESCENCE_SECONDS", "1")
	t.Setenv("SKIP_UNSERVED_GROUP_INFORMERS", "false")
	lines := captureI1815LiteralLines(t)
	h := newI1815Harness(t)
	release := make(chan struct{})
	var once sync.Once
	t.Cleanup(func() { once.Do(func() { close(release) }) }) // before the harness's own cleanups
	disco := newI1815Discovery(release, []string{i1815XGV}, []string{i1815YGV})
	cache.Global().SetDiscoveryClient(disco)
	foo := &templates.API{Name: "foo", Verb: ptr.To("GET"), Path: "/apis/x.example/v1/namespaces/team-a/foos/foo-a"}
	zed := &templates.API{Name: "zed", Verb: ptr.To("GET"), Path: "/apis/y.example/v1/namespaces/team-a/zeds/zed-a"}
	ra := i1815NamedRA("i1815-hang", foo, zed, i1815NeedsExtrasStage())
	done := make(chan struct{})
	start := time.Now()
	go func() {
		defer close(done)
		h.i1815ContentPassBootAll(context.Background(), t, ra)
	}()
	select {
	case <-done:
	case <-time.After(grace + 5*time.Second):
		once.Do(func() { close(release) })
		<-done
		t.Fatalf("RED #1815 S-a (r3): the content pass did not return within %s with a discovery read that hangs — "+
			"the second round's confirm must be bounded by its pass (it returned only after the hang was released, at %s)",
			grace+5*time.Second, time.Since(start))
	}
	took := time.Since(start)
	t.Logf("(r3) the content pass took %s with a hanging discovery read (pass grace %s)", took, grace)
	if took > grace+3*time.Second {
		t.Fatalf("RED #1815 S-a (r3): the content pass took %s, want within one pass (%s) + 3s", took, grace)
	}
	if _, ok := cache.ResolvedCache().GetNoTouch(i1815ByNameKey(i1815ZedGVR, "team-a", "zed-a")); !ok {
		t.Fatalf("RED #1815 S-a/N-3 (r3): the zeds GET (its type synced; only round 2 can confirm it) was not warmed — "+
			"another group/version's hanging discovery read must not hold up its confirm or its retry (servable=%v)",
			cache.Global().IsServable(i1815ZedGVR))
	}
	// The double's first y.example/v1 read is the registration's prime (it
	// hangs); round 2's is a later one. Fewer than 2 means the arm's premise
	// did not hold, not that the code is wrong.
	if n := disco.readsOf(i1815YGV); n < 2 {
		t.Fatalf("(r3) premise: %d y.example/v1 discovery read(s), want >= 2 (the prime, then round 2)", n)
	}
	level, a := lines.only(t)
	if a["confirm_late"] != 1 || level != slog.LevelWarn {
		t.Fatalf("(r3) want confirm_late=1 (the foos read hangs) at WARN; got %v at %s", a, level)
	}
}

// (r4) — S-b. foos is a version its CRD retired (#807): its registration is
// refused. The literal GET of it is not servable: counted not_servable, not
// waited on, and the line stays at Info.
func TestIssue1815_R4_ALiteralCallOfARefusedTypeIsNotServableAndNoWarn(t *testing.T) {
	lines := captureI1815LiteralLines(t)
	h := newI1815Harness(t)
	cache.Global().RetireUnservedVersionForTest(i1815FooGVR)
	foo := &templates.API{Name: "foo", Verb: ptr.To("GET"), Path: "/apis/x.example/v1/namespaces/team-a/foos/foo-a"}
	h.i1815ContentPassBoot(t, i1815NamedRA("i1815-retired", foo, i1815NeedsExtrasStage()))
	level, a := lines.only(t)
	t.Logf("(r4) level %s, counts %v", level, a)
	if a["not_synced"] != 0 || a["not_servable"] != 1 {
		t.Fatalf("RED #1815 S-b (r4): a literal call of a type whose registration was refused counted not_synced=%d "+
			"not_servable=%d, want 0 and 1 — it has no informer and can never sync", a["not_synced"], a["not_servable"])
	}
	if level != slog.LevelInfo {
		t.Fatalf("RED #1815 S-b (r4): content.prewarm.literal_stages logged at %s for a refused type, want INFO "+
			"(a healthy boot must not WARN)", level)
	}
	if a["waited_types"] != 0 || a["dropped"] != 0 {
		t.Fatalf("(r4) the second round waited on %d type(s) and dropped %d call(s), want 0 and 0", a["waited_types"], a["dropped"])
	}
}

// (r5) — S-c. The Step 7 barrier runs, then bars is registered with a LIST
// held until the warm's first round has read bars (event-ordered, no timing),
// then released: bars is not in the set the barrier waited on, so the second
// round waits on it (waited_types=1, unsynced_types=0) and warms it.
func TestIssue1815_R5_ATypeRegisteredAfterTheBarrierIsWaitedOn(t *testing.T) {
	lines := captureI1815LiteralLines(t)
	h := newI1815Harness(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := cache.Global().WaitAllInformersSynced(ctx); err != nil {
		t.Fatalf("setup: the Step 7 barrier: %v", err)
	}
	listHeld := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(listHeld) }) }
	t.Cleanup(release)
	h.dyn.PrependReactor("list", i1815BarGVR.Resource, func(clienttesting.Action) (bool, runtime.Object, error) {
		<-listHeld
		return false, nil, nil // then the fake's own LIST answers
	})
	cache.Global().EnsureResourceType(i1815BarGVR)
	orig := warmContentCallFn
	t.Cleanup(func() { warmContentCallFn = orig })
	var firstRead atomic.Int64
	warmContentCallFn = func(ctx context.Context, path string, headers []string) (restactionsapi.ContentWarmOutcome, schema.GroupVersionResource, error) {
		out, gvr, err := orig(ctx, path, headers)
		if path == i1815BarStage().Path && firstRead.Add(1) == 1 {
			if out != restactionsapi.ContentNotSynced {
				t.Errorf("setup: the warm's first read of bars was %s, want not_synced (its LIST is held)", out)
			}
			release() // bars syncs from here on: only a wait in round 2 sees it
		}
		return out, gvr, err
	}
	h.i1815ContentPassBootAll(ctx, t, i1815NamedRA("i1815-late", i1815BarStage(), i1815NeedsExtrasStage()))
	e, ok := cache.ResolvedCache().GetNoTouch(i1815BarCellKey())
	if !ok || e == nil || e.ListCell() == nil {
		t.Fatalf("RED #1815 S-c (r5): a type registered after the Step 7 barrier's last pass, still syncing when the warm "+
			"read it, was not waited on: its literal LIST is not resident as an incremental cell (resident %v)", ok)
	}
	// SF-1 (seventh review): the cell alone does not prove the wait — the held
	// LIST is released in round 1, so bars may sync before round 2. The line
	// says what round 2 did, with no timing: it waited on bars, and bars was
	// synced when it stopped.
	_, a := lines.only(t)
	if a["waited_types"] != 1 || a["unsynced_types"] != 0 {
		t.Fatalf("RED #1815 S-c (r5): round 2 waited on %d type(s) with %d left unsynced, want 1 and 0 — bars, registered "+
			"after the barrier, must be waited on (%v)", a["waited_types"], a["unsynced_types"], a)
	}
}

// (r6) — SF-1. The foos LIST fails for the whole pass; zeds (read by name)
// syncs at once but its registration's confirm never answers (the first
// y.example/v1 read hangs). The wait uses the whole pass, so the confirms get
// no time after it: confirm_budget_ms is 0. zeds was confirmed during the
// wait, as soon as it synced, so it is warmed and confirm_late is false.
func TestIssue1815_R6_AStuckTypeLeavesNoConfirmBudgetAndTheLogSaysSo(t *testing.T) {
	t.Setenv("PHASE1_SYNC_PASS_GRACE_SECONDS", "2")
	t.Setenv("PHASE1_SYNC_QUIESCENCE_SECONDS", "1")
	t.Setenv("SKIP_UNSERVED_GROUP_INFORMERS", "false")
	lines := captureI1815LiteralLines(t)
	h := newI1815Harness(t)
	release := make(chan struct{})
	var once sync.Once
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	disco := newI1815Discovery(release, nil, []string{i1815YGV})
	cache.Global().SetDiscoveryClient(disco)
	h.dyn.PrependReactor("list", i1815FooGVR.Resource, func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewInternalError(fmt.Errorf("aggregated API unavailable"))
	})
	zed := &templates.API{Name: "zed", Verb: ptr.To("GET"), Path: "/apis/y.example/v1/namespaces/team-a/zeds/zed-a"}
	h.i1815ContentPassBoot(t, i1815NamedRA("i1815-budget", i1815FooStage(), zed, i1815NeedsExtrasStage()))
	level, a := lines.only(t)
	t.Logf("(r6) level %s, counts %v", level, a)
	budget, has := a["confirm_budget_ms"]
	if !has {
		t.Fatalf("RED #1815 SF-1 (r6): the line has no confirm_budget_ms — a confirm_late cannot be told apart from " +
			"\"no time was left\"")
	}
	if budget != 0 {
		t.Fatalf("(r6) confirm_budget_ms = %d, want 0: foos used the whole pass", budget)
	}
	if _, ok := cache.ResolvedCache().GetNoTouch(i1815ByNameKey(i1815ZedGVR, "team-a", "zed-a")); !ok {
		t.Fatalf("RED #1815 SF-1 (r6): zeds synced at once but was not warmed — its confirm must not wait for a type "+
			"that uses the whole pass (servable=%v)", cache.Global().IsServable(i1815ZedGVR))
	}
	if a["confirm_late"] != 0 || a["dropped"] != 1 || level != slog.LevelWarn {
		t.Fatalf("(r6) want confirm_late=0, dropped=1 (foos), WARN; got %v at %s", a, level)
	}
	if n := disco.readsOf(i1815YGV); n < 2 {
		t.Fatalf("(r6) premise: %d y.example/v1 discovery read(s), want >= 2 (the prime, then round 2)", n)
	}
}
