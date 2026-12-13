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
	"log/slog"
	"sync"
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
		if a.Value.Kind() == slog.KindInt64 {
			attrs[a.Key] = a.Value.Int64()
		}
		return true
	})
	return c.recs[0].Level, attrs
}

// i1815HangingDiscovery serves y.example/v1 at once and hangs on x.example/v1
// until release is closed.
type i1815HangingDiscovery struct{ release chan struct{} }

func (d i1815HangingDiscovery) ServerResourcesForGroupVersion(gv string) (*metav1.APIResourceList, error) {
	verbs := metav1.Verbs{"get", "list", "watch"}
	switch gv {
	case i1815ZedGVR.Group + "/" + i1815ZedGVR.Version:
		return &metav1.APIResourceList{GroupVersion: gv, APIResources: []metav1.APIResource{
			{Name: i1815ZedGVR.Resource, Namespaced: true, Kind: "Zed", Verbs: verbs},
		}}, nil
	case i1815FooGVR.Group + "/" + i1815FooGVR.Version:
		<-d.release
		return &metav1.APIResourceList{GroupVersion: gv, APIResources: []metav1.APIResource{
			{Name: i1815FooGVR.Resource, Namespaced: true, Kind: "Foo", Verbs: verbs},
		}}, nil
	}
	return nil, apierrors.NewNotFound(schema.GroupResource{Resource: gv}, "")
}

func i1815ByNameKey(gvr schema.GroupVersionResource, ns, name string) string {
	return cache.ComputeKey(cache.ResolvedKeyInputs{
		CacheEntryClass: cache.CacheEntryClassApistage,
		Group:           gvr.Group, Version: gvr.Version, Resource: gvr.Resource,
		Namespace: ns, Name: name,
	})
}

// (r3) — S-a. Discovery hangs on x.example/v1 and answers y.example/v1. The
// RESTAction (needs extras) GETs foos/foo-a and zeds/zed-a by name; neither
// type is registered. The registration gate's own discovery read is switched
// off through its existing setting, so round 1 does not reach the hanging
// read; the batch confirm of round 2 does. Round 2 must still end within its
// pass, and zeds (confirmed) must still be retried and warmed.
func TestIssue1815_R3_AHangingDiscoveryDoesNotExtendTheSecondRound(t *testing.T) {
	const grace = 2 * time.Second
	t.Setenv("PHASE1_SYNC_PASS_GRACE_SECONDS", "2")
	t.Setenv("PHASE1_SYNC_QUIESCENCE_SECONDS", "1")
	t.Setenv("SKIP_UNSERVED_GROUP_INFORMERS", "false")
	h := newI1815Harness(t)
	release := make(chan struct{})
	var once sync.Once
	t.Cleanup(func() { once.Do(func() { close(release) }) }) // before the harness's own cleanups
	cache.Global().SetDiscoveryClient(i1815HangingDiscovery{release: release})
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
		t.Fatalf("RED #1815 S-a (r3): the zeds GET (its type synced and confirmed) was not warmed — another type's hanging " +
			"discovery must not stop its retry")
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

// (r5) — S-c. The Step 7 barrier runs, then bars is registered (its LIST
// answers after 1 s), then the warm reads it: bars is not in the set the
// barrier waited on, so the second round waits on it and warms it.
func TestIssue1815_R5_ATypeRegisteredAfterTheBarrierIsWaitedOn(t *testing.T) {
	h := newI1815Harness(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := cache.Global().WaitAllInformersSynced(ctx); err != nil {
		t.Fatalf("setup: the Step 7 barrier: %v", err)
	}
	h.dyn.PrependReactor("list", i1815BarGVR.Resource, func(clienttesting.Action) (bool, runtime.Object, error) {
		time.Sleep(time.Second)
		return false, nil, nil // then the fake's own LIST answers
	})
	cache.Global().EnsureResourceType(i1815BarGVR)
	if cache.Global().IsSynced(i1815BarGVR) {
		t.Fatalf("setup: bars synced before the warm; the arm needs it still syncing")
	}
	h.i1815ContentPassBootAll(ctx, t, i1815NamedRA("i1815-late", i1815BarStage(), i1815NeedsExtrasStage()))
	e, ok := cache.ResolvedCache().GetNoTouch(i1815BarCellKey())
	if !ok || e == nil || e.ListCell() == nil {
		t.Fatalf("RED #1815 S-c (r5): a type registered after the Step 7 barrier's last pass, still syncing when the warm "+
			"read it, was not waited on: its literal LIST is not resident as an incremental cell (resident %v)", ok)
	}
}
