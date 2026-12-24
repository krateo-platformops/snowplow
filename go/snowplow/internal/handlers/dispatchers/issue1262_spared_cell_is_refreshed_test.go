//go:build unit

package dispatchers

// issue1262_spared_cell_is_refreshed_test.go — #1262 through the real refresher, dependency
// worker and widget resolve (#1255's world). A refresh that is refused for good evicts the
// page, unless the page is not older than the refresh. Such a page used to be marked "never
// refresh again" all the same, and its next change was skipped. Two ways into that:
//
//	A  the page kept is the OLD one: a refresh begins when the informer already holds the
//	   edit and the dependency worker has not counted it. The worker is held to open that
//	   window. The edit's own refresh must then drop the page.
//	B  the page kept is a NEWER one (the issue's case): while the refused refresh ran, the
//	   edit was taken back and a customer's visit stored a good page. The refresh is held
//	   to open that window. The next change must reach that page.
//	C  the refusals outside the verdict (userAccessFilter, access verdict, Secret): the
//	   same rule, nothing marked; and a resolve whose identity class moved marks nothing.

import (
	"context"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/snowplow/internal/cache"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
)

const n1262Second = "y-second"

// n1262SecondStage makes the page say n1262Second without leaving the cluster.
func n1262SecondStage(e *n1255Env) map[string]any {
	s := k1221TargetStage(e.a)
	s["name"], s["filter"] = "feed", `{value: (.feed.metadata.name + "-second")}`
	return s
}

// n1262Edit writes the RESTAction and does not wait for anybody to see it.
func n1262Edit(t *testing.T, e *n1255Env, stages ...map[string]any) {
	t.Helper()
	ra := k1221RA(stages...)
	ri := e.dyn.Resource(h1RAGVR).Namespace(h1NS)
	cur, err := ri.Get(context.Background(), psRAName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("PRECONDITION: get the RESTAction: %v", err)
	}
	ra.SetResourceVersion(cur.GetResourceVersion())
	if _, err := ri.Update(context.Background(), ra, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("PRECONDITION: edit the RESTAction: %v", err)
	}
}

// n1262Setup is #1255's world with the page stored and the refresher running. seq is the
// event number the page was computed at, and nothing has moved it since. after runs at the
// end of every background resolve, on its context.
func n1262Setup(t *testing.T, after func(context.Context)) (e *n1255Env, key string, seq uint64) {
	t.Helper()
	i187RefresherEnv(t)
	cache.ResetRefresherForTest()
	t.Cleanup(cache.ResetRefresherForTest)
	e = n1255Setup(t)
	t.Cleanup(setResolveOnceForTest(func(ctx context.Context, in cache.ResolvedKeyInputs) ([]byte, error) {
		b, err := resolveOnceProd(ctx, in)
		after(ctx)
		return b, err
	}))
	_, stop := i1126Loop(t, "widgets", &endpoints.Endpoint{ServerURL: e.saURL, Token: "tok-" + psAlice}, &rest.Config{Host: e.saURL})
	t.Cleanup(stop)
	// The first visit may start informers, whose own events move the number.
	for end := time.Now().Add(30 * time.Second); ; e.store.DeleteForTest(key) {
		seq = cache.DepEventSeqForTest()
		key = e.warm(t)
		time.Sleep(200 * time.Millisecond)
		if cache.DepEventSeqForTest() == seq && e.store.Has(key) {
			return e, key, seq
		}
		if time.Now().After(end) {
			t.Fatal("PRECONDITION: the world never came to rest")
		}
	}
}

func n1262Refused(t *testing.T, before uint64) {
	t.Helper()
	i1126WaitFor(t, 20*time.Second, "the refresh to be refused", func() bool {
		return cache.ExternalSkippedPut() > before && cache.RefresherWorkSnapshot().Outstanding == 0
	})
}

func (e *n1255Env) title(t *testing.T, key string) string {
	t.Helper()
	c, ok := e.store.GetNoTouch(key)
	if !ok {
		return ""
	}
	return n1255Title(t, c.Raw())
}

func TestIssue1262_A_TheEditThatWasNotCountedYetStillDropsTheOldPage(t *testing.T) {
	e, key, seq := n1262Setup(t, func(context.Context) {})
	taken, goOn := make(chan struct{}), make(chan struct{})
	once, release := sync.OnceFunc(func() { close(taken) }), sync.OnceFunc(func() { close(goOn) })
	t.Cleanup(cache.SetDepWorkerTakenHookForTest(func(gvr schema.GroupVersionResource, _, name string) {
		if gvr == h1RAGVR && name == psRAName {
			once()
			<-goOn
		}
	}))
	t.Cleanup(release) // before the watcher and the worker are stopped

	n1262Edit(t, e, k1221TargetStage(e.a), k1221FeedStage())
	select {
	case <-taken: // the informer holds the edit; the worker has it and has not counted it
	case <-time.After(20 * time.Second):
		t.Fatal("PRECONDITION: the edit never reached the dependency worker")
	}
	resetRefreshMemoForTest() // else an answer computed for another page before the edit could be used again
	refused := cache.ExternalSkippedPut()
	cache.EnqueueRefresh(key) // any other reason to refresh the page
	n1262Refused(t, refused)
	if now := cache.DepEventSeqForTest(); now != seq || e.title(t, key) != n1255PreEdit || e.wire.named.Load() == 0 {
		t.Fatalf("PRECONDITION: the refresh must have read the edit and kept the old page with no event counted "+
			"(number %d after %d, page %q, endpoint calls %d)", now, seq, e.title(t, key), e.wire.named.Load())
	}

	release()
	for end := time.Now().Add(20 * time.Second); e.store.Has(key); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			why, marked := cache.RefreshSuppressedReason(key)
			t.Fatalf("RED #1262: the edit was counted 20 s ago and the page from before it is still stored (never to be refreshed=%v %s)", marked, why)
		}
	}
	rec := e.serve(e.aliceCtx)
	if got := n1255Title(t, rec.Body.Bytes()); rec.Code != http.StatusOK || got != k1221Value {
		t.Fatalf("RED #1262: the next visit shows %q (code %d), want %q", got, rec.Code, k1221Value)
	}
}

func TestIssue1262_B_ANewerPageStoredMeanwhileIsRefreshedByItsNextChange(t *testing.T) {
	refused, goOn := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(goOn) })
	var first atomic.Bool
	e, key, _ := n1262Setup(t, func(ctx context.Context) {
		if cache.ExternalTouchedSinkFromContext(ctx).Count() > 0 && first.CompareAndSwap(false, true) {
			close(refused) // it has read the edit: its answer cannot be stored
			<-goOn
		}
	})
	t.Cleanup(release) // before the refresher is stopped

	n1262Edit(t, e, k1221TargetStage(e.a), k1221FeedStage())
	select {
	case <-refused:
	case <-time.After(20 * time.Second):
		t.Fatal("PRECONDITION: the edit never caused a refresh")
	}
	// The edit is taken back, and a visit stores the page as it is now. (It had left the
	// store: a stored page would have answered the visit.)
	seq := cache.DepEventSeqForTest()
	n1262Edit(t, e, k1221TargetStage(e.a))
	i1126WaitFor(t, 20*time.Second, "the edit to be taken back", func() bool {
		return cache.ContentCoordinateMovedSince(h1RAGVR, h1NS, psRAName, seq)
	})
	e.store.DeleteForTest(key)
	e.warm(t)
	newer, _ := e.store.GetNoTouch(key)
	skipped := cache.ExternalSkippedPut()
	release()
	n1262Refused(t, skipped)
	if e.title(t, key) != n1255PreEdit || newer == nil {
		t.Fatalf("PRECONDITION: the newer page must stay: %q", e.title(t, key))
	}

	n1262Edit(t, e, k1221TargetStage(e.a), n1262SecondStage(e))
	for end := time.Now().Add(20 * time.Second); e.title(t, key) != n1262Second; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			why, marked := cache.RefreshSuppressedReason(key)
			t.Fatalf("RED #1262: 20 s after a change the stored page shows %q, want %q (never to be refreshed=%v %s)",
				e.title(t, key), n1262Second, marked, why)
		}
	}
}

func TestIssue1262_C_NoOtherRefusalLeavesAMark(t *testing.T) {
	for _, tc := range []struct {
		name  string
		class string // "": the page's own
		bump  func(context.Context)
	}{
		{"external touch", "", func(ctx context.Context) { cache.ExternalTouchedSinkFromContext(ctx).Bump() }},
		{"userAccessFilter", cache.CacheEntryClassWidgetContent, func(ctx context.Context) { cache.UAFTouchedSinkFromContext(ctx).Bump() }},
		{"access verdict", cache.CacheEntryClassWidgetContent, func(ctx context.Context) { cache.AccessTouchedSinkFromContext(ctx).Bump() }},
		{"sensitive read", "", func(ctx context.Context) { cache.SensitiveTouchedSinkFromContext(ctx).Bump() }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cache.ResetRefresherForTest()
			t.Cleanup(cache.ResetRefresherForTest)
			e := n1255Setup(t)
			page, _ := e.store.GetNoTouch(e.warm(t))
			in := *page.Inputs
			if tc.class != "" {
				in.CacheEntryClass = tc.class
			}
			key := cache.ComputeKey(in)
			var changes bool
			t.Cleanup(setResolveOnceForTest(func(ctx context.Context, _ cache.ResolvedKeyInputs) ([]byte, error) {
				tc.bump(ctx)
				if !changes { // a writer that began after this resolve stores a newer body
					later := cache.WithL1KeyContext(context.Background(), key)
					e.store.PutResolvedIfGen(later, fixtureStoreVerdict, key, &cache.ResolvedEntry{RawJSON: []byte(`{"newer":true}`), Inputs: &in}, e.store.CaptureGen(key))
				}
				return []byte(`{}`), nil
			}))
			refresh := func() {
				t.Helper()
				ep := &endpoints.Endpoint{ServerURL: e.saURL, Token: "tok-" + psAlice}
				if err := resolveAndPopulateL1(context.Background(), in, ep, &rest.Config{Host: e.saURL}); err != nil {
					t.Fatalf("PRECONDITION: the refresh must run to its end: %v", err)
				}
			}
			refresh()
			if c, ok := e.store.GetNoTouch(key); !ok || string(c.Raw()) != `{"newer":true}` {
				t.Fatalf("PRECONDITION: the newer body must stay (resident=%v)", ok)
			}
			if why, marked := cache.RefreshSuppressedReason(key); marked {
				t.Errorf("RED #1262: the newer body is marked never to be refreshed (%s)", why)
			}
			changes = true
			cache.BumpCoordinateForTest(h1RAGVR, h1NS, psRAName)
			refresh()
			if e.store.Has(key) {
				t.Error("CONTROL: the same refusal after a change must evict the body")
			}
		})
	}
	t.Run("the identity class moved", func(t *testing.T) {
		cache.ResetRefresherForTest()
		t.Cleanup(cache.ResetRefresherForTest)
		e := n1255Setup(t)
		key := e.warm(t)
		page, _ := e.store.GetNoTouch(key)
		moved := *page.Inputs
		moved.SubjectBindingSet = "binding-set-before-a-grant"
		cache.BumpCoordinateForTest(h1RAGVR, h1NS, psRAName)
		ctx, sink := cache.WithExternalTouchedSink(cache.WithL1KeyContext(e.aliceCtx, key))
		ctx, _ = cache.WithStageErrorSink(ctx)
		ctx, _ = cache.WithPerIdentityForbiddenSink(ctx)
		sink.Bump()
		v := cache.PutGateVerdict(cache.PutGateSinksFromContext(ctx), "widgets")
		if evicted, marked := declineRefresh(ctx, e.store, &moved, v, key); evicted || marked || !e.store.Has(key) {
			t.Errorf("RED #1262: a resolve of another class evicted=%v marked=%v", evicted, marked)
		}
		if _, marked := cache.RefreshSuppressedReason(key); marked {
			t.Error("RED #1262: a resolve of another class left a mark")
		}
		if evicted, _ := declineRefresh(ctx, e.store, page.Inputs, v, key); !evicted {
			t.Error("CONTROL: the same refusal in the page's own class must evict it")
		}
	})
}
