package dispatchers

// memo_old_copy_1928_test.go — #1928: the refresher's memo must not hand an old answer on.
//
// A refresh of a widget begins while a change of the ConfigMap it shows has its number and
// has not reached the object yet. It is built from the old copy, and the memo keeps its
// RESTAction's answer with the beginning of that refresh, which is the change's own number.
// Then the change arrives and the widget is refreshed again, now for good reason. If the
// memo judges the answer by its beginning, that second refresh takes the old one over and
// the widget stays old for good.
//
// Real: the informer and its events, the store, the refresher's pool, its memo and
// resolveAndPopulateL1. The widget itself is handed to the resolve (as in #1319's tests).
// Mutation: judge the memo's entry by its stamp alone → RED.

import (
	"bytes"
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/objects"
	"k8s.io/client-go/rest"
)

func TestMemoOldCopy1928_TheSecondRefreshOfAWidgetIsFresh(t *testing.T) {
	i187RefresherEnv(t)
	cache.ResetRefresherForTest()
	resetRefreshMemoForTest()
	t.Cleanup(resetRefreshMemoForTest)
	e := w1319Setup(t, "/api/v1/namespaces/pub/configmaps/p")
	t.Cleanup(cache.ResetRefresherForTest)
	e.rw.EnsureResourceType(h1WidgetGVR)         // the call would start it
	e.rw.WaitTypesWatchedForTest(t, h1WidgetGVR) // #1787: the held event below must be the ConfigMap's
	e.call(t, e.ctx())
	first, ok := e.cell(t, e.ctx())
	if !ok || !bytes.Contains(first.RawJSON, []byte(old1928)) {
		t.Fatalf("PRECONDITION: the widget is not stored with the old content (stored %v)", ok)
	}

	t.Cleanup(setResolveOnceForTest(func(ctx context.Context, in cache.ResolvedKeyInputs) ([]byte, error) {
		if in.CacheEntryClass == "widgets" {
			return resolveWidgetForRefresh(ctx, objects.Result{GVR: h1WidgetGVR, Unstructured: e.widget.DeepCopy()}, in, c681AuthnNS)
		}
		return resolveOnceProd(ctx, in)
	}))
	refresh := func(ctx context.Context, _ string, in cache.ResolvedKeyInputs) error {
		return resolveAndPopulateL1(ctx, in, &endpoints.Endpoint{ServerURL: e.user.URL, Token: c681A.token()}, &rest.Config{Host: e.user.URL, BearerToken: c681A.token()})
	}
	cache.RegisterRefreshFunc("widgets", refresh)
	cache.RegisterRefreshFunc(cache.CacheEntryClassApistage, refresh)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	cache.StartRefresher(ctx)
	base := cache.RefresherWorkSnapshot()

	// The change gets its number and waits there.
	numbered, goOn := make(chan struct{}), make(chan struct{})
	letItGo := sync.OnceFunc(func() { close(goOn) })
	t.Cleanup(letItGo)
	var once atomic.Bool
	t.Cleanup(cache.SetDepBumpHookForTest(func(stage string) {
		if stage == "after_add" && once.CompareAndSwap(false, true) {
			close(numbered)
			<-goOn
		}
	}))
	marks := cache.Deps().Stats().DirtyMarkTotal
	for try := 0; !once.Load() && try < 5; try++ { // again if the watch was not there yet
		e.update(t, c681CMs, c681CMObj("pub", "p", new1928))
		k547WaitFor(t, 2*time.Second, "the change", once.Load)
	}
	select {
	case <-numbered:
	case <-time.After(time.Second):
		t.Fatal("PRECONDITION: the change never arrived")
	}

	// A refresh for another reason, now.
	key, _, _ := e.widgetKey(e.ctx())
	cache.EnqueueRefresh(key)
	var second *cache.ResolvedEntry
	if !k547WaitFor(t, 20*time.Second, "the first refresh", func() bool {
		second, ok = e.cell(t, e.ctx())
		return ok && second != first
	}) {
		t.Fatal("PRECONDITION: the widget was not refreshed")
	}
	if !bytes.Contains(second.RawJSON, []byte(old1928)) {
		t.Fatalf("PRECONDITION: this refresh was not built from the old copy: %s", s425Trunc(second.RawJSON))
	}

	// The change arrives and marks what depends on it.
	letItGo()
	if !k547WaitFor(t, 10*time.Second, "the marks", func() bool { return cache.Deps().Stats().DirtyMarkTotal > marks }) {
		t.Fatal("PRECONDITION: the change marked nothing")
	}
	if _, err := cache.WaitRefresherQuiescentForTest(base, 20*time.Second); err != nil {
		t.Errorf("RED: the refresher never comes to rest: %v", err)
	}
	if got, ok := e.cell(t, e.ctx()); !ok || bytes.Contains(got.RawJSON, []byte(old1928)) || !bytes.Contains(got.RawJSON, []byte(new1928)) {
		t.Errorf("RED: the change was counted, everything is refreshed, and the widget still shows the old content (stored %v)", ok)
	}
}
