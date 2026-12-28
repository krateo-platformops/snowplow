package dispatchers

// stored_result_of_a_list_refresher_test.go — widgets whose page is cut from a stored full
// list, refreshed by the real refresher with its own memo. They end with the new content and
// nothing left to refresh, in the exact order that needs the memo to look at the list:
//
//	1. the object changes: the full list and the widgets are marked;
//	2. the widgets are refreshed first, from the list as it was, and the memo keeps that cut
//	   with a date after the change;
//	3. the list is refreshed, and marks the widgets, which hold another version of it.
//
// It needs the verdict "a page may be cut from this list" to outlive step 1. A mark deletes
// a verdict that is 60 s old or more, a little later; a younger one stays, as here, and an
// older one can still be there when the widget is quicker than that deletion.
//
// The second way there is the list leaving the store, with no change of an object at all.
//
// Real: the informer and its events, the store, the refresher's pool, its memo and
// resolveAndPopulateL1. The widgets are handed to the resolve (as in #1319's tests), and the
// list's refresh waits for theirs, which makes the order certain.

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/objects"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets/apiref"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/rest"
)

// storedListFilter is the usual shape of a RESTAction that pages: one list, cut by .slice.
const storedListFilter = `(.slice.offset // 0) as $o
| ((.cms.items // []) | sort_by(.metadata.name)) as $all
| (.slice.perPage // ($all | length)) as $n
| {rows: [ $all[$o:($o + $n)][] | {name: .metadata.name, v: .data.v} ]}`

type storedListEnv struct {
	*w1319Env
	names   []string
	listKey string

	// Once armed, the list's refresh waits until every widget was refreshed.
	armed    atomic.Bool
	mu       sync.Mutex // one widget at a time: the second one finds the first one's cut
	fromOld  map[string]bool
	allFirst chan struct{}

	insteadOnce atomic.Pointer[func()] // done once in place of the refresh of the list, after the widgets'
}

func (e *storedListEnv) widgetNamed(name string) *unstructured.Unstructured {
	w := e.widget.DeepCopy()
	w.SetName(name)
	return w
}

func (e *storedListEnv) keyOf(name string) string {
	ctx := e.ctx()
	key, _, _ := dispatchCacheLookupKey(ctx, "widgets", h1WidgetGVR.Group, h1WidgetGVR.Version, h1WidgetGVR.Resource,
		h1NS, name, 2, 1, effectiveKeyExtras(ctx, e.widgetNamed(name).Object, nil))
	return key
}

func (e *storedListEnv) holds(name, v string) bool {
	got, ok := cache.ResolvedCache().GetNoTouch(e.keyOf(name))
	return ok && bytes.Contains(got.RawJSON, []byte(v))
}

func newStoredListEnv(t *testing.T, names ...string) *storedListEnv {
	t.Helper()
	i187RefresherEnv(t)
	t.Setenv("RESOLVED_CACHE_REFRESHER_PARALLELISM", "4") // the list waits in one, the widgets run in others
	cache.ResetRefresherForTest()
	resetRefreshMemoForTest()
	t.Cleanup(resetRefreshMemoForTest)
	e := &storedListEnv{names: names, fromOld: map[string]bool{}, allFirst: make(chan struct{}),
		w1319Env: w1319SetupRA(t, ra1902(c681RA, map[string]any{"filter": storedListFilter,
			"api": []any{map[string]any{"name": "cms", "path": "/api/v1/namespaces/pub/configmaps"}}}))}
	t.Cleanup(cache.ResetRefresherForTest)
	e.widget = h1WidgetUnstructured(map[string]any{
		"apiRef": map[string]any{"name": c681RA, "namespace": h1NS, "resource": h1RAGVR.Resource,
			"apiVersion": h1RAGVR.Group + "/" + h1RAGVR.Version},
		"widgetDataTemplate": []any{map[string]any{"forPath": "rows", "expression": "${ .rows }"}},
	})
	t.Cleanup(setFetchObjectForTest(func(r *http.Request) objects.Result {
		return objects.Result{GVR: h1WidgetGVR, Unstructured: e.widgetNamed(r.URL.Query().Get("name"))}
	}))
	e.rw.EnsureResourceType(h1WidgetGVR) // the call would start it
	e.rw.WaitTypesWatchedForTest(t, h1WidgetGVR)
	in, ok := apiref.SeedFullListRAKeyInputsForTest(e.ctx(), h1RAGVR, h1NS, c681RA, nil)
	if !ok {
		t.Fatal("SETUP: no key for the full list")
	}
	e.listKey = cache.ComputeKey(in)

	// Each widget is opened once: the first decides that the list can be cut and stores it.
	for _, n := range names {
		rec := httptest.NewRecorder()
		h := &widgetsHandler{authnNS: c681AuthnNS, saRC: &rest.Config{Host: e.user.URL}}
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/call?perPage=2&page=1&name="+n, nil).WithContext(e.ctx()))
		if rec.Code != http.StatusOK || !e.holds(n, old1928) {
			t.Fatalf("SETUP: %s is not stored with the old content: status %d, body %s", n, rec.Code, s425Trunc(rec.Body.Bytes()))
		}
	}
	if !cache.ResolvedCache().Has(e.listKey) {
		t.Fatal("SETUP: the full list is not stored, so nothing is cut from it")
	}

	t.Cleanup(setResolveOnceForTest(func(ctx context.Context, in cache.ResolvedKeyInputs) ([]byte, error) {
		if in.CacheEntryClass == "widgets" {
			return resolveWidgetForRefresh(ctx, objects.Result{GVR: h1WidgetGVR, Unstructured: e.widgetNamed(in.Name)}, in, c681AuthnNS)
		}
		return resolveOnceProd(ctx, in)
	}))
	refresh := func(ctx context.Context, _ string, in cache.ResolvedKeyInputs) error {
		return resolveAndPopulateL1(ctx, in, &endpoints.Endpoint{ServerURL: e.user.URL, Token: c681A.token()}, &rest.Config{Host: e.user.URL, BearerToken: c681A.token()})
	}
	cache.RegisterRefreshFunc(cache.CacheEntryClassApistage, refresh)
	cache.RegisterRefreshFunc("widgets", func(ctx context.Context, key string, in cache.ResolvedKeyInputs) error {
		e.mu.Lock()
		defer e.mu.Unlock()
		err := refresh(ctx, key, in)
		if _, seen := e.fromOld[in.Name]; e.armed.Load() && !seen {
			e.fromOld[in.Name] = e.holds(in.Name, old1928)
			if len(e.fromOld) == len(e.names) {
				close(e.allFirst)
			}
		}
		return err
	})
	cache.RegisterRefreshFunc(cache.CacheEntryClassRAFullList, func(ctx context.Context, key string, in cache.ResolvedKeyInputs) error {
		if e.armed.Load() {
			select {
			case <-e.allFirst:
			case <-time.After(20 * time.Second): // the test says so
			case <-ctx.Done():
			}
		}
		if instead := e.insteadOnce.Swap(nil); instead != nil {
			(*instead)()
			return nil
		}
		return refresh(ctx, key, in)
	})
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	cache.StartRefresher(ctx)
	return e
}

// refreshedInOrder makes the change and holds the exact order of the file comment.
func (e *storedListEnv) refreshedInOrder(t *testing.T) {
	t.Helper()
	base := cache.RefresherWorkSnapshot()
	e.armed.Store(true)
	e.update(t, c681CMs, c681CMObj("pub", "p", new1928))
	select {
	case <-e.allFirst:
	case <-time.After(15 * time.Second):
		t.Fatal("PRECONDITION: not every widget was refreshed before the list")
	}
	e.mu.Lock()
	for _, n := range e.names {
		if !e.fromOld[n] {
			t.Errorf("PRECONDITION: the first refresh of %s is not cut from the list as it was", n)
		}
	}
	e.mu.Unlock()
	if t.Failed() {
		return
	}
	if _, err := cache.WaitRefresherQuiescentForTest(base, 20*time.Second); err != nil {
		t.Errorf("RED: the refresher never comes to rest: %v", err)
	}
	for _, n := range e.names {
		if !e.holds(n, new1928) || e.holds(n, old1928) {
			t.Errorf("RED: %s keeps the old content", n)
		}
	}
}

func TestStoredResultOfAList_Refresher_TheWidgetBeforeTheList(t *testing.T) {
	newStoredListEnv(t, "list-widget-a").refreshedInOrder(t)
}

func TestStoredResultOfAList_Refresher_TwoWidgetsShareOneResult(t *testing.T) {
	e := newStoredListEnv(t, "list-widget-a", "list-widget-b")
	e.refreshedInOrder(t)
	if hits, _ := RefreshMemoStats(); hits < 2 {
		t.Errorf("RED: %d results were reused; want one from the list as it was and one from the new list", hits)
	}
}

func TestStoredResultOfAList_Refresher_TheListLeavesTheStore(t *testing.T) {
	const name = "list-widget-a"
	e := newStoredListEnv(t, name)
	// One refresh for another reason, so that the memo keeps a cut.
	refreshOnce := func(what string) error {
		base := cache.RefresherWorkSnapshot()
		cache.EnqueueRefresh(e.keyOf(name))
		_, err := cache.WaitRefresherQuiescentForTest(base, 20*time.Second)
		if !e.holds(name, old1928) {
			t.Errorf("RED: %s: the widget lost its content", what)
		}
		return err
	}
	if err := refreshOnce("a refresh for another reason"); err != nil {
		t.Fatalf("PRECONDITION: the refresher does not come to rest: %v", err)
	}
	if n, _ := RefreshMemoSize(); n != 1 {
		t.Fatalf("PRECONDITION: the memo keeps %d results, want 1", n)
	}
	cache.ResolvedCache().DeleteForTest(e.listKey)
	if cache.ResolvedCache().Has(e.listKey) {
		t.Fatal("PRECONDITION: the list is still stored")
	}
	if err := refreshOnce("the list has left the store"); err != nil {
		t.Errorf("RED: the refresher never comes to rest: %v", err)
	}
	if !cache.ResolvedCache().Has(e.listKey) {
		t.Error("RED: the widget was refreshed without the list being stored again")
	}
}

// The list's refresh ends without a new version, after the widgets were cut from the list as
// it was. Nothing else would tell them.
func TestListPassesItsMarkOn_Refresher(t *testing.T) {
	for _, leaves := range []bool{false, true} {
		t.Run(fmt.Sprintf("the_list_leaves_the_store=%v", leaves), func(t *testing.T) {
			e := newStoredListEnv(t, "list-widget-a", "list-widget-b")
			instead := func() {
				if leaves {
					cache.ResolvedCache().DeleteForTest(e.listKey)
				}
			}
			e.insteadOnce.Store(&instead)
			e.refreshedInOrder(t)
			if e.insteadOnce.Load() != nil {
				t.Fatal("PRECONDITION: the list's refresh never came")
			}
			if got, ok := cache.ResolvedCache().GetNoTouch(e.listKey); !ok || !bytes.Contains(got.RawJSON, []byte(new1928)) {
				t.Errorf("RED: the list is not stored with the new content; stored: %v", ok)
			}
		})
	}
}
