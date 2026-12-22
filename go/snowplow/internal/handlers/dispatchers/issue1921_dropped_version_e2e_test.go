package dispatchers

// issue1921_dropped_version_e2e_test.go — what a visitor gets after a CRD dropped the
// version a page lists, through the real /call handler, store, refresher and CRD event.
// The apiserver of this harness answers that list with 404, as a real one does.

import (
	"bytes"
	"context"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/objects"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/rest"
)

func crd1921(versions ...string) *unstructured.Unstructured {
	var vs []any
	for i, v := range versions {
		vs = append(vs, map[string]any{"name": v, "served": true, "storage": i == len(versions)-1,
			"schema": map[string]any{"openAPIV3Schema": map[string]any{"type": "object"}}})
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "apiextensions.k8s.io/v1", "kind": "CustomResourceDefinition",
		"metadata": map[string]any{"name": c1080Gizmos.Resource + "." + c1080Gizmos.Group},
		"spec": map[string]any{"group": c1080Gizmos.Group, "names": map[string]any{"plural": c1080Gizmos.Resource, "kind": "Gizmo"},
			"versions": vs}}}
}

func TestIssue1921_ADroppedVersionEndsTheOldPage(t *testing.T) {
	i187RefresherEnv(t)
	cache.ResetNavigationDiscoveredGroupsForTest()
	t.Cleanup(cache.ResetNavigationDiscoveredGroupsForTest)
	cache.AddNavigationDiscoveredGroup(c1080Gizmos.Group)
	e := c681Setup(t)
	prevRC := cache.ProcessSARestConfig()
	cache.SetProcessSARestConfig(nil) // no discovery round-trip in this test
	t.Cleanup(func() { cache.SetProcessSARestConfig(prevRC) })
	if _, err := e.dyn.Resource(c1080Gizmos).Namespace("pub").Create(context.Background(), n1080Gizmo("pub", "one", "OLD-1921"), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	n1080WaitServable(t, c1080Gizmos)
	cache.ApplyCRDUpdateForTest(crd1921("v1", "v2"))

	// The page's own RESTAction is in the cluster: the refresher reads it again each time,
	// and a page whose own object is gone is evicted (#187), which is another story.
	e.ra = c681RAObj("/apis/gizmos1080.example.io/v1/namespaces/pub/gizmos")
	if _, err := e.dyn.Resource(h1RAGVR).Namespace(h1NS).Create(context.Background(), e.ra.DeepCopy(), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	n1080WaitServable(t, h1RAGVR)
	t.Cleanup(setFetchObjectForTest(func(*http.Request) objects.Result {
		return objects.Result{GVR: h1RAGVR, Unstructured: e.ra.DeepCopy()}
	}))
	store := cache.ResolvedCache()
	cache.Deps().SetStore(store)
	old := []byte("OLD-1921")
	body, _ := n1080Serve(t, e, c681A)
	key := e.key(t, c681A)
	entry, ok := store.GetNoTouch(key)
	if !bytes.Contains(body, old) || !ok || !cache.EntryTracked(key, entry) {
		t.Fatalf("HARNESS: the page must show the object and be stored without a time limit (stored %v): %s", ok, s425Trunc(body))
	}
	// A token the apiserver of this harness knows, so that it answers the dropped version's
	// list with its 404 and not with a 401.
	saEP, saRC := &endpoints.Endpoint{ServerURL: e.user.URL, Token: c681A.token()}, &rest.Config{Host: e.user.URL, BearerToken: c681A.token()}
	cache.RegisterRefreshFunc(cache.CacheEntryClassApistage, func(ctx context.Context, _ string, in cache.ResolvedKeyInputs) error {
		return resolveAndPopulateL1(ctx, in, saEP, saRC) // the shared list the page was built from
	})
	refreshes, stop := i1126Loop(t, "restactions", saEP, saRC)
	t.Cleanup(stop)

	stored := func() ([]byte, bool) {
		got, ok := store.GetNoTouch(key)
		if !ok {
			return nil, false
		}
		return got.RawJSON, true
	}

	// Control: an ordinary change does reach the stored page. (Updated again now and then: the
	// fake loses an event that comes before the informer's watch.)
	tries := 0
	i1126WaitFor(t, 10*time.Second, "HARNESS: an ordinary change to reach the page", func() bool {
		if b, _ := stored(); bytes.Contains(b, []byte("SECOND-1921")) {
			return cache.RefresherWorkSnapshot().Outstanding == 0
		}
		if tries++; tries%20 == 1 {
			o, c := n1080Gizmo("pub", "two", "SECOND-1921"), e.dyn.Resource(c1080Gizmos).Namespace("pub")
			o.SetLabels(map[string]string{"try": strconv.Itoa(tries)})
			if _, err := c.Update(context.Background(), o, metav1.UpdateOptions{}); err != nil {
				if _, err = c.Create(context.Background(), o, metav1.CreateOptions{}); err != nil {
					t.Fatal(err)
				}
			}
		}
		return false
	})
	before := refreshes.Load()

	cache.ApplyCRDUpdateForTest(crd1921("v2"))
	stale := func() bool { _, _, s := cache.KnownStale(key); return s }
	for end := time.Now().Add(10 * time.Second); !stale(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			_, still := stored()
			t.Fatalf("RED #1921: the version is dropped and its page still counts as current: refreshed %d times since, stored %v",
				refreshes.Load()-before, still)
		}
	}

	// The refresh can't get an answer. The page shows the last one, asks again at every
	// visit, and does not go round in circles.
	for i := 0; i < 3; i++ {
		if b, _ := n1080Serve(t, e, c681A); !bytes.Contains(b, old) {
			t.Fatalf("a visit must show the last content while there is no new one: %s", s425Trunc(b))
		}
	}
	i1126WaitFor(t, 10*time.Second, "the attempts of the three visits to end", func() bool { return cache.DemandRevalidationsInFlight() == 0 })
	n := refreshes.Load() - before
	time.Sleep(300 * time.Millisecond) // the retry delays of this test are 1 and 2 ms
	if m := refreshes.Load() - before; m != n || n > i187MaxRequeues+1 {
		t.Errorf("the background refreshed the page %d times, then %d: it must stop by itself", n, m)
	}
	if entry, ok = store.GetNoTouch(key); ok && cache.EntryTracked(key, entry) {
		t.Error("RED #1921: the old content has no time limit")
	}

	// And the time limit ends it: the visitor gets what the apiserver says today.
	t.Cleanup(store.SetClockForTest(func() time.Time { return time.Now().Add(25 * time.Hour) }))
	if b, _ := n1080Serve(t, e, c681A); bytes.Contains(b, old) {
		t.Errorf("RED #1921: the old content is still served after the time limit: %s", s425Trunc(b))
	}
}
