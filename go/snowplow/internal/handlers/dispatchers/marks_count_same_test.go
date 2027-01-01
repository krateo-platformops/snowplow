// marks_count_same_test.go — the answers, their digests and the number of refreshes over a
// fixed script, written to the log as one line each. It uses nothing that only the counter
// has, so the same file runs without it, and the two logs must be equal.
package dispatchers

import (
	"context"
	"expvar"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/objects"
	"k8s.io/client-go/rest"
)

func TestMarksSame_TheAnswersAndTheRefreshes(t *testing.T) {
	f := newUAFWidgetFixture(t)
	saRC, saEP := &rest.Config{Host: "http://sa.invalid"}, &endpoints.Endpoint{ServerURL: "http://sa.invalid", Token: "tok-sa"}
	var refreshes atomic.Int32
	cache.RegisterRefreshFunc("restactions", func(ctx context.Context, _ string, in cache.ResolvedKeyInputs) error {
		defer refreshes.Add(1)
		return resolveAndPopulateL1(ctx, in, saEP, saRC)
	})
	defer setFetchObjectForTest(func(*http.Request) objects.Result {
		return objects.Result{GVR: uafwRAGVR, Unstructured: uafwRACR()}
	})()
	ctx := xcontext.BuildContext(context.Background(),
		xcontext.WithUserInfo(jwtutil.UserInfo{Username: uafwUser}),
		xcontext.WithUserConfig(endpoints.Endpoint{ServerURL: "https://test.invalid"}))
	ctx = cache.WithInternalRESTConfig(ctx, &rest.Config{Host: "https://test.invalid"})
	ctx = cache.WithInternalEndpoint(ctx, &endpoints.Endpoint{ServerURL: "http://test.invalid"})
	ctx = cache.WithFallthroughScope(ctx, cache.ScopeCallRestactions)
	before := f.store.KeysForTest()
	rec := httptest.NewRecorder()
	(&restActionHandler{authnNS: uafwRAns, saRC: saRC}).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/call?name="+uafwRA, nil).WithContext(ctx))
	if rec.Code != http.StatusOK {
		t.Fatalf("SETUP: the RESTAction: %d %.300s", rec.Code, rec.Body.String())
	}
	key := ""
	for _, k := range f.store.KeysForTest() {
		if slices.Contains(before, k) {
			continue
		}
		if e, ok := f.store.GetNoTouch(k); ok && e != nil && e.Inputs != nil && e.Inputs.CacheEntryClass == "restactions" {
			key = k
		}
	}
	if key == "" {
		t.Fatalf("SETUP: the RESTAction was not stored")
	}
	quiet := func() {
		for end, calm := time.Now().Add(15*time.Second), 0; calm < 10; time.Sleep(5 * time.Millisecond) {
			if calm++; cache.DepWatchStatsSnapshot().DeleteQueueDepth != 0 || cache.RefresherWorkSnapshot().Outstanding != 0 {
				calm = 0
			}
			if time.Now().After(end) {
				t.Fatalf("SETUP: the refresher does not come to rest")
			}
		}
	}
	say := func(step string) {
		part, ok := f.store.GetNoTouch(key)
		widget, okw := f.store.GetNoTouch(f.key)
		if !ok || !okw {
			t.Fatalf("SETUP: %s: a part is not stored any more", step)
		}
		t.Logf("SAME %s: part %s after %d refreshes, widget %s after %d", step, part.ContentDigest(), refreshes.Load(), widget.ContentDigest(), f.refreshes.Load())
	}
	quiet()
	say("start")
	for _, label := range []string{"v2", "v3", "v4"} {
		uafwMutate(t, f.dyn, uafwThing(uafwBacking, "Thing", "team-b", "thing-b", label), uafwBacking) // not to be seen
		quiet()
		say("unseen " + label)
		uafwMutate(t, f.dyn, uafwThing(uafwBacking, "Thing", uafwNS, "thing-a", label), uafwBacking)
		quiet()
		say("seen " + label)
	}
	cache.RegisterDepsExpvarForTest() // the process began without the store, so nothing is published yet
	if v := expvar.Get("snowplow_marks_by_rights"); v != nil {
		t.Logf("COUNTED %s", v.String())
	}
}
