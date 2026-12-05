package api

// stage_order_1713_test.go — #1713: an iterator stage's output does not depend
// on the order its parallel workers finish in.
//
// The harness is the real Resolve over an httptest server whose answer to each
// item sleeps a random 0-5 ms, so with 8 workers the completion order differs
// from run to run. Every assertion compares against the parallelism-1 run (the
// sequential reference: workers cannot overtake one another) AND against the
// run-to-run bytes.
//
//	O1  a filter-bearing stage (the filter yields an array per item, which the
//	    stage splices): byte-identical over 200 runs, equal to parallelism 1,
//	    and equal to the item order v0..vN-1.
//	O2  a stage with no filter (each item's object is one element).
//	O3  errorKey: the accumulated per-item errors, with successes around them.
//	O4  which item's failure the resolve reports: the lowest index, always.
//	O5  the refresher path: a refresh where nothing changed but the workers
//	    finished in another order Puts identical bytes (PutIdentical) and
//	    publishes no /refreshes frame.

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"k8s.io/client-go/rest"
)

const order1713Runs = 200

// jitterServer answers /items/v<i> after a random 0-5 ms. Items in fail answer
// the given HTTP status with a Status body naming the item.
func jitterServer(t *testing.T, fail map[int]int) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(time.Duration(rand.Int63n(int64(5 * time.Millisecond))))
		var idx int
		if _, err := fmt.Sscanf(r.URL.Path, "/items/v%d", &idx); err != nil {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if code, bad := fail[idx]; bad {
			w.WriteHeader(code)
			fmt.Fprintf(w, `{"kind":"Status","apiVersion":"v1","status":"Failure","code":%d,"reason":"Forbidden","message":"item %d failed"}`, code, idx)
			return
		}
		w.WriteHeader(http.StatusOK)
		fmt.Fprintf(w, `{"name":"v%d"}`, idx)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func order1713Stage(filter *string, continueOnError *bool) *templates.API {
	s := iterStage("items", "error", continueOnError)
	s.Filter = filter
	return s
}

func order1713Resolve(srv *httptest.Server, stage *templates.API, n int) (map[string]any, *StageFailure) {
	ctx := cache.WithInternalEndpoint(iterResolveCtx(), &endpoints.Endpoint{ServerURL: srv.URL})
	return ResolveWithFailure(ctx, ResolveOptions{
		RC:                  &rest.Config{},
		Items:               []*templates.API{stage},
		Extras:              map[string]any{"vals": iterStageVals(n)},
		RESTActionNamespace: "default",
		RESTActionName:      "order-1713",
	})
}

func order1713Bytes(t *testing.T, srv *httptest.Server, stage *templates.API, n int) string {
	t.Helper()
	dict, _ := order1713Resolve(srv, stage, n)
	b, err := json.Marshal(dict)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return string(b)
}

// order1713Same runs the stage order1713Runs times at parallelism 8 and asserts
// every run equals the parallelism-1 reference. It returns the reference.
func order1713Same(t *testing.T, srv *httptest.Server, stage *templates.API, n int) string {
	t.Helper()
	iterFailFastRetries(t)
	t.Setenv("RESOLVER_ITER_PARALLELISM", "1")
	want := order1713Bytes(t, srv, stage, n)
	t.Setenv("RESOLVER_ITER_PARALLELISM", "8")
	distinct := map[string]int{}
	for run := 0; run < order1713Runs; run++ {
		if got := order1713Bytes(t, srv, stage, n); got != want {
			distinct[got]++
		}
	}
	if len(distinct) > 0 {
		t.Fatalf("#1713 RED: %d of %d parallel runs differ from the parallelism-1 output (%d distinct bodies)\nsequential: %s",
			sumValues(distinct), order1713Runs, len(distinct), want)
	}
	return want
}

func sumValues(m map[string]int) (n int) {
	for _, v := range m {
		n += v
	}
	return n
}

func TestIssue1713_O1_FilterBearingStageIsByteIdenticalUnderJitter(t *testing.T) {
	const n = 12
	srv := jitterServer(t, nil)
	want := order1713Same(t, srv, order1713Stage(ptr.To("[.items.name]"), nil), n)
	var exp []string
	for i := 0; i < n; i++ {
		exp = append(exp, fmt.Sprintf("%q", fmt.Sprintf("v%d", i)))
	}
	if w := `{"items":[` + strings.Join(exp, ",") + `]`; !strings.HasPrefix(want, w) {
		t.Fatalf("the sequential output is not item order:\n got %s\nwant prefix %s", want, w)
	}
}

func TestIssue1713_O2_NoFilterStageIsByteIdenticalUnderJitter(t *testing.T) {
	const n = 12
	srv := jitterServer(t, nil)
	want := order1713Same(t, srv, order1713Stage(nil, nil), n)
	if !strings.HasPrefix(want, `{"items":[{"name":"v0"},{"name":"v1"},`) {
		t.Fatalf("the sequential output is not item order: %s", want)
	}
}

func TestIssue1713_O3_ErrorKeyAccumulationIsInItemOrderUnderJitter(t *testing.T) {
	const n = 12
	srv := jitterServer(t, map[int]int{2: 403, 5: 403, 9: 403})
	want := order1713Same(t, srv, order1713Stage(ptr.To("[.items.name]"), ptr.To(true)), n)
	i2, i5, i9 := strings.Index(want, "item 2 "), strings.Index(want, "item 5 "), strings.Index(want, "item 9 ")
	if i2 < 0 || !(i2 < i5 && i5 < i9) {
		t.Fatalf("the sequential errorKey order is not item order: %s", want)
	}
}

// O4 — which item's failure the resolve reports. Items 3 and 7 fail with
// different statuses; the lowest index wins, whichever worker finished first.
func TestIssue1713_O4_TheReportedFailureIsTheLowestIndexUnderJitter(t *testing.T) {
	iterFailFastRetries(t)
	t.Setenv("RESOLVER_ITER_PARALLELISM", "8")
	const n = 12
	srv := jitterServer(t, map[int]int{3: 403, 7: 400})
	only7 := jitterServer(t, map[int]int{7: 400})
	_, f7 := order1713Resolve(only7, order1713Stage(ptr.To("[.items.name]"), nil), n)
	if f7 == nil {
		t.Fatalf("PRECONDITION: item 7's failure alone was not reported")
	}
	for run := 0; run < order1713Runs; run++ {
		_, f := order1713Resolve(srv, order1713Stage(ptr.To("[.items.name]"), nil), n)
		if f == nil || f.Code == f7.Code {
			t.Fatalf("#1713 RED: run %d reported %+v; want item 3's failure (lowest index), not item 7's (code %d)", run, f, f7.Code)
		}
	}
}

// O5 — the refresher path. The refresh terminal's shape (resolve_populate.go):
// resolve, store with the gen-guarded refresh replace, publish on the outcome.
// Nothing upstream changes between refreshes; only the workers' completion
// order does. Every refresh must Put identical bytes and publish no frame.
func TestIssue1713_O5_ARefreshWhereOnlyTheWorkerOrderChangedPublishesNoFrame(t *testing.T) {
	iterFailFastRetries(t)
	t.Setenv("RESOLVER_ITER_PARALLELISM", "8")
	t.Setenv("REFRESH_SSE_ENABLED", "true")
	const n = 12
	srv := jitterServer(t, nil)
	stage := order1713Stage(ptr.To("[.items.name]"), nil)
	t.Setenv("CACHE_ENABLED", "true")
	t.Setenv("RESOLVED_CACHE_ENABLED", "true")
	cache.ResetResolvedCacheForTest()
	cache.ResetDepsForTest()
	t.Cleanup(func() {
		cache.ResetResolvedCacheForTest()
		cache.ResetDepsForTest()
	})
	cache.CompleteRBACSnapshotForTest(t) // #1233: the store is written under a complete snapshot
	store := cache.ResolvedCache()
	if store == nil {
		t.Fatal("PRECONDITION: resolved cache disabled")
	}
	cache.ResetRefreshBroadcasterForTest()
	t.Cleanup(cache.ResetRefreshBroadcasterForTest)

	in := cache.ResolvedKeyInputs{CacheEntryClass: "restactions", Namespace: "o5-1713", Name: "ra-1713"}
	key := cache.ComputeKey(in)
	var changed, identical atomic.Int64
	cache.RegisterRefreshFunc("restactions", func(ctx context.Context, k string, in cache.ResolvedKeyInputs) error {
		dict, _ := order1713Resolve(srv, stage, n)
		body, err := json.Marshal(dict)
		if err != nil {
			return err
		}
		put := store.ReplaceResolvedIfGenRefresh(ctx, fixtureStoreVerdict, k,
			&cache.ResolvedEntry{RawJSON: body, Inputs: &in}, store.CaptureGen(k))
		switch put {
		case cache.PutIdentical:
			identical.Add(1)
		case cache.PutChanged:
			changed.Add(1)
		}
		cache.PublishRefreshed(ctx, k, put)
		return nil
	})
	// The resident entry is the first resolve's bytes.
	first, _ := order1713Resolve(srv, stage, n)
	body, _ := json.Marshal(first)
	if !store.PutResolved(fixtureStoreVerdict, key, &cache.ResolvedEntry{RawJSON: body, Inputs: &in}) {
		t.Fatal("PRECONDITION: the first resolve was not stored")
	}

	keys := d2WrittenStream(t, key)
	const refreshes = 60
	for i := 0; i < refreshes; i++ {
		if err := cache.RunRefreshNow(context.Background(), key); err != nil {
			t.Fatalf("PRE: RunRefreshNow: %v", err)
		}
	}
	if got := identical.Load() + changed.Load(); got != refreshes {
		t.Fatalf("PRECONDITION: %d of %d refreshes reached the Put", got, refreshes)
	}
	if changed.Load() != 0 {
		t.Fatalf("#1713 RED: %d of %d refreshes of an unchanged resolve were PutChanged (identical=%d)", changed.Load(), refreshes, identical.Load())
	}
	select {
	case k := <-keys:
		t.Fatalf("#1713 RED: a /refreshes frame for %q was published although nothing changed", k)
	case <-time.After(300 * time.Millisecond):
	}
}
