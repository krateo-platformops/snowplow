package api

// work_class_871_test.go — #871 (measurement only): the api package's work
// classes, at the two escapes the pre-build check named (E1, E2) and at the
// detached fill_bg work a customer's stale serve starts.
//
//	E1  (removed by #1815 with the cluster-list async populate it measured)
//	E2  a self-loopback stage carries a background caller's class in
//	    workclass.Header (the ingest half is dispatchers' LB arm)
//	D2  a stale serve's debt refill and its dependent replace are fill_bg,
//	    although the customer's goroutine that started them is customer

import (
	"context"
	"sync"
	"testing"
	"time"

	httpcall "github.com/krateo-platformops/plumbing/http/request"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/testsupport/workclassprobe"
	"github.com/krateo-platformops/snowplow/internal/workclass"
)

func TestWorkClass871_E2_SelfLoopbackHeaderCarriesABackgroundClass(t *testing.T) {
	for _, c := range workclass.Classes {
		h, ok := selfLoopbackWorkClassHeader(workclass.Background(c))
		if c.Background() != ok {
			t.Fatalf("%s: header emitted=%v, want %v (only a background class rides the hop)", c, ok, c.Background())
		}
		if ok && h != workclass.Header+": "+c.String() {
			t.Fatalf("%s: header %q", c, h)
		}
	}
	if _, ok := selfLoopbackWorkClassHeader(context.Background()); ok {
		t.Fatal("an unlabelled caller emitted a work-class header")
	}
}

func TestWorkClass871_D2_DebtRefillAndReplaceAreFillBG(t *testing.T) {
	f := newD2Fixture(t)
	var (
		mu       sync.Mutex
		dispatch []string
		replace  []string
	)
	orig := dispatchViaInformerFn
	dispatchViaInformerFn = func(ctx context.Context, call httpcall.RequestOptions) ([]byte, bool, context.Context) {
		mu.Lock()
		dispatch = append(dispatch, workclassprobe.GoroutineClass()+"/"+workclass.Of(ctx).String())
		mu.Unlock()
		return orig(ctx, call)
	}
	t.Cleanup(func() { dispatchViaInformerFn = orig })
	cache.RegisterRefreshFunc("restactions", func(ctx context.Context, key string, in cache.ResolvedKeyInputs) error {
		mu.Lock()
		replace = append(replace, workclassprobe.GoroutineClass()+"/"+workclass.Of(ctx).String())
		mu.Unlock()
		f.store.PutResolved(fixtureStoreVerdict, key, &cache.ResolvedEntry{RawJSON: []byte(`{"fresh":true}`), Inputs: &in})
		cache.PublishRefresh(key)
		return nil
	})
	release := HoldStaleDebtRefillsForTest()
	t.Cleanup(release)
	before := workclass.Snapshot()["fill_bg"].Started
	// The stale serve runs inside a customer unit: the debt goroutines it
	// starts inherit "customer" and must relabel themselves.
	workclass.Do(context.Background(), workclass.Customer, func(context.Context) {
		f.customer(t, "dep-871")
	})
	f.putDependent("dep-871")
	release()
	d2WaitDebtsClosed(t)
	if !fill710WaitFor(10*time.Second, func() bool { mu.Lock(); defer mu.Unlock(); return len(replace) > 0 }) {
		t.Fatal("the dependent replace never ran")
	}
	mu.Lock()
	defer mu.Unlock()
	if len(dispatch) == 0 {
		t.Fatal("PRECONDITION: the debt refill never dispatched")
	}
	for _, s := range append(append([]string(nil), dispatch...), replace...) {
		if s != "fill_bg/fill_bg" {
			t.Fatalf("debt work carried goroutine/ctx %q, want fill_bg/fill_bg (dispatches %v, replaces %v)", s, dispatch, replace)
		}
	}
	if d := workclass.Snapshot()["fill_bg"].Started - before; d < 2 {
		t.Fatalf("fill_bg started moved by %d, want at least 2 (one refill, one replace)", d)
	}
}
