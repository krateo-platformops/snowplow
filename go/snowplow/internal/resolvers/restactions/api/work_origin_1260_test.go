package api

// work_origin_1260_test.go — #1260: the work origin the log decorator adds to
// every line is derived from the markers the drivers already stamp, and the
// resolve span's snowplow.restaction.source folds the SAME value.

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/tracing"
	"github.com/krateo-platformops/snowplow/internal/workorigin"
)

// Every way a ctx is marked, with the origin and the span source it must read.
// Precedence rows pin the order: a named background driver over the
// prewarm-path marker over a bare background marker over the customer marker.
func TestWorkOrigin1260_SpanSourceAndLogOriginFoldTheSameMarkers(t *testing.T) {
	bg := context.Background()
	rows := []struct {
		name       string
		ctx        context.Context
		wantOrigin string
		wantSource string
	}{
		{"no marker", bg, workorigin.Unknown, sourceUnknown},
		{"customer", WithCustomerResolve(bg), workorigin.Customer, sourceCustomer},
		{"refresher", cache.WithBackgroundResolveOrigin(bg, cache.BackgroundOriginRefresher), workorigin.Refresher, sourceRefresher},
		{"cohort seed", cache.WithBackgroundResolveOrigin(bg, cache.BackgroundOriginCohortSeed), workorigin.CohortSeed, sourcePrewarm},
		{"prewarm engine boot", cache.WithBackgroundResolveOrigin(bg, cache.BackgroundOriginPrewarmEngineBoot), workorigin.PrewarmEngineBoot, sourcePrewarm},
		{"prewarm path", cache.WithPrewarmPath(bg), workorigin.PrewarmPath, sourcePrewarm},
		{"bare background", cache.WithBackgroundResolve(bg), workorigin.Background, sourceBackground},
		{"d2", workorigin.Stamp(bg, workorigin.D2StaleReplace), workorigin.D2StaleReplace, sourceBackground},
		// precedence
		{"background over customer", cache.WithBackgroundResolveOrigin(WithCustomerResolve(bg), cache.BackgroundOriginRefresher), workorigin.Refresher, sourceRefresher},
		{"customer stamped after background", WithCustomerResolve(cache.WithBackgroundResolveOrigin(bg, cache.BackgroundOriginRefresher)), workorigin.Refresher, sourceRefresher},
		{"seed (origin + prewarm path) is the seed", cache.WithPrewarmPath(cache.WithBackgroundResolveOrigin(bg, cache.BackgroundOriginCohortSeed)), workorigin.CohortSeed, sourcePrewarm},
		{"seed, path stamped first", cache.WithBackgroundResolveOrigin(cache.WithPrewarmPath(bg), cache.BackgroundOriginCohortSeed), workorigin.CohortSeed, sourcePrewarm},
		{"prewarm path over customer", cache.WithPrewarmPath(WithCustomerResolve(bg)), workorigin.PrewarmPath, sourcePrewarm},
		{"named driver over bare background", cache.WithBackgroundResolveOrigin(cache.WithBackgroundResolve(bg), cache.BackgroundOriginRefresher), workorigin.Refresher, sourceRefresher},
		{"d2 over the refresher it wraps", cache.WithBackgroundResolveOrigin(workorigin.Stamp(bg, workorigin.D2StaleReplace), cache.BackgroundOriginRefresher), workorigin.D2StaleReplace, sourceBackground},
	}
	for _, r := range rows {
		if got := workorigin.From(r.ctx); got != r.wantOrigin {
			t.Errorf("%s: work origin %q, want %q", r.name, got, r.wantOrigin)
		}
		if got := traceSource(r.ctx); got != r.wantSource {
			t.Errorf("%s: span source %q, want %q", r.name, got, r.wantSource)
		}
	}
}

// The work origin never disagrees with cache.RefDenialOrigin, the classifier
// every other attribution (denial counter, fill class, nested bound) reads.
func TestWorkOrigin1260_NeverDisagreesWithRefDenialOrigin(t *testing.T) {
	bg := context.Background()
	for _, ctx := range []context.Context{
		bg,
		WithCustomerResolve(bg),
		cache.WithBackgroundResolve(bg),
		cache.WithPrewarmPath(bg),
		cache.WithBackgroundResolveOrigin(bg, cache.BackgroundOriginRefresher),
		cache.WithBackgroundResolveOrigin(bg, cache.BackgroundOriginCohortSeed),
		cache.WithBackgroundResolveOrigin(bg, cache.BackgroundOriginPrewarmEngineBoot),
		cache.WithPrewarmPath(cache.WithBackgroundResolveOrigin(bg, cache.BackgroundOriginCohortSeed)),
	} {
		want := map[string]string{
			cache.RefDenialOriginServe:                  "", // customer or unknown: the ctx-level marker decides
			cache.RefDenialOriginBackgroundUnattributed: workorigin.Background,
			cache.RefDenialOriginPrewarmPath:            workorigin.PrewarmPath,
			cache.BackgroundOriginRefresher:             workorigin.Refresher,
			cache.BackgroundOriginCohortSeed:            workorigin.CohortSeed,
			cache.BackgroundOriginPrewarmEngineBoot:     workorigin.PrewarmEngineBoot,
		}[cache.RefDenialOrigin(ctx)]
		got := workorigin.From(ctx)
		if want == "" {
			if got != workorigin.Customer && got != workorigin.Unknown {
				t.Errorf("serve ctx reads work origin %q", got)
			}
			continue
		}
		if got != want {
			t.Errorf("RefDenialOrigin=%q but work origin=%q, want %q", cache.RefDenialOrigin(ctx), got, want)
		}
	}
}

// Both D2 roots (a debt's refill, a dependent's replace) stamp the origin.
func TestWorkOrigin1260_BothD2RootsStampTheOrigin(t *testing.T) {
	b, err := os.ReadFile("apistage_stale_debt.go")
	if err != nil {
		t.Fatal(err)
	}
	if n := strings.Count(string(b), "workorigin.Stamp("); n != 2 {
		t.Fatalf("apistage_stale_debt.go stamps the work origin at %d roots, want 2 (refill, replace)", n)
	}
}

// The D2 replace root: the refresh the replace runs sees d2-stale-replace even
// though the refresher's own resolve would stamp "refresher" under it, and a
// line it logs through the decorator carries that origin.
func TestWorkOrigin1260_D2ReplaceRunsUnderItsOwnOrigin(t *testing.T) {
	f := newD2Fixture(t)
	const key = "dep-1260"
	const served = `{"fresh":false}`
	var buf bytes.Buffer
	log := slog.New(tracing.NewTraceCorrelationHandler(slog.NewJSONHandler(&buf, nil)))
	var seen atomic.Value
	var first atomic.Bool
	cache.RegisterRefreshFunc("restactions", func(ctx context.Context, k string, in cache.ResolvedKeyInputs) error {
		if !cache.CustomerTriggeredRefreshFromContext(ctx) || first.Swap(true) {
			return nil // only the replace's own call; the refresher's later dirty-mark runs are another driver
		}
		ctx = cache.WithBackgroundResolveOrigin(ctx, cache.BackgroundOriginRefresher) // what resolveOnceProd does
		log.WarnContext(ctx, "line on the shared resolve path")
		seen.Store(workorigin.From(ctx))

		put := f.store.ReplaceResolvedIfGenRefresh(ctx, fixtureStoreVerdict, k,
			&cache.ResolvedEntry{RawJSON: []byte(served), Inputs: &in}, f.store.CaptureGen(k))
		cache.PublishRefreshed(ctx, k, put)
		return nil
	})
	_ = d2WrittenStream(t, key)
	_, sink := f.customer(t, key)
	f.store.PutResolved(fixtureStoreVerdict, key, &cache.ResolvedEntry{
		RawJSON:      []byte(served),
		Inputs:       &cache.ResolvedKeyInputs{CacheEntryClass: "restactions", Namespace: "d2", Name: key},
		StaleDerived: true,
	})
	CommitStaleServe(sink, []byte(served))
	d2WaitDebtsClosed(t)
	if !fill710WaitFor(15*time.Second, func() bool { return seen.Load() != nil }) {
		t.Fatal("PRECONDITION: the replace never ran the refresh")
	}
	if got := seen.Load(); got != workorigin.D2StaleReplace {
		t.Fatalf("the replace ran under %v, want %s", got, workorigin.D2StaleReplace)
	}
	var rec map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(buf.Bytes()), &rec); err != nil {
		t.Fatalf("log line: %v: %s", err, buf.String())
	}
	if rec["work_origin"] != workorigin.D2StaleReplace {
		t.Fatalf("the line carries work_origin=%v, want %s", rec["work_origin"], workorigin.D2StaleReplace)
	}
}
