// issue1265_serve_cause_test.go — #1265: the cause of a cold serve on the
// response (X-Snowplow-Serve-Cause), on the span, and as a bounded age-at-expiry
// distribution, driven through the REAL restactions and widgets ServeHTTP
// (the s1265 harness) and the real store.
//
//   - the header is present exactly when the outcome is cold, with a closed
//     token, and absent on fresh, stale and refused (the per-cause arms in
//     issue1265_customer_serves_test.go assert it for every cause that serve
//     reaches; these add evicted, the non-cold absences and the closed set);
//   - each absent-cell cause is classified at its source: LRU / DELETE removal
//     reads evicted, a declined resolve reads declined, a stale-input resolve
//     reads stale_input_resolve;
//   - an expiry carries its age and TTL class on the span and in the bounded
//     histogram; nothing new carries an identity.
//
// MUTANTS (see scripts in the PR body): m7 the header is set on every outcome;
// m8 the cause header is not withdrawn on a refusal; m9 staleInputResolve
// rewrites an expiry cause; m10 the ttl class is always "store"; m11 the
// histogram accepts an unknown class (series grow).
package dispatchers

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

func s1265InClosedSet(cause string) bool { return coldCauseIndex(cause) >= 0 }

func TestIssue1265_Cause_HeaderIsPresentExactlyOnColdAndAbsentElsewhere(t *testing.T) {
	for _, tg := range s1265Targets {
		h := tg.name
		t.Run(h, func(t *testing.T) {
			e := s1265Setup(t, tg)
			ctx := h1ReqCtx(h1User)

			rec := e.serve(ctx, nil) // miss: cold
			s1265Header(t, "a miss", rec, "cold")
			if got := rec.Header().Get(ServeCauseHeader); !s1265InClosedSet(got) {
				t.Fatalf("a cold serve's %s = %q, want a token of the closed set %v", ServeCauseHeader, got, coldCauses)
			}
			if len(rec.Header().Values(ServeCauseHeader)) != 1 {
				t.Fatalf("%s must be a single value: %v", ServeCauseHeader, rec.Header().Values(ServeCauseHeader))
			}

			rec = e.serve(ctx, nil) // the cell the miss stored: fresh
			s1265Header(t, "a hit", rec, "fresh")
			if v, ok := rec.Header()[http.CanonicalHeaderKey(ServeCauseHeader)]; ok {
				t.Fatalf("a fresh serve carries %s = %v", ServeCauseHeader, v)
			}

			// A resident cell stored from a stale input is a STALE serve: it was
			// served a cell, so it has no cause.
			key, handle, _ := e.key(t, ctx)
			cell, _ := handle.GetNoTouch(key)
			putFixture(handle, key, &cache.ResolvedEntry{RawJSON: cell.RawJSON, Inputs: cell.Inputs, StaleDerived: true})
			rec = e.serve(ctx, nil)
			s1265Header(t, "a stale-derived hit", rec, "stale")
			if v, ok := rec.Header()[http.CanonicalHeaderKey(ServeCauseHeader)]; ok {
				t.Fatalf("a stale serve carries %s = %v", ServeCauseHeader, v)
			}

			e.allow.Store(false) // refused: no serve decision at all
			rec = e.serve(ctx, nil)
			if rec.Code != http.StatusForbidden {
				t.Fatalf("setup: a denied dispatch must 403, got %d", rec.Code)
			}
			if v, ok := rec.Header()[http.CanonicalHeaderKey(ServeCauseHeader)]; ok {
				t.Fatalf("a refused response carries %s = %v", ServeCauseHeader, v)
			}
		})
	}
}

// A reserved-extras refusal is decided AFTER the cold decision (refused()
// withdraws it): it must withdraw the cause header too.
func TestIssue1265_Cause_RefusedAfterTheColdDecisionWithdrawsTheCauseHeader(t *testing.T) {
	rec := newCauseRecorder()
	s := &customerServe{counted: true, wri: rec, handler: serveHandlerRestactions, ctx: context.Background()}
	s.servedLive(coldCauseNeverStored, nil)
	if rec.Header().Get(ServeCauseHeader) != coldCauseNeverStored || rec.Header().Get(ServeOutcomeHeader) != "cold" {
		t.Fatalf("setup: the cold decision must set both headers: %v", rec.Header())
	}
	s.refused()
	if v := rec.Header().Values(ServeCauseHeader); len(v) != 0 {
		t.Fatalf("a refusal after the cold decision left %s = %v", ServeCauseHeader, v)
	}
	if v := rec.Header().Values(ServeOutcomeHeader); len(v) != 0 {
		t.Fatalf("a refusal after the cold decision left %s = %v", ServeOutcomeHeader, v)
	}
}

func TestIssue1265_Cause_OutcomeHeaderFormatIsUnchanged(t *testing.T) {
	// The bench parses the Outcome header's exact words.
	for _, c := range []string{"fresh", "stale", "cold"} {
		found := false
		for _, n := range serveOutcomeNames {
			found = found || n == c
		}
		if !found {
			t.Fatalf("outcome word %q is gone", c)
		}
	}
	if ServeOutcomeHeader != "X-Snowplow-Serve-Outcome" || ServeCauseHeader != "X-Snowplow-Serve-Cause" {
		t.Fatalf("header names changed: %q %q", ServeOutcomeHeader, ServeCauseHeader)
	}
}

// --- classification at the source -------------------------------------------

func TestIssue1265_Cause_EvictedIsClassifiedAtTheRemoval(t *testing.T) {
	for _, tg := range s1265Targets {
		h := tg.name
		t.Run(h+"/delete_evicted", func(t *testing.T) {
			e := s1265Setup(t, tg)
			ctx := h1ReqCtx(h1User)
			key := e.warmCell(t, ctx, &cache.ResolvedEntry{RawJSON: []byte(`{"old":1}` + "\n")})
			_, handle, _ := e.key(t, ctx)
			handle.(*cache.ResolvedCacheStore).DeleteForTest(key)
			before := s1265Snap(t)
			rec := e.serve(ctx, nil)
			s1265Header(t, "after a removal", rec, "cold")
			s1265Cause(t, "after a removal", rec, coldCauseEvicted)
			s1265AssertDelta(t, "after a removal", before,
				map[string]uint64{h + "|cold": 1, "cold|" + h + "|" + coldCauseEvicted: 1})
		})
	}
}

// A declined resolve leaves the key with no cell: the visit AFTER it reads
// declined, while the very first visit (no record) reads never_stored; a
// successful re-store clears the record.
func TestIssue1265_Cause_DeclinedThenStoredClearsTheDecline(t *testing.T) {
	for _, tg := range s1265Targets {
		t.Run(tg.name, func(t *testing.T) {
			e := s1265Setup(t, tg)
			ctx := h1ReqCtx(h1User)
			e.requesterDialled.Store(true)
			s1265Cause(t, "first visit", e.serve(ctx, nil), coldCauseNeverStored)
			s1265Cause(t, "after a decline", e.serve(ctx, nil), coldCauseDeclined)
			e.requesterDialled.Store(false)
			s1265Cause(t, "the visit that now stores", e.serve(ctx, nil), coldCauseDeclined)
			rec := e.serve(ctx, nil)
			s1265Header(t, "after it stored", rec, "fresh")
			if v := rec.Header().Values(ServeCauseHeader); len(v) != 0 {
				t.Fatalf("a fresh serve carries %s = %v", ServeCauseHeader, v)
			}
		})
	}
}

// An expiry cause is not rewritten by a stale input: the cell was there and old.
func TestIssue1265_Cause_StaleInputDoesNotRewriteAnExpiry(t *testing.T) {
	rec := newCauseRecorder()
	s := &customerServe{counted: true, wri: rec, handler: serveHandlerWidgets, ctx: context.Background()}
	s.servedLive(coldCauseExpiredTTL, &expiryDetail{ageMS: 1, ttlClass: "store"})
	s.staleInputResolve()
	if s.cause != coldCauseExpiredTTL || rec.Header().Get(ServeCauseHeader) != coldCauseExpiredTTL {
		t.Fatalf("a stale input rewrote an expiry cause: %q / %q", s.cause, rec.Header().Get(ServeCauseHeader))
	}
	// And only a COLD serve is refined.
	f := &customerServe{counted: true, wri: newCauseRecorder(), handler: serveHandlerWidgets, ctx: context.Background()}
	f.decide(serveOutcomeFresh, "")
	f.staleInputResolve()
	if f.cause != "" || f.wri.Header().Get(ServeCauseHeader) != "" {
		t.Fatalf("a fresh serve was refined: %q", f.cause)
	}
}

// --- expiry detail: span attributes and the bounded histogram ----------------

func s1265ExpiryHist(cause, class string) (n uint64, sum int64) {
	for _, c := range ColdAgeAtExpirySnapshot() {
		if c.Cause == cause && c.TTLClass == class {
			for _, b := range c.Buckets {
				n += b
			}
			return n, c.SumMS
		}
	}
	return 0, 0
}

func TestIssue1265_Cause_ExpiryCarriesAgeAndTTLClassOnSpanAndHistogram(t *testing.T) {
	for _, tg := range s1265Targets {
		h := tg.name
		for _, tc := range []struct {
			name     string
			ttlSecs  string
			override time.Duration
			hasUAF   bool
			advance  time.Duration
			class    string
			minAge   time.Duration
		}{
			{"store", "60", 0, false, 2 * time.Minute, "store", 2 * time.Minute},
			{"uaf_override", "3600", 5 * time.Minute, true, 10 * time.Minute, "uaf_override", 10 * time.Minute},
			{"other_override", "3600", 5 * time.Minute, false, 10 * time.Minute, "other_override", 10 * time.Minute},
		} {
			t.Run(h+"/"+tc.name, func(t *testing.T) {
				t.Setenv("RESOLVED_CACHE_TTL_SECONDS", tc.ttlSecs)
				e := s1265Setup(t, tg)
				ctx := h1ReqCtx(h1User)
				key, handle, inputs := e.key(t, ctx)
				in := *inputs
				in.HasUAF = tc.hasUAF
				putFixture(handle, key, &cache.ResolvedEntry{RawJSON: []byte(`{"old":1}` + "\n"), Inputs: &in, TTLOverride: tc.override})
				t.Cleanup(cache.ResolvedCache().SetClockForTest(func() time.Time { return time.Now().Add(tc.advance) }))

				exp := tracetest.NewInMemoryExporter()
				tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp), sdktrace.WithSampler(sdktrace.AlwaysSample()))
				t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
				n0, _ := s1265ExpiryHist(coldCauseExpiredTTL, tc.class)
				sctx, span := tp.Tracer("t").Start(ctx, "GET /call")
				rec := e.serve(sctx, nil)
				span.End()
				s1265Cause(t, "an expiry", rec, coldCauseExpiredTTL)

				attrs := map[attribute.Key]attribute.Value{}
				for _, kv := range exp.GetSpans()[0].Attributes {
					attrs[kv.Key] = kv.Value
				}
				if got := attrs[spanAttrServeTTLClass].AsString(); got != tc.class {
					t.Fatalf("%s = %q, want %q (attrs %v)", spanAttrServeTTLClass, got, tc.class, attrs)
				}
				if got := attrs[spanAttrServeAgeAtExpiryMS].AsInt64(); got < tc.minAge.Milliseconds() {
					t.Fatalf("%s = %d ms, want >= %d", spanAttrServeAgeAtExpiryMS, got, tc.minAge.Milliseconds())
				}
				if got := attrs[spanAttrServeColdCause].AsString(); got != coldCauseExpiredTTL {
					t.Fatalf("%s = %q", spanAttrServeColdCause, got)
				}
				n1, sum := s1265ExpiryHist(coldCauseExpiredTTL, tc.class)
				if n1 != n0+1 || sum < tc.minAge.Milliseconds() {
					t.Fatalf("histogram {expired_ttl,%s}: count %d -> %d, sum %d; want +1 and sum >= %d", tc.class, n0, n1, sum, tc.minAge.Milliseconds())
				}
				// No identity on the span.
				for k, v := range attrs {
					if strings.Contains(v.Emit(), h1User) {
						t.Fatalf("span attribute %s carries the requester's identity", k)
					}
				}
			})
		}
	}
}

// A non-expiry cause carries no age, no class and moves no histogram.
func TestIssue1265_Cause_NonExpiryCarriesNoExpiryDetail(t *testing.T) {
	e := s1265Setup(t, s1265Targets[0])
	exp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp), sdktrace.WithSampler(sdktrace.AlwaysSample()))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	var before []ColdAgeAtExpiryCell
	before = append(before, ColdAgeAtExpirySnapshot()...)
	ctx, span := tp.Tracer("t").Start(h1ReqCtx(h1User), "GET /call")
	e.serve(ctx, nil)
	span.End()
	for _, kv := range exp.GetSpans()[0].Attributes {
		if kv.Key == spanAttrServeAgeAtExpiryMS || kv.Key == spanAttrServeTTLClass {
			t.Fatalf("a never_stored serve carries %s", kv.Key)
		}
	}
	for i, c := range ColdAgeAtExpirySnapshot() {
		if c.SumMS != before[i].SumMS {
			t.Fatalf("a never_stored serve moved the age histogram: %+v", c)
		}
	}
}

// BOUNDS: the series set is fixed — 2 causes x 3 classes x (bounds+1) buckets —
// whatever is observed; an unknown cause or class (not reachable from the closed
// sets) records nothing.
func TestIssue1265_Cause_AgeHistogramIsBounded(t *testing.T) {
	cells := func() (n, buckets int) {
		for _, c := range ColdAgeAtExpirySnapshot() {
			n++
			buckets += len(c.Buckets)
		}
		return n, buckets
	}
	n0, b0 := cells()
	if n0 != 2*len(cache.TTLClasses) || b0 != n0*(len(ColdAgeAtExpiryBoundsMS)+1) {
		t.Fatalf("series = %d cells / %d buckets, want %d / %d", n0, b0, 2*len(cache.TTLClasses), n0*(len(ColdAgeAtExpiryBoundsMS)+1))
	}
	var total0 uint64
	for _, c := range ColdAgeAtExpirySnapshot() {
		for _, b := range c.Buckets {
			total0 += b
		}
	}
	for i := 0; i < 1000; i++ {
		observeColdAgeAtExpiry("not_a_cause", "store", int64(i))
		observeColdAgeAtExpiry(coldCauseExpiredTTL, "user-"+strings.Repeat("x", i%7), int64(i))
		observeColdAgeAtExpiry(coldCauseEvictedMaxAge, "store", int64(i)*1000000000) // beyond the last bound: +Inf
	}
	n1, b1 := cells()
	if n1 != n0 || b1 != b0 {
		t.Fatalf("the series grew: %d/%d -> %d/%d", n0, b0, n1, b1)
	}
	var total1 uint64
	for _, c := range ColdAgeAtExpirySnapshot() {
		for _, b := range c.Buckets {
			total1 += b
		}
	}
	if total1-total0 != 1000 {
		t.Fatalf("recorded %d samples, want exactly the 1000 valid ones (an unknown label must record nothing)", total1-total0)
	}
	// The recorder hook is fed once per recorded sample, with the closed labels.
	var seen []string
	SetColdAgeAtExpiryRecorder(func(cause, class string, ageMS int64) { seen = append(seen, cause+"|"+class) })
	t.Cleanup(func() { SetColdAgeAtExpiryRecorder(nil) })
	observeColdAgeAtExpiry("bogus", "store", 1)
	observeColdAgeAtExpiry(coldCauseExpiredTTL, "uaf_override", 1)
	if len(seen) != 1 || seen[0] != "expired_ttl|uaf_override" {
		t.Fatalf("recorder saw %v, want exactly one closed-label sample", seen)
	}
}

func TestIssue1265_Cause_NoIdentityInAnyNewField(t *testing.T) {
	// Every new string surface is a closed token: the causes, the TTL classes,
	// the header and the two span-attribute names.
	for _, c := range coldCauses {
		if strings.ContainsAny(c, "/:@ ") {
			t.Fatalf("cause %q is not a bare token", c)
		}
	}
	for _, c := range cache.TTLClasses {
		if strings.ContainsAny(c.String(), "/:@ -") {
			t.Fatalf("ttl class %q is not a bare token", c.String())
		}
	}
	for _, n := range []string{spanAttrServeAgeAtExpiryMS, spanAttrServeTTLClass, spanAttrServeColdCause} {
		if !strings.HasPrefix(n, "snowplow.serve.") {
			t.Fatalf("span attribute %q is outside snowplow.serve.*", n)
		}
	}
	// The expiry detail type holds an int and a class name, nothing else.
	d := expiryDetail{}
	_, _ = d.ageMS, d.ttlClass
}

func newCauseRecorder() *httptest.ResponseRecorder { return httptest.NewRecorder() }
