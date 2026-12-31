// watch_signs_serve_test.go: an answer made from a type nothing has been heard of for too
// long says "stale" in the header it already has, whether it was stored or computed for
// this request (cache/watch_signs.go). Driven through the real handlers, with the seams
// of issue1265_customer_serves_test.go.
//
// Faults that turn it red: only stored answers say it; only computed ones do; a computed
// one is still counted cold; the end of a silence during the resolve is missed; the digest
// does not say what the answer said, or the bytes are compared with that in it.
package dispatchers

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

var signsOtherGVR = schema.GroupVersionResource{Group: "signs.krateo.io", Version: "v1", Resource: "others"}

// signsDigest asserts that the digest names the bytes, and says in addition when the answer
// said that it may be old.
func signsDigest(t *testing.T, what string, rec *httptest.ResponseRecorder, old bool) {
	t.Helper()
	want := cache.ContentDigest(rec.Body.Bytes())
	if old {
		want += readAsOldSuffix
	}
	if got := rec.Header().Get(RefreshDigestHeader); got != want {
		t.Fatalf("%s: %s = %q, want %q", what, RefreshDigestHeader, got, want)
	}
}

func TestWatchSigns_7_TheAnswerSaysIt(t *testing.T) {
	for _, tg := range s1265Targets {
		h := tg.name

		t.Run(h+"/stored", func(t *testing.T) {
			e := s1265Setup(t, tg)
			ctx := h1ReqCtx(h1User)
			key := e.warmCell(t, ctx, &cache.ResolvedEntry{RawJSON: []byte(`{"kept":1}` + "\n")})
			cache.Deps().Record(ctx, key, tg.gvr, h1NS, tg.crName)

			cache.SetWatchQuietForTest(signsOtherGVR, true)
			rec := e.serve(ctx, nil)
			s1265Header(t, "another type is quiet", rec, "fresh")
			signsDigest(t, "another type is quiet", rec, false)
			fresh := rec.Header().Get(RefreshDigestHeader)

			cache.SetWatchQuietForTest(tg.gvr, true)
			before := s1265Snap(t)
			rec = e.serve(ctx, nil)
			s1265Header(t, "its type is quiet", rec, "stale")
			signsDigest(t, "its type is quiet", rec, true)
			old := rec.Header().Get(RefreshDigestHeader)
			if rec.Code != http.StatusOK || rec.Body.String() != `{"kept":1}`+"\n" {
				t.Fatalf("status %d body %q: the stored answer must be given as it is", rec.Code, rec.Body.String())
			}
			s1265AssertDelta(t, "its type is quiet", before, map[string]uint64{h + "|stale": 1})

			cache.SetWatchQuietForTest(tg.gvr, false)
			s1265Header(t, "its type is heard again", e.serve(ctx, nil), "fresh")
			for _, c := range []struct {
				held string
				old  bool
			}{{fresh, false}, {old, true}} {
				held := map[string]HeldDigests{key: {Class: h, Digests: []string{c.held}}}
				if b := BehindKeys(ctx, held); len(b) != 0 {
					t.Errorf("a tab that holds %q has the bytes of now and is said to be behind", c.held)
				}
				if _, got := ReadAsOld(held)[key]; got != c.old {
					t.Errorf("a tab that holds %q has read that the answer may be old = %v, want %v", c.held, got, c.old)
				}
			}
			e.wantResolves(t, "three stored answers", 0)
		})

		t.Run(h+"/computed", func(t *testing.T) {
			e := s1265Setup(t, tg)
			cache.SetWatchQuietForTest(tg.gvr, true)
			before := s1265Snap(t)
			rec := e.serve(h1ReqCtx(h1User), nil)
			e.wantResolves(t, "a miss", 1)
			s1265Header(t, "a miss while its type is quiet", rec, "stale")
			s1265Cause(t, "a miss while its type is quiet", rec, "")
			signsDigest(t, "a miss while its type is quiet", rec, true)
			s1265AssertDelta(t, "a miss while its type is quiet", before, map[string]uint64{h + "|stale": 1})
		})

		t.Run(h+"/computed, not stored", func(t *testing.T) {
			e := s1265Setup(t, tg)
			e.requesterDialled.Store(true) // declined by the store
			cache.SetWatchQuietForTest(tg.gvr, true)
			s1265Header(t, "a declined answer", e.serve(h1ReqCtx(h1User), nil), "stale")
		})

		t.Run(h+"/computed, another type is quiet", func(t *testing.T) {
			e := s1265Setup(t, tg)
			cache.SetWatchQuietForTest(signsOtherGVR, true)
			s1265Header(t, "a miss", e.serve(h1ReqCtx(h1User), nil), "cold")
		})

		t.Run(h+"/computed, over before it is written", func(t *testing.T) {
			e := s1265Setup(t, tg)
			cache.SetWatchQuietForTest(tg.gvr, true)
			e.onResolve = func(context.Context) { cache.SetWatchQuietForTest(tg.gvr, false) }
			s1265Header(t, "read during the silence", e.serve(h1ReqCtx(h1User), nil), "stale")
			s1265Header(t, "the next request", e.serve(h1ReqCtx(h1User), nil), "fresh")
		})
	}
}

// An answer that turns out to be made from a stored answer that is known to be stale, and
// that the store declines, is thrown away and the request is run a second time
// (staleWritePoint). What the second run reads counts, from the moment the request began.
//
// Faults that turn it red: the second run does not know the first; it takes its own turn;
// the first run's reads are asked again instead of its own.
func TestWatchSigns_7b_ARequestThatIsRunASecondTime(t *testing.T) {
	for _, tg := range s1265Targets {
		h := tg.name
		for _, c := range []struct {
			name   string
			before bool         // the type is quiet when the request comes
			at     map[int]bool // by run: what becomes of the type while that run resolves
			reads  int          // the run that reads another type, which is quiet all the time; 0: none
			want   string
		}{
			{"quiet all the time", true, nil, 0, "stale"},
			{"over during the first run", true, map[int]bool{1: false}, 0, "stale"},
			{"over during the second run", true, map[int]bool{2: false}, 0, "stale"},
			{"quiet from the second run on", false, map[int]bool{2: true}, 0, "stale"},
			{"heard all the time", false, nil, 0, "cold"},
			{"only the first run reads a quiet type", false, nil, 1, "cold"},
			{"only the second run reads a quiet type", false, nil, 2, "stale"},
		} {
			t.Run(h+"/"+c.name, func(t *testing.T) {
				e := s1265Setup(t, tg)
				t.Cleanup(cache.ResetRefresherForTest)
				e.requesterDialled.Store(true) // declined by the store
				run := 0
				e.onResolve = func(ctx context.Context) {
					run++
					if !cache.StaleServeDisabled(ctx) {
						cache.StaleServeSinkFromContext(ctx).Note("signs-content-cell")
					}
					if run == c.reads {
						cache.Deps().Record(ctx, cache.L1KeyFromContext(ctx), signsOtherGVR, h1NS, "another")
					}
					if quiet, ok := c.at[run]; ok {
						cache.SetWatchQuietForTest(tg.gvr, quiet)
					}
				}
				if c.before {
					cache.SetWatchQuietForTest(tg.gvr, true)
				}
				if c.reads != 0 {
					cache.SetWatchQuietForTest(signsOtherGVR, true)
				}
				before := s1265Snap(t)
				rec := e.serve(h1ReqCtx(h1User), nil)
				e.wantResolves(t, "a request that is run a second time", 2)
				s1265Header(t, "its answer", rec, c.want)
				want := map[string]uint64{h + "|" + c.want: 1}
				if c.want == "cold" {
					want["cold|"+h+"|"+coldCauseNeverStored] = 1
				} else {
					s1265Cause(t, "its answer", rec, "")
				}
				s1265AssertDelta(t, "one request", before, want)
			})
		}
	}
}
