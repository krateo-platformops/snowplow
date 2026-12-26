package dispatchers

// client_left_unstorable_2024_test.go — #2024: a widget goes on without its client
// only for an answer the store can take. With the cache off, no key or no eligible
// key the resolve is not asked to go on: its templates stop with the client, 499.

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
)

func TestIssue2024_WU_AnAnswerNobodyCanUseIsNotFinished(t *testing.T) {
	storeOff := func(t *testing.T) { t.Setenv("RESOLVED_CACHE_ENABLED", "false") }
	for _, c := range []struct {
		name  string
		user  string
		off   func(*testing.T)
		inert bool
		asked bool
	}{
		{"CONTROL: the store can take it", h1User, nil, false, true},
		{"the whole cache is off", h1User, c429CacheOff, false, false},
		{"the store is off", h1User, storeOff, false, false},
		{"the call has no key", h1User, nil, true, false},
		{"the key is not eligible", "nobody-2024", nil, false, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			h1BuildWatcher(t)
			if c.off != nil {
				c.off(t)
			}
			ctx, cancel := context.WithCancel(h1ReqCtx(c.user))
			defer cancel()
			if c.inert {
				ctx = cache.WithInert(ctx)
			}
			cr := h1WidgetUnstructured(nil)
			key, handle, inputs := a548WidgetKey(ctx, cr, nil)
			if can := handle != nil && key != "" && serveFromCacheEligible(inputs); can != c.asked {
				t.Fatalf("PRE: the store can take the answer: %v, want %v", can, c.asked)
			}
			resolves, asked := 0, false
			defer installWidgetFakes(t, cr, func() bool { return true },
				func(_ context.Context, opts widgets.ResolveOptions) (*widgets.Widget, error) {
					resolves, asked = resolves+1, opts.ReadsComplete != nil
					cancel()
					return h1WidgetUnstructured(nil), nil
				})()
			w := httptest.NewRecorder()
			Widgets().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/call", nil).WithContext(ctx))
			if resolves != 1 || w.Code != 499 || w.Body.Len() != 0 {
				t.Fatalf("resolves=%d code=%d body=%q, want one resolve, 499 and no body", resolves, w.Code, w.Body.String())
			}
			if asked != c.asked {
				t.Fatalf("#2024 RED: the resolve was asked to go on without its client: %v, want %v", asked, c.asked)
			}
		})
	}

	// The same through the real resolver: the template's result line.
	const templateLine = "widgetDataTemplate JQ evaluation results"
	for _, c := range []struct {
		name string
		off  bool
		want int
	}{{"CONTROL: the template of an answer to store ends", false, 1}, {"the template of an answer for nobody stops", true, 0}} {
		t.Run(c.name, func(t *testing.T) {
			e := w2024Setup(t, w2024Filter, cmStage1902("")).withRefs()
			e.inTime = true
			if c.off {
				storeOff(t)
			}
			if _, recs := e.stay(t, c681A, ""); recs.count2024(templateLine) != 1 {
				t.Fatalf("PRE: the template of a client that stays ends once, got %d", recs.count2024(templateLine))
			}
			cache.ResetResolvedCacheForTest()
			_, recs := e.leave(t, c681A, "", beforeFilter2024, 1)
			if n := recs.count2024(templateLine); n != c.want {
				t.Fatalf("#2024 RED: %d templates ended for a client that had left, want %d", n, c.want)
			}
			if n := recs.count2024(storeLine2024); n != c.want {
				t.Fatalf("%d answers went to the store rules, want %d", n, c.want)
			}
		})
	}
}
