// issue1972_label_belongs_to_the_page_test.go — #1972: X-Snowplow-Serve-Outcome is
// about the body in the answer, not about whatever the store holds a moment later.
//
// A hit takes its cell from the store and writes the label some steps later. A refresh
// that stores a new body between the two also removes the cell's mark, so a label that
// asks for the mark by key then calls the OLD body fresh. These arms hold a request in
// exactly that place, through the real handlers and the real refresher loop, at each of
// the three places that serve a stored cell. Nothing waits on time: the request's own
// ResponseWriter stops it, and channels order the rest.

package dispatchers

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

// s1972Writer runs gap once, at the first use of the header after the refresh key was
// set: the handler has taken its cell, and has not decided the label.
type s1972Writer struct {
	*httptest.ResponseRecorder
	once sync.Once
	gap  func()
}

func (w *s1972Writer) Header() http.Header {
	h := w.ResponseRecorder.Header()
	if h.Get(refreshKeyHeader) != "" {
		w.once.Do(w.gap)
	}
	return h
}

func s1972Body(v string) []byte {
	return []byte(`{"status":{"widgetData":{"v":"` + v + `"},"resourcesRefs":{"items":[]}}}`)
}

func s1972Wait(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(30 * time.Second):
		t.Errorf("PRECONDITION: %s did not happen", what)
	}
}

func s1972StaleServes() (counted int64, ledger uint64) {
	for _, s := range cache.StalePushStatsSnapshot() {
		if s.Layer == cache.StaleLayerL1 {
			ledger = s.Serves
		}
	}
	return cache.ResolvedCacheStatsByStat()["stale_served_total"], ledger
}

func TestIssue1972_TheLabelBelongsToTheServedPage(t *testing.T) {
	sites := []struct {
		name    string
		target  s1265Target
		content bool
	}{
		{"restactions", s1265Targets[0], false},
		{"widgets", s1265Targets[1], false},
		{"widget_content", s1265Targets[1], true},
	}
	moments := []struct {
		name            string // when the refresh lands
		body            string
		label           serveOutcome
		staleServes     int64
		before, between bool
	}{
		{name: "between_taking_the_page_and_its_label", between: true, body: "old", label: serveOutcomeStale, staleServes: 1},
		{name: "before_the_request", before: true, body: "new", label: serveOutcomeFresh},
		{name: "after_the_answer", body: "old", label: serveOutcomeStale, staleServes: 1},
	}
	for _, site := range sites {
		for _, m := range moments {
			t.Run(site.name+"/"+m.name, func(t *testing.T) {
				i187RefresherEnv(t)
				e := s1265Setup(t, site.target)
				if site.content {
					t.Setenv("WIDGET_CONTENT_L1_ENABLED", "true")
				}
				cache.ResetRefresherForTest()
				t.Cleanup(cache.ResetRefresherForTest)
				cache.ResetStalePushForTest()
				t.Cleanup(cache.ResetStalePushForTest)
				ctx := h1ReqCtx(h1User)

				key, handle, inputs := e.key(t, ctx)
				if site.content {
					key, handle, inputs = dispatchWidgetContentKey(ctx,
						h1WidgetGVR.Group, h1WidgetGVR.Version, h1WidgetGVR.Resource, h1NS, h1WName, -1, -1,
						effectiveKeyExtras(ctx, h1WidgetUnstructured(map[string]any{}).Object, nil))
				}
				if handle == nil || inputs == nil {
					t.Fatal("PRECONDITION: no store handle")
				}
				putFixture(handle, key, &cache.ResolvedEntry{RawJSON: s1972Body("old"), Inputs: inputs})

				// The refresh starts, and waits. Once let go it stores the new page; the
				// refresher then removes the mark, and the sample it records says so.
				started, goOn, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
				letGo := sync.OnceFunc(func() { close(goOn) })
				t.Cleanup(letGo)
				begun, ended := sync.OnceFunc(func() { close(started) }), sync.OnceFunc(func() { close(done) })
				cache.RegisterRefreshFunc(inputs.CacheEntryClass, func(ctx context.Context, k string, in cache.ResolvedKeyInputs) error {
					begun()
					<-goOn
					putFixture(handle, k, &cache.ResolvedEntry{RawJSON: s1972Body("new"), Inputs: &in})
					cache.NoteRefreshWrite(ctx, k, true)
					return nil
				})
				cache.SetDirtyToFreshRecorder(func(int64) { ended() })
				t.Cleanup(func() { cache.SetDirtyToFreshRecorder(nil) })
				rctx, cancel := context.WithCancel(context.Background())
				t.Cleanup(cancel)
				cache.StartRefresher(rctx)
				cache.DirtyMarkForTest(key)
				s1972Wait(t, started, "the start of the refresh")
				finish := func() {
					letGo()
					s1972Wait(t, done, "the end of the refresh")
					if cache.InputsMovedSincePut(key) {
						t.Error("PRECONDITION: the refresh ended and the mark is still there")
					}
				}

				counted0, ledger0 := s1972StaleServes()
				if m.before {
					finish()
				}
				inGap := false
				w := &s1972Writer{ResponseRecorder: httptest.NewRecorder(), gap: func() {
					inGap = true
					if m.between {
						finish()
					}
				}}
				e.tg.handler().ServeHTTP(w, httptest.NewRequest("GET", "/call", nil).WithContext(ctx))
				if !m.before && !m.between {
					finish()
				}
				if t.Failed() {
					return
				}
				if !inGap {
					t.Fatal("PRECONDITION: the request was not held between taking the page and its label")
				}
				e.wantResolves(t, "a hit", 0)
				if body := w.Body.String(); !strings.Contains(body, `"`+m.body+`"`) {
					t.Fatalf("the answer holds %s, want the %s page", body, m.body)
				}
				if got := w.ResponseRecorder.Header().Get(ServeOutcomeHeader); got != serveOutcomeNames[m.label] {
					t.Errorf("RED (#1972): the %s page was served as %q, want %q", m.body, got, serveOutcomeNames[m.label])
				}
				counted, ledger := s1972StaleServes()
				if counted-counted0 != m.staleServes {
					t.Errorf("RED (#1972): stale_served_total moved by %d, want %d", counted-counted0, m.staleServes)
				}
				if int64(ledger-ledger0) != m.staleServes {
					t.Errorf("RED (#1972): the stale-push ledger took %d serves, want %d", ledger-ledger0, m.staleServes)
				}
			})
		}
	}
}
