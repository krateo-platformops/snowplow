//go:build unit

package dispatchers

// caller_left_older_response_test.go: a caller that takes an older response when the
// service fails, and leaves while the service holds its answer. The service has not
// failed: the older response is not taken for it and no failure is logged. On the real
// RESTAction handler. A failure of the rule starts with "RED:".

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/snowplow/internal/pagebudget"
)

func TestOlderResponse_ACallerThatLeavesIsNoFailureOfTheService(t *testing.T) {
	e := orSetup(t, orFeed(""))
	e.first()
	for _, words := range []string{"", orSecond} {
		held := make(chan struct{}, 4)
		e.src.says(func(_ http.ResponseWriter, r *http.Request) {
			held <- struct{}{}
			<-r.Context().Done()
		})
		recs := &c1705Records{}
		ctx, cancel := context.WithCancel(pagebudget.WithCustomer(
			xcontext.BuildContext(e.aliceCtx, xcontext.WithLogger(slog.New(recs))), time.Now()))
		answer := make(chan *httptest.ResponseRecorder, 1)
		go func() { answer <- e.callAs("restaction", ctx, words) }()
		select {
		case <-held:
		case <-time.After(10 * time.Second):
			cancel()
			t.Fatal("SETUP: the service was not asked")
		}
		cancel()
		select {
		case rec := <-answer:
			if rec.Code != StatusClientClosedRequest || rec.Body.Len() != 0 || rec.Header().Get("Age") != "" {
				t.Errorf("RED: words %q: a caller that left got %d, Age %q: %s", words, rec.Code, rec.Header().Get("Age"), rec.Body.String())
			}
		case <-time.After(20 * time.Second):
			t.Fatal("RED: the call did not end")
		}
		sites := 0
		recs.mu.Lock()
		for _, r := range recs.recs {
			if r.Message == "api call failed; its last good response is used" || r.Message == "api call response failure" {
				t.Errorf("RED: words %q: the caller left, logged as a failure of the service: %s %s", words, r.Level, r.Message)
			}
			r.Attrs(func(a slog.Attr) bool {
				if a.Key == "site" && a.Value.String() == "stage.external" {
					sites++
				}
				return true
			})
		}
		recs.mu.Unlock()
		if sites != 1 {
			t.Errorf("RED: words %q: %d client_canceled lines of the stage, want 1", words, sites)
		}
	}
}
