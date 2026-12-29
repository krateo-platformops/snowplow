//go:build unit

package dispatchers

// opening_and_plain_read_test.go: a read that says max-stale and one that doesn't, of the
// same widget at the same moment. The first gets the kept response of the service with its
// age, the second asks the service. With osEnv (older_answer_shared_test.go). A failure of
// the rule starts with "RED:".

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
)

func TestOpeningAndPlainRead_EachGetsItsOwn(t *testing.T) {
	stored := func(e *orEnv, figure string) {
		e.t.Helper()
		if c, ok := e.store.GetNoTouch(e.key(e.aliceCtx)); !ok || !strings.Contains(string(c.RawJSON), figure) {
			e.t.Errorf("RED: the live answer with %q must be the stored one (stored=%v)", figure, ok)
		}
	}
	t.Run("the opening is first", func(t *testing.T) {
		e := osSetup(t, "20")
		recs := e.together(e.aliceCtx, nil, "")
		e.want("the opening", recs[0], `"title":"fig-one|`, 90, 2)
		e.want("the plain read", recs[1], `"title":"fig-two|`, -1, 2)
		stored(e.orEnv, "fig-two")
	})
	t.Run("the plain read is first", func(t *testing.T) {
		e := orSetup(t, orFeed(""))
		e.first()
		cache.Global().WaitQuietForTest(t)
		e.cr.SetAnnotations(map[string]string{externalCacheTTLAnnotation: "20"})
		api.AgeKeptResponsesForTest(90 * time.Second)
		held := make(chan struct{})
		free := sync.OnceFunc(func() { close(held) })
		e.src.says(orHangs(held))
		var all sync.WaitGroup
		t.Cleanup(func() { free(); all.Wait() })
		var plain *httptest.ResponseRecorder
		all.Go(func() { plain = e.call(e.aliceCtx, "") })
		l1646WaitFor(t, "the plain read to ask the service", func() bool { return e.src.asked.Load() == 2 })
		opening := make(chan *httptest.ResponseRecorder, 1)
		all.Go(func() { opening <- e.call(e.aliceCtx, orOpening) })
		select {
		case rec := <-opening:
			e.want("the opening", rec, `"title":"fig-one|`, 90, 2)
		case <-time.After(20 * time.Second):
			t.Fatal("RED: the opening waits for the service through the plain read")
		}
		free()
		all.Wait()
		e.want("the plain read", plain, `"title":"late|`, -1, 2)
		stored(e, "late")
	})
}

// The owner of the widget lets its answer be stored for a minute. Whatever an opening has
// stored, a plain read gets nothing from the service that is older than that.
func TestOpeningAndPlainRead_NeverOlderThanTheOwnerSays(t *testing.T) {
	const minute = 60 * time.Second
	for _, c := range []struct {
		name string
		old  time.Duration
		ends bool
	}{
		{"30 seconds", 30 * time.Second, false},
		{"61 seconds", 61 * time.Second, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := orSetup(t, orFeed(""))
			e.first()
			e.cr.SetAnnotations(map[string]string{externalCacheTTLAnnotation: "60"})
			api.AgeKeptResponsesForTest(c.old)
			e.src.says(orGood("fig-two"))
			if rec := e.call(e.aliceCtx, orOpening); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "fig-one") {
				t.Fatalf("SETUP: the opening must get the kept response, got %d", rec.Code)
			}
			plain := e.call(e.aliceCtx, "")
			if c.ends {
				e.want("the plain read", plain, "fig-two", -1, 2)
				return
			}
			e.want("the plain read", plain, "fig-one", -1, 1)
			if s, ok := e.store.GetNoTouch(e.key(e.aliceCtx)); !ok || s.TTLOverride <= 0 || s.TTLOverride+c.old > minute {
				t.Errorf("RED: a response of %s is served to plain reads beyond the minute (stored=%v)", c.old, ok)
			}
		})
	}
}
