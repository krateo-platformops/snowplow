//go:build unit

package dispatchers

// older_answer_signs_test.go: an answer that is handed to those who wait for it
// (older_answer_shared_test.go) says to each of them whether it may be old because nothing
// is heard of a type it was made from (cache/watch_signs.go).
//
// Faults that turn it red: who waited does not say it; only its own turn counts, or only its
// own reads.

import (
	"net/http/httptest"
	"testing"

	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

func TestOlderAnswer_SaysThatItMayBeOld(t *testing.T) {
	for _, c := range []struct {
		name           string
		gvr            schema.GroupVersionResource
		before, during bool // the type is quiet before the first opening; when the first has read everything
		want           string
	}{
		{"quiet all the time", psConfigmapsGVR, true, true, "stale"},
		{"over when the first has read everything", psConfigmapsGVR, true, false, "stale"},
		{"quiet from then on", psConfigmapsGVR, false, true, "stale"},
		{"a type it was not made from", signsOtherGVR, true, true, "cold"},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := osSetup(t, "20")
			if c.before {
				cache.SetWatchQuietForTest(c.gvr, true)
			}
			late := make(chan *httptest.ResponseRecorder, 1)
			recs := e.together(e.aliceCtx, func() {
				if c.during != c.before {
					cache.SetWatchQuietForTest(c.gvr, c.during)
				}
				// This one begins only now.
				waiting := buildJoinWaiting.Load()
				go func() { late <- e.call(e.aliceCtx, orOpening) }()
				l1646WaitFor(t, "a later opening to wait too", func() bool { return buildJoinWaiting.Load() > waiting })
			}, orOpening)
			for what, rec := range map[string]*httptest.ResponseRecorder{"the first": recs[0], "who waited": recs[1], "who came later": <-late} {
				e.want(what, rec, `"title":"fig-one|`, 90, 1)
				if got := rec.Header().Get(ServeOutcomeHeader); got != c.want {
					t.Errorf("RED: %s says %q, want %q", what, got, c.want)
				}
				if cause := rec.Header().Get(ServeCauseHeader); (cause != "") != (c.want == "cold") {
					t.Errorf("RED: %s says %q and gives the cause %q", what, c.want, cause)
				}
			}
			e.wantComputed("three openings", 1)
		})
	}
}
