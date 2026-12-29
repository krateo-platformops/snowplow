//go:build unit

package dispatchers

// own_write_test.go: a request through snowplow to a named endpoint that isn't a read ends
// the kept responses got with the same Secret (api/external_response_kept.go), when it has
// ended and however it did. On the real handlers, with the service, the cluster and the
// people of older_response_test.go. A failure of the rule starts with "RED:".

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"k8s.io/apimachinery/pkg/types"
)

// owStage is a stage with the endpoint of the widget's own feed.
func owStage(verb string) map[string]any {
	return map[string]any{
		"name": "write", "verb": verb, "path": "/items/1", "continueOnError": true,
		"endpointRef": map[string]any{"name": k1221EP, "namespace": psAuthnNS},
	}
}

// send is one /call of a RESTAction with only this stage. The service gets exactly one
// request for it, the asked-th since the test began.
func (e *orEnv) send(stage map[string]any, asked int64) {
	e.t.Helper()
	e.ra = k1221RA(stage)
	e.callAs("restaction", e.aliceCtx, "")
	if n := e.src.asked.Load(); n != asked {
		e.t.Fatalf("SETUP: the service got %d request(s) so far, want %d with the one of the stage", n, asked)
	}
}

// owAnswers answers the feed with read and everything else with write.
func owAnswers(read, write http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			read(w, r)
			return
		}
		write(w, r)
	}
}

func owKept(event string) uint64 {
	for _, c := range api.ExternalResponseKeptSnapshot() {
		if c.Outcome == event {
			return c.Count
		}
	}
	return 0
}

func TestOwnWrite_AfterItAnOpeningAsksTheService(t *testing.T) {
	signedIn := owStage(http.MethodPut)
	signedIn["exportJwt"] = true
	for _, c := range []struct {
		name   string
		stage  map[string]any
		answer http.HandlerFunc
	}{
		{"done", owStage(http.MethodDelete), orGood("done")},
		{"failed", owStage(http.MethodPatch), orStatus(http.StatusInternalServerError)},
		{"refused", owStage(http.MethodPost), orStatus(http.StatusForbidden)},
		{"no answer", owStage(http.MethodPost), func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) }},
		{"with the sign-in of the person", signedIn, orGood("done")},
		{"a POST that only reads", owStage(http.MethodPost), orGood("found")},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := orSetup(t, orFeed(""))
			e.first()
			e.want("an opening before the write", e.call(e.aliceCtx, orOpening), "fig-one", 0, 1)
			e.src.says(owAnswers(orGood("fig-two"), c.answer))
			write, refused := owKept("left_write"), owKept("left_refused")
			e.send(c.stage, 2)
			e.want("the opening after it", e.call(e.aliceCtx, orOpening), "fig-two", -1, 3)
			if w, r := owKept("left_write")-write, owKept("left_refused")-refused; w != 1 || r != 0 {
				t.Errorf("RED: counted as left because of a write: %d, and of a refusal: %d; want 1 and 0", w, r)
			}
			// What came after the write is kept again.
			e.src.says(orGood("fig-three"))
			e.want("the next opening", e.call(e.aliceCtx, orOpening), "fig-two", 0, 3)
		})
	}
}

// What the service answers to a read while a write is on its way can be from before it.
func TestOwnWrite_AReadBesideItIsNotKept(t *testing.T) {
	// start runs f and returns when the service has got its request.
	start := func(e *orEnv, all *sync.WaitGroup, asked int64, f func()) {
		e.t.Helper()
		all.Go(f)
		l1646WaitFor(e.t, "the service to get the request", func() bool { return e.src.asked.Load() == asked })
	}
	setup := func(t *testing.T) (e *orEnv, all *sync.WaitGroup, held chan struct{}, free func()) {
		e, all, held = orSetup(t, orFeed("")), &sync.WaitGroup{}, make(chan struct{})
		free = sync.OnceFunc(func() { close(held) })
		t.Cleanup(func() { free(); all.Wait() })
		e.first()
		return e, all, held, free
	}
	t.Run("the read ends after it", func(t *testing.T) {
		e, all, held, free := setup(t)
		e.src.says(owAnswers(orHangs(held), orGood("done")))
		var rec *httptest.ResponseRecorder
		start(e, all, 2, func() { rec = e.call(e.aliceCtx, "") })
		e.send(owStage(http.MethodDelete), 3)
		free()
		all.Wait()
		e.want("the read", rec, "late", -1, 3)
		e.src.says(orGood("fig-two"))
		e.want("the opening after both", e.call(e.aliceCtx, orOpening), "fig-two", -1, 4)
	})
	t.Run("the read ends before it", func(t *testing.T) {
		e, all, held, free := setup(t)
		e.src.says(owAnswers(orGood("fig-two"), orHangs(held)))
		e.ra = k1221RA(owStage(http.MethodDelete))
		start(e, all, 2, func() { e.callAs("restaction", e.aliceCtx, "") })
		e.want("the read", e.call(e.aliceCtx, ""), "fig-two", -1, 3)
		free()
		all.Wait()
		e.src.says(orGood("fig-three"))
		e.want("the opening after both", e.call(e.aliceCtx, orOpening), "fig-three", -1, 4)
	})
}

func TestOwnWrite_OthersStay(t *testing.T) {
	const other = "own-write-other-endpoint"
	elsewhere := owStage(http.MethodDelete)
	elsewhere["endpointRef"] = map[string]any{"name": other, "namespace": psAuthnNS}
	for name, stage := range map[string]map[string]any{
		"a write to another endpoint":   elsewhere,
		"a HEAD to the same endpoint":   owStage(http.MethodHead),
		"a GET of something else there": owStage(http.MethodGet),
	} {
		t.Run(name, func(t *testing.T) {
			e := orSetup(t, orFeed(""))
			ep := e.secrets[k1221EP].DeepCopy()
			ep.Name, ep.UID, ep.ResourceVersion = other, types.UID(t.Name()+"/other"), "v1"
			ep.Data["server-url"] = []byte(e.src.url)
			e.secrets[other] = ep
			e.secret("v1", "")
			e.first()
			api.AgeKeptResponsesForTest(30 * time.Second)
			e.src.says(orGood("fig-two"))
			e.send(stage, 2)
			e.want("the opening after it", e.call(e.aliceCtx, orOpening), "fig-one", 30, 2)
		})
	}
}
