//go:build unit

package dispatchers

// read_after_write_test.go: a plain read that begins right after a write through snowplow,
// while the request of an earlier read is still on the wire to the same service
// (api/external_fetch_flight.go). On the real handlers, with the service, the cluster and
// the people of older_response_test.go. A failure of the rule starts with "RED:".

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"k8s.io/apimachinery/pkg/types"
)

func rwJoined() uint64 {
	for _, c := range api.ExternalFetchFlightSnapshot() {
		if c.Outcome == "joined" {
			return c.Count
		}
	}
	return 0
}

func TestReadAfterWrite_AsksTheServiceAnew(t *testing.T) {
	const other = "read-after-write-other-endpoint"
	for _, c := range []struct {
		name, endpoint string
		anew           bool
	}{
		{"a write to the same endpoint", k1221EP, true},
		{"a write to another endpoint", other, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := orSetup(t, orFeed(""))
			ep := e.secrets[k1221EP].DeepCopy()
			ep.Name, ep.UID, ep.ResourceVersion = other, types.UID(t.Name()+"/other"), "v1"
			ep.Data["server-url"] = []byte(e.src.url)
			e.secrets[other] = ep
			e.secret("v1", "")
			// The service holds the first read back, and answers all others at once.
			held, reads := make(chan struct{}), atomic.Int64{}
			free := sync.OnceFunc(func() { close(held) })
			e.src.says(owAnswers(func(w http.ResponseWriter, r *http.Request) {
				if reads.Add(1) == 1 {
					orHangs(held)(w, r)
					return
				}
				orGood("fig-after")(w, r)
			}, orGood("done")))
			var all sync.WaitGroup
			t.Cleanup(func() { free(); all.Wait() })
			var first *httptest.ResponseRecorder
			all.Go(func() { first = e.call(e.aliceCtx, "") })
			l1646WaitFor(t, "the first read to ask the service", func() bool { return e.src.asked.Load() == 1 })
			write := owStage(http.MethodDelete)
			write["endpointRef"] = map[string]any{"name": c.endpoint, "namespace": psAuthnNS}
			e.send(write, 2)

			// Bob has other rights, so he doesn't wait for Alice's build. The request to the
			// service is the same.
			joined := rwJoined()
			second := make(chan *httptest.ResponseRecorder, 1)
			all.Go(func() { second <- e.call(e.user(psBob), "") })
			l1646WaitFor(t, "the second read to ask, or to join", func() bool {
				return e.src.asked.Load() == 3 || rwJoined() > joined
			})
			if got := rwJoined() == joined; got != c.anew {
				t.Errorf("RED: the second read asks the service itself: %v, want %v", got, c.anew)
			}
			if !c.anew {
				free()
			}
			figure, asked := "late", int64(2)
			if c.anew {
				figure, asked = "fig-after", 3
			}
			select {
			case rec := <-second:
				e.want("the second read", rec, `"title":"`+figure+`|`, -1, asked)
			case <-time.After(5 * time.Second):
				t.Error("RED: the second read waits for the request from before the write")
			}
			free()
			all.Wait()
			e.want("the first read", first, `"title":"late|`, -1, asked)
		})
	}
}
