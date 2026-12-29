//go:build unit

package api

// external_fetch_after_write_test.go: a read that begins when a write with the same Secret
// has ended joins no request that was sent before (external_fetch_flight.go). A failure of
// the rule starts with "RED:".

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
)

func TestReadAfterWrite_JoinsNoRequestFromBeforeIt(t *testing.T) {
	ref := func(name string) *templates.Reference { return &templates.Reference{Name: name, Namespace: "ns"} }
	written := func(name string) func(*externalFetchCache) {
		return func(c *externalFetchCache) { c.noteWritten(ref(name)) }
	}
	refused := func(c *externalFetchCache) {
		c.noteRefused(&outsideRead{secret: "ns/ep", sent: time.Now(), status: http.StatusUnauthorized})
	}
	nothing := func(*externalFetchCache) {}
	for _, tc := range []struct {
		name          string
		before, while func(*externalFetchCache) // before the first request, and while it is on the wire
		anew          bool
	}{
		{"nothing", nothing, nothing, false},
		{"a write", nothing, written("ep"), true},
		{"a write, then a refusal", nothing, func(c *externalFetchCache) { written("ep")(c); refused(c) }, true},
		{"a write before the first request", written("ep"), nothing, false},
		{"a write before the first request, then a refusal", written("ep"), refused, false},
		{"a refusal", nothing, refused, false},
		{"a write with another Secret", nothing, written("other"), false},
		{"a write without a named endpoint", nothing, func(c *externalFetchCache) { c.noteWritten(nil) }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := wireCache(t)
			o := newWireOrigin(t, heldOriginHandler)
			ctx := withStageEndpointRef(context.Background(), ref("ep"))
			// read starts one more reader. It returns when this one has sent its request or has joined one.
			var asked, joined uint64
			read := func(what string, anew bool) <-chan wireResult {
				t.Helper()
				ch := goShared(c, ctx, o.read("token", "/events"))
				if !eventually(10*time.Second, func() bool {
					return uint64(o.requests.Load()) > asked || c.flightJoined.Load() > joined
				}) {
					t.Fatalf("SETUP: %s neither asks nor joins", what)
				}
				asked, joined = uint64(o.requests.Load()), c.flightJoined.Load()
				want := [2]uint64{1, 0}
				switch what {
				case "the second reader":
					want = [2]uint64{1, 1}
				case "the third reader":
					want = [2]uint64{1, 2}
				case "the fourth reader":
					want = [2]uint64{1, 3}
				}
				if anew { // the third one has asked, and nobody else
					want[0]++
					want[1]--
				}
				if got := [2]uint64{asked, joined}; got != want {
					t.Errorf("RED: after %s: %d request(s) sent and %d reader(s) joined, want %d and %d", what, got[0], got[1], want[0], want[1])
				}
				return ch
			}
			tc.before(c)
			chs := []<-chan wireResult{read("the first reader", false), read("the second reader", false)}
			tc.while(c)
			chs = append(chs, read("the third reader", tc.anew), read("the fourth reader", tc.anew))
			o.open1()
			for i, ch := range chs {
				n := 1
				if tc.anew && i >= 2 {
					n = 2
				}
				if body := mustWireOK(t, recvWire(t, ch, fmt.Sprintf("reader %d", i+1)), fmt.Sprintf("reader %d", i+1)); !strings.Contains(body, fmt.Sprintf(`"n":%d,`, n)) {
					t.Errorf("RED: reader %d has %s, want the answer to request %d", i+1, body, n)
				}
			}
		})
	}
}

// The rule at its boundary: a request sent in the same instant can be from before the write.
func TestReadAfterWrite_AtItsBoundary(t *testing.T) {
	sent := time.Now()
	f := &externalFlight{customerStarted: true, sent: sent, joinUntil: sent.Add(time.Hour)}
	for _, tc := range []struct {
		name    string
		written time.Time
		joins   bool
	}{
		{"no write", time.Time{}, true},
		{"1 ns before", sent.Add(-1), true},
		{"at the same time", sent, false},
		{"1 ns after", sent.Add(1), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := f.joinableLocked(sent.Add(time.Second), tc.written, true); got != tc.joins {
				t.Errorf("RED: joinable=%v, want %v", got, tc.joins)
			}
		})
	}
}
