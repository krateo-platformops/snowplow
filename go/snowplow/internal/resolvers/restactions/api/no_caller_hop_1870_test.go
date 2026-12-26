package api

// no_caller_hop_1870_test.go — #1870: a request that carries snowplow's own token
// (cache.NoCallerHop) presents it on its calls to snowplow, does not send a stage
// that would forward it to another server, and says so to the next hop.

import (
	"context"
	"testing"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/snowplow/internal/cache"
)

func TestIssue1870_AHopDoesNotForwardSnowplowsToken(t *testing.T) {
	self, out := n1870Setup(t)
	ctx := cache.WithNoCallerHop(xcontext.BuildContext(context.Background(), xcontext.WithAccessToken(n1870Own)))
	dict, v := n1870Resolve(ctx, n1870Stage("fwd", "out-ep", true), n1870Stage("hop", "self-ep", false))
	if got := out.got("/fwd"); len(got) != 0 {
		t.Fatalf("RED: the hop forwarded snowplow's own token to another host (%d request(s))", len(got))
	}
	n1870NotSent(t, dict, v, "fwdErr")
	got := self.got("/hop")
	if len(got) != 1 || got[0].Get("Authorization") != "Bearer "+n1870Own || got[0].Get(cache.NoCallerHeader) != "1" {
		t.Fatalf("RED: the next hop must get the token and the mark, got %d request(s)", len(got))
	}
}

// A marked hop without a token has none to present, to anybody.
func TestIssue1870_AHopWithoutATokenSendsNothing(t *testing.T) {
	self, out := n1870Setup(t)
	n1870Resolve(cache.WithNoCallerHop(context.Background()), n1870Stage("fwd", "out-ep", true), n1870Stage("hop", "self-ep", false))
	if a, b := len(out.got("/fwd")), len(self.got("/hop")); a != 0 || b != 0 {
		t.Fatalf("RED: a hop without a token sent %d request(s) out and %d to snowplow", a, b)
	}
}

// Every other mark of the resolve is untouched: the hop is still a request.
func TestIssue1870_TheHopMarkOnlyRestrictsTheToken(t *testing.T) {
	hop := cache.WithNoCallerHop(context.Background())
	if !cache.NoCallerHop(hop) || cache.NoCallerHop(context.Background()) {
		t.Fatal("RED: the mark is not what was put on the context")
	}
	if cache.RefDenialOrigin(hop) != cache.RefDenialOriginServe || cache.NonCustomerWriteOrigin(hop) != "" || cache.Inert(hop) {
		t.Fatal("RED: the mark changed more than the token")
	}
}
