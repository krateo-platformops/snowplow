// readset_observer_identity_1759_test.go — #1759: what the read-set observer is told about a call's
// own object and about identity-named Secrets.
package dispatchers

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/krateo-platformops/plumbing/http/response"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/objects"
)

// An edge whose name embeds an identity never reaches the observer in clear: a stage may read a
// Secret named `<user>-clientconfig[-stepup]` or `delegated-<sha256>` (the edge is recorded before the
// dispatch like any other; see the api package's readset_sink_1759_test.go), and redact's rule
// (#1192) replaces the name. A name that is no identity passes unchanged.
func TestReadSetObserver_IdentityNamedSecretEdgesAreRedacted(t *testing.T) {
	var secrets cache.DepKey
	secrets.GVR.Version, secrets.GVR.Resource = "v1", "secrets"
	delegated := "delegated-" + strings.Repeat("ab", 32)
	identityNames := []string{"alice-clientconfig", "alice-clientconfig-stepup", delegated}
	for _, tg := range s1265Targets {
		t.Run(tg.name, func(t *testing.T) {
			e := s1265Setup(t, tg)
			rec := registerReadSetRecorder(t)
			e.onResolve = func(ctx context.Context) {
				key := cache.L1KeyFromContext(ctx)
				for _, n := range append(append([]string{}, identityNames...), "plain-secret") {
					cache.Deps().Record(ctx, key, secrets.GVR, "krateo-system", n)
				}
			}
			e.serve(h1ReqCtx(h1User), nil)
			calls := rec.settle(t)
			if len(calls) != 1 {
				t.Fatalf("want one call, got %v", calls)
			}
			dump := fmt.Sprintf("%+v", calls)
			for _, n := range identityNames {
				if strings.Contains(dump, n) || strings.Contains(dump, "alice") {
					t.Fatalf("the raw identity-bearing name %q reached the observer: %s", n, dump)
				}
			}
			var redacted, plain int
			for _, ed := range calls[0].edges {
				switch ed.Name {
				case "[redacted]":
					redacted++
				case "plain-secret":
					plain++
				}
			}
			if redacted != 1 || plain != 1 { // the three identity names collapse to one redacted edge
				t.Fatalf("want 1 redacted and 1 plain edge, got %d and %d: %v", redacted, plain, calls[0].edges)
			}
		})
	}
}

// The call of a plain object (no RESTAction): the dispatched CR's own coordinate is an edge of its
// call, on a miss and on a hit. A miss's edge is the one pre-declared on the resolve's sink (the CR is
// read before the key exists, so objects.Get records none); a hit's is the self-dep the accepted Put
// recorded.
func TestReadSetObserver_ACallsOwnObjectIsAnEdgeOnAMissAndOnAHit(t *testing.T) {
	for _, tg := range s1265Targets {
		t.Run(tg.name, func(t *testing.T) {
			e := s1265Setup(t, tg)
			rec := registerReadSetRecorder(t)
			ctx := h1ReqCtx(h1User)
			self := cache.DepKey{GVR: tg.gvr, Namespace: h1NS, Name: tg.crName}
			has := func(c readCall1759) bool {
				for _, ed := range c.edges {
					if ed == self {
						return true
					}
				}
				return false
			}
			r := e.serve(ctx, nil) // a miss: cold resolve, Put stored
			s1265Header(t, "a miss", r, "cold")
			miss := rec.settle(t)
			if len(miss) != 1 || !has(miss[0]) {
				t.Fatalf("a miss emitted no edge for its own object %+v: %v", self, miss)
			}
			r = e.serve(ctx, nil) // a hit on the cell the miss stored
			s1265Header(t, "a hit", r, "fresh")
			hit := rec.settle(t)
			if len(hit) != 1 || !has(hit[0]) {
				t.Fatalf("a hit emitted no edge for its own object %+v: %v", self, hit)
			}
		})
	}
}

// A call whose CR cannot be read has no resolve and no edge, so no line.
func TestReadSetObserver_ACallWhoseObjectCannotBeReadEmitsNothing(t *testing.T) {
	for _, tg := range s1265Targets {
		t.Run(tg.name, func(t *testing.T) {
			e := s1265Setup(t, tg)
			rec := registerReadSetRecorder(t)
			restore := setFetchObjectForTest(func(*http.Request) objects.Result {
				return objects.Result{GVR: tg.gvr, Err: response.New(http.StatusNotFound, errors.New("not found"))}
			})
			defer restore()
			r := e.serve(h1ReqCtx(h1User), nil)
			if r.Code != http.StatusNotFound {
				t.Fatalf("setup: want 404, got %d", r.Code)
			}
			if calls := rec.settle(t); len(calls) != 0 {
				t.Fatalf("a call whose object could not be read emitted %v", calls)
			}
		})
	}
}
