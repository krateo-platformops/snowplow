//go:build unit

package dispatchers

// build_not_shared_target_test.go: the rule of build_not_shared_test.go for a stage that
// presents a token made out to its target. A failure of the rule starts with "RED:".

import (
	"context"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/authn"
	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
)

// The first person's token is not there yet. The second one's is asked for all the same,
// and each call carries its own.
func TestBuildNotShared_ATokenForATargetHoldsUpNobodyElse(t *testing.T) {
	for _, kind := range []string{"restaction", "widget"} {
		t.Run(kind, func(t *testing.T) {
			e := nsSetup(t, kind, "", nsSignedIn)
			var asked sync.Map
			come := make(chan struct{})
			give := sync.OnceFunc(func() { close(come) })
			t.Cleanup(give)
			t.Cleanup(func() { api.SetTargetTokens(nil, nil) })
			api.SetTargetTokens(map[string]string{e.src.url: "feed.not-shared"}, func(ctx context.Context, c authn.Caller, _ string) (string, error) {
				asked.Store(c.Username, true)
				select {
				case <-come:
					return "made-for-" + c.Username, nil
				case <-ctx.Done():
					return "", ctx.Err()
				}
			})
			var got [2]<-chan *httptest.ResponseRecorder
			got[0], got[1] = e.firstAndSecond(e.user(nsPeople[0]), e.user(nsPeople[1]))
			nsSoon(t, "the second person's token is asked for while the first one's is not there", func() bool {
				_, ok := asked.Load(nsPeople[1])
				return ok
			})
			give()
			e.free()
			for i, other := range []int{1, 0} {
				body := nsAnswer(t, nsPeople[i], got[i])
				if !strings.Contains(body, "for-Bearer made-for-"+nsPeople[i]) || strings.Contains(body, "made-for-"+nsPeople[other]) {
					t.Errorf("RED: %s has no answer to their own token, or another's: %s", nsPeople[i], psTrunc(body, 400))
				}
			}
		})
	}
}
