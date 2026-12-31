package metrics

import (
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/krateo-platformops/snowplow/internal/authn"
)

type noAuthn struct{}

func (noAuthn) RoundTrip(*http.Request) (*http.Response, error) {
	time.Sleep(30 * time.Millisecond)
	return nil, http.ErrServerClosed
}

// One series per outcome, present at 0 with the cache off too, and nothing but the outcome
// on it. (The duration: EachExchangeIsTimed, in internal/authn.)
func TestTargetTokenOTLP_ByOutcomeAndNothingElse(t *testing.T) {
	t.Setenv("CACHE_ENABLED", "false")
	path := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(path, []byte("own"), 0o600); err != nil {
		t.Fatal(err)
	}
	read := func() map[string]int64 {
		got := map[string]int64{}
		for _, p := range pointsFor(collect1265(t), "snowplow_target_token_exchanges_total") {
			if len(p.attrs) != 1 {
				t.Errorf("RED: attributes %v, want the outcome alone", p.attrs)
			}
			got[p.attrs["outcome"]] = p.value
		}
		return got
	}
	before := read()
	for _, o := range authn.TargetTokenOutcomes {
		if _, ok := before[o]; !ok {
			t.Errorf("RED: no series for %s", o)
		}
	}
	if len(before) != len(authn.TargetTokenOutcomes) {
		t.Errorf("RED: the series are %v", before)
	}
	synctest.Test(t, func(t *testing.T) {
		tt := authn.NewTargetTokens(authn.New("http://authn.example.svc", path).WithHTTPClient(&http.Client{Transport: noAuthn{}}))
		_, _ = tt.Token(t.Context(), authn.Caller{Token: "t", Username: "anna"}, "reports.reporting")
	})
	if after := read(); after[authn.TargetTokenUnavailable] != before[authn.TargetTokenUnavailable]+1 {
		t.Errorf("RED: the failed exchange is not counted: %v", after)
	}
	if own := pointsFor(collect1265(t), "snowplow_caller_token_calls_total"); len(own) != 1 || len(own[0].attrs) != 0 {
		t.Errorf("RED: snowplow_caller_token_calls_total is %v, want one series without attributes", own)
	}
	if !slices.IsSorted(targetTokenBoundsMS) || targetTokenBoundsMS[len(targetTokenBoundsMS)-1] != float64(authn.TargetTokenTimeout.Milliseconds()) {
		t.Errorf("RED: the bounds %v don't end where an exchange does", targetTokenBoundsMS)
	}
}
