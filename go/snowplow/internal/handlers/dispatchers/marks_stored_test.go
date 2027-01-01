// marks_stored_test.go — the request of a person who reads a part known to be old renews it:
// that answer goes through the check of the marks like one of the refresher's
// (cache/marks_check.go).
package dispatchers

import (
	"log/slog"
	"reflect"
	"strings"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

// The decision is wrong about a thing that the person may see, and the refresh fails. Then the
// person reads the old answer, and their own request stores the one that shows the thing.
func TestMarksStored_ThePersonsRequestThatRepairsAFailedRefresh(t *testing.T) {
	mcLeaveOut = false
	t.Cleanup(func() { mcLeaveOut = true })
	mcWith(t, "own")
	t.Cleanup(func() { joinDemandRevalidations(t) })
	w := newMCWorld(t, []icsIdentity{{"ics-u0", nil}}, nil, []*mcGrant{mcGrantTo("ns-a", "things")})
	if !w.settled("at the start") {
		return
	}
	w.rest()
	right := *cache.RightsOracleForTest()
	wrong := right
	wrong.Allowed = func(string, []string, cache.RightsFilter, string, string, string) (bool, error) {
		return false, nil
	}
	cache.RegisterRightsOracle(wrong)
	t.Cleanup(func() { cache.RegisterRightsOracle(right) })
	cache.RegisterRefreshFunc("restactions", k547RefresherDenied)
	logged, was := &syncBuffer{}, slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(logged, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() { slog.SetDefault(was) })
	before := cache.MarksCheckForTest()

	w.mu.Lock()
	w.put(&mcThing{ns: "ns-a", name: "t0", label: 1, owner: "ns-c"})
	w.mu.Unlock()
	if !k547WaitFor(t, mcWait, "the refresh that fails", func() bool { return cache.MarksCheckForTest()["not_stored"] > before["not_stored"] }) {
		t.Fatalf("SETUP: no refresh of the answer has failed: %v", cache.MarksCheckForTest())
	}
	w.rest()
	if _, err := w.get(w.ids[0], "own"); err != nil {
		t.Fatalf("SETUP: %v", err)
	}
	joinDemandRevalidations(t)
	if got, _ := w.get(w.ids[0], "own"); !strings.Contains(got, "ns-a/t0=1") {
		t.Fatalf("SETUP: the person's request has not renewed the answer: %s", got)
	}
	got := map[string]uint64{}
	for name, n := range cache.MarksCheckForTest() {
		if n > before[name] {
			got[name] = n - before[name]
		}
	}
	if want := map[string]uint64{"refreshes_total": 2, "not_stored": 1, "wrong_after_failed": 1}; !reflect.DeepEqual(got, want) {
		t.Errorf("RED: the answer of the person's request: %v, want %v", got, want)
	}
	if n := strings.Count(logged.String(), `"outcome":"wrong_after_failed"`); n != 1 {
		t.Errorf("RED: %d lines about it, want 1", n)
	}
}
