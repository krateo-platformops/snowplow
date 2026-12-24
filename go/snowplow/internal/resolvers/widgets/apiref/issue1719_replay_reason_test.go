// issue1719_replay_reason_test.go — #1719: a widget that takes its RESTAction's
// result from a stored one shows the RESTAction's reason, not "plain_record".

package apiref

import (
	"testing"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

func TestIssue1719_WidgetsShowTheReasonOfTheirRESTAction(t *testing.T) {
	for _, tc := range []struct{ mode, filter, want string }{
		{"narrow", `[.s.items[] | {name: .metadata.name, t: now}]`, "jq:now"},
		{"narrow", `[.s.items[] | {name: .metadata.name, x: input}]`, "jq:input"},
		{"all", `[.s.items[] | {name: .metadata.name}]`, cache.CommitWhyStageError},
	} {
		t.Run(tc.want, func(t *testing.T) {
			e := setup765b(t, tc.mode, analyze765b(tc.filter))
			// One widget slices the stored full list, two take the shared result.
			r0 := replays765b()
			e.seed(t, cache.NewSeedResolveMemo(), widgets765b...)
			if d := delta765b(r0, replays765b()); d["full_list/all"] != 1 || d["memo/all"] != 2 {
				t.Fatalf("PRE: want one full_list and two memo replays, got %v", d)
			}
			counts := func() map[string]uint64 {
				out := map[string]uint64{}
				for _, r := range cache.ListInterestAllReasons() {
					out[r.Reason] = r.Count
				}
				return out
			}
			b := counts()
			dk := backingDK765b()
			cache.Deps().OnAdd(dk.GVR, dk.Namespace, backingObj765b)
			if got := delta765b(b, counts()); got[tc.want] != 4 || len(got) != 1 {
				t.Errorf("RED: one event on the list counted %v, want %s 4 (the full list and three widgets)", got, tc.want)
			}
		})
	}
}
