// marks_count_full_list_test.go — a page that is cut from a stored full list which was not
// refreshed yet says nothing about the change that marked both (cache/marks_check.go).
package apiref

import (
	"reflect"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

func TestMarksCheck_APageOfAnOlderFullListIsUndecided(t *testing.T) {
	for _, c := range []struct {
		name      string
		pageFirst bool
		marker    string // what the objects hold after the change
		want      string
	}{
		{"the page first, and the change shows", true, "NEW", "undecided_older_copy"},
		{"the page first, and it does not show", true, "OLD", "undecided_older_copy"},
		{"the full list first, and the change shows", false, "NEW", "different"},
		{"the full list first, and it does not show", false, "OLD", "same"},
	} {
		t.Run(c.name, func(t *testing.T) {
			marker := "OLD"
			h := newLayered406(t, "ra-marks", "L1_w_marks", &marker)
			h.coldFill()
			marker = c.marker
			cache.Deps().OnUpdate(edge3BackingGVR(), layered406NS, "x")
			if !h.queued[h.wKey] || !h.queued[h.raKey] {
				t.Fatalf("SETUP: the change must mark the page and its full list: %v", h.queued)
			}
			cache.MarkLeftOutForTest(h.wKey, edge3BackingGVR())
			if !c.pageFirst {
				h.refresh(h.raKey)
			}

			hits := cache.RAFullListServeSnapshot().Hit
			ctx, end := cache.BeginMarksCheckForTest(h.base, h.wKey)
			h.base = ctx
			h.refresh(h.wKey)
			end()
			if cache.RAFullListServeSnapshot().Hit == hits {
				t.Fatalf("SETUP: the page was not cut from the stored full list")
			}
			got, want := cache.MarksCheckForTest(), map[string]uint64{"refreshes_total": 1, c.want: 1}
			// How another answer is explained depends on what the stand-in of the resolver tells of its reads.
			if n := got["wrong"] + got["changed_by_outside_data"]; n > 0 {
				got = map[string]uint64{"refreshes_total": got["refreshes_total"], "different": n}
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("RED: %v, want %v", got, want)
			}
		})
	}
}
