package apiref

// issue1787_full_list_test.go — #1787: what the event "snowplow now watches this type"
// costs a widget that is cut from a stored full list (#406's harness). Both read a type
// nobody watched yet, and its objects changed before its first LIST. The event marks
// both, and which one the refresher takes first is chance:
//
//	the list first    the list once, the widget once
//	the widget first  the list once, the widget TWICE: first cut from the old list, then
//	                  again because the list was stored with new content (#406)
//	the widget first, and nothing had changed: each once
//
// TestIssue1787_C (dispatchers) counts pages that are not cut from another answer.

import (
	"testing"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

var new1787GVR = schema.GroupVersionResource{Group: "apps.krateo.io", Version: "v1", Resource: "new1787s"}

func TestIssue1787_C_AWidgetCutFromAFullList(t *testing.T) {
	for _, tc := range []struct {
		name        string
		widgetFirst bool
		now         string // what the objects say at the first LIST
		widget      int    // how often the widget is computed again
	}{
		{"list-first", false, "NEW", 1},
		{"widget-first", true, "NEW", 2},
		{"widget-first-nothing-changed", true, "OLD", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			marker := "OLD"
			h := newLayered406(t, "ra-1787-"+tc.name, "L1_w1787_"+tc.name, &marker)
			h.resolve = edge3StubResolveRA(t, &marker, new1787GVR)
			h.coldFill()
			if cache.Global().IsRegistered(new1787GVR) || len(h.queue) != 0 || !h.widgetHas("OLD") {
				t.Fatalf("PRECONDITION: both answers are stored, nobody watches the type and nothing is marked: %v", h.queue)
			}

			marker = tc.now
			cache.Global().EnsureResourceType(new1787GVR)
			cache.Global().WaitTypesWatchedForTest(t, new1787GVR)
			if len(h.queue) != 2 || !h.queued[h.wKey] || !h.queued[h.raKey] {
				t.Fatalf("RED #1787: the event must mark the widget and the list, each once: %v", h.queue)
			}
			first := h.raKey
			if tc.widgetFirst {
				first = h.wKey
			}
			h.drain(first)
			if h.refreshes[h.raKey] != 1 || h.refreshes[h.wKey] != tc.widget {
				t.Errorf("RED #1787: the list was computed %d times and the widget %d times, want 1 and %d",
					h.refreshes[h.raKey], h.refreshes[h.wKey], tc.widget)
			}
			if !h.widgetHas(tc.now) {
				t.Errorf("RED #1787: the widget does not show %s", tc.now)
			}

			// The type is watched: whoever is computed now is computed once.
			before := h.refreshes[h.wKey]
			h.refresh(h.wKey)
			if len(h.queue) != 0 || h.refreshes[h.wKey] != before+1 || !h.widgetHas(tc.now) {
				t.Errorf("RED #1787: a later computation of the widget marked %v", h.queue)
			}
		})
	}
}
