// deps_attribution_gvr_1659_test.go — #1659: dirty-marks and the events that
// make them, by the GVR of the changed object.

package cache

import (
	"context"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

var gvrAlerts1659 = schema.GroupVersionResource{Group: "observability.krateo.io", Version: "v1", Resource: "alerts"}

// gvrTracker1659 is a tracker whose watched set is exactly the given GVRs.
func gvrTracker1659(t *testing.T, watched ...schema.GroupVersionResource) (*DepTracker, *ResolvedCacheStore) {
	t.Helper()
	d := newTestDepTracker(t, 1_000)
	store := newResolvedCache(100, 1<<20, time.Hour)
	d.SetStore(store)
	set := map[schema.GroupVersionResource]bool{}
	for _, g := range watched {
		set[g] = true
	}
	d.dmAttr.watched = func(g schema.GroupVersionResource) bool { return set[g] }
	return d, store
}

func gvrRow1659(d *DepTracker, gvr string) DirtyMarkGVRRow {
	for _, r := range d.dirtyMarkGVRSnapshot() {
		if r.GVR == gvr {
			return r
		}
	}
	return DirtyMarkGVRRow{GVR: "<absent>"}
}

func listDeps1659(d *DepTracker, store *ResolvedCacheStore, gvr schema.GroupVersionResource, n int) {
	for i := 0; i < n; i++ {
		k := "L1-" + gvr.Resource + "-" + itoa(i)
		store.put(k, &ResolvedEntry{RawJSON: []byte(`{}`), Inputs: inputsFor(gvr, "ns", "o"+itoa(i))})
		d.RecordList(context.Background(), k, gvr, "ns")
	}
}

// An Alert-like update moves its own series and no other GVR's.
func TestIssue1659_A_OnlyTheChangedGVRMoves(t *testing.T) {
	CompleteRBACSnapshotForTest(t)
	comps := gvrCompositions()
	d, store := gvrTracker1659(t, gvrAlerts1659, comps)
	listDeps1659(d, store, gvrAlerts1659, 1)
	listDeps1659(d, store, comps, 1)

	d.OnObjectEvent(gvrAlerts1659, "ns", "a1", objExists)

	if r := gvrRow1659(d, gvrAlerts1659.String()); r.Events != 1 || r.Marks != 1 {
		t.Fatalf("alerts row = %+v, want events=1 marks=1", r)
	}
	if r := gvrRow1659(d, comps.String()); r.GVR != "<absent>" {
		t.Fatalf("compositions row = %+v after an alerts event, want none", r)
	}
	if r := gvrRow1659(d, dmGVROther); r.Events != 0 || r.Marks != 0 {
		t.Fatalf("other bucket = %+v, want zero", r)
	}
}

// One event fanning out to N cells is 1 event and N marks, on both the object
// path and the type path; the sums equal the global counters.
func TestIssue1659_B_FanOutIsOneEventNMarks(t *testing.T) {
	CompleteRBACSnapshotForTest(t)
	const n = 7
	d, store := gvrTracker1659(t, gvrAlerts1659)
	listDeps1659(d, store, gvrAlerts1659, n)

	d.OnObjectEvent(gvrAlerts1659, "ns", "a1", objExists)
	if r := gvrRow1659(d, gvrAlerts1659.String()); r.Events != 1 || r.Marks != n {
		t.Fatalf("object path: row = %+v, want events=1 marks=%d", r, n)
	}
	d.OnResourceTypeAvailable(gvrAlerts1659)
	if r := gvrRow1659(d, gvrAlerts1659.String()); r.Events != 2 || r.Marks != 2*n {
		t.Fatalf("type path: row = %+v, want events=2 marks=%d", r, 2*n)
	}
	var ev, mk uint64
	for _, r := range d.dirtyMarkGVRSnapshot() {
		ev += r.Events
		mk += r.Marks
	}
	if ev != d.dirtyMarkEventsTotal() || mk != d.dirtyMarkTotal.Load() {
		t.Fatalf("sums events=%d marks=%d, want %d/%d", ev, mk, d.dirtyMarkEventsTotal(), d.dirtyMarkTotal.Load())
	}
}

// An unwatched or unknown GVR goes to the one closed bucket and creates no
// cell, however many distinct ones arrive; the series set stays closed.
func TestIssue1659_C_UnwatchedGoesToTheClosedBucket(t *testing.T) {
	CompleteRBACSnapshotForTest(t)
	d, store := gvrTracker1659(t, gvrAlerts1659)
	other := schema.GroupVersionResource{Group: "x.io", Version: "v1", Resource: "unwatched"}
	listDeps1659(d, store, other, 2)
	d.OnObjectEvent(other, "ns", "o", objExists)
	if r := gvrRow1659(d, dmGVROther); r.Events != 1 || r.Marks != 2 {
		t.Fatalf("other = %+v, want events=1 marks=2", r)
	}
	if r := gvrRow1659(d, other.String()); r.GVR != "<absent>" {
		t.Fatalf("an unwatched GVR got its own series: %+v", r)
	}
	// Unknown (zero) GVR, even if the watched answer were yes.
	dz := newTestDepTracker(t, 10)
	dz.dmAttr.watched = func(schema.GroupVersionResource) bool { return true }
	dz.dmAttr.gvrCell(schema.GroupVersionResource{}).events.Add(1)
	if r := gvrRow1659(dz, dmGVROther); r.Events != 1 || len(dz.dirtyMarkGVRSnapshot()) != 1 {
		t.Fatalf("zero GVR not in the closed bucket alone: %+v", dz.dirtyMarkGVRSnapshot())
	}
	// Cardinality guard: more watched GVRs than the cap -> cap series + other.
	d2 := newTestDepTracker(t, 10)
	d2.dmAttr.watched = func(schema.GroupVersionResource) bool { return true }
	for i := 0; i < dmGVRCap+50; i++ {
		c := d2.dmAttr.gvrCell(schema.GroupVersionResource{Group: "g", Version: "v1", Resource: "r" + itoa(i)})
		c.events.Add(1)
	}
	if got := len(d2.dirtyMarkGVRSnapshot()); got != dmGVRCap+1 {
		t.Fatalf("series = %d, want %d (cap + the closed bucket)", got, dmGVRCap+1)
	}
	if r := gvrRow1659(d2, dmGVROther); r.Events != 50 {
		t.Fatalf("overflow in other = %+v, want 50", r)
	}
}

// The /debug/vars view carries the same rows the OTLP callback ranges.
func TestIssue1659_D_ExpvarView(t *testing.T) {
	m := DirtyMarkAttributionExpvar().(map[string]any)
	if _, ok := m["by_gvr"].([]DirtyMarkGVRRow); !ok {
		t.Fatalf("by_gvr missing or wrong type: %T", m["by_gvr"])
	}
}
