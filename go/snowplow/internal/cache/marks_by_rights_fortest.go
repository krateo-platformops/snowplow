// marks_by_rights_fortest.go — what the tests of marks_by_rights.go need. Production code
// must not call any of it.
package cache

import (
	"context"
	"time"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

// DropRightsMarksForTest leaves out, in front of the refresher, exactly the marks that are
// counted as "leave_out", and tells dropped about each. Install it after StartRefresher.
func DropRightsMarksForTest(dropped func(l1Key string)) (restore func()) {
	d := Deps()
	d.enqueueMu.Lock()
	next := d.enqueueFn
	d.enqueueFn = func(l1Key string, gvr schema.GroupVersionResource) {
		if seen := d.seenOf(l1Key); seen != nil {
			seen.mu.Lock()
			leave := seen.expected != nil && !seen.expected.again && seen.expected.side == sideLeaveOut
			seen.mu.Unlock()
			if leave {
				dropped(l1Key)
				return
			}
		}
		if next != nil {
			next(l1Key, gvr)
		}
	}
	d.enqueueMu.Unlock()
	return func() {
		d.enqueueMu.Lock()
		d.enqueueFn = next
		d.enqueueMu.Unlock()
	}
}

// MarksCheckForTest is the numbers of "check" that are not 0.
func MarksCheckForTest() map[string]uint64 { return marksNumbersForTest("check") }

// MarksControlForTest is the numbers of "control" that are not 0.
func MarksControlForTest() map[string]uint64 { return marksNumbersForTest("control") }

func marksNumbersForTest(group string) map[string]uint64 {
	out := map[string]uint64{}
	for name, n := range MarksByRightsExpvar().(map[string]any)[group].(map[string]uint64) {
		if n > 0 {
			out[name] = n
		}
	}
	return out
}

// RightsOracleForTest is the oracle that is registered, nil if none is.
func RightsOracleForTest() *RightsOracle { return rightsOracle.Load() }

// RightsEdgeForTest is the state of one list edge: "absent", "keep:<reason>" or
// "filtered:<filters>", with "+untracked", "+clock", "+failed" behind it.
func RightsEdgeForTest(l1Key string, dk DepKey) string {
	dsI, ok := Deps().reverse.Load(l1Key)
	if !ok {
		return "absent"
	}
	if _, ok := dsI.(*depSet).deps.Load(dk); !ok {
		return "absent"
	}
	v := dsI.(*depSet).rights.verdict(dk)
	out := "keep:" + v.why.String()
	if v.filtered() {
		out = "filtered:" + v.filters.Value()
	}
	if v.part.Unwatched {
		out += "+untracked"
	}
	if v.part.Clock {
		out += "+clock"
	}
	if v.part.Failed {
		out += "+failed"
	}
	return out
}

// RightsMarksForTest is marks_total_by_reason.
func RightsMarksForTest() map[string]uint64 {
	return MarksByRightsExpvar().(map[string]any)["marks_total_by_reason"].(map[string]uint64)
}

// RightsUnknownStoredForTest is no_identity_stored.
func RightsUnknownStoredForTest() uint64 { return Deps().rights.unknownStored.Load() }

// MarkLeftOutForTest marks the part as an object of gvr that changes now does, when its
// person may not see it: the next refresh has that as a cause.
func MarkLeftOutForTest(l1Key string, gvr schema.GroupVersionResource) {
	d := Deps()
	note := &markNote{side: sideLeaveOut, cell: d.markCellOf(sideLeaveOut, gvr, rightsChange),
		event: depEventKey{gvr: gvr, name: "x"}, decoded: time.Now(), seq: depEventSeq.Load()}
	seen := d.seenOf(l1Key)
	seen.enqueueAs(note, seen.enqueued)
}

// BeginMarksCheckForTest is the begin of a refresh of the part from the queue, and end its end.
func BeginMarksCheckForTest(ctx context.Context, l1Key string) (refresh context.Context, end func()) {
	refresh, c := beginMarksCheck(ctx, l1Key)
	return refresh, c.end
}
