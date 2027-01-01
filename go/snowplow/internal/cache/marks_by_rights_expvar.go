// marks_by_rights_expvar.go — the numbers of marks_by_rights.go and marks_check.go, on
// /debug/vars as snowplow_marks_by_rights. All of them only grow, from counting_since on.
package cache

import (
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

const (
	rightsCreate = iota
	rightsChange
	rightsDelete
	rightsUnknown
	rightsKinds
)

var rightsKindNames = [rightsKinds]string{"create", "change", "delete", "unknown"}

func rightsKind(state objectState, mask *eventMask) int {
	switch {
	case state == objAbsent:
		return rightsDelete
	case state != objExists || mask == nil || mask.unknown:
		return rightsUnknown
	case mask.membership:
		return rightsCreate
	}
	return rightsChange
}

// marksCountingSince is the start of this process, when every number below was 0. Another
// value at the next reading says that there was a restart between the two.
var marksCountingSince = time.Now()

// rightsCount is the whole counter, one per tracker.
type rightsCount struct {
	marks     [rightsKinds][rightsReasonCount]atomic.Uint64
	questions atomic.Uint64
	events    atomic.Uint64
	// What the event worker spent: on the decision, and on everything it does for the count
	// BEFORE the first mark of an event is made, in all and for the longest event. Not in it:
	// what the count adds to each mark while it is made (enqueueAs, and enqueued in the
	// refresher's hook). A clock around each mark would cost about as much as what it
	// measures.
	decideNS  atomic.Uint64
	countNS   atomic.Uint64
	longestNS atomic.Uint64
	// unknownStored: "no_identity" although a part was stored. Expected 0.
	unknownStored atomic.Uint64
	panics        atomic.Uint64 // events whose marks were not counted, and answers that were not looked at. Expected 0
	// refreshes with a followed mark, what came of them, and how many of each outcome had
	// another answer than before.
	refreshes [checkSides]atomic.Uint64
	outcomes  [checkSides][checkOutcomes]atomic.Uint64
	different [checkSides][checkOutcomes]atomic.Uint64
	cells     sync.Map // markCellKey -> *markCell
}

// markCell is the outcomes for one side, one type of object and one kind of change. A
// refresh that waited for several types or kinds counts once in each of their cells. There
// are as many types as snowplow watches, and one for all others.
type markCell struct {
	markCellKey
	refreshes [checkOutcomes]atomic.Uint64
	different [checkOutcomes]atomic.Uint64
	// marks are those the refreshes carried. Not for "not_stored": they wait on.
	marks [checkOutcomes]atomic.Uint64
	// events are the changes of objects that made such marks, made is how many marks they
	// made, and most how many the largest of them did. One change can mark thousands of
	// parts: those are thousands of answers and ONE try of the decision.
	events, made, most atomic.Uint64
	// compared are those of the events that an answer was compared for. Each counts once,
	// however many answers were; of several that one answer was for, only the last counts.
	compared atomic.Uint64
}

// event counts one change that made n marks.
func (c *markCell) event(n uint64) {
	c.events.Add(1)
	c.made.Add(n)
	storeMaxSeq(&c.most, n)
}

type markCellKey struct {
	side, kind int
	gvr        schema.GroupVersionResource // zero: a type that is not watched
}

// holds reports whether the cell counts objects of gvr, or may.
func (k markCellKey) holds(gvr schema.GroupVersionResource) bool {
	return k.gvr == gvr || k.gvr == schema.GroupVersionResource{}
}

func (k markCellKey) typeName() string {
	if (k.gvr == schema.GroupVersionResource{}) {
		return dmGVROther
	}
	return k.gvr.String()
}

// markCellOf is the cell for an object event. Which types have one of their own is decided
// where the marks are counted by type (gvrCell).
func (d *DepTracker) markCellOf(side int, gvr schema.GroupVersionResource, kind int) *markCell {
	k := markCellKey{side: side, kind: kind, gvr: gvr}
	if d.dmAttr.gvrCell(gvr) == &d.dmAttr.gvrOther {
		k.gvr = schema.GroupVersionResource{}
	}
	if c, ok := d.rights.cells.Load(k); ok {
		return c.(*markCell)
	}
	c, _ := d.rights.cells.LoadOrStore(k, &markCell{markCellKey: k})
	return c.(*markCell)
}

func (r *rightsCount) count(kind int, reasons []RightsReason, questions uint64, spent time.Duration) {
	r.events.Add(1)
	r.questions.Add(questions)
	r.decideNS.Add(uint64(max(spent, 0)))
	var sums [rightsReasonCount]uint64
	for _, reason := range reasons {
		sums[reason]++
	}
	for reason, n := range sums {
		if n > 0 {
			r.marks[kind][reason].Add(n)
		}
	}
}

// spent is what one event cost before its first mark.
func (r *rightsCount) spent(all time.Duration) {
	ns := uint64(max(all, 0))
	r.countNS.Add(ns)
	storeMaxSeq(&r.longestNS, ns)
}

// outcome counts one answer on one side.
func (r *rightsCount) outcome(side, outcome int, s *sideWaiting, different bool) {
	r.outcomes[side][outcome].Add(1)
	if different {
		r.different[side][outcome].Add(1)
	}
	compared := outcome == checkSame || outcome == checkWrong || outcome == checkWrongAfterFailed
	for _, m := range s.marks {
		if compared && m.last.compared.CompareAndSwap(false, true) {
			m.cell.compared.Add(1)
		}
		m.cell.refreshes[outcome].Add(1)
		if different {
			m.cell.different[outcome].Add(1)
		}
		if outcome != checkNotStored {
			m.cell.marks[outcome].Add(m.n)
		}
	}
}

// MarksByTypeRow is the changes of one type of object and one kind, the marks they made, and
// what came of these. An outcome that is not there is 0.
type MarksByTypeRow struct {
	GVR       string            `json:"gvr"`
	Kind      string            `json:"kind"`
	Events    uint64            `json:"events"`
	Compared  uint64            `json:"events_compared"`
	Made      uint64            `json:"marks_made"`
	Most      uint64            `json:"marks_of_largest_event"`
	Refreshes map[string]uint64 `json:"refreshes"`
	Different map[string]uint64 `json:"different"`
	Marks     map[string]uint64 `json:"marks"`
}

// publish puts the numbers of one side into out, under name and names that begin with it.
func (r *rightsCount) publish(out map[string]any, side int, name string) {
	names := checkOutcomeNames[side]
	refreshes, marks := map[string]uint64{"refreshes_total": r.refreshes[side].Load()}, map[string]uint64{}
	// different: with another mark such a change is expected, without one it is not.
	with, without := r.different[side][checkOtherMark].Load(), uint64(0)
	for i := range checkOutcomes {
		refreshes[names[i]] = r.outcomes[side][i].Load()
		if i != checkNotStored {
			marks[names[i]] = 0
		}
		if i != checkOtherMark {
			without += r.different[side][i].Load()
		}
	}
	events, compared := map[string]uint64{"total": 0}, map[string]uint64{"total": 0}
	for _, kind := range rightsKindNames {
		events[kind], compared[kind] = 0, 0
	}
	rows := []MarksByTypeRow{}
	r.cells.Range(func(_, v any) bool {
		c := v.(*markCell)
		if c.side != side {
			return true
		}
		row := MarksByTypeRow{GVR: c.typeName(), Kind: rightsKindNames[c.kind],
			Events: c.events.Load(), Compared: c.compared.Load(), Made: c.made.Load(), Most: c.most.Load(),
			Refreshes: map[string]uint64{}, Different: map[string]uint64{}, Marks: map[string]uint64{}}
		events["total"] += row.Events // an event has one type and one kind: no event is in two rows
		events[row.Kind] += row.Events
		compared["total"] += row.Compared
		compared[row.Kind] += row.Compared
		for i := range checkOutcomes {
			if n := c.refreshes[i].Load(); n > 0 {
				row.Refreshes[names[i]] = n
			}
			if n := c.different[i].Load(); n > 0 {
				row.Different[names[i]] = n
			}
			if n := c.marks[i].Load(); n > 0 {
				row.Marks[names[i]] = n
				marks[names[i]] += n
			}
		}
		rows = append(rows, row)
		return true
	})
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].GVR != rows[j].GVR {
			return rows[i].GVR < rows[j].GVR
		}
		return rows[i].Kind < rows[j].Kind
	})
	out[name] = refreshes
	out[name+"_different"] = map[string]uint64{"total": with + without, "with_other_mark": with, "without_other_mark": without}
	out[name+"_marks"] = marks
	out[name+"_events"] = events
	out[name+"_events_compared"] = compared
	out[name+"_by_type"] = rows
}

// MarksByRightsExpvar is snowplow_marks_by_rights. Names of types, counts and times only.
func MarksByRightsExpvar() any {
	r := Deps().rights
	total, kinds := map[string]uint64{}, map[string]any{}
	for kind := range rightsKinds {
		by := map[string]uint64{}
		for reason := range rightsReasonCount {
			n := r.marks[kind][reason].Load()
			total[reason.String()] += n // every reason is there from the start
			if n > 0 {
				by[reason.String()] = n
			}
		}
		kinds[rightsKindNames[kind]] = by
	}
	out := map[string]any{
		"counting_since":        marksCountingSince.UTC().Format(time.RFC3339),
		"marks_total_by_reason": total,
		"marks_by_kind":         kinds,
		"no_identity_stored":    r.unknownStored.Load(),
		"events_total":          r.events.Load(),
		"events_not_counted":    r.panics.Load(),
		"questions_total":       r.questions.Load(),
		"decide_ns_total":       r.decideNS.Load(),
		"count_ns_total":        r.countNS.Load(),
		"longest_event_ns":      r.longestNS.Load(),
	}
	r.publish(out, sideLeaveOut, "check")
	r.publish(out, sideControl, "control")
	return out
}
