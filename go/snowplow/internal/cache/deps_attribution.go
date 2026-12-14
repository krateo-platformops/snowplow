// deps_attribution.go — #239: dirty-mark attribution.
//
// dirtyMarkTotal was a single global counter: it could not say whether a
// dirty-mark came from an object event or a type event, from an add/update, a
// delete or a degraded probe, nor which entry CLASS it marked — so a 3× rise
// could not be told apart from benign fan-out. This splits it into two axes:
//
//   EMIT (post-dedup, OTLP-alertable): a {path, cause, class} distribution.
//     path  = object_event | type_event
//     cause = add_update|delete|degraded (object) or crd_add|crd_delete
//             (type). #870 deleted schema_relist and store_repair: a schema
//             widen and a store repair now swap the store in and mark only
//             what changed, through ordinary per-object events.
//     class = self | list_dep | exact_dep
//   SUBMIT (pre-dedup): a per-source count at submitDepEvent (watch |
//     store_swap | reconcile; #870 replaced relist_bridge with store_swap, the
//     swap's per-key deliveries) — the ONLY place "which mechanism submits the
//     most events" is soundly answerable, because the workqueue dedups
//     same-coordinate submits ACROSS sources so the emit site cannot know the
//     submitter.
//
// Plus a fan-out denominator (events that dirty-marked >=1) so mean fan-out =
// dirtyMarkTotal / dirty_mark_events_total, and a /debug/vars-only per-GVR
// per-GVR split (#1659: on /debug/vars AND OTLP; bounded by the watched-GVR
// set plus one closed bucket, see dmAttribution.gvrCells).
//
// SUM INVARIANT BY CONSTRUCTION: recordDirtyMarks is the SINGLE writer of both
// dirtyMarkTotal and the per-bucket counters, bumping them together, so
// Σ buckets == dirtyMarkTotal always. A future emit site that forgot to route
// through here breaks the invariant, which the falsifier pins.

package cache

import (
	"sort"
	"sync"
	"sync/atomic"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

// Attribution label values — also the OTLP attribute strings.
const (
	dmPathObject = "object_event"
	dmPathType   = "type_event"

	dmCauseAddUpdate = "add_update"
	dmCauseDelete    = "delete"
	dmCauseDegraded  = "degraded"
	dmCauseCRDAdd    = "crd_add"
	dmCauseCRDDelete = "crd_delete"
	// dmCauseGroupServed — #1817: the served-group set serves a group a stage
	// was answered "not served" for (DepTracker.OnResourceTypeServed).
	dmCauseGroupServed = "group_served"

	dmClassSelf     = "self"
	dmClassListDep  = "list_dep"
	dmClassExactDep = "exact_dep"

	dmSourceWatch     = "watch"
	dmSourceStoreSwap = "store_swap" // #870: a swap delivery (store_swap.go)
	dmSourceReconcile = "reconcile"

	// dmGVROther is the single closed bucket of the per-GVR split: an
	// unwatched or unknown GVR folds into it.
	dmGVROther = "__other__"
)

// dmBucket is one {path, cause, class} attribution coordinate.
type dmBucket struct{ Path, Cause, Class string }

// DirtyMarkBucket is the exported snapshot row (expvar + OTLP).
type DirtyMarkBucket struct {
	Path  string `json:"path"`
	Cause string `json:"cause"`
	Class string `json:"class"`
	Count uint64 `json:"count"`
}

// dmAttribution holds the #239 counters. byBucket and bySource are populated
// once at construction and never re-keyed, so increments/reads are lock-free.
type dmAttribution struct {
	byBucket     map[dmBucket]*atomic.Uint64
	bySource     map[string]*atomic.Uint64
	events       atomic.Uint64 // events (object or type) that dirty-marked >=1
	unattributed atomic.Uint64 // guard: a class combo not pre-registered; must stay 0

	// #479 1b / #603 PR-0 — the same marks again, split by the ENTRY CLASS of
	// the marked key (restactions | widgets | widgetContent | apistage |
	// raFullList | unknown | unregistered). Closed and pre-registered like
	// byBucket; Σ byEntryClass == dirtyMarkTotal by construction (same writer,
	// counted over the same marked keys).
	// Indexed by dmEntryClassIndex; labels in dmEntryClassLabels.
	byEntryClass [dmEntryClassN]atomic.Uint64

	// #1659 — the same events and marks split by the GVR of the changed
	// object. gvrCells maps schema.GroupVersionResource (a struct key: no
	// string built per event) to *dmGVRCell; a cell is created once per GVR
	// (LoadOrStore) and every later event is a lock-free Load + two atomic
	// adds. Closed set: only GVRs the watcher has an informer for get a cell
	// (watched answers that, once per new GVR); every other GVR folds into
	// the single dmGVROther cell. Cardinality bound: the watched-GVR set,
	// plus one.
	gvrCells sync.Map // schema.GroupVersionResource -> *dmGVRCell
	gvrOther dmGVRCell
	watched  func(schema.GroupVersionResource) bool
}

// dmGVRCell is one GVR's pair: events that dirty-marked >=1 key, and the keys
// they marked. marks/events is that GVR's mean fan-out.
type dmGVRCell struct{ events, marks atomic.Uint64 }

// DirtyMarkGVRRow is the exported per-GVR snapshot row (expvar + OTLP).
type DirtyMarkGVRRow struct {
	GVR    string `json:"gvr"`
	Events uint64 `json:"events"`
	Marks  uint64 `json:"marks"`
}

// Entry-class label values beyond the CacheEntryClass set (RemintClasses).
const (
	// dmEntryClassUnknown — no class was learned for the marked key: it has
	// not been stored since its edges were created (or not yet seen by the
	// try-lock peek), or the tracker has no wired store.
	dmEntryClassUnknown = "unknown"
	// dmEntryClassUnregistered — a stored entry whose CacheEntryClass is not
	// in RemintClasses: a class nobody registered here. Guard; must read 0.
	dmEntryClassUnregistered = "unregistered"

	// dmEntryClassN is the size of the closed label set: unknown, every
	// RemintClasses value, unregistered.
	dmEntryClassN = len(RemintClasses) + 2
	// dmEntryClassUnknownIdx is 0 ON PURPOSE: it is the zero value of an
	// unlearned depSet's class index.
	dmEntryClassUnknownIdx      = 0
	dmEntryClassUnregisteredIdx = uint32(dmEntryClassN - 1)
)

// dmEntryClassLabels maps a class index to its label (the OTLP / expvar value).
var dmEntryClassLabels = func() [dmEntryClassN]string {
	var out [dmEntryClassN]string
	out[dmEntryClassUnknownIdx] = dmEntryClassUnknown
	for i, c := range RemintClasses {
		out[i+1] = c
	}
	out[dmEntryClassUnregisteredIdx] = dmEntryClassUnregistered
	return out
}()

// dmEntryClassIndex folds a raw CacheEntryClass into the closed label set's
// index: "" is unknown, a RemintClasses value is itself, anything else is
// unregistered. Runs at store time (per accepted Put), never per mark.
func dmEntryClassIndex(raw string) uint32 {
	if raw == "" {
		return dmEntryClassUnknownIdx
	}
	for i, c := range RemintClasses {
		if raw == c {
			return uint32(i + 1)
		}
	}
	return dmEntryClassUnregisteredIdx
}

// dmEntryClassCounts is the per-event by-entry-class tally a mark loop fills
// (a fixed array: no map hashing on the per-mark path).
type dmEntryClassCounts [dmEntryClassN]int

// dmValidBuckets is the EXACT set of {path,cause,class} combos the classifier
// can emit. Pre-registering exactly these keeps every increment lock-free and
// lets the sum-invariant falsifier assert Σ buckets == total with no unattributed
// stragglers.
//
//   - object_event: add_update & degraded reach every class; delete never marks
//     self (a self entry is EVICTED on absence, never dirty-marked).
//   - type_event: no self class (a type-scope dep is list or exact); crd_add is
//     list-only (a stale-negative LIST is all a CRD-add can invalidate).
func dmValidBuckets() []dmBucket {
	var out []dmBucket
	for _, c := range []string{dmClassSelf, dmClassListDep, dmClassExactDep} {
		out = append(out, dmBucket{dmPathObject, dmCauseAddUpdate, c})
		out = append(out, dmBucket{dmPathObject, dmCauseDegraded, c})
	}
	out = append(out,
		dmBucket{dmPathObject, dmCauseDelete, dmClassListDep},
		dmBucket{dmPathObject, dmCauseDelete, dmClassExactDep},
		dmBucket{dmPathType, dmCauseCRDAdd, dmClassListDep},
	)
	out = append(out,
		dmBucket{dmPathType, dmCauseCRDDelete, dmClassListDep},
		dmBucket{dmPathType, dmCauseCRDDelete, dmClassExactDep},
		dmBucket{dmPathType, dmCauseGroupServed, dmClassListDep},
		dmBucket{dmPathType, dmCauseGroupServed, dmClassExactDep},
	)
	return out
}

func newDMAttribution() *dmAttribution {
	a := &dmAttribution{
		byBucket: map[dmBucket]*atomic.Uint64{},
		bySource: map[string]*atomic.Uint64{},
		watched:  globalWatches,
	}
	for _, b := range dmValidBuckets() {
		a.byBucket[b] = new(atomic.Uint64)
	}
	for _, s := range []string{dmSourceWatch, dmSourceStoreSwap, dmSourceReconcile} {
		a.bySource[s] = new(atomic.Uint64)
	}
	return a
}

// dirtyMarkCauseForState maps the probe verdict to the object-event cause label.
func dirtyMarkCauseForState(state objectState) string {
	switch state {
	case objAbsent:
		return dmCauseDelete
	case objUnknownDegraded:
		return dmCauseDegraded
	default: // objExists (add/update)
		return dmCauseAddUpdate
	}
}

// dirtyMarkCauseForEventType maps dirtyMarkResourceType's event label to a cause.
func dirtyMarkCauseForEventType(eventType string) string {
	switch eventType {
	case "CRD_ADD":
		return dmCauseCRDAdd
	case "CRD_DELETE":
		return dmCauseCRDDelete
	case "GROUP_SERVED":
		return dmCauseGroupServed
	default:
		return eventType
	}
}

// recordDirtyMarks is the SINGLE writer of dirtyMarkTotal and the per-bucket
// attribution counters — it bumps both together so Σ buckets == dirtyMarkTotal
// by construction. counts maps class -> number of L1 keys dirty-marked under
// (path, cause). It also bumps the fan-out event denominator (once per event
// that marked >=1) and the /debug/vars GVR drill-down.
//
// entryClasses tallies the SAME marked keys by entry-class index (#479 1b), so
// Σ by_entry_class == dirtyMarkTotal holds whenever the caller counted the same
// keys — which the falsifier pins.
func (d *DepTracker) recordDirtyMarks(path, cause string, counts map[string]int, entryClasses *dmEntryClassCounts, gvr schema.GroupVersionResource) {
	if d == nil {
		return
	}
	total := 0
	for class, n := range counts {
		if n <= 0 {
			continue
		}
		total += n
		if c := d.dmAttr.byBucket[dmBucket{path, cause, class}]; c != nil {
			c.Add(uint64(n))
		} else {
			d.dmAttr.unattributed.Add(uint64(n)) // guard: must stay 0
		}
	}
	if total == 0 {
		return
	}
	d.dirtyMarkTotal.Add(uint64(total))
	if entryClasses != nil {
		for i, n := range entryClasses {
			if n > 0 {
				d.dmAttr.byEntryClass[i].Add(uint64(n))
			}
		}
	}
	d.dmAttr.events.Add(1)
	c := d.dmAttr.gvrCell(gvr)
	c.events.Add(1)
	c.marks.Add(uint64(total))
}

// globalWatches reports whether the global watcher has an informer for gvr.
// It takes the watcher's read lock, so gvrCell calls it only for a GVR with no
// cell yet.
func globalWatches(gvr schema.GroupVersionResource) bool {
	return Global().IsRegistered(gvr)
}

// gvrCell returns gvr's cell: lock-free for a GVR already seen. A GVR with no
// cell is asked of watched once; unwatched or unknown (zero), it
// gets the shared closed cell and no entry, so a stream of distinct unwatched
// GVRs cannot grow the map.
func (a *dmAttribution) gvrCell(gvr schema.GroupVersionResource) *dmGVRCell {
	if c, ok := a.gvrCells.Load(gvr); ok {
		return c.(*dmGVRCell)
	}
	if gvr == (schema.GroupVersionResource{}) || a.watched == nil || !a.watched(gvr) {
		return &a.gvrOther
	}
	c, _ := a.gvrCells.LoadOrStore(gvr, new(dmGVRCell))
	return c.(*dmGVRCell)
}

// recordSubmitSource bumps the pre-dedup submit-source counter. Called from
// submitDepEvent (deps_watch.go) BEFORE the workqueue dedups the coordinate.
func (d *DepTracker) recordSubmitSource(source string) {
	if d == nil || d.dmAttr == nil {
		return
	}
	if c := d.dmAttr.bySource[source]; c != nil {
		c.Add(1)
	}
}

// dirtyMarkClass classifies one dirty-marked L1 key. Exact-object beats list
// (collectMatchesWithDep already resolved dk to the most specific bucket), and a
// self-representation entry (its cached OUTPUT is the object itself) is broken
// out from an ordinary exact GET-dependent.
func dirtyMarkClass(dk DepKey, isSelf bool) string {
	return dirtyMarkClassFor(dk.Name == listWildcard, isSelf)
}

// dirtyMarkClassFor is dirtyMarkClass on the one DepKey property it reads:
// whether the key matched only through a list wildcard (#603 PR-0 depMatch).
func dirtyMarkClassFor(listOnly, isSelf bool) string {
	if listOnly {
		return dmClassListDep
	}
	if isSelf {
		return dmClassSelf
	}
	return dmClassExactDep
}

// --- snapshots (expvar + OTLP range the SAME accessors — C7 anti-drift) ------

func (d *DepTracker) dirtyMarkAttributionSnapshot() []DirtyMarkBucket {
	if d == nil || d.dmAttr == nil {
		return nil
	}
	out := make([]DirtyMarkBucket, 0, len(d.dmAttr.byBucket))
	for b, c := range d.dmAttr.byBucket {
		out = append(out, DirtyMarkBucket{b.Path, b.Cause, b.Class, c.Load()})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Path != out[j].Path {
			return out[i].Path < out[j].Path
		}
		if out[i].Cause != out[j].Cause {
			return out[i].Cause < out[j].Cause
		}
		return out[i].Class < out[j].Class
	})
	return out
}

func (d *DepTracker) dirtyMarkByEntryClassSnapshot() map[string]uint64 {
	if d == nil || d.dmAttr == nil {
		return nil
	}
	out := make(map[string]uint64, dmEntryClassN)
	for i := range d.dmAttr.byEntryClass {
		out[dmEntryClassLabels[i]] = d.dmAttr.byEntryClass[i].Load()
	}
	return out
}

func (d *DepTracker) dirtyMarkSubmitSourceSnapshot() map[string]uint64 {
	if d == nil || d.dmAttr == nil {
		return nil
	}
	out := make(map[string]uint64, len(d.dmAttr.bySource))
	for s, c := range d.dmAttr.bySource {
		out[s] = c.Load()
	}
	return out
}

func (d *DepTracker) dirtyMarkEventsTotal() uint64 {
	if d == nil || d.dmAttr == nil {
		return 0
	}
	return d.dmAttr.events.Load()
}

func (d *DepTracker) dirtyMarkUnattributedTotal() uint64 {
	if d == nil || d.dmAttr == nil {
		return 0
	}
	return d.dmAttr.unattributed.Load()
}

// dirtyMarkGVRSnapshot returns every GVR with a cell plus the closed
// dmGVROther row (always present, zero included), sorted by GVR. expvar and
// OTLP range this one slice (C7 anti-drift).
func (d *DepTracker) dirtyMarkGVRSnapshot() []DirtyMarkGVRRow {
	if d == nil || d.dmAttr == nil {
		return nil
	}
	var out []DirtyMarkGVRRow
	d.dmAttr.gvrCells.Range(func(k, v any) bool {
		c := v.(*dmGVRCell)
		out = append(out, DirtyMarkGVRRow{k.(schema.GroupVersionResource).String(), c.events.Load(), c.marks.Load()})
		return true
	})
	sort.Slice(out, func(i, j int) bool { return out[i].GVR < out[j].GVR })
	return append(out, DirtyMarkGVRRow{dmGVROther, d.dmAttr.gvrOther.events.Load(), d.dmAttr.gvrOther.marks.Load()})
}

// --- package-level accessors the metrics/expvar layer ranges over ------------

// DirtyMarkAttributionSnapshot returns the {path,cause,class} distribution of
// dirty-marks (OTLP + /debug/vars). #239.
func DirtyMarkAttributionSnapshot() []DirtyMarkBucket { return Deps().dirtyMarkAttributionSnapshot() }

// DirtyMarkByEntryClassSnapshot returns dirty-marks split by the entry class of
// the marked key (OTLP snowplow_deps_dirty_mark_by_entry_class_total and the
// /debug/vars "by_entry_class" view). #479 1b / #603 PR-0. Σ == dirty_mark_total.
func DirtyMarkByEntryClassSnapshot() map[string]uint64 {
	return Deps().dirtyMarkByEntryClassSnapshot()
}

// DirtyMarkSubmitSourceSnapshot returns the pre-dedup per-source submit counts.
func DirtyMarkSubmitSourceSnapshot() map[string]uint64 { return Deps().dirtyMarkSubmitSourceSnapshot() }

// DirtyMarkEventsTotal returns the number of events that dirty-marked >=1 (the
// fan-out denominator; mean fan-out = dirty_mark_total / this).
func DirtyMarkEventsTotal() uint64 { return Deps().dirtyMarkEventsTotal() }

// DirtyMarkUnattributedTotal returns dirty-marks whose class combo was not
// pre-registered — a classifier bug; must read 0.
func DirtyMarkUnattributedTotal() uint64 { return Deps().dirtyMarkUnattributedTotal() }

// DirtyMarkGVRSnapshot returns events and marks by the GVR of the changed
// object (#1659; OTLP snowplow_deps_dirty_mark_events_by_gvr_total and
// snowplow_deps_dirty_mark_marks_by_gvr_total, and /debug/vars "by_gvr").
// Σ marks == dirty_mark_total and Σ events == dirty_mark_events_total.
func DirtyMarkGVRSnapshot() []DirtyMarkGVRRow { return Deps().dirtyMarkGVRSnapshot() }

// DirtyMarkAttributionExpvar is the /debug/vars view: the OTLP {path,cause,class}
// distribution PLUS the /debug/vars-only per-GVR drill-down, the pre-dedup submit
// sources, the fan-out denominator and the unattributed guard.
func DirtyMarkAttributionExpvar() any {
	return map[string]any{
		"by_bucket":      DirtyMarkAttributionSnapshot(),
		"by_entry_class": DirtyMarkByEntryClassSnapshot(),
		"submit_source":  DirtyMarkSubmitSourceSnapshot(),
		"events_total":   DirtyMarkEventsTotal(),
		"unattributed":   DirtyMarkUnattributedTotal(),
		"by_gvr":         DirtyMarkGVRSnapshot(),
	}
}

// SetDirtyMarkWatchedForTest replaces the "is this GVR watched" answer of the
// process tracker's per-GVR split (#1659) and returns the restore. Cells made
// under the old answer are kept; tests use fresh GVRs.
func SetDirtyMarkWatchedForTest(w func(schema.GroupVersionResource) bool) (restore func()) {
	a := Deps().dmAttr
	old := a.watched
	a.watched = w
	return func() { a.watched = old }
}
