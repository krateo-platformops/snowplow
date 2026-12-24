// list_interest_reasons.go — #1719 item 1: WHY a list edge reads everything
// ("interest_all"), so why an event on that list refreshes the cell whatever
// changed. Measurement only: no decision reads the reason.
//
// Two closed views over one set of reasons:
//
//   - interest_all_by_reason: the marks kept{interest_all}, by the reason of the
//     edge that was found first. It adds up to kept{interest_all}.
//   - jq_unprovable_by_reason: the resolves whose jq the analysis could not
//     follow, by construct ("jq:now", …). It adds up to the verdict
//     all/jq_unprovable, which keeps its name and its value.
//
// A reason names a jq builtin or a kind of construct, never a function, a stage,
// a module or any other name out of a template (jqinterest.ConstructOf).

package cache

import (
	"sync/atomic"

	"github.com/krateo-platformops/snowplow/internal/cache/jqinterest"
)

const (
	// allWhyPlain: the edge was recorded by a site that names no read set, or
	// replayed from an edge that was one, was still pending or was gone. A replay
	// of an edge with another reason carries that reason along.
	allWhyPlain = "plain_record"
	// allWhyNoEdge: no edge was left on the cell when the mark was classified.
	allWhyNoEdge = "no_edge"

	commitWhyJQPrefix = "jq:"
)

// jqWhyOf maps a construct to its reason, built once.
var jqWhyOf = func() map[string]string {
	m := map[string]string{}
	for _, c := range jqinterest.Constructs() {
		m[c] = commitWhyJQPrefix + c
	}
	return m
}()

// allWhys is the closed set of reasons. An edge holds its index.
var allWhys = func() []string {
	out := []string{allWhyPlain, allWhyNoEdge, CommitWhyStageError, CommitWhyUntrackedStage, CommitWhyNotInformer,
		CommitWhyReadsWholeItem, CommitWhyRegistryFull, CommitWhyListLevelRead, CommitWhyQueryUnapplied, CommitWhyParse}
	for _, c := range jqinterest.Constructs() {
		out = append(out, jqWhyOf[c])
	}
	return out
}()

// allNarrows holds one shared "reads everything" state per reason, in allWhys
// order, so an edge costs the pointer it already had.
var allNarrows = func() []*edgeNarrow {
	out := make([]*edgeNarrow, len(allWhys))
	for i := range allWhys {
		out[i] = &edgeNarrow{all: true, why: uint8(i)}
	}
	return out
}()

var allNarrowByWhy = func() map[string]*edgeNarrow {
	m := make(map[string]*edgeNarrow, len(allWhys))
	for i, w := range allWhys {
		m[w] = allNarrows[i]
	}
	return m
}()

// edgeNarrowAllFor is the shared state for why. A why outside the set reads as
// "jq:other".
func edgeNarrowAllFor(why string) *edgeNarrow {
	if en, ok := allNarrowByWhy[why]; ok {
		return en
	}
	return allNarrowByWhy[commitWhyJQPrefix+jqinterest.ConstructOther]
}

var (
	allWhyPlainIdx  = allNarrowByWhy[allWhyPlain].why
	allWhyNoEdgeIdx = allNarrowByWhy[allWhyNoEdge].why
)

// ListInterestReason is one reason's count.
type ListInterestReason struct {
	Reason string
	Count  uint64
}

// ListInterestAllReasons returns every reason of the kept{interest_all} marks,
// zeros included.
func ListInterestAllReasons() []ListInterestReason {
	n := Deps().narrow
	out := make([]ListInterestReason, len(allWhys))
	for i, w := range allWhys {
		out[i] = ListInterestReason{Reason: w, Count: n.interestAll[i].Load()}
	}
	return out
}

// ListInterestUnprovableReasons returns the resolves the analysis could not
// follow, by construct, zeros included.
func ListInterestUnprovableReasons() []ListInterestReason {
	n := Deps().narrow
	cs := jqinterest.Constructs()
	out := make([]ListInterestReason, 0, len(cs))
	for _, c := range cs {
		r := ListInterestReason{Reason: jqWhyOf[c]}
		if v, ok := n.verdicts.Load(commitVerdictKey{CommitVerdictAll, r.Reason}); ok {
			r.Count = v.(*atomic.Uint64).Load()
		}
		out = append(out, r)
	}
	return out
}

func listInterestReasonMap(rs []ListInterestReason) map[string]uint64 {
	out := make(map[string]uint64, len(rs))
	for _, r := range rs {
		out[r.Reason] = r.Count
	}
	return out
}
