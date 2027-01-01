// narrow_scope.go — #603 step 2: the per-L1-key scope of the list-interest
// commit, and its ONE decision point.
//
// Every resolve of a cell (a widget with several apiRefs, an apiRef's
// RESTAction, a RESTAction, a RESTAction nested in it) records its list edges
// under ONE L1 key, and the cell's output depends on all of them. Whether an
// event may be skipped for a list edge therefore depends on every read of every
// resolve under the key, and on every edge that reaches the key by replay (a
// memo hit, a slice of the shared full-list cell), not on the resolve that
// recorded the edge.
//
// The scope is installed where the L1 key is established (WithL1KeyContext,
// WithL1KeyContextFromEpoch), so no resolver kind creates its own. It COLLECTS:
//   - the resolves (NarrowRunner) that recorded narrowable edges under the key;
//   - the replayed edges, with the producer's state as an INPUT, never copied
//     through as already decided;
//   - the one fact "some call under the key read an input the dependency graph
//     does not cover" (restactions/api/narrow.go (a')).
//
// Until the key's terminal accepted Put every one of those edges is pending,
// which reads as all: nothing is narrowed before the key's computation is
// complete. At the Put (DepTracker.remarkIfDepsMovedFrom, the one point every
// accepted gen-guarded or boot Put of an L1 key passes) Commit decides them
// together: an edge narrows only when the scope is not untracked and the edge's
// own conditions hold; otherwise it widens with its why. A key that never
// reaches an accepted Put (an error, a declined or cancelled Put) narrows
// nothing.
//
// The same rule holds across computations of one key: the scope that last
// recorded an edge OWNS it (edgeInterest.take). Recording resets a narrowed edge
// to pending, so a re-resolve, a refresher pass and a concurrent /call never
// meet a read set an earlier computation decided, and only the owner's Put may
// narrow it again. A superseded computation's own accepted Put leaves the edge
// pending, never narrowed.
package cache

import (
	"context"
	"reflect"
	"sync"
	"sync/atomic"

	"github.com/krateo-platformops/snowplow/internal/cache/jqinterest"
)

// NarrowDecision is a run's verdict for one of its list edges.
type NarrowDecision struct {
	DK     DepKey
	Narrow bool
	Reads  []jqinterest.Read // when Narrow
	Why    string            // CommitWhy*, when not Narrow
	// Rights: how the run's reads behind this edge were filtered. Independent of
	// the rest (marks_by_rights.go).
	Rights RightsVerdict
}

// NarrowRunner is a resolve that recorded narrowable list edges under the key.
type NarrowRunner interface {
	// NarrowRegistryMissing reports that a GVR the run read an edge on has no
	// informer, so no event of it would ever produce a mark: the scope is
	// untracked. Pure.
	NarrowRegistryMissing() bool
	// NarrowDecide returns the run's verdict for each of its list edges, given
	// whether the scope is untracked. Pure: nothing is applied.
	NarrowDecide(untracked bool) []NarrowDecision
}

type narrowReplay struct {
	dk DepKey
	li *listInterest // the producer's read set (the input to the decision)
}

// NarrowScope is the list-interest commit state shared by every resolve under
// one L1 key.
type NarrowScope struct {
	id        uint64 // the ownership token of the edges this computation records
	key       string
	mu        sync.Mutex
	untracked bool
	committed bool
	runners   []NarrowRunner
	replays   []narrowReplay
	// widgets: the widget templates rendered under this key (#1687), one per
	// widgets.Resolve under it (a nested resolve:true widget shares the key).
	widgets []*jqinterest.Widget
	// rights: the reads no runner reports, and part: what holds for the whole part
	// (marks_by_rights.go).
	rights map[DepKey]RightsVerdict
	part   RightsPart
}

type ctxKeyNarrowScopeType struct{}

var ctxKeyNarrowScope = ctxKeyNarrowScopeType{}

// NewNarrowScope returns a scope for key.
func NewNarrowScope(key string) *NarrowScope {
	return &NarrowScope{id: narrowScopeSeq.Add(1), key: key}
}

var narrowScopeSeq atomic.Uint64

func withNarrowScope(ctx context.Context, key string) context.Context {
	return context.WithValue(ctx, ctxKeyNarrowScope, NewNarrowScope(key))
}

// NarrowScopeFromContext returns the scope WithL1KeyContext installed for key,
// or nil when ctx carries none for that key.
func NarrowScopeFromContext(ctx context.Context, key string) *NarrowScope {
	if ctx == nil {
		return nil
	}
	if sc, _ := ctx.Value(ctxKeyNarrowScope).(*NarrowScope); sc != nil && sc.key == key {
		return sc
	}
	return nil
}

// Register adds a resolve that recorded narrowable edges under the key.
func (s *NarrowScope) Register(r NarrowRunner) {
	s.mu.Lock()
	s.runners = append(s.runners, r)
	s.mu.Unlock()
}

// AddWidget records the templates of a widget rendered under the key, so the
// analysis of every list edge of the key sees the widget's own jq (#1687): a
// clock read or any unprovable construct there is an input the dependency
// graph does not cover. Duplicates (a re-resolve under the same scope) are kept
// once.
func (s *NarrowScope) AddWidget(w *jqinterest.Widget) {
	if s == nil || w == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, have := range s.widgets {
		if reflect.DeepEqual(have, w) {
			return
		}
	}
	s.widgets = append(s.widgets, w)
}

// Widgets returns the widgets recorded under the key (nil for a RESTAction cell).
func (s *NarrowScope) Widgets() []*jqinterest.Widget {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*jqinterest.Widget(nil), s.widgets...)
}

// RegisterNarrowWidget adds w to the narrow scope of ctx's L1 key. A strict
// no-op when ctx carries no scope (cache off, no key) and on an inert resolve.
func RegisterNarrowWidget(ctx context.Context, w *jqinterest.Widget) {
	if Inert(ctx) {
		return
	}
	if l1 := L1KeyFromContext(ctx); l1 != "" {
		NarrowScopeFromContext(ctx, l1).AddWidget(w)
	}
}

// MarkUntracked records that a call under the key read an input no edge covers.
func (s *NarrowScope) MarkUntracked() {
	s.mu.Lock()
	s.untracked = true
	s.part.Unwatched = true
	s.mu.Unlock()
}

// MarkUntrackedButAnswered is MarkUntracked for a read whose runner itself says whether
// what answered it is watched (RightsPart): no list edge narrows, as before.
func (s *NarrowScope) MarkUntrackedButAnswered() {
	s.mu.Lock()
	s.untracked = true
	s.mu.Unlock()
}

// Untracked reports the recorded fact (the informer registry is read at Commit).
func (s *NarrowScope) Untracked() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.untracked
}

func (s *NarrowScope) addReplay(dk DepKey, li *listInterest) {
	s.mu.Lock()
	s.replays = append(s.replays, narrowReplay{dk: dk, li: li})
	s.mu.Unlock()
}

// snapshot returns the collected state and the untracked verdict as it stands.
func (s *NarrowScope) snapshot() (untracked, committed bool, runners []NarrowRunner, replays []narrowReplay) {
	s.mu.Lock()
	untracked, committed = s.untracked, s.committed
	runners = append([]NarrowRunner(nil), s.runners...)
	replays = append([]narrowReplay(nil), s.replays...)
	s.mu.Unlock()
	if !untracked {
		for _, r := range runners {
			if r.NarrowRegistryMissing() {
				untracked = true
				break
			}
		}
	}
	return
}

// Commit settles every collected edge together, once. It is the key's terminal
// accepted Put that calls it (remarkIfDepsMovedFrom); a test stands in for the
// Put by calling it directly.
func (s *NarrowScope) Commit() { s.commit(Deps()) }

func (s *NarrowScope) commit(d *DepTracker) {
	if s == nil || d == nil {
		return
	}
	s.mu.Lock()
	if s.committed {
		s.mu.Unlock()
		return
	}
	s.committed = true
	s.mu.Unlock()
	untracked, _, runners, replays := s.snapshot()
	var decs []NarrowDecision
	for _, r := range runners {
		for _, dec := range r.NarrowDecide(untracked) {
			decs = append(decs, dec)
			if dec.Narrow {
				d.commitListInterestFor(s.id, s.key, dec.DK, dec.Reads)
			} else {
				d.WidenListInterest(s.key, dec.DK, dec.Why)
			}
		}
	}
	for _, rp := range replays {
		if untracked {
			d.widenReplayed(s.key, rp.dk)
			continue
		}
		d.commitReadsFor(s.id, s.key, rp.dk, rp.li.reads)
	}
	rights, part := s.rightsOf(runners, decs)
	d.commitRights(s.id, s.key, rights, part)
}

// EdgeNarrowStatesCtx is EdgeNarrowStates for a PRODUCER whose key has not yet
// reached its Put (a SeedResolveMemo store): the committed state of an edge the
// key's scope still holds pending is the verdict the scope would give it now. A
// receiver takes that state as an input to its own decision, so the answer is a
// property of the producer's computation, not of the producer's Put.
func (d *DepTracker) EdgeNarrowStatesCtx(ctx context.Context, l1Key string, dks []DepKey) []EdgeNarrowState {
	out := d.EdgeNarrowStates(l1Key, dks)
	sc := NarrowScopeFromContext(ctx, l1Key)
	if out == nil || sc == nil {
		return out
	}
	untracked, committed, runners, replays := sc.snapshot()
	if committed {
		return out
	}
	cand := map[DepKey]EdgeNarrowState{}
	var decs []NarrowDecision
	for _, r := range runners {
		for _, dec := range r.NarrowDecide(untracked) {
			decs = append(decs, dec)
			if !dec.Narrow {
				cand[dec.DK] = EdgeNarrowState{reason: rsAll, why: edgeNarrowAllFor(dec.Why).why}
				continue
			}
			cand[dec.DK] = EdgeNarrowState{reason: rsAll, why: edgeNarrowAllFor(CommitWhyRegistryFull).why}
			if li := d.narrow.intern(dec.DK.GVR, dec.Reads); li != nil {
				cand[dec.DK] = EdgeNarrowState{li: li, reason: rsNarrowed}
			}
		}
	}
	for _, rp := range replays {
		if untracked {
			cand[rp.dk] = EdgeNarrowState{reason: rsAll, why: edgeNarrowAllFor(CommitWhyUntrackedStage).why}
		} else if _, ok := cand[rp.dk]; !ok {
			cand[rp.dk] = EdgeNarrowState{li: rp.li, reason: rsNarrowed}
		}
	}
	rights, part := sc.rightsOf(runners, decs)
	for i, dk := range dks {
		if dk.Name != listWildcard {
			out[i].rights = RightsVerdict{part: part}
			continue
		}
		v, known := rights[dk]
		if !known {
			v = out[i].rights
			v.part = v.part.or(part)
		}
		if st, ok := cand[dk]; ok {
			out[i] = st
		}
		out[i].rights = v
	}
	return out
}

// widenReplayed makes a replayed edge all (no verdict is counted: a replay has
// its own counter).
func (d *DepTracker) widenReplayed(l1Key string, dk DepKey) {
	if ei := d.edgeInterestOf(l1Key, dk); ei != nil {
		ei.p.Store(edgeNarrowAllFor(CommitWhyUntrackedStage))
	}
}
