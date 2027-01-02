// marks_by_rights_test.go — which marks could be left out, and that all are made, with an oracle
// the test controls. The same decision against the real one, over random histories:
// handlers/dispatchers/marks_count_test.go.
package cache

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/cache/jqinterest"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

var (
	mcGVR    = schema.GroupVersionResource{Group: "things.krateo.io", Version: "v1", Resource: "things"}
	mcAll    = DepKey{GVR: mcGVR, Name: listWildcard}
	mcInNS   = DepKey{GVR: mcGVR, Namespace: "ns-a", Name: listWildcard}
	mcFilter = RightsFilter{Verb: "get", Group: "things.krateo.io", Resources: []string{"things"}}
)

type mcEnv struct {
	t       *testing.T
	d       *DepTracker
	rec     *markRecorder
	allowed map[string]bool // resource/namespace
	err     error
	class   string
	during  func() // runs inside a question
	asked   []string
}

func newMCEnv(t *testing.T) *mcEnv {
	t.Helper()
	t.Setenv("CACHE_ENABLED", "true")
	t.Setenv("RESOLVED_CACHE_ENABLED", "true")
	t.Cleanup(withCleanDepWatch(t))
	e := &mcEnv{t: t, d: Deps(), rec: &markRecorder{}, allowed: map[string]bool{}, class: "c1"}
	e.d.SetRefreshHook(e.rec.hook)
	e.oracle()
	prev := LiveRBACSnapshot()
	PublishRBACSnapshotForTest(&RBACSnapshot{Synced: true})
	t.Cleanup(func() { PublishRBACSnapshotForTest(prev) })
	t.Cleanup(SetDirtyMarkWatchedForTest(func(gvr schema.GroupVersionResource) bool { return gvr == mcGVR }))
	return e
}

func (e *mcEnv) oracle() {
	prev := rightsOracle.Load()
	e.t.Cleanup(func() { rightsOracle.Store(prev) })
	RegisterRightsOracle(RightsOracle{
		Class: func(string, []string) IdentityClass { return IdentityClass{SubjectBindingSet: e.class} },
		Allowed: func(_ string, _ []string, f RightsFilter, resource, namespace, _ string) (bool, error) {
			e.asked = append(e.asked, resource+"/"+namespace)
			if e.during != nil {
				e.during()
			}
			return e.allowed[resource+"/"+namespace], e.err
		},
	})
}

// mcRun is a resolve that reports the reads it recorded.
type mcRun struct {
	decs []NarrowDecision
	part RightsPart
}

func (r *mcRun) NarrowDecide(bool) []NarrowDecision { return r.decs }
func (r *mcRun) NarrowRegistryMissing() bool        { return false }
func (r *mcRun) RightsPart() RightsPart             { return r.part }

func mcInputs(key string) *ResolvedKeyInputs {
	return &ResolvedKeyInputs{CacheEntryClass: "restactions", Name: key, SubjectBindingSet: "c1", RepresentativeUsername: "someone"}
}

// begin starts a computation of key; the returned func is its accepted Put.
func (e *mcEnv) begin(key string, clock bool, reads map[DepKey]RightsVerdict) (context.Context, func()) {
	ctx := WithL1KeyContext(context.Background(), key)
	run := &mcRun{part: RightsPart{Clock: clock}}
	for dk, v := range reads {
		e.d.RecordListNarrowable(ctx, key, dk.GVR, dk.Namespace)
		run.decs = append(run.decs, NarrowDecision{DK: dk, Why: CommitWhyStageError, Rights: v})
	}
	sc := NarrowScopeFromContext(ctx, key)
	sc.Register(run)
	return ctx, func() { sc.Commit(); e.d.noteStoredFor(key, mcInputs(key)) }
}

func (e *mcEnv) part(key string, reads map[DepKey]RightsVerdict) {
	_, put := e.begin(key, false, reads)
	put()
}

// event sends one object event in ns-a and returns how the marks were counted. marked is
// how many keys must have been marked.
func (e *mcEnv) event(marked int) map[string]uint64 {
	return e.eventAs(marked, objExists, 0)
}

func (e *mcEnv) eventAs(marked int, state objectState, moved installChange) map[string]uint64 {
	e.t.Helper()
	return e.eventWith(marked, state, &eventMask{membership: true}, moved)
}

func (e *mcEnv) eventWith(marked int, state objectState, mask *eventMask, moved installChange) map[string]uint64 {
	e.t.Helper()
	before := RightsMarksForTest()
	e.rec.take()
	e.d.onObjectEventMasked(mcGVR, "ns-a", "x", state, mask, moved)
	if got := e.rec.take(); len(got) != marked {
		e.t.Fatalf("RED: %d parts were marked, want %d (%v)", len(got), marked, got)
	}
	out := map[string]uint64{}
	for k, v := range RightsMarksForTest() {
		if v > before[k] {
			out[k] = v - before[k]
		}
	}
	return out
}

func (e *mcEnv) want(what string, got map[string]uint64, want map[string]uint64) {
	e.t.Helper()
	if !reflect.DeepEqual(got, want) {
		e.t.Errorf("RED: %s: counted %v, want %v", what, got, want)
	}
}

func mcOne(r RightsReason) map[string]uint64 { return map[string]uint64{r.String(): 1} }

func TestMarksCount_EveryReasonIsFound(t *testing.T) {
	f := RightsFiltered(mcFilter)
	for _, c := range []struct {
		name  string
		reads map[DepKey]RightsVerdict
		clock bool
		with  func(e *mcEnv, ctx context.Context)
		after func(e *mcEnv)
		want  RightsReason
	}{
		{name: "nobody is asked for: leave out", reads: map[DepKey]RightsVerdict{mcAll: f}, want: RightsLeaveOut},
		{name: "allowed", reads: map[DepKey]RightsVerdict{mcAll: f}, after: func(e *mcEnv) { e.allowed["things/ns-a"] = true }, want: RightsAllowed},
		{name: "the question fails", reads: map[DepKey]RightsVerdict{mcAll: f}, after: func(e *mcEnv) { e.err = errors.New("x") }, want: RightsNoAnswer},
		{name: "a read without a filter", reads: map[DepKey]RightsVerdict{mcAll: f.And(RightsKept(RightsUnfiltered))}, want: RightsUnfiltered},
		{name: "both list keys match and one is unfiltered", reads: map[DepKey]RightsVerdict{mcAll: f, mcInNS: RightsKept(RightsUnfiltered)}, want: RightsUnfiltered},
		{name: "another field", reads: map[DepKey]RightsVerdict{mcAll: RightsKept(RightsOtherField)}, want: RightsOtherField},
		{name: "a filter cut short", reads: map[DepKey]RightsVerdict{mcAll: RightsKept(RightsFilterCut)}, want: RightsFilterCut},
		{name: "the clock", reads: map[DepKey]RightsVerdict{mcAll: f}, clock: true, want: RightsClock},
		{name: "a widget's clock", reads: map[DepKey]RightsVerdict{mcAll: f}, with: func(_ *mcEnv, ctx context.Context) {
			RegisterNarrowWidget(ctx, &jqinterest.Widget{DataTemplates: []string{"${ now | todate }"}})
		}, want: RightsClock},
		{name: "something no event covers", reads: map[DepKey]RightsVerdict{mcAll: f}, with: func(_ *mcEnv, ctx context.Context) {
			NarrowScopeFromContext(ctx, L1KeyFromContext(ctx)).MarkUntracked()
		}, want: RightsUntracked},
		{name: "untracked is looked at last", reads: map[DepKey]RightsVerdict{mcAll: f}, with: func(_ *mcEnv, ctx context.Context) {
			NarrowScopeFromContext(ctx, L1KeyFromContext(ctx)).MarkUntracked()
		}, after: func(e *mcEnv) { e.allowed["things/ns-a"] = true }, want: RightsAllowed},
		{name: "a call failed for a reason of its own", reads: map[DepKey]RightsVerdict{mcAll: f}, with: func(_ *mcEnv, ctx context.Context) {
			NarrowScopeFromContext(ctx, L1KeyFromContext(ctx)).Register(&mcRun{part: RightsPart{Failed: true}})
		}, want: RightsStageError},
		{name: "somebody waits for the next refresh", reads: map[DepKey]RightsVerdict{mcAll: f}, after: func(e *mcEnv) {
			was := swapLedger.byKey["k"]
			swapLedger.byKey["k"] = map[*ledgerEntry]struct{}{{}: {}}
			e.t.Cleanup(func() {
				if swapLedger.byKey["k"] = was; was == nil {
					delete(swapLedger.byKey, "k")
				}
			})
		}, want: RightsAwaited},
		{name: "what is installed, answered here", reads: map[DepKey]RightsVerdict{mcAll: f}, with: func(_ *mcEnv, ctx context.Context) {
			NarrowScopeFromContext(ctx, L1KeyFromContext(ctx)).MarkUntrackedButAnswered()
		}, want: RightsLeaveOut},
		{name: "a plain record in the computation", reads: map[DepKey]RightsVerdict{mcAll: f}, with: func(e *mcEnv, ctx context.Context) {
			e.d.RecordList(ctx, L1KeyFromContext(ctx), mcGVR, "")
		}, want: RightsPlain},
		{name: "a plain record outside any computation", reads: map[DepKey]RightsVerdict{mcAll: f}, after: func(e *mcEnv) {
			e.d.RecordList(context.Background(), "k", mcGVR, "")
		}, want: RightsPlain},
		{name: "the identity is not in the class any more", reads: map[DepKey]RightsVerdict{mcAll: f}, after: func(e *mcEnv) { e.class = "c2" }, want: RightsClassMoved},
		{name: "the snapshot is not complete", reads: map[DepKey]RightsVerdict{mcAll: f}, after: func(e *mcEnv) {
			PublishRBACSnapshotForTest(&RBACSnapshot{})
		}, want: RightsSnapshot},
		{name: "the snapshot changes during the question", reads: map[DepKey]RightsVerdict{mcAll: f}, after: func(e *mcEnv) {
			e.during = func() { PublishRBACSnapshotForTest(&RBACSnapshot{Synced: true}) }
		}, want: RightsSnapshot},
		{name: "everybody's part", reads: map[DepKey]RightsVerdict{mcAll: f}, after: func(e *mcEnv) {
			e.d.noteStoredFor("k", &ResolvedKeyInputs{CacheEntryClass: CacheEntryClassApistage})
		}, want: RightsIdentityFree},
		{name: "a dependency by name", reads: map[DepKey]RightsVerdict{mcAll: f}, after: func(e *mcEnv) {
			e.d.Record(context.Background(), "k", mcGVR, "ns-a", "x")
		}, want: RightsExact},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newMCEnv(t)
			ctx, put := e.begin("k", c.clock, c.reads)
			if c.with != nil {
				c.with(e, ctx)
			}
			put()
			if c.after != nil {
				c.after(e)
			}
			e.want(c.name, e.event(1), mcOne(c.want))
		})
	}
	t.Run("the event", func(t *testing.T) {
		e := newMCEnv(t)
		e.part("k", map[DepKey]RightsVerdict{mcAll: f})
		e.want("a deletion", e.eventAs(1, objAbsent, 0), mcOne(RightsLeaveOut))
		e.want("a state nobody knows", e.eventAs(1, objUnknownDegraded, 0), mcOne(RightsDegraded))
		e.want("a repair", e.eventWith(1, objExists, unknownMask(), 0), mcOne(RightsNoTransition))
		e.want("nobody said what changed", e.eventWith(1, objAbsent, nil, 0), mcOne(RightsNoTransition))
		e.want("what is installed changed too", e.eventAs(1, objExists, typeAnswerMoved), mcOne(RightsTypeEvent))
	})
}

// The store's note reaches only a part that has edges at its Put. A shared list records
// its edge after its Put, and a part whose edges were stripped and recorded again has a
// new edge set: whose part it is must be known all the same.
func TestMarksCount_APartIsKnownWhenItsEdgesComeLater(t *testing.T) {
	e := newMCEnv(t)
	store := ResolvedCache()
	if store == nil {
		t.Fatalf("SETUP: no store")
	}
	e.d.SetStore(store)
	put := func(key, class string) {
		in := mcInputs(key)
		in.CacheEntryClass = class
		if !store.put(key, &ResolvedEntry{RawJSON: []byte(`{}`), Inputs: in}) {
			t.Fatalf("SETUP: the store refused %s", key)
		}
	}
	edges := func(key string) { // as part() does, without its note
		ctx := WithL1KeyContext(context.Background(), key)
		e.d.RecordListNarrowable(ctx, key, mcGVR, "")
		sc := NarrowScopeFromContext(ctx, key)
		sc.Register(&mcRun{decs: []NarrowDecision{{DK: mcAll, Why: CommitWhyStageError, Rights: RightsFiltered(mcFilter)}}})
		sc.Commit()
	}
	put("mc-late-shared", CacheEntryClassApistage)
	e.d.RecordList(context.Background(), "mc-late-shared", mcGVR, "")
	e.want("a shared list", e.event(1), mcOne(RightsIdentityFree))
	e.d.RemoveL1Key("mc-late-shared")
	put("mc-late-own", "restactions")
	edges("mc-late-own")
	e.want("somebody's part", e.event(1), mcOne(RightsLeaveOut))
	e.d.RemoveL1Key("mc-late-own")
	edges("mc-late-own")
	e.want("the same with its edges made anew", e.event(1), mcOne(RightsLeaveOut))
	e.d.RemoveL1Key("mc-late-own")
	edges("mc-never-stored")
	e.want("a part that is not stored", e.event(1), mcOne(RightsNoIdentity))
}

// A computation that has begun may already have read what it will store: until its Put,
// the part's edges are open, and only the computation that recorded them last closes them.
func TestMarksCount_AnOpenComputationKeepsTheMark(t *testing.T) {
	e := newMCEnv(t)
	reads := map[DepKey]RightsVerdict{mcAll: RightsFiltered(mcFilter)}
	_, put1 := e.begin("k", false, reads)
	e.d.noteStoredFor("k", mcInputs("k"))
	e.want("before the first Put", e.event(1), mcOne(RightsPending))
	put1()
	e.want("after it", e.event(1), mcOne(RightsLeaveOut))
	_, put2 := e.begin("k", false, reads)
	e.want("while it is computed again", e.event(1), mcOne(RightsPending))
	_, put3 := e.begin("k", false, reads)
	put2()
	e.want("after the Put of the earlier of two computations", e.event(1), mcOne(RightsPending))
	put3()
	e.want("after the Put of the later one", e.event(1), mcOne(RightsLeaveOut))
}

// All filters and all their resources are asked, each question once per class.
func TestMarksCount_EveryResourceIsAskedOncePerClass(t *testing.T) {
	e := newMCEnv(t)
	set := RightsFiltered(RightsFilter{Verb: "get", Group: "checks.krateo.io", Resources: []string{"c2", "c1"}})
	e.part("k1", map[DepKey]RightsVerdict{mcAll: set})
	e.part("k2", map[DepKey]RightsVerdict{mcAll: RightsFiltered(RightsFilter{Verb: "get", Group: "checks.krateo.io", Resources: []string{"c1", "c2"}})})
	e.want("nothing allowed", e.event(2), map[string]uint64{"leave_out": 2})
	if want := []string{"c1/ns-a", "c2/ns-a"}; !reflect.DeepEqual(e.asked, want) {
		t.Errorf("RED: asked %v, want %v: the same set of one class is asked once", e.asked, want)
	}
	e.allowed["c2/ns-a"] = true
	e.want("the last resource allowed", e.event(2), map[string]uint64{"allowed": 2})
	e.allowed = map[string]bool{"things/ns-a": true}
	e.part("k1", map[DepKey]RightsVerdict{mcAll: set.And(RightsFiltered(mcFilter))})
	e.want("the second filter of one part allows", e.event(2), map[string]uint64{"allowed": 1, "leave_out": 1})
}

// One event asks each question once: for every set of rights and every resource, however
// many people, parts, lists and sets of filters lead to it. The next event asks again.
func TestMarksCount_EachQuestionIsAskedOnceAnEvent(t *testing.T) {
	one := RightsFiltered(mcFilter)
	two := RightsFiltered(RightsFilter{Verb: mcFilter.Verb, Group: mcFilter.Group, Resources: []string{"parts", "things"}})
	parts := []map[DepKey]RightsVerdict{{mcAll: one}, {mcAll: two}, {mcAll: one.And(two)}, {mcAll: two, mcInNS: one}}
	const people, resources = 2, 2
	for _, sets := range []int{250, 1000} {
		t.Run(fmt.Sprintf("%d sets of rights", sets), func(t *testing.T) {
			e := newMCEnv(t)
			setOf := func(person string) string {
				set, _, _ := strings.Cut(person, "/")
				return set
			}
			asked := map[string]int{}
			RegisterRightsOracle(RightsOracle{ // newMCEnv puts back what was
				Class: func(person string, _ []string) IdentityClass {
					return IdentityClass{SubjectBindingSet: setOf(person)}
				},
				Allowed: func(person string, _ []string, f RightsFilter, resource, namespace, name string) (bool, error) {
					asked[strings.Join([]string{setOf(person), f.Verb, f.Group, resource, namespace, name}, " ")]++
					return false, nil
				},
			})
			for s := range sets {
				for p := range people {
					for i, reads := range parts {
						key, set := fmt.Sprintf("k-%d-%d-%d", s, p, i), fmt.Sprintf("set%d", s)
						_, put := e.begin(key, false, reads)
						put()
						e.d.noteStoredFor(key, &ResolvedKeyInputs{CacheEntryClass: "restactions", Name: key,
							SubjectBindingSet: set, RepresentativeUsername: fmt.Sprintf("%s/person%d", set, p)})
					}
				}
			}
			for event := 1; event <= 2; event++ {
				before := e.d.rights.questions.Load()
				e.want("nobody may see it", e.event(sets*people*len(parts)), map[string]uint64{"leave_out": uint64(sets * people * len(parts))})
				if got := e.d.rights.questions.Load() - before; got != uint64(sets*resources) {
					t.Errorf("RED: event %d: %d questions for %d sets of rights and %d resources, want %d", event, got, sets, resources, sets*resources)
				}
				if len(asked) != sets*resources {
					t.Errorf("RED: event %d: %d different questions, want %d", event, len(asked), sets*resources)
				}
				for question, n := range asked {
					if n != event {
						t.Fatalf("RED: after event %d the question %q was asked %d times", event, question, n)
					}
				}
			}
		})
	}
}

// A part that got its answer from a kept copy has the edges by replay. They must carry
// what the producer's reads were, for the good and for the bad.
func TestMarksCount_AReplayCarriesTheFilter(t *testing.T) {
	f := RightsFiltered(mcFilter)
	for _, c := range []struct {
		name     string
		producer RightsVerdict
		clock    bool
		narrow   bool
		own      *RightsVerdict
		states   bool
		want     RightsReason
	}{
		{name: "filtered", producer: f, states: true, want: RightsLeaveOut},
		{name: "filtered, with a read set", producer: f, narrow: true, states: true, want: RightsLeaveOut},
		{name: "unfiltered", producer: RightsKept(RightsUnfiltered), states: true, want: RightsUnfiltered},
		{name: "unfiltered, with a read set", producer: RightsKept(RightsUnfiltered), narrow: true, states: true, want: RightsUnfiltered},
		{name: "filtered, and an own read that is not", producer: f, own: &RightsVerdict{why: RightsUnfiltered}, states: true, want: RightsUnfiltered},
		{name: "the producer reads the clock", producer: f, clock: true, states: true, want: RightsClock},
		{name: "nothing is known of the producer", producer: f, want: RightsPlain},
	} {
		for _, inside := range []bool{false, true} {
			name := c.name + ", after the producer's Put"
			if inside {
				name = c.name + ", before the producer's Put"
			}
			t.Run(name, func(t *testing.T) {
				e := newMCEnv(t)
				ctx := WithL1KeyContext(context.Background(), "producer")
				e.d.RecordListNarrowable(ctx, "producer", mcGVR, "")
				dec := NarrowDecision{DK: mcAll, Why: CommitWhyStageError, Rights: c.producer}
				if c.narrow {
					dec = NarrowDecision{DK: mcAll, Narrow: true, Reads: narrowReads(t, filterNamePhase), Rights: c.producer}
				}
				NarrowScopeFromContext(ctx, "producer").Register(&mcRun{part: RightsPart{Clock: c.clock}, decs: []NarrowDecision{dec}})
				var states []EdgeNarrowState
				if !inside {
					NarrowScopeFromContext(ctx, "producer").Commit()
					ctx = context.Background()
				}
				if c.states {
					states = e.d.EdgeNarrowStatesCtx(ctx, "producer", []DepKey{mcAll})
				}
				own := map[DepKey]RightsVerdict{}
				if c.own != nil {
					own[mcAll] = *c.own
				}
				rctx, put := e.begin("k", false, own)
				e.d.ReplayEdgesWithStates(rctx, "k", []DepKey{mcAll}, states, ReplaySiteMemo)
				put()
				e.d.RemoveL1Key("producer")
				e.want(c.name, e.event(1), mcOne(c.want))
			})
		}
	}
}

// A dependency by name carries no filter, but what holds for the whole producer comes with
// it: a part that filters its own list and takes over an answer that reads the clock is kept.
func TestRightsCount_AReplayByNameCarriesWhatHoldsForThePart(t *testing.T) {
	one := DepKey{GVR: schema.GroupVersionResource{Group: "x.krateo.io", Version: "v1", Resource: "xs"}, Namespace: "ns-a", Name: "one"}
	for _, c := range []struct {
		part RightsPart
		want RightsReason
	}{
		{RightsPart{}, RightsLeaveOut}, {RightsPart{Clock: true}, RightsClock},
		{RightsPart{Failed: true}, RightsStageError}, {RightsPart{Unwatched: true}, RightsUntracked},
	} {
		for _, inside := range []bool{false, true} {
			e := newMCEnv(t)
			ctx := WithL1KeyContext(context.Background(), "producer")
			e.d.Record(ctx, "producer", one.GVR, one.Namespace, one.Name)
			NarrowScopeFromContext(ctx, "producer").Register(&mcRun{part: c.part})
			if !inside {
				NarrowScopeFromContext(ctx, "producer").Commit()
				ctx = context.Background()
			}
			states := e.d.EdgeNarrowStatesCtx(ctx, "producer", []DepKey{one})
			rctx, put := e.begin("k", false, map[DepKey]RightsVerdict{mcAll: RightsFiltered(mcFilter)})
			e.d.ReplayEdgesWithStates(rctx, "k", []DepKey{one}, states, ReplaySiteMemo)
			put()
			e.want(fmt.Sprintf("%+v, before the producer's Put: %t", c.part, inside), e.event(1), mcOne(c.want))
			e.d.RemoveL1Key("producer")
			e.d.RemoveL1Key("k")
		}
	}
	e := newMCEnv(t)
	e.d.Record(context.Background(), "made-anew", one.GVR, one.Namespace, one.Name)
	for _, c := range []struct {
		what   string
		states []EdgeNarrowState
	}{
		{"nothing is known of the producer", nil},
		{"its edges were made anew", e.d.EdgeNarrowStates("made-anew", []DepKey{one})},
		{"the producer is gone", e.d.EdgeNarrowStates("never-stored", []DepKey{one})},
	} {
		rctx, put := e.begin("k", false, map[DepKey]RightsVerdict{mcAll: RightsFiltered(mcFilter)})
		e.d.ReplayEdgesWithStates(rctx, "k", []DepKey{one}, c.states, ReplaySiteMemo)
		put()
		e.want(c.what, e.event(1), mcOne(RightsUntracked))
	}
}

// Filters and groups are kept as one word. What was written is what is asked, and what
// cannot be written down keeps the mark.
func TestMarksByRights_TheWords(t *testing.T) {
	a := RightsFilter{Verb: "get", Group: "", Resources: []string{"b", "a", "b"}}
	b := RightsFilter{Verb: "list", Group: "x.io", Resources: []string{"c"}}
	v := RightsFiltered(a).And(RightsFiltered(b)).And(RightsFiltered(a))
	want := []RightsFilter{{Verb: "get", Group: "", Resources: []string{"a", "b"}}, {Verb: "list", Group: "x.io", Resources: []string{"c"}}}
	if got := rightsFiltersOf(v.filters.Value()); !reflect.DeepEqual(got, want) {
		t.Errorf("RED: the filters read back as %+v, want %+v", got, want)
	}
	if v != RightsFiltered(b).And(RightsFiltered(a)) {
		t.Errorf("RED: the same filters in another order are another set")
	}
	for _, f := range []RightsFilter{{Verb: "get", Group: "x"}, {Verb: "get", Group: "x", Resources: []string{"a,b"}},
		{Verb: "get;", Group: "x", Resources: []string{"a"}}, {Verb: "get", Group: "x|y", Resources: []string{"a"}}} {
		if got := RightsFiltered(f); got != RightsKept(RightsFilterCut) {
			t.Errorf("RED: %+v is taken for a filter that can be asked again", f)
		}
	}
	for _, groups := range [][]string{nil, {""}, {"a"}, {"a:1", "", "2:b", "ü"}} {
		if got := rightsGroupsOf(rightsGroupsWord(groups)); !slices.Equal(got, groups) {
			t.Errorf("RED: the groups %q read back as %q", groups, got)
		}
	}
}

// A part with many lists: each has its own verdict, also after some were taken out again.
func TestMarksByRights_ManyListsOfOnePart(t *testing.T) {
	e := newMCEnv(t)
	in := func(i int) DepKey { return DepKey{GVR: mcGVR, Namespace: fmt.Sprintf("ns-%d", i), Name: listWildcard} }
	const lists = 3 * edgesToSearch
	why := func(i int) RightsVerdict {
		if i%2 == 0 {
			return RightsFiltered(mcFilter)
		}
		return RightsKept(RightsQuery)
	}
	reads := map[DepKey]RightsVerdict{}
	for i := range lists {
		reads[in(i)] = why(i)
	}
	e.part("k", reads)
	dsI, _ := e.d.reverse.Load("k")
	kr := &dsI.(*depSet).rights
	check := func(what string, gone func(i int) bool) {
		t.Helper()
		for i := range lists {
			want := why(i)
			if gone(i) {
				want = RightsVerdict{}
			}
			if got := kr.verdict(in(i)); got != want {
				t.Errorf("RED: %s: list %d says %+v, want %+v", what, i, got, want)
			}
		}
	}
	check("all of them", func(int) bool { return false })
	for i := 0; i < lists; i += 3 {
		kr.forget(in(i))
	}
	check("a third is gone", func(i int) bool { return i%3 == 0 })
}

// What holds for the whole producer is carried by any of its edges, also by one whose own
// reads are not known.
func TestMarksByRights_AnUnknownReadCarriesWhatHoldsForThePart(t *testing.T) {
	e := newMCEnv(t)
	other := DepKey{GVR: schema.GroupVersionResource{Group: "x.krateo.io", Version: "v1", Resource: "xs"}, Name: listWildcard}
	_, put := e.begin("producer", true, map[DepKey]RightsVerdict{other: RightsFiltered(mcFilter)})
	put()
	e.d.RecordList(context.Background(), "producer", other.GVR, "")
	states := e.d.EdgeNarrowStates("producer", []DepKey{other})
	ctx, put := e.begin("k", false, map[DepKey]RightsVerdict{mcAll: RightsFiltered(mcFilter)})
	e.d.ReplayEdgesWithStates(ctx, "k", []DepKey{other}, states, ReplaySiteMemo)
	put()
	e.want("the producer reads the clock", e.event(1), mcOne(RightsClock))
}

// A run that must leave nothing behind changes nothing about a stored part: neither how its
// list was filtered nor whether its edges are settled.
func TestMarksCount_ARunThatLeavesNothingBehindChangesNoPart(t *testing.T) {
	e := newMCEnv(t)
	e.part("k", map[DepKey]RightsVerdict{mcAll: RightsFiltered(mcFilter)})
	e.part("source", map[DepKey]RightsVerdict{mcAll: RightsKept(RightsUnfiltered)})
	before := RightsEdgeForTest("k", mcAll)
	for name, run := range map[string]func(ctx context.Context){
		"a list":               func(ctx context.Context) { e.d.RecordList(ctx, "k", mcGVR, "") },
		"a list with a scope":  func(ctx context.Context) { e.d.RecordListNarrowable(ctx, "k", mcGVR, "") },
		"the edges of another": func(ctx context.Context) { e.d.ReplayEdges(ctx, "k", []DepKey{mcAll}) },
		"those with their says": func(ctx context.Context) {
			e.d.ReplayEdgesWithStates(ctx, "k", []DepKey{mcAll}, e.d.EdgeNarrowStates("source", []DepKey{mcAll}), ReplaySiteMemo)
		},
	} {
		run(WithInert(WithL1KeyContext(context.Background(), "k")))
		if got := RightsEdgeForTest("k", mcAll); got != before {
			t.Errorf("RED: after %s: %s, want %s", name, got, before)
		}
	}
	e.want("the part", e.event(2), map[string]uint64{"leave_out": 1, "unfiltered": 1})
}
