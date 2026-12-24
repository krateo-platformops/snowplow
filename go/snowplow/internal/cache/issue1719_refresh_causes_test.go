// issue1719_refresh_causes_test.go — #1719: every split adds up to the counter it
// splits, and its labels are a closed set.

package cache

import (
	"context"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache/jqinterest"
)

func sum1719(rs []ListInterestReason) (n uint64) {
	for _, r := range rs {
		n += r.Count
	}
	return n
}

func reasons1719(rs []ListInterestReason) map[string]uint64 {
	out := map[string]uint64{}
	for _, r := range rs {
		if r.Count > 0 {
			out[r.Reason] = r.Count
		}
	}
	return out
}

// Item 1: one event on a list that six cells read in full, each for its own reason.
func TestIssue1719_InterestAllByReasonAddsUp(t *testing.T) {
	defer withCleanDepWatch(t)()
	gvr := gvrFlexes()
	rw, dyn := realWatcher(t, gvr)
	d := Deps()
	d.SetRefreshHook((&markRecorder{}).hook)
	narrowCreate(t, rw, dyn, gvr, narrowObj(gvr, "a", "p1", "n1"))
	waitQueueIdle(t, harnessWaitBound)

	reads := narrowReads(t, filterNamePhase)
	clock := `[.s.items[] | {name: .metadata.name, at: now}]`
	in := jqinterest.Analyze(jqinterest.Chain{
		RA:      jqinterest.RESTAction{Stages: []jqinterest.Stage{{Name: "s", Path: "/apis/g/v1/namespaces/ns/flexes", Filter: &clock}}},
		Tracked: "s",
	}, nil)
	if !in.All {
		t.Fatalf("PRE: a filter that reads the clock must read everything, got %s", in)
	}
	d.RecordList(context.Background(), "L1_1719_plain", gvr, narrowNS)
	for key, why := range map[string]string{
		"L1_1719_clock":     CommitWhyOfAnalysis(in.Why),
		"L1_1719_whole":     CommitWhyReadsWholeItem,
		"L1_1719_untracked": CommitWhyUntrackedStage,
		"L1_1719_unknown":   "a reason nobody defined",
	} {
		narrowKey(t, d, key, gvr, nil)
		d.WidenListInterest(key, narrowDK(gvr), why)
	}
	narrowKey(t, d, "L1_1719_rerecorded", gvr, reads)
	d.ReplayEdges(context.Background(), "L1_1719_rerecorded", []DepKey{narrowDK(gvr)})
	narrowKey(t, d, "L1_1719_narrow", gvr, reads) // control: no reason to count

	total, kept := narrowTotal(), narrowCounts()["kept/interest_all"]
	narrowUpdate(t, dyn, gvr, "a", setAnn("n2"))
	waitNarrowTotal(t, total+7)
	if got := narrowCounts()["kept/interest_all"] - kept; got != 6 {
		t.Fatalf("PRE: %d marks kept{interest_all}, want 6 (%v)", got, narrowCounts())
	}
	want := map[string]uint64{"plain_record": 2, "jq:now": 1, CommitWhyReadsWholeItem: 1, CommitWhyUntrackedStage: 1, "jq:other": 1}
	got := reasons1719(ListInterestAllReasons())
	for r, n := range want {
		if got[r] != n {
			t.Errorf("RED: %s = %d, want %d (%v)", r, got[r], n, got)
		}
	}
	if s, w := sum1719(ListInterestAllReasons()), narrowCounts()["kept/interest_all"]; s != w {
		t.Errorf("RED: the reasons add up to %d, kept{interest_all} is %d", s, w)
	}

	// The verdict side: jq_unprovable keeps its row, and the constructs add up to it.
	if got := reasons1719(ListInterestUnprovableReasons()); len(got) != 1 || got["jq:now"] != 1 {
		t.Errorf("RED: unprovable by construct = %v, want jq:now 1", got)
	}
	var row uint64
	for _, v := range ListNarrowCommitVerdictsSnapshot() {
		if v.Why == CommitWhyUnknownConstruct {
			row += v.Count
		}
		if len(v.Why) > 3 && v.Why[:3] == commitWhyJQPrefix {
			t.Errorf("RED: the verdict counter shows %q: its label set changed", v.Why)
		}
	}
	if row != 1 {
		t.Errorf("RED: verdict all/jq_unprovable = %d, want 1", row)
	}
}

// A replay carries the producer's reason, also from one receiver to the next, and
// a later replay with another reason replaces it. The edge stays a plain one.
func TestIssue1719_AReplayCarriesTheReason(t *testing.T) {
	defer withCleanDepWatch(t)()
	gvr, ctx := gvrFlexes(), context.Background()
	d := Deps()
	dks := []DepKey{narrowDK(gvr)}
	replay := func(from, to string) {
		d.ReplayEdgesWithStates(ctx, to, dks, d.EdgeNarrowStates(from, dks), ReplaySiteMemo)
	}
	reason := func(key string) string {
		return allWhys[d.EdgeNarrowStates(key, dks)[0].why]
	}
	narrowKey(t, d, "producer", gvr, nil)
	replay("producer", "early") // still pending: nothing to carry
	d.WidenListInterest("producer", dks[0], "jq:now")
	replay("producer", "first")
	replay("first", "second")
	for key, want := range map[string]string{"early": "plain_record", "first": "jq:now", "second": "jq:now"} {
		if got := reason(key); got != want {
			t.Errorf("RED: %s has reason %q, want %q", key, got, want)
		}
		dsI, _ := d.reverse.Load(key)
		if v, _ := dsI.(*depSet).deps.Load(dks[0]); v == nil {
			t.Errorf("RED: %s has no edge", key)
		} else if _, narrowable := v.(*edgeInterest); narrowable {
			t.Errorf("RED: %s became a narrowable edge: other code treats it differently (keyDepsMovedSince)", key)
		}
	}
	replay("producer", "early") // the next refresh
	d.WidenListInterest("producer", dks[0], CommitWhyStageError)
	replay("producer", "first")
	d.RecordList(ctx, "second", gvr, narrowNS) // a plain record says nothing new
	for key, want := range map[string]string{"early": "jq:now", "first": CommitWhyStageError, "second": "jq:now"} {
		if got := reason(key); got != want {
			t.Errorf("RED: later %s has reason %q, want %q", key, got, want)
		}
	}
	d.OnAdd(gvr, narrowNS, "x")
	if got := reasons1719(ListInterestAllReasons()); got["jq:now"] != 2 || got[CommitWhyStageError] != 2 || len(got) != 2 {
		t.Errorf("RED: one event on the list counted %v, want jq:now 2 and stage_error 2", got)
	}
}

type runner1719 []NarrowDecision

func (r runner1719) NarrowDecide(bool) []NarrowDecision { return r }
func (r runner1719) NarrowRegistryMissing() bool        { return false }

// A receiver that comes before the producer's Put gets the reason the producer
// would have now.
func TestIssue1719_TheReasonIsThereBeforeThePut(t *testing.T) {
	defer withCleanDepWatch(t)()
	d := Deps()
	dks := []DepKey{narrowDK(gvrFlexes())}
	for _, tc := range []struct {
		name, want string
		prepare    func(*NarrowScope)
	}{
		{"decided", "jq:now", func(sc *NarrowScope) { sc.Register(runner1719{{DK: dks[0], Why: "jq:now"}}) }},
		{"replayed and untracked", CommitWhyUntrackedStage, func(sc *NarrowScope) {
			sc.addReplay(dks[0], nil)
			sc.MarkUntracked()
		}},
	} {
		key := "producer " + tc.name
		ctx := WithL1KeyContext(context.Background(), key)
		d.RecordListNarrowable(ctx, key, dks[0].GVR, narrowNS)
		if st := d.EdgeNarrowStatesCtx(ctx, key, dks); st[0].reason != rsPending {
			t.Fatalf("PRE: %s: state %+v, want pending", tc.name, st[0])
		}
		tc.prepare(NarrowScopeFromContext(ctx, key))
		if st := d.EdgeNarrowStatesCtx(ctx, key, dks)[0]; st.reason != rsAll || allWhys[st.why] != tc.want {
			t.Errorf("RED: %s: state %+v with reason %q, want all with %q", tc.name, st, allWhys[st.why], tc.want)
		}
	}
}

// Census of the reasons: closed, no doubles, small enough for the edge's index.
func TestIssue1719_ReasonSetIsClosed(t *testing.T) {
	seen := map[string]bool{}
	for i, w := range allWhys {
		if seen[w] {
			t.Errorf("%q is there twice", w)
		}
		seen[w] = true
		if en := edgeNarrowAllFor(w); !en.all || int(en.why) != i {
			t.Errorf("edgeNarrowAllFor(%q) = %+v, want all with index %d", w, en, i)
		}
	}
	if allWhyPlainIdx != 0 {
		t.Errorf("plain_record has index %d: a state without a reason would read as another one", allWhyPlainIdx)
	}
	if len(allWhys)+int(recordAllFirst) > 255 {
		t.Fatalf("%d reasons do not fit the index", len(allWhys))
	}
	for _, c := range jqinterest.Constructs() {
		if !seen["jq:"+c] {
			t.Errorf("construct %q has no reason", c)
		}
	}
	if got := len(ListInterestAllReasons()); got != len(allWhys) {
		t.Errorf("the snapshot has %d reasons, want all %d, zeros included", got, len(allWhys))
	}
}

// Item 2: the three sources of a viewed enqueue add up to viewed_enqueue. One
// change while a tab is open, one tab opened on a waiting cell, one change that
// landed while the cell was being refreshed.
func TestIssue1719_ViewedEnqueuesBySource(t *testing.T) {
	CompleteRBACSnapshotForTest(t)
	terminalEnv(t)
	t.Cleanup(withCleanRefresher(t, 1, 0))
	_, keys := terminalFixtureNoReset(t, 2)
	r := refresherSingleton() // no workers: every step is this test's own
	read := func() (all, routed, promoted, rerouted int64) {
		s := RefresherStatsByStat()
		return s["viewed_enqueue"], s["viewed_enqueue_route_dirty"], s["viewed_promoted"], s["viewed_enqueue_reroute_in_flight"]
	}
	want := func(step string, wAll, wRouted, wPromoted, wRerouted int64) {
		t.Helper()
		all, routed, promoted, rerouted := read()
		if all != wAll || routed != wRouted || promoted != wPromoted || rerouted != wRerouted {
			t.Fatalf("%s RED: enqueue=%d routed=%d promoted=%d rerouted=%d, want %d %d %d %d",
				step, all, routed, promoted, rerouted, wAll, wRouted, wPromoted, wRerouted)
		}
	}
	terminalMark(keys[1:]) // nobody looks: the normal tier
	want("unviewed", 0, 0, 0, 0)
	viewed765Arm(t, keys[1])
	want("tab on a waiting cell", 1, 0, 1, 0)
	viewed765Arm(t, keys[0])
	want("tab on a fresh cell", 1, 0, 1, 0)
	terminalMark(keys[:1])
	want("change of an open cell", 2, 1, 1, 0)
	r.inFlightMu.Lock()
	r.inFlightKeys[keys[0]] = true // a dequeue was deferred to the running refresh
	r.inFlightMu.Unlock()
	r.releaseInFlight(keys[0])
	want("change during a refresh", 3, 1, 1, 1)
}

// Item 4: a pass that runs adds its time; one with nothing to compare adds nothing.
func TestIssue1719_ComparePassTime(t *testing.T) {
	_, c, _ := c854AnchorWith(t, 5, c854SelFuncs(), map[string]string{"sel": "yes"})
	b := ListCellStatsSnapshot()
	t0 := time.Now()
	c.ComparePass()
	bound := uint64(time.Since(t0))
	a := ListCellStatsSnapshot()
	if a.Passes != b.Passes+1 || a.PassNS <= b.PassNS || a.PassNS-b.PassNS > bound {
		t.Errorf("RED: one pass moved passes by %d and pass_ns by %d, want 1 and 1..%d", a.Passes-b.Passes, a.PassNS-b.PassNS, bound)
	}
	(&ListCell{}).ComparePass()
	if z := ListCellStatsSnapshot(); z.Passes != a.Passes || z.PassNS != a.PassNS {
		t.Errorf("RED: a pass over a cell with no anchor was counted: %d passes, %d ns", z.Passes-a.Passes, z.PassNS-a.PassNS)
	}
}

// Item 5: the same-version UPDATEs by type add up to the counters by source.
func TestIssue1719_SameRVByGVRAddsUp(t *testing.T) {
	defer withCleanDepWatch(t)()
	rw, _, gvr := issue1714Setup(t)
	h := rw.depEventHandler(gvr)
	mk := func(rv, body string) *bytesObject {
		bo, err := newBytesObject(issue1714Obj(gvr, "q-1", rv, body))
		if err != nil {
			t.Fatal(err)
		}
		return bo
	}
	if rows := SameRVByGVRSnapshot(); len(rows) != 0 {
		t.Fatalf("PRE: rows before any replay: %+v", rows)
	}
	h.onSwapUpdate(mk("100", "q-1"), mk("100", "q-1"))     // replay
	h.onSwapUpdate(mk("100", "q-1"), mk("100", "q-1"))     // replay
	h.onSwapUpdate(mk("100", "q-1"), mk("100", "widened")) // same version, other content
	h.onSwapUpdate(mk("100", "q-1"), mk("101", "q-1"))     // a write: in no row
	issue688Drain()
	rows := SameRVByGVRSnapshot()
	if len(rows) != 1 || rows[0] != (SameRVGVRRow{GVR: gvr.String(), Replayed: 2, Changed: 1}) {
		t.Fatalf("RED: %+v, want one row for %s with 2 replayed and 1 changed", rows, gvr)
	}
	s := DepWatchStatsSnapshot()
	if s.UpdateSameRVSwap+s.UpdateSameRVWatch != 2 || s.UpdateSameRVChangedSwap+s.UpdateSameRVChangedWatch != 1 {
		t.Errorf("RED: the rows do not add up to the counters by source: %+v", s)
	}
}
