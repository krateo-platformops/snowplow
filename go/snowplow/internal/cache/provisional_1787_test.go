package cache

// provisional_1787_test.go — #1787, the first view (provisional.go), at the
// cache level: the Put-gate verdict, the store, and the write-site census.
//
//	V   the verdict: a resolve whose ONLY obstacle is provisional reads (a read
//	    of a type that is not servable yet, by the requester's own dial or the
//	    service account's, whatever it answered) is the store of a provisional
//	    cell, for every writer; with anything else beside them it is the
//	    decline it always was; a class whose cells are read as input holds no
//	    provisional cell and declines. Over every combination a resolve can
//	    record, a provisional read is never stored as an ordinary cell.
//	R   refresh work is for served cells: a provisional cell that still awaits
//	    a type is not a refresh target (a dirty mark, a dequeue), and is one
//	    again once its last record left.
//	K   a child sink forwards its provisional reads to the enclosing resolve.
//	A   AwaitsServable follows the pivot's fall-through reason and the watcher
//	    (provisional_awaits_1787_test.go, against a real watcher).
//	S   the store: a provisional cell is resident and recorded against the GVRs
//	    it awaits; a customer read of it is a miss; an internal read finds it;
//	    an ordinary cell replacing it is served and keeps the records (each
//	    leaves at its own type's transition); a cell that leaves the store
//	    leaves the record; a full list is never one; the publish gate's
//	    compare against a provisional prior is void.
//	W   every verdict-gated write stamps the mark from the verdict.

import (
	"context"
	"go/ast"
	"go/parser"
	"go/token"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

var (
	gvr1787a = schema.GroupVersionResource{Group: "g1787.example.io", Version: "v1", Resource: "alphas"}
	gvr1787b = schema.GroupVersionResource{Group: "g1787.example.io", Version: "v1", Resource: "betas"}
)

// in1787 is one resolve's sinks. The provisional reads are counted on top of
// the totals: own404 is the requester's own dial answering a named object's
// NotFound (a stage error and an external touch), sa404 the same on an SA dial
// (a stage error), own200 the requester's own dial answering an object or a
// list (an external touch), sa200 the same on an SA dial (nothing else: the
// read that was stored before the awaits_servable rule).
type in1787 struct {
	stage, forbStage, forbExt, ext int64
	own404, sa404, own200, sa200   int
	write, degraded                bool
	class                          string
}

func sinks1787(c in1787) PutGateSinks {
	g := freshSinks(nil, nil, nil)
	g.Stage.count.Store(c.stage)
	g.Forbidden.stage.Store(c.forbStage)
	g.Forbidden.external.Store(c.forbExt)
	g.External.count.Store(c.ext)
	for i := 0; i < c.own404; i++ {
		g.Forbidden.BumpProvisional(gvr1787a, true, true)
	}
	for i := 0; i < c.sa404; i++ {
		g.Forbidden.BumpProvisional(gvr1787a, true, false)
	}
	for i := 0; i < c.own200; i++ {
		g.Forbidden.BumpProvisional(gvr1787b, false, true)
	}
	for i := 0; i < c.sa200; i++ {
		g.Forbidden.BumpProvisional(gvr1787b, false, false)
	}
	if c.write {
		g.External.MarkDeclaredWrite()
	}
	if c.degraded {
		g.Stage.BumpDegraded("s", "") // one more stage error, of a resolve that ran degraded
	}
	return g
}

func TestIssue1787_V_AProvisionalOnlyResolveIsStoredAsAProvisionalCell(t *testing.T) {
	const (
		declT = PutDeclineTransient
		declP = PutDeclinePermanent
		ra    = "restactions"
		wc    = CacheEntryClassWidgetContent
		fl    = CacheEntryClassRAFullList
	)
	// The resolves whose only obstacle is provisional reads: every writer's
	// verdict is the store of a provisional cell.
	for name, in := range map[string]in1787{
		"a named 404, SA dial":                             {stage: 1, sa404: 1, class: ra},
		"a named 404, the requester's own dial":            {stage: 1, ext: 1, own404: 1, class: ra},
		"an object or a list, the requester's own dial":    {ext: 1, own200: 1, class: ra},
		"an object or a list, SA dial":                     {sa200: 1, class: ra},
		"a widget, own dial":                               {ext: 1, own200: 1, class: "widgets"},
		"a widget, SA dial":                                {sa200: 1, class: "widgets"},
		"beside definite denials":                          {stage: 2, forbStage: 2, forbExt: 1, ext: 2, own200: 1, class: ra},
		"an SA read beside definite denials":               {stage: 1, forbStage: 1, sa200: 2, class: ra},
		"several reads of two types":                       {stage: 2, ext: 4, own404: 1, sa404: 1, own200: 3, sa200: 1, class: ra},
		"an identity-free shell, SA dial":                  {sa200: 1, class: wc},
		"an identity-free shell, the requester's own dial": {ext: 1, own200: 1, class: wc},
	} {
		v := PutGateVerdict(sinks1787(in), in.class)
		if !v.Store() || !v.Provisional() || v.DenialOnly() || v.ExternalTTL() || v.Reason() != PutReasonNone {
			t.Errorf("V RED (%s): the verdict is %+v, want the store of a provisional cell", name, v)
		}
		// The widget's external-TTL opt-in leaves it alone.
		if tv := v.WithExternalTTL(true); tv != v {
			t.Errorf("V RED (%s): the external-TTL opt-in changed a provisional store: %+v", name, tv)
		}
	}
	// Anything else beside the provisional reads: the decline it always was.
	// And a class that holds no provisional cell (a cell read as input)
	// declines the one read nothing else forbids, an SA dial's answer.
	for _, c := range []struct {
		name     string
		in       in1787
		decision PutDecision
		reason   PutReason
	}{
		{"a named 404 beside any other stage error", in1787{stage: 2, sa404: 1, class: ra}, declT, PutReasonStageError},
		{"an own-dial read beside any other stage error", in1787{stage: 1, ext: 1, own200: 1, class: ra}, declP, PutReasonStageError},
		{"an SA read beside any other stage error", in1787{stage: 1, sa200: 1, class: ra}, declT, PutReasonStageError},
		{"a named 404 beside a genuine external touch", in1787{stage: 1, ext: 1, sa404: 1, class: ra}, declP, PutReasonStageError},
		{"an own-dial read beside a genuine external touch", in1787{ext: 2, own200: 1, class: ra}, declP, PutReasonExternal},
		{"an SA read beside a genuine external touch", in1787{ext: 1, sa200: 1, class: ra}, declP, PutReasonExternal},
		{"an own-dial 404 beside a genuine external touch", in1787{stage: 1, ext: 2, own404: 1, class: ra}, declP, PutReasonStageError},
		{"a named 404 on a degraded resolve", in1787{sa404: 1, degraded: true, class: ra}, declT, PutReasonStageError},
		{"an SA read on a degraded resolve", in1787{sa200: 1, degraded: true, class: ra}, declT, PutReasonStageError},
		{"a named 404 in an identity-free class", in1787{stage: 1, sa404: 1, class: wc}, declT, PutReasonStageError},
		{"a denial beside an SA read in an identity-free class", in1787{stage: 1, forbStage: 1, sa200: 1, class: wc}, declT, PutReasonStageError},
		{"an own-dial read beside a declared write", in1787{ext: 1, own200: 1, write: true, class: ra}, declP, PutReasonDeclaredWrite},
		{"an SA read beside a declared write", in1787{sa200: 1, write: true, class: ra}, declP, PutReasonDeclaredWrite},
		{"a full list, SA dial", in1787{sa200: 1, class: fl}, declT, PutReasonAwaitsServable},
		{"a full list, SA dial, beside definite denials", in1787{stage: 1, forbStage: 1, sa200: 1, class: fl}, declT, PutReasonAwaitsServable},
		{"a full list, a named 404", in1787{stage: 1, sa404: 1, class: fl}, declT, PutReasonStageError},
		{"a full list, the requester's own dial", in1787{ext: 1, own200: 1, class: fl}, declP, PutReasonExternal},
		{"an apistage content cell, SA dial", in1787{sa200: 1, class: CacheEntryClassApistage}, declT, PutReasonAwaitsServable},
		{"a plain stage error", in1787{stage: 1, class: ra}, declT, PutReasonStageError},
		{"a genuine external touch", in1787{ext: 1, class: ra}, declP, PutReasonExternal},
	} {
		v := PutGateVerdict(sinks1787(c.in), c.in.class)
		if v.Store() || v.decision != c.decision || v.Reason() != c.reason || v.Provisional() || v.DenialOnly() || v.provisional != nil {
			t.Errorf("V RED (%s): the verdict is %+v, want the %v/%s decline", c.name, v, c.decision, c.reason)
		}
	}
	// No provisional read: the stores of main.
	for _, in := range []in1787{{class: ra}, {stage: 1, forbStage: 1, class: ra}, {class: fl}, {class: wc}} {
		if v := PutGateVerdict(sinks1787(in), in.class); !v.Store() || v.Provisional() || v.DenialOnly() != (in.stage > 0) {
			t.Errorf("V RED: a resolve with no provisional read is %+v, want an ordinary store", v)
		}
	}
	// Missing sinks stay unobserved.
	if v := PutGateVerdict(PutGateSinks{}, ra); v.Store() || v.Reason() != PutReasonUnobserved {
		t.Errorf("V RED: an unobserved resolve was admitted: %+v", v)
	}
	// The GVRs awaited travel with the verdict.
	v := PutGateVerdict(sinks1787(in1787{stage: 1, ext: 2, own404: 1, own200: 1, class: ra}), ra)
	if !v.Provisional() || len(v.provisional.gvrs) != 2 {
		t.Fatalf("V RED: the provisional verdict awaits %v, want both GVRs", v.provisional)
	}
}

// The invariant behind the rule, over every combination of what a resolve can
// record: a resolve that made a provisional read is NEVER stored as an ordinary
// cell, by any class; and a provisional cell is only ever stored for a class
// that holds one, from a resolve that is not degraded and declares no write.
func TestIssue1787_V_AProvisionalReadIsNeverStoredAsAnOrdinaryCell(t *testing.T) {
	bits := []int{0, 1}
	n, provisional, declined := 0, 0, 0
	for _, class := range []string{"restactions", "widgets", CacheEntryClassWidgetContent, CacheEntryClassRAFullList, CacheEntryClassApistage} {
		for _, other := range []int64{0, 1} { // a stage error that is neither definite nor provisional
			for _, forb := range []int64{0, 1} { // a definite per-identity denial (a stage error, own dial)
				for _, genuine := range []int64{0, 1} { // a genuine external touch
					for _, own404 := range bits {
						for _, sa404 := range bits {
							for _, own200 := range bits {
								for _, sa200 := range bits {
									for _, flags := range []int{0, 1, 2, 3} {
										in := in1787{
											stage:     other + forb + int64(own404+sa404),
											forbStage: forb, forbExt: forb,
											ext:    forb + genuine + int64(own404+own200),
											own404: own404, sa404: sa404, own200: own200, sa200: sa200,
											write: flags&1 != 0, degraded: flags&2 != 0, class: class,
										}
										n++
										v := PutGateVerdict(sinks1787(in), class)
										read := own404+sa404+own200+sa200 > 0
										if read && v.Store() && !v.Provisional() {
											t.Fatalf("V RED: %+v is stored as an ORDINARY cell although it made a provisional read: %+v", in, v)
										}
										if !read && v.provisional != nil {
											t.Fatalf("V RED: %+v made no provisional read and is marked: %+v", in, v)
										}
										if v.Provisional() {
											provisional++
											if !holdsProvisional(class) || in.write || in.degraded || other+genuine > 0 {
												t.Fatalf("V RED: %+v is stored as a provisional cell: %+v", in, v)
											}
										} else if read {
											declined++
										}
									}
								}
							}
						}
					}
				}
			}
		}
	}
	if n != 5*2*2*2*16*4 || provisional == 0 || declined == 0 {
		t.Fatalf("the grid ran %d combinations (%d provisional, %d declined): it proves nothing", n, provisional, declined)
	}
}

func TestIssue1787_K_AChildSinkForwardsItsProvisionalReads(t *testing.T) {
	parentCtx, parent := WithChildPutGateSinks(context.Background())
	_, child := WithChildPutGateSinks(parentCtx)
	child.Stage.Bump("s", "")
	child.External.Bump()
	child.External.Bump()
	child.Forbidden.BumpProvisional(gvr1787a, true, true)
	child.Forbidden.BumpProvisional(gvr1787b, false, true)
	for name, g := range map[string]PutGateSinks{"child": child, "parent": parent} {
		if stage, external := g.Forbidden.Provisional(); stage != 1 || external != 2 {
			t.Errorf("K RED: the %s sink counts %d/%d provisional stage errors / own dials, want 1/2", name, stage, external)
		}
		if v := PutGateVerdict(g, "widgets"); !v.Provisional() {
			t.Errorf("K RED: the %s verdict is %+v, want the store of a provisional cell", name, v)
		}
	}
}

func provisionalVerdict1787(t *testing.T, gvrs ...schema.GroupVersionResource) PutVerdict {
	t.Helper()
	g := freshSinks(nil, nil, nil)
	for _, gvr := range gvrs {
		g.External.Bump()
		g.Forbidden.BumpProvisional(gvr, false, true)
	}
	v := PutGateVerdict(g, "restactions")
	if !v.Provisional() {
		t.Fatalf("setup: not a provisional verdict: %+v", v)
	}
	return v
}

func store1787(t *testing.T) *ResolvedCacheStore {
	t.Helper()
	setSnapshot1233(t, &RBACSnapshot{Synced: true})
	servableRemarks.reset()
	t.Cleanup(servableRemarks.reset)
	return newResolvedCache(10, 1<<20, time.Hour)
}

func entry1787(body string) *ResolvedEntry {
	return &ResolvedEntry{RawJSON: []byte(body), Inputs: &ResolvedKeyInputs{CacheEntryClass: "restactions"}}
}

func TestIssue1787_S_AProvisionalCellIsResidentRecordedAndNeverServed(t *testing.T) {
	c := store1787(t)
	ctx := context.Background()
	const key = "k1787"
	pv := provisionalVerdict1787(t, gvr1787a, gvr1787b)

	if !c.PutResolvedIfGenOutcome(ctx, pv, key, entry1787(`{"absent":true}`), c.CaptureGen(key)).Stored() {
		t.Fatal("S RED: the provisional verdict did not store")
	}
	got, ok := c.GetNoTouch(key)
	if !ok || !got.Provisional() || string(got.RawJSON) != `{"absent":true}` {
		t.Fatalf("S RED: an internal read must find the provisional cell (resident=%v)", ok)
	}
	if !ServableRemarkHeldForTest(gvr1787a, key) || !ServableRemarkHeldForTest(gvr1787b, key) {
		t.Fatal("S RED: the provisional cell is not recorded against every GVR it awaits")
	}
	// A customer read is a miss, with the reason a declined resolve leaves.
	hit0, miss0 := c.hitTotal.Load(), c.missTotal.Load()
	e, res := c.GetReportingMiss(key)
	if e != nil || res.Miss != LookupDeclined || res.Decline != DeclineAwaitsServable {
		t.Fatalf("S RED: a customer read of a provisional cell returned entry=%v result=%+v, want a declined miss (awaits_servable)", e != nil, res)
	}
	if e, ok := c.Get(key); ok || e != nil {
		t.Fatal("S RED: Get served a provisional cell")
	}
	if c.hitTotal.Load() != hit0 || c.missTotal.Load() != miss0+2 {
		t.Fatalf("S RED: hits %d->%d misses %d->%d, want no hit and two misses", hit0, c.hitTotal.Load(), miss0, c.missTotal.Load())
	}
	if stored, through := ProvisionalStatsForTest(); stored != 1 || through != 2 {
		t.Fatalf("stored/read_through = %d/%d, want 1/2", stored, through)
	}

	// A second provisional answer replaces the first and stays recorded.
	if !c.PutResolvedIfGenOutcome(ctx, pv, key, entry1787(`{"absent":true}`), c.CaptureGen(key)).Stored() {
		t.Fatal("S RED: the provisional cell was not replaced by a provisional answer")
	}
	if got, _ := c.GetNoTouch(key); !got.Provisional() || !ServableRemarkHeldForTest(gvr1787a, key) {
		t.Fatal("S RED: a provisional re-put lost the mark or the record")
	}

	// The refresher's replace with an ordinary answer: the cell is served. The
	// records stay: each leaves at its own type's transition.
	if !c.ReplaceResolvedIfGenRefresh(ctx, fixtureStoreVerdict, key, entry1787(`{"object":true}`), c.CaptureGen(key)).Stored() {
		t.Fatal("S RED: the ordinary answer did not replace the provisional cell")
	}
	e, ok = c.Get(key)
	if !ok || e.Provisional() || string(e.RawJSON) != `{"object":true}` {
		t.Fatalf("S RED: the ordinary cell is not served (hit=%v)", ok)
	}
	if !ServableRemarkHeldForTest(gvr1787a, key) || !ServableRemarkHeldForTest(gvr1787b, key) {
		t.Fatal("S RED: an ordinary replace dropped the records of types that have not turned servable")
	}
}

// A provisional cell was never served, so no subscriber holds its bytes: the
// publish gate's compare against it is void. An ordinary write over it is a
// change whatever the bytes (every subscriber is told once); a provisional one
// announces nothing whatever the bytes (a live answer that differs from read
// to read must not keep the subscribers refetching).
func TestIssue1787_S_TheCompareAgainstAProvisionalPriorIsVoid(t *testing.T) {
	ctx := context.Background()
	pv := provisionalVerdict1787(t, gvr1787a)
	const same, other = `{"v":1}`, `{"v":2}`
	type write func(c *ResolvedCacheStore, key string, v PutVerdict, body string) PutOutcome
	writes := map[string]write{
		"PutResolvedIfGenOutcome": func(c *ResolvedCacheStore, key string, v PutVerdict, body string) PutOutcome {
			return c.PutResolvedIfGenOutcome(ctx, v, key, entry1787(body), c.CaptureGen(key))
		},
		"PutResolvedThenRemark": func(c *ResolvedCacheStore, key string, v PutVerdict, body string) PutOutcome {
			return c.PutResolvedThenRemark(ctx, v, key, entry1787(body))
		},
		"PutResolvedEndingKnownStale": func(c *ResolvedCacheStore, key string, v PutVerdict, body string) PutOutcome {
			return c.PutResolvedEndingKnownStale(ctx, v, key, entry1787(body))
		},
		"ReplaceResolvedIfGenRefresh": func(c *ResolvedCacheStore, key string, v PutVerdict, body string) PutOutcome {
			return c.ReplaceResolvedIfGenRefresh(ctx, v, key, entry1787(body), c.CaptureGen(key))
		},
	}
	for name, w := range writes {
		c := store1787(t)
		seed := func(key string, v PutVerdict) {
			t.Helper()
			if !c.PutResolved(v, key, entry1787(same)) {
				t.Fatalf("%s setup: seed %s", name, key)
			}
		}
		// Over a provisional prior.
		seed("pp", pv)
		if o := w(c, "pp", pv, other); !o.Stored() || o.Changed() {
			t.Errorf("S RED (%s): a provisional answer over a provisional cell, other bytes, is %s: it must be stored and announce nothing", name, o)
		}
		seed("po", pv)
		if o := w(c, "po", fixtureStoreVerdict, same); !o.Changed() {
			t.Errorf("S RED (%s): an ordinary cell over a provisional one, same bytes, is %s: every subscriber must be told once", name, o)
		}
		// Over an ordinary prior the compare is the usual one, whatever is written.
		seed("oo", fixtureStoreVerdict)
		if o := w(c, "oo", fixtureStoreVerdict, same); !o.Stored() || o.Changed() {
			t.Errorf("control (%s): an identical ordinary write is %s", name, o)
		}
		seed("op", fixtureStoreVerdict)
		if o := w(c, "op", pv, other); !o.Changed() {
			t.Errorf("S RED (%s): a provisional answer that changed the bytes of an ordinary (served) cell is %s: its subscribers hold the old bytes", name, o)
		}
		seed("op2", fixtureStoreVerdict)
		if o := w(c, "op2", pv, same); !o.Stored() || o.Changed() {
			t.Errorf("control (%s): a provisional answer with the bytes of the ordinary cell it replaces is %s", name, o)
		}
	}
}

func TestIssue1787_S_TheMarkIsTheVerdictsNeverTheCallers(t *testing.T) {
	c := store1787(t)
	// An entry that arrives carrying a mark, written under an ordinary verdict,
	// is an ordinary cell: served, and recorded against nothing.
	e := entry1787(`{"object":true}`)
	e.provisional = &provisionalAnswer{gvrs: []schema.GroupVersionResource{gvr1787a}}
	if !c.PutResolved(fixtureStoreVerdict, "k", e) {
		t.Fatal("setup: the ordinary store")
	}
	if got, ok := c.Get("k"); !ok || got.Provisional() || ServableRemarkHeldForTest(gvr1787a, "k") {
		t.Fatalf("S RED: an ordinary verdict stored a provisional cell (hit=%v)", ok)
	}
}

func TestIssue1787_S_ACellThatLeavesTheStoreLeavesTheRecord(t *testing.T) {
	c := store1787(t)
	const key = "k1787-gone"
	if !c.PutResolved(provisionalVerdict1787(t, gvr1787a), key, entry1787(`{"absent":true}`)) {
		t.Fatal("setup: the provisional store")
	}
	if !ServableRemarkHeldForTest(gvr1787a, key) {
		t.Fatal("setup: not recorded")
	}
	c.DeleteForTest(key)
	if ServableRemarkHeldForTest(gvr1787a, key) {
		t.Fatal("S RED: an evicted provisional cell is still recorded")
	}
}

// R — refresh work is for served cells. A provisional cell that still awaits a
// type is not a refresh target; it is one again when its last record has left
// (the transition's own enqueue comes after the drain), and an ordinary cell
// always is, record or not.
func TestIssue1787_R_ACellThatIsNeverServedAndStillAwaitsATypeIsNoRefreshTarget(t *testing.T) {
	c := store1787(t)
	const key = "k1787-r"
	if c.unservedAwaiting(key) {
		t.Fatal("R RED: an absent key awaits")
	}
	if !c.PutResolved(provisionalVerdict1787(t, gvr1787a, gvr1787b), key, entry1787(`{"a":1}`)) {
		t.Fatal("setup: the provisional store")
	}
	if !c.unservedAwaiting(key) {
		t.Fatal("R RED: a provisional cell recorded against two cold types is a refresh target")
	}
	// The first type's transition drains its record: the cell still awaits the
	// second one.
	if got := servableRemarks.drain(gvr1787a); len(got) != 1 || !c.unservedAwaiting(key) {
		t.Fatalf("R RED: after the first of two transitions the cell must still await (drained %v)", got)
	}
	// The last one: nothing is ahead to refresh it, so refresh work may.
	if got := servableRemarks.drain(gvr1787b); len(got) != 1 || c.unservedAwaiting(key) {
		t.Fatalf("R RED: with its last record gone the provisional cell is still held back (drained %v)", got)
	}
	// An ordinary cell with a record (a declined refresh of a served cell) is a
	// refresh target.
	const served = "k1787-r-served"
	if !c.PutResolved(fixtureStoreVerdict, served, entry1787(`{"b":1}`)) || !c.recordServableRemarkIfResident(gvr1787a, served) {
		t.Fatal("setup: the served cell and its record")
	}
	if c.unservedAwaiting(served) {
		t.Fatal("R RED: a served cell with a record is not a refresh target")
	}
	// The record is made only for a resident key, under the store lock.
	if c.recordServableRemarkIfResident(gvr1787a, "k1787-r-absent") || ServableRemarkHeldForTest(gvr1787a, "k1787-r-absent") {
		t.Fatal("R RED: a key with no resident cell was recorded")
	}
}

// R (the refresher) — the same rule in the refresher itself. A dirty mark on a
// provisional cell that awaits a type is dropped at admission: nothing queued,
// no trigger left behind. A refresh queued by another road (the store's
// proactive refresh, a mark taken before the cell became provisional) is
// skipped at the dequeue. Neither resolves. With the record gone, the
// transition's mark refreshes the cell.
func TestIssue1787_R_TheRefresherDoesNotResolveACellThatStillAwaitsAType(t *testing.T) {
	CompleteRBACSnapshotForTest(t)
	c, _, reResolves := start383(t)
	servableRemarks.reset()
	t.Cleanup(servableRemarks.reset)
	k, in := key383("r1787")
	if !c.PutResolved(provisionalVerdict1787(t, gvr1787a), k, &ResolvedEntry{RawJSON: []byte(`"p"`), Inputs: &in}) {
		t.Fatal("setup: the provisional store")
	}
	r := refresherSingleton()
	skipped0, enq0 := refreshSkippedUnservedTotal.Load(), r.enqueueTotal.Load()

	// Admission: a remark carrying two moved GVRs (the first goes through the
	// trigger-merge hook, the last through the dirty-mark hook).
	Deps().enqueueRemark(k, []schema.GroupVersionResource{gvr1787b, g383Dep})
	if d := refreshSkippedUnservedTotal.Load() - skipped0; d != 1 {
		t.Fatalf("R RED: a dirty mark on a provisional cell that awaits a type was not dropped (skipped %d)", d)
	}
	if d := r.enqueueTotal.Load() - enq0; d != 0 {
		t.Fatalf("R RED: the dropped mark was queued %d time(s)", d)
	}
	if v, ok := r.triggerGVRByKey.Load(k); ok {
		t.Fatalf("R RED: the dropped mark left orphan triggers %+v (consumed only by a dequeue that does not come)", v)
	}

	// The dequeue: an enqueue that did not pass the admission.
	enqueueRefreshForTest(k)
	waitFor(t, 5*time.Second, "R RED: a queued refresh of a provisional cell that awaits a type was not skipped at the dequeue", func() bool {
		return refreshSkippedUnservedTotal.Load()-skipped0 == 2
	})
	time.Sleep(50 * time.Millisecond)
	if n := reResolves.Load(); n != 0 {
		t.Fatalf("R RED: the refresher resolved a cell nobody is served from %d time(s)", n)
	}
	if e, ok := c.GetNoTouch(k); !ok || !e.Provisional() {
		t.Fatal("R RED: the skipped refresh changed the cell")
	}

	// The transition drained the record: its mark is a refresh.
	if got := servableRemarks.drain(gvr1787a); len(got) != 1 {
		t.Fatalf("setup: drained %v", got)
	}
	Deps().enqueueRemark(k, []schema.GroupVersionResource{gvr1787a})
	waitFor(t, 5*time.Second, "R RED: with its record gone the cell is still not refreshed", func() bool {
		return reResolves.Load() == 1
	})
	if d := refreshSkippedUnservedTotal.Load() - skipped0; d != 2 {
		t.Fatalf("R RED: the transition's own mark was counted as skipped (%d)", d)
	}
}

func TestIssue1787_S_AFullListIsNeverAProvisionalCell(t *testing.T) {
	c := store1787(t)
	ctx := context.Background()
	pv := provisionalVerdict1787(t, gvr1787a)
	in := ResolvedKeyInputs{CacheEntryClass: CacheEntryClassRAFullList}
	full := map[string]any{"items": []any{}}
	if b, _ := c.PutRAFullList(pv, "fl1", in, full); b != nil {
		t.Error("S RED: PutRAFullList stored under a provisional verdict")
	}
	if c.PutRAFullListIfGen(ctx, pv, "fl2", in, full, c.CaptureGen("fl2")) {
		t.Error("S RED: PutRAFullListIfGen stored under a provisional verdict")
	}
	if c.PutRAFullListIfGenOutcome(ctx, pv, "fl3", in, full, "", c.CaptureGen("fl3")).Stored() {
		t.Error("S RED: PutRAFullListIfGenOutcome stored under a provisional verdict")
	}
	for _, k := range []string{"fl1", "fl2", "fl3"} {
		if c.Has(k) {
			t.Errorf("S RED: %s is resident", k)
		}
	}
	if _, _, _, held := ServableRemarkStatsForTest(); held != 0 {
		t.Errorf("S RED: a refused full list left %d records", held)
	}
}

// W — every exported write that takes a PutVerdict either stamps the entry from
// it (v.stamp) or refuses a provisional verdict (v.Provisional), so the mark has
// one writer and no gated write can store a provisional answer as an ordinary
// cell. A new gated write that does neither fails here.
func TestIssue1787_W_EveryGatedWriteStampsTheVerdict(t *testing.T) {
	fset := token.NewFileSet()
	seen := 0
	for _, file := range []string{"put_gated.go", "ra_full_list_store.go"} {
		f, err := parser.ParseFile(fset, file, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range f.Decls {
			fn, ok := d.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			verdict := ""
			for _, p := range fn.Type.Params.List {
				if id, ok := p.Type.(*ast.Ident); ok && id.Name == "PutVerdict" && len(p.Names) == 1 {
					verdict = p.Names[0].Name
				}
			}
			if verdict == "" {
				continue
			}
			seen++
			handled, forwards := false, false
			ast.Inspect(fn.Body, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				if sel, ok := call.Fun.(*ast.SelectorExpr); ok {
					if x, ok := sel.X.(*ast.Ident); ok && x.Name == verdict && (sel.Sel.Name == "stamp" || sel.Sel.Name == "Provisional") {
						handled = true
					}
				}
				// A wrapper that hands its verdict to another gated write.
				for _, a := range call.Args {
					if id, ok := a.(*ast.Ident); ok && id.Name == verdict {
						forwards = true
					}
				}
				return true
			})
			if !handled && !forwards {
				t.Errorf("W RED: %s:%s takes a PutVerdict and neither stamps the entry from it nor refuses a provisional one", file, fn.Name.Name)
			}
		}
	}
	if seen < 9 {
		t.Fatalf("the census saw only %d verdict-gated writes: its scope is wrong (the arm cannot fail)", seen)
	}
}
