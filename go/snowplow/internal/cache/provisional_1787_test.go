package cache

// provisional_1787_test.go — #1787, the first view (provisional.go), at the
// cache level: the Put-gate verdict, the store, and the write-site census.
//
//	V   the verdict: a resolve whose ONLY obstacle is provisional reads (the
//	    requester's own dial of a type that is not servable yet, whatever it
//	    answered; a named object's NotFound) is the decline it always was for
//	    every writer, and the store of a provisional cell only through
//	    ForViewer. Every other input is unchanged by ForViewer.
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
// list (an external touch).
type in1787 struct {
	stage, forbStage, forbExt, ext int64
	own404, sa404, own200          int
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
	if c.write {
		g.External.MarkDeclaredWrite()
	}
	if c.degraded {
		g.Stage.BumpDegraded("s", "") // one more stage error, of a resolve that ran degraded
	}
	return g
}

func TestIssue1787_V_OnlyAViewersHandlerStoresAProvisionalCell(t *testing.T) {
	const (
		declT = PutDeclineTransient
		declP = PutDeclinePermanent
		ra    = "restactions"
	)
	cases := []struct {
		name string
		in   in1787
		// The verdict every writer gets, and whether ForViewer turns it into the
		// store of a provisional cell.
		decision    PutDecision
		reason      PutReason
		provisional bool
	}{
		{"a named 404, SA dial", in1787{stage: 1, sa404: 1, class: ra}, declT, PutReasonStageError, true},
		{"a named 404, the requester's own dial", in1787{stage: 1, ext: 1, own404: 1, class: ra}, declP, PutReasonStageError, true},
		{"an object or a list, the requester's own dial", in1787{ext: 1, own200: 1, class: ra}, declP, PutReasonExternal, true},
		{"a widget", in1787{ext: 1, own200: 1, class: "widgets"}, declP, PutReasonExternal, true},
		{"beside definite denials", in1787{stage: 2, forbStage: 2, forbExt: 1, ext: 2, own200: 1, class: ra}, declP, PutReasonStageError, true},
		{"several reads of two types", in1787{stage: 2, ext: 4, own404: 1, sa404: 1, own200: 3, class: ra}, declP, PutReasonStageError, true},

		{"a named 404 beside any other stage error", in1787{stage: 2, sa404: 1, class: ra}, declT, PutReasonStageError, false},
		{"an own-dial read beside any other stage error", in1787{stage: 1, ext: 1, own200: 1, class: ra}, declP, PutReasonStageError, false},
		{"a named 404 beside a genuine external touch", in1787{stage: 1, ext: 1, sa404: 1, class: ra}, declP, PutReasonStageError, false},
		{"an own-dial read beside a genuine external touch", in1787{ext: 2, own200: 1, class: ra}, declP, PutReasonExternal, false},
		{"an own-dial 404 beside a genuine external touch", in1787{stage: 1, ext: 2, own404: 1, class: ra}, declP, PutReasonStageError, false},
		{"on a degraded resolve", in1787{sa404: 1, degraded: true, class: ra}, declT, PutReasonStageError, false},
		{"in an identity-free class", in1787{ext: 1, own200: 1, class: CacheEntryClassWidgetContent}, declP, PutReasonExternal, false},
		{"beside a declared write", in1787{ext: 1, own200: 1, write: true, class: ra}, declP, PutReasonDeclaredWrite, false},
		{"a plain stage error", in1787{stage: 1, class: ra}, declT, PutReasonStageError, false},
		{"a genuine external touch", in1787{ext: 1, class: ra}, declP, PutReasonExternal, false},
	}
	for _, c := range cases {
		v := PutGateVerdict(sinks1787(c.in), c.in.class)
		if v.Store() || v.decision != c.decision || v.Reason() != c.reason || v.Provisional() || v.DenialOnly() {
			t.Errorf("%s: every writer's verdict is %+v, want the %v/%s decline it always was", c.name, v, c.decision, c.reason)
		}
		fv := v.ForViewer()
		switch {
		case c.provisional && (!fv.Store() || !fv.Provisional() || fv.DenialOnly() || fv.ExternalTTL() || fv.provisional.declined != c.reason):
			t.Errorf("V RED (%s): ForViewer = %+v, want the store of a provisional cell that remembers the %s decline", c.name, fv, c.reason)
		case !c.provisional && fv != v:
			t.Errorf("V RED (%s): ForViewer changed a verdict whose obstacle is not provisional reads alone: %+v -> %+v", c.name, v, fv)
		}
		// The widget's external-TTL opt-in never stores a read that carried the
		// requester, provisional or not; the first-view rule applies after it.
		if c.provisional {
			if tv := v.WithExternalTTL(true); tv != v || !tv.ForViewer().Provisional() {
				t.Errorf("V RED (%s): the external-TTL opt-in changed a provisional decline: %+v", c.name, tv)
			}
		}
	}
	// A store is never made provisional, and stays a store.
	for _, in := range []in1787{{class: ra}, {stage: 1, forbStage: 1, class: ra}} {
		v := PutGateVerdict(sinks1787(in), in.class)
		if fv := v.ForViewer(); !v.Store() || fv != v || fv.Provisional() {
			t.Errorf("V RED: ForViewer changed a store: %+v -> %+v", v, fv)
		}
	}
	// Missing sinks stay unobserved.
	if fv := PutGateVerdict(PutGateSinks{}, ra).ForViewer(); fv.Store() || fv.Reason() != PutReasonUnobserved {
		t.Errorf("V RED: ForViewer admitted an unobserved resolve: %+v", fv)
	}
	// The GVRs awaited travel with the verdict.
	fv := PutGateVerdict(sinks1787(in1787{stage: 1, ext: 2, own404: 1, own200: 1, class: ra}), ra).ForViewer()
	if !fv.Provisional() || len(fv.provisional.gvrs) != 2 {
		t.Fatalf("V RED: the provisional verdict awaits %v, want both GVRs", fv.provisional)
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
		v := PutGateVerdict(g, "widgets")
		if v.Store() || !v.ForViewer().Provisional() {
			t.Errorf("K RED: the %s verdict is %+v, want a decline only ForViewer stores", name, v)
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
	v := PutGateVerdict(g, "restactions").ForViewer()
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
	if e != nil || res.Miss != LookupDeclined || res.Decline != DeclineExternal {
		t.Fatalf("S RED: a customer read of a provisional cell returned entry=%v result=%+v, want the miss of the decline the store replaced", e != nil, res)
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
	// records stay: each leaves at its own type's transition, which re-resolves
	// the cell (the replace may itself have read a type that is still cold).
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
